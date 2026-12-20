"""SessionCoordinator 的刷新协调逻辑。

存储实现留在 session_client，协调器只依赖 SessionStoreAdapter 协议。
"""
from __future__ import annotations

import threading
import time
from typing import Any, Callable
from uuid import uuid4

from strider_console.manifest import SAFE_ID_RE
from strider_console.runners.session_contract import (
    SessionError,
    SessionManualInterventionRequired,
    SessionRecord,
    SessionStoreAdapter,
    _safe_reason_code,
)

class SessionCoordinator:
    """线程安全的单刷新者 + 版本 CAS 受控会话协同器，自动向 Telemetry 发射脱敏结构化事件。"""

    def __init__(
        self,
        store: SessionStoreAdapter,
        *,
        owner_id: str | None = None,
        emitter: Any | None = None,
        clock: Callable[[], float] = time.time,
        sleeper: Callable[[float], None] = time.sleep,
        max_cas_retries: int = 3,
    ) -> None:
        self._store = store
        self._owner_id = owner_id or f"worker_{uuid4().hex[:12]}"
        self._emitter = emitter
        self._clock = clock
        self._sleeper = sleeper
        self._max_cas_retries = max(1, int(max_cas_retries))
        self._stats_lock = threading.Lock()
        self._fetches = 0
        self._refreshes = 0
        self._cas_conflicts = 0
        self._refresh_failures = 0
        self._manual_interventions = 0

    def metrics_dict(self) -> dict[str, int]:
        with self._stats_lock:
            return {
                "session_fetches": self._fetches,
                "session_refreshes": self._refreshes,
                "session_cas_conflicts": self._cas_conflicts,
                "session_refresh_failures": self._refresh_failures,
                "session_manual_intervention": self._manual_interventions,
            }

    def preflight(self, ref: str) -> dict[str, Any]:
        """向调用方返回 provider/版本/能力探针，永不返回会话 state。"""
        if not isinstance(ref, str) or not SAFE_ID_RE.fullmatch(ref):
            raise ValueError(f"非法的 session_ref: {ref!r}")
        return self._store.preflight(ref)

    def _inc(self, attr: str) -> None:
        with self._stats_lock:
            setattr(self, attr, getattr(self, attr) + 1)

    def _emit_event(
        self, event: str, *, level: str, message: str, fields: dict[str, Any] | None = None
    ) -> None:
        if self._emitter is None:
            return
        try:
            self._emitter.emit_event(
                event,
                level=level,
                component="session",
                message=message,
                fields=fields,
            )
        except Exception:
            pass

    def _emit_manual_signal(self, ref: str, reason_code: Any) -> str:
        safe_reason = _safe_reason_code(reason_code)
        self._inc("_manual_interventions")
        self._emit_event(
            "session.manual_intervention_required",
            level="ERROR",
            message=f"Session {ref} requires manual intervention: {safe_reason}",
            fields={"session_ref": ref, "reason_code": safe_reason},
        )
        if self._emitter is not None:
            try:
                self._emitter.emit_script_metric(
                    stage="session_prepare",
                    stage_status="failed",
                    errors=1,
                    custom=self.metrics_dict(),
                )
            except Exception:
                pass
        return safe_reason

    def get_valid_session(
        self,
        ref: str,
        *,
        refresher: Callable[[SessionRecord | None], tuple[dict[str, Any], float]] | None = None,
        min_ttl_seconds: float = 30.0,
        lease_seconds: float = 30.0,
        wait_timeout_seconds: float = 10.0,
        poll_interval_seconds: float = 0.05,
        force_refresh: bool = False,
    ) -> SessionRecord:
        """获取有效会话；过期或强刷时按单刷新者租约 + 版本 CAS 协同刷新，绝不泄露凭据原文。"""
        if not isinstance(ref, str) or not SAFE_ID_RE.fullmatch(ref):
            raise ValueError(f"非法的 session_ref: {ref!r}")

        deadline = float(self._clock()) + max(0.2, float(wait_timeout_seconds))
        initial_version: int | None = None
        cas_attempts = 0

        while True:
            now = float(self._clock())
            rec = self._store.fetch(ref)
            self._inc("_fetches")

            if rec is not None and rec.requires_manual_intervention:
                safe_reason = self._emit_manual_signal(ref, rec.manual_reason)
                raise SessionManualInterventionRequired(ref, safe_reason)

            if initial_version is None:
                initial_version = rec.version if rec is not None else 0

            # 仅在非强刷，或版本已被同行推进至更新有效版本时才直接复用，杜绝强刷次轮误返回失效旧版
            version_advanced = rec is not None and rec.version > initial_version
            if rec is not None and rec.is_valid(now=now, min_ttl_seconds=min_ttl_seconds):
                if not force_refresh or version_advanced:
                    return rec

            if refresher is None:
                self._inc("_refresh_failures")
                self._emit_event(
                    "session.refresh_failed",
                    level="ERROR",
                    message=f"Session {ref} expired and no refresher configured",
                    fields={"session_ref": ref, "error_type": "no_refresher"},
                )
                raise SessionError(f"受控会话 {ref} 已失效且未提供刷新器", error_code="session_expired")

            expected_ver = rec.version if rec is not None else 0
            # 每次尝试使用独立租约令牌，确保同进程多线程共享 SessionCoordinator 实例时仍严格单刷新者互斥
            attempt_owner = f"{self._owner_id}:{uuid4().hex[:10]}"
            acquired = self._store.try_acquire_refresh_lease(
                ref, attempt_owner, expected_ver, lease_seconds
            )
            if acquired:
                try:
                    try:
                        new_state, expires_at = refresher(rec)
                    except SessionManualInterventionRequired as exc:
                        flagged = self._store.flag_manual_intervention(
                            ref,
                            exc.reason_code,
                            expected_version=expected_ver,
                            owner_id=attempt_owner,
                        )
                        if flagged:
                            self._emit_manual_signal(ref, exc.reason_code)
                            raise
                        # 租约与版本已被更新刷新者推进：不锁死新版本，重读核查
                        self._inc("_cas_conflicts")
                        cas_attempts += 1
                    except Exception as exc:
                        self._inc("_refresh_failures")
                        self._emit_event(
                            "session.refresh_failed",
                            level="ERROR",
                            message=f"Session {ref} refresh failed: {type(exc).__name__}",
                            fields={"session_ref": ref, "error_type": type(exc).__name__},
                        )
                        # 使用 from None 切断上游异常链，防止下游库异常正文携带 Cookie/Token 泄露到 traceback
                        raise SessionError(
                            f"受控会话 {ref} 刷新失败: {type(exc).__name__}",
                            error_code="session_refresh_failed",
                        ) from None
                    else:
                        try:
                            committed = self._store.commit_refresh(
                                ref, attempt_owner, expected_ver, new_state, expires_at
                            )
                        except Exception as exc:
                            self._inc("_refresh_failures")
                            self._emit_event(
                                "session.refresh_failed",
                                level="ERROR",
                                message=f"Session {ref} commit failed: {type(exc).__name__}",
                                fields={"session_ref": ref, "error_type": type(exc).__name__},
                            )
                            raise SessionError(
                                f"受控会话 {ref} 提交失败: {type(exc).__name__}",
                                error_code="session_commit_failed",
                            ) from None

                        if committed is not None:
                            self._inc("_refreshes")
                            self._emit_event(
                                "session.refreshed",
                                level="INFO",
                                message=f"Session {ref} refreshed to v{committed.version}",
                                fields={"session_ref": ref, "version": committed.version},
                            )
                            return committed

                        self._inc("_cas_conflicts")
                        cas_attempts += 1
                finally:
                    self._store.release_refresh_lease(ref, attempt_owner)

                # CAS 冲突后受 deadline 与最大重试上限双保护，防止无限循环与上游登录风暴
                if cas_attempts >= self._max_cas_retries or float(self._clock()) >= deadline:
                    # 退出前最后读一次：若同行已成功推进到有效新版本则直接复用
                    latest = self._store.fetch(ref)
                    self._inc("_fetches")
                    if (
                        latest is not None
                        and latest.version > initial_version
                        and latest.is_valid(now=float(self._clock()), min_ttl_seconds=min_ttl_seconds)
                    ):
                        return latest
                    self._inc("_refresh_failures")
                    self._emit_event(
                        "session.refresh_failed",
                        level="ERROR",
                        message=f"Session {ref} CAS conflict retry budget exhausted",
                        fields={"session_ref": ref, "error_type": "cas_conflict_exhausted"},
                    )
                    raise SessionError(
                        f"受控会话 {ref} 并发 CAS 冲突重试耗尽",
                        error_code="session_cas_conflict",
                    )
                self._sleeper(min(0.2, max(0.01, float(poll_interval_seconds)) * cas_attempts))
            else:
                if float(self._clock()) >= deadline:
                    self._inc("_refresh_failures")
                    self._emit_event(
                        "session.refresh_failed",
                        level="ERROR",
                        message=f"Session {ref} timed out waiting for peer refresher",
                        fields={"session_ref": ref, "error_type": "refresh_wait_timeout"},
                    )
                    raise SessionError(
                        f"等待并发刷新器刷新会话 {ref} 超时",
                        error_code="session_refresh_timeout",
                    )
                self._sleeper(max(0.01, float(poll_interval_seconds)))

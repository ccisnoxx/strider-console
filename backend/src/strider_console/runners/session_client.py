"""受控外部会话客户端协议与单刷新者 CAS 协同器（纯标准库、零平台库明文凭据）。

安全不变量：
1. SessionRecord.__repr__ 强制隐藏 state 正文，绝不在异常、日志或遥测中输出 Cookie / Token。
2. 多任务共享会话刷新采用“单刷新者互斥租约（每尝试独立租约令牌）+ 版本号 CAS”，防止同实例多线程重入与并发覆盖。
3. 遇到人工介入场景（如二次验证/人机校验）按版本/租约 CAS 标记 manual_intervention 并发射脱敏事件，
   绝不死循环重试、不透传原始异常链凭据，也不尝试绕过安全检查。
"""

from __future__ import annotations

import json
import os
import re
import stat
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable
from uuid import uuid4

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows fallback
    fcntl = None  # type: ignore[assignment]

from strider_console.manifest import SAFE_ID_RE

_REASON_CODE_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_MAX_SESSION_FILE_BYTES = 2 * 1024 * 1024


def _safe_reason_code(raw: Any) -> str:
    if isinstance(raw, str) and _REASON_CODE_RE.fullmatch(raw):
        return raw
    return "manual_verification_required"


class SessionError(Exception):
    def __init__(self, message: str, *, error_code: str = "session_error") -> None:
        self.error_code = error_code
        super().__init__(message)


class SessionManualInterventionRequired(SessionError):
    """表示外部会话需要人工介入处理（如账号验证、风控确认），禁止自动绕过。"""

    def __init__(self, session_ref: str, reason_code: str = "manual_verification_required") -> None:
        safe_reason = _safe_reason_code(reason_code)
        self.session_ref = session_ref
        self.reason_code = safe_reason
        super().__init__(
            f"受控会话 {session_ref} 需要人工介入处理: {safe_reason}",
            error_code="session_manual_intervention_required",
        )


@dataclass(frozen=True)
class SessionRecord:
    ref: str
    version: int
    expires_at: float
    state: dict[str, Any]
    requires_manual_intervention: bool = False
    manual_reason: str | None = None

    def is_valid(self, *, now: float, min_ttl_seconds: float = 0.0) -> bool:
        if self.requires_manual_intervention:
            return False
        return (self.expires_at - now) >= min_ttl_seconds

    def __repr__(self) -> str:
        return (
            f"SessionRecord(ref={self.ref!r}, version={self.version}, "
            f"expires_at={self.expires_at}, state=<redacted>, "
            f"requires_manual_intervention={self.requires_manual_intervention}, "
            f"manual_reason={self.manual_reason!r})"
        )


class SessionStoreAdapter(ABC):
    """外部会话存储适配器抽象协议（对接 Vault / Redis / KMS 等，不落 Console 平台库）。"""

    @abstractmethod
    def fetch(self, ref: str) -> SessionRecord | None:
        """读取当前会话记录；不存在返回 None。"""

    @abstractmethod
    def try_acquire_refresh_lease(
        self, ref: str, owner_id: str, expected_version: int, lease_seconds: float
    ) -> bool:
        """在版本匹配且无未过期租约时获取单刷新者互斥租约。"""

    @abstractmethod
    def commit_refresh(
        self,
        ref: str,
        owner_id: str,
        expected_version: int,
        new_state: dict[str, Any],
        expires_at: float,
    ) -> SessionRecord | None:
        """按版本号 CAS 提交刷新结果；若版本冲突或租约易主返回 None。"""

    @abstractmethod
    def release_refresh_lease(self, ref: str, owner_id: str) -> None:
        """释放当前 owner_id 持有的刷新租约（幂等）。"""

    @abstractmethod
    def flag_manual_intervention(
        self,
        ref: str,
        reason_code: str,
        *,
        expected_version: int | None = None,
        owner_id: str | None = None,
    ) -> bool:
        """将会话标记为需要人工介入处理（可选按版本/租约 CAS 围栏防止迟到刷新器锁死已恢复版本）。"""

    @abstractmethod
    def clear_manual_intervention(
        self, ref: str, new_state: dict[str, Any], expires_at: float
    ) -> SessionRecord:
        """人工处理完成后写入新会话并解除人工介入标记（版本号递增）。"""


class FileCasSessionStore(SessionStoreAdapter):
    """单机/开发测试用文件锁 + 原子替换 CAS 会话存储（0700 目录、0600 文件、O_NOFOLLOW 防符号链接与 FIFO）。"""

    def __init__(self, base_dir: str | Path, *, clock: Callable[[], float] = time.time) -> None:
        self._base = Path(base_dir).resolve()
        self._base.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            os.chmod(self._base, 0o700)
        except OSError:
            pass
        self._clock = clock
        self._local_lock = threading.Lock()

    def _paths(self, ref: str) -> tuple[Path, Path]:
        if not isinstance(ref, str) or not SAFE_ID_RE.fullmatch(ref):
            raise ValueError(f"非法的 session_ref: {ref!r}")
        return self._base / f"{ref}.json", self._base / f"{ref}.lock"

    def _with_lock(self, lock_path: Path, fn: Callable[[], Any]) -> Any:
        flags = (
            os.O_CREAT
            | os.O_RDWR
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0)
        )
        with self._local_lock:
            try:
                fd = os.open(str(lock_path), flags, 0o600)
            except OSError as exc:
                raise SessionError(
                    "会话锁文件打开失败或命中非法符号链接",
                    error_code="session_store_invalid_file",
                ) from None
            try:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode):
                    raise SessionError(
                        "会话锁文件非普通文件",
                        error_code="session_store_invalid_file",
                    )
                if fcntl is not None:
                    fcntl.flock(fd, fcntl.LOCK_EX)
                return fn()
            finally:
                try:
                    os.close(fd)
                except OSError:
                    pass

    def _read_raw(self, data_path: Path) -> dict[str, Any] | None:
        flags = (
            os.O_RDONLY
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0)
        )
        try:
            fd = os.open(str(data_path), flags)
        except FileNotFoundError:
            return None
        except OSError:
            raise SessionError(
                "会话文件打开失败或命中非法符号链接",
                error_code="session_store_invalid_file",
            ) from None
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise SessionError(
                    "会话存储目标非普通文件",
                    error_code="session_store_invalid_file",
                )
            if st.st_size > _MAX_SESSION_FILE_BYTES:
                raise SessionError(
                    "会话存储文件超过大小上限",
                    error_code="session_store_corrupted",
                )
            chunks: list[bytes] = []
            total = 0
            while True:
                part = os.read(fd, 65536)
                if not part:
                    break
                total += len(part)
                if total > _MAX_SESSION_FILE_BYTES:
                    raise SessionError(
                        "会话存储文件超过大小上限",
                        error_code="session_store_corrupted",
                    )
                chunks.append(part)
            raw_bytes = b"".join(chunks)
        finally:
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            parsed = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            raise SessionError(
                "会话存储 JSON 已损坏",
                error_code="session_store_corrupted",
            ) from None
        if not isinstance(parsed, dict):
            raise SessionError(
                "会话存储格式无效",
                error_code="session_store_corrupted",
            )
        return parsed

    def _write_raw_atomic(self, data_path: Path, payload: dict[str, Any]) -> None:
        tmp = data_path.with_name(f".{data_path.name}.{uuid4().hex[:8]}.tmp")
        fd = os.open(str(tmp), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False, separators=(",", ":"))
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, data_path)
        except BaseException:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise

    def _to_record(self, ref: str, raw: dict[str, Any]) -> SessionRecord:
        return SessionRecord(
            ref=ref,
            version=int(raw["version"]),
            expires_at=float(raw["expires_at"]),
            state=dict(raw.get("state") or {}),
            requires_manual_intervention=bool(raw.get("requires_manual_intervention", False)),
            manual_reason=raw.get("manual_reason"),
        )

    def fetch(self, ref: str) -> SessionRecord | None:
        data_path, lock_path = self._paths(ref)

        def _op():
            raw = self._read_raw(data_path)
            return self._to_record(ref, raw) if raw is not None else None

        return self._with_lock(lock_path, _op)

    def try_acquire_refresh_lease(
        self, ref: str, owner_id: str, expected_version: int, lease_seconds: float
    ) -> bool:
        data_path, lock_path = self._paths(ref)

        def _op() -> bool:
            now = float(self._clock())
            raw = self._read_raw(data_path)
            if raw is None:
                if expected_version != 0:
                    return False
                raw = {
                    "version": 0,
                    "expires_at": 0.0,
                    "state": {},
                    "requires_manual_intervention": False,
                    "manual_reason": None,
                }
            if int(raw["version"]) != expected_version:
                return False
            if raw.get("requires_manual_intervention"):
                return False
            lease_owner = raw.get("lease_owner")
            lease_until = float(raw.get("lease_until") or 0.0)
            if lease_owner and lease_owner != owner_id and lease_until > now:
                return False
            raw["lease_owner"] = owner_id
            raw["lease_until"] = now + max(1.0, float(lease_seconds))
            self._write_raw_atomic(data_path, raw)
            return True

        return bool(self._with_lock(lock_path, _op))

    def commit_refresh(
        self,
        ref: str,
        owner_id: str,
        expected_version: int,
        new_state: dict[str, Any],
        expires_at: float,
    ) -> SessionRecord | None:
        data_path, lock_path = self._paths(ref)

        def _op() -> SessionRecord | None:
            raw = self._read_raw(data_path)
            if raw is None:
                return None
            if int(raw["version"]) != expected_version or raw.get("lease_owner") != owner_id:
                return None
            next_raw = {
                "version": expected_version + 1,
                "expires_at": float(expires_at),
                "state": dict(new_state),
                "requires_manual_intervention": False,
                "manual_reason": None,
                "lease_owner": None,
                "lease_until": 0.0,
            }
            self._write_raw_atomic(data_path, next_raw)
            return self._to_record(ref, next_raw)

        return self._with_lock(lock_path, _op)

    def release_refresh_lease(self, ref: str, owner_id: str) -> None:
        data_path, lock_path = self._paths(ref)

        def _op() -> None:
            raw = self._read_raw(data_path)
            if raw is None or raw.get("lease_owner") != owner_id:
                return
            raw["lease_owner"] = None
            raw["lease_until"] = 0.0
            self._write_raw_atomic(data_path, raw)

        self._with_lock(lock_path, _op)

    def flag_manual_intervention(
        self,
        ref: str,
        reason_code: str,
        *,
        expected_version: int | None = None,
        owner_id: str | None = None,
    ) -> bool:
        data_path, lock_path = self._paths(ref)
        safe_reason = _safe_reason_code(reason_code)

        def _op() -> bool:
            raw = self._read_raw(data_path)
            if raw is None:
                if expected_version not in (None, 0) or owner_id is not None:
                    return False
                raw = {"version": 0, "expires_at": 0.0, "state": {}}
            if expected_version is not None and int(raw["version"]) != expected_version:
                return False
            if owner_id is not None and raw.get("lease_owner") != owner_id:
                return False
            raw["requires_manual_intervention"] = True
            raw["manual_reason"] = safe_reason
            raw["lease_owner"] = None
            raw["lease_until"] = 0.0
            self._write_raw_atomic(data_path, raw)
            return True

        return bool(self._with_lock(lock_path, _op))

    def clear_manual_intervention(
        self, ref: str, new_state: dict[str, Any], expires_at: float
    ) -> SessionRecord:
        data_path, lock_path = self._paths(ref)

        def _op() -> SessionRecord:
            raw = self._read_raw(data_path) or {"version": 0}
            next_raw = {
                "version": int(raw.get("version", 0)) + 1,
                "expires_at": float(expires_at),
                "state": dict(new_state),
                "requires_manual_intervention": False,
                "manual_reason": None,
                "lease_owner": None,
                "lease_until": 0.0,
            }
            self._write_raw_atomic(data_path, next_raw)
            return self._to_record(ref, next_raw)

        return self._with_lock(lock_path, _op)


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

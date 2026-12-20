"""Session Provider 的稳定数据和存储协议。"""
from __future__ import annotations

import re
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

_REASON_CODE_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")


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

    provider_name = "external"

    def fetch_metadata(self, ref: str) -> dict[str, Any] | None:
        """读取不含 state 的会话元数据；外部 provider 必须实现此 metadata-only 操作。"""
        raise NotImplementedError("Session provider must implement metadata-only fetch_metadata")

    def preflight(self, ref: str) -> dict[str, Any]:
        """执行不读取明文 state 的最小 provider 探针，供 runtime readiness 使用。"""
        metadata = self.fetch_metadata(ref)
        if metadata is not None and not isinstance(metadata, dict):
            raise SessionError("会话 provider 元数据格式无效", error_code="session_store_corrupted")
        capabilities = (metadata or {}).get(
            "capabilities", ["refresh_lease", "cas_refresh", "manual_intervention"]
        )
        if not isinstance(capabilities, list) or not all(
            isinstance(item, str) and item for item in capabilities
        ):
            raise SessionError("会话 provider capabilities 格式无效", error_code="session_store_corrupted")
        return {
            "provider": self.provider_name,
            "reachable": True,
            "session_ref_exists": metadata is not None,
            "version": metadata.get("version") if metadata is not None else None,
            "expires_at": metadata.get("expires_at") if metadata is not None else None,
            "requires_manual_intervention": (
                bool(metadata.get("requires_manual_intervention")) if metadata is not None else False
            ),
            "capabilities": capabilities,
        }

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

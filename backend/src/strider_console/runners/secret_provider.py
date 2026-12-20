"""受控外部 Secret Provider 适配器。

预检只读取不含 secret 正文的 metadata。真正的 resolve 只在 worker 运行期调用，
调用方负责将返回值限制在进程内存或受控文件描述符中，不能把它写入平台数据库、日志或遥测。
"""

from __future__ import annotations

import json
import os
import re
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any


SAFE_SECRET_REF_RE = re.compile(r"[A-Za-z0-9_.:-]{1,128}\Z")


class SecretProviderError(RuntimeError):
    """Secret Provider 边界错误，error_code 是稳定的机器值。"""

    def __init__(self, message: str, *, error_code: str = "secret_provider_unavailable") -> None:
        super().__init__(message)
        self.error_code = error_code


class SecretProviderAdapter(ABC):
    """外部 Secret Provider 的最小适配器合同。

    ``fetch_metadata`` 绝不能返回 secret 正文。``resolve`` 只允许在运行时调用，
    预检路径不会触发它。
    """

    provider_name = "external"

    def runtime_error(self, ref: str) -> str | None:
        """返回运行期通道错误 reason，None 表示可以 resolve。"""
        return None

    def preflight(self, ref: str) -> dict[str, Any]:
        if not isinstance(ref, str) or not SAFE_SECRET_REF_RE.fullmatch(ref):
            raise ValueError(f"非法的 secret_ref: {ref!r}")
        try:
            metadata = self.fetch_metadata(ref)
        except SecretProviderError:
            raise
        except Exception:
            raise SecretProviderError(
                "Secret Provider metadata probe failed",
                error_code="secret_provider_unavailable",
            ) from None
        if metadata is not None and not isinstance(metadata, Mapping):
            raise SecretProviderError(
                "Secret Provider metadata format is invalid",
                error_code="secret_provider_probe_invalid",
            )
        metadata_exists = metadata is not None
        metadata = dict(metadata or {})
        capabilities = metadata.get("capabilities", ["read_once"])
        if not isinstance(capabilities, list) or not all(
            isinstance(item, str) and item for item in capabilities
        ):
            raise SecretProviderError(
                "Secret Provider capabilities format is invalid",
                error_code="secret_provider_probe_invalid",
            )
        return {
            "provider": self.provider_name,
            "reachable": True,
            "secret_ref_exists": metadata_exists,
            "version": metadata.get("version"),
            "expires_at": metadata.get("expires_at"),
            "capabilities": capabilities,
        }

    @abstractmethod
    def fetch_metadata(self, ref: str) -> Mapping[str, Any] | None:
        """读取不含 secret 正文的 metadata。"""

    @abstractmethod
    def resolve(self, ref: str) -> str | bytes:
        """在 worker 运行期读取 secret 正文。"""


class ExternalSecretProviderAdapter(SecretProviderAdapter):
    """将外部 provider 的 metadata 和 resolve 回调封装为平台适配器。"""

    def __init__(
        self,
        metadata_reader: Callable[[str], Mapping[str, Any] | None],
        resolver: Callable[[str], str | bytes],
        *,
        provider_name: str = "external",
    ) -> None:
        if not callable(metadata_reader) or not callable(resolver):
            raise TypeError("Secret Provider requires callable metadata_reader and resolver")
        if not isinstance(provider_name, str) or not provider_name:
            raise ValueError("provider_name must be a non-empty string")
        self.provider_name = provider_name
        self._metadata_reader = metadata_reader
        self._resolver = resolver

    def fetch_metadata(self, ref: str) -> Mapping[str, Any] | None:
        return self._metadata_reader(ref)

    def resolve(self, ref: str) -> str | bytes:
        if not isinstance(ref, str) or not SAFE_SECRET_REF_RE.fullmatch(ref):
            raise ValueError(f"非法的 secret_ref: {ref!r}")
        try:
            value = self._resolver(ref)
        except SecretProviderError:
            raise
        except Exception:
            raise SecretProviderError(
                "Secret Provider secret value is unavailable",
                error_code="secret_provider_unavailable",
            ) from None
        if not isinstance(value, (str, bytes)):
            raise SecretProviderError(
                "Secret Provider returned an invalid secret value",
                error_code="secret_provider_invalid_value",
            )
        return value


class FileSecretProviderAdapter(SecretProviderAdapter):
    """通过 worker 注入的只读 metadata 文件和受控值目录连接外部 provider。

    metadata 文件只允许保存引用元数据，secret 正文只从单独的值文件读取。
    这使 readiness 可以在不读取正文的情况下探测同一条运行链路。
    """

    def __init__(
        self,
        metadata_file: str | Path,
        value_dir: str | Path | None = None,
        *,
        provider_name: str = "file",
    ) -> None:
        self.provider_name = provider_name
        self._metadata_file = Path(metadata_file)
        self._value_dir = Path(value_dir) if value_dir is not None else None

    def _metadata(self) -> Mapping[str, Any]:
        try:
            raw = json.loads(self._metadata_file.read_text(encoding="utf-8"))
        except (OSError, ValueError, RecursionError) as exc:
            raise SecretProviderError(
                "Secret Provider metadata file is unavailable",
                error_code="secret_provider_unavailable",
            ) from exc
        if not isinstance(raw, dict):
            raise SecretProviderError(
                "Secret Provider metadata file is invalid",
                error_code="secret_provider_probe_invalid",
            )
        return raw

    def runtime_error(self, ref: str) -> str | None:
        if self._value_dir is None or not self._value_dir.is_dir() or not os.access(
            self._value_dir, os.R_OK | os.X_OK
        ):
            return "secret_provider_unavailable"
        path = self._value_dir / ref
        if not path.exists():
            return "secret_ref_missing"
        if not path.is_file() or not os.access(path, os.R_OK):
            return "secret_provider_unavailable"
        return None

    def fetch_metadata(self, ref: str) -> Mapping[str, Any] | None:
        metadata = self._metadata()
        value = metadata.get(ref)
        if value is None:
            return None
        if not isinstance(value, Mapping):
            raise SecretProviderError(
                "Secret Provider metadata entry is invalid",
                error_code="secret_provider_probe_invalid",
            )
        return value

    def resolve(self, ref: str) -> str | bytes:
        if not isinstance(ref, str) or not SAFE_SECRET_REF_RE.fullmatch(ref):
            raise ValueError(f"非法的 secret_ref: {ref!r}")
        if self._value_dir is None:
            raise SecretProviderError(
                "Secret Provider value directory is unavailable",
                error_code="secret_provider_unavailable",
            )
        path = self._value_dir / ref
        try:
            return path.read_bytes()
        except FileNotFoundError as exc:
            raise SecretProviderError(
                "Secret Provider secret reference is missing",
                error_code="secret_ref_missing",
            ) from exc
        except OSError as exc:
            raise SecretProviderError(
                "Secret Provider secret value is unavailable",
                error_code="secret_provider_unavailable",
            ) from exc


def secret_provider_from_environment(
    env: Mapping[str, str] | None = None,
) -> SecretProviderAdapter | None:
    """从 worker 环境构造默认适配器，未配置时返回 None。"""
    source = os.environ if env is None else env
    metadata_file = str(source.get("STRIDER_SECRET_PROVIDER_METADATA_FILE", "")).strip()
    if not metadata_file:
        return None
    value_dir = str(source.get("STRIDER_SECRET_PROVIDER_VALUE_DIR", "")).strip() or None
    provider_name = str(source.get("STRIDER_SECRET_PROVIDER_NAME", "file")).strip() or "file"
    return FileSecretProviderAdapter(metadata_file, value_dir, provider_name=provider_name)

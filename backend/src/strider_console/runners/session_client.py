"""受控外部会话客户端协议与单刷新者 CAS 协同器（纯标准库、零平台库明文凭据）。

安全不变量：
1. SessionRecord.__repr__ 强制隐藏 state 正文，绝不在异常、日志或遥测中输出 Cookie / Token。
2. 多任务共享会话刷新采用“单刷新者互斥租约（每尝试独立租约令牌）+ 版本号 CAS”，防止同实例多线程重入与并发覆盖。
3. 遇到人工介入场景（如二次验证/人机校验）按版本/租约 CAS 标记 manual_intervention 并发射脱敏事件，
   绝不死循环重试、不透传原始异常链凭据，也不尝试绕过安全检查。
"""

from __future__ import annotations

import base64
import json
import math
import os
import re
import stat
import threading
import time
from pathlib import Path
from typing import Any, Callable
from uuid import uuid4

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows fallback
    fcntl = None  # type: ignore[assignment]

from strider_console.manifest import SAFE_ID_RE

from strider_console.runners.session_contract import (
    SessionError,
    SessionManualInterventionRequired,
    SessionRecord,
    SessionStoreAdapter,
)

_REASON_CODE_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_MAX_SESSION_FILE_BYTES = 2 * 1024 * 1024


def _safe_reason_code(raw: Any) -> str:
    if isinstance(raw, str) and _REASON_CODE_RE.fullmatch(raw):
        return raw
    return "manual_verification_required"






class FileCasSessionStore(SessionStoreAdapter):
    """单机/开发测试用文件锁 + 原子替换 CAS 会话存储（0700 目录、0600 文件、O_NOFOLLOW 防符号链接与 FIFO）。"""

    provider_name = "file_cas"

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

    def fetch_metadata(self, ref: str) -> dict[str, Any] | None:
        data_path, lock_path = self._paths(ref)

        def _op():
            raw = self._read_raw(data_path)
            if raw is None:
                return None
            return {
                "version": int(raw["version"]),
                "expires_at": float(raw["expires_at"]),
                "requires_manual_intervention": bool(
                    raw.get("requires_manual_intervention", False)
                ),
                "capabilities": ["refresh_lease", "cas_refresh", "manual_intervention"],
            }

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
            now = float(self._clock())
            if (
                int(raw["version"]) != expected_version
                or raw.get("lease_owner") != owner_id
                or float(raw.get("lease_until") or 0.0) <= now
            ):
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
            if owner_id is not None:
                if (
                    raw.get("lease_owner") != owner_id
                    or float(raw.get("lease_until") or 0.0) <= float(self._clock())
                ):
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


_REDIS_PREFIX_RE = re.compile(r"[A-Za-z0-9_.:-]{1,64}")

# 原子 Lua 脚本：所有多节点共享会话状态变更均在同一 Redis Hash Tag 槽位内原子执行。
# Record 使用 Redis Hash（field: ref/version/expires_at/state_json/requires_manual_intervention/manual_reason），
# Lua 绝不解码或重编码业务 state_json，从根本上杜绝 lua-cjson 空数组 [] 退化为 {} 的结构损坏。
_LUA_TRY_ACQUIRE_LEASE = """
local ktype = redis.call('TYPE', KEYS[1])['ok']
local cur_ver = 0
local is_manual = false
if ktype ~= 'none' then
  if ktype ~= 'hash' then return -1 end
  local vals = redis.call('HMGET', KEYS[1], 'version', 'requires_manual_intervention')
  local ver_s = vals[1]
  if not ver_s then return -1 end
  local v = tonumber(ver_s)
  if not v or v < 0 or math.floor(v) ~= v then return -1 end
  cur_ver = v
  is_manual = (vals[2] == '1')
end
if is_manual then
  return 0
end
if cur_ver ~= tonumber(ARGV[2]) then
  return 0
end
local now_ts = tonumber(ARGV[3])
local lease_sec = tonumber(ARGV[4])
local lease_raw = redis.call('GET', KEYS[2])
if lease_raw then
  local ok, lease = pcall(cjson.decode, lease_raw)
  if ok and type(lease) == 'table' then
    local l_owner = tostring(lease.owner or '')
    local l_exp = tonumber(lease.expires_at) or 0
    if l_owner ~= ARGV[1] and l_exp > now_ts then
      return 0
    end
  end
end
local new_lease = cjson.encode({owner = ARGV[1], expires_at = now_ts + lease_sec})
local pttl = math.max(1000, math.ceil(lease_sec * 1000))
redis.call('SET', KEYS[2], new_lease, 'PX', pttl)
return 1
"""

_LUA_COMMIT_REFRESH = """
local ktype = redis.call('TYPE', KEYS[1])['ok']
local cur_ver = 0
local is_manual = false
if ktype ~= 'none' then
  if ktype ~= 'hash' then return -1 end
  local vals = redis.call('HMGET', KEYS[1], 'version', 'requires_manual_intervention')
  local ver_s = vals[1]
  if not ver_s then return -1 end
  local v = tonumber(ver_s)
  if not v or v < 0 or math.floor(v) ~= v then return -1 end
  cur_ver = v
  is_manual = (vals[2] == '1')
end
if is_manual then
  return 0
end
local expected_ver = tonumber(ARGV[2])
if cur_ver ~= expected_ver then
  return 0
end
local now_ts = tonumber(ARGV[3])
local lease_raw = redis.call('GET', KEYS[2])
if not lease_raw then
  return 0
end
local ok, lease = pcall(cjson.decode, lease_raw)
if not ok or type(lease) ~= 'table' then
  return 0
end
if tostring(lease.owner or '') ~= ARGV[1] or (tonumber(lease.expires_at) or 0) <= now_ts then
  return 0
end
local new_ver = cur_ver + 1
redis.call(
  'HSET', KEYS[1],
  'ref', ARGV[4],
  'version', tostring(new_ver),
  'expires_at', ARGV[5],
  'state_json', ARGV[6],
  'requires_manual_intervention', '0',
  'manual_reason', ''
)
local ttl_sec = tonumber(ARGV[7]) or 0
if ttl_sec > 0 then
  redis.call('EXPIRE', KEYS[1], math.ceil(ttl_sec))
end
redis.call('DEL', KEYS[2])
return new_ver
"""

_LUA_RELEASE_LEASE = """
local lease_raw = redis.call('GET', KEYS[2])
if not lease_raw then
  return 0
end
local ok, lease = pcall(cjson.decode, lease_raw)
if ok and type(lease) == 'table' and tostring(lease.owner or '') == ARGV[1] then
  redis.call('DEL', KEYS[2])
  return 1
end
return 0
"""

_LUA_FLAG_MANUAL = """
local ktype = redis.call('TYPE', KEYS[1])['ok']
local cur_ver = 0
if ktype ~= 'none' then
  if ktype ~= 'hash' then return -1 end
  local ver_s = redis.call('HGET', KEYS[1], 'version')
  if not ver_s then return -1 end
  local v = tonumber(ver_s)
  if not v or v < 0 or math.floor(v) ~= v then return -1 end
  cur_ver = v
end
local exp_ver_raw = ARGV[3]
if exp_ver_raw ~= '' and cur_ver ~= tonumber(exp_ver_raw) then
  return 0
end
local owner_id = ARGV[4]
local now_ts = tonumber(ARGV[5])
if owner_id ~= '' then
  local lease_raw = redis.call('GET', KEYS[2])
  if not lease_raw then return 0 end
  local ok, lease = pcall(cjson.decode, lease_raw)
  if not ok or type(lease) ~= 'table' then return 0 end
  if tostring(lease.owner or '') ~= owner_id or (tonumber(lease.expires_at) or 0) <= now_ts then
    return 0
  end
end
if ktype == 'none' then
  redis.call(
    'HSET', KEYS[1],
    'ref', ARGV[1],
    'version', '0',
    'expires_at', '0',
    'state_json', ARGV[7],
    'requires_manual_intervention', '1',
    'manual_reason', ARGV[2]
  )
else
  redis.call(
    'HSET', KEYS[1],
    'requires_manual_intervention', '1',
    'manual_reason', ARGV[2]
  )
end
local ttl_sec = tonumber(ARGV[6]) or 0
if ttl_sec > 0 then
  redis.call('EXPIRE', KEYS[1], math.ceil(ttl_sec))
end
redis.call('DEL', KEYS[2])
return 1
"""

_LUA_CLEAR_MANUAL = """
local ktype = redis.call('TYPE', KEYS[1])['ok']
local cur_ver = 0
if ktype ~= 'none' then
  if ktype ~= 'hash' then return -1 end
  local ver_s = redis.call('HGET', KEYS[1], 'version')
  if not ver_s then return -1 end
  local v = tonumber(ver_s)
  if not v or v < 0 or math.floor(v) ~= v then return -1 end
  cur_ver = v
end
local new_ver = cur_ver + 1
redis.call(
  'HSET', KEYS[1],
  'ref', ARGV[1],
  'version', tostring(new_ver),
  'expires_at', ARGV[2],
  'state_json', ARGV[3],
  'requires_manual_intervention', '0',
  'manual_reason', ''
)
local ttl_sec = tonumber(ARGV[4]) or 0
if ttl_sec > 0 then
  redis.call('EXPIRE', KEYS[1], math.ceil(ttl_sec))
end
redis.call('DEL', KEYS[2])
return new_ver
"""


class RedisCasSessionStore(SessionStoreAdapter):
    """多节点分布式 Redis Lua CAS 会话存储适配器（对接业务侧独立 Redis，不触碰 Console MySQL / 控制 Redis）。

    安全保障：
    1. 使用 Redis Hash Tag `{ref}` 将 record 与 lease 固定到同一分片槽位，兼容单机与 Redis Cluster。
    2. 单刷新者租约、版本号 CAS 提交、人工风控围栏全部经原子 Lua 执行，杜绝多节点竞态覆盖。
    3. 支持可选信封加密回调（encrypt_state / decrypt_state），仅对 state 密文落盘而保留元数据给 Lua 校验。
    4. 所有底层 Redis 错误均截断异常链（from None），严禁将 Redis 连接串、密码或会话正文暴露到日志/traceback。
    """

    provider_name = "redis_cas"

    def __init__(
        self,
        redis_client: Any,
        *,
        key_prefix: str = "strider_session",
        record_grace_ttl_seconds: int = 7 * 86400,
        clock: Callable[[], float] = time.time,
        encrypt_state: Callable[[bytes], bytes] | None = None,
        decrypt_state: Callable[[bytes], bytes] | None = None,
    ) -> None:
        if not isinstance(key_prefix, str) or not _REDIS_PREFIX_RE.fullmatch(key_prefix):
            raise ValueError(f"非法的 key_prefix: {key_prefix!r}")
        if (encrypt_state is None) != (decrypt_state is None):
            raise ValueError("encrypt_state 与 decrypt_state 必须成对提供")
        self._redis = redis_client
        self._prefix = key_prefix
        self._grace_ttl = max(60, int(record_grace_ttl_seconds))
        self._clock = clock
        self._encrypt_state = encrypt_state
        self._decrypt_state = decrypt_state

    def _keys(self, ref: str) -> tuple[str, str]:
        if not isinstance(ref, str) or not SAFE_ID_RE.fullmatch(ref):
            raise ValueError(f"非法的 session_ref: {ref!r}")
        return f"{self._prefix}:{{{ref}}}:record", f"{self._prefix}:{{{ref}}}:lease"

    def _encode_state_json(self, state: dict[str, Any]) -> str:
        if not isinstance(state, dict):
            raise ValueError("session state 必须为 dict")
        try:
            if self._encrypt_state is None:
                encoded = json.dumps(state, ensure_ascii=False, separators=(",", ":"))
            else:
                plain = json.dumps(state, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                cipher = self._encrypt_state(plain)
                if not isinstance(cipher, (bytes, bytearray)):
                    raise SessionError("会话加密回调返回值无效", error_code="session_store_corrupted")
                encoded = json.dumps(
                    {"__enc__": base64.b64encode(bytes(cipher)).decode("ascii")},
                    ensure_ascii=True,
                    separators=(",", ":"),
                )
        except SessionError:
            raise
        except Exception:
            raise SessionError(
                "会话状态序列化或加密失败", error_code="session_store_corrupted"
            ) from None
        if len(encoded.encode("utf-8")) > _MAX_SESSION_FILE_BYTES:
            raise SessionError("会话载荷超出 2 MiB 上限", error_code="session_payload_too_large")
        return encoded

    def _decode_state(self, raw_state: Any) -> dict[str, Any]:
        if not isinstance(raw_state, dict):
            raise SessionError("会话 state 字段损坏", error_code="session_store_corrupted")
        if "__enc__" in raw_state:
            if self._decrypt_state is None:
                raise SessionError(
                    "会话数据已加密但未配置 decrypt_state",
                    error_code="session_store_corrupted",
                )
            b64 = raw_state.get("__enc__")
            if not isinstance(b64, str) or not b64:
                raise SessionError("会话密文格式损坏", error_code="session_store_corrupted")
            try:
                plain = self._decrypt_state(base64.b64decode(b64.encode("ascii"), validate=True))
                decoded = json.loads(plain.decode("utf-8"))
            except Exception:
                raise SessionError("会话密文解密失败", error_code="session_store_corrupted") from None
            if not isinstance(decoded, dict):
                raise SessionError("解密后的会话 state 非对象", error_code="session_store_corrupted")
            return decoded
        if self._decrypt_state is not None:
            raise SessionError(
                "已启用信封加密但读取到未加密会话记录",
                error_code="session_store_corrupted",
            )
        return dict(raw_state)

    def _record_ttl(self, expires_at: float) -> int:
        rem = max(0.0, float(expires_at) - float(self._clock()))
        return max(60, int(rem) + self._grace_ttl)

    def fetch(self, ref: str) -> SessionRecord | None:
        rec_key, _ = self._keys(ref)
        try:
            raw_hash = self._redis.hgetall(rec_key)
        except Exception:
            raise SessionError("外部会话 Redis 读取失败", error_code="session_store_unavailable") from None
        if not raw_hash:
            return None
        if not isinstance(raw_hash, dict):
            raise SessionError("会话记录类型无效", error_code="session_store_corrupted")

        fields: dict[str, str] = {}
        try:
            for raw_k, raw_v in raw_hash.items():
                k = raw_k.decode("utf-8", errors="strict") if isinstance(raw_k, (bytes, bytearray)) else str(raw_k)
                if isinstance(raw_v, (bytes, bytearray)):
                    if len(raw_v) > _MAX_SESSION_FILE_BYTES:
                        raise SessionError("会话记录超出 2 MiB 限制", error_code="session_store_corrupted")
                    v = raw_v.decode("utf-8", errors="strict")
                elif isinstance(raw_v, str):
                    if len(raw_v.encode("utf-8")) > _MAX_SESSION_FILE_BYTES:
                        raise SessionError("会话记录超出 2 MiB 限制", error_code="session_store_corrupted")
                    v = raw_v
                else:
                    raise SessionError("会话记录字段类型无效", error_code="session_store_corrupted")
                fields[k] = v

            ver_str = fields.get("version", "")
            exp_str = fields.get("expires_at", "")
            state_json = fields.get("state_json", "")
            if not ver_str.isdecimal() or not exp_str or not state_json:
                raise SessionError("会话记录字段损坏", error_code="session_store_corrupted")
            ver = int(ver_str)
            exp = float(exp_str)
            if ver < 0 or not math.isfinite(exp):
                raise SessionError("会话记录字段损坏", error_code="session_store_corrupted")
            raw_state = json.loads(state_json)
        except SessionError:
            raise
        except (ValueError, UnicodeDecodeError, RecursionError):
            raise SessionError("会话记录 JSON 或编码损坏", error_code="session_store_corrupted") from None

        state = self._decode_state(raw_state)
        raw_reason = fields.get("manual_reason", "")
        return SessionRecord(
            ref=ref,
            version=ver,
            expires_at=exp,
            state=state,
            requires_manual_intervention=fields.get("requires_manual_intervention") == "1",
            manual_reason=_safe_reason_code(raw_reason) if raw_reason else None,
        )

    def fetch_metadata(self, ref: str) -> dict[str, Any] | None:
        rec_key, _ = self._keys(ref)
        try:
            raw_hash = self._redis.hgetall(rec_key)
        except Exception:
            raise SessionError("外部会话 Redis 读取失败", error_code="session_store_unavailable") from None
        if not raw_hash:
            return None
        if not isinstance(raw_hash, dict):
            raise SessionError("会话记录类型无效", error_code="session_store_corrupted")

        def _field(name: str) -> str:
            value = raw_hash.get(name.encode("utf-8"), raw_hash.get(name))
            if isinstance(value, (bytes, bytearray)):
                return value.decode("utf-8", errors="strict")
            if isinstance(value, str):
                return value
            raise SessionError("会话记录字段类型无效", error_code="session_store_corrupted")

        try:
            version_raw = _field("version")
            expires_raw = _field("expires_at")
            version = int(version_raw)
            expires_at = float(expires_raw)
            if version < 0 or not math.isfinite(expires_at):
                raise ValueError
            manual_raw = raw_hash.get(b"requires_manual_intervention", raw_hash.get("requires_manual_intervention", b"0"))
            if isinstance(manual_raw, (bytes, bytearray)):
                manual_raw = manual_raw.decode("utf-8", errors="strict")
            if not isinstance(manual_raw, str):
                raise ValueError
        except (ValueError, UnicodeDecodeError, TypeError):
            raise SessionError("会话记录字段损坏", error_code="session_store_corrupted") from None
        return {
            "version": version,
            "expires_at": expires_at,
            "requires_manual_intervention": manual_raw == "1",
            "capabilities": ["refresh_lease", "cas_refresh", "manual_intervention"],
        }

    def try_acquire_refresh_lease(
        self, ref: str, owner_id: str, expected_version: int, lease_seconds: float
    ) -> bool:
        rec_key, lease_key = self._keys(ref)
        now = float(self._clock())
        try:
            res = int(
                self._redis.eval(
                    _LUA_TRY_ACQUIRE_LEASE,
                    2,
                    rec_key,
                    lease_key,
                    owner_id,
                    str(int(expected_version)),
                    f"{now:.6f}",
                    f"{max(1.0, float(lease_seconds)):.6f}",
                )
            )
        except Exception:
            raise SessionError("外部会话 Redis 获取租约失败", error_code="session_store_unavailable") from None
        if res < 0:
            raise SessionError("会话记录损坏", error_code="session_store_corrupted")
        return res == 1

    def commit_refresh(
        self,
        ref: str,
        owner_id: str,
        expected_version: int,
        new_state: dict[str, Any],
        expires_at: float,
    ) -> SessionRecord | None:
        rec_key, lease_key = self._keys(ref)
        now = float(self._clock())
        state_json = self._encode_state_json(new_state)
        ttl_sec = self._record_ttl(expires_at)
        try:
            res = int(
                self._redis.eval(
                    _LUA_COMMIT_REFRESH,
                    2,
                    rec_key,
                    lease_key,
                    owner_id,
                    str(int(expected_version)),
                    f"{now:.6f}",
                    ref,
                    f"{float(expires_at):.6f}",
                    state_json,
                    str(ttl_sec),
                )
            )
        except Exception:
            raise SessionError("外部会话 Redis 提交刷新失败", error_code="session_store_unavailable") from None
        if res < 0:
            raise SessionError("会话记录损坏", error_code="session_store_corrupted")
        if res == 0:
            return None
        return SessionRecord(
            ref=ref,
            version=res,
            expires_at=float(expires_at),
            state=dict(new_state),
            requires_manual_intervention=False,
            manual_reason=None,
        )

    def release_refresh_lease(self, ref: str, owner_id: str) -> None:
        rec_key, lease_key = self._keys(ref)
        try:
            self._redis.eval(_LUA_RELEASE_LEASE, 2, rec_key, lease_key, owner_id)
        except Exception:
            # 释放租约失败不影响主异常语义，租约会在 TTL 后自动过期
            pass

    def flag_manual_intervention(
        self,
        ref: str,
        reason_code: str,
        *,
        expected_version: int | None = None,
        owner_id: str | None = None,
    ) -> bool:
        rec_key, lease_key = self._keys(ref)
        safe_reason = _safe_reason_code(reason_code)
        now = float(self._clock())
        empty_state_json = self._encode_state_json({})
        try:
            res = int(
                self._redis.eval(
                    _LUA_FLAG_MANUAL,
                    2,
                    rec_key,
                    lease_key,
                    ref,
                    safe_reason,
                    "" if expected_version is None else str(int(expected_version)),
                    "" if owner_id is None else str(owner_id),
                    f"{now:.6f}",
                    str(self._grace_ttl),
                    empty_state_json,
                )
            )
        except Exception:
            raise SessionError("外部会话 Redis 标记人工介入失败", error_code="session_store_unavailable") from None
        if res < 0:
            raise SessionError("会话记录损坏", error_code="session_store_corrupted")
        return res == 1

    def clear_manual_intervention(
        self, ref: str, new_state: dict[str, Any], expires_at: float
    ) -> SessionRecord:
        rec_key, lease_key = self._keys(ref)
        state_json = self._encode_state_json(new_state)
        ttl_sec = self._record_ttl(expires_at)
        try:
            new_ver = int(
                self._redis.eval(
                    _LUA_CLEAR_MANUAL,
                    2,
                    rec_key,
                    lease_key,
                    ref,
                    f"{float(expires_at):.6f}",
                    state_json,
                    str(ttl_sec),
                )
            )
        except Exception:
            raise SessionError("外部会话 Redis 解除人工介入失败", error_code="session_store_unavailable") from None
        if new_ver <= 0:
            raise SessionError("会话记录损坏", error_code="session_store_corrupted")
        return SessionRecord(
            ref=ref,
            version=new_ver,
            expires_at=float(expires_at),
            state=dict(new_state),
            requires_manual_intervention=False,
            manual_reason=None,
        )


from strider_console.runners.session_coordinator import SessionCoordinator

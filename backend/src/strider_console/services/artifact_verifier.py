"""独立只读脚本产物核验引擎（纯标准库、零数据库依赖、绝不导入业务代码）。

核心安全与可靠性保证：
1. 路径强隔离：逐级拒绝符号链接、POSIX O_NOFOLLOW 打开、fstat S_ISREG 校验与 realpath 前缀确认。
2. 流式防 DoS：64 KiB 分块流式计算 SHA-256 与字节上限，超 max_bytes 或 time_budget 立即中止。
3. 零业务正文回传：仅返回脱敏有界摘要（id、sha256、size_bytes、record_count、error_code）。
4. parquet 采用可选 pyarrow 探针，缺失时 fail-closed 标记 gap（parquet_verifier_unavailable）。
"""

from __future__ import annotations

import csv
import errno
import hashlib
import importlib.util
import io
import json
import os
import re
import shutil
import stat
import time
from pathlib import Path
from typing import Any, Callable
from uuid import uuid4

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows fallback
    fcntl = None  # type: ignore[assignment]

from strider_console.manifest import (
    ARTIFACT_FIELD_NAME_RE,
    ARTIFACT_FORMATS,
    ARTIFACT_MAX_BYTES_LIMIT,
    ARTIFACT_MAX_FIELDS,
    ARTIFACT_MAX_ITEMS,
    MAX_SAFE_INT,
    PARAM_SECRET_VALUE_RE,
    PARAM_SENSITIVE_KEY_RE,
    SAFE_ID_RE,
    ManifestError,
    _validate_relative_path,
)

CONTAINER_ARTIFACT_MOUNT = "/var/strider/artifacts"
JSON_MAX_PARSE_BYTES = 64 * 1024 * 1024
MAX_JSONL_LINE_CHARS = 4 * 1024 * 1024
MAX_CSV_LINE_CHARS = 4 * 1024 * 1024
MAX_CSV_COLUMNS = 4096
MAX_OWNER_EPOCH = 999_999_999_999_999_999
DEFAULT_TIME_BUDGET_SEC = 10.0
CHUNK_SIZE = 65536

_CONTROL_RUN_ID_RE = re.compile(r"run_[0-9a-f]{32}")
_NODE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
_EPOCH_DIR_RE = re.compile(r"[1-9][0-9]{0,17}")
DEFAULT_ARTIFACT_MIN_GRACE_SECONDS = 300.0
PREVIEW_MAX_ROWS_DEFAULT = 20
PREVIEW_MAX_ROWS_LIMIT = 50
PREVIEW_MAX_CELL_CHARS = 160
PREVIEW_MAX_BYTES = 256 * 1024
DOWNLOAD_MAX_BYTES = 16 * 1024 * 1024
_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_PREVIEW_EXTRA_SECRET_RE = re.compile(
    r"(?:"
    r"Cookie\s*:\s*\S+"
    r"|(?:Proxy-)?Authorization\s*:\s*\S+"
    r"|-----BEGIN [A-Z0-9 ]+PRIVATE KEY-----"
    r"|[A-Za-z0-9_.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|credential|cookie|dsn)[A-Za-z0-9_.-]*\s*[:=]\s*(?:\"(?:\\.|[^\"])*\"|'(?:\\.|[^'])*'|\S+)"
    r")",
    re.IGNORECASE,
)


class _SizeLimitExceeded(Exception):
    pass


class _JsonTooLarge(Exception):
    pass


class _VerifyTimeout(Exception):
    pass


class _ArtifactError(Exception):
    def __init__(self, code: str, *, is_gap: bool = False) -> None:
        self.code = code
        self.is_gap = is_gap
        super().__init__(code)


def parquet_support_available() -> bool:
    """探测当前运行环境是否安装了 pyarrow.parquet（不主动导入重型模块）。"""
    try:
        return importlib.util.find_spec("pyarrow.parquet") is not None
    except (ImportError, ValueError):
        return False


def artifact_run_directory(
    root: str | Path,
    control_run_id: str,
    owner_epoch: int,
    *,
    node_id: str | None = None,
) -> Path:
    """计算受控单运行隔离产物目录：<root>/[node_id/]<control_run_id>/<owner_epoch>。"""
    if not isinstance(control_run_id, str) or not _CONTROL_RUN_ID_RE.fullmatch(control_run_id):
        raise ValueError("invalid_control_run_id")
    if type(owner_epoch) is not int or not 1 <= owner_epoch <= MAX_OWNER_EPOCH:
        raise ValueError("invalid_owner_epoch")
    base = Path(root).resolve()
    parts: list[str] = []
    if node_id is not None:
        if not isinstance(node_id, str) or not _NODE_ID_RE.fullmatch(node_id):
            raise ValueError("invalid_node_id")
        parts.append(node_id)
    parts.extend([control_run_id, str(owner_epoch)])
    candidate = base.joinpath(*parts)
    resolved = candidate.resolve()
    if resolved == base or not resolved.is_relative_to(base):
        raise ValueError("artifact_dir_escape")
    return resolved


def prepare_artifact_run_directory(
    root: str | Path,
    control_run_id: str,
    owner_epoch: int,
    *,
    node_id: str | None = None,
) -> Path:
    """预先创建单运行专属产物目录并校验路径上无符号链接逃逸。"""
    base = Path(root).resolve()
    base.mkdir(parents=True, exist_ok=True)
    target = artifact_run_directory(base, control_run_id, owner_epoch, node_id=node_id)
    cur = base
    for seg in target.relative_to(base).parts:
        cur = cur / seg
        if cur.is_symlink():
            raise ValueError("artifact_dir_symlink")
        cur.mkdir(exist_ok=True)
    if not target.resolve().is_relative_to(base):
        raise ValueError("artifact_dir_escape")
    return target


def validate_frozen_artifact_contract(contract: Any) -> list[dict[str, Any]]:
    """严格白名单校验冻结产物契约（供控制面与节点代理边界入口复用）。"""
    if not isinstance(contract, dict):
        raise ValueError("invalid_artifact_contract")
    raw_items = contract.get("artifacts")
    if not isinstance(raw_items, list) or not 1 <= len(raw_items) <= ARTIFACT_MAX_ITEMS:
        raise ValueError("invalid_artifact_contract")
    allowed = {
        "id",
        "resolved_relative_path",
        "format",
        "required_fields",
        "min_records",
        "max_bytes",
    }
    required = {"id", "resolved_relative_path", "format", "min_records", "max_bytes"}
    normalized: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for item in raw_items:
        if not isinstance(item, dict) or not required <= item.keys() or item.keys() - allowed:
            raise ValueError("invalid_artifact_contract")
        aid = item["id"]
        if type(aid) is not str or not SAFE_ID_RE.fullmatch(aid) or aid in seen_ids:
            raise ValueError("invalid_artifact_contract")
        seen_ids.add(aid)
        fmt = item["format"]
        if fmt not in ARTIFACT_FORMATS:
            raise ValueError("invalid_artifact_contract")
        try:
            rel_path = _validate_relative_path(
                item["resolved_relative_path"],
                require_py=False,
                allow_dot=False,
                label=f"artifact.{aid}.resolved_relative_path",
            )
        except ManifestError as exc:
            raise ValueError("invalid_artifact_contract") from exc
        raw_fields = item.get("required_fields", [])
        if (
            not isinstance(raw_fields, list)
            or len(raw_fields) > ARTIFACT_MAX_FIELDS
            or any(type(f) is not str or not ARTIFACT_FIELD_NAME_RE.fullmatch(f) for f in raw_fields)
            or len(set(raw_fields)) != len(raw_fields)
        ):
            raise ValueError("invalid_artifact_contract")
        if fmt == "file" and raw_fields:
            raise ValueError("invalid_artifact_contract")
        min_records = item["min_records"]
        max_bytes = item["max_bytes"]
        if type(min_records) is not int or not 0 <= min_records <= MAX_SAFE_INT:
            raise ValueError("invalid_artifact_contract")
        if type(max_bytes) is not int or not 1 <= max_bytes <= ARTIFACT_MAX_BYTES_LIMIT:
            raise ValueError("invalid_artifact_contract")
        normalized.append(
            {
                "id": aid,
                "resolved_relative_path": rel_path,
                "format": fmt,
                "required_fields": list(raw_fields),
                "min_records": min_records,
                "max_bytes": max_bytes,
            }
        )
    return normalized


class _HashingLimitedReader(io.RawIOBase):
    """封装底层只读文件描述符：流式计算 SHA-256、强制字节上限与截止时间预算。"""

    def __init__(
        self,
        fd: int,
        *,
        max_bytes: int,
        deadline: float,
        parse_limit: int | None = None,
    ) -> None:
        self._fd = fd
        self._max_bytes = int(max_bytes)
        self._parse_limit = int(parse_limit) if parse_limit is not None else None
        self._deadline = float(deadline)
        self._hasher = hashlib.sha256()
        self.size_bytes = 0
        self._closed = False

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        if self._closed:
            return 0
        if time.monotonic() > self._deadline:
            raise _VerifyTimeout()
        view = memoryview(b).cast("B")
        want = min(len(view), CHUNK_SIZE)
        chunk = os.read(self._fd, want)
        if not chunk:
            return 0
        self.size_bytes += len(chunk)
        if self.size_bytes > self._max_bytes:
            raise _SizeLimitExceeded()
        if self._parse_limit is not None and self.size_bytes > self._parse_limit:
            raise _JsonTooLarge()
        self._hasher.update(chunk)
        view[: len(chunk)] = chunk
        return len(chunk)

    def hexdigest(self) -> str:
        return "sha256:" + self._hasher.hexdigest()

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            try:
                os.close(self._fd)
            finally:
                super().close()


def _safe_open_regular_file(run_dir: Path, relative_path: str) -> int:
    """使用 dir_fd + O_NOFOLLOW + O_NONBLOCK 逐级防符号链接 TOCTOU 与 FIFO 阻塞，返回普通文件 fd。"""
    try:
        resolved_root = run_dir.resolve(strict=True)
    except OSError as exc:
        raise _ArtifactError("artifact_root_unavailable", is_gap=True) from exc
    if not resolved_root.is_dir():
        raise _ArtifactError("artifact_root_unavailable", is_gap=True)

    parts = relative_path.split("/")
    for seg in parts:
        if not seg or seg in (".", "..") or "\\" in seg:
            raise _ArtifactError("path_escape")

    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        dfd = os.open(str(resolved_root), dir_flags)
    except OSError as exc:
        raise _ArtifactError("artifact_root_unavailable", is_gap=True) from exc

    try:
        root_st = os.fstat(dfd)
        if not stat.S_ISDIR(root_st.st_mode):
            raise _ArtifactError("artifact_root_unavailable", is_gap=True)

        for seg in parts[:-1]:
            try:
                next_dfd = os.open(seg, dir_flags, dir_fd=dfd)
            except FileNotFoundError as exc:
                raise _ArtifactError("artifact_missing") from exc
            except OSError as exc:
                if exc.errno in (errno.ELOOP, getattr(errno, "EMLINK", -1)):
                    raise _ArtifactError("path_escape") from exc
                if exc.errno == errno.ENOTDIR:
                    try:
                        seg_st = os.lstat(seg, dir_fd=dfd)
                    except OSError:
                        raise _ArtifactError("artifact_missing") from exc
                    if stat.S_ISLNK(seg_st.st_mode):
                        raise _ArtifactError("path_escape") from exc
                    raise _ArtifactError("artifact_missing") from exc
                raise _ArtifactError("artifact_read_error", is_gap=True) from exc
            try:
                if not stat.S_ISDIR(os.fstat(next_dfd).st_mode):
                    raise _ArtifactError("artifact_missing")
            except Exception:
                os.close(next_dfd)
                raise
            os.close(dfd)
            dfd = next_dfd

        leaf = parts[-1]
        leaf_flags = (
            os.O_RDONLY
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0)
        )
        try:
            fd = os.open(leaf, leaf_flags, dir_fd=dfd)
        except FileNotFoundError as exc:
            raise _ArtifactError("artifact_missing") from exc
        except OSError as exc:
            if exc.errno in (errno.ELOOP, getattr(errno, "EMLINK", -1)):
                raise _ArtifactError("path_escape") from exc
            raise _ArtifactError("artifact_read_error", is_gap=True) from exc

        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise _ArtifactError("not_regular_file")
            if fcntl is not None and hasattr(os, "O_NONBLOCK"):
                cur_flags = fcntl.fcntl(fd, fcntl.F_GETFL)
                if cur_flags & os.O_NONBLOCK:
                    fcntl.fcntl(fd, fcntl.F_SETFL, cur_flags & ~os.O_NONBLOCK)
        except Exception:
            os.close(fd)
            raise
        return fd
    finally:
        try:
            os.close(dfd)
        except OSError:
            pass


def _field_present(record: dict[str, Any], field: str) -> bool:
    if field not in record:
        return False
    val = record[field]
    if val is None:
        return False
    if isinstance(val, str) and not val.strip():
        return False
    return True


def _verify_file_format(
    fd: int, *, max_bytes: int, deadline: float
) -> tuple[str, int, int, int]:
    reader = _HashingLimitedReader(fd, max_bytes=max_bytes, deadline=deadline)
    with reader:
        buf = bytearray(CHUNK_SIZE)
        while reader.readinto(buf) > 0:
            pass
        return reader.hexdigest(), reader.size_bytes, (1 if reader.size_bytes > 0 else 0), 0


def _bounded_line_iter(
    text_stream: io.TextIOWrapper, *, max_chars: int, deadline: float, error_code: str
):
    while True:
        if time.monotonic() > deadline:
            raise _VerifyTimeout()
        raw_line = text_stream.readline(max_chars + 1)
        if not raw_line:
            break
        if len(raw_line) > max_chars and not raw_line.endswith(("\n", "\r")):
            raise _ArtifactError(error_code)
        yield raw_line


def _verify_jsonl_format(
    fd: int, *, max_bytes: int, required_fields: list[str], deadline: float
) -> tuple[str, int, int, int]:
    reader = _HashingLimitedReader(fd, max_bytes=max_bytes, deadline=deadline)
    records = 0
    missing_fields_count = 0
    with io.BufferedReader(reader, buffer_size=CHUNK_SIZE) as raw_buf:
        text_stream = io.TextIOWrapper(raw_buf, encoding="utf-8", errors="strict")
        try:
            for raw_line in _bounded_line_iter(
                text_stream,
                max_chars=MAX_JSONL_LINE_CHARS,
                deadline=deadline,
                error_code="invalid_jsonl",
            ):
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except (ValueError, RecursionError) as exc:
                    raise _ArtifactError("invalid_jsonl") from exc
                records += 1
                if required_fields:
                    if not isinstance(obj, dict):
                        raise _ArtifactError("invalid_jsonl")
                    if any(not _field_present(obj, f) for f in required_fields):
                        missing_fields_count += 1
        except UnicodeDecodeError as exc:
            raise _ArtifactError("invalid_jsonl") from exc
        finally:
            text_stream.detach()
        return reader.hexdigest(), reader.size_bytes, records, missing_fields_count


def _verify_csv_format(
    fd: int, *, max_bytes: int, required_fields: list[str], deadline: float
) -> tuple[str, int, int, int]:
    reader = _HashingLimitedReader(fd, max_bytes=max_bytes, deadline=deadline)
    records = 0
    missing_fields_count = 0
    with io.BufferedReader(reader, buffer_size=CHUNK_SIZE) as raw_buf:
        text_stream = io.TextIOWrapper(raw_buf, encoding="utf-8-sig", errors="strict", newline="")
        try:
            csv_reader = csv.reader(
                _bounded_line_iter(
                    text_stream,
                    max_chars=MAX_CSV_LINE_CHARS,
                    deadline=deadline,
                    error_code="invalid_csv",
                )
            )
            try:
                header = next(csv_reader)
            except StopIteration:
                header = None
            if header is None:
                if required_fields:
                    missing_fields_count += 1
                return reader.hexdigest(), reader.size_bytes, 0, missing_fields_count
            if len(header) > MAX_CSV_COLUMNS:
                raise _ArtifactError("invalid_csv")
            header_names = [col.strip() for col in header]
            if not header_names or len(set(header_names)) != len(header_names):
                raise _ArtifactError("invalid_csv")
            req_indices: list[int] = []
            for rf in required_fields:
                if rf not in header_names:
                    raise _ArtifactError("missing_required_fields")
                req_indices.append(header_names.index(rf))
            expected_len = len(header_names)
            for row in csv_reader:
                if time.monotonic() > deadline:
                    raise _VerifyTimeout()
                if not row or all(cell == "" for cell in row):
                    continue
                if len(row) != expected_len:
                    raise _ArtifactError("invalid_csv")
                records += 1
                if req_indices and any(not row[idx].strip() for idx in req_indices):
                    missing_fields_count += 1
        except (UnicodeDecodeError, csv.Error) as exc:
            raise _ArtifactError("invalid_csv") from exc
        finally:
            text_stream.detach()
        return reader.hexdigest(), reader.size_bytes, records, missing_fields_count


def _verify_json_format(
    fd: int, *, max_bytes: int, required_fields: list[str], deadline: float
) -> tuple[str, int, int, int]:
    reader = _HashingLimitedReader(
        fd, max_bytes=max_bytes, deadline=deadline, parse_limit=JSON_MAX_PARSE_BYTES
    )
    with io.BufferedReader(reader, buffer_size=CHUNK_SIZE) as raw_buf:
        raw_bytes = raw_buf.read()
    try:
        data = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise _ArtifactError("invalid_json") from exc

    missing_fields_count = 0
    if isinstance(data, list):
        records = len(data)
        if required_fields:
            for item in data:
                if time.monotonic() > deadline:
                    raise _VerifyTimeout()
                if not isinstance(item, dict):
                    raise _ArtifactError("invalid_json")
                if any(not _field_present(item, f) for f in required_fields):
                    missing_fields_count += 1
    elif isinstance(data, dict):
        records = 1
        if required_fields and any(not _field_present(data, f) for f in required_fields):
            missing_fields_count = 1
    else:
        if required_fields:
            raise _ArtifactError("invalid_json")
        records = 1
    return reader.hexdigest(), reader.size_bytes, records, missing_fields_count


def _verify_parquet_format(
    fd: int, *, max_bytes: int, required_fields: list[str], deadline: float
) -> tuple[str, int, int, int]:
    if not parquet_support_available():
        os.close(fd)
        raise _ArtifactError("parquet_verifier_unavailable", is_gap=True)
    # 复用已通过 O_NOFOLLOW 打开的 fd 完成流式哈希与 Parquet 解析，消除按路径重开 TOCTOU
    hasher = hashlib.sha256()
    size_bytes = 0
    fd_owned = True
    try:
        while True:
            if time.monotonic() > deadline:
                raise _VerifyTimeout()
            chunk = os.read(fd, CHUNK_SIZE)
            if not chunk:
                break
            size_bytes += len(chunk)
            if size_bytes > max_bytes:
                raise _SizeLimitExceeded()
            hasher.update(chunk)
        if size_bytes == 0:
            raise _ArtifactError("invalid_parquet")
        st_after = os.fstat(fd)
        if not stat.S_ISREG(st_after.st_mode) or st_after.st_size != size_bytes:
            raise _ArtifactError("artifact_read_error", is_gap=True)
        os.lseek(fd, 0, os.SEEK_SET)
        digest = "sha256:" + hasher.hexdigest()

        import pyarrow.parquet as pq  # type: ignore[import-not-found]

        fd_owned = False
        with os.fdopen(fd, "rb") as fobj:
            try:
                pf = pq.ParquetFile(fobj)
                meta = pf.metadata
                records = int(meta.num_rows)
                col_names = list(pf.schema_arrow.names)
                missing_fields_count = 0
                for rf in required_fields:
                    if rf not in col_names:
                        raise _ArtifactError("missing_required_fields")
                    col_idx = col_names.index(rf)
                    for rg_idx in range(meta.num_row_groups):
                        if time.monotonic() > deadline:
                            raise _VerifyTimeout()
                        stats = meta.row_group(rg_idx).column(col_idx).statistics
                        if stats is not None and stats.has_null_count:
                            if stats.null_count and stats.null_count > 0:
                                missing_fields_count += int(stats.null_count)
                        else:
                            # 列统计缺失时 fail-closed：回退读列统计实际 null_count，绝不静默放行
                            col_tbl = pf.read_row_group(rg_idx, columns=[rf])
                            missing_fields_count += int(col_tbl.column(0).null_count)
            except (_ArtifactError, _VerifyTimeout):
                raise
            except Exception as exc:
                raise _ArtifactError("invalid_parquet") from exc
        return digest, size_bytes, records, missing_fields_count
    finally:
        if fd_owned:
            try:
                os.close(fd)
            except OSError:
                pass


def verify_single_artifact(
    run_dir: Path,
    spec: dict[str, Any],
    *,
    deadline: float,
) -> dict[str, Any]:
    aid = spec["id"]
    rel_path = spec["resolved_relative_path"]
    fmt = spec["format"]
    required_fields = list(spec.get("required_fields") or [])
    min_records = int(spec["min_records"])
    max_bytes = int(spec["max_bytes"])

    base_item = {
        "id": aid,
        "resolved_relative_path": rel_path,
        "format": fmt,
        "sha256": None,
        "size_bytes": None,
        "record_count": None,
        "min_records": min_records,
        "missing_fields_count": 0,
        "error_code": None,
    }

    try:
        fd = _safe_open_regular_file(run_dir, rel_path)
    except _ArtifactError as exc:
        return {
            **base_item,
            "status": "gap" if exc.is_gap else "failed",
            "error_code": exc.code,
        }

    try:
        if fmt == "file":
            digest, size_bytes, records, missing_fields = _verify_file_format(
                fd, max_bytes=max_bytes, deadline=deadline
            )
        elif fmt == "jsonl":
            digest, size_bytes, records, missing_fields = _verify_jsonl_format(
                fd, max_bytes=max_bytes, required_fields=required_fields, deadline=deadline
            )
        elif fmt == "csv":
            digest, size_bytes, records, missing_fields = _verify_csv_format(
                fd, max_bytes=max_bytes, required_fields=required_fields, deadline=deadline
            )
        elif fmt == "json":
            digest, size_bytes, records, missing_fields = _verify_json_format(
                fd, max_bytes=max_bytes, required_fields=required_fields, deadline=deadline
            )
        elif fmt == "parquet":
            digest, size_bytes, records, missing_fields = _verify_parquet_format(
                fd, max_bytes=max_bytes, required_fields=required_fields, deadline=deadline
            )
        else:
            os.close(fd)
            return {**base_item, "status": "gap", "error_code": "unsupported_format"}
    except _SizeLimitExceeded:
        return {**base_item, "status": "failed", "error_code": "max_bytes_exceeded"}
    except _JsonTooLarge:
        return {**base_item, "status": "failed", "error_code": "json_too_large"}
    except _VerifyTimeout:
        return {**base_item, "status": "gap", "error_code": "verify_timeout"}
    except _ArtifactError as exc:
        return {
            **base_item,
            "status": "gap" if exc.is_gap else "failed",
            "error_code": exc.code,
        }

    item = {
        **base_item,
        "sha256": digest,
        "size_bytes": size_bytes,
        "record_count": records,
        "missing_fields_count": missing_fields,
    }
    if missing_fields > 0:
        return {**item, "status": "failed", "error_code": "missing_required_fields"}
    if records < min_records:
        return {**item, "status": "failed", "error_code": "min_records_not_met"}
    return {**item, "status": "passed", "error_code": None}


def verify_run_artifacts(
    run_dir: str | Path,
    artifact_contract: dict[str, Any],
    *,
    time_budget_sec: float = DEFAULT_TIME_BUDGET_SEC,
) -> dict[str, Any]:
    """独立只读核验单次运行冻结契约下的全部声明产物，返回脱敏结构化摘要。"""
    specs = validate_frozen_artifact_contract(artifact_contract)
    target_dir = Path(run_dir)
    if not target_dir.exists() or not target_dir.is_dir():
        return {
            "status": "gap",
            "artifacts": [],
            "failures": [],
            "gaps": ["artifact_root_unavailable"],
        }

    # 读取期间持有目录共享锁（LOCK_SH），阻止并发 GC 删除正在核验中的产物目录
    lock_fd: int | None = None
    if fcntl is not None:
        try:
            lock_fd = os.open(
                str(target_dir.resolve(strict=True)),
                os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0),
            )
            fcntl.flock(lock_fd, fcntl.LOCK_SH)
        except OSError:
            if lock_fd is not None:
                try:
                    os.close(lock_fd)
                except OSError:
                    pass
                lock_fd = None
            return {
                "status": "gap",
                "artifacts": [],
                "failures": [],
                "gaps": ["artifact_root_unavailable"],
            }

    try:
        deadline = time.monotonic() + max(0.2, float(time_budget_sec))
        results: list[dict[str, Any]] = []
        failures: list[str] = []
        gaps: list[str] = []

        for spec in specs:
            res = verify_single_artifact(target_dir, spec, deadline=deadline)
            results.append(res)
            aid = res["id"]
            err = res["error_code"]
            if res["status"] == "failed" and err:
                failures.append(f"artifact.{aid}.{err}")
            elif res["status"] == "gap" and err:
                gaps.append(f"artifact.{aid}.{err}")

        if failures:
            overall = "failed"
        elif gaps:
            overall = "gap"
        else:
            overall = "passed"
        return {
            "status": overall,
            "artifacts": results,
            "failures": sorted(set(failures)),
            "gaps": sorted(set(gaps)),
        }
    finally:
        if lock_fd is not None:
            try:
                os.close(lock_fd)
            except OSError:
                pass


def _redact_preview_str(text: str) -> str:
    if PARAM_SECRET_VALUE_RE.search(text) or _PREVIEW_EXTRA_SECRET_RE.search(text):
        return "[redacted]"
    if len(text) > PREVIEW_MAX_CELL_CHARS:
        return text[:PREVIEW_MAX_CELL_CHARS] + "…"
    return text


def _redact_preview_value(value: Any, *, depth: int = 0) -> Any:
    if depth >= 4:
        return "[nested]"
    if value is None or type(value) in (bool, int, float):
        return value
    if isinstance(value, str):
        return _redact_preview_str(value)
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for idx, (k, v) in enumerate(value.items()):
            if idx >= 32:
                out["_truncated_keys"] = True
                break
            full_key = str(k)
            ks = full_key[:64]
            if PARAM_SENSITIVE_KEY_RE.search(full_key):
                out[ks] = "[redacted]"
            else:
                out[ks] = _redact_preview_value(v, depth=depth + 1)
        return out
    if isinstance(value, list):
        items = [_redact_preview_value(v, depth=depth + 1) for v in value[:16]]
        if len(value) > 16:
            items.append("[truncated]")
        return items
    return _redact_preview_str(str(value))


def safe_artifact_filename(relative_path: str, artifact_id: str) -> str:
    leaf = Path(relative_path).name
    cleaned = _SAFE_FILENAME_RE.sub("_", leaf).strip("._-")[:96]
    if cleaned:
        return cleaned
    safe_aid = _SAFE_FILENAME_RE.sub("_", artifact_id).strip("._-")[:64] or "artifact"
    return f"{safe_aid}.bin"


def _open_dir_shared_lock(target_dir: Path) -> int | None:
    if fcntl is None:
        return None
    lock_fd: int | None = None
    try:
        lock_fd = os.open(
            str(target_dir.resolve(strict=True)),
            os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0),
        )
        fcntl.flock(lock_fd, fcntl.LOCK_SH)
        return lock_fd
    except OSError:
        if lock_fd is not None:
            try:
                os.close(lock_fd)
            except OSError:
                pass
        raise


def preview_run_artifact(
    run_dir: str | Path,
    spec: dict[str, Any],
    *,
    max_rows: int = PREVIEW_MAX_ROWS_DEFAULT,
    time_budget_sec: float = 5.0,
) -> dict[str, Any]:
    """持目录共享锁安全读取冻结产物前 N 行并严格脱敏（防符号链接逃逸、防 OOM 与防凭据泄露）。"""
    specs = validate_frozen_artifact_contract({"artifacts": [spec]})
    clean_spec = specs[0]
    aid = clean_spec["id"]
    rel_path = clean_spec["resolved_relative_path"]
    fmt = clean_spec["format"]
    limit = max(1, min(PREVIEW_MAX_ROWS_LIMIT, int(max_rows)))
    target_dir = Path(run_dir)

    try:
        lock_fd = _open_dir_shared_lock(target_dir)
    except OSError:
        return {
            "ok": False,
            "status_code": 404,
            "error": "artifact_not_found",
            "id": aid,
        }

    try:
        try:
            fd = _safe_open_regular_file(target_dir, rel_path)
        except _ArtifactError as exc:
            status_code = 404 if exc.code in ("artifact_missing", "artifact_root_unavailable") else 400
            err_code = "artifact_not_found" if exc.code == "artifact_missing" else exc.code
            return {
                "ok": False,
                "status_code": status_code,
                "error": err_code,
                "id": aid,
            }

        fd_owned = True
        try:
            st = os.fstat(fd)
            size_bytes = int(st.st_size)
            if fmt in ("parquet", "file"):
                return {
                    "ok": True,
                    "id": aid,
                    "format": fmt,
                    "resolved_relative_path": rel_path,
                    "size_bytes": size_bytes,
                    "preview_supported": False,
                    "reason": "binary_format_not_previewable",
                    "rows": [],
                    "truncated": False,
                    "redacted": True,
                }

            deadline = time.monotonic() + max(0.5, float(time_budget_sec))
            rows: list[Any] = []
            truncated = False

            if fmt == "jsonl":
                reader = _HashingLimitedReader(fd, max_bytes=PREVIEW_MAX_BYTES, deadline=deadline)
                fd_owned = False
                try:
                    with io.BufferedReader(reader, buffer_size=CHUNK_SIZE) as raw_buf:
                        text_stream = io.TextIOWrapper(raw_buf, encoding="utf-8", errors="replace")
                        try:
                            for raw_line in _bounded_line_iter(
                                text_stream,
                                max_chars=MAX_JSONL_LINE_CHARS,
                                deadline=deadline,
                                error_code="invalid_jsonl",
                            ):
                                line = raw_line.strip()
                                if not line:
                                    continue
                                if len(rows) >= limit:
                                    truncated = True
                                    break
                                try:
                                    obj = json.loads(line)
                                except (ValueError, RecursionError):
                                    rows.append({"_raw_parse_error": True})
                                else:
                                    rows.append(_redact_preview_value(obj))
                        except _SizeLimitExceeded:
                            truncated = True
                        finally:
                            text_stream.detach()
                finally:
                    reader.close()
            elif fmt == "csv":
                reader = _HashingLimitedReader(fd, max_bytes=PREVIEW_MAX_BYTES, deadline=deadline)
                fd_owned = False
                try:
                    with io.BufferedReader(reader, buffer_size=CHUNK_SIZE) as raw_buf:
                        text_stream = io.TextIOWrapper(
                            raw_buf, encoding="utf-8-sig", errors="replace", newline=""
                        )
                        try:
                            csv_reader = csv.DictReader(text_stream)
                            for idx, row in enumerate(csv_reader):
                                if time.monotonic() > deadline:
                                    truncated = True
                                    break
                                if idx >= limit:
                                    truncated = True
                                    break
                                clean_row = {
                                    str(k).strip(): v for k, v in row.items() if k is not None
                                }
                                rows.append(_redact_preview_value(clean_row))
                        except (_SizeLimitExceeded, csv.Error):
                            truncated = True
                        finally:
                            text_stream.detach()
                finally:
                    reader.close()
            elif fmt == "json":
                if size_bytes > PREVIEW_MAX_BYTES:
                    return {
                        "ok": True,
                        "id": aid,
                        "format": fmt,
                        "resolved_relative_path": rel_path,
                        "size_bytes": size_bytes,
                        "preview_supported": False,
                        "reason": "json_preview_too_large",
                        "rows": [],
                        "truncated": True,
                        "redacted": True,
                    }
                reader = _HashingLimitedReader(fd, max_bytes=PREVIEW_MAX_BYTES, deadline=deadline)
                fd_owned = False
                try:
                    with reader:
                        raw = reader.read()
                except _SizeLimitExceeded:
                    return {
                        "ok": True,
                        "id": aid,
                        "format": fmt,
                        "resolved_relative_path": rel_path,
                        "size_bytes": size_bytes,
                        "preview_supported": False,
                        "reason": "json_preview_too_large",
                        "rows": [],
                        "truncated": True,
                        "redacted": True,
                    }
                finally:
                    reader.close()
                try:
                    parsed = json.loads(raw.decode("utf-8", errors="replace"))
                except (ValueError, RecursionError):
                    return {
                        "ok": False,
                        "status_code": 422,
                        "error": "invalid_json",
                        "id": aid,
                    }
                if isinstance(parsed, list):
                    truncated = len(parsed) > limit
                    rows = [_redact_preview_value(item) for item in parsed[:limit]]
                else:
                    rows = [_redact_preview_value(parsed)]
            else:
                return {
                    "ok": False,
                    "status_code": 400,
                    "error": "unsupported_format",
                    "id": aid,
                }

            return {
                "ok": True,
                "id": aid,
                "format": fmt,
                "resolved_relative_path": rel_path,
                "size_bytes": size_bytes,
                "preview_supported": True,
                "rows": rows,
                "truncated": truncated,
                "redacted": True,
            }
        except _VerifyTimeout:
            return {
                "ok": False,
                "status_code": 504,
                "error": "preview_timeout",
                "id": aid,
            }
        finally:
            if fd_owned:
                try:
                    os.close(fd)
                except OSError:
                    pass
    finally:
        if lock_fd is not None:
            try:
                os.close(lock_fd)
            except OSError:
                pass


def read_run_artifact_bytes(
    run_dir: str | Path,
    spec: dict[str, Any],
    *,
    max_bytes: int = DOWNLOAD_MAX_BYTES,
    time_budget_sec: float = 10.0,
) -> dict[str, Any]:
    """持目录共享锁安全读取有界产物原始字节并实时计算 SHA-256（防符号链接与 OOM）。"""
    specs = validate_frozen_artifact_contract({"artifacts": [spec]})
    clean_spec = specs[0]
    aid = clean_spec["id"]
    rel_path = clean_spec["resolved_relative_path"]
    cap = min(max(1, int(max_bytes)), int(clean_spec["max_bytes"]))
    target_dir = Path(run_dir)

    try:
        lock_fd = _open_dir_shared_lock(target_dir)
    except OSError:
        return {"ok": False, "status_code": 404, "error": "artifact_not_found"}

    try:
        try:
            fd = _safe_open_regular_file(target_dir, rel_path)
        except _ArtifactError as exc:
            status_code = 404 if exc.code in ("artifact_missing", "artifact_root_unavailable") else 400
            err_code = "artifact_not_found" if exc.code == "artifact_missing" else exc.code
            return {"ok": False, "status_code": status_code, "error": err_code}

        fd_owned = True
        try:
            st = os.fstat(fd)
            if st.st_size > cap:
                return {
                    "ok": False,
                    "status_code": 413,
                    "error": "artifact_too_large_for_download",
                }
            deadline = time.monotonic() + max(1.0, float(time_budget_sec))
            reader = _HashingLimitedReader(fd, max_bytes=cap, deadline=deadline)
            fd_owned = False
            try:
                with reader:
                    chunks: list[bytes] = []
                    while True:
                        chunk = reader.read(CHUNK_SIZE)
                        if not chunk:
                            break
                        chunks.append(chunk)
                    content = b"".join(chunks)
                    return {
                        "ok": True,
                        "content": content,
                        "sha256": reader.hexdigest(),
                        "size_bytes": reader.size_bytes,
                        "filename": safe_artifact_filename(rel_path, aid),
                    }
            finally:
                reader.close()
        except _SizeLimitExceeded:
            return {
                "ok": False,
                "status_code": 413,
                "error": "artifact_too_large_for_download",
            }
        except _VerifyTimeout:
            return {"ok": False, "status_code": 504, "error": "artifact_download_timeout"}
        finally:
            if fd_owned:
                try:
                    os.close(fd)
                except OSError:
                    pass
    finally:
        if lock_fd is not None:
            try:
                os.close(lock_fd)
            except OSError:
                pass


def _iter_artifact_run_dirs(root: str | Path, *, node_id: str | None = None) -> list[Path]:
    """安全遍历 <root>/[node_id/]<control_run_id> 目录，不跟随符号链接。"""
    base = Path(root)
    try:
        if not base.is_dir() or base.is_symlink():
            return []
    except OSError:
        return []

    run_dirs: list[Path] = []
    if node_id is not None:
        if not isinstance(node_id, str) or not _NODE_ID_RE.fullmatch(node_id):
            return []
        node_dir = base / node_id
        try:
            if not node_dir.is_dir() or node_dir.is_symlink():
                return []
            for item in node_dir.iterdir():
                if not item.is_symlink() and item.is_dir() and _CONTROL_RUN_ID_RE.fullmatch(item.name):
                    run_dirs.append(item)
        except OSError:
            return []
        return run_dirs

    try:
        for entry in base.iterdir():
            if entry.is_symlink() or not entry.is_dir() or entry.name == "_checkpoints":
                continue
            if _CONTROL_RUN_ID_RE.fullmatch(entry.name):
                run_dirs.append(entry)
            elif _NODE_ID_RE.fullmatch(entry.name):
                try:
                    for child in entry.iterdir():
                        if (
                            not child.is_symlink()
                            and child.is_dir()
                            and _CONTROL_RUN_ID_RE.fullmatch(child.name)
                        ):
                            run_dirs.append(child)
                except OSError:
                    continue
    except OSError:
        return []
    return run_dirs


def _iter_artifact_epoch_dirs(
    root: str | Path, *, node_id: str | None = None
) -> list[tuple[str, int, Path]]:
    out: list[tuple[str, int, Path]] = []
    for run_dir in _iter_artifact_run_dirs(root, node_id=node_id):
        control_run_id = run_dir.name
        try:
            for item in run_dir.iterdir():
                if (
                    item.is_symlink()
                    or not item.is_dir()
                    or not _EPOCH_DIR_RE.fullmatch(item.name)
                ):
                    continue
                epoch = int(item.name)
                if 1 <= epoch <= MAX_OWNER_EPOCH:
                    out.append((control_run_id, epoch, item))
        except OSError:
            continue
    return out


def _artifact_dir_size_and_mtime(target: Path) -> tuple[int, float]:
    """不跟随符号链接地计算目录总字节与最新 mtime。"""
    st_root = os.lstat(target)
    total = 0
    latest = st_root.st_mtime
    for dirpath, dirnames, filenames in os.walk(target, followlinks=False):
        # 过滤掉目录级 symlink 避免统计或遍历外部路径
        kept_dirs: list[str] = []
        for dname in dirnames:
            dp = os.path.join(dirpath, dname)
            try:
                dst = os.lstat(dp)
            except OSError:
                continue
            if stat.S_ISLNK(dst.st_mode):
                continue
            if dst.st_mtime > latest:
                latest = dst.st_mtime
            kept_dirs.append(dname)
        dirnames[:] = kept_dirs
        for fname in filenames:
            fp = os.path.join(dirpath, fname)
            try:
                fst = os.lstat(fp)
            except OSError:
                continue
            if stat.S_ISREG(fst.st_mode):
                total += fst.st_size
            if fst.st_mtime > latest:
                latest = fst.st_mtime
    return total, latest


def artifact_storage_usage(root: str | Path, *, node_id: str | None = None) -> tuple[int, int]:
    """返回当前产物隔离根目录下的 (实例目录数, 总字节数)，不跟随符号链接。"""
    dirs = 0
    total_bytes = 0
    for _, _, epoch_dir in _iter_artifact_epoch_dirs(root, node_id=node_id):
        try:
            size, _ = _artifact_dir_size_and_mtime(epoch_dir)
        except OSError:
            continue
        dirs += 1
        total_bytes += size
    return dirs, total_bytes


def _cleanup_stale_artifact_tombstones(root: str | Path, *, node_id: str | None = None) -> None:
    """清理先前进程异常中断遗留的 .gc-deleting-* 墓碑目录（持非阻塞排他锁后删除）。"""
    for run_dir in _iter_artifact_run_dirs(root, node_id=node_id):
        try:
            for item in run_dir.iterdir():
                if item.is_symlink() or not item.is_dir() or not item.name.startswith(".gc-deleting-"):
                    continue
                fd: int | None = None
                try:
                    fd = os.open(
                        str(item),
                        os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0),
                    )
                    if fcntl is not None:
                        try:
                            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except BlockingIOError:
                            continue
                    shutil.rmtree(item, ignore_errors=True)
                except OSError:
                    continue
                finally:
                    if fd is not None:
                        try:
                            os.close(fd)
                        except OSError:
                            pass
        except OSError:
            continue


def prune_artifact_directories(
    root: str | Path,
    *,
    node_id: str | None = None,
    max_total_bytes: int | None = None,
    max_age_seconds: float | None = None,
    min_grace_seconds: float = DEFAULT_ARTIFACT_MIN_GRACE_SECONDS,
    protected_runs: set[tuple[str, int]] | frozenset[tuple[str, int]] | None = None,
    active_checker: Callable[[str, int], bool] | None = None,
    now: float | None = None,
) -> dict[str, int]:
    """按保留时长与磁盘上限安全清理已退出且过宽限期的历史产物目录。

    安全保证：
    1. 绝不删除 protected_runs、active_checker 命中（含异常 fail-closed）或处于 min_grace_seconds 宽限期内的目录。
    2. 持有目录非阻塞排他锁（LOCK_EX | LOCK_NB），与 verify_run_artifacts() 的共享锁互斥，防核验中误删。
    3. 复核 dev/ino 与 mtime 未刷新后，先原子改名为 .gc-deleting-* 墓碑目录再递归删除。
    """
    now_ts = time.time() if now is None else float(now)
    grace = max(0.0, float(min_grace_seconds))
    protected = protected_runs or frozenset()
    _cleanup_stale_artifact_tombstones(root, node_id=node_id)

    removed_dirs = 0
    freed_bytes = 0
    skipped_protected = 0
    protected_dirs = 0
    protected_bytes = 0
    candidates: list[tuple[float, str, int, Path, int]] = []

    def _is_protected(run_id: str, epoch: int) -> bool:
        if (run_id, epoch) in protected:
            return True
        if active_checker is not None:
            try:
                if active_checker(run_id, epoch):
                    return True
            except Exception:
                # fail-closed：活跃态/控制端探针异常时宁可保留，绝不误删
                return True
        return False

    for run_id, epoch, epoch_dir in _iter_artifact_epoch_dirs(root, node_id=node_id):
        try:
            size, latest_mtime = _artifact_dir_size_and_mtime(epoch_dir)
        except OSError:
            continue
        if _is_protected(run_id, epoch) or (now_ts - latest_mtime) <= grace:
            skipped_protected += 1
            protected_dirs += 1
            protected_bytes += size
            continue
        candidates.append((latest_mtime, run_id, epoch, epoch_dir, size))

    def _delete_dir(
        run_id: str,
        epoch: int,
        target: Path,
        *,
        expected_mtime: float,
        require_age_check: bool,
    ) -> tuple[str, int]:
        if _is_protected(run_id, epoch):
            return "protected", 0
        try:
            fd = os.open(
                str(target),
                os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0),
            )
        except FileNotFoundError:
            return "already_gone", 0
        except OSError:
            return "error", 0
        try:
            if fcntl is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return "protected", 0
            fd_stat = os.fstat(fd)
            try:
                live_stat = os.lstat(target)
            except FileNotFoundError:
                return "already_gone", 0
            if fd_stat.st_dev != live_stat.st_dev or fd_stat.st_ino != live_stat.st_ino:
                return "protected", 0
            fresh_size, fresh_mtime = _artifact_dir_size_and_mtime(target)
            if fresh_mtime > expected_mtime + 1e-6 or (now_ts - fresh_mtime) <= grace:
                return "protected", fresh_size
            if (
                require_age_check
                and max_age_seconds is not None
                and (now_ts - fresh_mtime) <= max_age_seconds
            ):
                return "protected", fresh_size
            tombstone = target.parent / f".gc-deleting-{target.name}-{uuid4().hex[:8]}"
            os.rename(target, tombstone)
            shutil.rmtree(tombstone)
            try:
                target.parent.rmdir()
            except OSError:
                pass
            return "deleted", fresh_size
        except FileNotFoundError:
            return "already_gone", 0
        except OSError:
            return "error", 0
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    survivors: list[tuple[float, str, int, Path, int]] = []
    # 阶段 1：按 max_age_seconds 清理超龄产物目录
    for mtime, run_id, epoch, target, size in sorted(
        candidates, key=lambda item: (item[0], str(item[3]))
    ):
        if max_age_seconds is not None and (now_ts - mtime) > max_age_seconds:
            status, actual_size = _delete_dir(
                run_id, epoch, target, expected_mtime=mtime, require_age_check=True
            )
            if status == "deleted":
                removed_dirs += 1
                freed_bytes += actual_size or size
                continue
            if status == "already_gone":
                continue
            if status == "protected":
                skipped_protected += 1
                protected_dirs += 1
                protected_bytes += actual_size or size
                continue
            survivors.append((mtime, run_id, epoch, target, size))
        else:
            survivors.append((mtime, run_id, epoch, target, size))

    # 阶段 2：若仍超 max_total_bytes 水位，按最老 mtime 逐个清理非保护且过宽限期的目录
    total_remaining = protected_bytes + sum(item[4] for item in survivors)
    kept: list[tuple[float, str, int, Path, int]] = []
    for mtime, run_id, epoch, target, size in survivors:
        if max_total_bytes is not None and total_remaining > max_total_bytes:
            status, actual_size = _delete_dir(
                run_id, epoch, target, expected_mtime=mtime, require_age_check=False
            )
            if status == "deleted":
                removed_dirs += 1
                freed = actual_size or size
                freed_bytes += freed
                total_remaining = max(0, total_remaining - size)
                continue
            if status == "already_gone":
                total_remaining = max(0, total_remaining - size)
                continue
            if status == "protected":
                skipped_protected += 1
                protected_dirs += 1
                protected_bytes += actual_size or size
                continue
        kept.append((mtime, run_id, epoch, target, size))

    remaining_dirs = protected_dirs + len(kept)
    remaining_bytes = protected_bytes + sum(item[4] for item in kept)
    return {
        "removed_dirs": removed_dirs,
        "freed_bytes": freed_bytes,
        "remaining_dirs": remaining_dirs,
        "remaining_bytes": remaining_bytes,
        "skipped_protected": skipped_protected,
    }

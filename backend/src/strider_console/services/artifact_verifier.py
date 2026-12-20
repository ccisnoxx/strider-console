"""独立只读脚本产物核验引擎（纯标准库、零数据库依赖、绝不导入业务代码）。

核心安全与可靠性保证：
1. 路径强隔离：逐级拒绝符号链接、POSIX O_NOFOLLOW 打开、fstat S_ISREG 校验与 realpath 前缀确认。
2. 流式防 DoS：64 KiB 分块流式计算 SHA-256 与字节上限，超 max_bytes 或 time_budget 立即中止。
3. 零业务正文回传：仅返回脱敏有界摘要（id、sha256、size_bytes、record_count、error_code）。
4. parquet 采用可选 pyarrow 探针，缺失时 fail-closed 标记 gap（parquet_verifier_unavailable）。
"""

from __future__ import annotations

import csv
import hashlib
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

from strider_console.manifest import PARAM_SECRET_VALUE_RE, PARAM_SENSITIVE_KEY_RE, SAFE_ID_RE
from strider_console.services.artifact_contract import (
    artifact_run_directory,
    parquet_support_available,
    prepare_artifact_run_directory,
    validate_frozen_artifact_contract,
)
from strider_console.services.artifact_io import (
    CHUNK_SIZE,
    _ArtifactError,
    _HashingLimitedReader,
    _JsonTooLarge,
    _SizeLimitExceeded,
    _VerifyTimeout,
    _bounded_line_iter,
    _safe_open_regular_file,
    fcntl,
)

CONTAINER_ARTIFACT_MOUNT = "/var/strider/artifacts"
JSON_MAX_PARSE_BYTES = 64 * 1024 * 1024
MAX_JSONL_LINE_CHARS = 4 * 1024 * 1024
MAX_CSV_LINE_CHARS = 4 * 1024 * 1024
MAX_CSV_COLUMNS = 4096
MAX_OWNER_EPOCH = 999_999_999_999_999_999
DEFAULT_TIME_BUDGET_SEC = 10.0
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
    from strider_console.services.artifact_access import _redact_preview_str as impl
    return impl(text)


def _redact_preview_value(value: Any, *, depth: int = 0) -> Any:
    from strider_console.services.artifact_access import _redact_preview_value as impl
    return impl(value, depth=depth)


def safe_artifact_filename(relative_path: str, artifact_id: str) -> str:
    from strider_console.services.artifact_access import safe_artifact_filename as impl
    return impl(relative_path, artifact_id)


def _open_dir_shared_lock(target_dir: Path) -> int | None:
    from strider_console.services.artifact_access import _open_dir_shared_lock as impl
    return impl(target_dir)


def preview_run_artifact(
    run_dir: str | Path,
    spec: dict[str, Any],
    *,
    max_rows: int = PREVIEW_MAX_ROWS_DEFAULT,
    time_budget_sec: float = 5.0,
) -> dict[str, Any]:
    from strider_console.services import artifact_access

    # Preserve the historical monkeypatch/configuration seam on artifact_verifier.
    artifact_access.PREVIEW_MAX_BYTES = PREVIEW_MAX_BYTES
    artifact_access.PREVIEW_MAX_ROWS_DEFAULT = PREVIEW_MAX_ROWS_DEFAULT
    artifact_access.PREVIEW_MAX_ROWS_LIMIT = PREVIEW_MAX_ROWS_LIMIT
    impl = artifact_access.preview_run_artifact
    return impl(run_dir, spec, max_rows=max_rows, time_budget_sec=time_budget_sec)


def read_run_artifact_bytes(
    run_dir: str | Path,
    spec: dict[str, Any],
    *,
    max_bytes: int = DOWNLOAD_MAX_BYTES,
    time_budget_sec: float = 10.0,
) -> dict[str, Any]:
    from strider_console.services import artifact_access

    # Preserve the historical monkeypatch/configuration seam on artifact_verifier.
    artifact_access.DOWNLOAD_MAX_BYTES = DOWNLOAD_MAX_BYTES
    impl = artifact_access.read_run_artifact_bytes
    return impl(run_dir, spec, max_bytes=max_bytes, time_budget_sec=time_budget_sec)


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

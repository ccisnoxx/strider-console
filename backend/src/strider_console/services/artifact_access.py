"""Artifact preview/download access layer.

The verifier keeps contract validation and checksum verification separate from API-facing
preview and download coordination. Its low-level dependencies come from artifact_io,
so importing this module does not load the verifier coordinator.
"""
from __future__ import annotations

import csv
import io
import json
import os
import re
import time
from pathlib import Path
from typing import Any

from strider_console.manifest import PARAM_SECRET_VALUE_RE, PARAM_SENSITIVE_KEY_RE
from strider_console.services.artifact_contract import validate_frozen_artifact_contract
from strider_console.services.artifact_io import (
    CHUNK_SIZE,
    _ArtifactError,
    _HashingLimitedReader,
    _SizeLimitExceeded,
    _VerifyTimeout,
    _bounded_line_iter,
    _safe_open_regular_file,
    fcntl,
)

PREVIEW_MAX_ROWS_DEFAULT = 20
PREVIEW_MAX_ROWS_LIMIT = 50
PREVIEW_MAX_CELL_CHARS = 160
PREVIEW_MAX_BYTES = 256 * 1024
DOWNLOAD_MAX_BYTES = 16 * 1024 * 1024
MAX_JSONL_LINE_CHARS = 4 * 1024 * 1024
_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_PREVIEW_EXTRA_SECRET_RE = re.compile(
    r"(?:"
    r"Cookie\s*:\s*\S+"
    r"|(?:Proxy-)?Authorization\s*:\s*\S+"
    r"|-----BEGIN [A-Z0-9 ]+PRIVATE KEY-----"
    r"|[A-Za-z0-9_.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|credential|cookie|dsn)[A-Za-z0-9_.-]*\s*[:=]\s*(?:\"(?:\\\\.|[^\"])*\"|'(?:\\\\.|[^'])*'|\S+)"
    r")",
    re.IGNORECASE,
)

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

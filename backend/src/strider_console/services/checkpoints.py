"""Opt-in 脚本检查点（file_cursor）安全存储、校验、物化与回溯服务。

核心安全与可靠性保证：
1. 路径强隔离：目录创建与文件读取全链路使用 dir_fd + O_DIRECTORY | O_NOFOLLOW + O_NONBLOCK + S_ISREG，
   拒绝任何符号链接与 FIFO 阻塞。
2. 零凭据落库：严格校验 JSON 对象（allow_nan=False、最大深度 8、最大键/节点数 256、有界字节上限），
   命中敏感键名或凭据/Token/Cookie/DSN 正则时标记 INVALID（checkpoint_contains_secret）并拒绝入库。
3. 原子物化：STRIDER_CHECKPOINT_IN 独立目录只读文件（0400 / Docker :ro），STRIDER_CHECKPOINT_OUT 独立可写目录。
4. 明确回溯规则：前序 attempt 若因崩溃未写出新游标（MISSING），可回溯同 run 最近一次 COMMITTED 游标；
   若前序写出损坏或含密游标（INVALID），一律 fail-closed 阻断人工介入，绝不静默回退。
"""

from __future__ import annotations

import errno
import json
import os
import re
import stat
from pathlib import Path
from typing import Any, Callable
from uuid import uuid4

import sqlalchemy as sa

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows fallback
    fcntl = None  # type: ignore[assignment]

from strider_console.manifest import (
    CHECKPOINT_DEFAULT_MAX_BYTES,
    CHECKPOINT_MAX_BYTES_LIMIT,
    CHECKPOINT_MIN_MAX_BYTES,
    PARAM_SECRET_VALUE_RE,
    PARAM_SENSITIVE_KEY_RE,
)
from strider_console.models import run_checkpoint
from strider_console.services import artifact_verifier
from strider_console.services.history import utc_text
from strider_console.services.run_directives import canonical_json_bytes, canonical_json_sha256

CONTAINER_CHECKPOINT_IN_MOUNT = "/var/strider/checkpoint/in"
CONTAINER_CHECKPOINT_OUT_MOUNT = "/var/strider/checkpoint/out"
CHECKPOINT_FILENAME = "cursor.json"
CHECKPOINT_RESERVED_SUBDIR = "_checkpoints"
MAX_CHECKPOINT_JSON_DEPTH = 8
MAX_CHECKPOINT_JSON_NODES = 256
MAX_SUMMARY_KEYS = 12
MAX_SUMMARY_PREVIEW = 6
MAX_PREVIEW_STR_LEN = 64

_CONTROL_RUN_ID_RE = re.compile(r"run_[0-9a-f]{32}")
_NODE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
_EXTRA_SECRET_VAL_RE = re.compile(
    r"(?:"
    r"Cookie\s*:\s*\S+"
    r"|(?:Proxy-)?Authorization\s*:\s*\S+"
    r"|-----BEGIN [A-Z0-9 ]+PRIVATE KEY-----"
    r"|[A-Za-z0-9_.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|credential|dsn)\s*[:=]\s*\S+"
    r")",
    re.IGNORECASE,
)


def resolve_checkpoint_root(
    checkpoint_root: str | Path | None = None,
    *,
    artifact_root: str | Path | None = None,
) -> Path | None:
    """解析检查点根目录：优先显式配置 / CONSOLE_CHECKPOINT_ROOT，否则派生自 artifact_root/_checkpoints。"""
    if checkpoint_root:
        return Path(checkpoint_root).resolve()
    env_cp = os.environ.get("CONSOLE_CHECKPOINT_ROOT", "").strip()
    if env_cp:
        return Path(env_cp).resolve()
    art = artifact_root or os.environ.get("CONSOLE_ARTIFACT_ROOT", "").strip()
    if art:
        return (Path(art).resolve() / CHECKPOINT_RESERVED_SUBDIR).resolve()
    return None


def checkpoint_run_directory(
    root: str | Path,
    control_run_id: str,
    owner_epoch: int,
    *,
    node_id: str | None = None,
) -> Path:
    """计算受控单执行实例检查点目录：<checkpoint_root>/[node_id/]<control_run_id>/<owner_epoch>。"""
    if not isinstance(control_run_id, str) or not _CONTROL_RUN_ID_RE.fullmatch(control_run_id):
        raise ValueError("invalid_control_run_id")
    if type(owner_epoch) is not int or not 1 <= owner_epoch <= artifact_verifier.MAX_OWNER_EPOCH:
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
        raise ValueError("checkpoint_dir_escape")
    return resolved


def _ensure_safe_dir(base: Path, target: Path, *, mode: int = 0o700) -> Path:
    base.mkdir(parents=True, exist_ok=True)
    cur = base
    for seg in target.relative_to(base).parts:
        cur = cur / seg
        if cur.is_symlink():
            raise ValueError("checkpoint_dir_symlink")
        cur.mkdir(exist_ok=True)
    os.chmod(target, mode)
    if not target.resolve().is_relative_to(base):
        raise ValueError("checkpoint_dir_escape")
    return target


def prepare_checkpoint_directories(
    root: str | Path,
    control_run_id: str,
    owner_epoch: int,
    *,
    node_id: str | None = None,
    checkpoint_in: dict[str, Any] | None = None,
) -> tuple[Path | None, Path]:
    """为单次执行准备独立只读输入目录（若为恢复）与独立可写输出目录，返回 (in_dir, out_dir)。

    本地同用户模式沿用严格 0700/0400 权限；Docker 容器模式（node_id 非空）依托单执行独立
    bind-mount 与输入 :ro 挂载隔离，使用跨 UID 兼容权限（in=0755/0444、out=1777），
    避免非 root node-agent 与不同 UID Worker 容器间产生 EACCES 权限冲突。
    """
    docker_mode = node_id is not None
    run_dir_mode = 0o755 if docker_mode else 0o700
    out_dir_mode = 0o1777 if docker_mode else 0o700
    in_dir_mode = 0o755 if docker_mode else 0o700
    in_file_mode = 0o444 if docker_mode else 0o400

    base = Path(root).resolve()
    run_dir = checkpoint_run_directory(base, control_run_id, owner_epoch, node_id=node_id)
    _ensure_safe_dir(base, run_dir, mode=run_dir_mode)
    out_dir = _ensure_safe_dir(base, run_dir / "out", mode=out_dir_mode)

    in_dir: Path | None = None
    if checkpoint_in is not None:
        payload = checkpoint_in.get("payload_json")
        expected_sha = checkpoint_in.get("payload_sha256")
        if not isinstance(payload, dict) or not isinstance(expected_sha, str):
            raise ValueError("checkpoint_directive_invalid")
        raw_bytes = canonical_json_bytes(payload)
        if canonical_json_sha256(payload) != expected_sha:
            raise ValueError("checkpoint_digest_mismatch")
        in_dir = _ensure_safe_dir(base, run_dir / "in", mode=in_dir_mode)
        target_file = in_dir / CHECKPOINT_FILENAME
        if target_file.is_symlink():
            raise ValueError("checkpoint_file_symlink")
        tmp_file = in_dir / f".cursor.{uuid4().hex}.tmp"
        fd = os.open(
            str(tmp_file),
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
            in_file_mode,
        )
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(raw_bytes)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_file, target_file)
            os.chmod(target_file, in_file_mode)
        except BaseException:
            try:
                tmp_file.unlink(missing_ok=True)
            except OSError:
                pass
            raise
    return in_dir, out_dir


def _contains_secret_string(text: str) -> bool:
    return bool(PARAM_SECRET_VALUE_RE.search(text) or _EXTRA_SECRET_VAL_RE.search(text))


def validate_checkpoint_payload(
    data: Any, *, max_bytes: int = CHECKPOINT_DEFAULT_MAX_BYTES
) -> tuple[dict[str, Any] | None, str | None]:
    """校验检查点 JSON 对象结构、深度、节点数、大小与零凭据约束。"""
    if not isinstance(data, dict):
        return None, "checkpoint_invalid_json"
    nodes = 0

    def _walk(val: Any, depth: int) -> str | None:
        nonlocal nodes
        if depth > MAX_CHECKPOINT_JSON_DEPTH:
            return "checkpoint_too_complex"
        nodes += 1
        if nodes > MAX_CHECKPOINT_JSON_NODES:
            return "checkpoint_too_complex"
        if val is None or type(val) in (bool, int):
            return None
        if type(val) is float:
            if not (val == val and abs(val) != float("inf")):
                return "checkpoint_invalid_json"
            return None
        if isinstance(val, str):
            if "\x00" in val:
                return "checkpoint_invalid_json"
            if _contains_secret_string(val):
                return "checkpoint_contains_secret"
            return None
        if isinstance(val, list):
            for item in val:
                err = _walk(item, depth + 1)
                if err is not None:
                    return err
            return None
        if isinstance(val, dict):
            for k, v in val.items():
                if not isinstance(k, str) or not k or len(k) > 128 or "\x00" in k:
                    return "checkpoint_invalid_json"
                if PARAM_SENSITIVE_KEY_RE.search(k):
                    return "checkpoint_contains_secret"
                err = _walk(v, depth + 1)
                if err is not None:
                    return err
            return None
        return "checkpoint_invalid_json"

    err = _walk(data, 1)
    if err is not None:
        return None, err
    try:
        canonical = canonical_json_bytes(data)
    except (TypeError, ValueError):
        return None, "checkpoint_invalid_json"
    if len(canonical) > max_bytes:
        return None, "checkpoint_too_large"
    return data, None


def build_cursor_summary(payload: dict[str, Any]) -> dict[str, Any]:
    """生成用于 UI 展示的有界脱敏检查点摘要（仅含键名与短标量预览）。"""
    keys = sorted(payload.keys())
    preview: dict[str, Any] = {}
    for k in keys:
        if len(preview) >= MAX_SUMMARY_PREVIEW:
            break
        v = payload[k]
        if v is None or type(v) in (bool, int, float):
            preview[k] = v
        elif isinstance(v, str):
            preview[k] = v if len(v) <= MAX_PREVIEW_STR_LEN else v[:MAX_PREVIEW_STR_LEN] + "..."
    return {
        "key_count": len(keys),
        "keys": keys[:MAX_SUMMARY_KEYS],
        "preview": preview,
    }


def _safe_open_checkpoint_file(run_dir: Path) -> int:
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    file_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    root_fd = os.open(str(run_dir), dir_flags)
    out_fd: int | None = None
    try:
        out_fd = os.open("out", dir_flags, dir_fd=root_fd)
        fd = os.open(CHECKPOINT_FILENAME, file_flags, dir_fd=out_fd)
    finally:
        if out_fd is not None:
            try:
                os.close(out_fd)
            except OSError:
                pass
        try:
            os.close(root_fd)
        except OSError:
            pass
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError("checkpoint_unsafe_path")
    except BaseException:
        try:
            os.close(fd)
        except OSError:
            pass
        raise
    return fd


def read_and_validate_checkpoint(
    run_dir: str | Path,
    *,
    max_bytes: int = CHECKPOINT_DEFAULT_MAX_BYTES,
) -> dict[str, Any]:
    """只读读取单次执行写出的 cursor.json，持目录共享锁防 GC 并发冲突，严格执行安全与内容核验。"""
    eff_max = int(max_bytes)
    if not CHECKPOINT_MIN_MAX_BYTES <= eff_max <= CHECKPOINT_MAX_BYTES_LIMIT:
        eff_max = CHECKPOINT_DEFAULT_MAX_BYTES
    base = Path(run_dir)
    if base.is_symlink():
        return {
            "state": "INVALID",
            "payload_json": None,
            "payload_sha256": None,
            "payload_bytes": None,
            "cursor_summary": None,
            "error_code": "checkpoint_unsafe_path",
        }
    if not base.exists():
        return {
            "state": "MISSING",
            "payload_json": None,
            "payload_sha256": None,
            "payload_bytes": None,
            "cursor_summary": None,
            "error_code": "checkpoint_missing",
        }

    lock_fd: int | None = None
    try:
        try:
            lock_fd = os.open(
                str(base),
                os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0),
            )
            if fcntl is not None:
                fcntl.flock(lock_fd, fcntl.LOCK_SH)
            fd = _safe_open_checkpoint_file(base)
        except FileNotFoundError:
            return {
                "state": "MISSING",
                "payload_json": None,
                "payload_sha256": None,
                "payload_bytes": None,
                "cursor_summary": None,
                "error_code": "checkpoint_missing",
            }
        except ValueError as exc:
            return {
                "state": "INVALID",
                "payload_json": None,
                "payload_sha256": None,
                "payload_bytes": None,
                "cursor_summary": None,
                "error_code": str(exc),
            }
        except OSError as exc:
            if exc.errno in (errno.ELOOP, errno.ENOTDIR, errno.EISDIR):
                return {
                    "state": "INVALID",
                    "payload_json": None,
                    "payload_sha256": None,
                    "payload_bytes": None,
                    "cursor_summary": None,
                    "error_code": "checkpoint_unsafe_path",
                }
            if exc.errno == errno.EACCES:
                return {
                    "state": "INVALID",
                    "payload_json": None,
                    "payload_sha256": None,
                    "payload_bytes": None,
                    "cursor_summary": None,
                    "error_code": "checkpoint_unreadable",
                }
            raise

        try:
            st = os.fstat(fd)
            if st.st_size > eff_max:
                return {
                    "state": "INVALID",
                    "payload_json": None,
                    "payload_sha256": None,
                    "payload_bytes": None,
                    "cursor_summary": None,
                    "error_code": "checkpoint_too_large",
                }
            chunks: list[bytes] = []
            total = 0
            while True:
                chunk = os.read(fd, 16384)
                if not chunk:
                    break
                total += len(chunk)
                if total > eff_max:
                    return {
                        "state": "INVALID",
                        "payload_json": None,
                        "payload_sha256": None,
                        "payload_bytes": None,
                        "cursor_summary": None,
                        "error_code": "checkpoint_too_large",
                    }
                chunks.append(chunk)
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

        raw_bytes = b"".join(chunks)
        try:
            text = raw_bytes.decode("utf-8")
            parsed = json.loads(text)
        except (UnicodeDecodeError, ValueError, RecursionError):
            return {
                "state": "INVALID",
                "payload_json": None,
                "payload_sha256": None,
                "payload_bytes": None,
                "cursor_summary": None,
                "error_code": "checkpoint_invalid_json",
            }
        validated, err = validate_checkpoint_payload(parsed, max_bytes=eff_max)
        if err is not None or validated is None:
            return {
                "state": "INVALID",
                "payload_json": None,
                "payload_sha256": None,
                "payload_bytes": None,
                "cursor_summary": None,
                "error_code": err or "checkpoint_invalid_json",
            }
        canonical = canonical_json_bytes(validated)
        return {
            "state": "COMMITTED",
            "payload_json": validated,
            "payload_sha256": canonical_json_sha256(validated),
            "payload_bytes": len(canonical),
            "cursor_summary": build_cursor_summary(validated),
            "error_code": None,
        }
    finally:
        if lock_fd is not None:
            try:
                os.close(lock_fd)
            except OSError:
                pass


def record_execution_checkpoint(
    conn: sa.Connection,
    *,
    crawl_run_id: str,
    execution_id: str,
    attempt: int,
    owner_epoch: int,
    mode: str,
    report: dict[str, Any],
) -> dict[str, Any]:
    """幂等落库单次执行实例的权威检查点记录，返回脱敏元信息。"""
    state = report.get("state")
    if state not in ("COMMITTED", "INVALID", "MISSING"):
        state = "INVALID"
    payload_json = report.get("payload_json") if state == "COMMITTED" else None
    payload_sha256 = report.get("payload_sha256") if state == "COMMITTED" else None
    payload_bytes = report.get("payload_bytes") if state == "COMMITTED" else None
    cursor_summary = report.get("cursor_summary") if state == "COMMITTED" else None
    error_code = None if state == "COMMITTED" else (report.get("error_code") or "checkpoint_invalid")

    if state == "COMMITTED":
        validated, err = validate_checkpoint_payload(
            payload_json, max_bytes=CHECKPOINT_MAX_BYTES_LIMIT
        )
        if err is not None or validated is None or canonical_json_sha256(validated) != payload_sha256:
            state = "INVALID"
            payload_json = None
            payload_sha256 = None
            payload_bytes = None
            cursor_summary = None
            error_code = err or "checkpoint_digest_mismatch"
        else:
            payload_bytes = len(canonical_json_bytes(validated))
            cursor_summary = build_cursor_summary(validated)

    cp = run_checkpoint.c
    existing = conn.execute(
        sa.select(run_checkpoint).where(
            cp.execution_id == execution_id, cp.owner_epoch == owner_epoch
        )
    ).one_or_none()
    if existing is None:
        cp_id = f"cp_{uuid4().hex}"
        try:
            with conn.begin_nested():
                conn.execute(
                    run_checkpoint.insert().values(
                        id=cp_id,
                        crawl_run_id=crawl_run_id,
                        execution_id=execution_id,
                        attempt=attempt,
                        owner_epoch=owner_epoch,
                        mode=mode,
                        state=state,
                        payload_json=payload_json,
                        payload_sha256=payload_sha256,
                        payload_bytes=payload_bytes,
                        cursor_summary=cursor_summary,
                        error_code=error_code,
                        verified_at=sa.text("UTC_TIMESTAMP(6)"),
                    )
                )
            return {
                "id": cp_id,
                "execution_id": execution_id,
                "attempt": attempt,
                "owner_epoch": owner_epoch,
                "mode": mode,
                "state": state,
                "payload_sha256": payload_sha256,
                "payload_bytes": payload_bytes,
                "cursor_summary": cursor_summary,
                "error_code": error_code,
            }
        except sa.exc.IntegrityError:
            pass

    existing = conn.execute(
        sa.select(run_checkpoint)
        .where(cp.execution_id == execution_id, cp.owner_epoch == owner_epoch)
        .with_for_update()
    ).one()
    cp_id = existing.id
    # 仅在从 MISSING 补充或同态刷新时更新，已 COMMITTED 记录不被后至 MISSING 降级覆盖，并返回库中真实状态。
    if existing.state == "COMMITTED" and state == "MISSING":
        return {
            "id": cp_id,
            "execution_id": execution_id,
            "attempt": existing.attempt,
            "owner_epoch": existing.owner_epoch,
            "mode": existing.mode,
            "state": existing.state,
            "payload_sha256": existing.payload_sha256,
            "payload_bytes": existing.payload_bytes,
            "cursor_summary": existing.cursor_summary,
            "error_code": existing.error_code,
        }
    conn.execute(
        run_checkpoint.update()
        .where(cp.id == existing.id)
        .values(
            state=state,
            payload_json=payload_json,
            payload_sha256=payload_sha256,
            payload_bytes=payload_bytes,
            cursor_summary=cursor_summary,
            error_code=error_code,
            verified_at=sa.text("UTC_TIMESTAMP(6)"),
        )
    )
    return {
        "id": cp_id,
        "execution_id": execution_id,
        "attempt": attempt,
        "owner_epoch": owner_epoch,
        "mode": mode,
        "state": state,
        "payload_sha256": payload_sha256,
        "payload_bytes": payload_bytes,
        "cursor_summary": cursor_summary,
        "error_code": error_code,
    }


def _resolve_from_rows(
    rows: list[Any],
    *,
    up_to_attempt: int,
) -> tuple[dict[str, Any] | None, Any | None, str | None]:
    """基于已排序（attempt DESC, owner_epoch DESC, id DESC）检查点行做单次快照判定。"""
    eligible = [row for row in rows if row.attempt <= up_to_attempt]
    if not eligible or eligible[0].attempt < up_to_attempt:
        return None, None, "checkpoint_unobserved"
    latest = eligible[0]
    if latest.state == "INVALID":
        return None, latest, latest.error_code or "checkpoint_invalid"
    for row in eligible:
        if row.state == "INVALID":
            return None, row, row.error_code or "checkpoint_invalid"
        if row.state == "COMMITTED":
            if (
                not isinstance(row.payload_json, dict)
                or not isinstance(row.payload_sha256, str)
                or canonical_json_sha256(row.payload_json) != row.payload_sha256
            ):
                return None, row, "checkpoint_invalid"
            return (
                {
                    "checkpoint_id": row.id,
                    "execution_id": row.execution_id,
                    "attempt": row.attempt,
                    "owner_epoch": row.owner_epoch,
                    "mode": row.mode,
                    "payload_json": row.payload_json,
                    "payload_sha256": row.payload_sha256,
                    "payload_bytes": row.payload_bytes,
                    "cursor_summary": row.cursor_summary,
                    "verified_at": utc_text(row.verified_at),
                },
                row,
                None,
            )
    return None, latest, "checkpoint_missing"


def resolve_recoverable_checkpoint(
    conn: sa.Connection,
    crawl_run_id: str,
    *,
    up_to_attempt: int,
) -> tuple[dict[str, Any] | None, str | None]:
    """查找可接续的权威检查点：
    - 最新 attempt 尚无任何观测行时返回 (None, 'checkpoint_unobserved')，强制上层在线核验，严禁越过未核验轮次回退旧游标；
    - 任一已观测 attempt 为 INVALID 则 fail-closed 阻断；
    - 最新 attempt 已确认为 MISSING 时，方允许回溯同 run 最近一次 COMMITTED 游标。
    """
    cp = run_checkpoint.c
    rows = conn.execute(
        sa.select(run_checkpoint)
        .where(cp.crawl_run_id == crawl_run_id, cp.attempt <= up_to_attempt)
        .order_by(cp.attempt.desc(), cp.owner_epoch.desc(), cp.id.desc())
    ).all()
    recoverable, _focus_row, err = _resolve_from_rows(rows, up_to_attempt=up_to_attempt)
    return recoverable, err


def load_committed_checkpoint_by_id(
    conn: sa.Connection,
    *,
    crawl_run_id: str,
    checkpoint_id: str,
    expected_sha256: str,
) -> dict[str, Any] | None:
    """派发 START 前按 ID 与摘要复核 MySQL 中的权威检查点载荷。"""
    cp = run_checkpoint.c
    row = conn.execute(
        sa.select(run_checkpoint).where(
            cp.id == checkpoint_id,
            cp.crawl_run_id == crawl_run_id,
            cp.state == "COMMITTED",
        )
    ).one_or_none()
    if row is None or not isinstance(row.payload_json, dict):
        return None
    if row.payload_sha256 != expected_sha256:
        return None
    if canonical_json_sha256(row.payload_json) != expected_sha256:
        return None
    return {
        "checkpoint_id": row.id,
        "payload_sha256": row.payload_sha256,
        "payload_json": row.payload_json,
    }


def read_run_checkpoint_overview(
    conn: sa.Connection,
    crawl_run_id: str,
    *,
    latest_attempt: int,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """为运行详情构建脱敏检查点总览及按 execution_id 索引的记录摘要。"""
    cp = run_checkpoint.c
    rows = conn.execute(
        sa.select(run_checkpoint)
        .where(cp.crawl_run_id == crawl_run_id)
        .order_by(cp.attempt.desc(), cp.owner_epoch.desc(), cp.id.desc())
    ).all()
    by_exec: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row.execution_id not in by_exec:
            by_exec[row.execution_id] = {
                "checkpoint_id": row.id,
                "state": row.state,
                "payload_sha256": row.payload_sha256,
                "payload_bytes": row.payload_bytes,
                "cursor_summary": row.cursor_summary,
                "error_code": row.error_code,
                "verified_at": utc_text(row.verified_at),
            }
    recoverable, focus_row, err = _resolve_from_rows(rows, up_to_attempt=latest_attempt)
    selected_cp_id = recoverable["checkpoint_id"] if recoverable is not None else None
    # 按执行代次升序输出最近 50 条脱敏检查点时间线，严禁透出原始 payload_json；
    # 若存在截断但生效锚点/阻断源早于最近 50 条，强制保留该关键行防止界面与顶层状态脱节。
    max_history = 50
    total_rows = len(rows)
    history_truncated = total_rows > max_history
    window = list(rows[:max_history])
    if focus_row is not None and all(r.id != focus_row.id for r in window):
        if len(window) >= max_history:
            window[-1] = focus_row
        else:
            window.append(focus_row)
    chronological = sorted(window, key=lambda r: (int(r.attempt), int(r.owner_epoch), r.id))
    history = [
        {
            "checkpoint_id": row.id,
            "execution_id": row.execution_id,
            "attempt": int(row.attempt),
            "owner_epoch": int(row.owner_epoch),
            "state": row.state,
            "payload_sha256": row.payload_sha256,
            "payload_bytes": row.payload_bytes,
            "cursor_summary": row.cursor_summary,
            "error_code": row.error_code,
            "verified_at": utc_text(row.verified_at),
            "is_selected_recoverable": bool(selected_cp_id is not None and row.id == selected_cp_id),
        }
        for row in chronological
    ]
    latest_row = rows[0] if rows else None
    if recoverable is not None:
        overview = {
            "mode": "file_cursor",
            "recoverable": True,
            "state": "COMMITTED",
            "checkpoint_id": recoverable["checkpoint_id"],
            "source_execution_id": recoverable["execution_id"],
            "source_attempt": recoverable["attempt"],
            "payload_sha256": recoverable["payload_sha256"],
            "payload_bytes": recoverable["payload_bytes"],
            "cursor_summary": recoverable["cursor_summary"],
            "verified_at": recoverable["verified_at"],
            "error_code": None,
            "history": history,
            "history_total": total_rows,
            "history_truncated": history_truncated,
        }
    else:
        is_unobserved = err == "checkpoint_unobserved"
        is_invalid_err = (not is_unobserved) and (err != "checkpoint_missing")
        meta_row = None if is_unobserved else (focus_row if focus_row is not None else latest_row)
        overview = {
            "mode": "file_cursor",
            "recoverable": False,
            "state": (
                "UNOBSERVED"
                if is_unobserved
                else (
                    "INVALID"
                    if is_invalid_err
                    else (meta_row.state if meta_row is not None else "MISSING")
                )
            ),
            "checkpoint_id": meta_row.id if meta_row is not None else None,
            "source_execution_id": meta_row.execution_id if meta_row is not None else None,
            "source_attempt": meta_row.attempt if meta_row is not None else None,
            "payload_sha256": None,
            "payload_bytes": None,
            "cursor_summary": None,
            "verified_at": utc_text(meta_row.verified_at) if meta_row is not None else None,
            "error_code": err or (meta_row.error_code if meta_row is not None else "checkpoint_missing"),
            "history": history,
            "history_total": total_rows,
            "history_truncated": history_truncated,
        }
    return overview, by_exec


def prune_checkpoint_directories(
    root: str | Path,
    *,
    node_id: str | None = None,
    max_total_bytes: int | None = None,
    max_age_seconds: float | None = None,
    min_grace_seconds: float = artifact_verifier.DEFAULT_ARTIFACT_MIN_GRACE_SECONDS,
    protected_runs: set[tuple[str, int]] | frozenset[tuple[str, int]] | None = None,
    active_checker: Callable[[str, int], bool] | None = None,
    now: float | None = None,
) -> dict[str, int]:
    """复用安全墓碑与排他锁机制清理已过宽限期的本地检查点临时目录。"""
    return artifact_verifier.prune_artifact_directories(
        root,
        node_id=node_id,
        max_total_bytes=max_total_bytes,
        max_age_seconds=max_age_seconds,
        min_grace_seconds=min_grace_seconds,
        protected_runs=protected_runs,
        active_checker=active_checker,
        now=now,
    )

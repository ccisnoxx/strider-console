"""冻结 Artifact 契约与运行目录边界。

该模块只负责无副作用的路径和 manifest contract 校验，供核验器、NodeAgent 和 API 复用。
"""
from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from typing import Any

from strider_console.manifest import (
    ARTIFACT_FIELD_NAME_RE, ARTIFACT_FORMATS, ARTIFACT_MAX_BYTES_LIMIT,
    ARTIFACT_MAX_FIELDS, ARTIFACT_MAX_ITEMS, MAX_SAFE_INT, SAFE_ID_RE,
    ManifestError, _validate_relative_path,
)

CONTAINER_ARTIFACT_MOUNT = "/var/strider/artifacts"
MAX_OWNER_EPOCH = 999_999_999_999_999_999
_CONTROL_RUN_ID_RE = re.compile(r"run_[0-9a-f]{32}")
_NODE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")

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

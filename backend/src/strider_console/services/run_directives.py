"""受控运行指令指针（经控制 Redis 绑定 request_digest 传递至 Local / Docker 执行后端）。

用于在不改动上游 strider 内核且不污染业务 parameters 的前提下，将控制面权威指令
（如样本试运行标记、收紧后的试运行超时、以及经过 SHA-256 核验的脚本检查点输入）
安全下发给 Worker 启动器。所有读取端必须核对 digest == record.request_digest。
"""

from __future__ import annotations

import hashlib
import json
from typing import Any
from uuid import uuid4

DIRECTIVE_TTL_SECONDS = 7 * 86400
MAX_DIRECTIVE_BYTES = 320 * 1024  # 兼容最大 256 KiB 检查点 JSON + 元信息包装
_DIRECTIVE_TAG_BY_KIND = {"dry_run": "d", "checkpoint": "c"}
_DIRECTIVE_KIND_BY_TAG = {v: k for k, v in _DIRECTIVE_TAG_BY_KIND.items()}


def new_control_run_id(*, directive_kind: str | None = None) -> str:
    """生成符合 run_[0-9a-f]{32} 的不可变 control_run_id。

    标准 uuid4() 的第 13 位恒为 '4'、第 17 位恒属于 '89ab'；对必须携带受控指令
    （dry_run / script_checkpoint 恢复）的运行，改写为 RFC 4122 永不生成的
    version=(d|c) 且 variant='f' 标记位，使 Worker 在指令键缺失/淘汰/过期时
    能够无歧义 fail-closed 拒启，严禁静默降级为无指令生产运行。
    """
    raw = uuid4().hex
    if directive_kind is None:
        return f"run_{raw}"
    tag = _DIRECTIVE_TAG_BY_KIND.get(directive_kind)
    if tag is None:
        raise ValueError(f"unsupported_directive_kind:{directive_kind}")
    return f"run_{raw[:12]}{tag}{raw[13:16]}f{raw[17:]}"


def expected_directive_kind(control_run_id: str) -> str | None:
    """识别 control_run_id 是否由控制面不可变地标记为必须携带受控运行指令。"""
    if (
        not isinstance(control_run_id, str)
        or len(control_run_id) != 36
        or not control_run_id.startswith("run_")
    ):
        return None
    hex_part = control_run_id[4:]
    if hex_part[16] != "f":
        return None
    return _DIRECTIVE_KIND_BY_TAG.get(hex_part[12])


def assert_required_directives(control_run_id: str, directives: dict[str, Any] | None) -> None:
    """若运行被标记为必须携带受控指令，则强制校验指令完整存在，否则 fail-closed 抛错。"""
    required = expected_directive_kind(control_run_id)
    if required is None:
        return
    if not isinstance(directives, dict):
        raise RuntimeError("missing_required_run_directives")
    if required == "dry_run" and directives.get("dry_run") is not True:
        raise RuntimeError("missing_required_dry_run_directive")
    if required == "checkpoint" and not isinstance(directives.get("checkpoint_in"), dict):
        raise RuntimeError("missing_required_checkpoint_directive")


def run_directive_redis_key(namespace: str, control_run_id: str) -> str:
    return f"{namespace}:console:directives:{control_run_id}"


def canonical_json_bytes(payload: Any) -> bytes:
    return json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def canonical_json_sha256(payload: Any) -> str:
    return "sha256:" + hashlib.sha256(canonical_json_bytes(payload)).hexdigest()


def build_run_directives(
    snapshot: dict[str, Any],
    *,
    digest: str,
    checkpoint_in: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """从冻结快照与已验证的检查点载荷构造受控运行指令；无指令需求时返回 None。"""
    directives: dict[str, Any] = {}
    if snapshot.get("dry_run") is True:
        directives["dry_run"] = True
        opts = snapshot.get("dry_run_options")
        if isinstance(opts, dict):
            timeout_sec = opts.get("timeout_seconds")
            if type(timeout_sec) is int and 10 <= timeout_sec <= 86400:
                directives["timeout_seconds"] = timeout_sec
    if checkpoint_in is not None:
        cp_id = checkpoint_in.get("checkpoint_id")
        cp_sha = checkpoint_in.get("payload_sha256")
        cp_payload = checkpoint_in.get("payload_json")
        if (
            not isinstance(cp_id, str)
            or not cp_id
            or not isinstance(cp_sha, str)
            or not cp_sha.startswith("sha256:")
            or not isinstance(cp_payload, dict)
        ):
            raise ValueError("invalid_checkpoint_directive")
        if canonical_json_sha256(cp_payload) != cp_sha:
            raise ValueError("checkpoint_digest_mismatch")
        directives["checkpoint_in"] = {
            "checkpoint_id": cp_id,
            "payload_sha256": cp_sha,
            "payload_json": cp_payload,
        }
    if not directives:
        return None
    directives["digest"] = digest
    raw = canonical_json_bytes(directives)
    if len(raw) > MAX_DIRECTIVE_BYTES:
        raise ValueError("directive_payload_too_large")
    return directives


def parse_and_verify_directives(
    raw: bytes | str | None,
    *,
    expected_digest: str | None,
) -> dict[str, Any] | None:
    """解析并核验来自控制 Redis 的运行指令；摘要不匹配或结构非法时返回 None 或抛错。"""
    if not raw:
        return None
    if isinstance(raw, (bytes, bytearray)):
        if len(raw) > MAX_DIRECTIVE_BYTES:
            raise ValueError("directive_payload_too_large")
        text = raw.decode("utf-8")
    elif isinstance(raw, str):
        if len(raw.encode("utf-8")) > MAX_DIRECTIVE_BYTES:
            raise ValueError("directive_payload_too_large")
        text = raw
    else:
        raise ValueError("directive_invalid_type")
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("directive_not_object")
    if (
        not isinstance(expected_digest, str)
        or not expected_digest
        or data.get("digest") != expected_digest
    ):
        raise ValueError("directive_digest_mismatch")
    out: dict[str, Any] = {}
    if data.get("dry_run") is True:
        out["dry_run"] = True
        ts = data.get("timeout_seconds")
        if type(ts) is int and 10 <= ts <= 86400:
            out["timeout_seconds"] = ts
    cp = data.get("checkpoint_in")
    if cp is not None:
        if (
            not isinstance(cp, dict)
            or not isinstance(cp.get("checkpoint_id"), str)
            or not cp["checkpoint_id"]
            or not isinstance(cp.get("payload_sha256"), str)
            or not isinstance(cp.get("payload_json"), dict)
        ):
            raise ValueError("checkpoint_directive_invalid")
        if canonical_json_sha256(cp["payload_json"]) != cp["payload_sha256"]:
            raise ValueError("checkpoint_digest_mismatch")
        out["checkpoint_in"] = {
            "checkpoint_id": cp["checkpoint_id"],
            "payload_sha256": cp["payload_sha256"],
            "payload_json": cp["payload_json"],
        }
    return out or None

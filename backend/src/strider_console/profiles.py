"""白名单资源规格模板（Profile）、节点能力标签与受控 Docker 资源参数渲染（纯标准库，Web/Dispatcher/NodeAgent 同源复用）。"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from typing import Any, Sequence

DEFAULT_PROFILE_NAME = "http-small"
PROFILE_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
NODE_LABEL_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
MAX_NODE_LABELS = 16

_RESOURCE_FLAGS = frozenset({"--cpus", "--memory", "-m", "--memory-swap", "--shm-size", "--pids-limit"})
_OVERRIDE_ALLOWED_KEYS = frozenset({"cpus", "memory_mb", "shm_mb", "pids_limit"})


@dataclass(frozen=True)
class ResourceProfile:
    """不可变白名单资源模板：分离调度槽位需求与容器运行时资源上限。"""

    name: str
    label: str
    description: str
    slots: int
    required_labels: tuple[str, ...]
    cpus: float
    memory_mb: int
    shm_mb: int | None = None
    pids_limit: int = 256

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "label": self.label,
            "description": self.description,
            "slots": self.slots,
            "required_labels": list(self.required_labels),
            "cpus": self.cpus,
            "memory_mb": self.memory_mb,
            "shm_mb": self.shm_mb,
            "pids_limit": self.pids_limit,
        }

    def as_frozen(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "slots": self.slots,
            "required_labels": list(self.required_labels),
            "cpus": self.cpus,
            "memory_mb": self.memory_mb,
            "shm_mb": self.shm_mb,
            "pids_limit": self.pids_limit,
        }


BUILTIN_PROFILES: dict[str, ResourceProfile] = {
    "http-small": ResourceProfile(
        name="http-small",
        label="轻量 HTTP 采集",
        description="适用于常规 API 与轻量页面采集，低内存占用、高并发密度。",
        slots=1,
        required_labels=(),
        cpus=0.5,
        memory_mb=512,
        shm_mb=None,
        pids_limit=256,
    ),
    "http-medium": ResourceProfile(
        name="http-medium",
        label="标准 HTTP 采集",
        description="适用于并发解析较重或高吞吐批量入库的常规爬虫。",
        slots=1,
        required_labels=(),
        cpus=1.0,
        memory_mb=1024,
        shm_mb=None,
        pids_limit=512,
    ),
    "browser-medium": ResourceProfile(
        name="browser-medium",
        label="浏览器渲染采集",
        description="适用于无头浏览器 / JS 动态渲染任务，仅调度至带 browser 标签的节点。",
        slots=2,
        required_labels=("browser",),
        cpus=2.0,
        memory_mb=2048,
        shm_mb=512,
        pids_limit=512,
    ),
    "heavy-mem": ResourceProfile(
        name="heavy-mem",
        label="大内存解析",
        description="适用于大文件、复杂 PDF/报表解析或聚合任务，仅调度至带 high-mem 标签的节点。",
        slots=4,
        required_labels=("high-mem",),
        cpus=2.0,
        memory_mb=4096,
        shm_mb=512,
        pids_limit=512,
    ),
}


def validate_profile_name(raw: Any) -> str:
    if not isinstance(raw, str) or raw not in BUILTIN_PROFILES:
        raise ValueError("invalid_resource_profile")
    return raw


def get_profile(name: str | None) -> ResourceProfile:
    if name is None or name == "":
        return BUILTIN_PROFILES[DEFAULT_PROFILE_NAME]
    return BUILTIN_PROFILES[validate_profile_name(name)]


def list_profiles() -> list[dict[str, Any]]:
    return [p.to_dict() for p in BUILTIN_PROFILES.values()]


def normalize_node_labels(raw: Any) -> tuple[str, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, (list, tuple)) or len(raw) > MAX_NODE_LABELS:
        raise ValueError("invalid_node_labels")
    seen: set[str] = set()
    out: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not NODE_LABEL_RE.fullmatch(item):
            raise ValueError("invalid_node_labels")
        if item not in seen:
            seen.add(item)
            out.append(item)
    return tuple(sorted(out))


def node_matches_profile(node_labels: Sequence[str], profile: ResourceProfile) -> bool:
    return set(profile.required_labels) <= set(node_labels)


def validate_profile_overrides(raw: Any) -> dict[str, dict[str, Any]]:
    """校验 NodeConfig 中针对内置模板的受控数值覆盖，绝不接受原始 Docker CLI 字符串。"""
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ValueError("profile_overrides 必须为对象")
    cleaned: dict[str, dict[str, Any]] = {}
    for pname, spec in raw.items():
        if pname not in BUILTIN_PROFILES or not isinstance(spec, dict):
            raise ValueError(f"profile_overrides 包含未知或无效模板: {pname!r}")
        if spec.keys() - _OVERRIDE_ALLOWED_KEYS:
            raise ValueError(f"profile_overrides.{pname} 包含未允许字段")
        item: dict[str, Any] = {}
        if "cpus" in spec:
            v = spec["cpus"]
            if type(v) not in (int, float) or not math.isfinite(float(v)) or not 0.25 <= float(v) <= 16.0:
                raise ValueError(f"profile_overrides.{pname}.cpus 必须在 0.25..16.0 之间")
            item["cpus"] = round(float(v), 2)
        if "memory_mb" in spec:
            v = spec["memory_mb"]
            if type(v) is not int or not 128 <= v <= 65536:
                raise ValueError(f"profile_overrides.{pname}.memory_mb 必须在 128..65536 之间")
            item["memory_mb"] = v
        if "shm_mb" in spec:
            v = spec["shm_mb"]
            if v is not None and (type(v) is not int or not 64 <= v <= 4096):
                raise ValueError(f"profile_overrides.{pname}.shm_mb 必须为 null 或 64..4096 整数")
            item["shm_mb"] = v
        if "pids_limit" in spec:
            v = spec["pids_limit"]
            if type(v) is not int or not 32 <= v <= 4096:
                raise ValueError(f"profile_overrides.{pname}.pids_limit 必须在 32..4096 之间")
            item["pids_limit"] = v
        if item:
            cleaned[pname] = item
    return cleaned


def docker_resource_args(
    profile: ResourceProfile,
    *,
    overrides: dict[str, Any] | None = None,
) -> tuple[str, ...]:
    """按白名单规格渲染受控 Docker cgroup 参数，严禁透传任意命令行选项。"""
    ov = overrides if isinstance(overrides, dict) else {}
    cpus = ov.get("cpus", profile.cpus)
    memory_mb = ov.get("memory_mb", profile.memory_mb)
    shm_mb = ov["shm_mb"] if "shm_mb" in ov else profile.shm_mb
    pids_limit = ov.get("pids_limit", profile.pids_limit)

    args = [
        "--cpus",
        f"{float(cpus):g}",
        "--memory",
        f"{int(memory_mb)}m",
        "--memory-swap",
        f"{int(memory_mb)}m",
        "--pids-limit",
        str(int(pids_limit)),
    ]
    if shm_mb is not None:
        args.extend(["--shm-size", f"{int(shm_mb)}m"])
    return tuple(args)


def merge_docker_args(
    base_args: Sequence[str],
    resource_args: Sequence[str],
) -> tuple[str, ...]:
    """保留运维侧全部安全/网络参数，仅替换受控资源限额旗标。"""
    filtered: list[str] = []
    skip_next = False
    for token in base_args:
        if skip_next:
            skip_next = False
            continue
        flag, eq, _ = token.partition("=")
        if flag in _RESOURCE_FLAGS:
            if not eq:
                skip_next = True
            continue
        filtered.append(token)
    return tuple([*filtered, *resource_args])


def placement_slots(placement: dict[str, Any]) -> list[int]:
    """统一解析单槽位（历史 slot）与多槽位（P4 slots）放置记录。"""
    raw = placement.get("slots")
    if isinstance(raw, list) and raw and all(type(s) is int and s >= 0 for s in raw):
        return list(raw)
    return [int(placement["slot"])]


def profile_redis_key(namespace: str, control_run_id: str) -> str:
    return f"{namespace}:console:profile:{control_run_id}"

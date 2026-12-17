"""运行于部署镜像的就绪探针。Supervisor 只在预检成功后接收新命令。"""

import json
import os
import platform
import subprocess
import time
from importlib.metadata import distributions, version
from pathlib import Path

from strider_console.adapters.strider.preflight import PreflightError, preflight
from strider_console.manifest import parse_manifest
from strider_console.services.publications import Rejected, identity
from strider_console.services.snapshots import request_digest


def installed_lock():
    return "sha256:" + request_digest({d.name: d.version for d in distributions()})


def inspect(plan, build, *, image_id, baked, registry, env):
    """image_id 由部署控制器读取实际容器提供；baked 和 registry 来自镜像内。"""
    validation = build["validation"]
    if image_id != validation["image_id"] or baked["id"] != build["id"]:
        raise Rejected("image_mismatch")
    if registry != build["registry"]:
        raise Rejected("registry_mismatch")
    if (
        baked["git_sha"] != build["git_sha"]
        or baked["source_digest"] != validation["source_digest"]
        or baked["manifest"] != build["manifest"]
        or platform.python_version() != validation["python_version"]
        or version("strider") != build["framework_version"]
        or installed_lock() != build["lock_digest"]
    ):
        raise Rejected("runtime_mismatch")

    entries = parse_manifest(
        build["manifest"], framework_version=build["framework_version"]
    ).spiders
    kinds = {name: entry.kind for name, entry in entries.items()}
    results = {}
    for name, entry in entries.items():
        try:
            bindings = {key: plan["bindings"][key] for key in entry.connections}
            results[name] = preflight(
                entry,
                {},
                registry=registry,
                bindings=bindings,
                env=env,
                framework_version=build["framework_version"],
            )
        except PreflightError as exc:
            errs = exc.report["errors"]
            if "bindings" in errs:
                reason = "binding_mismatch"
            elif "sink_isolation" in errs:
                reason = "isolation_unverified"
            else:
                reason = "preflight_failed"
            raise Rejected(reason) from exc
        except (KeyError, subprocess.TimeoutExpired) as exc:
            raise Rejected("preflight_failed") from exc

    merged_bindings = {}
    merged_targets = {}
    merged_isolation = {}
    entry_targets = {}
    entry_deliveries = {}
    entry_contracts = {}
    redis_process_ids = {}
    redis_generations = {}
    first_actual = None
    first_strider_actual = None
    task_tables = {}
    batches = {}
    recovery = {}
    cooperation = {}
    pids = {}

    for name, entry in entries.items():
        result = results[name]
        actual = result["actual"]
        pids[name] = result["pid"]
        if first_actual is None:
            first_actual = actual
        for alias, spec in actual["bindings"].items():
            if alias in merged_bindings and merged_bindings[alias] != spec:
                raise Rejected("binding_mismatch")
            merged_bindings[alias] = spec
        if entry.is_script:
            contract = actual.get("script_contract")
            if not isinstance(contract, dict):
                raise Rejected("preflight_failed")
            entry_contracts[name] = contract
            continue
        if first_strider_actual is None:
            first_strider_actual = actual
        for alias, proc_id in (actual.get("redis_process_ids") or {}).items():
            redis_process_ids[alias] = proc_id
        for alias, gen in (actual.get("redis_generations") or {}).items():
            if alias in redis_generations and redis_generations[alias] != gen:
                raise Rejected("binding_mismatch")
            redis_generations[alias] = gen
        targets = actual["sink_targets"]
        delivery = actual["delivery"]
        if delivery != ["transactional"] * len(targets):
            raise Rejected("preflight_failed")
        entry_targets[name] = targets
        entry_deliveries[name] = delivery
        for sink, table in targets.items():
            if sink in merged_targets and merged_targets[sink] != table:
                raise Rejected("preflight_failed")
            merged_targets[sink] = table
        for sink, spec in (actual.get("sink_isolation") or {}).items():
            if sink in merged_isolation and merged_isolation[sink] != spec:
                raise Rejected("isolation_unverified")
            merged_isolation[sink] = spec
        if entry.kind == "TaskSpider":
            task_tables[name] = actual["task_table"]
        if entry.kind == "BatchSpider":
            batches[name] = actual["batch"]
        if entry.recovery_modes:
            recovery[name] = {
                "modes": list(entry.recovery_modes),
                "plan": actual["recovery_plan"],
            }
        if entry.cooperative:
            cooperation[name] = actual["cooperation_binding"]

    capabilities = {"entries": kinds}
    if entry_contracts:
        capabilities["entry_contracts"] = entry_contracts
    if task_tables:
        capabilities["task_tables"] = task_tables
    if batches:
        capabilities["batches"] = batches
    if recovery:
        capabilities["recovery"] = recovery
    if cooperation:
        capabilities["cooperation"] = cooperation
    if entry_targets and len({tuple(sorted(t.items())) for t in entry_targets.values()}) > 1:
        capabilities["entry_sink_targets"] = entry_targets
        capabilities["entry_deliveries"] = entry_deliveries

    report = {
        **capabilities,
        "image_id": image_id,
        "python": first_actual["python_version"],
        "strider": first_actual["strider"],
        "registry_digest": request_digest(registry),
        "bindings": merged_bindings,
        **({"redis_process_ids": redis_process_ids} if redis_process_ids else {}),
        **({"redis_generations": redis_generations} if redis_generations else {}),
        "strict": True,
        "preflight_pids": pids,
    }
    if first_strider_actual is not None:
        report.update(
            {
                "pipeline": first_strider_actual["pipeline"],
                "delivery": ["transactional"] * len(merged_targets),
                "sink_targets": merged_targets,
                **({"sink_isolation": merged_isolation} if merged_isolation else {}),
            }
        )
    return report


class Reporter:
    """部署层为每个独立 Supervisor 分配自己的输出目录；整份替换，不读半行。"""

    def __init__(self, directory, plan, build):
        self.path = Path(directory) / "status.json"
        self.identity = identity(plan, build)

    def publish(self, checks, *, capacity, error=None, node_id=None, namespace=None, labels=None):
        report = {
            "identity": self.identity,
            "observed_at": int(time.time()),
            "capacity": capacity,
            "checks": checks,
            "error": error,
        }
        if node_id is not None:
            report.update(node_id=node_id, namespace=namespace, backend="docker")
            if labels is not None:
                report["labels"] = list(labels)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".new")
        tmp.write_text(json.dumps(report), encoding="utf-8")
        os.replace(tmp, self.path)

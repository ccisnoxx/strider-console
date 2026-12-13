"""运行于部署镜像的就绪探针。Supervisor 只在预检成功后接收新命令。"""

import json
import os
import platform
import subprocess
import time
from importlib.metadata import distributions, version
from pathlib import Path

from strider_console.adapters.strider.preflight import PreflightError, preflight
from strider_console.manifest import (
    BATCH_ENTRIES,
    CATALOG_ENTRIES,
    TASK_ENTRIES,
    parse_manifest,
)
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
    if kinds not in ({"catalog_list": "Spider"}, CATALOG_ENTRIES, TASK_ENTRIES, BATCH_ENTRIES):
        raise Rejected("preflight_failed")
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
            reason = (
                "binding_mismatch" if "bindings" in exc.report["errors"] else "preflight_failed"
            )
            raise Rejected(reason) from exc
        except (KeyError, subprocess.TimeoutExpired) as exc:
            raise Rejected("preflight_failed") from exc
    result = results["catalog_list"]
    actual = result["actual"]
    capabilities = {}
    if "catalog_air" in results:
        air = results["catalog_air"]
        # 两个入口共用同一组事务目标，才能共享部署级门槛和业务表互斥。
        if air["actual"]["sink_targets"] != actual["sink_targets"]:
            raise Rejected("preflight_failed")
        capabilities = {
            "entries": kinds,
            "air_preflight_pid": air["pid"],
            "air_seeded": air["actual"]["seeded"],
        }
    if entries["catalog_list"].recovery_modes:
        capabilities["recovery_modes"] = list(entries["catalog_list"].recovery_modes)
    if "catalog_task" in results:
        task = results["catalog_task"]["actual"]
        if task["sink_targets"] != actual["sink_targets"]:
            raise Rejected("preflight_failed")
        capabilities["task_table"] = task["task_table"]
    if "catalog_batch" in results:
        batch = results["catalog_batch"]["actual"]
        if batch["sink_targets"] != actual["sink_targets"]:
            raise Rejected("preflight_failed")
        capabilities["batch"] = batch["batch"]
    return {
        **capabilities,
        "image_id": image_id,
        "python": actual["python_version"],
        "strider": actual["strider"],
        "registry_digest": request_digest(registry),
        "bindings": actual["bindings"],
        "queue": actual["queue"].replace(result["run_id"], "{runtime_run_id}"),
        "outbox": actual["outbox"].replace(result["run_id"], "{runtime_run_id}"),
        "pipeline": actual["pipeline"],
        "delivery": actual["delivery"],
        **({"sink_targets": actual["sink_targets"]} if "sink_targets" in actual else {}),
        "strict": actual["strict"],
        "preflight_pid": result["pid"],
        "seeded": actual["seeded"],
    }


class Reporter:
    """部署层为每个独立 Supervisor 分配自己的输出目录；整份替换，不读半行。"""

    def __init__(self, directory, plan, build):
        self.path = Path(directory) / "status.json"
        self.identity = identity(plan, build)

    def publish(self, checks, *, capacity, error=None, node_id=None, namespace=None):
        report = {
            "identity": self.identity,
            "observed_at": int(time.time()),
            "capacity": capacity,
            "checks": checks,
            "error": error,
        }
        if node_id is not None:
            report.update(node_id=node_id, namespace=namespace, backend="docker")
        tmp = self.path.with_suffix(".new")
        tmp.write_text(json.dumps(report), encoding="utf-8")
        os.replace(tmp, self.path)

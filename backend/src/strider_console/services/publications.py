"""外部 CI 和执行环境交给 Console 的只读、无凭据交接目录。"""

import json
import os
import re
import time
from pathlib import Path

from strider_console.manifest import (
    BATCH,
    BATCH_ENTRIES,
    CATALOG_ENTRIES,
    CATALOG_TARGETS,
    COMMIT_VERSIONS,
    COOPERATION_VERSION,
    OUTPUT_VERSIONS,
    RECOVERY_VERSIONS,
    REMOTE_VERSIONS,
    TASK_ENTRIES,
    TASK_TABLE,
    TASK_VERSIONS,
    ManifestError,
    parse_manifest,
    uses_nodes,
    valid_targets,
)
from strider_console.services.snapshots import request_digest

ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
REF = re.compile(r"(?:refs/(?:heads|tags)/[A-Za-z0-9_.\-/]{1,180}|[0-9a-f]{40})")
TTL = 15


class Rejected(Exception):
    def __init__(self, reason, status=422):
        self.reason = reason
        self.status = status
        super().__init__(reason)


def read_file(name):
    root = os.environ.get("CONSOLE_PUBLICATIONS")
    if not root:
        raise Rejected("publication_unavailable", 503)
    try:
        data = json.loads((Path(root) / name).read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError) as exc:
        raise Rejected("publication_unavailable", 503) from exc
    if not isinstance(data, dict):
        raise Rejected("invalid_catalog")
    return data


def _fields(item, names):
    if not isinstance(item, dict) or item.keys() != set(names.split()):
        raise Rejected("invalid_catalog")


def artifact(build_id, project_id, repository):
    return _artifact(build_id, read_file("artifacts.json").get(build_id), project_id, repository)


def _artifact(build_id, item, project_id, repository):
    _fields(
        item,
        "repository git_ref git_sha image_digest image_id source_digest lock_digest "
        "python_version framework_version manifest registry passed",
    )
    if item["repository"] != repository or item["passed"] is not True:
        raise Rejected("build_unverified")
    if (
        not all(isinstance(v, str) for k, v in item.items() if k not in ("registry", "passed"))
        or not REF.fullmatch(item["git_ref"])
        or not re.fullmatch("[0-9a-f]{40}", item["git_sha"])
        or (not item["git_ref"].startswith("refs/") and item["git_ref"] != item["git_sha"])
        or not all(
            DIGEST.fullmatch(item[k])
            for k in ("image_digest", "image_id", "source_digest", "lock_digest")
        )
        or not re.fullmatch(r"3\.12\.\d+", item["python_version"])
        or item["framework_version"] not in OUTPUT_VERSIONS
    ):
        raise Rejected("build_identity")
    try:
        manifest = parse_manifest(item["manifest"], framework_version=item["framework_version"])
    except ManifestError as exc:
        raise Rejected("invalid_manifest") from exc
    if manifest.project != project_id:
        raise Rejected("build_unverified")
    if item["registry"] != {name: entry.factory for name, entry in manifest.spiders.items()}:
        raise Rejected("registry_mismatch")
    return {
        "id": build_id,
        "project_id": project_id,
        **{
            k: item[k]
            for k in (
                "git_sha",
                "image_digest",
                "lock_digest",
                "manifest",
                "registry",
                "framework_version",
            )
        },
        "validation": {
            "verified": True,
            "kind": "external_ci",
            **{k: item[k] for k in ("git_ref", "image_id", "python_version", "source_digest")},
        },
    }


def target(target_id, version, environment):
    return _target(target_id, read_file("targets.json").get(target_id), version, environment)


def _target(target_id, plan, version, environment):
    cooperative = isinstance(plan, dict) and "cooperation" in plan
    local = isinstance(plan, dict) and "backend" in plan
    if local and (
        plan["backend"] != "local" or cooperative
        or version["framework_version"] != COOPERATION_VERSION
    ):
        raise Rejected("invalid_target")
    if cooperative:
        entry = parse_manifest(
            version["manifest"], framework_version=version["framework_version"]
        ).spiders.get("catalog_list")
        if not entry or not entry.cooperative or plan["cooperation"] != entry.name:
            raise Rejected("invalid_cooperation")
    _fields(
        plan,
        "project_id environment release_id pool control_ref config_revision binding_revision bindings"
        + (" cooperation" if cooperative else "") + (" backend" if local else ""),
    )
    if (
        plan["project_id"] != version["project_id"]
        or plan["environment"] != environment
        or plan["release_id"] != version["id"]
        or version["validation"].get("kind") != "external_ci"
    ):
        raise Rejected("target_mismatch")
    if not all(isinstance(v, str) and ID.fullmatch(v) for k, v in plan.items() if k != "bindings"):
        raise Rejected("invalid_target")
    namespace = ":".join(
        (plan["project_id"], environment, plan["release_id"], plan["pool"], target_id)
    )
    if len(namespace) > 192:
        raise Rejected("invalid_target")
    bindings = plan["bindings"]
    _fields(bindings, "catalog_redis catalog_mysql")
    for backend in bindings.values():
        _fields(backend, "instance db")
        if not isinstance(backend["instance"], str) or not ID.fullmatch(backend["instance"]):
            raise Rejected("invalid_binding")
    database = bindings["catalog_mysql"]["db"]
    if (
        not isinstance(database, str)
        or not ID.fullmatch(database)
        or type(bindings["catalog_redis"]["db"]) is not int
        or bindings["catalog_redis"]["db"] != 0
    ):
        raise Rejected("invalid_binding")
    return {"id": target_id, "namespace": namespace, **plan}


def choices(project_id, repository, environment):
    # 目录只读一次。未通过登记校验的制品和目标都不下发，提交时仍按当时的目录复核。
    builds = read_file("artifacts.json")
    plans = read_file("targets.json")
    versions = {}
    for key, item in builds.items():
        if not ID.fullmatch(key):
            continue
        try:
            versions[key] = _artifact(key, item, project_id, repository)
        except Rejected:
            continue
    options = {}
    for key, plan in plans.items():
        if not ID.fullmatch(key) or not isinstance(plan, dict):
            continue
        build = plan.get("release_id")
        if not isinstance(build, str) or build not in versions:
            continue
        try:
            _target(key, plan, versions[build], environment)
        except Rejected:
            continue
        options.setdefault(build, []).append(key)
    return [
        {
            "artifact_id": key,
            "git_sha": versions[key]["git_sha"],
            "git_ref": versions[key]["validation"]["git_ref"],
            "image_digest": versions[key]["image_digest"],
            "framework_version": versions[key]["framework_version"],
            "targets": sorted(options[key]),
        }
        for key in sorted(options)
    ]


def identity(plan, version):
    # 部署 ID 不足以证明相同配置；用冻结发布内容及整份非敏感计划绑定心跳。
    return request_digest({"target": plan, "release": version})


def _fresh(report, expected):
    if report.get("identity") != expected:
        raise Rejected("target_mismatch")
    error = report.get("error")
    if error in (
        "image_mismatch",
        "registry_mismatch",
        "runtime_mismatch",
        "binding_mismatch",
        "preflight_failed",
    ):
        raise Rejected(error)
    observed = report.get("observed_at")
    if (
        error is not None
        or type(observed) is not int
        or not 0 <= time.time() - observed < TTL
        or type(report.get("capacity")) is not int
        or report["capacity"] <= 0
    ):
        raise Rejected("deployment_not_ready", 409)
    return report


def node_namespace(base, node_id):
    namespace = f"{base}:node:{node_id}"
    if len(namespace) > 192 or not ID.fullmatch(node_id):
        raise Rejected("invalid_node_route")
    return namespace


def node_report(target_id, expected, node_id):
    if not ID.fullmatch(node_id):
        raise Rejected("invalid_node_route")
    report = _fresh(read_file(f"live/{target_id}/nodes/{node_id}/status.json"), expected)
    checks = report.get("checks")
    if (
        report.get("node_id") != node_id
        or report.get("backend") != "docker"
        or report["capacity"] > 256
        or not isinstance(checks, dict)
        or checks.get("strider") not in REMOTE_VERSIONS
    ):
        raise Rejected("invalid_node_report")
    return report


def heartbeat(target_id, expected):
    root = os.environ.get("CONSOLE_PUBLICATIONS")
    if root:
        path = Path(root) / "live" / target_id / "nodes"
        if path.is_dir():
            try:
                for directory in sorted(path.iterdir()):
                    try:
                        return node_report(target_id, expected, directory.name)
                    except Rejected:
                        continue
            except OSError as exc:
                raise Rejected("publication_unavailable", 503) from exc
            raise Rejected("deployment_not_ready", 409)
    return _fresh(read_file(f"live/{target_id}/status.json"), expected)


def node_checks(checks):
    # 预检子进程 PID 随节点和重启变化，不参与部署能力比较。
    return request_digest({k: v for k, v in checks.items() if not k.endswith("_pid")})


def live(target_id, expected):
    try:
        heartbeat(target_id, expected)
    except Rejected:
        return False
    return True


def checked_deployment(target_id, version, environment):
    plan = target(target_id, version, environment)
    proof = identity(plan, version)
    report = heartbeat(target_id, proof)
    checks = report.get("checks")
    if not isinstance(checks, dict) or checks.get("image_id") != version["validation"]["image_id"]:
        raise Rejected("image_mismatch")
    capabilities = {}
    if "cooperation" in plan:
        # 身份已覆盖整份可信计划，执行配置随部署修订冻结，不能由启动参数覆盖。
        capabilities["cooperation"] = plan.pop("cooperation")
    if "backend" in plan:
        if report.get("backend") or report.get("node_id"):
            raise Rejected("invalid_node_route")
        capabilities["backend"] = plan.pop("backend")
    if uses_nodes(version["framework_version"], capabilities):
        if report.get("namespace") != node_namespace(plan["namespace"], report.get("node_id", "")):
            raise Rejected("invalid_node_route")
        capabilities["node_checks"] = node_checks(checks)
    batch = "catalog_batch" in version["registry"]
    if batch:
        if checks.get("batch") != BATCH or "catalog_task" not in version["registry"]:
            raise Rejected("preflight_failed")
        capabilities["batch"] = BATCH
    if "catalog_task" in version["registry"]:
        if (
            "node_checks" in capabilities
            or version["framework_version"] not in TASK_VERSIONS
            or checks.get("entries") != (BATCH_ENTRIES if batch else TASK_ENTRIES)
            or checks.get("task_table") != TASK_TABLE
        ):
            raise Rejected("preflight_failed")
        capabilities.update(entries=checks["entries"], task_table=TASK_TABLE)
    elif "catalog_air" in version["registry"]:
        if checks.get("entries") != CATALOG_ENTRIES:
            raise Rejected("preflight_failed")
        capabilities["entries"] = checks["entries"]
    targets = {}
    if version["framework_version"] in COMMIT_VERSIONS:
        targets = checks.get("sink_targets")
        if not valid_targets(targets):
            raise Rejected("preflight_failed")
    if version["framework_version"] in RECOVERY_VERSIONS:
        entry = parse_manifest(
            version["manifest"], framework_version=version["framework_version"]
        ).spiders.get("catalog_list")
        if entry and entry.recovery_modes:
            if (
                "node_checks" in capabilities
                or checks.get("recovery_modes") != list(entry.recovery_modes)
                or targets != CATALOG_TARGETS
            ):
                raise Rejected("preflight_failed")
            capabilities["recovery_modes"] = checks["recovery_modes"]
    if (
        checks.get("python") != version["validation"]["python_version"]
        or checks.get("strider") != version["framework_version"]
        or checks.get("registry_digest") != request_digest(version["registry"])
        or checks.get("bindings") != plan["bindings"]
        or checks.get("queue") != "catalog_list:{runtime_run_id}"
        or checks.get("outbox") != checks["queue"]
        or checks.get("pipeline") != "catalog.products"
        or checks.get("delivery") != ["transactional"] * (len(targets) or 1)
        or checks.get("strict") is not True
    ):
        raise Rejected("preflight_failed")
    bindings = plan["bindings"]
    return {
        **plan,
        "bindings": {k: v["instance"] for k, v in bindings.items()},
        "readiness": {
            **capabilities,
            "ready": True,
            "identity": proof,
            "observed_at": report["observed_at"],
            "capacity": report["capacity"],
            "image_id": checks["image_id"],
            "python": checks["python"],
            "strider": checks["strider"],
            "pipeline": checks["pipeline"],
            "delivery": checks["delivery"],
            **({"sink_targets": targets} if targets else {}),
            "strict": True,
            "registry_digest": checks["registry_digest"],
            "resources": {
                "catalog_redis": {
                    "kind": "redis",
                    "db": bindings["catalog_redis"]["db"],
                    "queue": checks["queue"],
                    "outbox": checks["outbox"],
                },
                "catalog_mysql": {
                    "kind": "mysql",
                    "db": bindings["catalog_mysql"]["db"],
                    "table": "products",
                },
            },
        },
    }

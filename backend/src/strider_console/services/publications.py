"""外部 CI 和执行环境交给 Console 的只读、无凭据交接目录。"""

import json
import os
import re
import time
from pathlib import Path

import yaml

from strider_console.release_manifest import DeliveryError, load_release_manifest
from strider_console.manifest import (
    valid_binding_meta,
    VERSION_RE,
    ManifestError,
    parse_manifest,
    supports_seed_plan,
    uses_nodes,
    valid_current_batch,
    valid_identifier,
    valid_targets,
    validate_runtime_attestation,
    validate_session_bindings,
)
from strider_console.services.settlement import (
    UnsupportedSettlement,
    expected_script_contract,
    resolve_settlement,
    valid_queue_governance,
)
from strider_console.services.snapshots import request_digest

ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
REF = re.compile(r"(?:refs/(?:heads|tags)/[A-Za-z0-9_.\-/]{1,180}|[0-9a-f]{40})")
FACTORY_SPEC = re.compile(r"[a-zA-Z_]\w*(?:\.[a-zA-Z_]\w*)*:[a-zA-Z]\w*", re.ASCII)
TTL = 15


class Rejected(Exception):
    def __init__(self, reason, status=422):
        self.reason = reason
        self.status = status
        super().__init__(reason)


_EXPLICIT_NODE_ERRORS = (
    "parquet_verifier_unavailable",
    "runtime_mismatch",
    "worker_protocol_mismatch",
    "image_mismatch",
    "registry_mismatch",
    "binding_mismatch",
    "preflight_failed",
    "session_provider_probe_missing",
    "session_provider_probe_invalid",
    "session_provider_mismatch",
    "session_provider_unreachable",
    "session_ref_missing",
    "session_expired",
    "manual_verification_required",
    "session_provider_capability_missing",
    "secret_provider_probe_missing",
    "secret_provider_probe_invalid",
    "secret_provider_unavailable",
    "secret_provider_unreachable",
    "secret_provider_invalid_value",
    "secret_ref_missing",
)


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
    if not isinstance(item, dict):
        raise Rejected("invalid_catalog")
    has_runtime_att = "runtime_attestation" in item
    _fields(
        item,
        "repository git_ref git_sha image_digest image_id source_digest lock_digest "
        "python_version framework_version manifest registry passed"
        + (" runtime_attestation" if has_runtime_att else ""),
    )
    if item["repository"] != repository or item["passed"] is not True:
        raise Rejected("build_unverified")
    if (
        not all(
            isinstance(v, str)
            for k, v in item.items()
            if k not in ("registry", "passed", "runtime_attestation")
        )
        or not REF.fullmatch(item["git_ref"])
        or not re.fullmatch("[0-9a-f]{40}", item["git_sha"])
        or (not item["git_ref"].startswith("refs/") and item["git_ref"] != item["git_sha"])
        or not all(
            DIGEST.fullmatch(item[k])
            for k in ("image_digest", "image_id", "source_digest", "lock_digest")
        )
        or not re.fullmatch(r"3\.\d+\.\d+", item["python_version"])
        or not VERSION_RE.fullmatch(item["framework_version"])
    ):
        raise Rejected("build_identity")
    try:
        manifest = parse_manifest(item["manifest"], framework_version=item["framework_version"])
    except ManifestError as exc:
        raise Rejected("invalid_manifest") from exc
    if manifest.project != project_id:
        raise Rejected("build_unverified")
    reg = item["registry"]
    if not isinstance(reg, dict) or reg.keys() != manifest.entries.keys():
        raise Rejected("registry_mismatch")
    for name, entry in manifest.entries.items():
        spec = reg.get(name)
        if entry.is_script:
            if not isinstance(spec, str) or not FACTORY_SPEC.fullmatch(spec):
                raise Rejected("registry_mismatch")
        elif spec != entry.factory:
            raise Rejected("registry_mismatch")

    non_python_stacks = {
        entry.runtime_stack
        for entry in manifest.entries.values()
        if entry.runtime_stack != "python"
    }
    runtime_attestation = None
    if non_python_stacks and not has_runtime_att:
        raise Rejected("runtime_attestation_missing")
    if has_runtime_att:
        try:
            runtime_attestation = validate_runtime_attestation(
                item["runtime_attestation"], required_stacks=non_python_stacks
            )
        except ValueError as exc:
            raise Rejected("invalid_runtime_attestation") from exc

    validation = {
        "verified": True,
        "kind": "external_ci",
        **{k: item[k] for k in ("git_ref", "image_id", "python_version", "source_digest")},
    }
    if runtime_attestation is not None:
        validation["runtime_attestation"] = runtime_attestation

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
        "validation": validation,
    }


def target(target_id, version, environment):
    return _target(target_id, read_file("targets.json").get(target_id), version, environment)


def _target(target_id, plan, version, environment):
    if not isinstance(plan, dict):
        raise Rejected("invalid_catalog")
    try:
        manifest = parse_manifest(
            version["manifest"], framework_version=version["framework_version"]
        )
    except ManifestError as exc:
        raise Rejected("invalid_manifest") from exc

    cooperative = "cooperation" in plan
    has_backend = "backend" in plan
    has_sessions = "session_bindings" in plan
    backend = plan.get("backend", "local")
    if backend not in ("local", "docker"):
        raise Rejected("invalid_target")
    if cooperative:
        entry = manifest.spiders.get(plan["cooperation"])
        if not entry or not entry.cooperative or entry.recovery_modes:
            raise Rejected("invalid_cooperation")

    _fields(
        plan,
        "project_id environment release_id pool control_ref config_revision binding_revision bindings"
        + (" cooperation" if cooperative else "")
        + (" backend" if has_backend else "")
        + (" session_bindings" if has_sessions else ""),
    )
    if (
        plan["project_id"] != version["project_id"]
        or plan["environment"] != environment
        or plan["release_id"] != version["id"]
        or version["validation"].get("kind") != "external_ci"
    ):
        raise Rejected("target_mismatch")
    if not all(
        isinstance(v, str) and ID.fullmatch(v)
        for k, v in plan.items()
        if k not in ("bindings", "session_bindings")
    ):
        raise Rejected("invalid_target")
    namespace = ":".join(
        (plan["project_id"], environment, plan["release_id"], plan["pool"], target_id)
    )
    if len(namespace) > 192:
        raise Rejected("invalid_target")

    required_session_refs = {
        entry.capabilities.session_ref
        for entry in manifest.entries.values()
        if entry.capabilities.session_mode == "shared_ref" and entry.capabilities.session_ref
    }
    normalized_sessions = None
    if required_session_refs or has_sessions:
        try:
            normalized_sessions = validate_session_bindings(
                plan.get("session_bindings"), required_refs=required_session_refs
            )
        except ValueError as exc:
            raise Rejected("invalid_session_binding") from exc

    bindings = plan["bindings"]
    declared_aliases = {alias for entry in manifest.spiders.values() for alias in entry.connections}
    if not isinstance(bindings, dict) or bindings.keys() != declared_aliases:
        raise Rejected("invalid_binding")
    for spec in bindings.values():
        if not isinstance(spec, dict) or "kind" not in spec:
            raise Rejected("invalid_binding")
        if spec["kind"] == "mysql":
            _fields(spec, "kind instance db")
            if (
                not isinstance(spec["instance"], str)
                or not ID.fullmatch(spec["instance"])
                or not isinstance(spec["db"], str)
                or not ID.fullmatch(spec["db"])
            ):
                raise Rejected("invalid_binding")
        elif spec["kind"] == "redis":
            if not {"kind", "instance", "db"} <= spec.keys() or spec.keys() - {
                "kind",
                "instance",
                "db",
                "generation",
            }:
                raise Rejected("invalid_binding")
            if (
                not isinstance(spec["instance"], str)
                or not ID.fullmatch(spec["instance"])
                or type(spec["db"]) is not int
                or spec["db"] < 0
                or (
                    "generation" in spec
                    and (type(spec["generation"]) is not int or spec["generation"] < 1)
                )
            ):
                raise Rejected("invalid_binding")
        else:
            raise Rejected("invalid_binding")
    result = {"id": target_id, "namespace": namespace, **plan}
    if normalized_sessions is not None:
        result["session_bindings"] = normalized_sessions
    return result


def _validate_session_provider_checks(session_bindings, checks):
    """Validate runtime session-provider metadata without accepting credentials or state."""
    if not session_bindings:
        return {}
    observed = checks.get("session_providers") if isinstance(checks, dict) else None
    if not isinstance(observed, dict) or set(observed) != set(session_bindings):
        raise Rejected("session_provider_probe_missing")
    normalized = {}
    now = time.time()
    for ref, binding in session_bindings.items():
        probe = observed.get(ref)
        if not isinstance(probe, dict):
            raise Rejected("session_provider_probe_invalid")
        if probe.get("provider") != binding.get("provider"):
            raise Rejected("session_provider_mismatch")
        if probe.get("reachable") is not True:
            raise Rejected("session_provider_unreachable")
        if probe.get("session_ref_exists") is not True:
            raise Rejected("session_ref_missing")
        expires_at = probe.get("expires_at")
        if type(expires_at) not in (int, float) or not float(expires_at) > now:
            raise Rejected("session_expired")
        if probe.get("requires_manual_intervention") is True:
            raise Rejected("manual_verification_required")
        capabilities = probe.get("capabilities")
        if not isinstance(capabilities, list) or not all(
            isinstance(item, str) and item for item in capabilities
        ):
            raise Rejected("session_provider_probe_invalid")
        if binding.get("version_cas") is True and "cas_refresh" not in capabilities:
            raise Rejected("session_provider_capability_missing")
        version = probe.get("version")
        if type(version) is not int or version < 0:
            raise Rejected("session_provider_probe_invalid")
        normalized[ref] = {
            "provider": probe["provider"],
            "reachable": True,
            "session_ref_exists": True,
            "version": version,
            "expires_at": float(expires_at),
            "requires_manual_intervention": False,
            "capabilities": sorted(set(capabilities)),
        }
    return normalized


def _artifact_belongs_to_project(item, project_id: str, repository: str) -> bool:
    if not isinstance(item, dict):
        return False
    raw_manifest = item.get("manifest")
    if isinstance(raw_manifest, str):
        try:
            parsed = parse_manifest(raw_manifest)
            return parsed.project == project_id
        except ManifestError:
            try:
                doc = yaml.safe_load(raw_manifest)
                if isinstance(doc, dict) and isinstance(doc.get("project"), str):
                    return doc["project"] == project_id
            except yaml.YAMLError:
                pass
    return item.get("repository") == repository


def inspect_choices(project_id, repository, environment):
    """一次读取目录，返回合法候选项（附带轻量本地心跳探测）及仅属本范围的脱敏诊断列表。"""
    builds = read_file("artifacts.json")
    plans = read_file("targets.json")

    scoped_targets = []
    for key, plan in plans.items():
        if (
            isinstance(plan, dict)
            and plan.get("project_id") == project_id
            and plan.get("environment") == environment
        ):
            scoped_targets.append((key, plan))

    versions = {}
    failed_builds = {}
    diagnostics = []

    for key, item in builds.items():
        if not ID.fullmatch(key):
            if _artifact_belongs_to_project(item, project_id, repository):
                diagnostics.append(
                    {
                        "stage": "artifact",
                        "artifact_id": None,
                        "target_id": None,
                        "reason": "build_identity",
                    }
                )
            continue
        try:
            versions[key] = _artifact(key, item, project_id, repository)
        except Rejected as exc:
            if _artifact_belongs_to_project(item, project_id, repository):
                failed_builds[key] = exc.reason
                diagnostics.append(
                    {
                        "stage": "artifact",
                        "artifact_id": key,
                        "target_id": None,
                        "reason": exc.reason,
                    }
                )

    options = {}
    target_statuses = {}
    for key, plan in scoped_targets:
        if not ID.fullmatch(key):
            diagnostics.append(
                {
                    "stage": "target",
                    "artifact_id": None,
                    "target_id": None,
                    "reason": "invalid_target",
                }
            )
            continue
        build = plan.get("release_id")
        if not isinstance(build, str) or not ID.fullmatch(build):
            diagnostics.append(
                {
                    "stage": "target",
                    "artifact_id": None,
                    "target_id": key,
                    "reason": "target_mismatch",
                }
            )
            continue
        if build not in versions:
            diagnostics.append(
                {
                    "stage": "target",
                    "artifact_id": build,
                    "target_id": key,
                    "reason": "artifact_invalid" if build in failed_builds else "artifact_missing",
                }
            )
            continue
        try:
            validated_plan = _target(key, plan, versions[build], environment)
        except Rejected as exc:
            diagnostics.append(
                {
                    "stage": "target",
                    "artifact_id": build,
                    "target_id": key,
                    "reason": exc.reason,
                }
            )
            continue
        options.setdefault(build, []).append(key)
        proof = identity(validated_plan, versions[build])
        try:
            report = heartbeat(key, proof)
        except Rejected as exc:
            target_statuses[key] = {
                "ready": False,
                "reason": exc.reason,
                "observed_at": None,
                "capacity": None,
            }
        else:
            target_statuses[key] = {
                "ready": True,
                "reason": None,
                "observed_at": report.get("observed_at"),
                "capacity": report.get("capacity"),
            }

    artifacts = [
        {
            "artifact_id": key,
            "git_sha": versions[key]["git_sha"],
            "git_ref": versions[key]["validation"]["git_ref"],
            "image_digest": versions[key]["image_digest"],
            "framework_version": versions[key]["framework_version"],
            "targets": sorted(options[key]),
            "target_statuses": {tid: target_statuses[tid] for tid in sorted(options[key])},
        }
        for key in sorted(options)
    ]
    diagnostics.sort(
        key=lambda d: (
            d["stage"],
            d["artifact_id"] or "",
            d["target_id"] or "",
            d["reason"],
        )
    )
    return artifacts, diagnostics[:50]


def choices(project_id, repository, environment):
    # 目录只读一次。未通过登记校验的制品和目标都不下发，提交时仍按当时的目录复核。
    artifacts, _ = inspect_choices(project_id, repository, environment)
    return [
        {k: v for k, v in item.items() if k != "target_statuses"}
        for item in artifacts
    ]


def identity(plan, version):
    # 部署 ID 不足以证明相同配置；用冻结发布内容及整份非敏感计划绑定心跳。
    return request_digest({"target": plan, "release": version})


def reports_current(reports):
    now = time.time()
    return all(type(observed := report.get("observed_at")) is int and 0 <= now - observed < TTL
               for report in reports)


def _fresh(report, expected):
    if report.get("identity") != expected:
        raise Rejected("target_mismatch")
    error = report.get("error")
    if error in _EXPLICIT_NODE_ERRORS:
        raise Rejected(error)
    if (
        error is not None
        or not reports_current((report,))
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
        or not isinstance(checks.get("strider"), str)
        or not VERSION_RE.fullmatch(checks["strider"])
    ):
        raise Rejected("invalid_node_report")
    if "labels" in report:
        from strider_console.profiles import normalize_node_labels

        try:
            report = {**report, "labels": list(normalize_node_labels(report.get("labels")))}
        except ValueError as exc:
            raise Rejected("invalid_node_report") from exc
    return report


def heartbeat(target_id, expected):
    root = os.environ.get("CONSOLE_PUBLICATIONS")
    if root:
        path = Path(root) / "live" / target_id / "nodes"
        if path.is_dir():
            explicit_error: Rejected | None = None
            try:
                for directory in sorted(path.iterdir()):
                    try:
                        return node_report(target_id, expected, directory.name)
                    except Rejected as exc:
                        if exc.reason in _EXPLICIT_NODE_ERRORS and explicit_error is None:
                            explicit_error = exc
                        continue
            except OSError as exc:
                raise Rejected("publication_unavailable", 503) from exc
            if explicit_error is not None:
                raise explicit_error
            raise Rejected("deployment_not_ready", 409)
    return _fresh(read_file(f"live/{target_id}/status.json"), expected)


def node_checks(checks):
    # 预检子进程 PID 与 Redis 进程 run_id 随重启变化，不参与部署能力比较。
    return request_digest(
        {
            k: v
            for k, v in checks.items()
            if k not in ("preflight_pids", "redis_process_ids") and not k.endswith("_pid")
        }
    )


def current_release(framework_version):
    """读取历史记录不受此限制。新工作须与本端交付清单匹配，心跳只能证明在线。"""
    try:
        return framework_version == load_release_manifest()["strider"]["version"]
    except DeliveryError:
        return False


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

    manifest = parse_manifest(version["manifest"], framework_version=version["framework_version"])
    expected_entries = {name: entry.kind for name, entry in manifest.spiders.items()}
    planned_backend = plan.pop("backend", None)
    planned_sessions = plan.pop("session_bindings", None)
    reported_backend = report.get("backend")
    backend = planned_backend or reported_backend or "local"
    if backend == "local" and (reported_backend == "docker" or report.get("node_id")):
        raise Rejected("invalid_node_route")
    if backend == "docker" and (reported_backend != "docker" or not report.get("node_id")):
        raise Rejected("invalid_node_route")

    capabilities = {"backend": backend, "entries": expected_entries}
    if planned_sessions is not None:
        capabilities["session_bindings"] = planned_sessions
        capabilities["session_providers"] = _validate_session_provider_checks(
            planned_sessions, checks
        )
    expected_att = version["validation"].get("runtime_attestation")
    if expected_att is not None:
        if checks.get("runtime_attestation") != expected_att:
            raise Rejected("runtime_mismatch")
        capabilities["runtime_attestation"] = expected_att
    if uses_nodes(capabilities):
        if report.get("namespace") != node_namespace(plan["namespace"], report.get("node_id", "")):
            raise Rejected("invalid_node_route")
        capabilities["node_checks"] = node_checks(checks)
        if "docker_seed_protocol" in checks:
            capabilities["docker_seed_protocol"] = checks["docker_seed_protocol"]
            if not supports_seed_plan(capabilities):
                raise Rejected("preflight_failed")

    if "cooperation" in plan:
        coop_entry = plan.pop("cooperation")
        entry = manifest.spiders[coop_entry]
        coop_meta = (checks.get("cooperation") or {}).get(coop_entry)
        if not supports_seed_plan(capabilities):
            raise Rejected("invalid_cooperation")
        # 节点池在受理事务中为整组分配槽位，单个节点只需能容纳分配给它的成员。
        if not valid_binding_meta(coop_meta) or (
            not uses_nodes(capabilities) and report["capacity"] < entry.cooperative_consumers + 1
        ):
            raise Rejected("preflight_failed")
        capabilities["cooperation"] = {
            "entry": coop_entry,
            "consumers": entry.cooperative_consumers,
            **coop_meta,
        }

    if checks.get("entries") != expected_entries:
        raise Rejected("preflight_failed")

    strider_entries = {name: e for name, e in manifest.entries.items() if not e.is_script}
    script_entries = {name: e for name, e in manifest.entries.items() if e.is_script}

    if script_entries:
        raw_contracts = checks.get("entry_contracts")
        if not isinstance(raw_contracts, dict) or set(raw_contracts) != set(script_entries):
            raise Rejected("preflight_failed")
        verified_contracts = {}
        for name, entry in script_entries.items():
            expected_contract = expected_script_contract(entry)
            if expected_contract is None or raw_contracts.get(name) != expected_contract:
                raise Rejected("preflight_failed")
            verified_contracts[name] = expected_contract
        capabilities["entry_contracts"] = verified_contracts

    task_entries = [name for name, e in strider_entries.items() if e.kind == "TaskSpider"]
    if task_entries:
        task_tables = checks.get("task_tables")
        if (
            not isinstance(task_tables, dict)
            or set(task_tables) != set(task_entries)
            or not all(valid_identifier(table) for table in task_tables.values())
        ):
            raise Rejected("preflight_failed")
        capabilities["task_tables"] = task_tables

    batch_entries = [name for name, e in strider_entries.items() if e.kind == "BatchSpider"]
    if batch_entries:
        batches = checks.get("batches")
        if (
            not isinstance(batches, dict)
            or set(batches) != set(batch_entries)
            or not all(valid_current_batch(cfg) for cfg in batches.values())
        ):
            raise Rejected("preflight_failed")
        capabilities["batches"] = batches

    recovery_entries = {
        name: entry for name, entry in strider_entries.items() if entry.recovery_modes
    }
    if recovery_entries:
        recovery = checks.get("recovery")
        if not isinstance(recovery, dict) or set(recovery) != set(recovery_entries):
            raise Rejected("preflight_failed")
        for name, entry in recovery_entries.items():
            item = recovery[name]
            if (
                not isinstance(item, dict)
                or item.get("modes") != list(entry.recovery_modes)
                or not valid_binding_meta(item.get("plan"))
            ):
                raise Rejected("preflight_failed")
        capabilities["recovery"] = recovery

    redis_entries = {name for name, entry in strider_entries.items() if entry.kind != "AirSpider"}
    if redis_entries:
        governance = checks.get("queue_governance")
        if (not isinstance(governance, dict) or set(governance) != redis_entries
                or not all(valid_queue_governance(value) for value in governance.values())):
            raise Rejected("preflight_failed")
        capabilities["queue_governance"] = governance

    targets = checks.get("sink_targets")
    if strider_entries:
        if not valid_targets(targets):
            raise Rejected("preflight_failed")
        entry_targets = checks.get("entry_sink_targets")
        entry_deliveries = checks.get("entry_deliveries")
        if entry_targets is not None or entry_deliveries is not None:
            if (
                not isinstance(entry_targets, dict)
                or not isinstance(entry_deliveries, dict)
                or set(entry_targets) != set(strider_entries)
                or set(entry_deliveries) != set(strider_entries)
            ):
                raise Rejected("preflight_failed")
            for name in strider_entries:
                sub = entry_targets[name]
                if (
                    not valid_targets(sub)
                    or entry_deliveries[name] != ["transactional"] * len(sub)
                    or any(targets.get(k) != v for k, v in sub.items())
                ):
                    raise Rejected("preflight_failed")
            capabilities["entry_sink_targets"] = entry_targets
            capabilities["entry_deliveries"] = entry_deliveries

        sink_isolation = checks.get("sink_isolation")
        if sink_isolation is not None and not isinstance(sink_isolation, dict):
            raise Rejected("isolation_unverified")
        verified_isolation = {}
        for name, entry in strider_entries.items():
            pol = entry.resource_policy
            if pol.sink_lock == "exclusive_table":
                continue
            entry_sinks = (entry_targets or {}).get(name) if entry_targets else targets
            if not isinstance(sink_isolation, dict) or not entry_sinks:
                raise Rejected("isolation_unverified")
            for sink_id in entry_sinks:
                spec = sink_isolation.get(sink_id)
                if not isinstance(spec, dict) or spec.get("mode") != pol.sink_lock:
                    raise Rejected("isolation_unverified")
                if pol.sink_lock == "partition_mutex":
                    if (
                        spec.get("partition_column") != pol.partition_column
                        or spec.get("unique_constraint") is not True
                    ):
                        raise Rejected("isolation_unverified")
                    verified = {
                        "mode": "partition_mutex",
                        "partition_column": pol.partition_column,
                        "unique_constraint": True,
                    }
                elif pol.sink_lock == "concurrent_write":
                    if (
                        spec.get("write_policy") != pol.write_policy
                        or spec.get("idempotent") is not True
                    ):
                        raise Rejected("isolation_unverified")
                    verified = {
                        "mode": "concurrent_write",
                        "write_policy": pol.write_policy,
                        "idempotent": True,
                    }
                else:
                    raise Rejected("isolation_unverified")
                if isinstance(spec.get("verified_indexes"), list) and all(
                    valid_identifier(idx) for idx in spec["verified_indexes"]
                ):
                    verified["verified_indexes"] = list(spec["verified_indexes"])
                if spec.get("source") == "information_schema":
                    verified["source"] = "information_schema"
                verified_isolation[sink_id] = verified
        if verified_isolation:
            capabilities["sink_isolation"] = verified_isolation

    if (
        checks.get("python") != version["validation"]["python_version"]
        or checks.get("strider") != version["framework_version"]
        or checks.get("registry_digest") != request_digest(version["registry"])
        or checks.get("bindings") != plan["bindings"]
        or (strider_entries and checks.get("delivery") != ["transactional"] * len(targets))
        or checks.get("strict") is not True
    ):
        raise Rejected("preflight_failed")

    bindings = plan["bindings"]
    strider_aliases = {alias for entry in strider_entries.values() for alias in entry.connections}
    redis_aliases = {
        alias
        for alias, spec in bindings.items()
        if spec["kind"] == "redis" and alias in strider_aliases
    }
    observed_generations = checks.get("redis_generations")
    if observed_generations is not None:
        if not isinstance(observed_generations, dict) or set(observed_generations) != redis_aliases:
            raise Rejected("preflight_failed")
        for alias in redis_aliases:
            if observed_generations[alias] != bindings[alias].get("generation", 1):
                raise Rejected("binding_mismatch")
    observed_process_ids = checks.get("redis_process_ids")
    if observed_process_ids is not None:
        if (
            not isinstance(observed_process_ids, dict)
            or set(observed_process_ids) != redis_aliases
            or not all(isinstance(v, str) and v for v in observed_process_ids.values())
        ):
            raise Rejected("preflight_failed")

    resources = {}
    for alias, spec in bindings.items():
        if spec["kind"] == "redis":
            resources[alias] = {
                "kind": "redis",
                "db": spec["db"],
                "generation": spec.get("generation", 1),
                "queue": "{entry}:{runtime_run_id}",
                "outbox": "{entry}:{runtime_run_id}",
            }
        else:
            resources[alias] = {
                "kind": "mysql",
                "db": spec["db"],
            }

    flat_bindings = {k: v["instance"] for k, v in bindings.items()}
    readiness = {
        **capabilities,
        "ready": True,
        "identity": proof,
        "observed_at": report["observed_at"],
        "capacity": report["capacity"],
        "image_id": checks["image_id"],
        "python": checks["python"],
        "strider": checks["strider"],
        **({"pipeline": checks["pipeline"]} if "pipeline" in checks else {}),
        **({"delivery": checks["delivery"]} if strider_entries else {}),
        **({"sink_targets": targets} if strider_entries else {}),
        **({"redis_process_ids": observed_process_ids} if observed_process_ids else {}),
        "strict": True,
        "registry_digest": checks["registry_digest"],
        "resources": resources,
    }
    for entry in manifest.spiders.values():
        try:
            resolve_settlement(entry, flat_bindings, readiness)
        except UnsupportedSettlement as exc:
            raise Rejected(exc.reason) from exc

    return {
        **plan,
        "bindings": flat_bindings,
        "readiness": readiness,
    }

"""首个执行的持久化。调用方拥有事务、作业锁、触发决定和资源占用。"""

import hashlib
import json
from uuid import uuid4

from sqlalchemy import Connection, select, text

from strider_console.manifest import (
    parse_manifest, supports_seed_plan, uses_nodes, valid_cooperation_binding, valid_recovery_plan,
)
from strider_console.models import (
    crawl_run,
    deployment,
    dispatch_outbox,
    execution,
    job,
    release,
    trigger_record,
)


def request_digest(value: dict) -> str:
    """派发身份合同：保留数组顺序，排除序列化空白和对象键序差异。"""
    raw = json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def local_operations(snapshot):
    """从冻结的部署能力决定可用运维工具（含本地与远程 Docker 分层能力）。"""
    return snapshot["deployment"].get("local_operations", [])


def supports_operation(snapshot: dict, kind: str) -> bool:
    """按运行类型与后端能力判断 diagnostics / recover / rerun 是否受支持。"""
    ops = local_operations(snapshot)
    if kind == "diagnostics":
        return "diagnostics" in ops
    if kind == "recover":
        if snapshot.get("dry_run") is True:
            return False
        if snapshot.get("spider_kind") == "PythonScript":
            caps = snapshot.get("capabilities") or {}
            return (
                "recovery" in ops
                and caps.get("checkpoint_mode") == "file_cursor"
                and snapshot.get("recovery_mode") == "file_cursor"
            )
        return (
            "recovery" in ops
            and supports_seed_plan(snapshot["deployment"])
            and (not uses_nodes(snapshot["deployment"]) or (
                valid_recovery_plan(snapshot.get("recovery_plan"))
                and snapshot["recovery_plan"]["mode"] == snapshot.get("recovery_mode")
            ))
            and "members" not in snapshot
            and snapshot.get("spider_kind") in ("Spider", "AirSpider")
        )
    if kind == "rerun":
        if ("cooperation" in snapshot or "recovery_plan" in snapshot) and not supports_seed_plan(snapshot["deployment"]):
            return False
        return "recovery" in ops or "rerun" in ops
    return False


def cooperation_plan(runtime_id, members, binding, entry):
    """首次启动和独立重跑都从已预检的声明构造完整身份。"""
    if not valid_cooperation_binding(binding, entry) or len(members) != binding["consumers"] + 1:
        raise ValueError("协作部署声明与成员不匹配")
    return {
        "runtime_run_id": runtime_id,
        "seeder_id": members[0]["control_run_id"],
        "consumer_ids": [m["control_run_id"] for m in members[1:]],
        "binding_id": binding["binding_id"],
        "snapshot_id": binding["snapshot_id"],
        "seed_count": binding["seed_count"],
    }


def freeze_group(snapshot, binding, entry, placements):
    """本地共享控制命名空间，节点部署沿用各成员路由。独立重跑生成全新的成员身份。"""
    from strider_console.services.run_directives import new_control_run_id

    if not valid_cooperation_binding(binding, entry) or snapshot.get("recovery_mode", "none") != "none":
        raise ValueError("无效的冻结协作声明")
    if placements is None:
        placements = [None] * (binding["consumers"] + 1)
    members = [
        {
            "execution_id": snapshot["execution_id"] if i == 0 else f"exec_{uuid4().hex}",
            "control_run_id": new_control_run_id(spider=True, directive_kind="dry_run" if snapshot.get("dry_run") else None),
            "role": "seeder" if i == 0 else "consumer",
            "slot": max(0, i - 1),
            "node": placement,
        }
        for i, placement in enumerate(placements)
    ]
    snapshot["cooperation"] = cooperation_plan(snapshot["runtime_run_id"], members, binding, entry)
    snapshot["members"] = members
    snapshot["control_run_id"] = members[0]["control_run_id"]
    snapshot["deployment"]["local_operations"] = ["diagnostics", "rerun"]


def record_initial_run(
    conn: Connection,
    *,
    trigger_id: str,
    crawl_run_id: str,
    runtime_run_id: str,
    execution_id: str,
    control_run_id: str,
    intent_id: str,
    parameters: dict[str, int | bool | str],
    resource_keys: list[str],
    node=None,
    resource_profile: dict | None = None,
    dry_run: bool = False,
    dry_run_options: dict | None = None,
) -> None:
    """只接受已决触发及已解析的实际参数；不自行提交、不联系控制层。"""
    row = conn.execute(
        select(
            trigger_record.c.response,
            job.c.project_id,
            job.c.id.label("job_id"),
            job.c.revision,
            job.c.entry,
            job.c.acceptance_rules,
            job.c.recovery_mode,
            job.c.mutex_rules,
            job.c.resource_profile,
            job.c.auto_recovery_policy,
            deployment.c.id.label("deployment_id"),
            deployment.c.environment,
            deployment.c.pool,
            deployment.c.control_ref,
            deployment.c.namespace,
            deployment.c.config_revision,
            deployment.c.binding_revision,
            deployment.c.bindings,
            deployment.c.readiness,
            release.c.id.label("release_id"),
            release.c.git_sha,
            release.c.image_digest,
            release.c.lock_digest,
            release.c.manifest,
            release.c.registry,
            release.c.validation,
            release.c.framework_version,
        )
        .select_from(trigger_record.join(job).join(deployment).join(release))
        .where(trigger_record.c.id == trigger_id, trigger_record.c.decision == "ACCEPTED")
    ).one()
    manifest = parse_manifest(row.manifest, framework_version=row.framework_version)
    entry = manifest.spiders[row.entry]
    entry_bindings = {k: row.bindings[k] for k in entry.connections if k in row.bindings}
    backend = row.readiness.get("backend", "docker" if node else "local")

    snapshot = {
        "project_id": row.project_id,
        "job_id": row.job_id,
        "job_revision": row.revision,
        "entry": row.entry,
        "entry_kind": entry.kind,
        "spider_kind": entry.kind,
        "runner_type": entry.runner_type,
        "runtime_stack": entry.runtime_stack,
        "capabilities": entry.capabilities.as_dict(),
        "parameters": parameters,
        "mutex_rules": row.mutex_rules,
        "resource_keys": sorted(resource_keys),
        "acceptance_rules": row.acceptance_rules,
        "recovery_mode": row.recovery_mode,
        "release": {
            "id": row.release_id,
            "git_sha": row.git_sha,
            "image_digest": row.image_digest,
            "lock_digest": row.lock_digest,
            "framework_version": row.framework_version,
            "manifest_digest": hashlib.sha256(row.manifest.encode("utf-8")).hexdigest(),
            "registry_digest": request_digest(row.registry),
        },
        "deployment": {
            "id": row.deployment_id,
            "environment": row.environment,
            "pool": row.pool,
            "backend": backend,
            "control_ref": row.control_ref,
            "namespace": row.namespace,
            "config_revision": row.config_revision,
            "binding_revision": row.binding_revision,
            "bindings": entry_bindings,
        },
        "trigger_id": trigger_id,
        "crawl_run_id": crawl_run_id,
        "runtime_run_id": runtime_run_id,
        "execution_id": execution_id,
        "control_run_id": control_run_id,
    }
    if dry_run:
        snapshot["dry_run"] = True
        if dry_run_options:
            snapshot["dry_run_options"] = dict(dry_run_options)
    if entry.is_script:
        if (
            not dry_run
            and entry.capabilities.checkpoint_mode == "file_cursor"
            and row.recovery_mode == "file_cursor"
        ):
            snapshot["deployment"]["local_operations"] = ["recovery", "rerun"]
        else:
            snapshot["deployment"]["local_operations"] = ["rerun"]
    elif backend == "local":
        operations = ["diagnostics"]
        if not dry_run and entry.kind in ("Spider", "AirSpider"):
            operations.append("recovery")
        else:
            operations.append("rerun")
        snapshot["deployment"]["local_operations"] = operations
    elif backend == "docker":
        dep = snapshot["deployment"]
        dep["local_operations"] = ["diagnostics", "rerun"]
        if (entry.cooperative or row.recovery_mode != "none") and supports_seed_plan(row.readiness):
            dep["docker_seed_protocol"] = row.readiness["docker_seed_protocol"]
            dep["node_checks"] = row.readiness["node_checks"]
            if not dry_run and not entry.cooperative:
                dep["local_operations"].append("recovery")
    if node:
        from strider_console.services.publications import node_namespace

        primary = node[0]
        snapshot["deployment"].update(
            node=primary,
            base_namespace=row.namespace,
            namespace=node_namespace(row.namespace, primary["id"]),
        )
    coop = row.readiness.get("cooperation")
    if isinstance(coop, dict) and coop.get("entry") == row.entry:
        freeze_group(snapshot, coop, entry, node)
    if "selected_trigger_id" in row.response:
        snapshot["selected_trigger_id"] = row.response["selected_trigger_id"]
    if "schedule" in row.response:
        snapshot["schedule"] = row.response["schedule"]
    if entry.kind == "TaskSpider":
        snapshot["deployment"]["task_table"] = (
            (row.readiness.get("task_tables") or {}).get(row.entry) or row.readiness["task_table"]
        )
    if entry.kind == "BatchSpider":
        snapshot["deployment"]["batch"] = (
            (row.readiness.get("batches") or {}).get(row.entry) or row.readiness["batch"]
        )
    from strider_console.services.settlement import (
        entry_script_contract,
        entry_sink_targets,
        resolve_settlement,
        uses_native_spider_inventory,
    )

    if entry.is_script:
        script_contract = entry_script_contract(row.readiness, row.entry)
        if script_contract is not None:
            snapshot["deployment"]["script_contract"] = script_contract
    else:
        entry_targets = entry_sink_targets(row.readiness, row.entry)
        if entry_targets:
            snapshot["deployment"]["sink_targets"] = entry_targets
    if isinstance(row.readiness.get("runtime_attestation"), dict):
        snapshot["deployment"]["runtime_attestation"] = row.readiness["runtime_attestation"]
    if (
        entry.capabilities.session_mode == "shared_ref"
        and entry.capabilities.session_ref
        and isinstance(row.readiness.get("session_bindings"), dict)
        and isinstance(row.readiness["session_bindings"].get(entry.capabilities.session_ref), dict)
    ):
        sb_meta = row.readiness["session_bindings"][entry.capabilities.session_ref]
        snapshot["session_binding"] = {
            "ref": entry.capabilities.session_ref,
            "restore_strategy": entry.capabilities.session_restore_strategy,
            **sb_meta,
        }
    if entry.is_script and entry.settlement_adapter == "script.artifact_check" and entry.artifacts:
        rule_floors = (
            row.acceptance_rules.get("min_records")
            if isinstance(row.acceptance_rules, dict)
            and isinstance(row.acceptance_rules.get("min_records"), dict)
            else {}
        )
        frozen_artifacts = []
        for art in entry.artifacts:
            eff_min = max(art.min_records, int(rule_floors.get(art.id, art.min_records)))
            frozen_artifacts.append(
                {
                    "id": art.id,
                    "resolved_relative_path": art.resolve_path(parameters),
                    "format": art.format,
                    "required_fields": list(art.required_fields),
                    "min_records": eff_min,
                    "max_bytes": art.max_bytes,
                }
            )
        snapshot["artifact_contract"] = {
            "root_ref": "run_artifacts",
            "artifacts": frozen_artifacts,
        }
    resources_meta = row.readiness.get("resources") or {}
    redis_alias = next(
        (
            alias
            for alias in entry.connections
            if (resources_meta.get(alias) or {}).get("kind") == "redis"
        ),
        None,
    )
    if redis_alias is not None and redis_alias in row.bindings:
        if not entry.is_script:
            snapshot["deployment"]["queue_governance"] = row.readiness["queue_governance"][row.entry]
        snapshot["deployment"]["redis_identity"] = {
            "dataset_id": row.bindings[redis_alias],
            "generation": resources_meta[redis_alias].get("generation", 1),
            "process_run_id": (row.readiness.get("redis_process_ids") or {}).get(redis_alias),
        }
    snapshot["settlement"] = resolve_settlement(
        entry, row.bindings, row.readiness, row.acceptance_rules
    )
    # 仅新运行选择减写。旧快照即使为 none，重发 START 仍沿用原证明策略。
    if (not dry_run and row.recovery_mode == "none" and uses_native_spider_inventory(snapshot)
            and "queue_governance" in snapshot["deployment"] and snapshot["deployment"].get("sink_targets")):
        snapshot["retain_output_proof"] = False
    snapshot["resource_policy"] = entry.resource_policy.as_frozen(parameters)
    if resource_profile is not None:
        snapshot["resource_profile"] = resource_profile
    else:
        from strider_console.profiles import get_profile

        snapshot["resource_profile"] = get_profile(
            row.resource_profile or entry.resource_profile
        ).as_frozen()
    if (
        not dry_run
        and isinstance(row.auto_recovery_policy, dict)
        and row.auto_recovery_policy.get("enabled")
    ):
        snapshot["auto_recovery_policy"] = {
            **row.auto_recovery_policy,
            "policy_revision": row.revision,
        }
    if row.readiness.get("identity"):
        snapshot["deployment"]["identity"] = row.readiness["identity"]
    if row.validation.get("kind") == "external_ci":
        snapshot["release"]["git_ref"] = row.validation["git_ref"]
    if row.recovery_mode != "none" and not entry.is_script:
        entry_recovery = (row.readiness.get("recovery") or {})[row.entry]
        plan = {"mode": row.recovery_mode, **entry_recovery["plan"]}
        if not valid_recovery_plan(plan) or plan["mode"] != row.recovery_mode:
            raise ValueError("无效的恢复部署声明")
        snapshot["recovery_plan"] = plan
    persist_start(conn, snapshot, intent_id)
    for member in snapshot.get("members", [])[1:]:
        persist_start(conn, member_snapshot(snapshot, member), f"start_{uuid4().hex}")


def member_snapshot(snapshot, member):
    """成员的 START 摘要覆盖整组名单与本成员的独立控制路由。"""
    from strider_console.services.publications import node_namespace

    dep = snapshot["deployment"]
    node = member["node"]
    if dep.get("backend", "local") == "local" and node is None and not dep.get("node"):
        return dict(snapshot, control_run_id=member["control_run_id"], execution_id=member["execution_id"])
    return dict(
        snapshot,
        control_run_id=member["control_run_id"],
        execution_id=member["execution_id"],
        deployment=dict(dep, node=node, namespace=node_namespace(dep["base_namespace"], node["id"])),
    )


def effective(snapshot, execution_id, control_id, recovery):
    """逻辑运行保留首次快照；后继只叠加本次执行身份、获准的接续依据与重分配的节点槽位。"""
    if "members" in snapshot:
        for member in snapshot["members"]:
            if member["execution_id"] == execution_id:
                return member_snapshot(snapshot, member)
        raise ValueError("执行不在冻结的协作名单中")
    if not recovery:
        return snapshot
    dep = snapshot["deployment"]
    keys = snapshot["resource_keys"]
    if isinstance(recovery.get("node"), dict):
        from strider_console.profiles import placement_slots
        from strider_console.services.publications import node_namespace
        from strider_console.services.resources import node_slot

        new_node = recovery["node"]
        if "recovery_plan" in snapshot and new_node["id"] != dep["node"]["id"]:
            raise ValueError("原地恢复必须沿用前序控制节点")
        base_ns = dep.get("base_namespace") or dep["namespace"]
        dep = dict(
            dep,
            node=new_node,
            base_namespace=base_ns,
            namespace=node_namespace(base_ns, new_node["id"]),
        )
        biz_keys = [k for k in keys if json.loads(k)[0] != "node"]
        node_keys = [
            node_slot(snapshot["project_id"], dep["environment"], dep["pool"], new_node["id"], s_idx)
            for s_idx in placement_slots(new_node)
        ]
        keys = sorted([*biz_keys, *node_keys])
    return dict(
        snapshot,
        execution_id=execution_id,
        control_run_id=control_id,
        recovery=recovery,
        deployment=dep,
        resource_keys=keys,
    )


def persist_start(conn, snapshot, intent_id, *, attempt=1):
    crawl_run_id = snapshot["crawl_run_id"]
    execution_id = snapshot["execution_id"]
    member = next(
        (m for m in snapshot.get("members", []) if m["execution_id"] == execution_id), None
    )
    if attempt == 1 and (not member or member["role"] == "seeder"):
        conn.execute(
            crawl_run.insert().values(
                id=crawl_run_id,
                trigger_id=snapshot["trigger_id"],
                runtime_run_id=snapshot["runtime_run_id"],
                parent_run_id=snapshot.get("parent_run_id"),
                snapshot=snapshot,
            )
        )
    elif attempt > 1:
        # 原地恢复沿用 Run，新执行仅由新一代的实际异常入队。
        conn.execute(
            crawl_run.update().where(crawl_run.c.id == crawl_run_id)
            .values(recovery_failure_at=None, recovery_due_at=None, recovery_evaluation=None)
        )
    conn.execute(
        execution.insert().values(
            id=execution_id,
            crawl_run_id=crawl_run_id,
            control_run_id=snapshot["control_run_id"],
            role=member["role"] if member else "worker",
            slot=member["slot"] if member else 0,
            attempt=attempt,
            recovery=snapshot.get("recovery"),
            alert_due_at=text("UTC_TIMESTAMP(6)"),
            control_ref=snapshot["deployment"]["control_ref"],
            namespace=snapshot["deployment"]["namespace"],
        )
    )
    conn.execute(
        dispatch_outbox.insert().values(
            id=intent_id,
            execution_id=execution_id,
            action="START",
            request_digest=request_digest(snapshot),
        )
    )


def read_snapshot(conn: Connection, crawl_run_id: str) -> dict:
    """历史运行只读已落库的冻结值，不回查当前作业。"""
    return conn.execute(
        select(crawl_run.c.snapshot).where(crawl_run.c.id == crawl_run_id)
    ).scalar_one()

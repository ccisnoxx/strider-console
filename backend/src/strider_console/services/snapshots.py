"""首个执行的持久化。调用方拥有事务、作业锁、触发决定和资源占用。"""

import hashlib
import json
from uuid import uuid4

from sqlalchemy import Connection, select, text

from strider_console.manifest import RECOVERY_VERSION, TASK_VERSION, catalog_plan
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
    """从冻结的本地部署能力决定可用工具；旧快照保持原合同。"""
    version = snapshot["release"]["framework_version"]
    if version == RECOVERY_VERSION:
        return ["diagnostics", "recovery"]
    if version == TASK_VERSION:
        return ["diagnostics"]
    return snapshot["deployment"].get("local_operations", [])


def record_initial_run(
    conn: Connection,
    *,
    trigger_id: str,
    crawl_run_id: str,
    runtime_run_id: str,
    execution_id: str,
    control_run_id: str,
    intent_id: str,
    parameters: dict[str, int],
    resource_keys: list[str],
    node=None,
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
    route = {"control_ref": row.control_ref, "namespace": row.namespace}
    snapshot = {
        "project_id": row.project_id,
        "job_id": row.job_id,
        "job_revision": row.revision,
        "entry": row.entry,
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
            **route,
            "config_revision": row.config_revision,
            "binding_revision": row.binding_revision,
            "bindings": row.bindings,
        },
        "trigger_id": trigger_id,
        "crawl_run_id": crawl_run_id,
        "runtime_run_id": runtime_run_id,
        "execution_id": execution_id,
        "control_run_id": control_run_id,
    }
    if row.readiness.get("backend") == "local":
        snapshot["deployment"]["backend"] = "local"
        operations = []
        if "task_table" in row.readiness:
            operations.append("diagnostics")
        if "recovery_modes" in row.readiness:
            operations.append("recovery")
        if operations:
            snapshot["deployment"]["local_operations"] = operations
    if node:
        from strider_console.services.publications import node_namespace

        primary = node[0]
        snapshot["deployment"].update(
            node=primary, base_namespace=row.namespace, namespace=node_namespace(row.namespace, primary["id"])
        )
        if len(node) > 1:
            members = [
                {
                    "execution_id": execution_id if i == 0 else f"exec_{uuid4().hex}",
                    "control_run_id": f"run_{uuid4().hex}",
                    "role": "seeder" if i == 0 else "consumer",
                    "slot": max(0, i - 1),
                    "node": placement,
                }
                for i, placement in enumerate(node)
            ]
            snapshot["members"] = members
            snapshot["control_run_id"] = members[0]["control_run_id"]
            snapshot["cooperation"] = {
                "runtime_run_id": runtime_run_id,
                "seeder_id": members[0]["control_run_id"],
                "consumer_ids": [m["control_run_id"] for m in members[1:]],
                "seed_count": 10, "binding_id": "catalog-v1", "snapshot_id": "P01-P10-v1",
            }
    if "schedule" in row.response:
        snapshot["schedule"] = row.response["schedule"]
    if "entries" in row.readiness:
        snapshot["spider_kind"] = row.readiness["entries"][row.entry]
        if snapshot["spider_kind"] == "TaskSpider":
            snapshot["deployment"]["task_table"] = row.readiness["task_table"]
        if snapshot["spider_kind"] == "BatchSpider":
            snapshot["deployment"]["batch"] = row.readiness["batch"]
        if snapshot["spider_kind"] == "AirSpider":
            snapshot["deployment"]["bindings"] = {"catalog_mysql": row.bindings["catalog_mysql"]}
    if "sink_targets" in row.readiness:
        snapshot["deployment"]["sink_targets"] = row.readiness["sink_targets"]
    if row.readiness.get("identity"):
        snapshot["deployment"]["identity"] = row.readiness["identity"]
    if row.validation.get("kind") == "external_ci":
        snapshot["release"]["git_ref"] = row.validation["git_ref"]
    if row.recovery_mode != "none":
        snapshot["recovery_plan"] = catalog_plan(row.recovery_mode)
    persist_start(conn, snapshot, intent_id)
    for member in snapshot.get("members", [])[1:]:
        persist_start(conn, member_snapshot(snapshot, member), f"start_{uuid4().hex}")


def member_snapshot(snapshot, member):
    """成员的 START 摘要覆盖整组名单与本成员的独立控制路由。"""
    from strider_console.services.publications import node_namespace

    dep = snapshot["deployment"]
    node = member["node"]
    return dict(
        snapshot,
        control_run_id=member["control_run_id"],
        execution_id=member["execution_id"],
        deployment=dict(dep, node=node, namespace=node_namespace(dep["base_namespace"], node["id"])),
    )


def effective(snapshot, execution_id, control_id, recovery):
    """逻辑运行保留首次快照；后继只叠加本次执行身份和获准的接续依据。"""
    if "members" in snapshot:
        for member in snapshot["members"]:
            if member["execution_id"] == execution_id:
                return member_snapshot(snapshot, member)
        raise ValueError("执行不在冻结的协作名单中")
    if not recovery:
        return snapshot
    return dict(snapshot, execution_id=execution_id, control_run_id=control_id, recovery=recovery)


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

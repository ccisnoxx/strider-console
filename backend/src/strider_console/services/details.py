"""从平台快照与已归档事件读取；Web 不接触控制路由或 Worker 连接。"""

import json

import sqlalchemy as sa

from strider_console.manifest import BATCH, TASK_TABLE
from strider_console.models import (
    crawl_run,
    execution,
    resource_claim,
    run_event,
)
from strider_console.services.commits import read_revisions
from strider_console.services.history import projection, summary, utc_text
from strider_console.services.snapshots import local_operations
from strider_console.services.triggers import NotFound, authorize_run


def _kind(key):
    parts = json.loads(key)
    if parts[0] == "node":
        return "node"
    if parts[0] == "job":
        return "compute"
    if parts[0] == "batch":
        return "coordinator"
    if parts[0] == "mysql" and parts[3] in (TASK_TABLE, BATCH["source"]):
        return "task_source"
    return parts[3] if parts[0] == "redis" else "sink"


def detail(conn, operator, run_id):
    run = conn.execute(projection().where(crawl_run.c.id == run_id)).one_or_none()
    if run is None:
        raise NotFound
    grant = authorize_run(conn, operator, run, "run.read")
    snapshot = run.snapshot
    visible = run_event.c.execution_id == run.execution_id
    if "members" in snapshot:
        # 控制轨迹属于选中的实例；组级验收与释放始终归档在投种者上。
        visible = sa.or_(visible, sa.and_(
            run_event.c.execution_id == snapshot["execution_id"],
            run_event.c.source.in_(("cooperation", "assessment", "release")),
        ))
    events = conn.execute(
        sa.select(run_event)
        .where(visible)
        .order_by(run_event.c.observed_at, run_event.c.event_key)
    )
    seeds = None
    assessment = {}
    history = []
    for event in events:
        item = {
            "source": event.source,
            "owner_epoch": event.owner_epoch,
            "occurred_at": utc_text(event.occurred_at),
            "observed_at": utc_text(event.observed_at),
        }
        payload = event.payload
        if event.source == "cooperation":
            item.update(payload)
        elif event.source == "assessment":
            if "members" in snapshot or event.owner_epoch == run.owner_epoch:
                assessment = payload
            if "delivery_revisions" in payload:
                item["delivery_revisions"] = payload["delivery_revisions"]
            item["acceptance_status"] = payload["acceptance_status"]
        elif event.source == "receipt":
            item.update(
                status=payload["status"],
                exit_code=payload["exit_code"],
                run_result=payload["run_result"],
            )
        elif event.source == "control":
            if event.owner_epoch == run.owner_epoch:
                seeds = payload.get("seeds")
            for key in ("status", "activation_stage", "termination_unverified", "launch_pending"):
                item[key] = payload[key]
        elif event.source == "exit":
            item.update(exit_code=payload["exit_code"], backend=payload["source"])
        elif event.source in ("release", "conflict", "manual"):
            item["reason"] = payload["reason"]
        elif event.source == "console":
            item["action"] = event.event_key
            if "reason" in payload:
                item["reason"] = payload["reason"]
        if "released" in payload:
            item["released"] = [
                {"kind": _kind(key), "generation": generation}
                for key, generation in sorted(payload["released"].items())
            ]
        history.append(item)
    held = [
        {
            "kind": _kind(key),
            "generation": generation,
            "reason": reason,
        }
        for key, generation, reason in conn.execute(
            sa.select(
                resource_claim.c.resource_key, resource_claim.c.generation, resource_claim.c.reason
            )
            .where(resource_claim.c.crawl_run_id == run_id)
            .order_by(resource_claim.c.resource_key)
        )
    ]
    roster = {m["execution_id"]: m for m in snapshot.get("members", [])}
    node = roster[run.execution_id]["node"] if roster else snapshot["deployment"].get("node")
    attempts = [
        {"execution_id": e.id, "control_run_id": e.control_run_id, "attempt": e.attempt,
         **({"role": e.role, "slot": e.slot,
             **({"node": roster[e.id]["node"]} if grant.role == "operator" else {})}
            if roster else {}),
         "control_status": e.control_status, "exit_status": e.exit_status,
         "exit_code": e.exit_code, "owner_epoch": e.owner_epoch,
         "resume_from": e.recovery["resume_from"] if e.recovery else None,
         "prior_keys": e.recovery["prior_keys"] if e.recovery else []}
        for e in conn.execute(sa.select(execution).where(
            execution.c.crawl_run_id == run_id
        ).order_by(execution.c.attempt, execution.c.role.desc(), execution.c.slot))
    ]
    grant.record(conn, "read")
    return {
        **summary(run, grant.role),
        "parameters": snapshot["parameters"],
        "attempts": attempts,
        "local_operations": local_operations(snapshot),
        "seeds": seeds,
        "schedule": snapshot.get("schedule"),
        "instance": {
            "role": run.role, "slot": run.slot, "attempt": run.attempt,
            **({"node": node} if grant.role == "operator" and node else {}),
        },
        "config_revision": snapshot["deployment"]["config_revision"],
        "binding_revision": snapshot["deployment"]["binding_revision"],
        "delivery_status": assessment.get("delivery_status", "unknown"),
        "run_result": assessment.get("run_result"),
        "risks": assessment.get("risks", []),
        "business": assessment.get("business"),
        **(
            {
                "delivery_summaries": read_revisions(
                    conn, run_id, assessment.get("delivery_revisions")
                )
            }
            if "sink_targets" in snapshot["deployment"]
            else {}
        ),
        **({"task_monitor": assessment["task_monitor"]} if "task_monitor" in assessment else {}),
        **({"batch_monitor": assessment["batch_monitor"]} if "batch_monitor" in assessment else {}),
        "inventory": assessment.get("inventory"),
        "conflicts": assessment.get("conflicts", []),
        "settled": assessment.get("settled", False),
        "held": held,
        "manual_review": any(item["source"] == "manual" for item in history),
        "events": history,
    }

"""作业页的只读投影。作业看当前部署，历史触发看当次决定冻结的范围。"""

from dataclasses import asdict

import sqlalchemy as sa

from strider_console.manifest import ManifestError, parse_manifest
from strider_console.models import (
    deployment,
    deployment_default,
    job,
    release,
    schedule,
    trigger_record,
)
from strider_console.scheduler.cron import utc_text
from strider_console.services import access
from strider_console.services.resources import NotReady
from strider_console.services.settlement import (
    UnsupportedSettlement,
    entry_sink_targets,
    resolve_settlement,
)
from strider_console.services.triggers import verified_entries


def _creation(conn, project_id, environment):
    pointer = deployment_default.c
    current = conn.execute(
        sa.select(deployment_default).where(
            pointer.project_id == project_id, pointer.environment == environment
        )
    ).one_or_none()
    if not current:
        return {"reason": "no_default"}
    target = conn.execute(
        sa.select(deployment).where(
            deployment.c.id == current.deployment_id,
            deployment.c.project_id == project_id,
            deployment.c.environment == environment,
        )
    ).one_or_none()
    if not target:
        return {"reason": "entry_not_ready"}
    try:
        entries = verified_entries(conn, target)
    except NotReady:
        return {"reason": "entry_not_ready"}
    settleable = []
    sink_ids = set()
    for entry in entries.values():
        try:
            resolve_settlement(entry, target.bindings, target.readiness)
        except UnsupportedSettlement:
            continue
        targets = entry_sink_targets(target.readiness, entry.name) or {}
        sink_ids.update(targets)
        settleable.append(
            {
                "name": entry.name,
                "kind": entry.kind,
                "recovery_modes": entry.recovery_modes,
                "sink_ids": sorted(targets),
                "parameters": {key: asdict(rule) for key, rule in entry.properties.items()},
            }
        )
    if not settleable:
        return {"reason": "entry_not_ready"}
    return {
        "deployment_id": target.id,
        "default_revision": current.revision,
        "sink_ids": sorted(sink_ids),
        "entries": settleable,
    }


def _recent(conn, project_id, environment, job_id):
    t = trigger_record.c
    records = conn.execute(
        sa.select(t.id, t.source, t.decision, t.reason, t.created_at, t.scheduled_at, t.response)
        .where(
            t.job_id == job_id,
            t.response["project_id"].as_string() == project_id,
            t.response["environment"].as_string() == environment,
        )
        .order_by(t.created_at.desc(), t.id.desc())
        .limit(10)
    )
    return [
        {
            "trigger_id": row.id,
            "source": row.source,
            "decision": row.decision,
            "reason": row.reason,
            "created_at": utc_text(row.created_at),
            "scheduled_at": utc_text(row.scheduled_at) if row.scheduled_at else None,
            "crawl_run_id": row.response["crawl_run_id"],
            # 原始 blocked_by 可指向其他范围，只读取受理时已经脱敏的响应。
            "blocked_by": row.response.get("blocked_by"),
        }
        for row in records
    ]


def _jobs(conn, project_id, environment):
    d, j, r, s = deployment.c, job.c, release.c, schedule.c
    records = conn.execute(
        sa.select(
            j.id, j.entry, j.recovery_mode, j.deployment_id, j.parameters, j.revision, j.acceptance_rules,
            r.id.label("release_id"), r.manifest, r.framework_version,
            s.revision.label("schedule_revision"), s.enabled, s.cron, s.timezone,
            s.catch_up_minutes, s.next_at,
        )
        .select_from(
            job.join(deployment).join(release).outerjoin(
                schedule, sa.and_(s.job_id == j.id, s.environment == environment)
            )
        )
        .where(j.project_id == project_id, d.environment == environment)
        .order_by(j.created_at.desc(), j.id)
    )
    schemas = {}
    for row in records:
        try:
            if row.release_id not in schemas:
                schemas[row.release_id] = parse_manifest(
                    row.manifest, framework_version=row.framework_version
                ).spiders
            parameters = schemas[row.release_id][row.entry].resolve(row.parameters)
        except (KeyError, ManifestError):
            # 历史部署可能已不符合当前清单；仍能查看与暂停，不退回原始参数。
            parameters = None
        yield {
            "job_id": row.id,
            "revision": row.revision,
            "deployment_id": row.deployment_id,
            "entry": row.entry,
            "recovery_mode": row.recovery_mode,
            "parameters": parameters,
            "min_inserted": {
                key: str(value) for key, value in row.acceptance_rules.get("min_inserted", {}).items()
            },
            "schedule": None if row.schedule_revision is None else {
                "revision": row.schedule_revision,
                "enabled": row.enabled,
                "cron": row.cron,
                "timezone": row.timezone,
                "catch_up_minutes": row.catch_up_minutes,
                "next_at": utc_text(row.next_at) if row.next_at else None,
            },
        }


def page(conn, actor, project_id, environment, selected):
    grant = access.authorize(conn, actor, "job.list", project_id, environment, project_id)
    jobs = list(_jobs(conn, project_id, environment))
    if selected is not None and not any(item["job_id"] == selected for item in jobs):
        raise access.NotFound
    if not selected and jobs:
        selected = jobs[0]["job_id"]
    result = {
        "role": grant.role,
        "can_start": access.permits(grant.role, environment, "run.start"),
        "can_schedule": access.permits(grant.role, environment, "schedule.write"),
        "creation": (
            _creation(conn, project_id, environment)
            if access.permits(grant.role, environment, "job.create")
            else None
        ),
        "jobs": jobs,
        "selected_job_id": selected,
        "recent": _recent(conn, project_id, environment, selected) if selected else [],
    }
    grant.record(conn, "read")
    return result

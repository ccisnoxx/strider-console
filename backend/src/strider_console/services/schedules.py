"""作业由当前默认部署创建；计划编辑不改变已受理运行。"""

from uuid import uuid4

import sqlalchemy as sa

from strider_console.manifest import ManifestError
from strider_console.models import deployment, deployment_default, job, project, schedule
from strider_console.scheduler.cron import Calendar, InvalidSchedule, utc_text
from strider_console.services import access
from strider_console.services.resources import NotReady
from strider_console.services.settlement import (
    UnsupportedSettlement,
    entry_sink_targets,
    resolve_settlement,
)
from strider_console.services.triggers import verified_entry


def create_job(conn, actor, body):
    fields = {"project_id", "environment", "entry", "expected_default_revision"}
    if (
        not fields <= body.keys()
        or body.keys() - fields - {"parameters", "min_inserted", "recovery_mode"}
        or not all(isinstance(body[k], str) for k in ("project_id", "environment", "entry"))
        or type(body["expected_default_revision"]) is not int
    ):
        return {"error": "invalid_request"}, 400
    project_id = body["project_id"]
    env = access.known_environment(conn, project_id, body["environment"])
    # 与切换默认部署串行，防止切换刚扫描完作业后再插入跟随旧版的新作业。
    conn.scalar(sa.select(project.c.id).where(project.c.id == project_id).with_for_update())
    job_id = f"job_{uuid4().hex}"
    grant = access.authorize(conn, actor, "job.create", project_id, env, job_id)
    default = conn.execute(
        sa.select(deployment_default)
        .where(
            deployment_default.c.project_id == project_id,
            deployment_default.c.environment == env,
        )
        .with_for_update()
    ).one_or_none()
    if default is None or default.revision != body["expected_default_revision"]:
        grant.record(conn, "rejected", reason="default_changed")
        return {"error": "default_changed"}, 409
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == default.deployment_id)
    ).one()
    parameters = body.get("parameters", {})
    try:
        if target.environment != env:
            raise NotReady
        entry = verified_entry(conn, target, body["entry"])
        entry.resolve(parameters)
    except NotReady:
        grant.record(conn, "rejected", reason="entry_not_ready")
        return {"error": "entry_not_ready"}, 409
    except ManifestError:
        grant.record(conn, "rejected", reason="invalid_parameters")
        return {"error": "invalid_parameters"}, 400
    mode = body.get("recovery_mode", "none")
    if mode not in ("none", *entry.recovery_modes):
        grant.record(conn, "rejected", reason="unsupported_recovery")
        return {"error": "unsupported_recovery"}, 400
    rules = {}
    targets = entry_sink_targets(target.readiness, entry.name) or {}
    if "min_inserted" in body:
        limits = body["min_inserted"]
        if (
            not isinstance(limits, dict)
            or not limits
            or not limits.keys() <= targets.keys()
            or any(type(v) is not int or not 0 <= v <= 2**63 - 1 for v in limits.values())
        ):
            grant.record(conn, "rejected", reason="invalid_delivery_rule")
            return {"error": "invalid_delivery_rule"}, 400
        rules["min_inserted"] = limits
    try:
        resolve_settlement(entry, target.bindings, target.readiness, rules)
    except UnsupportedSettlement as exc:
        grant.record(conn, "rejected", reason=exc.reason)
        return {"error": exc.reason}, 422
    conn.execute(
        job.insert().values(
            id=job_id,
            project_id=project_id,
            deployment_id=target.id,
            revision=1,
            entry=entry.name,
            parameters=parameters,
            mutex_rules={"overlap": "SKIP"},
            recovery_mode=mode,
            acceptance_rules=rules,
        )
    )
    grant.record(conn, "created")
    return {"job_id": job_id, "deployment_id": target.id, "revision": 1}, 201


def _view(values):
    return {
        **values,
        "next_at": utc_text(values["next_at"]) if values["next_at"] else None,
    }


def _save(conn, current, target, grant, plan, body):
    expected = body.get("expected_revision")
    if type(expected) is not int or expected < 0:
        raise InvalidSchedule("invalid_revision")
    if expected != (plan.revision if plan else 0):
        grant.record(conn, "rejected", reason="schedule_changed")
        return {"error": "schedule_changed"}, 409

    if body.keys() == {"expected_revision", "enabled"} and plan:
        calendar = Calendar(plan.cron, plan.timezone)
        window = plan.catch_up_minutes
    else:
        if body.keys() - {"expected_revision", "cron", "timezone", "enabled", "catch_up_minutes"}:
            raise InvalidSchedule("invalid_request")
        calendar = Calendar(body.get("cron"), body.get("timezone"))
        window = body.get("catch_up_minutes", plan.catch_up_minutes if plan else 30)
    enabled = body.get("enabled", plan.enabled if plan else True)
    if type(window) is not int or not 1 <= window <= 2_147_483_647:
        raise InvalidSchedule("invalid_window")
    if type(enabled) is not bool:
        raise InvalidSchedule("invalid_request")
    # 重复启用不能跳过已经到期、尚未处理的时刻。
    if plan and (calendar.cron, calendar.zone.key, window, enabled) == (
        plan.cron,
        plan.timezone,
        plan.catch_up_minutes,
        plan.enabled,
    ):
        grant.record(conn, "unchanged")
        return _view(dict(plan._mapping)), 200
    now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
    first = next(calendar.after(now))
    values = {
        "id": plan.id if plan else f"sch_{uuid4().hex}",
        "job_id": current.id,
        "revision": expected + 1,
        "environment": target.environment,
        "cron": calendar.cron,
        "timezone": calendar.zone.key,
        "catch_up_minutes": window,
        "enabled": enabled,
        "next_at": first if enabled else None,
        "last_trigger_id": plan.last_trigger_id if plan else None,
    }
    if plan:
        conn.execute(schedule.update().where(schedule.c.id == plan.id).values(**values))
    else:
        conn.execute(schedule.insert().values(**values))
    grant.record(conn, "saved" if enabled else "paused")
    return _view(values), 200


def manage(conn, actor, action, job_id, body):
    query = sa.select(job).where(job.c.id == job_id)
    if action == "schedule.write":
        query = query.with_for_update()
    current = conn.execute(query).one_or_none()
    if not current:
        raise access.NotFound
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == current.deployment_id)
    ).one()
    grant = access.authorize(conn, actor, action, current.project_id, target.environment, job_id)
    try:
        if action == "schedule.preview":
            if body.keys() != {"cron", "timezone"}:
                raise InvalidSchedule("invalid_request")
            calendar = Calendar(body["cron"], body["timezone"])
            now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
            times = calendar.preview(now)
            grant.record(conn, "previewed")
            return {"as_of": utc_text(now), "times": times}, 200

        query = sa.select(schedule).where(schedule.c.job_id == job_id)
        if action == "schedule.write":
            query = query.with_for_update()
        plan = conn.execute(query).one_or_none()
        if plan and plan.environment != target.environment:
            raise access.NotFound
        if action == "schedule.read":
            if not plan:
                raise access.NotFound
            grant.record(conn, "read")
            return _view(dict(plan._mapping)), 200
        return _save(conn, current, target, grant, plan, body)
    except InvalidSchedule as exc:
        grant.record(conn, "rejected", reason=str(exc))
        return {"error": str(exc)}, 400

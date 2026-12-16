"""后台进程先对账，再处理到期计划。计划只落 MySQL，不直接派发。"""

import time
from datetime import timedelta

import sqlalchemy as sa

from strider_console.models import deployment, job, schedule, trigger_record
from strider_console.scheduler.cron import Calendar, utc_text
from strider_console.services.snapshots import request_digest
from strider_console.services.triggers import Conflict, decide, is_mysql_deadlock

s = schedule.c


def _trigger(conn, current, target, plan, moment, skip):
    kind = getattr(plan, "kind", None) or "cron"
    info = {
        "id": plan.id,
        "revision": plan.revision,
        "environment": plan.environment,
        "kind": kind,
        "timezone": plan.timezone,
        "catch_up_minutes": plan.catch_up_minutes,
        "scheduled_at": utc_text(moment),
    }
    if kind == "cron":
        info["cron"] = plan.cron
    elif kind == "interval":
        info["interval_seconds"] = plan.interval_seconds
        info["interval_mode"] = plan.interval_mode or "fixed_rate"
    elif kind == "date":
        info["run_at"] = utc_text(plan.run_at) if plan.run_at else utc_text(moment)
    key = f"schedule:{plan.id}:{info['scheduled_at']}"
    digest = request_digest(info)
    # 保存点连同本次占用一起撤销，不回滚同一批中更早的跳过记录。
    try:
        with conn.begin_nested():
            return decide(
                conn,
                current,
                target,
                trigger_key=key,
                digest=digest,
                caller="scheduler",
                supplied={},
                scheduled_at=moment,
                schedule_info=info,
                skip_reason=skip,
            )
    except sa.exc.IntegrityError as exc:
        if exc.orig.args[0] != 1062 or "uq_trigger_key" not in str(exc.orig):
            raise
        original = conn.execute(
            sa.select(trigger_record.c.request_digest, trigger_record.c.response).where(
                trigger_record.c.job_id == current.id, trigger_record.c.trigger_key == key
            )
        ).one()
        if original.request_digest != digest:
            raise Conflict
        return original.response


def _advance(conn, job_id):
    # 与计划编辑统一按作业、计划、资源顺序加锁。候选扫描不能代替锁内复读。
    current = conn.execute(
        sa.select(job).where(job.c.id == job_id).with_for_update(skip_locked=True)
    ).one_or_none()
    if current is None:
        return [], []
    plan = conn.execute(sa.select(schedule).where(s.job_id == job_id).with_for_update()).one()
    now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
    if not plan.enabled or plan.next_at > now:
        return [], []
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == current.deployment_id)
    ).one()
    kind = getattr(plan, "kind", None) or "cron"
    window = timedelta(minutes=plan.catch_up_minutes)
    moment = plan.next_at

    if kind == "date":
        # catch_up_minutes=0 表示错过即跳过，保留 60 秒调度轮询抖动宽限避免正常到期被误判过期。
        effective_window = timedelta(seconds=60) if plan.catch_up_minutes == 0 else window
        skip = "misfire_expired" if now - moment > effective_window else None
        result = _trigger(conn, current, target, plan, moment, skip)
        # 指定时间单次计划到期推进一次后同事务自动关闭，满足 ck_schedule_cursor 且绝不重复触发。
        conn.execute(
            schedule.update()
            .where(s.id == plan.id)
            .values(enabled=False, next_at=None, last_trigger_id=result["trigger_id"])
        )
        return [result], ([(now, moment)] if skip is None else [])

    if kind == "interval":
        step = timedelta(seconds=plan.interval_seconds)

        def _interval_after(start):
            cur = start
            while True:
                cur = cur + step
                yield cur

        upcoming = _interval_after(moment)
    else:
        upcoming = Calendar(plan.cron, plan.timezone).after(moment)

    results = []
    due_lags = []
    # 长时间停机按批保留每个错过的决定；不能把批末误认为最近一次。
    for _ in range(120):
        following = next(upcoming)
        skip = None
        if now - moment > window:
            skip = "misfire_expired"
        elif following <= now:
            skip = "misfire_superseded"
        results.append(_trigger(conn, current, target, plan, moment, skip))
        if skip is None:
            due_lags.append((now, moment))
        moment = following
        if moment > now:
            break
    conn.execute(
        schedule.update()
        .where(s.id == plan.id)
        .values(next_at=moment, last_trigger_id=results[-1]["trigger_id"])
    )
    return results, due_lags


def tick(engine, *, runtime_metrics=None):
    with engine.connect() as conn:
        candidates = conn.scalars(
            sa.select(s.job_id)
            .where(s.enabled.is_(True), s.next_at <= sa.func.utc_timestamp(6))
            .order_by(s.next_at, s.job_id)
            .limit(32)
        ).all()
    results = []
    for job_id in candidates:
        for attempt in range(4):
            try:
                with engine.execution_options(isolation_level="READ COMMITTED").begin() as conn:
                    batch, due_lags = _advance(conn, job_id)
                break
            except sa.exc.OperationalError as exc:
                if attempt < 3 and is_mysql_deadlock(exc):
                    time.sleep(0.01 * (attempt + 1))
                    continue
                raise
        results.extend(batch)
        if runtime_metrics is not None:
            for observed_at, scheduled_at in due_lags:
                runtime_metrics.observe_schedule_due_lag(observed_at, scheduled_at)
    return results

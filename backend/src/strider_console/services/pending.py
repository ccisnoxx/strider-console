"""等待槽持有首次等待上限。最终胜出的不可变触发记录决定计划上限与来源。"""

from datetime import datetime, timedelta
from uuid import uuid4

import sqlalchemy as sa

from strider_console.models import pending_trigger, trigger_record
from strider_console.services.snapshots import request_digest

pt = pending_trigger.c


def schedule_window(kind, minutes):
    # date 零补偿仍需容纳一次 60 秒轮询。计划截止端点允许受理。
    return timedelta(seconds=60) if kind == "date" and minutes == 0 else timedelta(minutes=minutes)


def latest_start(moment, info):
    return moment + schedule_window(info["kind"], info["catch_up_minutes"])


def selected_id(row):
    # 旧槽只记录首次触发。合并过且无明确胜出者的槽不能回查当前计划猜测。
    return row.selected_trigger_id or (row.origin_trigger_id if not row.coalesced_count else None)


def selected_trigger(conn, row):
    tr = trigger_record.c
    selected = conn.execute(sa.select(trigger_record).where(
        tr.id == selected_id(row), tr.job_id == row.job_id,
        tr.source == row.source, tr.caller == row.caller, tr.decision == "QUEUED",
    )).one_or_none()
    if selected is None or selected.response.get("pending_trigger_id") != row.id:
        return None
    if row.source == "schedule":
        info = selected.response.get("schedule")
        if not info or selected.scheduled_at is None or info["environment"] != row.environment:
            return None
    return selected


def expiry(row, selected, now):
    if selected is None:
        return "ABORTED", "pending_origin_unknown"
    # 两个时限均已过时，按最先失效的条件记录原因。相等时等待上限先失效。
    if row.source == "schedule":
        limit = latest_start(selected.scheduled_at, selected.response["schedule"])
        if limit < row.deadline_at and now > limit:
            return "EXPIRED", "misfire_expired"
    if now >= row.deadline_at:
        return "EXPIRED", "replace_timeout" if row.mode == "REPLACE" else "wait_timeout"
    return None


def lock_pending(conn, current, target):
    row = conn.execute(
        sa.select(pending_trigger).where(pt.active_slot == current.id).with_for_update()
    ).one_or_none()
    if row is None or row.environment != target.environment:
        return row
    selected = selected_trigger(conn, row)
    now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
    stop = expiry(row, selected, now)
    if stop is None:
        return row
    record_terminal_block(
        conn, current, row, state=stop[0], reason=stop[1], now=now, blocked_by=row.target_run_id
    )
    return None


def record_terminal_block(
    conn,
    current,
    row,
    *,
    state: str,
    reason: str,
    now,
    blocked_by: str | None = None,
) -> dict:
    selected = selected_trigger(conn, row)
    response = {
        "project_id": current.project_id,
        "environment": row.environment,
        "job_id": current.id,
        "trigger_id": f"tr_{uuid4().hex}",
        "crawl_run_id": None,
        "decision": "BLOCKED",
        "reason": reason,
        "pending_trigger_id": row.id,
        "selected_trigger_id": selected_id(row),
        **({"blocked_by": blocked_by} if blocked_by else {}),
    }
    if selected and row.source == "schedule":
        response["schedule"] = selected.response["schedule"]
    trigger_key = f"pending:{row.id}:{state.lower()}"
    digest = request_digest({"pending_id": row.id, "state": state, "reason": reason})
    conn.execute(
        trigger_record.insert().values(
            id=response["trigger_id"],
            job_id=current.id,
            trigger_key=trigger_key,
            source=row.source,
            caller=row.caller,
            request_digest=digest,
            scheduled_at=selected.scheduled_at if selected else None,
            decision="BLOCKED",
            reason=reason,
            blocked_by=blocked_by,
            response=response,
        )
    )
    conn.execute(
        pending_trigger.update()
        .where(pt.id == row.id)
        .values(
            state=state,
            active_slot=None,
            abort_reason=reason,
            updated_at=now,
        )
    )
    if row.mode == "REPLACE" and reason in (
        "old_run_manual_review",
        "old_run_conflict",
        "old_run_unverified",
        "replace_timeout",
        "misfire_expired",
        "pending_origin_unknown",
    ):
        from strider_console.services import alerts

        alerts.enqueue_replace_abort_alert(
            conn,
            current_job=current,
            environment=row.environment,
            target_run_id=blocked_by or row.target_run_id,
            pending_trigger_id=row.id,
            abort_reason=reason,
            now=now if isinstance(now, datetime) else None,
        )
    return response

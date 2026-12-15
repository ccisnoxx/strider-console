"""从平台快照与已归档事件读取；Web 不接触控制路由或 Worker 连接。"""

import base64
import json
from datetime import UTC, datetime

import sqlalchemy as sa

from strider_console.models import (
    crawl_run,
    execution,
    resource_claim,
    run_event,
)
from strider_console.services import logs
from strider_console.services.commits import commits_page as read_commits_page
from strider_console.services.commits import read_revisions
from strider_console.services.history import projection, summary, utc_text
from strider_console.services.snapshots import local_operations
from strider_console.services.triggers import NotFound, authorize_run

EVENT_INLINE_LIMIT = 100


class InvalidEventCursor(ValueError):
    pass


def _kind(key, task_tables):
    parts = json.loads(key)
    if parts[0] == "node":
        return "node"
    if parts[0] == "job":
        return "compute"
    if parts[0] == "batch":
        return "coordinator"
    if parts[0] == "mysql_partition":
        return "sink_partition"
    if parts[0] == "mysql_concurrent":
        return "sink_concurrent"
    if parts[0] == "mysql" and parts[3] in task_tables:
        return "task_source"
    return parts[3] if parts[0] == "redis" else "sink"


def _visible_events_clause(run, snapshot):
    visible = run_event.c.execution_id == run.execution_id
    if "members" in snapshot:
        # 控制轨迹属于选中的实例；组级验收、人工结案与释放始终归档在投种者上。
        visible = sa.or_(
            visible,
            sa.and_(
                run_event.c.execution_id == snapshot["execution_id"],
                run_event.c.source.in_(
                    ("cooperation", "assessment", "release", "manual", "manual_close")
                ),
            ),
        )
    return visible


def _format_event(event, task_tables: set[str]) -> dict:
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
        for key in ("status", "activation_stage", "termination_unverified", "launch_pending"):
            item[key] = payload[key]
    elif event.source == "exit":
        item.update(exit_code=payload["exit_code"], backend=payload["source"])
    elif event.source in ("release", "conflict", "manual"):
        item["reason"] = payload["reason"]
    elif event.source == "manual_close":
        for key in ("action", "outcome", "operator_id", "reason", "evidence_ref", "operation_id"):
            if key in payload and payload[key] is not None:
                item[key] = payload[key]
        if "evidence_summary" in payload:
            item["evidence_summary"] = payload["evidence_summary"]
    elif event.source == "console":
        item["action"] = event.event_key
        if "reason" in payload:
            item["reason"] = payload["reason"]
    if "released" in payload:
        item["released"] = [
            {"kind": _kind(key, task_tables), "generation": generation}
            for key, generation in sorted(payload["released"].items())
        ]
    return item


def _encode_event_cursor(row) -> str:
    raw = json.dumps(
        [utc_text(row.observed_at), row.event_key, row.id],
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _decode_event_cursor(cursor: str) -> tuple[datetime, str, str]:
    if not isinstance(cursor, str) or not 0 < len(cursor) <= 1024:
        raise InvalidEventCursor("invalid_cursor")
    try:
        fields = json.loads(
            base64.urlsafe_b64decode(cursor.encode("ascii")).decode("utf-8")
        )
        if (
            not isinstance(fields, list)
            or len(fields) != 3
            or not all(isinstance(v, str) and v for v in fields)
        ):
            raise InvalidEventCursor("invalid_cursor")
        observed = datetime.fromisoformat(fields[0]).astimezone(UTC).replace(tzinfo=None)
        return observed, fields[1], fields[2]
    except (ValueError, UnicodeDecodeError) as exc:
        raise InvalidEventCursor("invalid_cursor") from exc


def detail(conn, operator, run_id, *, log_root=None, node_proxies=None):
    run = conn.execute(projection().where(crawl_run.c.id == run_id)).one_or_none()
    if run is None:
        raise NotFound
    grant = authorize_run(conn, operator, run, "run.read")
    snapshot = run.snapshot
    task_tables = {
        snapshot["deployment"].get("task_table"),
        (snapshot["deployment"].get("batch") or {}).get("source"),
    } - {None}
    visible = _visible_events_clause(run, snapshot)
    ev = run_event.c

    # 1. 目标化单行查询最新验收投影、投种游标与人工核对状态，不依赖遍历全量历史事件。
    assess_cond = sa.and_(visible, ev.source == "assessment")
    if "members" not in snapshot:
        assess_cond = sa.and_(assess_cond, ev.owner_epoch == run.owner_epoch)
    assessment = (
        conn.scalar(
            sa.select(ev.payload)
            .where(assess_cond)
            .order_by(ev.observed_at.desc(), ev.event_key.desc(), ev.id.desc())
            .limit(1)
        )
        or {}
    )
    latest_control = conn.scalar(
        sa.select(ev.payload)
        .where(
            ev.execution_id == run.execution_id,
            ev.owner_epoch == run.owner_epoch,
            ev.source == "control",
        )
        .order_by(ev.observed_at.desc(), ev.event_key.desc(), ev.id.desc())
        .limit(1)
    )
    seeds = latest_control.get("seeds") if isinstance(latest_control, dict) else None

    manual_opened = bool(
        conn.scalar(
            sa.select(ev.id)
            .where(visible, ev.source == "manual", ev.owner_epoch == run.owner_epoch)
            .limit(1)
        )
    )
    manual_closed = bool(
        conn.scalar(
            sa.select(ev.id)
            .where(visible, ev.source == "manual_close", ev.owner_epoch == run.owner_epoch)
            .limit(1)
        )
    )

    # 2. 详情仅内联有界事件切片；超大事件流通过 /runs/<id>/events 按游标分页读取。
    events_total = int(
        conn.scalar(sa.select(sa.func.count()).select_from(run_event).where(visible)) or 0
    )
    if events_total <= EVENT_INLINE_LIMIT:
        event_rows = conn.execute(
            sa.select(run_event)
            .where(visible)
            .order_by(ev.observed_at, ev.event_key, ev.id)
        ).all()
        events_truncated = False
        events_before_cursor = None
        events_next_cursor = _encode_event_cursor(event_rows[-1]) if event_rows else None
    else:
        recent_desc = conn.execute(
            sa.select(run_event)
            .where(visible)
            .order_by(ev.observed_at.desc(), ev.event_key.desc(), ev.id.desc())
            .limit(EVENT_INLINE_LIMIT)
        ).all()
        event_rows = list(reversed(recent_desc))
        events_truncated = True
        events_before_cursor = _encode_event_cursor(event_rows[0])
        events_next_cursor = _encode_event_cursor(event_rows[-1])

    history = [_format_event(row, task_tables) for row in event_rows]
    held = [
        {
            "kind": _kind(key, task_tables),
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
        "capabilities": logs.capabilities_for(
            snapshot, log_root=log_root, node_proxies=node_proxies
        ),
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
        **({"resource_policy": snapshot["resource_policy"]} if "resource_policy" in snapshot else {}),
        "delivery_status": assessment.get("delivery_status", "unknown"),
        "run_result": assessment.get("run_result"),
        "risks": assessment.get("risks", []),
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
        "manual_review": manual_opened and not manual_closed,
        "manual_closed": manual_closed,
        "events": history,
        "events_total": events_total,
        "events_truncated": events_truncated,
        "events_before_cursor": events_before_cursor,
        "events_next_cursor": events_next_cursor,
    }


def events_page(
    conn,
    operator,
    run_id: str,
    *,
    cursor: str | None = None,
    limit: int = 50,
    source: str | None = None,
    direction: str = "asc",
) -> dict:
    """按 (observed_at, event_key, id) 稳定游标正/反向分页读取运行事件，每次重新校验权限。"""
    if direction not in ("asc", "desc"):
        raise ValueError("invalid_direction")
    run = conn.execute(projection().where(crawl_run.c.id == run_id)).one_or_none()
    if run is None:
        raise NotFound
    grant = authorize_run(conn, operator, run, "run.read")
    snapshot = run.snapshot
    task_tables = {
        snapshot["deployment"].get("task_table"),
        (snapshot["deployment"].get("batch") or {}).get("source"),
    } - {None}
    visible = _visible_events_clause(run, snapshot)
    ev = run_event.c
    conds = [visible]
    if source:
        conds.append(ev.source == source)
    total_count = int(
        conn.scalar(sa.select(sa.func.count()).select_from(run_event).where(*conds)) or 0
    )
    query_conds = list(conds)
    if cursor is not None:
        c_obs, c_key, c_id = _decode_event_cursor(cursor)
        if direction == "asc":
            query_conds.append(
                sa.or_(
                    ev.observed_at > c_obs,
                    sa.and_(ev.observed_at == c_obs, ev.event_key > c_key),
                    sa.and_(ev.observed_at == c_obs, ev.event_key == c_key, ev.id > c_id),
                )
            )
        else:
            query_conds.append(
                sa.or_(
                    ev.observed_at < c_obs,
                    sa.and_(ev.observed_at == c_obs, ev.event_key < c_key),
                    sa.and_(ev.observed_at == c_obs, ev.event_key == c_key, ev.id < c_id),
                )
            )
    order_cols = (
        (ev.observed_at, ev.event_key, ev.id)
        if direction == "asc"
        else (ev.observed_at.desc(), ev.event_key.desc(), ev.id.desc())
    )
    rows = conn.execute(
        sa.select(run_event)
        .where(*query_conds)
        .order_by(*order_cols)
        .limit(limit + 1)
    ).all()
    has_more = len(rows) > limit
    page_rows = rows[:limit]
    grant.record(conn, "read")
    return {
        "items": [_format_event(r, task_tables) for r in page_rows],
        "next_cursor": _encode_event_cursor(page_rows[-1]) if has_more and page_rows else None,
        **({"tail_cursor": _encode_event_cursor(page_rows[-1])} if page_rows else {}),
        "has_more": has_more,
        "total_count": total_count,
        "direction": direction,
    }


def commits_page(
    conn, operator, run_id: str, *, sink_id: str | None = None, cursor: str | None = None, limit: int = 50
) -> dict:
    run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run_id)).one_or_none()
    if run is None:
        raise NotFound
    grant = authorize_run(conn, operator, run, "run.read")
    page = read_commits_page(conn, run_id, sink_id=sink_id, cursor=cursor, limit=limit)
    grant.record(conn, "read")
    return page

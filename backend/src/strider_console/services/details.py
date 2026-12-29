"""从平台快照与已归档事件读取；Web 不接触控制路由或 Worker 连接。"""

import base64
import json
from datetime import UTC, datetime

import sqlalchemy as sa

from strider_console.models import (
    auto_recovery_attempt,
    crawl_run,
    execution,
    resource_claim,
    run_event,
)
from strider_console.services import access, diagnostic_summary, logs
from strider_console.services.commits import commits_page as read_commits_page
from strider_console.services.commits import read_revisions
from strider_console.services.evidence import review_state
from strider_console.services.history import projection, summary, utc_text
from strider_console.services.monitoring_rollup import read_run_business_summary
from strider_console.services.snapshots import local_operations
from strider_console.services.stops import TERMINAL
from strider_console.services.triggers import NotFound, authorize_run

EVENT_INLINE_LIMIT = 100


class InvalidEventCursor(ValueError):
    pass


def _kind(key, task_tables):
    parts = json.loads(key)
    if parts[0] == "node":
        return "node"
    if parts[0] in ("job", "cooperation"):
        return "compute"
    if parts[0] == "session":
        return "session"
    if parts[0] == "batch":
        return "coordinator"
    if parts[0] == "mysql_partition":
        return "sink_partition"
    if parts[0] == "mysql_concurrent":
        return "sink_concurrent"
    if parts[0] == "mysql" and parts[3] in task_tables:
        return "task_source"
    return parts[3] if parts[0] == "redis" else "sink"


def _visible_events_clause(execution_id: str, snapshot: dict):
    visible = run_event.c.execution_id == execution_id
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


def _cooperation_summary(snapshot: dict, exec_rows, *, assessment: dict) -> dict:
    members = snapshot["members"]
    active_rows = [e for e in exec_rows if not e.superseded]
    active_count = sum(
        1
        for e in active_rows
        if e.exit_status != "NOT_STARTED" and e.control_status not in TERMINAL
    )
    succeeded_count = sum(1 for e in active_rows if e.control_status == "succeeded")
    failed_count = sum(1 for e in active_rows if e.control_status == "failed")
    stopped_count = sum(1 for e in active_rows if e.control_status == "stopped")
    not_started_count = sum(1 for e in active_rows if e.exit_status == "NOT_STARTED")
    unverified_count = sum(1 for e in active_rows if e.exit_status == "UNVERIFIED")
    unobserved_count = sum(
        1
        for e in active_rows
        if e.exit_status != "NOT_STARTED" and e.control_status is None
    )

    if failed_count > 0 and active_count > 0:
        outcome = "aborting"
    elif failed_count > 0:
        outcome = "member_failed"
    elif unverified_count > 0:
        outcome = "unverified"
    elif active_count > 0:
        outcome = "partial_pending" if unobserved_count > 0 else "running"
    elif active_rows and not_started_count == len(active_rows):
        outcome = "not_started"
    elif stopped_count > 0 or not_started_count > 0:
        outcome = "aborted"
    elif active_rows and succeeded_count == len(active_rows):
        if not assessment.get("settled"):
            outcome = "awaiting_settlement"
        else:
            outcome = {"PASSED": "settled_succeeded", "FAILED": "settled_failed"}.get(
                assessment.get("acceptance_status"), "unknown"
            )
    else:
        outcome = "unknown"

    return {
        "expected_size": len(members),
        "seeder_execution_id": snapshot["execution_id"],
        "consumer_count": sum(1 for m in members if m.get("role") == "consumer"),
        "active_count": active_count,
        "succeeded_count": succeeded_count,
        "failed_count": failed_count,
        "stopped_count": stopped_count,
        "not_started_count": not_started_count,
        "unverified_count": unverified_count,
        "unobserved_count": unobserved_count,
        "outcome": outcome,
    }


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
    elif event.source == "checkpoint":
        if "id" in payload:
            item["checkpoint_id"] = payload["id"]
        for key in (
            "state",
            "mode",
            "attempt",
            "payload_sha256",
            "payload_bytes",
            "cursor_summary",
            "error_code",
        ):
            if key in payload and payload[key] is not None:
                item[key] = payload[key]
    elif event.source == "console":
        item["action"] = event.event_key
        if "reason" in payload:
            item["reason"] = payload["reason"]
        if "evidence_reason" in payload:
            item["evidence_reason"] = payload["evidence_reason"]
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


def _attempt_summary(row):
    return {
        "id": row.id,
        "crawl_run_id": row.crawl_run_id,
        "root_crawl_run_id": row.root_crawl_run_id,
        "policy_revision": row.policy_revision,
        "attempt_no": row.attempt_no,
        "strategy": row.strategy,
        "trigger_reason": row.trigger_reason,
        "state": row.state,
        "scheduled_at": utc_text(row.scheduled_at),
        "source_execution_id": row.source_execution_id,
        "target_execution_id": row.target_execution_id,
        "target_crawl_run_id": row.target_crawl_run_id,
        "detail": row.detail,
        "created_at": utc_text(row.created_at),
        "updated_at": utc_text(row.updated_at),
    }


def _recovery_status(conn, run, source_id):
    """只投影当前执行的决定。链历史会截断，协作详情的展示成员也可能不是投种者。"""
    snapshot = run.snapshot
    if snapshot.get("dry_run") or run.source == "dry_run":
        return {"state": "NOT_REQUIRED", "reason": "dry_run"}
    if not (snapshot.get("auto_recovery_policy") or {}).get("enabled"):
        return {"state": "NOT_REQUIRED", "reason": "disabled"}

    ar = auto_recovery_attempt.c
    attempt = conn.execute(sa.select(auto_recovery_attempt).where(
        ar.crawl_run_id == run.id, ar.source_execution_id == source_id,
        ar.project_id == run.project_id, ar.environment == run.environment,
    )).one_or_none()
    # 换代撤销留在历史中，当前卡片继续跟踪本代的宽限和重新评估。
    reevaluating = run.recovery_due_at is not None or run.recovery_evaluation != "attempt_recorded"
    if attempt and not (reevaluating and attempt.state == "CANCELLED" and attempt.detail == "source_changed"):
        status = {"state": attempt.state, "attempt": _attempt_summary(attempt)}
        if attempt.state == "SCHEDULED":
            # 相对数据库时钟计算，浏览器与平台存在时差时也能按退避节奏复查。
            status["check_in_seconds"] = max(0, (attempt.scheduled_at - run.read_at).total_seconds())
        return status

    reason = run.recovery_evaluation
    if run.recovery_due_at is not None:
        return {
            "state": "WAITING" if reason else "PENDING",
            "reason": reason,
            "check_in_seconds": max(0, (run.recovery_due_at - run.read_at).total_seconds()),
        }
    if reason in ("window_expired", "invalid_roster"):
        return {"state": "BLOCKED", "reason": reason}
    if reason in ("disabled", "no_failure", "policy_mismatch", "user_stopped", "manual_recovery"):
        return {"state": "NOT_REQUIRED", "reason": reason}
    if not reason and (run.acceptance_status in ("PASSED", "NOT_APPLICABLE", "NOT_CONFIGURED")
                       or run.exit_status == "NOT_STARTED"):
        return {"state": "NOT_REQUIRED", "reason": "no_failure"}
    # 旧失败没有可还原的决策时点，不能从一次空查询推断未命中策略。
    return {"state": "UNKNOWN", "reason": reason}


def detail(conn, operator, run_id, *, log_root=None, node_proxies=None, loki_url=None):
    run = conn.execute(projection().where(crawl_run.c.id == run_id)).one_or_none()
    if run is None:
        raise NotFound
    grant = authorize_run(conn, operator, run, "run.read")
    snapshot = run.snapshot
    task_tables = {
        snapshot["deployment"].get("task_table"),
        (snapshot["deployment"].get("batch") or {}).get("source"),
    } - {None}
    visible = _visible_events_clause(run.execution_id, snapshot)
    ev = run_event.c

    # 1. 目标化单行查询最新验收投影、投种游标与人工核对状态，不依赖遍历全量历史事件。
    assess_cond = sa.and_(visible, ev.source == "assessment")
    if "members" not in snapshot:
        assess_cond = sa.and_(assess_cond, ev.owner_epoch == run.owner_epoch)
    assessment = (
        conn.scalar(
            sa.select(diagnostic_summary.event_payload)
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

    # 成员按各自代次进入人工核对。组级工单由投种者一次结案，覆盖组内先前的人工标记。
    source_id = snapshot["execution_id"] if "members" in snapshot else run.execution_id
    ex = execution.c
    manual_opened, manual_closed = review_state(conn, run.id, source_id)

    # 2. 详情仅内联有界事件切片；超大事件流通过 /runs/<id>/events 按游标分页读取。
    events_total = int(
        conn.scalar(sa.select(sa.func.count()).select_from(run_event).where(visible)) or 0
    )
    if events_total <= EVENT_INLINE_LIMIT:
        event_rows = conn.execute(
            diagnostic_summary.events
            .where(visible)
            .order_by(ev.observed_at, ev.event_key, ev.id)
        ).all()
        events_truncated = False
        events_before_cursor = None
        events_next_cursor = _encode_event_cursor(event_rows[-1]) if event_rows else None
    else:
        recent_desc = conn.execute(
            diagnostic_summary.events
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
    # 恢复集合仍由派发器精确复验。详情只取执行沿革所需的游标、数量和节点。
    prior = ex.recovery["prior_keys"]
    prior_count = sa.case(
        (ex.recovery["prior_key_count"].as_integer().is_not(None), ex.recovery["prior_key_count"].as_integer()),
        (sa.func.lower(sa.func.json_type(prior)) == "array", sa.func.json_length(prior)),
    )
    exec_rows = conn.execute(
        sa.select(
            ex.id, ex.control_run_id, ex.attempt, ex.role, ex.slot, ex.superseded,
            ex.desired_state, ex.control_status, ex.activation_stage, ex.exit_status,
            ex.exit_code, ex.evidence_status, ex.owner_epoch, ex.observed_at,
            ex.observation_failed_at, ex.recovery["node"].label("recovery_node"),
            ex.recovery["resume_from"].label("resume_from"),
            ex.recovery["checkpoint_id"].label("checkpoint_id"),
            prior_count.label("prior_key_count"),
        )
        .where(execution.c.crawl_run_id == run_id)
    )
    exec_rows = sorted(diagnostic_summary.ordered_executions(exec_rows), key=lambda row: row.attempt)
    if roster:
        node = roster[run.execution_id]["node"]
    else:
        current_exec = next((e for e in exec_rows if e.id == run.execution_id), None)
        node = (
            current_exec.recovery_node if current_exec is not None else None
        ) or snapshot["deployment"].get("node")
    attempts = []
    cp_overview = None
    cp_by_exec: dict[str, dict] = {}
    if (
        snapshot.get("spider_kind") == "PythonScript"
        and (snapshot.get("capabilities") or {}).get("checkpoint_mode") == "file_cursor"
    ):
        from strider_console.services import checkpoints

        max_attempt = max((int(e.attempt) for e in exec_rows), default=int(run.attempt or 1))
        cp_overview, cp_by_exec = checkpoints.read_run_checkpoint_overview(
            conn, run_id, latest_attempt=max_attempt
        )
    for e in exec_rows:
        member_meta = roster.get(e.id)
        member_node = member_meta.get("node") if member_meta else None
        attempt_node = (
            member_node
            if roster
            else (
                e.recovery_node or (snapshot["deployment"].get("node") if e.attempt == 1 else None)
            )
        )
        item = {
            "execution_id": e.id,
            "control_run_id": e.control_run_id,
            "attempt": e.attempt,
            **(
                {
                    "role": e.role,
                    "slot": e.slot,
                    **({"node": member_node} if grant.role == "operator" and member_node else {}),
                    "log_capabilities": logs.capabilities_for(
                        snapshot,
                        log_root=log_root,
                        node_proxies=node_proxies,
                        loki_url=loki_url,
                        node_id=(member_node or {}).get("id"),
                    )["logs"],
                }
                if roster
                else ({"node": attempt_node} if grant.role == "operator" and attempt_node else {})
            ),
            "desired_state": e.desired_state,
            "control_status": e.control_status,
            "activation_stage": e.activation_stage,
            "exit_status": e.exit_status,
            "exit_code": e.exit_code,
            "evidence_status": e.evidence_status,
            "owner_epoch": e.owner_epoch,
            "observed_at": utc_text(e.observed_at),
            "observation_failed_at": utc_text(e.observation_failed_at),
            "resume_from": e.resume_from,
            "prior_key_count": e.prior_key_count,
            **({"checkpoint_id": e.checkpoint_id} if e.checkpoint_id else {}),
            **({"checkpoint": cp_by_exec[e.id]} if e.id in cp_by_exec else {}),
        }
        attempts.append(item)
    cooperation = (
        _cooperation_summary(snapshot, exec_rows, assessment=assessment)
        if roster
        else None
    )
    business_summary = read_run_business_summary(conn, run_id)
    root_id = snapshot.get("root_crawl_run_id") or run_id
    ar = auto_recovery_attempt.c
    ar_rows = conn.execute(
        sa.select(auto_recovery_attempt)
        .where(
            ar.project_id == run.project_id,
            ar.environment == run.environment,
            sa.or_(
                ar.root_crawl_run_id == root_id,
                ar.crawl_run_id == run_id,
                ar.target_crawl_run_id == run_id,
            ),
        )
        .order_by(ar.attempt_no, ar.created_at, ar.id)
        .limit(20)
    ).all()
    recovery = _recovery_status(conn, run, source_id)
    grant.record(conn, "read")
    return {
        **summary(run, grant.role),
        **({"business_summary": business_summary} if business_summary is not None else {}),
        "capabilities": logs.capabilities_for(
            snapshot,
            log_root=log_root,
            node_proxies=node_proxies,
            loki_url=loki_url,
            node_id=(node or {}).get("id"),
        ),
        "parameters": snapshot["parameters"],
        **(
            {"dry_run_options": snapshot["dry_run_options"]}
            if isinstance(snapshot.get("dry_run_options"), dict)
            else {}
        ),
        **(
            {"runtime_stack": snapshot["runtime_stack"]}
            if "runtime_stack" in snapshot
            else {}
        ),
        **(
            {"entry_capabilities": snapshot["capabilities"]}
            if isinstance(snapshot.get("capabilities"), dict)
            else {}
        ),
        **(
            {"runtime_attestation": snapshot["deployment"]["runtime_attestation"]}
            if isinstance((snapshot.get("deployment") or {}).get("runtime_attestation"), dict)
            else {}
        ),
        **(
            {"session_binding": snapshot["session_binding"]}
            if isinstance(snapshot.get("session_binding"), dict)
            else {}
        ),
        **(
            {"artifact_contract": snapshot["artifact_contract"]}
            if isinstance(snapshot.get("artifact_contract"), dict)
            else {}
        ),
        **(
            {"artifact_verdicts": assessment["artifact_verdicts"]}
            if isinstance(assessment.get("artifact_verdicts"), list)
            else {}
        ),
        **({"checkpoint": cp_overview} if cp_overview is not None else {}),
        "attempts": attempts,
        **({"cooperation": cooperation} if cooperation is not None else {}),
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
        **(
            {"resource_profile": snapshot["resource_profile"]}
            if "resource_profile" in snapshot
            else {}
        ),
        **(
            {"auto_recovery_policy": snapshot["auto_recovery_policy"]}
            if "auto_recovery_policy" in snapshot
            else {}
        ),
        "auto_recovery_status": recovery,
        "auto_recovery_attempts": [_attempt_summary(row) for row in ar_rows],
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
        "manual_review": manual_opened,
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
    execution_id: str | None = None,
) -> dict:
    """按 (observed_at, event_key, id) 稳定游标正/反向分页读取运行事件，每次重新校验权限。"""
    if direction not in ("asc", "desc"):
        raise ValueError("invalid_direction")
    run = conn.execute(projection().where(crawl_run.c.id == run_id)).one_or_none()
    if run is None:
        raise NotFound
    grant = authorize_run(conn, operator, run, "run.read")
    snapshot = run.snapshot
    target_execution_id = run.execution_id
    if execution_id is not None:
        exists = conn.scalar(
            sa.select(execution.c.id).where(
                execution.c.crawl_run_id == run_id,
                execution.c.id == execution_id,
            )
        )
        if exists is None:
            raise access.Denied(
                404,
                reason="execution_mismatch",
                action="run.read",
                role=grant.role,
                account_id=operator.caller,
                project_id=grant.project_id,
                environment=grant.environment,
                object_id=run.id,
            )
        target_execution_id = execution_id
    task_tables = {
        snapshot["deployment"].get("task_table"),
        (snapshot["deployment"].get("batch") or {}).get("source"),
    } - {None}
    visible = _visible_events_clause(target_execution_id, snapshot)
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
        diagnostic_summary.events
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

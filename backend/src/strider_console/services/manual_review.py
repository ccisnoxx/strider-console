"""人工核对与补证结案工单只读视图与边界校验。Web 层不接触控制端或业务库。"""

import re

import sqlalchemy as sa

from strider_console.models import dispatch_outbox, execution, resource_claim, run_event, run_operation
from strider_console.services import diagnostic_summary
from strider_console.services.details import _kind
from strider_console.services.evidence import review_state
from strider_console.services.history import utc_text
from strider_console.services.stops import TERMINAL, locally_unstarted

MODES = ("reverify", "release_verified_exit")
ALLOWED_FIELDS = {
    "execution_id",
    "mode",
    "reason",
    "evidence_ref",
    "expected_owner_epoch",
    "expected_generations",
}
IDEMPOTENCY_RE = re.compile(r"[!-~]{1,128}")


def _clean_text(value, *, max_len: int) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or len(text) > max_len or not text.isprintable():
        return None
    return text


def validate_submission(body, key: str) -> dict | None:
    if not isinstance(body, dict) or not IDEMPOTENCY_RE.fullmatch(key) or "," in key:
        return None
    if body.keys() - ALLOWED_FIELDS:
        return None
    eid = body.get("execution_id")
    mode = body.get("mode")
    reason = _clean_text(body.get("reason"), max_len=256)
    if (
        not isinstance(eid, str)
        or not 1 <= len(eid) <= 64
        or mode not in MODES
        or reason is None
    ):
        return None

    evidence_ref = None
    if "evidence_ref" in body and body["evidence_ref"] is not None:
        evidence_ref = _clean_text(body["evidence_ref"], max_len=128)
        if evidence_ref is None:
            return None

    expected_owner_epoch = None
    if "expected_owner_epoch" in body and body["expected_owner_epoch"] is not None:
        epoch = body["expected_owner_epoch"]
        if type(epoch) is not int or epoch < 0:
            return None
        expected_owner_epoch = epoch

    expected_generations = None
    if "expected_generations" in body and body["expected_generations"] is not None:
        raw_gens = body["expected_generations"]
        if not isinstance(raw_gens, dict) or not raw_gens or len(raw_gens) > 64:
            return None
        parsed = {}
        for rkey, gen in raw_gens.items():
            if (
                not isinstance(rkey, str)
                or not 1 <= len(rkey) <= 512
                or type(gen) is not int
                or gen < 1
            ):
                return None
            parsed[rkey] = gen
        expected_generations = parsed

    if mode == "release_verified_exit":
        # 已核实退出后人工核销占用，必须提供外部核查依据、原 Owner 代次与精确资源代次。
        if evidence_ref is None or expected_owner_epoch is None or expected_generations is None:
            return None

    return {
        "execution_id": eid,
        "mode": mode,
        "reason": reason,
        "evidence_ref": evidence_ref,
        "expected_owner_epoch": expected_owner_epoch,
        "expected_generations": expected_generations,
    }


def ticket_view(conn, run) -> dict:
    """构建人工核对工单：展示仍被占用的资源与代次、缺失证据、历史操作和可用处置模式。"""
    snapshot = run.snapshot
    task_tables = {
        snapshot["deployment"].get("task_table"),
        (snapshot["deployment"].get("batch") or {}).get("source"),
    } - {None}

    target_eid = snapshot["execution_id"] if "members" in snapshot else run.execution_id
    ex = execution.c
    members = conn.execute(
        sa.select(
            ex.id, ex.control_run_id, ex.owner_epoch, ex.control_status, ex.exit_status,
            ex.evidence_status, ex.exit_code, dispatch_outbox.c.phase,
        )
        .select_from(execution.outerjoin(dispatch_outbox, sa.and_(
            dispatch_outbox.c.execution_id == ex.id, dispatch_outbox.c.action == "START",
        )))
        .where(execution.c.crawl_run_id == run.id, ~execution.c.superseded)
        .order_by(execution.c.role.desc(), execution.c.slot, execution.c.id)
    ).all()
    leader = next((m for m in members if m.id == target_eid), members[0])

    held_rows = conn.execute(
        sa.select(
            resource_claim.c.resource_key,
            resource_claim.c.generation,
            resource_claim.c.reason,
        )
        .where(resource_claim.c.crawl_run_id == run.id)
        .order_by(resource_claim.c.resource_key)
    ).all()
    all_held_claims = [
        {
            "resource_key": key,
            "kind": _kind(key, task_tables),
            "generation": generation,
            "reason": reason,
        }
        for key, generation, reason in held_rows
    ]
    held_claims = [item for item in all_held_claims if item["kind"] != "compute"]
    expected_generations = {item["resource_key"]: item["generation"] for item in all_held_claims}

    ev = run_event.c
    assess_cond = sa.and_(
        ev.crawl_run_id == run.id,
        ev.execution_id == leader.id,
        ev.source == "assessment",
    )
    if "members" not in snapshot:
        assess_cond = sa.and_(assess_cond, ev.owner_epoch == leader.owner_epoch)
    assessment = (
        conn.scalar(
            sa.select(diagnostic_summary.event_payload)
            .where(assess_cond)
            .order_by(ev.observed_at.desc(), ev.event_key.desc(), ev.id.desc())
            .limit(1)
        )
        or {}
    )
    manual_rows = conn.execute(
        diagnostic_summary.events
        .where(
            ev.crawl_run_id == run.id,
            ev.execution_id.in_([m.id for m in members]),
            ev.source.in_(("manual", "manual_close")),
        )
        .order_by(ev.observed_at, ev.event_key, ev.id)
    ).all()

    manual_events = []
    is_open, manual_closed = review_state(conn, run.id, leader.id)
    for row in manual_rows:
        manual_events.append(
            {
                "execution_id": row.execution_id,
                "source": row.source,
                "owner_epoch": row.owner_epoch,
                "occurred_at": utc_text(row.occurred_at),
                "observed_at": utc_text(row.observed_at),
                **row.payload,
            }
        )

    op = run_operation.c
    op_rows = conn.execute(
        diagnostic_summary.operation_history
        .where(op.crawl_run_id == run.id, op.kind == "manual_review")
        .order_by(op.created_at.desc(), op.id.desc())
        .limit(20)
    ).all()
    operations = [
        {
            "id": item.id,
            "execution_id": item.execution_id,
            "account_id": item.account_id,
            "state": item.state,
            "reason": item.reason,
            "created_at": utc_text(item.created_at),
            "result": item.response,
        }
        for item in op_rows
    ]

    has_claims = bool(held_claims)
    if has_claims or is_open:
        reverify_mode = {"enabled": True, "disabled_reason": None}
    elif manual_closed:
        reverify_mode = {"enabled": False, "disabled_reason": "already_closed"}
    else:
        reverify_mode = {"enabled": False, "disabled_reason": "no_held_claims"}

    # 工单用 0 表示已证明未派发的投种者，归档仍保留实际的空代次。
    epoch = 0 if "members" in snapshot and locally_unstarted(leader, leader.phase) else leader.owner_epoch
    if not has_claims:
        release_disabled = "already_closed" if manual_closed else "no_held_claims"
    elif epoch is None:
        release_disabled = "owner_epoch_unknown"
    elif "members" in snapshot:
        if any(m.control_status not in TERMINAL and not locally_unstarted(m, m.phase) for m in members):
            release_disabled = "still_active"
        elif any(m.exit_status not in ("VERIFIED", "NOT_STARTED") for m in members):
            release_disabled = "exit_unverified"
        else:
            release_disabled = None
    else:
        if leader.control_status not in TERMINAL:
            release_disabled = "still_active"
        elif leader.exit_status != "VERIFIED":
            release_disabled = "exit_unverified"
        else:
            release_disabled = None

    return {
        "crawl_run_id": run.id,
        "execution_id": leader.id,
        "control_run_id": leader.control_run_id,
        "owner_epoch": epoch,
        "control_status": leader.control_status,
        "exit_status": leader.exit_status,
        "evidence_status": leader.evidence_status,
        "acceptance_status": run.acceptance_status,
        "settled": assessment.get("settled", False),
        "open": is_open,
        "closed": manual_closed,
        "held_claims": held_claims,
        "expected_generations": expected_generations,
        "missing_evidence": {
            "delivery_status": assessment.get("delivery_status", "unknown"),
            "risks": assessment.get("risks", []),
            "conflicts": assessment.get("conflicts", []),
        },
        "eligible_modes": {
            "reverify": reverify_mode,
            "release_verified_exit": {
                "enabled": release_disabled is None,
                "disabled_reason": release_disabled,
            },
        },
        "events": manual_events,
        "operations": operations,
    }

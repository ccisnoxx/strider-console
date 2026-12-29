"""取消与 START 共用执行行锁。只在能证明未创建时撤销占用。"""

from uuid import uuid4

import sqlalchemy as sa

from strider_console.models import (
    crawl_run,
    dispatch_outbox,
    execution,
    run_event,
)
from strider_console.services.access import NotFound, Session
from strider_console.services.resources import release_claims, unstarted_claims
from strider_console.services.triggers import authorize_run

TERMINAL = ("succeeded", "failed", "stopped")
out = dispatch_outbox.c
ex = execution.c
now = sa.text("UTC_TIMESTAMP(6)")


def lock_intent(conn, execution_id, action):
    return conn.execute(
        sa.select(dispatch_outbox)
        .where(out.execution_id == execution_id, out.action == action)
        .with_for_update()
    ).one()


def lock_attempt(conn, execution_id):
    """各写入口都按 execution → START →（需要时）STOP 的顺序加锁。"""
    worker = conn.execute(sa.select(execution).where(ex.id == execution_id).with_for_update()).one()
    return worker, lock_intent(conn, execution_id, "START")


def _event(conn, worker, key, payload):
    conn.execute(
        run_event.insert().values(
            id=f"ev_{uuid4().hex}",
            crawl_run_id=worker.crawl_run_id,
            execution_id=worker.id,
            source="console",
            event_key=(f"{worker.id}:" if worker.role == "consumer" else "")
            + (key if worker.attempt == 1 else f"{worker.attempt}:{key}"),
            occurred_at=now,
            payload=payload,
        )
    )


def locally_unstarted(worker, start_phase):
    """只认本地已撤销或明确拒绝的 START，远端停止仍需实时核验。"""
    return (
        start_phase in ("CANCELLED", "REJECTED")
        and worker.exit_status == "NOT_STARTED"
        and worker.evidence_status == "CONFIRMED"
        and worker.control_status is None
        and worker.owner_epoch in (None, 0)
        and worker.exit_code is None
    )


def cancel_unstarted(conn, worker, start, *, rejected=False, reason=None, evidence_reason=None):
    """调用方已锁定执行和 START。配额明确拒绝可能晚于 STOP 的提交。"""
    reason = reason or ("quota" if rejected else "cancelled_before_send")
    decision = {"reason": reason}
    if evidence_reason:
        decision["evidence_reason"] = evidence_reason
    conn.execute(
        dispatch_outbox.update()
        .where(out.id == start.id)
        .values(
            phase="REJECTED" if rejected else "CANCELLED",
            lease_until=None,
            claim_epoch=start.claim_epoch + int(start.phase == "CLAIMED"),
            confirmation=decision,
        )
    )
    if rejected or worker.desired_state == "STOP":
        conn.execute(
            dispatch_outbox.update()
            .where(out.execution_id == worker.id, out.action == "STOP")
            .values(phase="CANCELLED", confirmation={"reason": "not_created"})
        )
    conn.execute(
        execution.update()
        .where(ex.id == worker.id)
        .values(
            exit_status="NOT_STARTED",
            evidence_status="CONFIRMED",
            observed_at=now,
            alert_due_at=now,
        )
    )
    if worker.role == "worker":
        conn.execute(
            crawl_run.update()
            .where(crawl_run.c.id == worker.crawl_run_id)
            .values(acceptance_status="UNKNOWN" if worker.recovery else "NOT_APPLICABLE")
        )
    released = release_claims(conn, worker.crawl_run_id, unstarted_claims(conn, worker))
    _event(conn, worker, "not_started", {**decision, "released": released})


def submit(engine: sa.Engine, operator: Session, run_id: str) -> tuple[dict, int]:
    with engine.begin() as conn:
        run = conn.execute(
            sa.select(crawl_run.c.id, crawl_run.c.trigger_id, crawl_run.c.snapshot).where(
                crawl_run.c.id == run_id
            )
        ).one_or_none()
        if run is None:
            raise NotFound
        workers = lock_members(conn, run_id)
        grant = authorize_run(conn, operator, run, "run.stop")
        active = [w for w in workers if still_active(w)]
        primary = next((w for w in active if w.desired_state == "RUN"), None)
        if not primary:
            primary = active[0] if active else next(w for w in workers if w.role != "consumer")
        response = {
            "crawl_run_id": run_id,
            "desired_state": primary.desired_state,
            "control_status": primary.control_status,
            "exit_status": primary.exit_status,
        }
        if not active:
            grant.record(conn, "already_finished")
            return response, 200
        response["desired_state"] = "STOP"
        pending = [w for w in active if w.desired_state != "STOP"]
        if not pending:
            grant.record(conn, "already_requested")
            return response, 202
        for worker in pending:
            status = request_stop(conn, worker)
            if worker.id == primary.id:
                response["exit_status"] = status
        grant.record(conn, "cancelled_before_send" if len(workers) == 1 and
                     response["exit_status"] == "NOT_STARTED" else "stop_requested")
        return response, 202


def lock_members(conn, run_id):
    return conn.execute(
        sa.select(execution).where(ex.crawl_run_id == run_id, ~ex.superseded)
        .order_by(ex.id).with_for_update()
    ).all()


def still_active(worker):
    return worker.control_status not in TERMINAL and worker.exit_status != "NOT_STARTED"


def start_permit(start, control_run_id):
    return {"start_permit_v1": start.claim_epoch, "execution_id": start.execution_id,
            "control_run_id": control_run_id, "digest": start.request_digest}


def unused_start_permit(start, control_run_id):
    # 只承认新写端在调用前提交的本代凭证。历史 SENDING 或空读不提供发送权。
    marker = start.confirmation
    return (
        start.phase == "SENDING" and start.action == "START"
        and isinstance(marker, dict) and type(marker.get("start_permit_v1")) is int
        and marker == start_permit(start, control_run_id)
    )


def request_stop(conn, worker):
    start = lock_intent(conn, worker.id, "START")
    conn.execute(
        execution.update()
        .where(ex.id == worker.id)
        .values(desired_state="STOP", alert_due_at=now)
    )
    _event(conn, worker, "intent:STOP", {"start_phase": start.phase})
    if start.phase in ("PENDING", "CLAIMED"):
        cancel_unstarted(conn, worker, start)
        return "NOT_STARTED"
    else:
        conn.execute(
            dispatch_outbox.insert().values(
                id=f"stop_{uuid4().hex}",
                execution_id=worker.id,
                action="STOP",
                request_digest=start.request_digest,
            )
        )
        # 唤醒原身份的对账，不等上一次空读的退避窗口结束。
        conn.execute(dispatch_outbox.update().where(out.id == start.id).values(retry_at=now))
    return worker.exit_status

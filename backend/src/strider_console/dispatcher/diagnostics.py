"""单对象处置只能从 PENDING 领取。进程失联留下 SENDING，绝不自动重发。"""

import sqlalchemy as sa
from redis import RedisError
from strider.queue.base import QueueError

from strider_console.adapters.strider.diagnostics import inspect_object
from strider_console.adapters.strider.dispatch import Conflict, Unavailable, Unconfirmed
from strider_console.models import crawl_run, execution, resource_claim
from strider_console.models import diagnostic_operation as operations
from strider_console.services import access
from strider_console.services.resources import job_slot, original_claims
from strider_console.services.snapshots import effective, request_digest
from strider_console.services.stops import lock_attempt

op = operations.c


def _inspect(conn, control, job, snapshot):
    current = conn.scalar(sa.select(execution.c.id).where(
        execution.c.crawl_run_id == job.crawl_run_id, ~execution.c.superseded
    ))
    worker, start = lock_attempt(conn, current)
    snapshot = effective(snapshot, worker.id, worker.control_run_id, worker.recovery)
    if (
        worker.superseded or start.request_digest != request_digest(snapshot)
        or start.phase != "CONFIRMED"
        or worker.crawl_run_id != job.crawl_run_id
        or worker.control_run_id != snapshot["control_run_id"]
        or worker.namespace != snapshot["deployment"]["namespace"]
        or worker.control_ref != snapshot["deployment"]["control_ref"]
    ):
        raise Conflict
    claims = original_claims(conn, worker.id)
    if not claims or set(claims) != set(snapshot["resource_keys"]):
        raise Conflict
    # 核实退出后计算槽可先行释放；写入核对仍须持有全部原业务资源。
    required = claims.copy()
    if job.kind == "uncertain" and worker.exit_status == "VERIFIED":
        required.pop(job_slot(snapshot["job_id"]))
    c = resource_claim.c
    held = dict(
        conn.execute(
            sa.select(c.resource_key, c.generation)
            .where(c.crawl_run_id == job.crawl_run_id, c.resource_key.in_(required))
            .order_by(c.resource_key)
            .with_for_update(read=True)
        ).all()
    )
    return inspect_object(control, snapshot, worker, job.kind, claims, held == required, job.ticket)


def process_one(engine, control):
    with engine.begin() as conn:
        job = conn.execute(
            sa.select(operations)
            .where(op.state == "PENDING")
            .order_by(op.created_at, op.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        ).first()
        if job is None:
            return
        update = operations.update().where(op.id == job.id)
        conn.execute(update.values(state="SENDING"))

    with engine.begin() as conn:
        run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == job.crawl_run_id)).one()
        action = access.COMPENSATE[job.kind] if job.ticket else "diagnosis.read"
        event = {
            "action": action,
            "project_id": run.project_id,
            "environment": run.environment,
            "object_id": job.ticket or run.id,
            "account_id": job.account_id,
        }
        try:
            actor = access.Session(job.account_id, job.session_ref)
            grant = access.authorize(
                conn, actor, action, run.project_id, run.environment, event["object_id"]
            )
        except access.Denied as exc:
            access.audit(conn, decision="DENY", reason=exc.reason, result="rejected", **exc.event)
            conn.execute(
                update.values(
                    state="REJECTED", reason=exc.reason, session_ref=None, send_fence=None
                )
            )
            return
        try:
            state, reason, report = _inspect(conn, control, job, run.snapshot)
        except (Conflict, Unavailable, Unconfirmed):
            state, reason, report = "REJECTED", "binding_or_identity", None
        except (KeyError, ValueError, TypeError, sa.exc.SQLAlchemyError, RedisError, QueueError):
            # Redis 可能已经提交；未知结果保留唯一发送栅栏。只读扫描不把故障伪装成空集。
            state, reason, report = ("UNKNOWN" if job.ticket else "FAILED"), "check_required", None
        if state == "REJECTED":
            access.audit(
                conn, decision="DENY", role=grant.role, reason=reason, result="rejected", **event
            )
        else:
            grant.record(conn, state.lower(), reason=reason or "object_checked")
        conn.execute(
            update.values(
                state=state,
                reason=reason,
                report=report,
                session_ref=None,
                send_fence=None if state == "REJECTED" else job.ticket,
            )
        )

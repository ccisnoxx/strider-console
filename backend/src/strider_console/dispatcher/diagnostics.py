"""单对象处置只能从 PENDING 领取。进程失联留下 SENDING，绝不自动重发。

采用三阶段短事务结构：
1. 短事务领取 PENDING -> SENDING，校验授权、运行身份与资源代次并保存快照；
2. 事务外读取控制 Redis、业务 Redis/MySQL 与排空锁（绝不持平台行锁等待外部 I/O）；
3. 带副作用写入前/落库前以短事务重新授权并核对身份与资源代次，再提交结果。
"""

from dataclasses import dataclass

import sqlalchemy as sa
from redis import RedisError
from strider.queue.base import QueueError

from strider_console.adapters.strider.diagnostics import inspect_object
from strider_console.adapters.strider.dispatch import Conflict, Unavailable, Unconfirmed
from strider_console.dispatcher.isolation import IoDeadlineExceeded, engine_db_lock
from strider_console.models import crawl_run, execution, resource_claim
from strider_console.models import diagnostic_operation as operations
from strider_console.services import access
from strider_console.services.resources import job_slot, original_claims
from strider_console.services.snapshots import effective, request_digest
from strider_console.services.stops import lock_attempt

op = operations.c


@dataclass(frozen=True)
class _WorkerSnapshot:
    id: str
    crawl_run_id: str
    control_run_id: str
    namespace: str
    control_ref: str
    owner_epoch: int | None
    desired_state: str
    exit_status: str
    recovery: dict | None


def _snapshot_binding(conn, job, run_snapshot):
    """在短事务内锁定当前 execution、START 与原资源代次，返回脱离连接的可变外调上下文。"""
    current = conn.scalar(
        sa.select(execution.c.id).where(
            execution.c.crawl_run_id == job.crawl_run_id, ~execution.c.superseded
        )
    )
    if current is None:
        raise Conflict
    worker, start = lock_attempt(conn, current)
    snapshot = effective(run_snapshot, worker.id, worker.control_run_id, worker.recovery)
    if (
        worker.superseded
        or start.request_digest != request_digest(snapshot)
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
    worker_ref = _WorkerSnapshot(
        id=worker.id,
        crawl_run_id=worker.crawl_run_id,
        control_run_id=worker.control_run_id,
        namespace=worker.namespace,
        control_ref=worker.control_ref,
        owner_epoch=worker.owner_epoch,
        desired_state=worker.desired_state,
        exit_status=worker.exit_status,
        recovery=worker.recovery,
    )
    return {
        "worker": worker_ref,
        "snapshot": snapshot,
        "claims": claims,
        "required": required,
        "held_ok": held == required,
        "start_claim_epoch": start.claim_epoch,
    }


def process_one(engine, control):
    # 阶段 1：短事务领取 PENDING -> SENDING，预校验授权与身份/资源代次后立即释放行锁。
    with engine_db_lock(engine), engine.begin() as conn:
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
            ctx = _snapshot_binding(conn, job, run.snapshot)
        except Conflict:
            access.audit(
                conn,
                decision="DENY",
                role=grant.role,
                reason="binding_or_identity",
                result="rejected",
                **event,
            )
            conn.execute(
                update.values(
                    state="REJECTED",
                    reason="binding_or_identity",
                    report=None,
                    session_ref=None,
                    send_fence=None,
                )
            )
            return
        initial_role = grant.role
        run_snapshot = run.snapshot
        conn.execute(update.values(state="SENDING"))

    # 阶段 2：事务外读取外部证据（必要时在原生写入前用极短事务重新校验授权与代次）。
    pre_apply_denied: list[access.Denied] = []

    def _recheck_before_apply(observed_epoch: int) -> str | None:
        with engine_db_lock(engine), engine.begin() as conn:
            try:
                actor = access.Session(job.account_id, job.session_ref)
                access.authorize(
                    conn, actor, action, event["project_id"], event["environment"], event["object_id"]
                )
            except access.Denied as exc:
                pre_apply_denied.append(exc)
                return exc.reason
            try:
                fresh = _snapshot_binding(conn, job, run_snapshot)
            except Conflict:
                return "binding_or_identity"
            if (
                fresh["worker"].id != ctx["worker"].id
                or fresh["start_claim_epoch"] != ctx["start_claim_epoch"]
                or fresh["claims"] != ctx["claims"]
            ):
                return "binding_or_identity"
            if not fresh["held_ok"] or fresh["worker"].owner_epoch != observed_epoch:
                return "ownership_changed"
            return None

    try:
        state, reason, report = inspect_object(
            control,
            ctx["snapshot"],
            ctx["worker"],
            job.kind,
            ctx["claims"],
            ctx["held_ok"],
            job.ticket,
            pre_apply_check=_recheck_before_apply if job.ticket else None,
        )
    except (Conflict, Unavailable, Unconfirmed):
        state, reason, report = "REJECTED", "binding_or_identity", None
    except (
        KeyError,
        ValueError,
        TypeError,
        sa.exc.SQLAlchemyError,
        RedisError,
        QueueError,
        IoDeadlineExceeded,
    ):
        # Redis 可能已经提交；未知结果保留唯一发送栅栏。只读扫描不把故障伪装成空集。
        state, reason, report = ("UNKNOWN" if job.ticket else "FAILED"), "check_required", None

    # 阶段 3：短事务重新校验（只读扫描）并落库审计与结果。
    with engine_db_lock(engine), engine.begin() as conn:
        if pre_apply_denied:
            exc = pre_apply_denied[0]
            access.audit(conn, decision="DENY", reason=exc.reason, result="rejected", **exc.event)
            conn.execute(
                update.values(
                    state="REJECTED",
                    reason=exc.reason,
                    report=None,
                    session_ref=None,
                    send_fence=None,
                )
            )
            return

        role = initial_role
        if not job.ticket and state == "DONE":
            try:
                actor = access.Session(job.account_id, job.session_ref)
                fresh_grant = access.authorize(
                    conn, actor, action, event["project_id"], event["environment"], event["object_id"]
                )
                role = fresh_grant.role
            except access.Denied as exc:
                access.audit(
                    conn, decision="DENY", reason=exc.reason, result="rejected", **exc.event
                )
                conn.execute(
                    update.values(
                        state="REJECTED",
                        reason=exc.reason,
                        report=None,
                        session_ref=None,
                        send_fence=None,
                    )
                )
                return
            try:
                fresh = _snapshot_binding(conn, job, run_snapshot)
                if (
                    fresh["worker"].id != ctx["worker"].id
                    or fresh["start_claim_epoch"] != ctx["start_claim_epoch"]
                    or fresh["claims"] != ctx["claims"]
                ):
                    state, reason, report = "REJECTED", "binding_or_identity", None
            except Conflict:
                state, reason, report = "REJECTED", "binding_or_identity", None

        if state == "REJECTED":
            access.audit(
                conn, decision="DENY", role=role, reason=reason, result="rejected", **event
            )
        else:
            access.audit(
                conn,
                decision="ALLOW",
                role=role,
                reason=reason or "object_checked",
                result=state.lower(),
                **event,
            )
        conn.execute(
            update.values(
                state=state,
                reason=reason,
                report=report,
                session_ref=None,
                send_fence=None if state == "REJECTED" else job.ticket,
            )
        )

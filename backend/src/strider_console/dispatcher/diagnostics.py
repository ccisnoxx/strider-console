"""单对象处置只能从 PENDING 领取。进程失联留下 SENDING，绝不自动重发。

采用三阶段短事务结构：
1. 短事务领取 PENDING -> SENDING，校验授权、运行身份与资源代次并保存快照；
2. 事务外读取控制 Redis、业务 Redis/MySQL 与排空锁（绝不持平台行锁等待外部 I/O）；
3. 带副作用写入前/落库前以短事务重新授权并核对身份与资源代次，再提交结果。
"""

from dataclasses import dataclass
import json
import time

import sqlalchemy as sa
from redis import RedisError
from strider.queue.base import QueueError

from strider_console.adapters.strider.diagnostics import inspect_object
from strider_console.adapters.strider.dispatch import Conflict, Unavailable, Unconfirmed
from strider_console.dispatcher.isolation import IoDeadlineExceeded, engine_db_lock
from strider_console.models import crawl_run, execution, resource_claim
from strider_console.models import diagnostic_operation as operations
from strider_console.services import access
from strider_console.services.resources import claim_lock_order, job_slot, original_claims
from strider_console.services.snapshots import effective, request_digest
from strider_console.services.stops import lock_attempt
from strider_console.services.triggers import is_mysql_deadlock

op = operations.c
_DEADLOCK_RETRY_ATTEMPTS = 4


def _run_with_deadlock_retry(fn):
    """对可安全重放的完整短事务在 InnoDB 1213 死锁回滚时执行有界重试。"""
    for attempt in range(_DEADLOCK_RETRY_ATTEMPTS):
        try:
            return fn()
        except sa.exc.DBAPIError as exc:
            if is_mysql_deadlock(exc) and attempt < _DEADLOCK_RETRY_ATTEMPTS - 1:
                time.sleep(0.02 * (attempt + 1))
                continue
            raise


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
        sa.select(execution.c.id)
        .where(execution.c.crawl_run_id == job.crawl_run_id, ~execution.c.superseded)
        .order_by(execution.c.role.desc(), execution.c.slot, execution.c.id)
        .limit(1)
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
    # 核实退出后可先释放计算槽。写入核对仍须持有全部原业务资源。
    required = claims.copy()
    if job.kind == "uncertain" and worker.exit_status == "VERIFIED":
        required.pop(job_slot(snapshot["job_id"]), None)
        for k in list(required):
            if json.loads(k)[0] in ("node", "cooperation"):
                required.pop(k, None)
    c = resource_claim.c
    held = {}
    # 严格按全局 claim_lock_order (job -> mysql -> partition -> batch/node/redis) 逐键加共享锁，避免与 reserve/release 锁序反转。
    for res_key in sorted(required, key=claim_lock_order):
        gen = conn.scalar(
            sa.select(c.generation)
            .where(c.crawl_run_id == job.crawl_run_id, c.resource_key == res_key)
            .with_for_update(read=True)
        )
        if gen is not None:
            held[res_key] = gen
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
    # 阶段 1：统一遵循 session -> diagnostic_operation 锁序（与 logout 的外键 ON DELETE SET NULL 同向）：
    # 先无锁读取候选，再授权并锁定 login_session，最后按 ID/PENDING 加 FOR UPDATE SKIP LOCKED 复核并切至 SENDING；
    # 若队首候选已被并发调度器锁住，按 (created_at, id) 游标跳过推进，避免多调度器队头阻塞。
    def _claim_one(after_cursor):
        with engine_db_lock(engine), engine.execution_options(isolation_level="READ COMMITTED").begin() as conn:
            stmt = sa.select(operations).where(op.state == "PENDING")
            if after_cursor is not None:
                c_at, c_id = after_cursor
                stmt = stmt.where(
                    sa.or_(op.created_at > c_at, sa.and_(op.created_at == c_at, op.id > c_id))
                )
            candidate = conn.execute(stmt.order_by(op.created_at, op.id).limit(1)).first()
            if candidate is None:
                return "empty", None
            run = conn.execute(
                sa.select(crawl_run).where(crawl_run.c.id == candidate.crawl_run_id)
            ).one()
            action = access.COMPENSATE[candidate.kind] if candidate.ticket else "diagnosis.read"
            event = {
                "action": action,
                "project_id": run.project_id,
                "environment": run.environment,
                "object_id": candidate.ticket or run.id,
                "account_id": candidate.account_id,
            }
            denied = None
            grant = None
            try:
                actor = access.Session(candidate.account_id, candidate.session_ref)
                grant = access.authorize(
                    conn, actor, action, run.project_id, run.environment, event["object_id"]
                )
            except access.Denied as exc:
                denied = exc

            # 注销按 login_session -> 外键置空 diagnostic_operation 加锁；此处必须在 authorize() 之后再锁工单行。
            job = conn.execute(
                sa.select(operations)
                .where(op.id == candidate.id, op.state == "PENDING")
                .with_for_update(skip_locked=True)
            ).first()
            if job is None:
                return "skipped", (candidate.created_at, candidate.id)

            update = operations.update().where(op.id == job.id)
            if denied is not None:
                access.audit(
                    conn, decision="DENY", reason=denied.reason, result="rejected", **denied.event
                )
                conn.execute(
                    update.values(
                        state="REJECTED", reason=denied.reason, session_ref=None, send_fence=None
                    )
                )
                return "rejected", None

            if (
                job.account_id != candidate.account_id
                or job.session_ref != candidate.session_ref
                or job.crawl_run_id != candidate.crawl_run_id
                or job.kind != candidate.kind
                or job.ticket != candidate.ticket
            ):
                # 候选读取与锁工单之间会话已被注销置空或工单变更：保守拒绝。
                deny_reason = "unauthenticated" if job.session_ref is None else "operation_changed"
                access.audit(
                    conn,
                    decision="DENY",
                    role=grant.role,
                    reason=deny_reason,
                    result="rejected",
                    **event,
                )
                conn.execute(
                    update.values(
                        state="REJECTED",
                        reason=deny_reason,
                        report=None,
                        session_ref=None,
                        send_fence=None,
                    )
                )
                return "rejected", None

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
                return "rejected", None
            conn.execute(update.values(state="SENDING"))
            return "claimed", (job, update, action, event, grant.role, run.snapshot, ctx)

    claimed = None
    scan_cursor = None
    for _ in range(16):
        status, payload = _run_with_deadlock_retry(lambda cur=scan_cursor: _claim_one(cur))
        if status == "skipped":
            scan_cursor = payload
            continue
        if status == "claimed":
            claimed = payload
        break
    if claimed is None:
        return
    job, update, action, event, initial_role, run_snapshot, ctx = claimed

    # 阶段 2：事务外读取外部证据（必要时在原生写入前用极短事务重新校验授权与代次）。
    pre_apply_denied: list[access.Denied] = []

    def _recheck_before_apply(observed_epoch: int) -> str | None:
        def _txn() -> tuple[str | None, access.Denied | None]:
            with engine_db_lock(engine), engine.execution_options(isolation_level="READ COMMITTED").begin() as conn:
                try:
                    actor = access.Session(job.account_id, job.session_ref)
                    access.authorize(
                        conn, actor, action, event["project_id"], event["environment"], event["object_id"]
                    )
                except access.Denied as exc:
                    return exc.reason, exc
                try:
                    fresh = _snapshot_binding(conn, job, run_snapshot)
                except Conflict:
                    return "binding_or_identity", None
                if (
                    fresh["worker"].id != ctx["worker"].id
                    or fresh["start_claim_epoch"] != ctx["start_claim_epoch"]
                    or fresh["claims"] != ctx["claims"]
                ):
                    return "binding_or_identity", None
                if not fresh["held_ok"] or fresh["worker"].owner_epoch != observed_epoch:
                    return "ownership_changed", None
                return None, None

        deny_reason, denied_exc = _run_with_deadlock_retry(_txn)
        if denied_exc is not None:
            pre_apply_denied[:] = [denied_exc]
        else:
            pre_apply_denied.clear()
        return deny_reason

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

    # 阶段 3：短事务重新校验（先锁 session 再写 diagnostic_operation）并落库审计与结果。
    def _commit_stage():
        final_state, final_reason, final_report = state, reason, report
        with engine_db_lock(engine), engine.execution_options(isolation_level="READ COMMITTED").begin() as conn:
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
            if not job.ticket and final_state == "DONE":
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
                        final_state, final_reason, final_report = "REJECTED", "binding_or_identity", None
                except Conflict:
                    final_state, final_reason, final_report = "REJECTED", "binding_or_identity", None

            if final_state == "REJECTED":
                access.audit(
                    conn, decision="DENY", role=role, reason=final_reason, result="rejected", **event
                )
            else:
                access.audit(
                    conn,
                    decision="ALLOW",
                    role=role,
                    reason=final_reason or "object_checked",
                    result=final_state.lower(),
                    **event,
                )
            conn.execute(
                update.values(
                    state=final_state,
                    reason=final_reason,
                    report=final_report,
                    session_ref=None,
                    send_fence=None if final_state == "REJECTED" else job.ticket,
                )
            )

    _run_with_deadlock_retry(_commit_stage)

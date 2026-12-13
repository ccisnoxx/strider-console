"""START 派发、原实例追停与启动恢复。只有一次性通过发送边界的领取者可以创建。"""

import logging
from dataclasses import dataclass
from types import SimpleNamespace

import sqlalchemy as sa

from strider_console.adapters.strider.dispatch import (
    AtCapacity,
    Conflict,
    Control,
    RejectedRecovery,
    Unavailable,
    Unconfirmed,
)
from strider_console.manifest import COOPERATION_VERSION, EXIT_VERSIONS
from strider_console.models import (
    crawl_run,
    dispatch_outbox,
    execution,
    resource_claim,
    run_event,
)
from strider_console.scheduler import tick
from strider_console.services.evidence import apply_observation, needs_review
from strider_console.services.snapshots import effective, request_digest
from strider_console.services.stops import (
    TERMINAL,
    cancel_unstarted,
    lock_attempt,
    lock_intent,
)

log = logging.getLogger(__name__)
out = dispatch_outbox.c
ex = execution.c
now = sa.text("UTC_TIMESTAMP(6)")
retry = sa.text("UTC_TIMESTAMP(6) + INTERVAL 10 SECOND")
lease = sa.text("UTC_TIMESTAMP(6) + INTERVAL 30 SECOND")


@dataclass(frozen=True)
class Claim:
    intent_id: str
    epoch: int


def claim(engine: sa.Engine) -> Claim | None:
    """短事务，只领取未发送或已过期且尚未进入 SENDING 的 START。"""
    with engine.begin() as conn:
        row = conn.execute(
            sa.select(out.id, out.claim_epoch)
            .join(execution)
            .where(
                out.action == "START",
                ~ex.superseded,
                ex.desired_state == "RUN",
                sa.or_(
                    sa.and_(out.phase == "PENDING", out.retry_at <= now),
                    sa.and_(out.phase == "CLAIMED", out.lease_until <= now),
                ),
            )
            .order_by(out.retry_at, out.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        ).first()
        if row is None:
            return None
        epoch = row.claim_epoch + 1
        conn.execute(
            dispatch_outbox.update()
            .where(out.id == row.id)
            .values(phase="CLAIMED", claim_epoch=epoch, lease_until=lease)
        )
        return Claim(row.id, epoch)


def _intent(conn, ticket: Claim):
    query = (
        sa.select(
            out.id,
            out.claim_epoch,
            out.phase,
            out.request_digest,
            out.confirmation,
            ex.id.label("execution_id"),
            ex.control_run_id,
            ex.control_ref,
            ex.namespace,
            ex.crawl_run_id,
            ex.observed_at,
            ex.observation_failed_at,
            ex.control_status,
            ex.recovery,
            crawl_run.c.snapshot,
        )
        .select_from(dispatch_outbox.join(execution).join(crawl_run))
        .where(~ex.superseded, out.id == ticket.intent_id, out.action == "START", out.claim_epoch == ticket.epoch)
    )
    row = conn.execute(query).one_or_none()
    if row and (row.recovery or "members" in row.snapshot):
        row = SimpleNamespace(**row._mapping)
        row.snapshot = effective(row.snapshot, row.execution_id, row.control_run_id, row.recovery)
    return row


def _bind(control: Control, row, *, sending: bool):
    snapshot = row.snapshot
    if (
        request_digest(snapshot) != row.request_digest
        or snapshot["execution_id"] != row.execution_id
        or snapshot["crawl_run_id"] != row.crawl_run_id
        or snapshot["control_run_id"] != row.control_run_id
        or snapshot["deployment"]["control_ref"] != row.control_ref
        or snapshot["deployment"]["namespace"] != row.namespace
    ):
        raise Conflict
    return control.bind(snapshot, sending=sending)


def _write(conn, row, phase, result):
    # 首次派发确认不是运行证据表，不把管理视图写入意图。
    result = {k: v for k, v in result.items() if k != "observation"}
    conn.execute(
        dispatch_outbox.update()
        .where(out.id == row.id)
        .values(phase=phase, lease_until=None, retry_at=retry, confirmation=result)
    )
    if phase in ("PENDING", "UNKNOWN"):
        log.warning("%s epoch=%s %s %s", row.id, row.claim_epoch, phase, result["reason"])


def _manual(row):
    return row.phase == "UNKNOWN" and (row.confirmation or {}).get("reason") == "identity_conflict"


def send(engine: sa.Engine, control: Control, ticket: Claim):
    with engine.begin() as conn:
        row = _intent(conn, ticket)
        if row is None:
            return
        worker, start = lock_attempt(conn, row.execution_id)
        if (
            worker.superseded or worker.desired_state != "RUN"
            or start.phase != "CLAIMED"
            or start.claim_epoch != ticket.epoch
        ):
            return
        try:
            if "node" in row.snapshot["deployment"]:
                from strider_console.services.nodes import may_send

                if not may_send(conn, row.snapshot):
                    _write(conn, row, "PENDING", {"reason": "node_not_ready"})
                    return
            service = _bind(control, row, sending=True)
            if "cooperation" in row.snapshot:
                try:
                    control.prepare_group(row.snapshot)
                except (Unavailable, Conflict):
                    service.store.redis_client.close()
                    raise
            if row.recovery or row.snapshot.get("parent_run_id"):
                from strider_console.dispatcher.recovery import Blocked, check_send

                try:
                    check_send(conn, control, worker, row.snapshot)
                except Blocked as exc:
                    service.store.redis_client.close()
                    cancel_unstarted(conn, worker, start, rejected=True, reason=str(exc))
                    return
        except Unavailable:
            _write(conn, row, "PENDING", {"reason": "route_not_ready"})
            return
        except Conflict:
            _write(conn, row, "UNKNOWN", {"reason": "identity_conflict"})
            return
        # UTC_TIMESTAMP 取语句开始时间。锁定执行和意图后，在写入边界的语句再判租约。
        changed = conn.execute(
            dispatch_outbox.update()
            .where(out.id == row.id, out.lease_until > now)
            .values(phase="SENDING", lease_until=None, retry_at=retry, confirmation=None)
        )
        if not changed.rowcount:
            return
    _observe(engine, control, row, service, sending=True)


def _observe(engine, control, row, service, *, sending):
    try:
        if not sending:
            service = _bind(control, row, sending=False)
        result = control.observe(service, row.snapshot, row.request_digest, sending=sending)
        phase = "CONFIRMED"
    except RejectedRecovery:
        phase, result = "REJECTED", {"reason": "recovery_rejected"}
    except AtCapacity:
        phase, result = "PENDING", {"reason": "quota"}
    except Unavailable:
        phase, result = "UNKNOWN", {"reason": "route_unavailable"}
    except Unconfirmed as exc:
        phase, result = "UNKNOWN", {"reason": str(exc)}
    except Conflict:
        phase, result = "UNKNOWN", {"reason": "identity_conflict"}

    settlement = control.inspect_settlement(row.snapshot, result)
    with engine.begin() as conn:
        worker, current = lock_attempt(conn, row.execution_id)
        if (
            worker.superseded or current.claim_epoch != row.claim_epoch
            or current.phase not in ("SENDING", "UNKNOWN", "CONFIRMED")
            or _manual(current)
            or (
                worker.control_status in TERMINAL
                and row.snapshot["release"]["framework_version"] not in EXIT_VERSIONS
            )
        ):
            return
        # 并发查询可能先报告查无记录。只有本代实际发送者拿到明确的配额拒绝，
        # 才能用“确未创建”覆盖空读；不能据此覆盖历史残缺或已确认的记录。
        if phase in ("REJECTED", "PENDING"):
            if current.phase == "CONFIRMED" or not sending:
                return
            if current.phase == "UNKNOWN" and current.confirmation["reason"] not in (
                "not_found",
                "control_unavailable",
                "route_unavailable",
            ):
                return
            if phase == "REJECTED" or worker.desired_state == "STOP":
                cancel_unstarted(conn, worker, current, rejected=True, reason=result["reason"])
                return

        if current.phase == "CONFIRMED":
            if worker.control_status in TERMINAL and needs_review(
                conn, worker, control.retention(row.snapshot)
            ):
                return
            # 原创建确认不可被后续空读或控制状态变化覆盖。
            conn.execute(dispatch_outbox.update().where(out.id == row.id).values(retry_at=retry))
            if phase != "CONFIRMED":
                # 失败不是一次成功观测。较早发出的查询也不能把已刷新的投影标旧。
                if worker.control_status not in TERMINAL and worker.observed_at == row.observed_at:
                    conn.execute(
                        execution.update()
                        .where(ex.id == worker.id)
                        .values(observation_failed_at=now)
                    )
                log.warning("已确认 START %s 核对异常 %s", row.id, result["reason"])
        else:
            _write(conn, row, phase, result)

        if phase == "CONFIRMED" and not _record_control(conn, worker, row, result, settlement):
            return
        if worker.desired_state != "STOP" or worker.control_status in TERMINAL:
            return
        ticket = _prepare_stop(conn, worker, phase, result)
    if ticket:
        _deliver_stop(engine, control, row, ticket)


def _record_control(conn, worker, row, result, settlement):
    # 新失败已先落库时，迟到的活跃读数仍可补证，但不能冒充重连后的成功查询。
    newer_failure = (
        worker.observation_failed_at is not None
        and worker.observation_failed_at != row.observation_failed_at
    )
    times = {}
    if not newer_failure or result["status"] in TERMINAL:
        times = {"observed_at": now, "observation_failed_at": None}
    if "observation" in result:
        if worker.observed_at != row.observed_at:
            # 并发核对已推进投影，过时的业务读数不能裁决释放。
            settlement = None
        return apply_observation(conn, worker, row.snapshot, result, settlement, times)

    # 同一实例的迟到观察不能将终态改回活跃，或退回上一任 Owner。
    if worker.control_status in TERMINAL or (worker.owner_epoch or 0) > result["owner_epoch"]:
        return False
    conn.execute(
        execution.update()
        .where(ex.id == worker.id)
        .values(
            control_status=result["status"],
            owner_epoch=result["owner_epoch"],
            alert_due_at=now,
            **times,
        )
    )
    return True


def _prepare_stop(conn, worker, phase, result):
    stop = lock_intent(conn, worker.id, "STOP")
    if _manual(stop):
        return None
    if phase == "CONFIRMED" and result["status"] in (*TERMINAL, "stopping"):
        _write(conn, stop, "CONFIRMED", result)
        return None
    if stop.phase == "SENDING" and stop.lease_until > conn.scalar(sa.select(now)):
        return None
    if phase != "CONFIRMED":
        if stop.phase != "CONFIRMED" or result["reason"] == "identity_conflict":
            _write(conn, stop, "UNKNOWN", result)
        return None
    # STOP 不同于 START：租约失效后也必须先读回匹配且仍可停止的记录才可再发。
    ticket = Claim(stop.id, stop.claim_epoch + 1)
    conn.execute(
        dispatch_outbox.update()
        .where(out.id == ticket.intent_id)
        .values(phase="SENDING", lease_until=lease, claim_epoch=ticket.epoch, confirmation=None)
    )
    return ticket


def _deliver_stop(engine, control, row, ticket):
    try:
        service = _bind(control, row, sending=False)
        result = control.stop(service, row.snapshot, row.request_digest)
        phase = "CONFIRMED"
    except Unavailable:
        phase, result = "UNKNOWN", {"reason": "route_unavailable"}
    except Unconfirmed as exc:
        phase, result = "UNKNOWN", {"reason": str(exc)}
    except Conflict:
        phase, result = "UNKNOWN", {"reason": "identity_conflict"}

    settlement = control.inspect_settlement(row.snapshot, result)
    with engine.begin() as conn:
        worker, _ = lock_attempt(conn, row.execution_id)
        stop = lock_intent(conn, worker.id, "STOP")
        if worker.superseded or stop.phase != "SENDING" or stop.claim_epoch != ticket.epoch:
            return
        if phase == "CONFIRMED" and not _record_control(conn, worker, row, result, settlement):
            return
        _write(conn, stop, phase, result)


def reconcile(engine: sa.Engine, control: Control, *, startup: bool):
    """以原 START 身份查回未决执行。STOP 与正常运行共享此观察，不按新路由寻址。"""
    held = sa.exists(sa.select(1).where(resource_claim.c.crawl_run_id == ex.crawl_run_id))
    # 已核实退出但业务未结算时仍须复查；只有历史 ST-101 沿用旧版终态扫描规则。
    confirmed = sa.and_(out.phase == "CONFIRMED", held)
    if control.version in EXIT_VERSIONS:
        manual = sa.exists(
            sa.select(1).where(
                run_event.c.execution_id == ex.id,
                run_event.c.source == "manual",
                run_event.c.owner_epoch == ex.owner_epoch,
            )
        )
        confirmed = sa.and_(confirmed, ~manual)
    else:
        confirmed = sa.and_(confirmed, ex.exit_status == "PENDING")
        if not startup:
            confirmed = sa.and_(
                confirmed, sa.or_(ex.control_status.is_(None), ex.control_status.not_in(TERMINAL))
            )
    pending = sa.or_(out.phase.in_(("SENDING", "UNKNOWN")), confirmed)
    if not startup:
        pending = sa.and_(pending, out.retry_at <= now)
    with engine.connect() as conn:
        tickets = conn.execute(
            sa.select(out.id, out.claim_epoch)
            .join(execution)
            .where(~ex.superseded, out.action == "START", pending)
            .order_by(out.id)
        ).all()
    for ticket in tickets:
        with engine.connect() as conn:
            row = _intent(conn, Claim(*ticket))
            if row is None or row.phase not in ("SENDING", "UNKNOWN", "CONFIRMED") or _manual(row):
                continue
            # 候选列表和此处读快照之间可能已有并发进程完成结算。
            if row.control_status in TERMINAL and not conn.scalar(
                sa.select(sa.exists().where(resource_claim.c.crawl_run_id == row.crawl_run_id))
            ):
                continue
        _observe(engine, control, row, None, sending=False)


def cycle(engine: sa.Engine, control: Control, *, startup: bool):
    reconcile(engine, control, startup=startup)
    tick(engine)
    for _ in range(32):
        ticket = claim(engine)
        if ticket is None:
            break
        send(engine, control, ticket)
    if control.version == COOPERATION_VERSION:
        from strider_console.dispatcher.cooperation import finalize_groups

        finalize_groups(engine, control)

"""START 派发、原实例追停与启动恢复。只有一次性通过发送边界的领取者可以创建。"""

import logging
from contextlib import ExitStack
from concurrent.futures import FIRST_COMPLETED, Future, wait
from dataclasses import dataclass
from types import SimpleNamespace

import sqlalchemy as sa

from strider_console.adapters.strider.dispatch import (
    AtCapacity,
    Conflict,
    Control,
    InvalidStart,
    RejectedRecovery,
    Unavailable,
    Unconfirmed,
    start_inputs,
)
from strider_console.dispatcher.isolation import (
    OUTCOME_NOOP,
    OUTCOME_REMOTE_SUCCESS,
    OUTCOME_TRANSPORT_FAILURE,
    DispatchPolicy,
    IoDeadlineExceeded,
    RouteKey,
    RouteTracker,
    allocate_quotas,
    engine_db_lock,
    interleave_by_route,
    normalize_route_outcome,
    operation_deadline,
)
from strider_console.models import (
    crawl_run,
    dispatch_outbox,
    execution,
    resource_claim,
    run_event,
)
from strider_console.scheduler import tick
from strider_console.services.evidence import (
    apply_observation,
    needs_review,
    open_manual_review_clause,
)
from strider_console.services.snapshots import effective, request_digest
from strider_console.services.stops import (
    TERMINAL,
    cancel_unstarted,
    lock_attempt,
    lock_intent,
    start_permit,
    unused_start_permit,
)

log = logging.getLogger(__name__)
out = dispatch_outbox.c
ex = execution.c
now = sa.text("UTC_TIMESTAMP(6)")
retry = sa.text("UTC_TIMESTAMP(6) + INTERVAL 10 SECOND")
lease = sa.text("UTC_TIMESTAMP(6) + INTERVAL 30 SECOND")
TRANSPORT_REASONS = frozenset({"route_unavailable", "control_unavailable", "creation_unconfirmed"})


@dataclass(frozen=True)
class Claim:
    intent_id: str
    epoch: int


def claim(engine: sa.Engine, *, route: RouteKey | None = None) -> Claim | None:
    """短事务，只领取未发送或已过期且尚未进入 SENDING 的 START。"""
    conditions = [
        out.action == "START",
        ~ex.superseded,
        ex.desired_state == "RUN",
        sa.or_(
            sa.and_(out.phase == "PENDING", out.retry_at <= now),
            sa.and_(out.phase == "CLAIMED", out.lease_until <= now),
        ),
    ]
    if route is not None:
        conditions.extend((ex.control_ref == route[0], ex.namespace == route[1]))
    with engine_db_lock(engine):
        with engine.begin() as conn:
            row = conn.execute(
                sa.select(out.id, out.claim_epoch)
                .join(execution)
                .where(*conditions)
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
            out.action,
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
        .where(
            ~ex.superseded,
            out.id == ticket.intent_id,
            out.action == "START",
            out.claim_epoch == ticket.epoch,
        )
    )
    row = conn.execute(query).one_or_none()
    if row and (row.recovery or "members" in row.snapshot):
        row = SimpleNamespace(**row._mapping)
        row.snapshot = effective(row.snapshot, row.execution_id, row.control_run_id, row.recovery)
    return row


def _node_not_ready(conn, row, worker, start):
    # 全组尚未发送时可等待恢复。已有成员越过发送边界后，拒绝本次未发成员，
    # 复用组取消流程请求同伴停止。已发成员仍须按各自原代次核实退出。
    if row.snapshot.get("members") and conn.scalar(
        sa.select(sa.exists().where(
            out.execution_id.in_([m["execution_id"] for m in row.snapshot["members"]]),
            out.action == "START", out.id != start.id, out.phase.in_(("SENDING", "UNKNOWN", "CONFIRMED")),
        ))
    ):
        cancel_unstarted(conn, worker, start, rejected=True, reason="node_not_ready")
        return
    _write(conn, row, "PENDING", {"reason": "node_not_ready"})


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


def send(engine: sa.Engine, control: Control, ticket: Claim, *, runtime_metrics=None) -> str:
    """执行 START 派发；返回显式路由三态 outcome，本地早退/未触及远端一律返回 OUTCOME_NOOP。"""
    send_stack = ExitStack()
    try:
        return _send(engine, control, ticket, runtime_metrics, send_stack)
    finally:
        # 未进入控制调用的早退路径。已在发布边界释放时栈为空。
        _release_send_evidence(send_stack)


def _release_send_evidence(stack: ExitStack) -> None:
    try:
        stack.close()
    except Exception:
        # 清理失败不能覆盖已提交的拒绝或控制结果，更不能触发补发。
        log.exception("释放恢复发送证据失败，保留本次派发结果")


def _send(engine, control, ticket, runtime_metrics, send_stack):
    from strider_console.dispatcher.recovery import (
        Blocked,
        _with_prefix,
        _fetch_business_facts,
        _read_previous_control,
        _validate_business_facts,
        _validate_previous_control,
    )
    from strider_console.services import resources as resource_service
    from strider_console.services.snapshots import effective

    # 阶段 1：短事务校验本地状态、节点就绪与资源归属，收集发送前外部核对参数后释放行锁。
    prev_info = None
    script_cp_in = None
    is_script_cp_recovery = False
    with engine_db_lock(engine):
        with engine.begin() as conn:
            row = _intent(conn, ticket)
            if row is None:
                return OUTCOME_NOOP
            worker, start = lock_attempt(conn, row.execution_id)
            if (
                worker.superseded
                or worker.desired_state != "RUN"
                or start.phase != "CLAIMED"
                or start.claim_epoch != ticket.epoch
            ):
                return OUTCOME_NOOP
            if "node" in row.snapshot["deployment"]:
                from strider_console.services.nodes import may_send

                if not may_send(conn, row.snapshot):
                    _node_not_ready(conn, row, worker, start)
                    return OUTCOME_NOOP
            is_script_cp_recovery = bool(
                isinstance(worker.recovery, dict)
                and worker.recovery.get("kind") == "script_checkpoint"
            )
            needs_fresh_check = bool(
                not row.recovery
                and worker.role != "consumer"
                and (
                    row.snapshot.get("parent_run_id")
                    or ("cooperation" not in row.snapshot and "sink_targets" in row.snapshot["deployment"])
                )
            )
            needs_check = bool(row.recovery or row.snapshot.get("parent_run_id") or needs_fresh_check)
            check_claims = needs_check or "cooperation" in row.snapshot or bool(row.snapshot.get("resource_keys"))
            if check_claims:
                if not resource_service.owns_claims(conn, worker, row.snapshot):
                    cancel_unstarted(conn, worker, start, rejected=True, reason="resource_changed")
                    return OUTCOME_NOOP
                if is_script_cp_recovery:
                    from strider_console.services import checkpoints

                    script_cp_in = checkpoints.load_committed_checkpoint_by_id(
                        conn,
                        crawl_run_id=worker.crawl_run_id,
                        checkpoint_id=str(worker.recovery.get("checkpoint_id") or ""),
                        expected_sha256=str(worker.recovery.get("checkpoint_sha256") or ""),
                    )
                    if script_cp_in is None:
                        cancel_unstarted(
                            conn, worker, start, rejected=True, reason="checkpoint_invalid"
                        )
                        return OUTCOME_NOOP
                elif worker.recovery:
                    previous, prev_start = lock_attempt(
                        conn, worker.recovery["previous_execution_id"]
                    )
                    base = conn.scalar(
                        sa.select(crawl_run.c.snapshot).where(
                            crawl_run.c.id == worker.crawl_run_id
                        )
                    )
                    source = effective(
                        base, previous.id, previous.control_run_id, previous.recovery
                    )
                    prev_info = (
                        previous.id,
                        previous.control_run_id,
                        prev_start.request_digest,
                        source,
                    )

    # 阶段 2：事务外完成控制端绑定、协作组准备与恢复/重跑只读核对（不持有平台行锁）。
    service = None
    ext_error = None
    ext_payload = None
    verify_send = None
    remote_contacted = False
    try:
        service = _bind(control, row, sending=True)
        # 在 prepare_group、模板及指令写入前识别本地协议错误。只允许 CLAIMED 的同代领取者拒绝。
        options, _ = start_inputs(row.snapshot, row.request_digest, script_cp_in)
        if "cooperation" in row.snapshot:
            # prepare_group 仅访问业务 Redis，不应把其本地/业务身份冲突误记为控制路由健康成功。
            control.prepare_group(row.snapshot)
        if needs_check:
            route = control.routes.get(row.snapshot["deployment"]["id"])
            if route is None:
                raise Unavailable("route_unavailable")
            if prev_info is not None:
                _, prev_ctrl_id, prev_digest, source = prev_info
                prev_record, prev_current = _read_previous_control(
                    control, source, prev_ctrl_id, prev_digest, raise_transport=True
                )
                remote_contacted = True
                read = _with_prefix(_fetch_business_facts, prev_record)
                if source.get("spider_kind") == "Spider" and not source.get("cooperation"):
                    facts = read(route, source, send_stack=send_stack)
                    if facts.get("exact") is None:
                        raise Blocked("target_unverified")
                    verify_send = facts["exact"].verify_send
                else:
                    facts = read(route, source)
                ext_payload = ("recovery", prev_record, prev_current, facts)
            elif needs_fresh_check:
                if "cooperation" in row.snapshot:
                    facts = _fetch_business_facts(route, row.snapshot, prepared_plan=options["cooperation"])
                else:
                    facts = _fetch_business_facts(route, row.snapshot)
                ext_payload = ("fresh", facts)
    except (Unavailable, IoDeadlineExceeded) as exc:
        if service is not None:
            service.store.redis_client.close()
            service = None
        ext_error = ("unavailable", exc)
    except Conflict as exc:
        if service is not None:
            service.store.redis_client.close()
            service = None
        ext_error = ("conflict", exc)
    except (Blocked, InvalidStart) as exc:
        if service is not None:
            service.store.redis_client.close()
            service = None
        ext_error = ("blocked", exc)
    except Exception:
        if service is not None:
            service.store.redis_client.close()
        raise

    # 在远端调用前持久化尚未使用的发送权。最终准入与消费必须处于同一事务。
    if ext_error is None:
        prepared = False
        try:
            prepared = _prepare_start_permit(engine, row)
        finally:
            if not prepared:
                service.store.redis_client.close()
        if not prepared:
            return OUTCOME_NOOP
    else:
        # 已确定不会创建，等待平台复锁写回错误时无需继续锁住业务账本。
        _release_send_evidence(send_stack)

    # 阶段 3：在 execution → START 锁内复核，提交发送权的消费后才允许调用创建。
    with engine_db_lock(engine):
        with engine.begin() as conn:
            worker, start = lock_attempt(conn, row.execution_id)
            if (
                worker.superseded
                or worker.desired_state != "RUN"
                or start.request_digest != row.request_digest
                or worker.control_run_id != row.control_run_id
                or (start.phase != "CLAIMED" if ext_error else not unused_start_permit(start, worker.control_run_id))
                or start.claim_epoch != ticket.epoch
            ):
                if service is not None:
                    service.store.redis_client.close()
                return OUTCOME_NOOP
            if ext_error is not None:
                kind, exc = ext_error
                if kind == "unavailable":
                    _write(conn, row, "PENDING", {"reason": "route_not_ready"})
                    return OUTCOME_TRANSPORT_FAILURE
                if kind == "conflict":
                    _write(conn, row, "UNKNOWN", {"reason": "identity_conflict"})
                    return OUTCOME_REMOTE_SUCCESS if remote_contacted else OUTCOME_NOOP
                cancel_unstarted(
                    conn, worker, start, rejected=True, reason=str(exc),
                    evidence_reason=exc.evidence_reason if isinstance(exc, Blocked) else None,
                )
                return OUTCOME_NOOP
            check_nodes = None
            if "node" in row.snapshot["deployment"]:
                from strider_console.services.nodes import lock_send_nodes

                check_nodes = lock_send_nodes(conn, row.snapshot)
                if not check_nodes():
                    service.store.redis_client.close()
                    _node_not_ready(conn, row, worker, start)
                    return OUTCOME_NOOP
            if check_claims:
                try:
                    if not resource_service.owns_claims(conn, worker, row.snapshot):
                        raise Blocked("resource_changed")
                    if is_script_cp_recovery:
                        from strider_console.services import checkpoints

                        script_cp_in = checkpoints.load_committed_checkpoint_by_id(
                            conn,
                            crawl_run_id=worker.crawl_run_id,
                            checkpoint_id=str(worker.recovery.get("checkpoint_id") or ""),
                            expected_sha256=str(worker.recovery.get("checkpoint_sha256") or ""),
                        )
                        if script_cp_in is None:
                            raise Blocked("checkpoint_invalid")
                    elif ext_payload is not None and ext_payload[0] == "recovery":
                        _, prev_record, prev_current, facts = ext_payload
                        prev_id, prev_ctrl_id, prev_digest, source = prev_info
                        previous, prev_start = lock_attempt(
                            conn, worker.recovery["previous_execution_id"]
                        )
                        if (
                            previous.id != prev_id
                            or previous.control_run_id != prev_ctrl_id
                            or prev_start.request_digest != prev_digest
                        ):
                            raise Blocked("previous_unverified")
                        cursor = _validate_previous_control(
                            conn, source, previous, prev_record, prev_current
                        )
                        evidence = _validate_business_facts(conn, source, facts, cursor=cursor)
                        if any(worker.recovery.get(k) != v for k, v in evidence.items()):
                            raise Blocked("target_unverified")
                    elif ext_payload is not None and ext_payload[0] == "fresh":
                        _validate_business_facts(conn, row.snapshot, ext_payload[1], fresh=True)
                except Blocked as exc:
                    service.store.redis_client.close()
                    cancel_unstarted(conn, worker, start, rejected=True, reason=str(exc))
                    return OUTCOME_NOOP
            if verify_send is not None:
                try:
                    verify_send()
                except InvalidStart as exc:
                    service.store.redis_client.close()
                    cancel_unstarted(conn, worker, start, rejected=True, reason=str(exc),
                                     evidence_reason=exc.evidence_reason)
                    return OUTCOME_NOOP
            # 非节点部署的心跳或修订可能在业务取证期间失效。bind 只读本地配置并构造
            # 客户端，不访问控制库。使用本次核实的路由，已创建对象的接管不经过此处。
            deployment = row.snapshot["deployment"]
            if check_nodes is not None:
                # 节点行锁不保护外部报告。资源等锁、检查点和归档复核后重验整组。
                if not check_nodes():
                    service.store.redis_client.close()
                    _node_not_ready(conn, row, worker, start)
                    return OUTCOME_NOOP
            elif "identity" in deployment:
                service.store.redis_client.close()
                try:
                    service = _bind(control, row, sending=True)
                except (Unavailable, IoDeadlineExceeded):
                    _write(conn, row, "PENDING", {"reason": "route_not_ready"})
                    return OUTCOME_TRANSPORT_FAILURE
                except Conflict:
                    _write(conn, row, "UNKNOWN", {"reason": "identity_conflict"})
                    return OUTCOME_NOOP
            # UTC_TIMESTAMP 取语句开始时间。锁定执行和意图后，在写入边界的语句再判租约。
            changed = conn.execute(
                dispatch_outbox.update()
                .where(out.id == row.id, out.lease_until > now)
                .values(lease_until=None, retry_at=retry, confirmation=None)
            )
            if not changed.rowcount:
                service.store.redis_client.close()
                return OUTCOME_NOOP
    def before_publish():
        if check_nodes is not None and not check_nodes():
            raise InvalidStart("node_not_ready")
        verify_send()

    return _observe(
        engine,
        control,
        row,
        service,
        sending=True,
        runtime_metrics=runtime_metrics,
        checkpoint_in=script_cp_in,
        verify_send=before_publish if verify_send is not None else None,
        send_stack=send_stack,
    )


def _prepare_start_permit(engine, row):
    with engine_db_lock(engine), engine.begin() as conn:
        worker, start = lock_attempt(conn, row.execution_id)
        if (
            worker.superseded or worker.desired_state != "RUN" or start.phase != "CLAIMED"
            or start.claim_epoch != row.claim_epoch or start.request_digest != row.request_digest
            or worker.control_run_id != row.control_run_id
        ):
            return False
        return bool(conn.execute(
            dispatch_outbox.update()
            .where(out.id == start.id, out.lease_until > now)
            .values(phase="SENDING", retry_at=retry, confirmation=start_permit(start, worker.control_run_id))
        ).rowcount)


def call_inspect_settlement(control, snapshot, result, *, watermarks=None):
    """兼容接收 watermarks 关键字参数或 **kwargs 的控制适配器与测试替身。"""
    import inspect

    sig = inspect.signature(control.inspect_settlement)
    accepts_watermarks = "watermarks" in sig.parameters or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    )
    if accepts_watermarks:
        return control.inspect_settlement(snapshot, result, watermarks=watermarks)
    return control.inspect_settlement(snapshot, result)


def _inspect_settlement_with_watermarks(engine, control, snapshot, result, *, phase: str):
    """在需要读取提交证据时先从平台库加载已归档每 sink 水位，再执行增量结算读取。"""
    watermarks = None
    if (
        phase == "CONFIRMED"
        and "cooperation" not in snapshot
        and snapshot.get("deployment", {}).get("sink_targets")
        and result.get("status") in TERMINAL
    ):
        from strider_console.services.commits import archived_watermarks

        with engine_db_lock(engine), engine.connect() as conn:
            watermarks = archived_watermarks(conn, snapshot["crawl_run_id"])
    return call_inspect_settlement(control, snapshot, result, watermarks=watermarks)


def _observe(
    engine,
    control,
    row,
    service,
    *,
    sending,
    runtime_metrics=None,
    checkpoint_in: dict | None = None,
    verify_send=None,
    send_stack: ExitStack | None = None,
) -> str:
    """执行单次观测并在锁内应用；返回显式路由三态 outcome。"""
    transport_failed = False
    remote_contacted = False
    try:
        if not sending:
            service = _bind(control, row, sending=False)
        remote_contacted = True
        if verify_send is not None:
            result = control.observe(service, row.snapshot, row.request_digest, sending=True, verify_send=verify_send)
        elif checkpoint_in is not None:
            result = control.observe(
                service,
                row.snapshot,
                row.request_digest,
                sending=sending,
                checkpoint_in=checkpoint_in,
            )
        else:
            result = control.observe(service, row.snapshot, row.request_digest, sending=sending)
        phase = "CONFIRMED"
    except InvalidStart as exc:
        phase, result = "REJECTED", {"reason": str(exc)}
        if exc.evidence_reason:
            result["evidence_reason"] = exc.evidence_reason
    except RejectedRecovery:
        phase, result = "REJECTED", {"reason": "recovery_rejected"}
    except AtCapacity:
        phase, result = "PENDING", {"reason": "quota"}
    except Unavailable:
        phase, result = "UNKNOWN", {"reason": "route_unavailable"}
        transport_failed = True
    except IoDeadlineExceeded:
        phase, result = "UNKNOWN", {"reason": "control_unavailable"}
        transport_failed = True
    except Unconfirmed as exc:
        reason = str(exc)
        phase, result = "UNKNOWN", {"reason": reason}
        transport_failed = reason in TRANSPORT_REASONS
    except Conflict:
        phase, result = "UNKNOWN", {"reason": "identity_conflict"}
    finally:
        # 发布边界已过。结算与平台复锁无需再持有业务账本锁。
        if send_stack is not None:
            _release_send_evidence(send_stack)

    def _outcome() -> str:
        if transport_failed:
            return OUTCOME_TRANSPORT_FAILURE
        return OUTCOME_REMOTE_SUCCESS if remote_contacted else OUTCOME_NOOP

    settlement = _inspect_settlement_with_watermarks(
        engine, control, row.snapshot, result, phase=phase
    )
    ticket = None
    metric_events: list[tuple] = []
    with engine_db_lock(engine):
        with engine.begin() as conn:
            worker, current = lock_attempt(conn, row.execution_id)
            if (
                worker.superseded
                or current.claim_epoch != row.claim_epoch
                or current.phase not in ("SENDING", "UNKNOWN", "CONFIRMED")
                or _manual(current)
            ):
                return _outcome()
            # 并发查询可能先报告查无记录。只有本代实际发送者拿到明确的配额拒绝，
            # 才能用“确未创建”覆盖空读；不能据此覆盖历史残缺或已确认的记录。
            if phase in ("REJECTED", "PENDING"):
                if current.phase == "CONFIRMED" or not sending:
                    return _outcome()
                if current.phase == "UNKNOWN" and current.confirmation["reason"] not in (
                    "not_found",
                    "control_unavailable",
                    "route_unavailable",
                ):
                    return _outcome()
                if phase == "REJECTED" or worker.desired_state == "STOP":
                    cancel_unstarted(conn, worker, current, rejected=True, reason=result["reason"],
                                     evidence_reason=result.get("evidence_reason"))
                    return _outcome()

            start_newly_confirmed = current.phase != "CONFIRMED" and phase == "CONFIRMED"
            was_stop_unverified = worker.desired_state == "STOP" and worker.exit_status != "VERIFIED"

            if current.phase == "CONFIRMED":
                if worker.control_status in TERMINAL and needs_review(
                    conn, worker, control.retention(row.snapshot)
                ):
                    return _outcome()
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
                return _outcome()

            db_now = None
            if runtime_metrics is not None and (start_newly_confirmed or worker.desired_state == "STOP"):
                db_now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
            if runtime_metrics is not None and start_newly_confirmed and db_now is not None:
                metric_events.append(("start_confirm", db_now, current.created_at))

            stop_exit_verified = False
            if (
                runtime_metrics is not None
                and phase == "CONFIRMED"
                and was_stop_unverified
                and db_now is not None
            ):
                post_exit = conn.scalar(sa.select(ex.exit_status).where(ex.id == worker.id))
                stop_exit_verified = post_exit == "VERIFIED"

            stop_requested_at = None
            if worker.desired_state == "STOP" and worker.control_status not in TERMINAL:
                ticket, stop_confirmed_at, stop_requested_at = _prepare_stop(
                    conn, worker, phase, result, db_now=db_now
                )
                if runtime_metrics is not None and stop_confirmed_at is not None:
                    metric_events.append(("stop_confirm", worker.id, stop_confirmed_at, stop_requested_at))
            elif stop_exit_verified:
                stop_requested_at = conn.scalar(
                    sa.select(out.created_at).where(out.execution_id == worker.id, out.action == "STOP")
                )

            if stop_exit_verified and db_now is not None:
                metric_events.append(("stop_exit", worker.id, db_now, stop_requested_at))

    if runtime_metrics is not None:
        for ev in metric_events:
            if ev[0] == "start_confirm":
                runtime_metrics.observe_start_confirmed(ev[1], ev[2])
            elif ev[0] == "stop_confirm":
                runtime_metrics.record_stop_confirmed(ev[1], ev[2], ev[3])
            elif ev[0] == "stop_exit":
                runtime_metrics.observe_stop_exit_verified(ev[1], ev[2], ev[3])

    if ticket:
        stop_outcome = _deliver_stop(engine, control, row, ticket, runtime_metrics=runtime_metrics)
        transport_failed = transport_failed or (stop_outcome == OUTCOME_TRANSPORT_FAILURE)
    return _outcome()


def _record_control(conn, worker, row, result, settlement):
    # 新失败已先落库时，迟到的活跃读数仍可补证，但不能冒充重连后的成功查询。
    newer_failure = (
        worker.observation_failed_at is not None
        and worker.observation_failed_at != row.observation_failed_at
    )
    times = {}
    if not newer_failure or result["status"] in TERMINAL:
        times = {"observed_at": now, "observation_failed_at": None}
    if worker.observed_at != row.observed_at:
        # 并发核对已推进投影，过时的业务读数不能裁决释放。
        settlement = None
    return apply_observation(conn, worker, row.snapshot, result, settlement, times)


def _prepare_stop(conn, worker, phase, result, *, db_now=None):
    stop = lock_intent(conn, worker.id, "STOP")
    if _manual(stop):
        return None, None, stop.created_at
    if phase == "CONFIRMED" and result["status"] in (*TERMINAL, "stopping"):
        newly_confirmed = stop.phase != "CONFIRMED"
        _write(conn, stop, "CONFIRMED", result)
        confirmed_at = (
            (db_now or conn.scalar(sa.select(sa.func.utc_timestamp(6))))
            if newly_confirmed
            else None
        )
        return None, confirmed_at, stop.created_at
    if stop.phase == "SENDING" and stop.lease_until > conn.scalar(sa.select(now)):
        return None, None, stop.created_at
    if phase != "CONFIRMED":
        if stop.phase != "CONFIRMED" or result["reason"] == "identity_conflict":
            _write(conn, stop, "UNKNOWN", result)
        return None, None, stop.created_at
    # STOP 不同于 START：租约失效后也必须先读回匹配且仍可停止的记录才可再发。
    ticket = Claim(stop.id, stop.claim_epoch + 1)
    conn.execute(
        dispatch_outbox.update()
        .where(out.id == ticket.intent_id)
        .values(phase="SENDING", lease_until=lease, claim_epoch=ticket.epoch, confirmation=None)
    )
    return ticket, None, stop.created_at


def _deliver_stop(engine, control, row, ticket, *, runtime_metrics=None) -> str:
    transport_failed = False
    remote_contacted = False
    try:
        service = _bind(control, row, sending=False)
        remote_contacted = True
        result = control.stop(service, row.snapshot, row.request_digest)
        phase = "CONFIRMED"
    except Unavailable:
        phase, result = "UNKNOWN", {"reason": "route_unavailable"}
        transport_failed = True
    except IoDeadlineExceeded:
        phase, result = "UNKNOWN", {"reason": "control_unavailable"}
        transport_failed = True
    except Unconfirmed as exc:
        reason = str(exc)
        phase, result = "UNKNOWN", {"reason": reason}
        transport_failed = reason in TRANSPORT_REASONS
    except Conflict:
        phase, result = "UNKNOWN", {"reason": "identity_conflict"}

    outcome = (
        OUTCOME_TRANSPORT_FAILURE
        if transport_failed
        else (OUTCOME_REMOTE_SUCCESS if remote_contacted else OUTCOME_NOOP)
    )
    settlement = _inspect_settlement_with_watermarks(
        engine, control, row.snapshot, result, phase=phase
    )
    metric_events: list[tuple] = []
    with engine_db_lock(engine):
        with engine.begin() as conn:
            worker, _ = lock_attempt(conn, row.execution_id)
            stop = lock_intent(conn, worker.id, "STOP")
            if worker.superseded or stop.phase != "SENDING" or stop.claim_epoch != ticket.epoch:
                return outcome
            was_stop_unverified = worker.desired_state == "STOP" and worker.exit_status != "VERIFIED"
            if phase == "CONFIRMED" and not _record_control(conn, worker, row, result, settlement):
                return outcome
            _write(conn, stop, phase, result)
            if runtime_metrics is not None and phase == "CONFIRMED":
                db_now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
                if db_now is not None:
                    metric_events.append(("stop_confirm", worker.id, db_now, stop.created_at))
                    post_exit = conn.scalar(sa.select(ex.exit_status).where(ex.id == worker.id))
                    if post_exit == "VERIFIED":
                        metric_events.append(("stop_exit", worker.id, db_now, stop.created_at))
    if runtime_metrics is not None:
        for ev in metric_events:
            if ev[0] == "stop_confirm":
                runtime_metrics.record_stop_confirmed(ev[1], ev[2], ev[3])
            elif ev[0] == "stop_exit":
                runtime_metrics.observe_stop_exit_verified(ev[1], ev[2], ev[3])
    return outcome


def _run_route_budget(
    items: list[tuple[RouteKey, object]],
    *,
    tracker: RouteTracker,
    time_budget_sec: float,
    item_id_fn,
    worker_fn,
    pool: str = "normal",
) -> int:
    """按隔离池有界队列、路由并发上限、退避与耗时预算推进任务；返回本轮已启动处理的条目数。"""
    if not items:
        return 0
    deadline = tracker.now() + time_budget_sec
    pending = list(items)
    started = 0
    executor = tracker.executor_for(pool)

    if executor is None:
        for route, item in pending:
            if tracker.now() >= deadline:
                break
            iid = item_id_fn(item)
            if not tracker.try_acquire(route, item_id=iid):
                continue
            started += 1
            outcome = OUTCOME_NOOP
            try:
                with operation_deadline(tracker.policy.io_deadline_sec, clock=tracker.now):
                    outcome = normalize_route_outcome(worker_fn(route, item))
            except IoDeadlineExceeded:
                outcome = OUTCOME_TRANSPORT_FAILURE
                log.warning("路由 %s 同步任务达到总 I/O 截止时间 (pool=%s)", route, pool)
            finally:
                tracker.release(route, outcome=outcome, item_id=iid)
        return started

    in_flight: dict[Future, tuple[RouteKey, str]] = {}

    while pending or in_flight:
        now_t = tracker.now()
        # 仅在时间预算与隔离池有界队列允许范围内提交新任务；超时或池满后绝不阻塞其他隔离池。
        if now_t < deadline and pending:
            next_pending = []
            submitted_any = False
            queue_full = False
            for idx, (route, item) in enumerate(pending):
                if queue_full:
                    next_pending.extend(pending[idx:])
                    break
                iid = item_id_fn(item)
                fut, reason = tracker.submit(
                    pool,
                    route,
                    item_id=iid,
                    fn=lambda r=route, it=item: worker_fn(r, it),
                    now=now_t,
                )
                if fut is not None:
                    in_flight[fut] = (route, iid)
                    started += 1
                    submitted_any = True
                elif reason == "queue_full":
                    queue_full = True
                    next_pending.append((route, item))
                elif reason == "route_busy":
                    next_pending.append((route, item))
            pending = next_pending
            if not in_flight and not submitted_any:
                break

        if not in_flight:
            break
        remaining = deadline - tracker.now()
        if remaining <= 0:
            break
        done, _ = wait(in_flight.keys(), timeout=min(0.05, remaining), return_when=FIRST_COMPLETED)
        for fut in done:
            in_flight.pop(fut, None)
    return started


def _select_fair_tickets(
    engine: sa.Engine,
    *,
    lane: str,
    where_clause,
    tracker: RouteTracker,
    batch_limit: int,
) -> list[tuple[RouteKey, tuple[str, int]]]:
    with engine_db_lock(engine):
        with engine.connect() as conn:
            due_routes = [
                (ref, ns)
                for ref, ns in conn.execute(
                    sa.select(ex.control_ref, ex.namespace)
                    .distinct()
                    .select_from(dispatch_outbox.join(execution))
                    .where(~ex.superseded, out.action == "START", where_clause)
                ).all()
            ]
            ordered = tracker.order_routes(lane, due_routes)
            quotas = allocate_quotas(ordered, batch_limit)
            buckets: list[tuple[RouteKey, list[tuple[str, int]]]] = []
            for route, quota in quotas:
                cursor = tracker.next_item_cursor(lane, route)
                base_cond = sa.and_(
                    ~ex.superseded,
                    out.action == "START",
                    ex.control_ref == route[0],
                    ex.namespace == route[1],
                    where_clause,
                )
                rows = []
                if cursor is not None:
                    rows = list(
                        conn.execute(
                            sa.select(out.id, out.claim_epoch)
                            .join(execution)
                            .where(base_cond, out.id > cursor)
                            .order_by(out.id)
                            .limit(quota)
                        ).all()
                    )
                if len(rows) < quota:
                    seen = {r[0] for r in rows}
                    extra = conn.execute(
                        sa.select(out.id, out.claim_epoch)
                        .join(execution)
                        .where(base_cond)
                        .order_by(out.id)
                        .limit(quota)
                    ).all()
                    for item in extra:
                        if item[0] not in seen and len(rows) < quota:
                            rows.append(item)
                            seen.add(item[0])
                if rows:
                    tracker.update_item_cursor(
                        lane, route, rows[-1][0], wrapped=len(rows) < quota
                    )
                    buckets.append((route, [(r[0], r[1]) for r in rows]))
    return interleave_by_route(buckets)


def _recover_start_permit(engine, control, row, runtime_metrics):
    # 原持有者可能仍在运行。核对期间不持平台锁，结论只用于仍未被消费的同一代。
    try:
        exists = Control.has_creation(_bind(control, row, sending=False), row.snapshot, row.request_digest)
    except (Unavailable, IoDeadlineExceeded):
        return OUTCOME_TRANSPORT_FAILURE
    except Conflict:
        error = "identity_conflict"
    except Unconfirmed as exc:
        error = str(exc)
    else:
        error = None
    with engine_db_lock(engine), engine.begin() as conn:
        worker, start = lock_attempt(conn, row.execution_id)
        if (
            worker.superseded or start.claim_epoch != row.claim_epoch
            or not unused_start_permit(start, worker.control_run_id) or start.confirmation != row.confirmation
        ):
            return OUTCOME_NOOP
        if error:
            _write(conn, row, "UNKNOWN", {"reason": error})
            return OUTCOME_NOOP
        if exists:
            _write(conn, row, "UNKNOWN", {"reason": "creation_unconfirmed"})
        elif worker.desired_state == "STOP":
            # STOP 已阻止本代消费。只有同时查实没有控制记录或预留，才可撤销原代占用。
            cancel_unstarted(conn, worker, start)
            return OUTCOME_NOOP
        elif worker.desired_state == "RUN":
            ticket = Claim(start.id, start.claim_epoch + 1)
            conn.execute(dispatch_outbox.update().where(out.id == start.id).values(
                phase="CLAIMED", claim_epoch=ticket.epoch, lease_until=lease, confirmation=None,
            ))
        else:
            return OUTCOME_NOOP
    if exists:
        return _observe(engine, control, row, None, sending=False, runtime_metrics=runtime_metrics)
    # 不复用上次的路由、节点、业务库存、检查点或占用检查。
    return send(engine, control, ticket, runtime_metrics=runtime_metrics)


def _observe_ticket(
    engine: sa.Engine, control: Control, ticket: tuple[str, int], *, runtime_metrics=None
) -> str:
    with engine_db_lock(engine):
        with engine.connect() as conn:
            row = _intent(conn, Claim(*ticket))
            if row is None or row.phase not in ("SENDING", "UNKNOWN", "CONFIRMED") or _manual(row):
                return OUTCOME_NOOP
            # 候选列表和此处读快照之间可能已有并发进程完成结算。
            if row.control_status in TERMINAL and not conn.scalar(
                sa.select(sa.exists().where(resource_claim.c.crawl_run_id == row.crawl_run_id))
            ):
                return OUTCOME_NOOP
    if unused_start_permit(row, row.control_run_id):
        return _recover_start_permit(engine, control, row, runtime_metrics)
    return _observe(engine, control, row, None, sending=False, runtime_metrics=runtime_metrics)


def reconcile_stops(
    engine: sa.Engine,
    control: Control,
    *,
    startup: bool = False,
    tracker: RouteTracker | None = None,
    policy: DispatchPolicy | None = None,
    runtime_metrics=None,
) -> int:
    """独立高优停止追踪通道：不受存量对账与故障路由积压拖累。"""
    owned = tracker is None
    active_policy = policy or (tracker.policy if tracker else DispatchPolicy())
    rt = tracker or RouteTracker(active_policy)
    try:
        manual_open = open_manual_review_clause(ex.id, ex.owner_epoch)
        stop_out = dispatch_outbox.alias("stop_out")
        unconfirmed_stop = sa.exists(
            sa.select(1).where(
                stop_out.c.execution_id == ex.id,
                stop_out.c.action == "STOP",
                stop_out.c.phase != "CONFIRMED",
            )
        )
        where_clause = sa.and_(
            ex.desired_state == "STOP",
            out.phase.in_(("SENDING", "UNKNOWN", "CONFIRMED")),
            ~manual_open,
            sa.or_(
                ex.control_status.is_(None),
                ex.control_status.not_in(TERMINAL),
                unconfirmed_stop,
            ),
        )
        if not startup:
            where_clause = sa.and_(where_clause, out.retry_at <= now)
        items = _select_fair_tickets(
            engine,
            lane="stop",
            where_clause=where_clause,
            tracker=rt,
            batch_limit=active_policy.stop_batch_limit,
        )
        return _run_route_budget(
            items,
            tracker=rt,
            time_budget_sec=active_policy.stop_time_budget_sec,
            item_id_fn=lambda ticket: f"stop:{ticket[0]}",
            worker_fn=lambda _route, ticket: _observe_ticket(
                engine, control, ticket, runtime_metrics=runtime_metrics
            ),
            pool="stop",
        )
    finally:
        if owned:
            rt.close(wait=True)


def dispatch_starts(
    engine: sa.Engine,
    control: Control,
    *,
    tracker: RouteTracker | None = None,
    policy: DispatchPolicy | None = None,
    runtime_metrics=None,
) -> int:
    """按路由公平轮转并受预算保护的 START 派发通道；失联路由退避期间不占用启动配额。"""
    owned = tracker is None
    active_policy = policy or (tracker.policy if tracker else DispatchPolicy())
    rt = tracker or RouteTracker(active_policy)
    try:
        due_start = sa.and_(
            ex.desired_state == "RUN",
            sa.or_(
                sa.and_(out.phase == "PENDING", out.retry_at <= now),
                sa.and_(out.phase == "CLAIMED", out.lease_until <= now),
            ),
        )
        with engine_db_lock(engine):
            with engine.connect() as conn:
                due_routes = [
                    (ref, ns)
                    for ref, ns in conn.execute(
                        sa.select(ex.control_ref, ex.namespace)
                        .distinct()
                        .select_from(dispatch_outbox.join(execution))
                        .where(~ex.superseded, out.action == "START", due_start)
                    ).all()
                ]
        ordered = rt.order_routes("start", due_routes)
        quotas = allocate_quotas(ordered, active_policy.start_batch_limit)
        # 按路由配额生成交错槽位，待拿到路由并发名额后再短事务 claim，避免未派出条目提前占住 30s 租约。
        buckets: list[tuple[RouteKey, list[tuple[RouteKey, int]]]] = [
            (route, [(route, slot) for slot in range(quota)]) for route, quota in quotas
        ]
        items = interleave_by_route(buckets)

        def _claim_and_send(route: RouteKey, _slot_item: tuple[RouteKey, int]) -> str:
            ticket = claim(engine, route=route)
            if ticket is None:
                return OUTCOME_NOOP
            return send(engine, control, ticket, runtime_metrics=runtime_metrics)

        return _run_route_budget(
            items,
            tracker=rt,
            time_budget_sec=active_policy.start_time_budget_sec,
            item_id_fn=lambda slot_item: f"start:{id(items)}:{slot_item[0][0]}:{slot_item[0][1]}:{slot_item[1]}",
            worker_fn=_claim_and_send,
        )
    finally:
        if owned:
            rt.close(wait=True)


def reconcile(
    engine: sa.Engine,
    control: Control,
    *,
    startup: bool,
    tracker: RouteTracker | None = None,
    policy: DispatchPolicy | None = None,
    runtime_metrics=None,
) -> int:
    """以原 START 身份有限批、公平轮转核对未决执行；绝不因积压或退避释放未知占用。"""
    owned = tracker is None
    active_policy = policy or (tracker.policy if tracker else DispatchPolicy())
    rt = tracker or RouteTracker(active_policy)
    try:
        held = sa.exists(sa.select(1).where(resource_claim.c.crawl_run_id == ex.crawl_run_id))
        manual_open = open_manual_review_clause(ex.id, ex.owner_epoch)
        confirmed = sa.and_(out.phase == "CONFIRMED", held, ~manual_open)
        pending = sa.or_(out.phase.in_(("SENDING", "UNKNOWN")), confirmed)
        if not startup:
            pending = sa.and_(pending, out.retry_at <= now)
        items = _select_fair_tickets(
            engine,
            lane="reconcile",
            where_clause=pending,
            tracker=rt,
            batch_limit=active_policy.reconcile_batch_limit,
        )
        return _run_route_budget(
            items,
            tracker=rt,
            time_budget_sec=active_policy.reconcile_time_budget_sec,
            item_id_fn=lambda ticket: f"obs:{ticket[0]}",
            worker_fn=lambda _route, ticket: _observe_ticket(
                engine, control, ticket, runtime_metrics=runtime_metrics
            ),
        )
    finally:
        if owned:
            rt.close(wait=True)


def cycle(
    engine: sa.Engine,
    control: Control,
    *,
    startup: bool,
    tracker: RouteTracker | None = None,
    policy: DispatchPolicy | None = None,
    run_scheduler: bool = True,
    runtime_metrics=None,
):
    from strider_console.dispatcher.cooperation import finalize_groups

    owned = tracker is None
    active_policy = policy or (tracker.policy if tracker else DispatchPolicy())
    rt = tracker or RouteTracker(active_policy)
    try:
        # 1. 高优停止追踪与新 START 派发先获得独立工作预算，避免被大存量或失联路由拖慢。
        reconcile_stops(
            engine,
            control,
            startup=startup,
            tracker=rt,
            policy=active_policy,
            runtime_metrics=runtime_metrics,
        )
        if run_scheduler:
            from strider_console.scheduler.pending import promote

            with engine_db_lock(engine):
                promote(engine)
                tick(engine, runtime_metrics=runtime_metrics)
        dispatch_starts(
            engine,
            control,
            tracker=rt,
            policy=active_policy,
            runtime_metrics=runtime_metrics,
        )
        # 2. 有界公平对账与协作组结算，均受路由并发上限、退避与耗时预算约束。
        reconcile(
            engine,
            control,
            startup=startup,
            tracker=rt,
            policy=active_policy,
            runtime_metrics=runtime_metrics,
        )
        finalize_groups(engine, control, tracker=rt, policy=active_policy)
    finally:
        if owned:
            rt.close(wait=True)

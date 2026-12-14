"""仅执行只读外部核对；运行、占用、操作结果和 START 在同一平台事务中落库。"""

from collections import Counter
from uuid import uuid4

import sqlalchemy as sa
from redis import RedisError

from strider_console.adapters.strider.dispatch import Conflict, Unavailable, Unconfirmed
from strider_console.adapters.strider.evidence import settlement
from strider_console.manifest import valid_recovery_plan, valid_targets
from strider_console.models import (
    crawl_run,
    deployment,
    execution,
    job,
    run_event,
    run_operation,
    trigger_record,
)
from strider_console.services import access, resources
from strider_console.services.commits import valid_commit
from strider_console.services.delivery import delivery_summaries
from strider_console.services.settlement import UnsupportedSettlement, resolve_settlement
from strider_console.services.snapshots import (
    effective,
    local_operations,
    persist_start,
    request_digest,
)
from strider_console.services.stops import lock_attempt
from strider_console.services.triggers import attach_claims, verified_entry


class Blocked(Exception):
    """可向操作者展示的拒绝原因。"""


def _previous(conn, control, snapshot, worker, start):
    service = control.bind(snapshot, sending=True)
    try:
        record = service.get_run(worker.control_run_id)
        current = control._checked(record, snapshot, start.request_digest, "lookup")
    except (RedisError, KeyError, ValueError, TypeError, Unconfirmed, Conflict) as exc:
        raise Blocked("previous_unverified") from exc
    finally:
        service.store.redis_client.close()
    obs = current["observation"]
    proof = obs["exit_proof"]
    event = run_event.c
    history = sa.select(event.payload).where(
        event.execution_id == worker.id, event.owner_epoch == worker.owner_epoch
    )
    archived = conn.scalars(history.where(event.source == "exit")).all()
    if (
        worker.control_status not in ("stopped", "failed")
        or current["status"] != worker.control_status
        or worker.owner_epoch != current["owner_epoch"]
        or obs["termination_unverified"]
        or obs["launch_pending"]
        or record.successor_run_id
        or not proof
        or proof["exit_code"] != worker.exit_code
        or archived != [{k: v for k, v in proof.items() if k != "observed_at"}]
    ):
        raise Blocked("previous_unverified")
    terminal = conn.scalar(
        history.where(event.source == "control")
        .order_by(event.observed_at.desc(), event.event_key.desc())
        .limit(1)
    )
    cursor = record.seed_cursor
    seed_count = (snapshot.get("recovery_plan") or {}).get("seed_count")
    if (
        type(cursor) is not int
        or cursor < 0
        or (seed_count is not None and cursor > seed_count)
        or type(record.seed_complete) is not bool
        or (record.seed_complete and seed_count is not None and cursor != seed_count)
        or not terminal
        or terminal.get("seeds") != obs.get("seeds")
        or terminal["identity"] != obs["identity"]
    ):
        raise Blocked("seed_unknown")
    if snapshot["recovery_mode"] == "consume_only" and not record.seed_complete:
        raise Blocked("seed_incomplete")
    return cursor


def _business(conn, route, snapshot, *, fresh=False, cursor=0):
    facts = settlement(route, snapshot, admission=True)
    check = facts["check"]
    sink_targets = snapshot["deployment"].get("sink_targets")
    if (
        not check
        or check["gaps"]
        or not valid_targets(sink_targets)
        or check["inputs"].keys() != sink_targets.keys()
    ):
        raise Blocked("target_unverified")
    run = snapshot["runtime_run_id"]
    keys = None
    for sink, table in sink_targets.items():
        target = check["inputs"][sink]
        if (
            target.get("error")
            or target["receipts"] is None
            or target["commits"] is None
        ):
            raise Blocked("target_unverified")
        if fresh and (target["receipts"] or target["commits"]):
            raise Blocked("target_occupied")
        reserved = Counter()
        for commit in target["commits"]:
            if not valid_commit(commit, run, sink, table):
                raise Blocked("target_unverified")
            reserved[commit["request_id"], commit["fencing_token"]] += commit[
                "receipt_reserved_count"
            ]
        if reserved != target["receipts"]:
            raise Blocked("target_unverified")
        sink_keys = {req_id for req_id, _ in target["receipts"]}
        if keys is not None and keys != sink_keys:
            raise Blocked("target_unverified")
        keys = sink_keys
    keys = keys or set()
    if not fresh:
        for summary in delivery_summaries(conn, snapshot, check, persist=False):
            if set(summary["coverage"]["gaps"]) - {"no_evidence"}:
                raise Blocked("target_unverified")
    if snapshot["spider_kind"] == "AirSpider" and fresh:
        return []
    inventory = facts["inventory"]
    if (
        not inventory
        or inventory["task_dispatch"] != "NOT_APPLICABLE"
        or set(facts["gaps"]) - {"queue.ready", "queue.delayed"}
    ):
        raise Blocked("settlement_unverified")
    queue = inventory["queue"]
    pending = set(queue["pending_keys"])
    completed = set(queue["completed_keys"])
    evictions = queue.get("tombstone_evictions", 0)
    if (
        fresh
        and (pending or completed or inventory["outbox"]["succeeded"])
        or len(pending) != queue["ready"] + queue["delayed"]
        or completed - keys
        or pending & completed
    ):
        raise Blocked("queue_unverified")
    if fresh:
        return
    # 旧备份或无持久化重启会丢失已完成/待消费记录；恢复前必须确认已提交请求与已投种进度未回退。
    if not evictions and (keys - (completed | pending)):
        raise Blocked("queue_unverified")
    if (
        snapshot["recovery_mode"] in ("consume_only", "checkpoint")
        and cursor > 0
        and not evictions
        and len(completed | pending) < cursor
    ):
        raise Blocked("queue_unverified")
    mode = snapshot["recovery_mode"]
    repeatable = keys & pending if mode == "consume_only" else keys
    return {"prior_keys": sorted(keys), "repeatable_keys": sorted(repeatable)}


def _recover(conn, control, run, worker, start, entry):
    # 发送前取消或明确未创建：占用沿用最近代次，控制层仍须向上次实际退出者交接。
    previous = worker
    if worker.exit_status == "NOT_STARTED":
        previous, start = lock_attempt(conn, worker.recovery["previous_execution_id"])
        if (
            previous.crawl_run_id != run.id
            or previous.exit_status != "VERIFIED"
            or previous.control_run_id != worker.recovery["previous_control_run_id"]
            or start.phase != "CONFIRMED"
            or previous.evidence_status == "CONFLICT"
        ):
            raise Blocked("previous_unverified")
    snapshot = effective(run.snapshot, previous.id, previous.control_run_id, previous.recovery)
    if request_digest(snapshot) != start.request_digest:
        raise Blocked("previous_unverified")
    mode = snapshot["recovery_mode"]
    plan = snapshot.get("recovery_plan")
    if mode not in entry.recovery_modes or not valid_recovery_plan(plan) or plan["mode"] != mode:
        raise Blocked("unsupported_recovery")
    cursor = _previous(conn, control, snapshot, previous, start)
    try:
        generations = resources.inherit(conn, worker, snapshot)
    except resources.NotReady as exc:
        raise Blocked("resource_changed") from exc
    prior = _business(conn, control.routes[snapshot["deployment"]["id"]], snapshot, cursor=cursor)
    recovery = {
        "previous_control_run_id": previous.control_run_id,
        "previous_execution_id": previous.id,
        "resume_from": cursor if mode == "checkpoint" else 0,
        **prior,
    }
    conn.execute(
        execution.update()
        .where(execution.c.id == worker.id)
        .values(superseded=True, alert_due_at=None)
    )
    conn.execute(
        crawl_run.update()
        .where(crawl_run.c.id == worker.crawl_run_id)
        .values(acceptance_status="PENDING")
    )
    return effective(snapshot, "exec_" + uuid4().hex, "run_" + uuid4().hex, recovery), generations


def check_send(conn, control, worker, snapshot):
    """受理后可能经历配额等待或后台重启，不能拿上次的读数代替发送前核对。"""
    if not resources.owns_claims(conn, worker, snapshot):
        raise Blocked("resource_changed")
    route = control.routes[snapshot["deployment"]["id"]]
    if not worker.recovery:
        _business(conn, route, snapshot, fresh=True)
        return
    previous, start = lock_attempt(conn, worker.recovery["previous_execution_id"])
    base = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == worker.crawl_run_id))
    source = effective(base, previous.id, previous.control_run_id, previous.recovery)
    cursor = _previous(conn, control, source, previous, start)
    evidence = _business(conn, route, source, cursor=cursor)
    if any(worker.recovery[k] != v for k, v in evidence.items()):
        raise Blocked("target_unverified")


def _rerun(conn, control, run, operation, target, entry):
    runtime_id = "run_" + uuid4().hex
    snapshot = run.snapshot.copy()
    snapshot.pop("schedule", None)
    keys = resources.resource_keys(
        snapshot["job_id"],
        entry.name,
        entry.connections,
        target.bindings,
        target.readiness,
        runtime_id,
        kind=entry.kind,
        resource_policy=entry.resource_policy,
        parameters=snapshot["parameters"],
    )
    generations = resources.reserve(conn, snapshot["job_id"], keys)
    snapshot.update(
        parent_run_id=run.id,
        trigger_id="tr_" + uuid4().hex,
        crawl_run_id="cr_" + uuid4().hex,
        runtime_run_id=runtime_id,
        control_run_id=runtime_id,
        execution_id="exec_" + uuid4().hex,
        resource_keys=keys,
    )
    _business(conn, control.routes[target.id], snapshot, fresh=True)
    response = {
        "decision": "ACCEPTED",
        "source": "rerun",
        "parent_run_id": run.id,
        "project_id": run.project_id,
        "environment": run.environment,
        "job_id": snapshot["job_id"],
        "crawl_run_id": snapshot["crawl_run_id"],
        "trigger_id": snapshot["trigger_id"],
    }
    conn.execute(
        trigger_record.insert().values(
            id=response["trigger_id"],
            job_id=snapshot["job_id"],
            trigger_key="rerun:" + operation.id,
            source="rerun",
            caller=operation.account_id,
            decision="ACCEPTED",
            request_digest=operation.request_key,
            response=response,
        )
    )
    return snapshot, generations


def _decide(conn, control, run, operation):
    conn.scalar(sa.select(job.c.id).where(job.c.id == run.snapshot["job_id"]).with_for_update())
    worker, start = lock_attempt(conn, operation.execution_id)
    if worker.superseded or worker.crawl_run_id != run.id:
        raise Blocked("stale_execution")
    snapshot = effective(run.snapshot, worker.id, worker.control_run_id, worker.recovery)
    dep = snapshot["deployment"]
    if (
        snapshot.get("spider_kind") not in ("Spider", "AirSpider")
        or "recovery" not in local_operations(snapshot)
        or not dep.get("identity")
        or worker.control_run_id != snapshot["control_run_id"]
        or worker.id != snapshot["execution_id"]
        or worker.namespace != dep["namespace"]
        or worker.control_ref != dep["control_ref"]
        or run.runtime_run_id != snapshot["runtime_run_id"]
        or run.id != snapshot["crawl_run_id"]
        or run.trigger_id != snapshot["trigger_id"]
        or request_digest(snapshot) != start.request_digest
    ):
        raise Blocked("unsupported_release")
    cancelled = (
        operation.kind == "recover"
        and worker.recovery
        and worker.exit_status == "NOT_STARTED"
        and start.phase in ("CANCELLED", "REJECTED")
    )
    if not cancelled and (
        start.phase != "CONFIRMED"
        or worker.exit_status != "VERIFIED"
        or worker.evidence_status == "CONFLICT"
    ):
        raise Blocked("exit_unverified")
    target = conn.execute(sa.select(deployment).where(deployment.c.id == dep["id"])).one()
    entry = verified_entry(conn, target, snapshot["entry"])
    try:
        resolve_settlement(entry, target.bindings, target.readiness, snapshot["acceptance_rules"])
    except UnsupportedSettlement as exc:
        raise Blocked(exc.reason) from exc
    if (
        target.release_id != snapshot["release"]["id"]
        or resources.resource_keys(
            snapshot["job_id"],
            entry.name,
            entry.connections,
            target.bindings,
            target.readiness,
            run.runtime_run_id,
            kind=entry.kind,
            resource_policy=entry.resource_policy,
            parameters=snapshot["parameters"],
        )
        != snapshot["resource_keys"]
    ):
        raise Blocked("resource_changed")
    if operation.kind == "recover":
        new, generations = _recover(conn, control, run, worker, start, entry)
        attempt = worker.attempt + 1
    else:
        control.bind(snapshot, sending=True).store.redis_client.close()
        new, generations = _rerun(conn, control, run, operation, target, entry)
        attempt = 1
    persist_start(conn, new, "start_" + uuid4().hex, attempt=attempt)
    attach_claims(conn, new["crawl_run_id"], new["execution_id"], generations, attempt)
    return {
        key: new[key]
        for key in (
            "trigger_id",
            "crawl_run_id",
            "runtime_run_id",
            "execution_id",
            "control_run_id",
        )
    }


def process_recovery(engine, control):
    with engine.execution_options(isolation_level="READ COMMITTED").begin() as conn:
        process_pending(conn, control)


def process_pending(conn, control):
    op = run_operation.c
    candidate = conn.execute(
        sa.select(run_operation)
        .where(op.state == "PENDING", op.kind.in_(("recover", "rerun")))
        .order_by(op.created_at, op.id)
        .limit(1)
    ).first()
    if not candidate:
        return
    run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == candidate.crawl_run_id)).one()
    # 注销按会话 → 外键置空操作行加锁。授权也必须先锁会话，再确认仍可领取。
    denied = None
    try:
        actor = access.Session(candidate.account_id, candidate.session_ref)
        grant = access.authorize(
            conn, actor, "run." + candidate.kind, run.project_id, run.environment, run.id
        )
    except access.Denied as exc:
        denied = exc
    row = conn.execute(
        sa.select(run_operation)
        .where(op.id == candidate.id, op.state == "PENDING")
        .with_for_update(skip_locked=True)
    ).first()
    if not row:
        return
    update = run_operation.update().where(op.id == row.id).values(session_ref=None)
    if denied:
        access.audit(conn, decision="DENY", reason=denied.reason, result="rejected", **denied.event)
        conn.execute(update.values(state="REJECTED", reason=denied.reason))
        return
    if row != candidate:
        grant.record(conn, "rejected", reason="operation_changed")
        conn.execute(update.values(state="REJECTED", reason="operation_changed"))
        return
    try:
        with conn.begin_nested():
            result = _decide(conn, control, run, row)
    except Blocked as exc:
        reason = str(exc)
    except resources.Busy:
        reason = "resource_busy"
    except (resources.NotReady, Unavailable):
        reason = "deployment_not_ready"
    else:
        grant.record(conn, "accepted", trigger_id=result["trigger_id"])
        conn.execute(update.values(state="ACCEPTED", response=result))
        return
    access.audit(
        conn,
        grant.action,
        row.account_id,
        project_id=run.project_id,
        environment=run.environment,
        role=grant.role,
        object_id=run.id,
        reason=reason,
        decision="DENY",
        result="rejected",
    )
    conn.execute(update.values(state="REJECTED", reason=reason))

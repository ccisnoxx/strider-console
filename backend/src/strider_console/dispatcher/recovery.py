"""仅执行只读外部核对；外部控制端/业务存储读取不持有平台行锁，运行、占用、操作结果和 START 在短事务中原子提交。"""

from collections import Counter
from functools import partial
import json
import time
from uuid import uuid4

import sqlalchemy as sa
from redis import RedisError

from strider_console.adapters.strider.admission import AdmissionProof
from strider_console.adapters.strider.dispatch import Conflict, Unavailable, Unconfirmed, frozen_cooperation
from strider_console.adapters.strider.evidence import settlement
from strider_console.dispatcher.isolation import DispatchPolicy, IoDeadlineExceeded, engine_db_lock
from strider_console.io_deadline import operation_deadline, remaining_io_timeout
from strider_console.manifest import supports_seed_plan, uses_nodes, valid_recovery_plan, valid_targets
from strider_console.models import (
    crawl_run,
    deployment,
    execution,
    job,
    run_event,
    run_operation,
    trigger_record,
)
from strider_console.profiles import get_profile
from strider_console.services import access, nodes, resources
from strider_console.services.commits import valid_commit
from strider_console.services.delivery import delivery_summaries
from strider_console.services.publications import node_namespace
from strider_console.services.run_directives import new_control_run_id
from strider_console.services.settlement import (
    UnsupportedSettlement,
    check_recovery_settlement,
    uses_native_spider_inventory,
    verify_snapshot_settlement,
)
from strider_console.services.snapshots import (
    cooperation_plan,
    effective,
    freeze_group,
    member_snapshot,
    persist_start,
    request_digest,
    supports_operation,
)
from strider_console.services.stops import lock_attempt, lock_intent, lock_members
from strider_console.services.task_facts import fresh_source
from strider_console.services.triggers import attach_claims, verified_entry


def _business_keys(keys) -> list[str]:
    return sorted(k for k in (keys or ()) if json.loads(k)[0] != "node")


def _lock_target_attempt(conn, run, execution_id: str):
    """按全局规范锁序锁定运行成员（协作组先按 id 升序锁全部 execution，再锁 START 意图）。"""
    if "members" in run.snapshot:
        members = lock_members(conn, run.id)
        worker = next((m for m in members if m.id == execution_id), None)
        if worker is None:
            raise Blocked("stale_execution")
        start = lock_intent(conn, worker.id, "START")
        return worker, start, members
    worker, start = lock_attempt(conn, execution_id)
    return worker, start, [worker]


def _verify_exit_for_recovery(conn, run, worker, start, members, kind: str) -> None:
    if "members" in run.snapshot:
        if any(
            m.exit_status not in ("VERIFIED", "NOT_STARTED") or m.evidence_status == "CONFLICT"
            for m in members
        ):
            raise Blocked("exit_unverified")
        for m in members:
            if m.exit_status == "VERIFIED":
                m_start = start if m.id == worker.id else lock_intent(conn, m.id, "START")
                if m_start.phase != "CONFIRMED":
                    raise Blocked("exit_unverified")
        return
    cancelled = (
        kind == "recover"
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


class Blocked(Exception):
    """外层原因保持兼容，具体证据只取框架约定的枚举。"""

    def __init__(self, reason, *, evidence_reason=None):
        super().__init__(reason)
        self.evidence_reason = evidence_reason


def _read_previous_control(
    control, snapshot, control_run_id, start_digest, *, raise_transport: bool = False
):
    """在平台事务外只读查询前序执行的控制端记录并校验身份摘要。"""
    service = control.bind(snapshot, sending=True)
    try:
        record = service.get_run(control_run_id)
        current = control._checked(record, snapshot, start_digest, "lookup")
    except RedisError as exc:
        if raise_transport:
            raise Unavailable("control_unavailable") from exc
        raise Blocked("previous_unverified") from exc
    except (KeyError, ValueError, TypeError, Unconfirmed, Conflict) as exc:
        raise Blocked("previous_unverified") from exc
    finally:
        service.store.redis_client.close()
    return record, current


def _validate_previous_control(conn, snapshot, worker, record, current):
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
    plan = snapshot.get("recovery_plan")
    if not valid_recovery_plan(plan) or plan["mode"] != snapshot["recovery_mode"]:
        raise Blocked("seed_unknown")
    seed_count = plan["seed_count"]
    if (
        type(cursor) is not int
        or cursor < 0
        or cursor > seed_count
        or type(record.seed_complete) is not bool
        or (record.seed_complete and cursor != seed_count)
        or not terminal
        or obs.get("seeds") != {"cursor": cursor, "complete": record.seed_complete}
        or terminal.get("seeds") != obs["seeds"]
        or terminal["identity"] != obs["identity"]
    ):
        raise Blocked("seed_unknown")
    if snapshot["recovery_mode"] == "consume_only" and not record.seed_complete:
        raise Blocked("seed_incomplete")
    return cursor


def _previous(conn, control, snapshot, worker, start):
    record, current = _read_previous_control(
        control, snapshot, worker.control_run_id, start.request_digest
    )
    return _validate_previous_control(conn, snapshot, worker, record, current), record


def _with_prefix(read, record):
    # 只使用前序控制记录已确认的投种身份。未确认的最后一项不能靠队列总数补齐。
    from strider.exact_view import SeedPrefix

    if record is None:
        return read
    if not record.seed_generation or record.seed_verified < record.seed_cursor:
        raise Blocked("seed_unknown")
    if not record.seed_dataset:
        if record.seed_verified or record.seed_intent or record.seed_complete:
            raise Blocked("seed_unknown")
        return read
    prefix = SeedPrefix(record.seed_generation, record.seed_dataset, record.seed_verified)
    return partial(read, seed_prefix=prefix, seed_intent=record.seed_intent)


def _fetch_business_facts(route, snapshot, *, seed_prefix=None, seed_intent=None, prepared_plan=None, send_stack=None):
    """在平台事务外只读采集业务 Redis 与业务 MySQL 结算事实。"""
    options = {"seed_prefix": seed_prefix, "seed_intent": seed_intent} if seed_prefix else {}
    if prepared_plan is not None:
        options["prepared_plan"] = prepared_plan
    if send_stack is not None:
        options["send_stack"] = send_stack
    facts = settlement(route, snapshot, admission=True, **options)
    if "exact_unavailable" in facts.get("gaps", ()):
        if facts.get("reason") in ("unavailable", "deadline", "cannot_open_snapshot", "inconsistent_or_unavailable",
                                   "connection_changed", "deadline_after_exec", "queue_unavailable"):
            raise Unavailable("business_unavailable")
        reason = facts.get("reason")
        if reason == "settlement_unverified":
            raise Blocked(reason)
        detail = reason if reason in (
            "different_sink_requests", "completed_without_commit", "missing_receipts",
            "output_pending", "output_mismatch", "incomplete_index", "evicted_or_missing_baseline",
            "orphan_receipt", "request_not_in_queue", "missing_queue_governance", "expired_tombstone",
        ) else None
        raise Blocked("target_unverified", evidence_reason=detail)
    check = facts.get("check") or {}
    tasks = check.get("tasks") or {}
    if (
        "queue_unavailable" in facts.get("gaps", ())
        or "storage_unavailable" in check.get("gaps", ())
        or any(t.get("error") == "unavailable" for t in check.get("inputs", {}).values() if isinstance(t, dict))
        or tasks.get("missing") == "unavailable"
        or any((tasks.get(key) or {}).get("missing") == "unavailable"
               for key in ("stock", "settlement", "dispatch"))
    ):
        raise Unavailable("business_unavailable")
    return facts


def _operation_facts(read, route, snapshot):
    """仅工单的无锁、只读阶段允许一次退避复查。START 使用自身的 Outbox 重试。"""
    policy = DispatchPolicy.from_env()
    with operation_deadline(policy.maintenance_io_deadline_sec):
        try:
            return read(route, snapshot)
        except Unavailable:
            delay = min(policy.route_backoff_base_sec, policy.route_backoff_max_sec)
            if remaining_io_timeout(policy.maintenance_io_deadline_sec) <= delay:
                raise
            time.sleep(delay)
            remaining_io_timeout(policy.maintenance_io_deadline_sec)
            return read(route, snapshot)


def _verified_requests(target, run, sink, table, fresh, *, version):
    """只接受同一快照中的全量核对，不把已归档摘要或游标末页当作本次全量。"""
    if not isinstance(target, dict) or target.get("error") or target.get("incremental"):
        raise Blocked("target_unverified")
    receipts, rows = target.get("receipts"), target.get("commits")
    if not isinstance(receipts, Counter) or not isinstance(rows, list):
        raise Blocked("target_unverified")
    if "seal" in target:
        seal = target["seal"]
        if (
            not isinstance(seal, dict) or seal.get("has_more") is not False
            or seal.get("budget_exhausted") or seal.get("receipts_pending")
            or type(seal.get("source_count")) is not int or seal["source_count"] != len(rows)
        ):
            raise Blocked("target_unverified")
    if fresh and (receipts or rows):
        raise Blocked("target_occupied")
    reserved = Counter()
    seen = set()
    first_ids = set()
    for row in rows:
        if not valid_commit(row, run, sink, table, version=version) or row["commit_id"] in seen:
            raise Blocked("target_unverified")
        if version == "2":
            if row["first_receipt_id"] in first_ids:
                raise Blocked("target_unverified")
            first_ids.add(row["first_receipt_id"])
        seen.add(row["commit_id"])
        reserved[row["request_id"], row["fencing_token"]] += row["receipt_reserved_count"]
    if (
        any(type(n) is not int or n <= 0 for n in receipts.values())
        or reserved != receipts
    ):
        raise Blocked("target_unverified")
    return {request for request, _ in reserved}


def _validate_exact(conn, snapshot, facts, proof, *, fresh, cursor):
    targets = snapshot["deployment"].get("sink_targets")
    if (not valid_targets(targets) or proof.targets != targets or proof.run != snapshot["runtime_run_id"]
            or not proof.seal or not proof.close.alive):
        raise Blocked("target_unverified")
    if fresh and proof.counts["commit"]:
        raise Blocked("target_occupied")
    if not fresh and not proof.covers_archive(conn, snapshot["crawl_run_id"]):
        raise Blocked("target_unverified")
    kind = snapshot["spider_kind"]
    if kind == "AirSpider" and fresh and not facts["gaps"]:
        return []
    inv = facts.get("inventory")
    if not inv or set(facts["gaps"]) - {"queue.ready", "queue.delayed"}:
        raise Blocked("settlement_unverified")
    if kind in ("TaskSpider", "BatchSpider"):
        tasks = facts["check"]["tasks"]
        if (not fresh or not fresh_source(kind, tasks)
                or inv.get("task_dispatch") != tasks["dispatch"]["counts"]):
            raise Blocked("settlement_unverified")
    elif inv.get("task_dispatch") != "NOT_APPLICABLE":
        raise Blocked("settlement_unverified")
    queue, outbox = inv["queue"], inv["outbox"]
    total = sum(proof.counts[k] for k in ("ready", "delayed", "completed"))
    if (any(queue[k] != proof.counts[k] for k in ("ready", "delayed", "completed"))
            or type(outbox.get("succeeded")) is not int or outbox["succeeded"] < 0):
        raise Blocked("queue_unverified")
    if fresh:
        if total or outbox["succeeded"] or proof.evictions is not None:
            raise Blocked("queue_unverified")
        if uses_native_spider_inventory(snapshot) and inv.get("before_first_claim") is not True:
            raise Blocked("queue_unverified")
        return
    # 未领取过的前缀只可由控制记录与原生 seed proof 共同证明。
    if (proof.evictions != 0 and not (proof.counts["seed"] and proof.counts["seed"] == total)
            or snapshot["recovery_mode"] in ("checkpoint", "consume_only") and total < cursor):
        raise Blocked("queue_unverified")
    return {"prior_key_count": proof.request_count, "exact_seal": proof.seal}


def _validate_business_facts(conn, snapshot, facts, *, fresh=False, cursor=0):
    adapter = verify_snapshot_settlement(snapshot)
    if isinstance(facts, dict) and facts.get("reason") == "settlement_unverified":
        raise Blocked("settlement_unverified")
    check = facts.get("check") if isinstance(facts, dict) else None
    if (
        not isinstance(check, dict) or check.get("gaps") != [] or check.get("failures")
        or not isinstance(facts.get("gaps"), list)
    ):
        raise Blocked("target_unverified")
    if adapter is None or (adapter.requires_mysql and adapter.version != "2"):
        raise Blocked("unsupported_settlement")
    if not adapter.requires_mysql and not adapter.requires_redis:
        if not fresh:
            raise Blocked("unsupported_recovery")
        if facts["gaps"]:
            raise Blocked("target_unverified")
        return []
    sink_targets = snapshot["deployment"].get("sink_targets")
    proof = facts.get("exact")
    if isinstance(proof, AdmissionProof):
        try:
            result = _validate_exact(conn, snapshot, facts, proof, fresh=fresh, cursor=cursor)
            proof.remaining()
            return result
        except IoDeadlineExceeded as exc:
            raise Blocked("target_unverified") from exc
        finally:
            proof.close()
    if (
        not valid_targets(sink_targets)
        or not isinstance(check.get("inputs"), dict)
        or check["inputs"].keys() != sink_targets.keys()
    ):
        raise Blocked("target_unverified")
    run = snapshot["runtime_run_id"]
    keys = None
    for sink, table in sink_targets.items():
        sink_keys = _verified_requests(check["inputs"][sink], run, sink, table, fresh, version=adapter.version)
        if keys is not None and keys != sink_keys:
            raise Blocked("target_unverified")
        keys = sink_keys
    keys = keys or set()
    if not fresh:
        for summary in delivery_summaries(conn, snapshot, check, persist=False):
            if set(summary["coverage"]["gaps"]) - {"no_evidence"}:
                raise Blocked("target_unverified")
    if snapshot["spider_kind"] == "AirSpider" and fresh:
        if facts["gaps"]:
            raise Blocked("settlement_unverified")
        return []
    inventory = facts.get("inventory")
    if not isinstance(inventory, dict) or set(facts["gaps"]) - {"queue.ready", "queue.delayed"}:
        raise Blocked("settlement_unverified")
    kind = snapshot["spider_kind"]
    if kind in ("TaskSpider", "BatchSpider"):
        tasks = check.get("tasks")
        if (
            not fresh or not fresh_source(kind, tasks)
            or inventory.get("task_dispatch") != tasks["dispatch"]["counts"]
        ):
            raise Blocked("settlement_unverified")
    elif inventory.get("task_dispatch") != "NOT_APPLICABLE":
        raise Blocked("settlement_unverified")
    queue = inventory.get("queue")
    outbox = inventory.get("outbox")
    # 原生普通队列在第一次领取前尚无计数。只有全新准入可使用此事实。
    new_queue = fresh and uses_native_spider_inventory(snapshot)
    # 仅有摘要、缺失一组明细或发生过墓碑淘汰时，不能证明精确覆盖。
    if (
        not isinstance(queue, dict)
        or not isinstance(outbox, dict)
        or type(outbox.get("succeeded")) is not int or outbox["succeeded"] < 0
        or not isinstance(queue.get("pending_keys"), list)
        or not isinstance(queue.get("completed_keys"), list)
        or any(not isinstance(k, str) or not k for field in ("pending_keys", "completed_keys")
               for k in queue[field])
        or any(
            type(queue.get(k)) is not int or queue[k] < 0
            for k in ("ready", "delayed", "completed")
        )
    ):
        raise Blocked("queue_unverified")
    if new_queue:
        if inventory.get("before_first_claim") is not True or "tombstone_evictions" in queue:
            raise Blocked("queue_unverified")
    elif type(queue.get("tombstone_evictions")) is not int or queue["tombstone_evictions"] != 0:
        raise Blocked("queue_unverified")
    pending = set(queue["pending_keys"])
    completed = set(queue["completed_keys"])
    if (
        (fresh and (pending or completed or outbox["succeeded"]))
        or len(pending) != len(queue["pending_keys"])
        or len(completed) != len(queue["completed_keys"])
        or len(pending) != queue["ready"] + queue["delayed"]
        or len(completed) != queue["completed"]
        or not completed.issubset(keys)
        or not pending.isdisjoint(completed)
    ):
        raise Blocked("queue_unverified")
    if fresh:
        return
    # 旧备份或无持久化重启会丢失已完成/待消费记录；恢复前必须确认已提交请求与已投种进度未回退。
    if any(key not in completed and key not in pending for key in keys):
        raise Blocked("queue_unverified")
    if (
        snapshot["recovery_mode"] in ("consume_only", "checkpoint")
        and cursor > 0
        and len(completed) + len(pending) < cursor
    ):
        raise Blocked("queue_unverified")
    mode = snapshot["recovery_mode"]
    repeatable = keys & pending if mode == "consume_only" else keys
    return {"prior_keys": sorted(keys), "repeatable_keys": sorted(repeatable)}


def _business(conn, route, snapshot, *, fresh=False, cursor=0, previous=None):
    facts = _with_prefix(_fetch_business_facts, previous)(route, snapshot)
    return _validate_business_facts(conn, snapshot, facts, fresh=fresh, cursor=cursor)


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
    cursor, record = _previous(conn, control, source, previous, start)
    evidence = _business(conn, route, source, cursor=cursor, previous=record)
    if any(worker.recovery.get(k) != v for k, v in evidence.items()):
        raise Blocked("target_unverified")


def _check_seed_binding(snapshot, target, entry):
    """禁止历史残缺计划重新启动，禁止同一快照静默更换数量或降级成单成员。"""
    if entry.is_script:
        return
    dep = snapshot["deployment"]
    if "cooperation" in snapshot or "recovery_plan" in snapshot:
        if (
            uses_nodes(dep) != uses_nodes(target.readiness)
            or not supports_seed_plan(dep) or not supports_seed_plan(target.readiness)
            or (uses_nodes(dep) and dep["node_checks"] != target.readiness["node_checks"])
        ):
            raise Blocked("unsupported_recovery")
    coop = target.readiness.get("cooperation")
    members = snapshot.get("members")
    if "members" in snapshot or "cooperation" in snapshot or (
        isinstance(coop, dict) and coop.get("entry") == entry.name
    ):
        try:
            frozen_cooperation(snapshot)
            expected = cooperation_plan(snapshot["runtime_run_id"], members, coop, entry)
        except (KeyError, TypeError, ValueError) as exc:
            raise Blocked("unsupported_recovery") from exc
        if (
            snapshot.get("cooperation") != expected
            or snapshot.get("recovery_mode", "none") != "none" or "recovery_plan" in snapshot
        ):
            raise Blocked("unsupported_recovery")
    mode = snapshot.get("recovery_mode", "none")
    if mode != "none" or "recovery_plan" in snapshot:
        plan = snapshot.get("recovery_plan")
        current = (target.readiness.get("recovery") or {}).get(entry.name, {})
        if (
            mode not in entry.recovery_modes or not valid_recovery_plan(plan)
            or plan["mode"] != mode or current.get("plan") != {k: v for k, v in plan.items() if k != "mode"}
        ):
            raise Blocked("unsupported_recovery")


def _materialize_rerun_snapshot(conn, run, target, entry, runtime_id: str):
    """构造独立重跑快照：若为 Docker 远程部署则在池内重新择优分配健康节点与多槽位（支持故障漂移与协作组）。"""
    snapshot = dict(run.snapshot)
    snapshot.pop("schedule", None)
    snapshot.pop("members", None)
    snapshot.pop("cooperation", None)
    dep = dict(snapshot["deployment"])
    biz_keys = resources.resource_keys(
        snapshot["job_id"],
        entry.name,
        entry.connections,
        target.bindings,
        target.readiness,
        runtime_id,
        kind=entry.kind,
        resource_policy=entry.resource_policy,
        parameters=snapshot["parameters"],
        project_id=snapshot["project_id"],
        environment=target.environment,
        deployment_id=target.id,
        capabilities=entry.capabilities,
    )
    exec_id = "exec_" + uuid4().hex
    placements = None
    all_keys = biz_keys
    if uses_nodes(target.readiness):
        prof = get_profile((snapshot.get("resource_profile") or {}).get("name"))
        coop = target.readiness.get("cooperation")
        is_coop = "members" in run.snapshot and isinstance(coop, dict) and coop.get("entry") == entry.name
        size = (1 + coop["consumers"]) if is_coop else 1
        try:
            placements, slot_keys = nodes.allocate(conn, target, size, profile=prof)
        except nodes.NoCapacity as exc:
            raise Blocked(exc.reason) from exc
        all_keys = sorted([*biz_keys, *slot_keys])
        primary = placements[0]
        base_ns = dep.get("base_namespace") or target.namespace
        dep.update(
            node=primary,
            base_namespace=base_ns,
            namespace=node_namespace(base_ns, primary["id"]),
        )
    snapshot.update(
        parent_run_id=run.id,
        trigger_id="tr_" + uuid4().hex,
        crawl_run_id="cr_" + uuid4().hex,
        runtime_run_id=runtime_id,
        control_run_id=runtime_id,
        execution_id=exec_id,
        deployment=dep,
        resource_keys=all_keys,
    )
    if "members" in run.snapshot:
        freeze_group(snapshot, target.readiness["cooperation"], entry, placements)
    return snapshot, all_keys


def _validate_recovery_platform(conn, run, operation):
    """校验平台侧前置条件（无外部网络调用），返回供外部读取与提交阶段复用的上下文。"""
    conn.scalar(sa.select(job.c.id).where(job.c.id == run.snapshot["job_id"]).with_for_update())
    worker, start, members = _lock_target_attempt(conn, run, operation.execution_id)
    if worker.superseded or worker.crawl_run_id != run.id:
        raise Blocked("stale_execution")
    snapshot = effective(run.snapshot, worker.id, worker.control_run_id, worker.recovery)
    dep = snapshot["deployment"]
    if (
        not supports_operation(run.snapshot, operation.kind)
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
    _verify_exit_for_recovery(conn, run, worker, start, members, operation.kind)
    target = conn.execute(sa.select(deployment).where(deployment.c.id == dep["id"])).one()
    entry = verified_entry(conn, target, snapshot["entry"])
    _check_seed_binding(snapshot, target, entry)
    try:
        check_recovery_settlement(snapshot, entry, target)
    except UnsupportedSettlement as exc:
        raise Blocked(exc.reason, evidence_reason=exc.evidence_reason) from exc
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
            project_id=snapshot["project_id"],
            environment=target.environment,
            deployment_id=target.id,
            capabilities=entry.capabilities,
        )
        != _business_keys(snapshot["resource_keys"])
    ):
        raise Blocked("resource_changed")

    ctx = {
        "worker": worker,
        "start": start,
        "snapshot": snapshot,
        "target": target,
        "entry": entry,
    }
    if operation.kind == "recover":
        previous = worker
        prev_start = start
        if worker.exit_status == "NOT_STARTED":
            previous, prev_start = lock_attempt(conn, worker.recovery["previous_execution_id"])
            if (
                previous.crawl_run_id != run.id
                or previous.exit_status != "VERIFIED"
                or previous.control_run_id != worker.recovery["previous_control_run_id"]
                or prev_start.phase != "CONFIRMED"
                or previous.evidence_status == "CONFLICT"
            ):
                raise Blocked("previous_unverified")
        prev_snapshot = effective(
            run.snapshot, previous.id, previous.control_run_id, previous.recovery
        )
        if request_digest(prev_snapshot) != prev_start.request_digest:
            raise Blocked("previous_unverified")
        if prev_snapshot.get("spider_kind") == "PythonScript":
            if previous.control_status not in ("failed", "stopped"):
                raise Blocked("not_interrupted")
            if previous.evidence_status != "CONFIRMED":
                raise Blocked("previous_unverified")
            mode = prev_snapshot.get("recovery_mode", "none")
            caps = prev_snapshot.get("capabilities") or {}
            if (
                mode != "file_cursor"
                or mode not in entry.recovery_modes
                or caps.get("checkpoint_mode") != "file_cursor"
            ):
                raise Blocked("unsupported_recovery")
            from strider_console.services import checkpoints

            cp, cp_err = checkpoints.resolve_recoverable_checkpoint(
                conn, run.id, up_to_attempt=previous.attempt
            )
            if cp is None and cp_err != "checkpoint_unobserved":
                raise Blocked(cp_err or "checkpoint_invalid")
            ctx.update(
                previous=previous,
                prev_start=prev_start,
                prev_snapshot=prev_snapshot,
                is_script_checkpoint=True,
                script_checkpoint=cp,
                needs_live_checkpoint_probe=(cp_err == "checkpoint_unobserved"),
            )
            return ctx
        mode = prev_snapshot["recovery_mode"]
        plan = prev_snapshot.get("recovery_plan")
        if mode not in entry.recovery_modes or not valid_recovery_plan(plan) or plan["mode"] != mode:
            raise Blocked("unsupported_recovery")
        ctx.update(
            previous=previous,
            prev_start=prev_start,
            prev_snapshot=prev_snapshot,
            is_script_checkpoint=False,
        )
    return ctx


def _build_rerun_snapshot(run, target, entry, runtime_id: str):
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
        project_id=snapshot["project_id"],
        environment=target.environment,
        deployment_id=target.id,
        capabilities=entry.capabilities,
    )
    snapshot.update(
        parent_run_id=run.id,
        trigger_id="tr_" + uuid4().hex,
        crawl_run_id="cr_" + uuid4().hex,
        runtime_run_id=runtime_id,
        control_run_id=runtime_id,
        execution_id="exec_" + uuid4().hex,
        resource_keys=keys,
    )
    return snapshot, keys


def _reject_recovery_op(conn, row, grant, run, reason: str, *, evidence_reason=None):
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
    conn.execute(
        run_operation.update()
        .where(run_operation.c.id == row.id)
        .values(session_ref=None, state="REJECTED", reason=reason,
                response={"evidence_reason": evidence_reason} if evidence_reason else None)
    )


def process_recovery(engine, control):
    """三阶段短事务恢复/重跑执行器：外部控制端与业务存储读取不持有平台行锁。"""
    op = run_operation.c

    # 阶段 1：短事务预检授权与平台侧前置条件，提取只读外部核对上下文后释放行锁。
    with engine_db_lock(engine), engine.execution_options(isolation_level="READ COMMITTED").begin() as conn:
        candidate = conn.execute(
            sa.select(run_operation)
            .where(op.state == "PENDING", op.kind.in_(("recover", "rerun")))
            .order_by(op.created_at, op.id)
            .limit(1)
        ).first()
        if not candidate:
            return
        run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == candidate.crawl_run_id)).one()
        denied = None
        try:
            actor = access.Session(candidate.account_id, candidate.session_ref)
            grant = access.authorize(
                conn, actor, "run." + candidate.kind, run.project_id, run.environment, run.id
            )
        except access.Denied as exc:
            denied = exc

        if denied:
            row = conn.execute(
                sa.select(run_operation)
                .where(op.id == candidate.id, op.state == "PENDING")
                .with_for_update(skip_locked=True)
            ).first()
            if row:
                access.audit(
                    conn, decision="DENY", reason=denied.reason, result="rejected", **denied.event
                )
                conn.execute(
                    run_operation.update()
                    .where(op.id == row.id)
                    .values(session_ref=None, state="REJECTED", reason=denied.reason)
                )
            return

        precheck_error = precheck_detail = None
        try:
            ctx = _validate_recovery_platform(conn, run, candidate)
        except Blocked as exc:
            precheck_error, precheck_detail = str(exc), exc.evidence_reason
        except resources.NotReady:
            precheck_error = "deployment_not_ready"

        if precheck_error is not None:
            row = conn.execute(
                sa.select(run_operation)
                .where(op.id == candidate.id, op.state == "PENDING")
                .with_for_update(skip_locked=True)
            ).first()
            if row:
                _reject_recovery_op(conn, row, grant, run, precheck_error, evidence_reason=precheck_detail)
            return

        plan = {
            "kind": candidate.kind,
            "initial_claim_epoch": ctx["start"].claim_epoch,
            "target_id": ctx["target"].id,
        }
        if candidate.kind == "recover":
            plan.update(
                previous_id=ctx["previous"].id,
                previous_control_run_id=ctx["previous"].control_run_id,
                previous_attempt=ctx["previous"].attempt,
                previous_owner_epoch=ctx["previous"].owner_epoch,
                previous_start_digest=ctx["prev_start"].request_digest,
                prev_snapshot=ctx["prev_snapshot"],
                is_script_checkpoint=bool(ctx.get("is_script_checkpoint")),
                needs_live_checkpoint_probe=bool(ctx.get("needs_live_checkpoint_probe")),
            )
        else:
            runtime_id = new_control_run_id(
                spider=run.snapshot["spider_kind"] != "PythonScript",
                directive_kind="dry_run" if run.snapshot.get("dry_run") is True else None
            )
            rerun_snapshot, _ = _build_rerun_snapshot(run, ctx["target"], ctx["entry"], runtime_id)
            plan.update(
                rerun_runtime_id=runtime_id,
                rerun_snapshot=rerun_snapshot,
            )

    # 阶段 2：事务外只读核验控制 Redis 与业务存储/队列（不持平台数据库锁）。
    external_error = None
    evidence_reason = None
    external_data = {}
    try:
        route = control.routes.get(plan["target_id"])
        if route is None:
            raise Unavailable("route_unavailable")
        if plan["kind"] == "recover":
            if plan.get("is_script_checkpoint"):
                control.bind(plan["prev_snapshot"], sending=True).store.redis_client.close()
                live_cp = None
                if plan.get("needs_live_checkpoint_probe"):
                    from strider_console.adapters.strider.evidence import _observe_script_checkpoint

                    live_cp = _observe_script_checkpoint(
                        route,
                        plan["prev_snapshot"],
                        owner_epoch=plan.get("previous_owner_epoch"),
                        time_budget_sec=4.0,
                        node_proxies=None,
                        artifact_root=None,
                    )
                    if not isinstance(live_cp, dict) or live_cp.get("state") not in (
                        "COMMITTED",
                        "INVALID",
                        "MISSING",
                    ):
                        raise Blocked(
                            (live_cp or {}).get("error_code") or "checkpoint_reader_unavailable"
                        )
                external_data = {"live_checkpoint": live_cp}
            else:
                prev_record, prev_current = _read_previous_control(
                    control,
                    plan["prev_snapshot"],
                    plan["previous_control_run_id"],
                    plan["previous_start_digest"],
                )
                facts = _operation_facts(_with_prefix(_fetch_business_facts, prev_record), route, plan["prev_snapshot"])
                external_data = {
                    "prev_record": prev_record,
                    "prev_current": prev_current,
                    "facts": facts,
                }
        else:
            control.bind(plan["rerun_snapshot"], sending=True).store.redis_client.close()
            facts = _operation_facts(_fetch_business_facts, route, plan["rerun_snapshot"])
            external_data = {"facts": facts}
    except Blocked as exc:
        external_error = str(exc)
        evidence_reason = exc.evidence_reason
    except (Unavailable, IoDeadlineExceeded, RedisError):
        external_error = "deployment_not_ready"
    except Exception:
        # 外部阶段尚未创建后继。只结束仍是原请求的工单，保留异常栈供维护通道报告。
        with engine_db_lock(engine), engine.begin() as conn:
            row = conn.execute(
                sa.select(run_operation).where(op.id == candidate.id, op.state == "PENDING")
                .with_for_update()
            ).first()
            if row == candidate:
                _reject_recovery_op(conn, row, grant, run, "recovery_read_failed")
        raise

    # 阶段 3：短事务重新授权、锁定工单与资源、核对代次不变后原子提交恢复/重跑。
    with engine_db_lock(engine), engine.execution_options(isolation_level="READ COMMITTED").begin() as conn:
        run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == candidate.crawl_run_id)).one()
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
            access.audit(
                conn, decision="DENY", reason=denied.reason, result="rejected", **denied.event
            )
            conn.execute(update.values(state="REJECTED", reason=denied.reason))
            return
        if row != candidate:
            grant.record(conn, "rejected", reason="operation_changed")
            conn.execute(update.values(state="REJECTED", reason="operation_changed"))
            return
        if external_error is not None:
            _reject_recovery_op(conn, row, grant, run, external_error, evidence_reason=evidence_reason)
            return

        try:
            with conn.begin_nested():
                ctx = _validate_recovery_platform(conn, run, row)
                if ctx["start"].claim_epoch != plan["initial_claim_epoch"]:
                    raise Blocked("stale_execution")
                worker = ctx["worker"]
                if row.kind == "recover":
                    previous = ctx["previous"]
                    prev_start = ctx["prev_start"]
                    prev_snapshot = ctx["prev_snapshot"]
                    if (
                        previous.id != plan["previous_id"]
                        or previous.control_run_id != plan["previous_control_run_id"]
                        or prev_start.request_digest != plan["previous_start_digest"]
                    ):
                        raise Blocked("stale_execution")
                    if ctx.get("is_script_checkpoint"):
                        from strider_console.services import checkpoints

                        live_cp = external_data.get("live_checkpoint")
                        if (
                            isinstance(live_cp, dict)
                            and live_cp.get("state") in ("COMMITTED", "INVALID", "MISSING")
                            and previous.owner_epoch is not None
                            and previous.owner_epoch >= 1
                        ):
                            checkpoints.record_execution_checkpoint(
                                conn,
                                crawl_run_id=run.id,
                                execution_id=previous.id,
                                attempt=previous.attempt,
                                owner_epoch=int(previous.owner_epoch),
                                mode="file_cursor",
                                report=live_cp,
                            )
                        cp, cp_err = checkpoints.resolve_recoverable_checkpoint(
                            conn, run.id, up_to_attempt=previous.attempt
                        )
                        if cp is None:
                            raise Blocked(cp_err or "checkpoint_missing")
                        new_placement = None
                        biz_keys = _business_keys(prev_snapshot["resource_keys"])
                        all_keys = biz_keys
                        if uses_nodes(ctx["target"].readiness):
                            prof = get_profile(
                                (prev_snapshot.get("resource_profile") or {}).get("name")
                            )
                            try:
                                placements, slot_keys = nodes.allocate(
                                    conn, ctx["target"], 1, profile=prof
                                )
                            except nodes.NoCapacity as exc:
                                raise Blocked(exc.reason) from exc
                            new_placement = placements[0]
                            all_keys = sorted([*biz_keys, *slot_keys])
                        generations = resources.reserve(conn, prev_snapshot["job_id"], all_keys)
                        recovery = {
                            "kind": "script_checkpoint",
                            "previous_control_run_id": previous.control_run_id,
                            "previous_execution_id": previous.id,
                            "checkpoint_id": cp["checkpoint_id"],
                            "checkpoint_sha256": cp["payload_sha256"],
                            "checkpoint_bytes": cp["payload_bytes"],
                            **({"node": new_placement} if new_placement is not None else {}),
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
                        new = effective(
                            prev_snapshot,
                            "exec_" + uuid4().hex,
                            new_control_run_id(directive_kind="checkpoint"),
                            recovery,
                        )
                        attempt = worker.attempt + 1
                    else:
                        cursor = _validate_previous_control(
                            conn,
                            prev_snapshot,
                            previous,
                            external_data["prev_record"],
                            external_data["prev_current"],
                        )
                        new_placement = None
                        new_node_keys = None
                        if uses_nodes(ctx["target"].readiness):
                            orig_node = prev_snapshot["deployment"].get("node") or {}
                            orig_node_id = orig_node.get("id")
                            if not orig_node_id:
                                raise Blocked("deployment_not_ready")
                            prof = get_profile(
                                (prev_snapshot.get("resource_profile") or {}).get("name")
                            )
                            try:
                                new_placement, new_node_keys = nodes.allocate_on_node(
                                    conn,
                                    ctx["target"],
                                    orig_node_id,
                                    prof.slots,
                                    required_labels=prof.required_labels,
                                )
                            except nodes.NoCapacity as exc:
                                raise Blocked(exc.reason) from exc
                        try:
                            generations = resources.inherit(
                                conn, worker, prev_snapshot, new_node_keys=new_node_keys
                            )
                        except resources.NotReady as exc:
                            raise Blocked("resource_changed") from exc
                        prior = _validate_business_facts(
                            conn, prev_snapshot, external_data["facts"], cursor=cursor
                        )
                        mode = prev_snapshot["recovery_mode"]
                        recovery = {
                            "previous_control_run_id": previous.control_run_id,
                            "previous_execution_id": previous.id,
                            "resume_from": cursor if mode == "checkpoint" else 0,
                            **({"node": new_placement} if new_placement is not None else {}),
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
                        new = effective(
                            prev_snapshot, "exec_" + uuid4().hex, new_control_run_id(spider=True), recovery
                        )
                        attempt = worker.attempt + 1
                else:
                    new, all_keys = _materialize_rerun_snapshot(
                        conn, run, ctx["target"], ctx["entry"], plan["rerun_runtime_id"]
                    )
                    if _business_keys(all_keys) != _business_keys(plan["rerun_snapshot"]["resource_keys"]):
                        raise Blocked("resource_changed")
                    generations = resources.reserve(conn, new["job_id"], all_keys)
                    _validate_business_facts(conn, new, external_data["facts"], fresh=True)
                    response = {
                        "decision": "ACCEPTED",
                        "source": "rerun",
                        "parent_run_id": run.id,
                        "project_id": run.project_id,
                        "environment": run.environment,
                        "job_id": new["job_id"],
                        "crawl_run_id": new["crawl_run_id"],
                        "trigger_id": new["trigger_id"],
                    }
                    conn.execute(
                        trigger_record.insert().values(
                            id=response["trigger_id"],
                            job_id=new["job_id"],
                            trigger_key="rerun:" + row.id,
                            source="rerun",
                            caller=row.account_id,
                            decision="ACCEPTED",
                            request_digest=row.request_key,
                            response=response,
                        )
                    )
                    attempt = 1

                persist_start(conn, new, "start_" + uuid4().hex, attempt=attempt)
                if attempt == 1:
                    for m in new.get("members", [])[1:]:
                        persist_start(conn, member_snapshot(new, m), f"start_{uuid4().hex}")
                attach_claims(conn, new["crawl_run_id"], new["execution_id"], generations, attempt)
                result = {
                    key: new[key]
                    for key in (
                        "trigger_id",
                        "crawl_run_id",
                        "runtime_run_id",
                        "execution_id",
                        "control_run_id",
                    )
                }
        except Blocked as exc:
            reason, evidence_reason = str(exc), exc.evidence_reason
        except resources.Busy:
            reason = "resource_busy"
        except (resources.NotReady, Unavailable):
            reason = "deployment_not_ready"
        else:
            grant.record(conn, "accepted", trigger_id=result["trigger_id"])
            conn.execute(update.values(state="ACCEPTED", response=result))
            return
        _reject_recovery_op(conn, row, grant, run, reason, evidence_reason=evidence_reason)

"""整组核对。Redis 的单次结算可以重读；平台验收和释放在同一组行锁内提交。"""

import logging
import time

import sqlalchemy as sa
from redis import RedisError

from strider_console.adapters.strider.dispatch import Conflict, Unavailable, Unconfirmed
from strider_console.adapters.strider.evidence import settlement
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
    operation_deadline,
)
from strider_console.models import crawl_run, execution, resource_claim
from strider_console.services.commits import archived_watermarks
from strider_console.services.delivery import aborted_group
from strider_console.services.evidence import Archive, _claims, assess_group, record_acceptance
from strider_console.services.resources import owns_claims
from strider_console.services.snapshots import member_snapshot, request_digest
from strider_console.services.stops import lock_members, request_stop, still_active

log = logging.getLogger(__name__)


def archived_cooperation_seal(conn, workers):
    """在平台锁内取得各成员本代已经归档的封存。不能以待查业务库自证连续。"""
    seals = set()
    for worker in workers:
        events = Archive(conn, worker, worker.owner_epoch).events
        if not all(isinstance(r, dict) for r in events["receipt"]):
            return None
        full = [r for r in events["receipt"] if r.get("run_result") is not None]
        if len(full) != 1 or events["conflict"]:
            return None
        receipt = full[0]
        if (
            receipt.get("run_id") != worker.control_run_id
            or type(receipt.get("owner_epoch")) is not int or receipt["owner_epoch"] != worker.owner_epoch
            or receipt.get("status") != "succeeded"
            or type(receipt.get("exit_code")) is not int or receipt["exit_code"] != 0
            or not isinstance(receipt["run_result"], dict)
        ):
            return None
        seal = receipt["run_result"].get("cooperation_seal")
        if not isinstance(seal, str) or not seal:
            return None
        seals.add(seal)
    return seals.pop() if len(seals) == 1 else None


def group_successes(control, snapshot, records, seal):
    if not seal or len(records) != len(snapshot["members"]):
        return None
    with control.business_client(snapshot) as client:
        decision = control.group(snapshot, client).settle(records, expected_cooperation_seal=seal)
    if (
        decision is None or decision.cooperation_seal != seal
        or type(decision.succeeded) is not int or decision.succeeded < 0
    ):
        return None
    return decision.succeeded


def _read_group(control, snapshot, *, watermarks=None, seal=None):
    """按冻结的各自路由读同一批控制记录，绝不重发 START。"""
    if not seal:
        return None
    records, observations = [], {}
    for member in snapshot["members"]:
        attempt = member_snapshot(snapshot, member)
        service = control.bind(attempt, sending=False)
        try:
            rec = service.get_run(member["control_run_id"])
            result = control._checked(rec, attempt, request_digest(attempt), "lookup")
            observations[member["execution_id"]] = result["observation"]
            records.append(rec)
        finally:
            service.store.redis_client.close()

    succeeded = group_successes(control, snapshot, records, seal)
    if succeeded is None:
        raise ValueError("Cooperation rejected")
    route = control.routes[snapshot["deployment"]["id"]]
    facts = settlement(route, snapshot, watermarks=watermarks, expected_cooperation_seal=seal)
    # 仅分页未完成时允许归档进度。绑定、库存等缺口仍阻止组结算。
    if facts.get("gaps") or set((facts.get("check") or {}).get("gaps", ())) - {"evidence_scan_incomplete"}:
        raise ValueError("Cooperation rejected")
    return succeeded, observations, facts


def _cancel(conn, workers, leader, snapshot):
    # 一个成员在加入前失败，不能让其他成员无限等待投种或加入屏障。
    for worker in workers:
        if still_active(worker) and worker.desired_state == "RUN":
            request_stop(conn, worker)
    finalize_aborted_group(conn, workers, leader, snapshot)


def finalize_aborted_group(conn, workers, leader, snapshot):
    """持有本组原代次占用时，自动收尾与提前到达的人工核销共用同一裁决。"""
    if any(w.exit_status not in ("VERIFIED", "NOT_STARTED") for w in workers):
        return
    if any(w.evidence_status == "CONFLICT" for w in workers):
        return
    unused = all(w.exit_status == "NOT_STARTED" for w in workers)
    archive = Archive(conn, leader, leader.owner_epoch)
    archive.add("cooperation", {"outcome": "not_started" if unused else "aborted"})
    verdict = "NOT_APPLICABLE"
    if not unused:
        members = []
        for worker in workers:
            receipts = Archive(conn, worker, worker.owner_epoch).events["receipt"]
            members.append((worker, receipts[-1] if receipts else None))
        assessment = aborted_group(members)
        archive.add("assessment", assessment)
        verdict = assessment["acceptance_status"]
    # 确认全组从未启动才可免业务核对；其余取消保留业务现场。
    _claims(archive, snapshot, True, unused, "cooperation_aborted")
    record_acceptance(conn, leader.crawl_run_id, snapshot, verdict)


def _finalize(engine, control, snapshot) -> str:
    run_id = snapshot["crawl_run_id"]
    with engine_db_lock(engine):
        with engine.begin() as conn:
            workers = lock_members(conn, run_id)
            by_id = {w.id: w for w in workers}
            if set(by_id) != {m["execution_id"] for m in snapshot["members"]}:
                raise Conflict
            leader = by_id[snapshot["execution_id"]]
            if any(
                w.exit_status == "NOT_STARTED" or w.control_status in ("failed", "stopped")
                for w in workers
            ):
                if owns_claims(conn, leader, snapshot):
                    _cancel(conn, workers, leader, snapshot)
                return OUTCOME_NOOP
            if any(
                w.exit_status != "VERIFIED"
                or w.control_status != "succeeded"
                or w.evidence_status != "CONFIRMED"
                for w in workers
            ):
                return OUTCOME_NOOP
            seal = archived_cooperation_seal(conn, workers)
            watermarks = (
                archived_watermarks(conn, run_id)
                if snapshot.get("deployment", {}).get("sink_targets")
                else None
            )

    # 外部读写不持有平台锁；Redis 已结算但 SQL 未提交时，下次从同一份证据继续。
    decision = _read_group(control, snapshot, watermarks=watermarks, seal=seal)
    if decision is None:
        return OUTCOME_REMOTE_SUCCESS
    succeeded, observations, facts = decision
    if type(succeeded) is not int or succeeded < 0:
        raise Conflict
    with engine_db_lock(engine):
        with engine.begin() as conn:
            if lock_members(conn, run_id) != workers or not owns_claims(conn, leader, snapshot):
                return OUTCOME_REMOTE_SUCCESS
            if archived_cooperation_seal(conn, workers) != seal:
                return OUTCOME_REMOTE_SUCCESS
            archive = Archive(conn, leader, leader.owner_epoch)
            for worker in workers:
                event = archive if worker.id == leader.id else Archive(conn, worker, worker.owner_epoch)
                observed = observations.get(worker.id)
                if not observed or not isinstance(observed.get("exit_proof"), dict):
                    raise Conflict
                proof = {k: v for k, v in observed["exit_proof"].items() if k != "observed_at"}
                if (
                    event.events["exit"] != [proof]
                    or event.events["conflict"]
                    or observed.get("receipt") not in event.events["receipt"]
                    or (event.events["manual"] and not event.events["manual_close"])
                ):
                    raise Conflict
            assess_group(archive, workers, snapshot, observations, facts, succeeded)
    return OUTCOME_REMOTE_SUCCESS


def _select_fair_groups(
    engine,
    *,
    tracker: RouteTracker | None,
    batch_limit: int,
) -> tuple[list[tuple[RouteKey, tuple[str, dict]]], dict[RouteKey, bool], dict[RouteKey, int]]:
    """按路由轮转与组 ID 游标公平选择待结算合作组，避免前序长期未决组饿死后续候选。"""
    base_cond = sa.and_(
        execution.c.role == "seeder",
        ~execution.c.superseded,
        sa.exists().where(resource_claim.c.crawl_run_id == crawl_run.c.id),
    )
    with engine_db_lock(engine):
        with engine.connect() as conn:
            if tracker is None:
                rows = conn.execute(
                    sa.select(
                        crawl_run.c.id,
                        crawl_run.c.snapshot,
                        execution.c.control_ref,
                        execution.c.namespace,
                    )
                    .join(execution)
                    .where(base_cond)
                    .order_by(crawl_run.c.id)
                    .limit(batch_limit)
                ).all()
                return (
                    [((ref, ns), (run_id, snap)) for run_id, snap, ref, ns in rows],
                    {},
                    {},
                )

            due_routes = [
                (ref, ns)
                for ref, ns in conn.execute(
                    sa.select(execution.c.control_ref, execution.c.namespace)
                    .distinct()
                    .select_from(crawl_run.join(execution))
                    .where(base_cond)
                ).all()
            ]
            ordered = tracker.order_routes("group", due_routes)
            quotas = allocate_quotas(ordered, batch_limit)
            buckets: list[tuple[RouteKey, list[tuple[str, dict]]]] = []
            exhausted: dict[RouteKey, bool] = {}
            selected_counts: dict[RouteKey, int] = {}
            for route, quota in quotas:
                cursor = tracker.next_item_cursor("group", route)
                route_cond = sa.and_(
                    base_cond,
                    execution.c.control_ref == route[0],
                    execution.c.namespace == route[1],
                )
                rows = []
                if cursor is not None:
                    rows = list(
                        conn.execute(
                            sa.select(crawl_run.c.id, crawl_run.c.snapshot)
                            .join(execution)
                            .where(route_cond, crawl_run.c.id > cursor)
                            .order_by(crawl_run.c.id)
                            .limit(quota)
                        ).all()
                    )
                if len(rows) < quota:
                    seen = {r[0] for r in rows}
                    extra = conn.execute(
                        sa.select(crawl_run.c.id, crawl_run.c.snapshot)
                        .join(execution)
                        .where(route_cond)
                        .order_by(crawl_run.c.id)
                        .limit(quota)
                    ).all()
                    for item in extra:
                        if item[0] not in seen and len(rows) < quota:
                            rows.append(item)
                            seen.add(item[0])
                if rows:
                    exhausted[route] = len(rows) < quota
                    selected_counts[route] = len(rows)
                    buckets.append((route, [(r[0], r[1]) for r in rows]))
    return interleave_by_route(buckets), exhausted, selected_counts


def finalize_groups(
    engine,
    control,
    *,
    tracker: RouteTracker | None = None,
    policy: DispatchPolicy | None = None,
):
    active_policy = policy or (tracker.policy if tracker else DispatchPolicy())
    deadline = (tracker.now() if tracker else 0.0) + active_policy.group_time_budget_sec
    candidates, exhausted, selected_counts = _select_fair_groups(
        engine,
        tracker=tracker,
        batch_limit=active_policy.group_batch_limit,
    )
    last_visited: dict[RouteKey, str] = {}
    visited_counts: dict[RouteKey, int] = {}
    try:
        for route, (run_id, snapshot) in candidates:
            if tracker is not None and tracker.now() >= deadline:
                break
            last_visited[route] = run_id
            visited_counts[route] = visited_counts.get(route, 0) + 1
            if tracker is not None and not tracker.try_acquire(route, item_id=f"grp:{run_id}"):
                continue
            outcome = OUTCOME_NOOP
            try:
                clock = tracker.now if tracker is not None else time.monotonic
                with operation_deadline(active_policy.io_deadline_sec, clock=clock):
                    outcome = _finalize(engine, control, snapshot)
            except (Unavailable, Unconfirmed, RedisError, IoDeadlineExceeded) as exc:
                outcome = OUTCOME_TRANSPORT_FAILURE
                log.warning("协作结算待核对 %s: %s", run_id, type(exc).__name__)
            except (Conflict, ValueError) as exc:
                log.warning("协作结算待核对 %s: %s", run_id, type(exc).__name__)
            finally:
                if tracker is not None:
                    tracker.release(
                        route,
                        outcome=outcome,
                        item_id=f"grp:{run_id}",
                    )
    finally:
        if tracker is not None:
            for route, total_selected in selected_counts.items():
                if route not in last_visited:
                    continue
                wrapped = exhausted[route] and visited_counts.get(route, 0) == total_selected
                tracker.update_item_cursor("group", route, last_visited[route], wrapped=wrapped)

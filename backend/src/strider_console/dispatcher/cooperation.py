"""整组核对。Redis 的单次结算可以重读；平台验收和释放在同一组行锁内提交。"""

import logging

import sqlalchemy as sa
from redis import RedisError

from strider_console.adapters.strider.dispatch import Conflict, Unavailable, Unconfirmed
from strider_console.adapters.strider.evidence import settlement
from strider_console.dispatcher.isolation import DispatchPolicy, RouteTracker, engine_db_lock
from strider_console.models import crawl_run, execution, resource_claim
from strider_console.services.delivery import aborted_group
from strider_console.services.evidence import Archive, _assess_and_release, _claims
from strider_console.services.resources import owns_claims
from strider_console.services.snapshots import member_snapshot, request_digest
from strider_console.services.stops import lock_members, request_stop, still_active

log = logging.getLogger(__name__)


def _read_group(control, snapshot):
    """按冻结的各自路由读同一批控制记录，绝不重发 START。"""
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

    with control.business_client(snapshot) as client:
        decision = control.group(snapshot, client).settle(records)
    if decision is None:
        return None
    route = control.routes[snapshot["deployment"]["id"]]
    return decision.succeeded, observations, settlement(route, snapshot)


def _cancel(conn, workers, leader, snapshot):
    # 一个成员在加入前失败，不能让其他成员无限等待投种或加入屏障。
    for worker in workers:
        if still_active(worker) and worker.desired_state == "RUN":
            request_stop(conn, worker)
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
    conn.execute(
        crawl_run.update()
        .where(crawl_run.c.id == leader.crawl_run_id)
        .values(acceptance_status=verdict)
    )


def _finalize(engine, control, snapshot):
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
                return
            if any(
                w.exit_status != "VERIFIED"
                or w.control_status != "succeeded"
                or w.evidence_status != "CONFIRMED"
                for w in workers
            ):
                return

    # 外部读写不持有平台锁；Redis 已结算但 SQL 未提交时，下次从同一份证据继续。
    decision = _read_group(control, snapshot)
    if decision is None:
        return
    succeeded, observations, facts = decision
    with engine_db_lock(engine):
        with engine.begin() as conn:
            if lock_members(conn, run_id) != workers or not owns_claims(conn, leader, snapshot):
                return
            archives = {}
            for worker in workers:
                event = Archive(conn, worker, worker.owner_epoch)
                observed = observations[worker.id]
                proof = {k: v for k, v in observed["exit_proof"].items() if k != "observed_at"}
                if (
                    event.events["exit"] != [proof]
                    or event.events["conflict"]
                    or observed["receipt"] not in event.events["receipt"]
                    or (event.events["manual"] and not event.events["manual_close"])
                ):
                    raise Conflict
                archives[worker.id] = event
            archive = archives[leader.id]
            archive.add("cooperation", {"outcome": "settled", "succeeded": succeeded})
            _assess_and_release(
                archive,
                leader,
                snapshot,
                observations[leader.id]["receipt"],
                facts,
                [],
                False,
                group_succeeded=succeeded,
            )


def finalize_groups(
    engine,
    control,
    *,
    tracker: RouteTracker | None = None,
    policy: DispatchPolicy | None = None,
):
    active_policy = policy or (tracker.policy if tracker else DispatchPolicy())
    deadline = (tracker.now() if tracker else 0.0) + active_policy.group_time_budget_sec
    with engine_db_lock(engine):
        with engine.connect() as conn:
            groups = conn.execute(
                sa.select(crawl_run.c.snapshot, execution.c.control_ref, execution.c.namespace)
                .join(execution)
                .where(
                    execution.c.role == "seeder",
                    sa.exists().where(resource_claim.c.crawl_run_id == crawl_run.c.id),
                )
                .order_by(crawl_run.c.id)
                .limit(active_policy.group_batch_limit)
            ).all()
    for snapshot, control_ref, namespace in groups:
        if tracker is not None and tracker.now() >= deadline:
            break
        route = (control_ref, namespace)
        if tracker is not None and not tracker.try_acquire(route, item_id=f"grp:{snapshot['crawl_run_id']}"):
            continue
        transport_failed = False
        try:
            _finalize(engine, control, snapshot)
        except (Unavailable, Unconfirmed, RedisError) as exc:
            transport_failed = True
            log.warning("协作结算待核对 %s: %s", snapshot["crawl_run_id"], type(exc).__name__)
        except (Conflict, ValueError) as exc:
            log.warning("协作结算待核对 %s: %s", snapshot["crawl_run_id"], type(exc).__name__)
        finally:
            if tracker is not None:
                tracker.release(
                    route,
                    transport_failed=transport_failed,
                    item_id=f"grp:{snapshot['crawl_run_id']}",
                )

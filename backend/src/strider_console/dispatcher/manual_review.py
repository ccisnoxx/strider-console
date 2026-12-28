"""可信派发器侧的人工补证与受控结案执行器。

严格遵循平台边界：
1. 重新核验操作人会话与 operator 角色，撤权或登出后立即拒绝。
2. 外部重查控制端退出状态与业务存储/队列库存时不持有平台数据库行锁。
3. 在原控制身份、Owner 代次与资源预占代次约束下条件释放并追加 manual_close 结案事件。
4. 绝不通过人工结案伪造 acceptance_status=PASSED；旧代证明绝不能释放新代资源。
"""

import sqlalchemy as sa
from redis import RedisError

from strider_console.adapters.strider.dispatch import Conflict, Unavailable, Unconfirmed
from strider_console.adapters.strider.evidence import settlement as read_settlement
from strider_console.dispatcher.cooperation import (
    archived_cooperation_seal,
    finalize_aborted_group,
    group_successes,
)
from strider_console.dispatcher.isolation import IoDeadlineExceeded, engine_db_lock
from strider_console.models import crawl_run, execution, resource_claim, run_event, run_operation
from strider_console.services import access, diagnostic_summary, resources
from strider_console.services.commits import archived_watermarks
from strider_console.services.evidence import (
    Archive,
    NOW,
    assess_group,
    apply_observation,
    review_state,
)
from strider_console.services.settlement import verify_snapshot_settlement
from strider_console.services.snapshots import effective, member_snapshot, request_digest
from strider_console.services.stops import TERMINAL, locally_unstarted, lock_attempt, lock_members, still_active
from strider_console.services.task_facts import dispatch_gap

op = run_operation.c


class _Rejected(Exception):
    def __init__(self, reason: str, details: dict | None = None):
        self.reason = reason
        self.details = details or {}
        super().__init__(reason)


def _reject_op(conn, row, grant, run, reason: str, details: dict | None = None):
    payload = {**(row.response or {}), **({"outcome": "rejected"} if details is None else details)}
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
        .where(op.id == row.id)
        .values(state="REJECTED", reason=reason, session_ref=None, response=payload)
    )


def _latest_assessment(conn, execution_id: str, owner_epoch: int | None) -> dict:
    ev = run_event.c
    query = sa.select(diagnostic_summary.event_payload).where(ev.execution_id == execution_id, ev.source == "assessment")
    query = query.where(ev.owner_epoch == owner_epoch)
    row = conn.scalar(query.order_by(ev.observed_at.desc(), ev.event_key.desc()).limit(1))
    return row if isinstance(row, dict) else {}


def _held_claims(conn, run_id: str) -> dict[str, int]:
    c = resource_claim.c
    return {
        key: gen
        for key, gen in conn.execute(
            sa.select(c.resource_key, c.generation)
            .where(c.crawl_run_id == run_id)
            .order_by(c.resource_key)
            .with_for_update()
        ).all()
    }

def _display_claims(claims: dict[str, int]) -> dict[str, int]:
    """人工复核只展示业务占用，计算槽由退出核实状态单独管理。"""
    return {key: gen for key, gen in claims.items() if not key.startswith(('["job",', '["cooperation",'))}


def _check_expected_generations(
    conn, run_id: str, orig: dict[str, int], expected: dict[str, int], *, require_all_held: bool
) -> dict[str, int]:
    all_locked = resources.locked_claims(conn, sorted(set(orig) | set(expected)))
    currently_held = {
        key: gen for key, (owner, gen) in all_locked.items() if owner == run_id
    }
    if not expected:
        raise _Rejected("claim_generation_mismatch")
    for key, gen in expected.items():
        if key not in orig or orig[key] != gen:
            raise _Rejected("claim_generation_mismatch")
        if all_locked.get(key) != (run_id, gen):
            raise _Rejected("claim_generation_mismatch")
    if require_all_held and set(expected) != set(currently_held):
        raise _Rejected("claim_generation_mismatch")
    return {key: orig[key] for key in sorted(expected)}


def _observe_external(control, snapshot, start_digest, members_info=None, *, watermarks=None, seal=None):
    """在平台数据库事务外重新查询可信控制端与业务存储/队列现场。"""
    if members_info is None:
        try:
            service = control.bind(snapshot, sending=False)
            result = control.observe(service, snapshot, start_digest, sending=False)
        except Unavailable as exc:
            raise _Rejected("route_unavailable") from exc
        except Unconfirmed as exc:
            raise _Rejected(str(exc) or "control_unavailable") from exc
        except Conflict as exc:
            raise _Rejected("identity_conflict") from exc
        except (RedisError, IoDeadlineExceeded) as exc:
            raise _Rejected("control_unavailable") from exc
        from strider_console.dispatcher import call_inspect_settlement

        facts = call_inspect_settlement(control, snapshot, result, watermarks=watermarks)
        return {"single": (result, facts)}

    member_results = {}
    records = []
    try:
        for member, m_digest in members_info:
            attempt = member_snapshot(snapshot, member)
            service = control.bind(attempt, sending=False)
            try:
                rec = service.get_run(member["control_run_id"])
                res = control._checked(rec, attempt, m_digest, "lookup")
            finally:
                service.store.redis_client.close()
            member_results[member["execution_id"]] = res
            records.append(rec)
    except Unavailable as exc:
        raise _Rejected("route_unavailable") from exc
    except Unconfirmed as exc:
        raise _Rejected(str(exc) or "control_unavailable") from exc
    except Conflict as exc:
        raise _Rejected("identity_conflict") from exc
    except (RedisError, IoDeadlineExceeded, KeyError, TypeError, ValueError) as exc:
        raise _Rejected("control_unavailable") from exc

    # 已确认未启动或失败的组没有全员成功封存。人工核销仍需独立核对在途工作。
    aborted = len(records) < len(snapshot["members"]) or any(
        result["status"] in ("failed", "stopped") for result in member_results.values()
    )
    try:
        group_decision = None if aborted else group_successes(control, snapshot, records, seal)
    except (Conflict, ValueError, RedisError):
        group_decision = None

    route = control.routes.get(snapshot["deployment"]["id"])
    facts = None
    if isinstance(route, dict):
        facts = read_settlement(
            route, snapshot, watermarks=watermarks,
            expected_cooperation_seal=seal if group_decision is not None else None,
            aborted_group=aborted,
        )
    return {
        "group": {
            "members": member_results,
            "aborted": aborted,
            "decision": group_decision,
            "facts": facts,
        }
    }


def _non_negative_int(value) -> bool:
    return type(value) is int and value >= 0


def _inventory_work_state(snapshot: dict, facts: dict | None) -> str:
    """按冻结结算适配器契约判断在途工作三态：IDLE / BUSY / UNKNOWN。"""
    adapter = verify_snapshot_settlement(snapshot)
    if adapter is None or not isinstance(facts, dict):
        return "UNKNOWN"
    gaps = facts.get("gaps") or ()
    if "unsupported_settlement" in gaps:
        return "UNKNOWN"
    if not adapter.requires_redis:
        # AirSpider 等不依赖业务 Redis 的入口按自身结算契约不要求外部队列库存。
        return "IDLE"
    inv = facts.get("inventory")
    if not isinstance(inv, dict):
        return "UNKNOWN"
    queue = inv.get("queue")
    outbox = inv.get("outbox")
    if not isinstance(queue, dict) or not isinstance(outbox, dict):
        return "UNKNOWN"
    processing = queue.get("processing")
    pending_acks = queue.get("pending_acks")
    leased = outbox.get("leased")
    if not (
        _non_negative_int(processing)
        and _non_negative_int(pending_acks)
        and _non_negative_int(leased)
    ):
        return "UNKNOWN"
    if "cooperation" in snapshot or "pending_root_acks" in queue:
        if not _non_negative_int(queue.get("pending_root_acks")):
            return "UNKNOWN"
        if queue["pending_root_acks"]:
            return "BUSY"
    if processing > 0 or pending_acks > 0 or leased > 0:
        return "BUSY"
    if adapter.requires_task_table or adapter.requires_batch_config:
        tasks = (facts.get("check") or {}).get("tasks") or {}
        dispatch = tasks.get("dispatch")
        reason = dispatch_gap(dispatch)
        if reason == "dispatch_pending":
            return "BUSY"
        if reason or inv.get("task_dispatch") != dispatch["counts"]:
            return "UNKNOWN"
    return "IDLE"


def _evidence_summary(
    worker,
    acceptance: str,
    assessment: dict,
    facts: dict | None,
    inventory_state: str = "UNKNOWN",
) -> dict:
    return {
        "control_status": worker.control_status,
        "exit_status": worker.exit_status,
        "exit_code": worker.exit_code,
        "evidence_status": worker.evidence_status,
        "acceptance_status": acceptance,
        "owner_epoch": worker.owner_epoch,
        "settled": bool(assessment.get("settled", False)),
        "delivery_status": assessment.get("delivery_status", "unknown"),
        "risks": assessment.get("risks", []),
        "conflicts": assessment.get("conflicts", []),
        "inventory": diagnostic_summary.inventory_summary((facts or {}).get("inventory")),
        "inventory_state": inventory_state,
    }


def _validate_target_identity(conn, run, execution_id: str, req: dict):
    is_group = "members" in run.snapshot
    local = set()
    versions = {}
    if is_group:
        workers = lock_members(conn, run.id)
        by_id = {w.id: w for w in workers}
        leader = by_id.get(run.snapshot["execution_id"])
        if leader is None or execution_id not in by_id or set(by_id) != {
            m["execution_id"] for m in run.snapshot["members"]
        }:
            raise _Rejected("stale_execution")
        starts = {}
        members_info = []
        for member in run.snapshot["members"]:
            w = by_id[member["execution_id"]]
            _, st = lock_attempt(conn, w.id)
            attempt = member_snapshot(run.snapshot, member)
            if (
                w.superseded
                or w.crawl_run_id != run.id
                or w.control_run_id != attempt["control_run_id"]
                or w.namespace != attempt["deployment"]["namespace"]
                or w.control_ref != attempt["deployment"]["control_ref"]
                or request_digest(attempt) != st.request_digest
            ):
                raise _Rejected("identity_conflict")
            starts[w.id] = st
            versions[w.id] = (st.claim_epoch, st.phase, w.owner_epoch)
            if locally_unstarted(w, st.phase):
                local.add(w.id)
            else:
                members_info.append((member, st.request_digest))
        worker = leader
        start = starts[leader.id]
        snapshot = run.snapshot
    else:
        worker, start = lock_attempt(conn, execution_id)
        if worker.superseded or worker.crawl_run_id != run.id:
            raise _Rejected("stale_execution")
        snapshot = effective(run.snapshot, worker.id, worker.control_run_id, worker.recovery)
        dep = snapshot["deployment"]
        if (
            worker.control_run_id != snapshot["control_run_id"]
            or worker.id != snapshot["execution_id"]
            or worker.namespace != dep["namespace"]
            or worker.control_ref != dep["control_ref"]
            or request_digest(snapshot) != start.request_digest
        ):
            raise _Rejected("identity_conflict")
        workers = [worker]
        members_info = None

    expected = 0 if worker.id in local else worker.owner_epoch
    if req.get("expected_owner_epoch") is not None and expected != req["expected_owner_epoch"]:
        raise _Rejected("owner_epoch_mismatch")

    orig = resources.original_claims(conn, worker.id)
    held = _held_claims(conn, run.id)
    open_review, closed = review_state(conn, run.id, worker.id)

    if req["mode"] == "reverify":
        if not held and not open_review:
            raise _Rejected(
                "already_closed"
                if closed
                else "no_held_claims"
            )
        if req.get("expected_generations"):
            _check_expected_generations(
                conn, run.id, orig, req["expected_generations"], require_all_held=False
            )
    else:
        if not held:
            raise _Rejected(
                "already_closed"
                if closed
                else "no_held_claims"
            )
        _check_expected_generations(
            conn, run.id, orig, req["expected_generations"], require_all_held=True
        )

    return {
        "is_group": is_group,
        "leader": worker,
        "workers": workers,
        "start": start,
        "snapshot": snapshot,
        "orig": orig,
        "members_info": members_info,
        "local": local,
        "versions": versions,
    }


def _latest_summary_revisions(conn, run_id: str) -> dict[str, int]:
    from strider_console.models import delivery_summary

    ds = delivery_summary.c
    rows = conn.execute(
        sa.select(ds.sink_id, sa.func.max(ds.revision))
        .where(ds.crawl_run_id == run_id, ds.scope == "run")
        .group_by(ds.sink_id)
    ).all()
    return {str(sink_id): int(rev) for sink_id, rev in rows if rev is not None}


def process_manual_review(engine: sa.Engine, control) -> bool:
    """处理一条待执行的 manual_review 运维工单。返回 True 表示已消费一条工单。"""
    for _attempt in range(2):
        with engine_db_lock(engine), engine.execution_options(isolation_level="READ COMMITTED").begin() as conn:
            candidate = conn.execute(
                sa.select(run_operation)
                .where(op.state == "PENDING", op.kind == "manual_review")
                .order_by(op.created_at, op.id)
                .limit(1)
            ).first()
            if candidate is None:
                return False
            run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == candidate.crawl_run_id)).one()
            denied = None
            try:
                actor = access.Session(candidate.account_id, candidate.session_ref)
                grant = access.authorize(
                    conn, actor, "run.manual_review", run.project_id, run.environment, run.id
                )
            except access.Denied as exc:
                denied = exc

            if denied:
                row = conn.execute(
                    sa.select(run_operation)
                    .where(op.id == candidate.id, op.state == "PENDING")
                    .with_for_update(skip_locked=True)
                ).first()
                if not row:
                    return False
                access.audit(
                    conn, decision="DENY", reason=denied.reason, result="rejected", **denied.event
                )
                conn.execute(
                    run_operation.update()
                    .where(op.id == row.id)
                    .values(state="REJECTED", reason=denied.reason, session_ref=None)
                )
                return True

            req = (candidate.response or {}).get("request")
            if not isinstance(req, dict) or req.get("mode") not in ("reverify", "release_verified_exit"):
                row = conn.execute(
                    sa.select(run_operation)
                    .where(op.id == candidate.id, op.state == "PENDING")
                    .with_for_update(skip_locked=True)
                ).first()
                if row:
                    _reject_op(conn, row, grant, run, "invalid_request")
                return bool(row)

            try:
                ctx = _validate_target_identity(conn, run, candidate.execution_id, req)
            except _Rejected as exc:
                row = conn.execute(
                    sa.select(run_operation)
                    .where(op.id == candidate.id, op.state == "PENDING")
                    .with_for_update(skip_locked=True)
                ).first()
                if row:
                    _reject_op(conn, row, grant, run, exc.reason, exc.details)
                return bool(row)

            snapshot = ctx["snapshot"]
            start_digest = ctx["start"].request_digest
            members_info = ctx["members_info"]
            seal = archived_cooperation_seal(conn, ctx["workers"]) if ctx["is_group"] else None
            initial_claim_epoch = ctx["start"].claim_epoch
            initial_versions, initial_local = ctx["versions"], ctx["local"]
            initial_worker_observed = {w.id: w.observed_at for w in ctx["workers"]}
            initial_summary_revs = (
                _latest_summary_revisions(conn, run.id)
                if snapshot.get("deployment", {}).get("sink_targets")
                else {}
            )
            watermarks = (
                archived_watermarks(conn, run.id)
                if snapshot.get("deployment", {}).get("sink_targets")
                else None
            )

        # 外部只读核验（不持有平台数据库锁）
        external_error = None
        observed = None
        try:
            observed = _observe_external(
                control, snapshot, start_digest, members_info, watermarks=watermarks,
                **({"seal": seal} if ctx["is_group"] else {}),
            )
        except _Rejected as exc:
            external_error = exc

        # 第二阶段：重新鉴权、重新加锁、核验代次与投影新鲜度、应用新鲜证据并条件结案
        stale_concurrent_advance = False
        with engine_db_lock(engine), engine.execution_options(isolation_level="READ COMMITTED").begin() as conn:
            run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == candidate.crawl_run_id)).one()
            try:
                actor = access.Session(candidate.account_id, candidate.session_ref)
                grant = access.authorize(
                    conn, actor, "run.manual_review", run.project_id, run.environment, run.id
                )
            except access.Denied as exc:
                row = conn.execute(
                    sa.select(run_operation)
                    .where(op.id == candidate.id, op.state == "PENDING")
                    .with_for_update(skip_locked=True)
                ).first()
                if row:
                    access.audit(
                        conn, decision="DENY", reason=exc.reason, result="rejected", **exc.event
                    )
                    conn.execute(
                        run_operation.update()
                        .where(op.id == row.id)
                        .values(state="REJECTED", reason=exc.reason, session_ref=None)
                    )
                return bool(row)

            row = conn.execute(
                sa.select(run_operation)
                .where(op.id == candidate.id, op.state == "PENDING")
                .with_for_update(skip_locked=True)
            ).first()
            if not row:
                return False

            req = (row.response or {}).get("request") or {}
            if external_error is not None:
                _reject_op(conn, row, grant, run, external_error.reason)
                return True

            try:
                ctx = _validate_target_identity(conn, run, row.execution_id, req)
                if (
                    ctx["start"].claim_epoch != initial_claim_epoch
                    or ctx["versions"] != initial_versions or ctx["local"] != initial_local
                ):
                    raise _Rejected("stale_execution")
                current_worker_observed = {w.id: w.observed_at for w in ctx["workers"]}
                current_summary_revs = (
                    _latest_summary_revisions(conn, run.id)
                    if ctx["snapshot"].get("deployment", {}).get("sink_targets")
                    else {}
                )
                if (
                    current_worker_observed != initial_worker_observed
                    or current_summary_revs != initial_summary_revs
                    or (ctx["is_group"] and archived_cooperation_seal(conn, ctx["workers"]) != seal)
                ):
                    # 外部只读期间并发对账已推进 observed_at 或 delivery_summary 修订：
                    # 丢弃过时读数（既不覆写已封口阶段，也不误拒工单），以最新水位自动重试。
                    stale_concurrent_advance = True
                if not stale_concurrent_advance:
                    leader = ctx["leader"]
                    orig = ctx["orig"]
                    times = {"observed_at": NOW, "observation_failed_at": None}

                    # 旧终态不会被迟到的运行中观测覆盖，但也不能代替本次逐成员的退出核验。
                    live = observed["group"]["members"] if ctx["is_group"] else {leader.id: observed["single"][0]}
                    all_terminal = all(
                        w.id in ctx["local"] or live[w.id]["status"] in TERMINAL for w in ctx["workers"]
                    )
                    if req["mode"] == "release_verified_exit" and not all_terminal:
                        raise _Rejected("still_active")

                    aborted = False
                    if not ctx["is_group"]:
                        result, facts = observed["single"]
                        if result["owner_epoch"] < (leader.owner_epoch or 0):
                            # 旧代控制证明绝不能推进状态或释放占用，仅归档 stale 并拒绝。
                            apply_observation(conn, leader, ctx["snapshot"], result, None, times)
                            raise _Rejected("stale_owner_epoch")
                        if (
                            req["mode"] == "release_verified_exit"
                            and result["owner_epoch"] != req["expected_owner_epoch"]
                        ):
                            raise _Rejected("owner_epoch_mismatch")
                        apply_observation(conn, leader, ctx["snapshot"], result, facts, times)
                        updated_leader = conn.execute(
                            sa.select(execution).where(execution.c.id == leader.id)
                        ).one()
                        updated_workers = [updated_leader]
                    else:
                        group_obs = observed["group"]
                        facts = group_obs["facts"]
                        for w in ctx["workers"]:
                            if w.id in ctx["local"]:
                                continue
                            m_meta = next(
                                m for m in ctx["snapshot"]["members"] if m["execution_id"] == w.id
                            )
                            m_snap = member_snapshot(ctx["snapshot"], m_meta)
                            m_res = group_obs["members"][w.id]
                            if m_res["owner_epoch"] < (w.owner_epoch or 0):
                                apply_observation(conn, w, m_snap, m_res, None, times)
                                raise _Rejected("stale_owner_epoch")
                            if req["mode"] == "release_verified_exit" and m_res["owner_epoch"] != w.owner_epoch:
                                raise _Rejected("owner_epoch_mismatch")
                            apply_observation(conn, w, m_snap, m_res, None, times)
                        updated_workers = lock_members(conn, run.id)
                        updated_leader = next(w for w in updated_workers if w.id == leader.id)
                        aborted = any(
                            w.exit_status == "NOT_STARTED" or w.control_status in ("failed", "stopped")
                            for w in updated_workers
                        )
                        # 取消组库存没有 ACK 封存。重读同代终态与平台冲突时不得借它释放占用。
                        if group_obs["aborted"] != aborted or any(
                            w.evidence_status == "CONFLICT" for w in updated_workers
                        ):
                            raise _Rejected("evidence_conflict")
                        if all_terminal and aborted and resources.owns_claims(conn, updated_leader, ctx["snapshot"]):
                            finalize_aborted_group(conn, updated_workers, updated_leader, ctx["snapshot"])
                        elif (
                            all_terminal and group_obs["decision"] is not None
                            and all(
                                w.exit_status == "VERIFIED"
                                and w.control_status == "succeeded"
                                and w.evidence_status == "CONFIRMED"
                                for w in updated_workers
                            )
                            and resources.owns_claims(conn, updated_leader, ctx["snapshot"])
                        ):
                            archive = Archive(conn, updated_leader, updated_leader.owner_epoch)
                            assess_group(
                                archive, updated_workers, ctx["snapshot"],
                                {key: res["observation"] for key, res in group_obs["members"].items()},
                                facts, group_obs["decision"],
                            )

                    updated_acceptance = conn.scalar(
                        sa.select(crawl_run.c.acceptance_status).where(crawl_run.c.id == run.id)
                    )
                    assessment = _latest_assessment(
                        conn, updated_leader.id, updated_leader.owner_epoch
                    )
                    remaining_held = _held_claims(conn, run.id)
                    inventory_state = _inventory_work_state(ctx["snapshot"], facts)
                    summary = _evidence_summary(
                        updated_leader, updated_acceptance, assessment, facts, inventory_state
                    )
                    if (
                        aborted and all_terminal and remaining_held
                        and "cooperation_aborted" in assessment.get("risks", ())
                    ):
                        # 取消组没有正常结算回合。让详情读到本次库存，核销时仍须实时重查。
                        Archive(conn, updated_leader, updated_leader.owner_epoch).add(
                            "assessment", {**assessment, "inventory": summary["inventory"]},
                        )

                    # 情况 1：通过实时重查，标准证据状态机已自然完成结算（或确认未启动）并释放全部占用。
                    if not remaining_held and (
                        summary["settled"] or all(w.exit_status == "NOT_STARTED" for w in updated_workers)
                    ):
                        outcome = "not_started" if updated_leader.exit_status == "NOT_STARTED" else "settled"
                        archive = Archive(conn, updated_leader, updated_leader.owner_epoch)
                        archive.add(
                            "manual_close",
                            {
                                "action": req["mode"],
                                "outcome": outcome,
                                "operator_id": row.account_id,
                                "operation_id": row.id,
                                "reason": req["reason"],
                                **({"evidence_ref": req["evidence_ref"]} if req.get("evidence_ref") else {}),
                                "evidence_summary": summary,
                            },
                        )
                        result_doc = {
                            "request": req,
                            "outcome": outcome,
                            "operator_id": row.account_id,
                            "owner_epoch": updated_leader.owner_epoch,
                            "evidence_summary": summary,
                            "released": {},
                            "remaining_held": [],
                        }
                        grant.record(conn, "closed", reason=f"reverify_{outcome}")
                        conn.execute(
                            run_operation.update()
                            .where(op.id == row.id)
                            .values(state="ACCEPTED", reason=outcome, session_ref=None, response=result_doc)
                        )
                        return True

                    # 情况 2：reverify 模式下仍有未解决缺口/冲突/未核实退出 -> 保守拒绝释放，返回最新诊断摘要。
                    if req["mode"] == "reverify":
                        if summary["conflicts"]:
                            reject_reason = "evidence_conflict"
                        elif not all_terminal:
                            reject_reason = "still_active"
                        else:
                            reject_reason = "evidence_incomplete"
                        raise _Rejected(
                            reject_reason,
                            {
                                "outcome": "incomplete",
                                "operator_id": row.account_id,
                                "owner_epoch": updated_leader.owner_epoch,
                                "evidence_summary": summary,
                                "remaining_held": [
                                    {"resource_key": k, "generation": g}
                                    for k, g in sorted(_display_claims(remaining_held).items())
                                ],
                            },
                        )

                    # 情况 3：release_verified_exit 模式 —— 严格复核物理退出、在途租约与原代次后再释放。
                    epoch = 0 if updated_leader.id in ctx["local"] else updated_leader.owner_epoch
                    if epoch != req["expected_owner_epoch"]:
                        raise _Rejected("owner_epoch_mismatch", {"evidence_summary": summary})
                    if any(still_active(w) for w in updated_workers):
                        raise _Rejected("still_active", {"evidence_summary": summary})
                    if ctx["is_group"]:
                        unverified = any(w.exit_status not in ("VERIFIED", "NOT_STARTED") for w in updated_workers)
                    else:
                        unverified = updated_leader.exit_status != "VERIFIED"
                    if unverified:
                        raise _Rejected("exit_unverified", {"evidence_summary": summary})
                    if aborted and updated_acceptance == "PENDING":
                        raise _Rejected("evidence_incomplete", {"evidence_summary": summary})
                    if inventory_state == "BUSY":
                        raise _Rejected("in_flight_work_remaining", {"evidence_summary": summary})
                    if inventory_state != "IDLE":
                        raise _Rejected("inventory_unverified", {"evidence_summary": summary})

                    matched = {
                        key: orig[key]
                        for key in sorted(remaining_held)
                        if key in req["expected_generations"]
                        and key in orig
                        and orig[key] == req["expected_generations"][key] == remaining_held[key]
                    }
                    if set(matched) != set(remaining_held):
                        raise _Rejected("claim_generation_mismatch", {"evidence_summary": summary})
                    # 若原请求中包含刚在本事务被 apply_observation 释放的槽位，核实其确未换代或被新运行占用。
                    already_released = set(req["expected_generations"]) - set(remaining_held)
                    if already_released:
                        post_locked = resources.locked_claims(conn, sorted(already_released))
                        if any(
                            post_locked.get(key) != (None, req["expected_generations"][key])
                            for key in already_released
                        ):
                            raise _Rejected("claim_generation_mismatch", {"evidence_summary": summary})
                    released = resources.release_claims(conn, run.id, matched)
                    if set(released) != set(matched):
                        raise _Rejected("claim_generation_mismatch", {"evidence_summary": summary})

                    archive = Archive(conn, updated_leader, updated_leader.owner_epoch)
                    archive.add(
                        "release",
                        {
                            "kind": "manual",
                            "reason": "manual_verified_release",
                            "released": released,
                        },
                    )
                    archive.add(
                        "manual_close",
                        {
                            "action": "release_verified_exit",
                            "outcome": "released_unsettled",
                            "operator_id": row.account_id,
                            "operation_id": row.id,
                            "reason": req["reason"],
                            "evidence_ref": req["evidence_ref"],
                            "evidence_summary": summary,
                            "released": released,
                        },
                    )
                    result_doc = {
                        "request": req,
                        "outcome": "released_unsettled",
                        "operator_id": row.account_id,
                        "owner_epoch": updated_leader.owner_epoch,
                        "evidence_summary": summary,
                        "released": released,
                        "remaining_held": [],
                    }
                    grant.record(conn, "closed", reason="manual_verified_release")
                    conn.execute(
                        run_operation.update()
                        .where(op.id == row.id)
                        .values(
                            state="ACCEPTED",
                            reason="manual_verified_release",
                            session_ref=None,
                            response=result_doc,
                        )
                    )
                    return True
            except _Rejected as exc:
                _reject_op(conn, row, grant, run, exc.reason, exc.details)
                return True
        if stale_concurrent_advance:
            continue
    return False

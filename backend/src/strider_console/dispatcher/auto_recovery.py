"""作业级受控自动恢复控制器（退避、预算、安全闸门、审计与告警）。

遵循平台铁律：
1. 三阶段短事务：外部控制 Redis 与业务存储只读核对绝不持有平台数据库行锁。
2. 严格单调锁序：job -> auto_recovery_attempt -> execution -> dispatch_outbox -> resource_claim。
3. 严禁自动重启用户主动停止（desired_state=STOP / control_status=stopped）、退出未核验、
   证据冲突或人工核对未结案的运行。
4. 受每条恢复链 max_retries 与作业滑动窗口 window_max_restarts 双重预算限制，
   耗尽或受阻时写入审计日志并投递告警通知。
"""

from datetime import UTC, datetime, timedelta
import json
import logging
from uuid import uuid4

import sqlalchemy as sa
from redis import RedisError
from sqlalchemy.exc import IntegrityError

from strider_console.adapters.strider.dispatch import Unavailable
from strider_console.dispatcher.isolation import IoDeadlineExceeded, engine_db_lock
from strider_console.dispatcher.recovery import (
    Blocked,
    _build_rerun_snapshot,
    _business_keys,
    _fetch_business_facts,
    _materialize_rerun_snapshot,
    _read_previous_control,
    _validate_business_facts,
    _validate_previous_control,
)
from strider_console.manifest import uses_nodes, valid_recovery_plan
from strider_console.models import (
    audit_log,
    auto_recovery_attempt,
    crawl_run,
    deployment,
    execution,
    job,
    pending_trigger,
    resource_claim,
    run_event,
    run_operation,
    trigger_record,
)
from strider_console.profiles import get_profile
from strider_console.services import access, alerts, nodes, resources
from strider_console.services.run_directives import new_control_run_id
from strider_console.services.evidence import has_open_manual_review
from strider_console.services.settlement import UnsupportedSettlement, resolve_settlement
from strider_console.services.snapshots import (
    effective,
    member_snapshot,
    persist_start,
    request_digest,
    supports_operation,
)
from strider_console.services.stops import TERMINAL, lock_attempt, lock_intent, lock_members
from strider_console.services.triggers import attach_claims, verified_entry

log = logging.getLogger(__name__)

SYSTEM_CALLER = "system:auto_recovery"
RECENT_SCAN_HOURS = 24
STALE_EXECUTING_SECONDS = 120
UNVERIFIED_GRACE_SECONDS = 30
MAX_CANDIDATES_PER_TICK = 512
CANDIDATE_PAGE_SIZE = 64
BUDGET_COUNTED_STATES = ("SCHEDULED", "EXECUTING", "ACCEPTED")


def _utc_now(now: datetime | None = None) -> datetime:
    if now is None:
        return datetime.now(UTC).replace(tzinfo=None)
    if now.tzinfo is not None:
        return now.astimezone(UTC).replace(tzinfo=None)
    return now


def _db_now(conn, now: datetime | None = None) -> datetime:
    if now is not None:
        return _utc_now(now)
    raw = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
    if isinstance(raw, datetime):
        return _utc_now(raw)
    if isinstance(raw, str):
        return _utc_now(datetime.fromisoformat(raw.replace("Z", "+00:00")))
    return _utc_now(None)


def _unverified_grace_elapsed(conn, workers, now_utc: datetime, grace_seconds: int) -> bool:
    if grace_seconds <= 0:
        return True
    unv_workers = [w for w in workers if w.exit_status == "UNVERIFIED"]
    if not unv_workers:
        return True
    first_obs = conn.scalar(
        sa.select(sa.func.min(run_event.c.observed_at)).where(
            run_event.c.execution_id.in_([w.id for w in unv_workers]),
            run_event.c.source == "assessment",
        )
    )
    if isinstance(first_obs, str):
        first_obs = _utc_now(datetime.fromisoformat(first_obs.replace("Z", "+00:00")))
    elif isinstance(first_obs, datetime):
        first_obs = _utc_now(first_obs)
    if first_obs is None:
        obs_times = [
            _utc_now(w.observed_at)
            for w in unv_workers
            if w.observed_at is not None
        ]
        if not obs_times:
            return True
        first_obs = min(obs_times)
    return (now_utc - first_obs).total_seconds() >= grace_seconds


def _action_name(strategy: str) -> str:
    return "run.auto_recover" if strategy == "recover" else "run.auto_rerun"


def _audit_auto(
    conn,
    *,
    strategy: str,
    run,
    decision: str,
    reason: str,
    result: str,
    trigger_id: str | None = None,
) -> None:
    access.audit(
        conn,
        _action_name(strategy),
        SYSTEM_CALLER,
        project_id=run.project_id,
        environment=run.environment,
        role="system",
        object_id=run.id,
        decision=decision,
        reason=str(reason)[:48],
        result=str(result)[:48],
        trigger_id=trigger_id,
    )


def _has_user_stop_signal(conn, run_id: str, workers) -> bool:
    """区分用户/REPLACE 主动停止与协作组成员异常引发的同伴中止。"""
    if len(workers) == 1:
        w = workers[0]
        return w.desired_state == "STOP" or w.control_status == "stopped"
    # 协作运行：若没有任何成员在 RUN 期望下自身 failed，则视为停止指令而非程序异常。
    if any(w.desired_state == "STOP" for w in workers) and not any(
        w.desired_state == "RUN" and w.control_status == "failed" for w in workers
    ):
        return True
    stopped_by_user = conn.scalar(
        sa.select(audit_log.c.id)
        .where(
            audit_log.c.action == "run.stop",
            audit_log.c.object_id == run_id,
            audit_log.c.decision == "ALLOW",
        )
        .limit(1)
    )
    if stopped_by_user is not None:
        return True
    replaced = conn.scalar(
        sa.select(pending_trigger.c.id)
        .where(
            pending_trigger.c.target_run_id == run_id,
            pending_trigger.c.mode == "REPLACE",
        )
        .limit(1)
    )
    return replaced is not None


def _has_open_manual_review_any(conn, run_id: str, workers) -> bool:
    for w in workers:
        if has_open_manual_review(conn, w.id, w.owner_epoch):
            return True
    pending_mr = conn.scalar(
        sa.select(run_operation.c.id)
        .where(
            run_operation.c.crawl_run_id == run_id,
            run_operation.c.kind == "manual_review",
            run_operation.c.state == "PENDING",
        )
        .limit(1)
    )
    return pending_mr is not None


def _has_manual_recovery_op(conn, run_id: str) -> bool:
    return (
        conn.scalar(
            sa.select(run_operation.c.id)
            .where(
                run_operation.c.crawl_run_id == run_id,
                run_operation.c.kind.in_(("recover", "rerun")),
                run_operation.c.state.in_(("PENDING", "ACCEPTED")),
            )
            .limit(1)
        )
        is not None
    )


def _classify_failure(run, workers) -> str | None:
    """将已退出运行归类为策略可匹配的触发原因。"""
    failed_workers = [w for w in workers if w.control_status == "failed"]
    if failed_workers:
        if any(w.exit_code == 137 for w in failed_workers):
            return "oom_killed"
        return "runtime_failed"
    if run.acceptance_status == "FAILED":
        return "delivery_incomplete"
    return None


def _choose_strategy(
    conn,
    run,
    snap: dict,
    policy: dict,
) -> tuple[str | None, str | None]:
    """根据冻结策略、运行能力与当前业务占用状态选择 recover 或 rerun。"""
    wanted = policy.get("strategy", "recover_then_rerun")
    can_recover = supports_operation(snap, "recover") and snap.get("recovery_mode", "none") != "none"
    can_rerun = supports_operation(snap, "rerun")

    if snap.get("spider_kind") == "PythonScript":
        cp_ok = False
        cp_err = "unsupported_recovery"
        if can_recover:
            from strider_console.services import checkpoints

            max_attempt = (
                conn.scalar(
                    sa.select(sa.func.max(execution.c.attempt)).where(
                        execution.c.crawl_run_id == run.id, ~execution.c.superseded
                    )
                )
                or 1
            )
            cp, err = checkpoints.resolve_recoverable_checkpoint(
                conn, run.id, up_to_attempt=int(max_attempt)
            )
            cp_ok = cp is not None
            cp_err = err or "checkpoint_missing"
        if wanted == "recover_only":
            if not can_recover:
                return None, "unsupported_recovery"
            if cp_ok or cp_err == "checkpoint_unobserved":
                # 最新 attempt 检查点尚未采集时进入 recover 阶段 2 执行在线探针核验，不盲目阻塞或回退。
                return "recover", None
            return None, cp_err
        if wanted == "rerun_only":
            return ("rerun", None) if can_rerun else (None, "unsupported_rerun")
        if can_recover and (cp_ok or cp_err == "checkpoint_unobserved"):
            return "recover", None
        if can_recover and cp_err not in ("checkpoint_missing", "unsupported_recovery"):
            # 检查点损坏或含密时 fail-closed 阻断，不静默降级为从头重跑
            return None, cp_err
        if can_rerun:
            return "rerun", None
        return None, cp_err

    held_keys = conn.scalars(
        sa.select(resource_claim.c.resource_key).where(resource_claim.c.crawl_run_id == run.id)
    ).all()
    has_held_biz = any(json.loads(k)[0] not in ("job", "node") for k in held_keys)
    expected_biz = [k for k in snap.get("resource_keys", []) if json.loads(k)[0] not in ("job", "node")]

    if wanted == "recover_only":
        if "members" in snap:
            return None, "cooperative_recover_unsupported"
        if not can_recover:
            return None, "unsupported_recovery"
        if expected_biz and not has_held_biz:
            return None, "claims_released"
        return "recover", None

    if wanted == "rerun_only":
        if not can_rerun:
            return None, "unsupported_rerun"
        return "rerun", None

    # recover_then_rerun
    if can_recover and (has_held_biz or not expected_biz):
        return "recover", None
    if can_rerun:
        return "rerun", None
    return None, "unsupported_recovery"


def _compute_backoff_seconds(policy: dict, attempt_no: int) -> int:
    initial = int(policy.get("initial_delay_seconds", 30))
    mult = float(policy.get("backoff_multiplier", 2.0))
    cap = int(policy.get("max_delay_seconds", 600))
    delay = int(round(initial * (mult ** max(0, attempt_no - 1))))
    return max(0, min(cap, delay))


def _insert_attempt(
    conn,
    *,
    run,
    root_id: str,
    job_id: str,
    policy: dict,
    attempt_no: int,
    strategy: str,
    trigger_reason: str,
    state: str,
    scheduled_at: datetime,
    source_execution_id: str,
    detail: str | None,
    now_utc: datetime,
) -> str | None:
    ar_id = f"ar_{uuid4().hex}"
    policy_rev = int(policy.get("policy_revision") or 1)
    try:
        with conn.begin_nested():
            conn.execute(
                auto_recovery_attempt.insert().values(
                    id=ar_id,
                    crawl_run_id=run.id,
                    root_crawl_run_id=root_id,
                    job_id=job_id,
                    project_id=run.project_id,
                    environment=run.environment,
                    policy_revision=max(1, policy_rev),
                    attempt_no=max(1, attempt_no),
                    strategy=strategy,
                    trigger_reason=trigger_reason,
                    state=state,
                    scheduled_at=scheduled_at,
                    source_execution_id=source_execution_id,
                    detail=detail[:256] if detail else None,
                    created_at=now_utc,
                    updated_at=now_utc,
                )
            )
    except IntegrityError:
        return None
    return ar_id


def schedule_auto_recoveries(
    engine,
    *,
    limit: int = 16,
    now: datetime | None = None,
    unverified_grace_seconds: int = UNVERIFIED_GRACE_SECONDS,
) -> int:
    """扫描近期终态异常运行并按作业自动恢复策略排程或触发阻断/预算耗尽告警。

    按 (created_at, id) 游标分批翻页扫描，避免永久跳过记录占满单页造成队头饥饿。
    """
    ex = execution.c
    ar = auto_recovery_attempt.c
    cr = crawl_run.c
    peer = execution.alias("peer").c
    op = run_operation.c

    existing = (
        sa.select(ar.id)
        .where(ar.crawl_run_id == ex.crawl_run_id, ar.source_execution_id == ex.id)
        .exists()
    )
    manual_op_exists = (
        sa.select(op.id)
        .where(
            op.crawl_run_id == ex.crawl_run_id,
            op.kind.in_(("recover", "rerun")),
            op.state.in_(("PENDING", "ACCEPTED")),
        )
        .exists()
    )
    coop_peer_issue = (
        sa.select(peer.id)
        .where(
            peer.crawl_run_id == ex.crawl_run_id,
            ~peer.superseded,
            sa.or_(
                peer.exit_status == "UNVERIFIED",
                peer.evidence_status == "CONFLICT",
                peer.control_status == "failed",
            ),
        )
        .exists()
    )

    with engine_db_lock(engine), engine.connect() as conn:
        now_utc = _db_now(conn, now)
    since = now_utc - timedelta(hours=RECENT_SCAN_HOURS)

    scheduled = 0
    scanned = 0
    cursor_ts: datetime | None = None
    cursor_id: str | None = None
    max_pages = max(1, (MAX_CANDIDATES_PER_TICK + CANDIDATE_PAGE_SIZE - 1) // CANDIDATE_PAGE_SIZE)

    for _ in range(max_pages):
        if scheduled >= limit or scanned >= MAX_CANDIDATES_PER_TICK:
            break
        conds = [
            ~ex.superseded,
            ex.role.in_(("worker", "seeder")),
            ex.created_at >= since,
            cr.snapshot[("auto_recovery_policy", "strategy")].as_string().is_not(None),
            sa.or_(ex.role == "seeder", ex.desired_state != "STOP"),
            sa.or_(
                ex.exit_status == "UNVERIFIED",
                ex.evidence_status == "CONFLICT",
                ex.control_status == "failed",
                sa.and_(ex.control_status == "succeeded", cr.acceptance_status == "FAILED"),
                sa.and_(
                    ex.role == "seeder",
                    sa.or_(
                        ex.control_status == "stopped",
                        ex.exit_status == "NOT_STARTED",
                        coop_peer_issue,
                    ),
                ),
            ),
            ~existing,
            ~manual_op_exists,
        ]
        if cursor_ts is not None and cursor_id is not None:
            conds.append(
                sa.or_(
                    ex.created_at > cursor_ts,
                    sa.and_(ex.created_at == cursor_ts, ex.id > cursor_id),
                )
            )
        page_limit = min(CANDIDATE_PAGE_SIZE, MAX_CANDIDATES_PER_TICK - scanned)
        with engine_db_lock(engine), engine.connect() as conn:
            candidates = conn.execute(
                sa.select(ex.id, ex.crawl_run_id, ex.created_at)
                .select_from(execution.join(crawl_run, cr.id == ex.crawl_run_id))
                .where(*conds)
                .order_by(ex.created_at, ex.id)
                .limit(page_limit)
            ).all()
        if not candidates or len(candidates) == 0:
            break
        scanned += len(candidates)
        last_ts = candidates[-1][2]
        cursor_ts = (
            _utc_now(datetime.fromisoformat(last_ts.replace("Z", "+00:00")))
            if isinstance(last_ts, str)
            else _utc_now(last_ts)
        )
        cursor_id = candidates[-1][0]

        for exec_id, run_id, _ in candidates:
            if scheduled >= limit:
                break
            with engine_db_lock(engine), engine.execution_options(
                isolation_level="READ COMMITTED"
            ).begin() as conn:
                tx_now = _db_now(conn, now)
                run = conn.execute(
                    sa.select(crawl_run).where(crawl_run.c.id == run_id)
                ).one_or_none()
                if run is None or not isinstance(run.snapshot, dict):
                    continue
                snap = run.snapshot
                if snap.get("dry_run") is True:
                    continue
                policy = snap.get("auto_recovery_policy")
                if not isinstance(policy, dict) or not policy.get("enabled"):
                    continue
                job_id = snap.get("job_id")
                if not job_id:
                    continue

                # 统一锁序第一步：先锁 job，避免并发扫描与执行突破预算上限或死锁。
                locked_job = conn.scalar(
                    sa.select(job.c.id).where(job.c.id == job_id).with_for_update()
                )
                if locked_job is None:
                    continue

                # 已存在针对本源执行的自动恢复记录则跳过。
                already = conn.scalar(
                    sa.select(ar.id).where(
                        ar.crawl_run_id == run_id,
                        ar.source_execution_id == exec_id,
                    )
                )
                if already is not None:
                    continue

                if "members" in snap:
                    workers = lock_members(conn, run_id)
                    primary = next((w for w in workers if w.id == exec_id), None)
                else:
                    primary = conn.execute(
                        sa.select(execution).where(ex.id == exec_id).with_for_update()
                    ).one_or_none()
                    workers = [primary] if primary is not None else []
                if primary is None or primary.superseded:
                    continue

                # 若操作人已发起手动恢复/重跑，交由人工流程接管。
                if _has_manual_recovery_op(conn, run_id):
                    continue

                # 硬闸门 1：用户/REPLACE 主动停止绝不自动重启。
                if _has_user_stop_signal(conn, run_id, workers):
                    continue

                is_group = "members" in snap
                # 协作组未全部进入终态或异常态前先等待。
                if is_group and not any(
                    w.exit_status == "UNVERIFIED" or w.evidence_status == "CONFLICT" for w in workers
                ):
                    if any(
                        w.exit_status != "NOT_STARTED" and w.control_status not in TERMINAL
                        for w in workers
                    ):
                        continue

                root_id = snap.get("root_crawl_run_id") or run.id
                chain_used = int(
                    conn.scalar(
                        sa.select(sa.func.count())
                        .select_from(auto_recovery_attempt)
                        .where(
                            ar.root_crawl_run_id == root_id,
                            ar.state.in_(BUDGET_COUNTED_STATES),
                        )
                    )
                    or 0
                )
                next_attempt = chain_used + 1
                max_retries = int(policy.get("max_retries", 2))
                default_strategy = "recover" if policy.get("strategy") == "recover_only" else "rerun"

                # 硬闸门 2：退出未核验（宽限后）/ 证据冲突 / 人工核对未结案。
                unsafe_reason = None
                if any(w.evidence_status == "CONFLICT" for w in workers):
                    unsafe_reason = "evidence_conflict"
                elif _has_open_manual_review_any(conn, run_id, workers):
                    unsafe_reason = "manual_review_open"
                elif any(w.exit_status == "UNVERIFIED" for w in workers):
                    if not _unverified_grace_elapsed(conn, workers, tx_now, unverified_grace_seconds):
                        continue
                    unsafe_reason = "exit_unverified"

                if unsafe_reason is not None:
                    ar_id = _insert_attempt(
                        conn,
                        run=run,
                        root_id=root_id,
                        job_id=job_id,
                        policy=policy,
                        attempt_no=next_attempt,
                        strategy=default_strategy,
                        trigger_reason="unsafe_state",
                        state="BLOCKED",
                        scheduled_at=tx_now,
                        source_execution_id=primary.id,
                        detail=unsafe_reason,
                        now_utc=tx_now,
                    )
                    if ar_id:
                        _audit_auto(
                            conn,
                            strategy=default_strategy,
                            run=run,
                            decision="DENY",
                            reason=unsafe_reason,
                            result="blocked",
                        )
                        alerts.enqueue_auto_recovery_alert(
                            conn,
                            run=run,
                            worker=primary,
                            reason="auto_recovery_blocked",
                            attempt_no=next_attempt,
                            max_retries=max_retries,
                            detail=unsafe_reason,
                            strategy=default_strategy,
                            now=tx_now,
                        )
                        scheduled += 1
                    continue

                # 尚未完成评估/释放结算前暂不调度，等待 evidence/cooperation 落盘验收状态。
                if run.acceptance_status == "PENDING":
                    continue

                # 确认全部成员都处于可判定退出态（VERIFIED 或 NOT_STARTED）。
                if any(w.exit_status not in ("VERIFIED", "NOT_STARTED") for w in workers):
                    continue

                trigger_reason = _classify_failure(run, workers)
                if trigger_reason is None:
                    continue
                retry_on = policy.get("retry_on") or []
                if trigger_reason not in retry_on:
                    continue

                chosen, block_detail = _choose_strategy(conn, run, snap, policy)
                if chosen is None:
                    fallback_strat = default_strategy
                    ar_id = _insert_attempt(
                        conn,
                        run=run,
                        root_id=root_id,
                        job_id=job_id,
                        policy=policy,
                        attempt_no=next_attempt,
                        strategy=fallback_strat,
                        trigger_reason=trigger_reason,
                        state="BLOCKED",
                        scheduled_at=tx_now,
                        source_execution_id=primary.id,
                        detail=block_detail,
                        now_utc=tx_now,
                    )
                    if ar_id:
                        _audit_auto(
                            conn,
                            strategy=fallback_strat,
                            run=run,
                            decision="DENY",
                            reason=block_detail or "unsupported_recovery",
                            result="blocked",
                        )
                        alerts.enqueue_auto_recovery_alert(
                            conn,
                            run=run,
                            worker=primary,
                            reason="auto_recovery_blocked",
                            attempt_no=next_attempt,
                            max_retries=max_retries,
                            detail=block_detail or "unsupported_recovery",
                            strategy=fallback_strat,
                            now=tx_now,
                        )
                        scheduled += 1
                    continue

                # 预算检查：单运行链 max_retries 与作业滑动窗口 window_max_restarts。
                window_seconds = int(policy.get("window_seconds", 3600))
                window_max = int(policy.get("window_max_restarts", 5))
                window_start = tx_now - timedelta(seconds=window_seconds)
                window_used = int(
                    conn.scalar(
                        sa.select(sa.func.count())
                        .select_from(auto_recovery_attempt)
                        .where(
                            ar.job_id == job_id,
                            ar.environment == run.environment,
                            ar.created_at >= window_start,
                            ar.state.in_(BUDGET_COUNTED_STATES),
                        )
                    )
                    or 0
                )
                exhaust_reason = None
                exhaust_detail = None
                if chain_used >= max_retries:
                    exhaust_reason = "max_retries_exceeded"
                    exhaust_detail = f"max_retries_exceeded:{chain_used}/{max_retries}"
                elif window_used >= window_max:
                    exhaust_reason = "window_budget_exceeded"
                    exhaust_detail = f"window_budget_exceeded:{window_used}/{window_max}"

                if exhaust_reason is not None:
                    ar_id = _insert_attempt(
                        conn,
                        run=run,
                        root_id=root_id,
                        job_id=job_id,
                        policy=policy,
                        attempt_no=next_attempt,
                        strategy=chosen,
                        trigger_reason=trigger_reason,
                        state="EXHAUSTED",
                        scheduled_at=tx_now,
                        source_execution_id=primary.id,
                        detail=exhaust_detail,
                        now_utc=tx_now,
                    )
                    if ar_id:
                        _audit_auto(
                            conn,
                            strategy=chosen,
                            run=run,
                            decision="DENY",
                            reason=exhaust_reason,
                            result="exhausted",
                        )
                        alerts.enqueue_auto_recovery_alert(
                            conn,
                            run=run,
                            worker=primary,
                            reason="auto_recovery_exhausted",
                            attempt_no=next_attempt,
                            max_retries=max_retries,
                            detail=exhaust_detail,
                            strategy=chosen,
                            now=tx_now,
                        )
                        scheduled += 1
                    continue

                delay_sec = _compute_backoff_seconds(policy, next_attempt)
                due_at = tx_now + timedelta(seconds=delay_sec)
                ar_id = _insert_attempt(
                    conn,
                    run=run,
                    root_id=root_id,
                    job_id=job_id,
                    policy=policy,
                    attempt_no=next_attempt,
                    strategy=chosen,
                    trigger_reason=trigger_reason,
                    state="SCHEDULED",
                    scheduled_at=due_at,
                    source_execution_id=primary.id,
                    detail=f"backoff:{delay_sec}s",
                    now_utc=tx_now,
                )
                if ar_id:
                    scheduled += 1
        if len(candidates) < page_limit:
            break
    return scheduled


def _validate_auto_platform(conn, run, ar_row):
    """在已持有 job 与 auto_recovery_attempt 锁的前提下按规范锁序核验平台前置条件（无外部 I/O）。"""
    if "members" in run.snapshot:
        workers = lock_members(conn, run.id)
        worker = next((m for m in workers if m.id == ar_row.source_execution_id), None)
        if worker is None:
            raise Blocked("stale_execution")
        start = lock_intent(conn, worker.id, "START")
    else:
        worker, start = lock_attempt(conn, ar_row.source_execution_id)
        workers = [worker]
    if worker.superseded or worker.crawl_run_id != run.id:
        raise Blocked("stale_execution")
    if _has_manual_recovery_op(conn, run.id):
        raise Blocked("superseded_by_operator")

    if _has_user_stop_signal(conn, run.id, workers):
        raise Blocked("user_stopped")
    if _has_open_manual_review_any(conn, run.id, workers):
        raise Blocked("manual_review_open")

    snapshot = effective(run.snapshot, worker.id, worker.control_run_id, worker.recovery)
    dep = snapshot["deployment"]
    if (
        not supports_operation(run.snapshot, ar_row.strategy)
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

    if "members" in run.snapshot:
        if any(
            m.exit_status not in ("VERIFIED", "NOT_STARTED") or m.evidence_status == "CONFLICT"
            for m in workers
        ):
            raise Blocked("exit_unverified")
        for m in workers:
            if m.exit_status == "VERIFIED":
                m_start = start if m.id == worker.id else lock_intent(conn, m.id, "START")
                if m_start.phase != "CONFIRMED":
                    raise Blocked("exit_unverified")
    elif (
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
    if ar_row.strategy == "recover":
        if snapshot.get("spider_kind") == "PythonScript":
            if worker.control_status not in ("failed", "stopped") or worker.evidence_status != "CONFIRMED":
                raise Blocked("previous_unverified")
            mode = snapshot.get("recovery_mode", "none")
            caps = snapshot.get("capabilities") or {}
            if (
                mode != "file_cursor"
                or mode not in entry.recovery_modes
                or caps.get("checkpoint_mode") != "file_cursor"
            ):
                raise Blocked("unsupported_recovery")
            from strider_console.services import checkpoints

            cp, cp_err = checkpoints.resolve_recoverable_checkpoint(
                conn, run.id, up_to_attempt=worker.attempt
            )
            if cp is None and cp_err != "checkpoint_unobserved":
                raise Blocked(cp_err or "checkpoint_missing")
            ctx.update(
                previous=worker,
                prev_start=start,
                prev_snapshot=snapshot,
                is_script_checkpoint=True,
                script_checkpoint=cp,
                needs_live_checkpoint_probe=(cp_err == "checkpoint_unobserved"),
            )
            return ctx
        mode = snapshot["recovery_mode"]
        plan = snapshot.get("recovery_plan")
        if mode not in entry.recovery_modes or not valid_recovery_plan(plan) or plan["mode"] != mode:
            raise Blocked("unsupported_recovery")
        ctx.update(
            previous=worker,
            prev_start=start,
            prev_snapshot=snapshot,
            is_script_checkpoint=False,
        )
    return ctx


def _mark_attempt_blocked_or_cancelled(
    conn,
    ar_row,
    run,
    worker,
    reason: str,
    *,
    now_utc: datetime,
) -> None:
    policy = run.snapshot.get("auto_recovery_policy") or {}
    max_retries = int(policy.get("max_retries", 2))
    if reason in ("stale_execution", "superseded_by_operator", "user_stopped"):
        conn.execute(
            auto_recovery_attempt.update()
            .where(auto_recovery_attempt.c.id == ar_row.id)
            .values(state="CANCELLED", detail=reason[:256], updated_at=now_utc)
        )
        _audit_auto(
            conn,
            strategy=ar_row.strategy,
            run=run,
            decision="DENY",
            reason=reason,
            result="cancelled",
        )
        return
    conn.execute(
        auto_recovery_attempt.update()
        .where(auto_recovery_attempt.c.id == ar_row.id)
        .values(state="BLOCKED", detail=reason[:256], updated_at=now_utc)
    )
    _audit_auto(
        conn,
        strategy=ar_row.strategy,
        run=run,
        decision="DENY",
        reason=reason,
        result="blocked",
    )
    if worker is not None:
        alerts.enqueue_auto_recovery_alert(
            conn,
            run=run,
            worker=worker,
            reason="auto_recovery_blocked",
            attempt_no=ar_row.attempt_no,
            max_retries=max_retries,
            detail=reason,
            strategy=ar_row.strategy,
            now=now_utc,
        )


def _execute_one(engine, control, ar_id: str, job_id: str, now: datetime | None) -> bool:
    ar = auto_recovery_attempt.c

    # 阶段 1：短事务认领到期排程、预检平台前提并生成只读核对计划（无外部 I/O）。
    plan = None
    with engine_db_lock(engine), engine.execution_options(
        isolation_level="READ COMMITTED"
    ).begin() as conn:
        now_utc = _db_now(conn, now)
        stale_before = now_utc - timedelta(seconds=STALE_EXECUTING_SECONDS)
        locked_job = conn.scalar(
            sa.select(job.c.id).where(job.c.id == job_id).with_for_update()
        )
        if locked_job is None:
            return False
        row = conn.execute(
            sa.select(auto_recovery_attempt)
            .where(
                ar.id == ar_id,
                sa.or_(
                    sa.and_(ar.state == "SCHEDULED", ar.scheduled_at <= now_utc),
                    sa.and_(ar.state == "EXECUTING", ar.updated_at <= stale_before),
                ),
            )
            .with_for_update(skip_locked=True)
        ).one_or_none()
        if row is None:
            return False
        run = conn.execute(
            sa.select(crawl_run).where(crawl_run.c.id == row.crawl_run_id)
        ).one_or_none()
        if run is None:
            conn.execute(
                auto_recovery_attempt.update()
                .where(ar.id == row.id)
                .values(state="CANCELLED", detail="run_missing", updated_at=now_utc)
            )
            return False

        precheck_error = None
        worker_for_alert = None
        try:
            ctx = _validate_auto_platform(conn, run, row)
            worker_for_alert = ctx["worker"]
        except Blocked as exc:
            precheck_error = str(exc)
        except resources.NotReady:
            precheck_error = "deployment_not_ready"

        if precheck_error is not None:
            if worker_for_alert is None:
                worker_for_alert = conn.execute(
                    sa.select(execution).where(execution.c.id == row.source_execution_id)
                ).one_or_none()
            _mark_attempt_blocked_or_cancelled(
                conn, row, run, worker_for_alert, precheck_error, now_utc=now_utc
            )
            return True

        prev_updated = (
            _utc_now(datetime.fromisoformat(row.updated_at.replace("Z", "+00:00")))
            if isinstance(row.updated_at, str)
            else _utc_now(row.updated_at)
        )
        claimed_at = (
            now_utc + timedelta(microseconds=1) if now_utc == prev_updated else now_utc
        )
        conn.execute(
            auto_recovery_attempt.update()
            .where(ar.id == row.id)
            .values(state="EXECUTING", updated_at=claimed_at)
        )
        plan = {
            "ar_id": row.id,
            "job_id": job_id,
            "crawl_run_id": run.id,
            "strategy": row.strategy,
            "initial_claim_epoch": ctx["start"].claim_epoch,
            "target_id": ctx["target"].id,
            "claimed_updated_at": claimed_at,
        }
        if row.strategy == "recover":
            plan.update(
                previous_id=ctx["previous"].id,
                previous_control_run_id=ctx["previous"].control_run_id,
                previous_owner_epoch=ctx["previous"].owner_epoch,
                previous_start_digest=ctx["prev_start"].request_digest,
                prev_snapshot=ctx["prev_snapshot"],
                is_script_checkpoint=bool(ctx.get("is_script_checkpoint")),
                needs_live_checkpoint_probe=bool(ctx.get("needs_live_checkpoint_probe")),
            )
        else:
            runtime_id = new_control_run_id(
                directive_kind="dry_run" if run.snapshot.get("dry_run") is True else None
            )
            rerun_snapshot, _ = _build_rerun_snapshot(run, ctx["target"], ctx["entry"], runtime_id)
            plan.update(
                rerun_runtime_id=runtime_id,
                rerun_snapshot=rerun_snapshot,
            )

    # 阶段 2：事务外只读核验控制端与业务存储（零 DB 锁）。
    external_error = None
    external_data = {}
    try:
        route = control.routes.get(plan["target_id"])
        if route is None:
            raise Unavailable("route_unavailable")
        if plan["strategy"] == "recover":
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
                facts = _fetch_business_facts(route, plan["prev_snapshot"])
                external_data = {
                    "prev_record": prev_record,
                    "prev_current": prev_current,
                    "facts": facts,
                }
        else:
            control.bind(plan["rerun_snapshot"], sending=True).store.redis_client.close()
            facts = _fetch_business_facts(route, plan["rerun_snapshot"])
            external_data = {"facts": facts}
    except Blocked as exc:
        external_error = str(exc)
    except (Unavailable, IoDeadlineExceeded, RedisError):
        external_error = "deployment_not_ready"

    # 阶段 3：短事务按规范锁序重新核验并原子提交恢复/重跑（带 claimed_updated_at 接管栅栏）。
    with engine_db_lock(engine), engine.execution_options(
        isolation_level="READ COMMITTED"
    ).begin() as conn:
        now_utc = _db_now(conn, now)
        locked_job = conn.scalar(
            sa.select(job.c.id).where(job.c.id == job_id).with_for_update()
        )
        if locked_job is None:
            return False
        row = conn.execute(
            sa.select(auto_recovery_attempt)
            .where(
                ar.id == plan["ar_id"],
                ar.state == "EXECUTING",
                ar.updated_at == plan["claimed_updated_at"],
            )
            .with_for_update(skip_locked=True)
        ).one_or_none()
        if row is None:
            return False
        run = conn.execute(
            sa.select(crawl_run).where(crawl_run.c.id == row.crawl_run_id)
        ).one()
        worker_for_alert = conn.execute(
            sa.select(execution).where(execution.c.id == row.source_execution_id)
        ).one_or_none()

        if external_error is not None:
            _mark_attempt_blocked_or_cancelled(
                conn, row, run, worker_for_alert, external_error, now_utc=now_utc
            )
            return True

        try:
            with conn.begin_nested():
                ctx = _validate_auto_platform(conn, run, row)
                if ctx["start"].claim_epoch != plan["initial_claim_epoch"]:
                    raise Blocked("stale_execution")
                worker = ctx["worker"]
                if row.strategy == "recover":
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
                        trigger_id = run.trigger_id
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
                            prev_snapshot, "exec_" + uuid4().hex, "run_" + uuid4().hex, recovery
                        )
                        attempt = worker.attempt + 1
                        trigger_id = run.trigger_id
                else:
                    new, all_keys = _materialize_rerun_snapshot(
                        conn, run, ctx["target"], ctx["entry"], plan["rerun_runtime_id"]
                    )
                    if _business_keys(all_keys) != _business_keys(
                        plan["rerun_snapshot"]["resource_keys"]
                    ):
                        raise Blocked("resource_changed")
                    new["root_crawl_run_id"] = row.root_crawl_run_id
                    generations = resources.reserve(conn, new["job_id"], all_keys)
                    _validate_business_facts(conn, new, external_data["facts"], fresh=True)
                    response = {
                        "decision": "ACCEPTED",
                        "source": "auto_recovery",
                        "parent_run_id": run.id,
                        "root_crawl_run_id": row.root_crawl_run_id,
                        "auto_recovery_attempt_id": row.id,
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
                            trigger_key="auto_recovery:" + row.id,
                            source="auto_recovery",
                            caller=SYSTEM_CALLER,
                            decision="ACCEPTED",
                            request_digest=request_digest(
                                {"auto_recovery_id": row.id, "parent_run_id": run.id}
                            ),
                            response=response,
                        )
                    )
                    attempt = 1
                    trigger_id = response["trigger_id"]

                persist_start(conn, new, "start_" + uuid4().hex, attempt=attempt)
                if attempt == 1:
                    for m in new.get("members", [])[1:]:
                        persist_start(conn, member_snapshot(new, m), f"start_{uuid4().hex}")
                attach_claims(conn, new["crawl_run_id"], new["execution_id"], generations, attempt)
        except Blocked as exc:
            reason = str(exc)
        except resources.Busy:
            reason = "resource_busy"
        except (resources.NotReady, Unavailable):
            reason = "deployment_not_ready"
        else:
            conn.execute(
                auto_recovery_attempt.update()
                .where(ar.id == row.id)
                .values(
                    state="ACCEPTED",
                    target_execution_id=new["execution_id"],
                    target_crawl_run_id=new["crawl_run_id"],
                    updated_at=now_utc,
                )
            )
            _audit_auto(
                conn,
                strategy=row.strategy,
                run=run,
                decision="ALLOW",
                reason=row.trigger_reason,
                result="accepted",
                trigger_id=trigger_id,
            )
            return True

        _mark_attempt_blocked_or_cancelled(
            conn, row, run, worker_for_alert, reason, now_utc=now_utc
        )
        return True


def execute_due_auto_recoveries(
    engine, control, *, limit: int = 8, now: datetime | None = None
) -> int:
    """领取到期的自动恢复排程，按三阶段短事务提交恢复或重跑。"""
    ar = auto_recovery_attempt.c

    with engine_db_lock(engine), engine.connect() as conn:
        now_utc = _db_now(conn, now)
        stale_before = now_utc - timedelta(seconds=STALE_EXECUTING_SECONDS)
        candidates = conn.execute(
            sa.select(ar.id, ar.job_id)
            .where(
                sa.or_(
                    sa.and_(ar.state == "SCHEDULED", ar.scheduled_at <= now_utc),
                    sa.and_(ar.state == "EXECUTING", ar.updated_at <= stale_before),
                )
            )
            .order_by(ar.scheduled_at, ar.id)
            .limit(limit)
        ).all()

    handled = 0
    for ar_id, job_id in candidates:
        if _execute_one(engine, control, ar_id, job_id, now):
            handled += 1
    return handled


def process_auto_recovery(
    engine,
    control,
    *,
    now: datetime | None = None,
    unverified_grace_seconds: int = UNVERIFIED_GRACE_SECONDS,
) -> dict[str, int]:
    """维护周期入口：先扫描排程，再执行到期自动恢复。"""
    scheduled = schedule_auto_recoveries(
        engine, now=now, unverified_grace_seconds=unverified_grace_seconds
    )
    executed = execute_due_auto_recoveries(engine, control, now=now)
    return {"scheduled": scheduled, "executed": executed}

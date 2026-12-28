"""单槽合并等待（COALESCE_ONE）与停旧启新（REPLACE）后台安全晋升器。

严格遵守全局锁序：job -> pending_trigger -> execution(按 id) -> dispatch_outbox -> resource_claim；
绝不强抢任何未释放的 resource_claim，遇到 UNVERIFIED / CONFLICT / manual_review 或超时即保守中止。
"""

import time

import sqlalchemy as sa

from strider_console.manifest import ManifestError
from strider_console.models import (
    deployment,
    job,
    pending_trigger,
    resource_claim,
)
from strider_console.services.pending import expiry, record_terminal_block, selected_trigger
from strider_console.services.resources import job_slot
from strider_console.services.snapshots import request_digest
from strider_console.services.stops import lock_members
from strider_console.services.triggers import (
    _worker_has_open_manual_review,
    decide,
    is_mysql_deadlock,
)

pt = pending_trigger.c
TRANSIENT_BLOCK_REASONS = frozenset(
    {
        "job_overlap",
        "resource_busy",
        "node_quota",
        "node_unavailable",
        "insufficient_slots",
        "project_quota_exceeded",
        "all_nodes_stale",
    }
)


def _advance_one(conn, pending_id: str, job_id: str) -> dict | None:
    # 1. 先锁 job 再锁 pending_trigger，与触发和恢复路径保持完全一致的锁序。
    current = conn.execute(
        sa.select(job).where(job.c.id == job_id).with_for_update(skip_locked=True)
    ).one_or_none()
    if current is None:
        return None
    row = conn.execute(
        sa.select(pending_trigger)
        .where(pt.id == pending_id, pt.active_slot == job_id)
        .with_for_update()
    ).one_or_none()
    if row is None:
        return None
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == current.deployment_id)
    ).one()
    now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))

    if target.environment != row.environment:
        return record_terminal_block(
            conn, current, row, state="ABORTED", reason="schedule_scope_changed", now=now
        )

    # 2. REPLACE 模式强守卫：旧运行必须全员达到 VERIFIED/NOT_STARTED 且无冲突/人工核对。
    if row.mode == "REPLACE" and row.target_run_id:
        workers = lock_members(conn, row.target_run_id)
        if any(_worker_has_open_manual_review(conn, w) for w in workers):
            return record_terminal_block(
                conn,
                current,
                row,
                state="ABORTED",
                reason="old_run_manual_review",
                now=now,
                blocked_by=row.target_run_id,
            )
        if any(w.evidence_status == "CONFLICT" for w in workers):
            return record_terminal_block(
                conn,
                current,
                row,
                state="ABORTED",
                reason="old_run_conflict",
                now=now,
                blocked_by=row.target_run_id,
            )
        if any(w.exit_status == "UNVERIFIED" for w in workers):
            return record_terminal_block(
                conn,
                current,
                row,
                state="ABORTED",
                reason="old_run_unverified",
                now=now,
                blocked_by=row.target_run_id,
            )
    selected = selected_trigger(conn, row)
    now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
    stop = expiry(row, selected, now)
    if stop:
        return record_terminal_block(
            conn, current, row, state=stop[0], reason=stop[1], now=now,
            blocked_by=row.target_run_id,
        )
    if row.mode == "REPLACE" and (not row.target_run_id or not workers or any(
        w.exit_status not in ("VERIFIED", "NOT_STARTED") for w in workers
    )):
        conn.execute(pending_trigger.update().where(pt.id == row.id).values(updated_at=now))
        return None

    # 3. 核对作业计算槽是否已由旧运行自然释放（绝不强抢）。
    holder = conn.scalar(
        sa.select(resource_claim.c.crawl_run_id).where(
            resource_claim.c.resource_key == job_slot(current.id)
        )
    )
    if holder is not None:
        conn.execute(pending_trigger.update().where(pt.id == row.id).values(updated_at=now))
        return None

    # 4. 在保存点内按标准 decide() 晋升；临时共享资源/配额阻塞时回滚保存点继续等待至 deadline。
    tkey = f"pending:{row.id}"
    digest = request_digest({"pending_id": row.id, "parameters": row.supplied_parameters})
    sp = conn.begin_nested()
    try:
        res = decide(
            conn,
            current,
            target,
            trigger_key=tkey,
            digest=digest,
            caller=row.caller,
            supplied=row.supplied_parameters or {},
            allow_queue=False,
            respect_pending=False,
            source_override=row.source,
            scheduled_at=selected.scheduled_at,
            schedule_info=selected.response.get("schedule"),
            selected_trigger_id=selected.id,
            # 旧版未合并槽只存参数增量，仍须叠加作业参数。新意图已经冻结全部参数。
            frozen_parameters=selected.response.get("selected_trigger_id") == selected.id,
        )
    except ManifestError:
        sp.rollback()
        return record_terminal_block(
            conn, current, row, state="ABORTED", reason="invalid_job_parameters", now=now
        )
    except Exception:
        sp.rollback()
        raise

    # 等待资源锁可能跨过截止。撤销保存点内的 Run、START、触发记录和占用。
    now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
    stop = expiry(row, selected, now)
    if stop:
        sp.rollback()
        return record_terminal_block(
            conn, current, row, state=stop[0], reason=stop[1], now=now, blocked_by=row.target_run_id
        )
    if res["decision"] == "ACCEPTED":
        sp.commit()
        conn.execute(
            pending_trigger.update()
            .where(pt.id == row.id)
            .values(
                state="PROMOTED",
                active_slot=None,
                promoted_trigger_id=res["trigger_id"],
                promoted_run_id=res["crawl_run_id"],
                updated_at=now,
            )
        )
        return res

    if res.get("reason") in TRANSIENT_BLOCK_REASONS:
        sp.rollback()
        conn.execute(pending_trigger.update().where(pt.id == row.id).values(updated_at=now))
        return None

    sp.commit()
    conn.execute(
        pending_trigger.update()
        .where(pt.id == row.id)
        .values(
            state="ABORTED",
            active_slot=None,
            abort_reason=res.get("reason") or "promote_blocked",
            updated_at=now,
        )
    )
    return res


def promote(engine, *, limit: int = 32) -> list[dict]:
    with engine.connect() as conn:
        candidates = conn.execute(
            sa.select(pt.id, pt.job_id)
            .where(pt.active_slot.is_not(None))
            .order_by(pt.updated_at, pt.id)
            .limit(limit)
        ).all()
    results: list[dict] = []
    for pending_id, job_id in candidates:
        for attempt in range(4):
            try:
                with engine.execution_options(isolation_level="READ COMMITTED").begin() as conn:
                    outcome = _advance_one(conn, pending_id, job_id)
                break
            except sa.exc.OperationalError as exc:
                if attempt < 3 and is_mysql_deadlock(exc):
                    time.sleep(0.01 * (attempt + 1))
                    continue
                raise
        if outcome is not None:
            results.append(outcome)
    return results

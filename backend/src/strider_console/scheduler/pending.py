"""单槽合并等待（COALESCE_ONE）与停旧启新（REPLACE）后台安全晋升器。

严格遵守全局锁序：job -> pending_trigger -> execution(按 id) -> dispatch_outbox -> resource_claim；
绝不强抢任何未释放的 resource_claim，遇到 UNVERIFIED / CONFLICT / manual_review 或超时即保守中止。
"""

from datetime import datetime
import time
from uuid import uuid4

import sqlalchemy as sa

from strider_console.manifest import ManifestError
from strider_console.models import (
    deployment,
    job,
    pending_trigger,
    resource_claim,
    trigger_record,
)
from strider_console.services import alerts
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


def _record_terminal_block(
    conn,
    current,
    target,
    row,
    *,
    state: str,
    reason: str,
    now,
    blocked_by: str | None = None,
) -> dict:
    response = {
        "project_id": current.project_id,
        "environment": row.environment,
        "job_id": current.id,
        "trigger_id": f"tr_{uuid4().hex}",
        "crawl_run_id": None,
        "decision": "BLOCKED",
        "reason": reason,
        "pending_trigger_id": row.id,
        **({"blocked_by": blocked_by} if blocked_by else {}),
    }
    trigger_key = f"pending:{row.id}:{state.lower()}"
    digest = request_digest({"pending_id": row.id, "state": state, "reason": reason})
    conn.execute(
        trigger_record.insert().values(
            id=response["trigger_id"],
            job_id=current.id,
            trigger_key=trigger_key,
            source=row.source,
            caller=row.caller,
            request_digest=digest,
            scheduled_at=None,
            decision="BLOCKED",
            reason=reason,
            blocked_by=blocked_by,
            response=response,
        )
    )
    conn.execute(
        pending_trigger.update()
        .where(pt.id == row.id)
        .values(
            state=state,
            active_slot=None,
            abort_reason=reason,
            updated_at=now,
        )
    )
    if row.mode == "REPLACE" and reason in (
        "old_run_manual_review",
        "old_run_conflict",
        "old_run_unverified",
        "replace_timeout",
    ):
        alerts.enqueue_replace_abort_alert(
            conn,
            current_job=current,
            environment=row.environment,
            target_run_id=blocked_by or row.target_run_id,
            pending_trigger_id=row.id,
            abort_reason=reason,
            now=now if isinstance(now, datetime) else None,
        )
    return response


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
        return _record_terminal_block(
            conn, current, target, row, state="ABORTED", reason="schedule_scope_changed", now=now
        )

    # 2. REPLACE 模式强守卫：旧运行必须全员达到 VERIFIED/NOT_STARTED 且无冲突/人工核对。
    if row.mode == "REPLACE" and row.target_run_id:
        workers = lock_members(conn, row.target_run_id)
        if any(_worker_has_open_manual_review(conn, w) for w in workers):
            return _record_terminal_block(
                conn,
                current,
                target,
                row,
                state="ABORTED",
                reason="old_run_manual_review",
                now=now,
                blocked_by=row.target_run_id,
            )
        if any(w.evidence_status == "CONFLICT" for w in workers):
            return _record_terminal_block(
                conn,
                current,
                target,
                row,
                state="ABORTED",
                reason="old_run_conflict",
                now=now,
                blocked_by=row.target_run_id,
            )
        if any(w.exit_status == "UNVERIFIED" for w in workers):
            return _record_terminal_block(
                conn,
                current,
                target,
                row,
                state="ABORTED",
                reason="old_run_unverified",
                now=now,
                blocked_by=row.target_run_id,
            )
        if now >= row.deadline_at:
            return _record_terminal_block(
                conn,
                current,
                target,
                row,
                state="EXPIRED",
                reason="replace_timeout",
                now=now,
                blocked_by=row.target_run_id,
            )
        if not workers or any(w.exit_status not in ("VERIFIED", "NOT_STARTED") for w in workers):
            conn.execute(pending_trigger.update().where(pt.id == row.id).values(updated_at=now))
            return None
    else:
        if now >= row.deadline_at:
            return _record_terminal_block(
                conn, current, target, row, state="EXPIRED", reason="wait_timeout", now=now
            )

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
        )
    except ManifestError:
        sp.rollback()
        return _record_terminal_block(
            conn, current, target, row, state="ABORTED", reason="invalid_job_parameters", now=now
        )
    except Exception:
        sp.rollback()
        raise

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

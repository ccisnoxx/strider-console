"""只消费平台已存事实。状态跃迁和待送通知一起提交，HTTP 不占用事务。"""

import http.client
import json
import logging
import re
import threading
import time
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.dialects.mysql import insert

from strider_console.models import (
    account,
    alert_notification,
    alert_state,
    auto_recovery_attempt,
    crawl_run,
    execution,
    job,
    run_event,
    trigger_record,
)
from strider_console.services.resources import job_slot, original_claims
from strider_console.services.stops import TERMINAL

log = logging.getLogger(__name__)
NOW = sa.func.utc_timestamp(6)
START_TIMEOUT = timedelta(seconds=60)
DEFAULT_AM_RESYNC_INTERVAL_SEC = 60.0
DEFAULT_AM_ALERT_TTL_SEC = 240.0
DEFAULT_AM_RESOLVED_WINDOW_SEC = 180.0
ALERT_CONDITION_SCHEMA_VERSION = 2
MAX_ALERT_DELIVERY_ATTEMPTS = 8
MAX_ALERT_RETRY_DELAY_SEC = 3600


def _engine_db_lock(engine):
    # 懒加载避免 Web 进程只读读取告警元信息时拉入 dispatcher 与控制派发模块。
    from strider_console.dispatcher.isolation import engine_db_lock

    return engine_db_lock(engine)


def _iso_utc(dt: datetime) -> str:
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC).replace(tzinfo=None)
    return dt.isoformat() + "Z"


def _parse_iso_utc(raw: str | None) -> datetime | None:
    if not isinstance(raw, str) or not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        return parsed.astimezone(UTC).replace(tzinfo=None)
    return parsed


def _verdicts(conn, worker, acceptance):
    # 无新结论时不恢复旧告警。例如排队中的重试不能证明上次故障已修复。
    verdicts = {}
    due = None
    if (
        worker.desired_state == "RUN"
        and worker.exit_status != "NOT_STARTED"
        and worker.control_status not in TERMINAL
        and worker.activation_stage != "activated"
    ):
        deadline = worker.created_at + START_TIMEOUT
        if worker.checked_at < deadline:
            due = deadline
        else:
            verdicts["start_overdue"] = True
    else:
        verdicts["start_overdue"] = False

    if worker.control_status == "failed":
        verdicts["run_failed"] = True
    if worker.exit_status in ("UNVERIFIED", "VERIFIED"):
        verdicts["exit_unverified"] = worker.exit_status == "UNVERIFIED"
    if worker.control_status == "succeeded" and worker.exit_status == "VERIFIED":
        verdicts["run_failed"] = False
        if acceptance in ("FAILED", "UNKNOWN", "PASSED", "NOT_CONFIGURED"):
            verdicts["delivery_abnormal"] = acceptance in ("FAILED", "UNKNOWN")
    elif worker.exit_status == "VERIFIED" and worker.control_status in ("failed", "stopped"):
        # 控制失败不等于写入失败；只在同代回执另有明确异常时同时报告交付。
        # 先排序定位主键，避免 MySQL 把旧库存大数组带进排序缓冲区。
        latest_id = (
            sa.select(run_event.c.id)
            .where(
                run_event.c.execution_id == worker.id,
                run_event.c.owner_epoch == worker.owner_epoch,
                run_event.c.source == "assessment",
            )
            .order_by(run_event.c.event_key.desc())
            .limit(1)
            .correlate(None)
            .scalar_subquery()
        )
        delivery = conn.scalar(
            sa.select(run_event.c.payload["delivery_status"].as_string())
            .where(run_event.c.id == latest_id)
        )
        if delivery in ("failed", "partial_failure", "uncertain", "incomplete"):
            verdicts["delivery_abnormal"] = True
    return verdicts, due


def _is_v2_entry(entry) -> bool:
    if not isinstance(entry, dict):
        return False
    if entry.get("schema_version") != ALERT_CONDITION_SCHEMA_VERSION:
        return False
    payload = entry.get("payload")
    if not isinstance(payload, dict) or not str(payload.get("project_id") or "").strip():
        return False
    if bool(entry.get("active", False)):
        starts_at = entry.get("starts_at") or payload.get("starts_at")
        if _parse_iso_utc(starts_at) is None:
            return False
    return True


def _notif_generation(payload: dict) -> int | None:
    raw = payload.get("job_generation")
    if isinstance(raw, bool) or raw is None:
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _recover_legacy_entry(
    conn,
    job_id: str,
    environment: str,
    reason: str,
    entry: dict,
    *,
    now_utc: datetime,
) -> tuple[dict, str]:
    """将旧版 {generation, active} 告警状态升级为 v2 结构，优先从历史通知与运行事实恢复身份与首次触发时间。"""
    if _is_v2_entry(entry):
        return entry, "already_v2"

    raw_gen = entry.get("generation", 0) if isinstance(entry, dict) else 0
    if isinstance(raw_gen, bool) or not isinstance(raw_gen, (int, str)):
        generation: int | None = None
    elif isinstance(raw_gen, str):
        stripped = raw_gen.strip()
        generation = int(stripped) if stripped.isdecimal() else None
    else:
        generation = raw_gen if raw_gen >= 0 else None
    is_active = bool(entry.get("active", False)) if isinstance(entry, dict) else False
    if generation is None:
        incomplete = {
            **(entry if isinstance(entry, dict) else {}),
            "active": is_active,
            "migration_status": "incomplete",
            "migration_error": "invalid_generation",
        }
        return incomplete, "incomplete"
    raw_payload = entry.get("payload") if isinstance(entry, dict) else None
    payload: dict = dict(raw_payload) if isinstance(raw_payload, dict) else {}

    # 1. 优先从历史 alert_notification 恢复原始 payload、project_id 与首次触发时间；
    #    严格按 job_generation <= 当前代次过滤，且禁止跨已结束周期复用旧 firing 或拿 resolved 时间冒充 starts_at。
    notif_rows = conn.execute(
        sa.select(alert_notification.c.payload)
        .where(
            alert_notification.c.job_id == job_id,
            alert_notification.c.environment == environment,
            alert_notification.c.reason == reason,
        )
        .order_by(alert_notification.c.id.desc())
        .limit(10)
    ).scalars().all()
    notif_payloads = [p for p in notif_rows if isinstance(p, dict)]
    eligible_notifs = [
        p for p in notif_payloads if (ng := _notif_generation(p)) is None or ng <= generation
    ]
    latest_notif = eligible_notifs[0] if eligible_notifs else None

    cycle_firing_notif: dict | None = None
    cycle_resolved_notif: dict | None = None
    preceding_firing_notif: dict | None = None
    if is_active:
        if latest_notif is not None and latest_notif.get("transition") == "firing":
            cycle_firing_notif = latest_notif
            for field, value in cycle_firing_notif.items():
                if field not in payload or payload[field] in (None, ""):
                    payload[field] = value
        else:
            # 最新通知不是 firing（例如旧周期已 resolved 而本代 firing 通知缺失）：只继承任务级 project_id，不串用旧周期时间与运行 ID。
            if not str(payload.get("project_id") or "").strip():
                for notif in eligible_notifs:
                    proj = notif.get("project_id")
                    if isinstance(proj, str) and proj.strip():
                        payload["project_id"] = proj.strip()
                        break
    else:
        if latest_notif is not None and latest_notif.get("transition") == "resolved":
            cycle_resolved_notif = latest_notif
            for notif in eligible_notifs[1:]:
                if notif.get("transition") == "firing":
                    preceding_firing_notif = notif
                break
            for src in (cycle_resolved_notif, preceding_firing_notif):
                if not isinstance(src, dict):
                    continue
                for field, value in src.items():
                    if field not in payload or payload[field] in (None, ""):
                        payload[field] = value
        else:
            if not str(payload.get("project_id") or "").strip():
                for notif in eligible_notifs:
                    proj = notif.get("project_id")
                    if isinstance(proj, str) and proj.strip():
                        payload["project_id"] = proj.strip()
                        break

    starts_at = None
    if is_active:
        start_candidates = (
            entry.get("starts_at") if isinstance(entry, dict) else None,
            payload.get("starts_at"),
            cycle_firing_notif.get("starts_at") if cycle_firing_notif else None,
            cycle_firing_notif.get("checked_at") if cycle_firing_notif else None,
        )
    else:
        start_candidates = (
            entry.get("starts_at") if isinstance(entry, dict) else None,
            payload.get("starts_at"),
            cycle_resolved_notif.get("starts_at") if cycle_resolved_notif else None,
            preceding_firing_notif.get("starts_at") if preceding_firing_notif else None,
            preceding_firing_notif.get("checked_at") if preceding_firing_notif else None,
        )
    for candidate in start_candidates:
        if _parse_iso_utc(candidate) is not None:
            starts_at = candidate
            break

    resolved_at = None
    if not is_active:
        for candidate in (
            entry.get("resolved_at") if isinstance(entry, dict) else None,
            payload.get("resolved_at"),
            cycle_resolved_notif.get("resolved_at") if cycle_resolved_notif else None,
            cycle_resolved_notif.get("checked_at") if cycle_resolved_notif else None,
        ):
            if _parse_iso_utc(candidate) is not None:
                resolved_at = candidate
                break

    # 2. 优先用主键查 job.project_id；仅在仍缺少 project_id 或活跃告警缺少时间/运行线索时再走索引化的 crawl_run 回查。
    if not str(payload.get("project_id") or "").strip():
        job_project = conn.scalar(sa.select(job.c.project_id).where(job.c.id == job_id))
        if isinstance(job_project, str) and job_project.strip():
            payload["project_id"] = job_project.strip()

    need_project = not str(payload.get("project_id") or "").strip()
    need_active_facts = is_active and (starts_at is None or not payload.get("crawl_run_id"))
    if need_project or need_active_facts:
        where_clauses = [
            trigger_record.c.job_id == job_id,
            trigger_record.c.decision == "ACCEPTED",
            crawl_run.c.environment == environment,
        ]
        resolved_project = str(payload.get("project_id") or "").strip()
        if resolved_project:
            where_clauses.append(crawl_run.c.project_id == resolved_project)
        latest_run = conn.execute(
            sa.select(
                crawl_run.c.id.label("run_id"),
                crawl_run.c.project_id,
                crawl_run.c.acceptance_status,
                crawl_run.c.created_at.label("run_created_at"),
                execution.c.id.label("exec_id"),
                execution.c.owner_epoch,
                execution.c.control_status,
                execution.c.exit_status,
                execution.c.observed_at,
                execution.c.created_at.label("exec_created_at"),
            )
            .select_from(
                crawl_run.join(trigger_record, crawl_run.c.trigger_id == trigger_record.c.id).outerjoin(
                    execution,
                    sa.and_(execution.c.crawl_run_id == crawl_run.c.id, ~execution.c.superseded),
                )
            )
            .where(*where_clauses)
            .order_by(
                crawl_run.c.created_at.desc(),
                crawl_run.c.id.desc(),
                execution.c.id.asc(),
            )
            .limit(1)
        ).first()
        if latest_run is not None:
            if not str(payload.get("project_id") or "").strip() and latest_run.project_id:
                payload["project_id"] = latest_run.project_id
            payload.setdefault("crawl_run_id", latest_run.run_id)
            if latest_run.exec_id is not None:
                payload.setdefault("execution_id", latest_run.exec_id)
            if latest_run.owner_epoch is not None:
                payload.setdefault("owner_epoch", latest_run.owner_epoch)
            if latest_run.control_status is not None:
                payload.setdefault("control_status", latest_run.control_status)
            if latest_run.exit_status is not None:
                payload.setdefault("exit_status", latest_run.exit_status)
            payload.setdefault("acceptance_status", latest_run.acceptance_status)
            if is_active and starts_at is None:
                anchor = latest_run.observed_at or latest_run.exec_created_at or latest_run.run_created_at
                if isinstance(anchor, datetime):
                    starts_at = _iso_utc(anchor)

    if not str(payload.get("project_id") or "").strip():
        incomplete = {
            **(entry if isinstance(entry, dict) else {}),
            "generation": generation,
            "active": is_active,
            "migration_status": "incomplete",
            "migration_error": "missing_project_id",
        }
        return incomplete, "incomplete"

    if is_active and starts_at is None:
        # 仅在完全无历史时间线索时固化一次当前时间并持久化，保证后续周期冷却稳定生效。
        starts_at = _iso_utc(now_utc)
    elif not is_active:
        if starts_at is None and resolved_at is not None:
            starts_at = resolved_at
        elif starts_at is not None and resolved_at is not None:
            starts_dt = _parse_iso_utc(starts_at)
            resolved_dt = _parse_iso_utc(resolved_at)
            if starts_dt is not None and resolved_dt is not None and starts_dt > resolved_dt:
                starts_at = resolved_at

    payload["job_id"] = job_id
    payload["environment"] = environment
    payload["reason"] = reason
    payload["transition"] = "firing" if is_active else "resolved"
    payload["job_generation"] = generation
    payload.setdefault("event_id", f"migrated-{job_id}-{environment}-{reason}-{generation}")
    if starts_at is not None:
        payload["starts_at"] = starts_at
        payload.setdefault("checked_at", resolved_at or starts_at)
    if not is_active and resolved_at is not None:
        payload["resolved_at"] = resolved_at
    elif is_active:
        payload.pop("resolved_at", None)

    migrated = {
        "schema_version": ALERT_CONDITION_SCHEMA_VERSION,
        "generation": generation,
        "active": is_active,
        "starts_at": starts_at,
        "resolved_at": None if is_active else resolved_at,
        "payload": payload,
        "migrated_from": "v1",
    }
    return migrated, "migrated"


def migrate_legacy_alert_states(
    engine,
    *,
    now_utc: datetime | None = None,
    include_incomplete: bool = True,
) -> dict[str, int]:
    """扫描并持久化升级旧版 alert_state.conditions JSON；无法恢复必需身份时明确报告 migration_incomplete。"""
    stats = {"migrated": 0, "incomplete": 0, "newly_incomplete": 0, "already_v2": 0}
    with _engine_db_lock(engine), engine.connect() as conn:
        if now_utc is None:
            db_now = conn.scalar(sa.select(NOW))
            utc_now = (
                db_now.astimezone(UTC).replace(tzinfo=None)
                if isinstance(db_now, datetime) and db_now.tzinfo is not None
                else (db_now if isinstance(db_now, datetime) else datetime.now(UTC).replace(tzinfo=None))
            )
        else:
            utc_now = now_utc.astimezone(UTC).replace(tzinfo=None) if now_utc.tzinfo else now_utc
        candidates = conn.execute(
            sa.select(alert_state.c.job_id, alert_state.c.environment, alert_state.c.conditions)
        ).all()

    keys_to_upgrade: list[tuple[str, str]] = []
    for job_id, environment, conditions in candidates:
        if not isinstance(conditions, dict):
            continue
        needs_row = any(
            isinstance(entry, dict)
            and not _is_v2_entry(entry)
            and (include_incomplete or entry.get("migration_status") != "incomplete")
            for entry in conditions.values()
        )
        if needs_row:
            keys_to_upgrade.append((job_id, environment))
        else:
            stats["already_v2"] += sum(
                1 for entry in conditions.values() if isinstance(entry, dict) and _is_v2_entry(entry)
            )

    for job_id, environment in keys_to_upgrade:
        with _engine_db_lock(engine), engine.begin() as conn:
            conditions = conn.scalar(
                sa.select(alert_state.c.conditions)
                .filter_by(job_id=job_id, environment=environment)
                .with_for_update()
            )
            if not isinstance(conditions, dict):
                continue
            updated = dict(conditions)
            changed = False
            for reason, entry in list(updated.items()):
                if not isinstance(entry, dict):
                    continue
                if (
                    not include_incomplete
                    and not _is_v2_entry(entry)
                    and entry.get("migration_status") == "incomplete"
                ):
                    continue
                was_incomplete = entry.get("migration_status") == "incomplete"
                new_entry, status = _recover_legacy_entry(
                    conn, job_id, environment, reason, entry, now_utc=utc_now
                )
                stats[status] += 1
                if status == "incomplete" and not was_incomplete:
                    stats["newly_incomplete"] += 1
                    log.warning(
                        "旧告警状态迁移不完整（缺少必需项目身份，跳过伪造续报）：job_id=%s environment=%s reason=%s",
                        job_id,
                        environment,
                        reason,
                    )
                if new_entry != entry:
                    updated[reason] = new_entry
                    changed = True
            if changed:
                conn.execute(
                    alert_state.update()
                    .filter_by(job_id=job_id, environment=environment)
                    .values(conditions=updated)
                )
    return stats


def _sanitize_runbook_excerpt(note: str | None) -> str | None:
    if not isinstance(note, str):
        return None
    cleaned = " ".join(note.replace("\r", " ").replace("\n", " ").split())
    if not cleaned:
        return None
    cleaned = _RUNBOOK_SECRET_RE.sub("[REDACTED]", cleaned)
    if len(cleaned) > 256:
        cleaned = cleaned[:255].rstrip() + "…"
    return cleaned


def _coop_member_stats(conn, worker, run, members=None) -> dict | None:
    if not isinstance(run.snapshot, dict) or "members" not in run.snapshot:
        return None
    rows = list(members) if members is not None else conn.execute(
        sa.select(execution.c.control_status, execution.c.exit_status).where(
            execution.c.crawl_run_id == run.id, ~execution.c.superseded
        )
    ).all()
    if not rows:
        return None
    return {
        "total": len(rows),
        "failed": sum(1 for r in rows if r.control_status == "failed"),
        "unverified": sum(1 for r in rows if r.exit_status == "UNVERIFIED"),
        "succeeded": sum(1 for r in rows if r.control_status == "succeeded"),
    }


def _build_confirmed_facts(worker, run, coop_stats: dict | None) -> str:
    exit_part = f"退出 {worker.exit_status}"
    if worker.exit_code is not None:
        exit_part += f" (退出码 {worker.exit_code})"
    parts = [
        f"控制态 {worker.control_status or 'unobserved'}",
        exit_part,
        f"验收 {run.acceptance_status}",
    ]
    if getattr(worker, "evidence_status", None) and worker.evidence_status != "PENDING":
        parts.append(f"证据 {worker.evidence_status}")
    if coop_stats:
        parts.append(
            f"协作组 {coop_stats['total']} 实例（失败 {coop_stats['failed']} / "
            f"未核验 {coop_stats['unverified']} / 成功 {coop_stats['succeeded']}）"
        )
    return " · ".join(parts)


def _enrich_job_context(conn, worker, run, members=None) -> dict:
    snap = run.snapshot if isinstance(run.snapshot, dict) else {}
    job_id = snap.get("job_id")
    entry_name = str(snap.get("entry") or "").strip()
    jrow = (
        conn.execute(
            sa.select(
                job.c.display_name,
                job.c.owner_account_id,
                job.c.tags,
                job.c.runbook_note,
            ).where(job.c.id == job_id)
        ).one_or_none()
        if job_id
        else None
    )
    owner_username = None
    if jrow is not None and jrow.owner_account_id:
        owner_username = conn.scalar(
            sa.select(account.c.username).where(account.c.id == jrow.owner_account_id)
        )
    display_name = (
        (jrow.display_name.strip() if jrow and isinstance(jrow.display_name, str) and jrow.display_name.strip() else None)
        or entry_name
        or str(job_id or "")
    )
    tags = (
        [t for t in jrow.tags if isinstance(t, str) and t.strip()]
        if jrow is not None and isinstance(jrow.tags, list)
        else []
    )
    runbook_excerpt = _sanitize_runbook_excerpt(jrow.runbook_note if jrow is not None else None)
    coop_stats = _coop_member_stats(conn, worker, run, members=members)
    auto_in_progress = bool(
        conn.scalar(
            sa.select(auto_recovery_attempt.c.id)
            .where(
                auto_recovery_attempt.c.crawl_run_id == run.id,
                auto_recovery_attempt.c.state.in_(("SCHEDULED", "EXECUTING")),
            )
            .limit(1)
        )
    )
    return {
        "entry": entry_name,
        "job_display_name": display_name,
        "owner_username": owner_username,
        "tags": tags,
        "confirmed_facts": _build_confirmed_facts(worker, run, coop_stats),
        "auto_recovery_in_progress": auto_in_progress,
        **({"runbook_excerpt": runbook_excerpt} if runbook_excerpt else {}),
    }


def enqueue_auto_recovery_alert(
    conn,
    *,
    run,
    worker,
    reason: str,
    attempt_no: int,
    max_retries: int,
    detail: str,
    strategy: str,
    now: datetime | None = None,
) -> dict:
    """将自动恢复受阻或预算耗尽事件写入现有 alert_notification Outbox，携带业务上下文。"""
    if reason not in ("auto_recovery_exhausted", "auto_recovery_blocked"):
        raise ValueError(f"unsupported auto recovery alert reason: {reason}")
    checked_at = _iso_utc(now or datetime.now(UTC))
    key = {"job_id": run.snapshot["job_id"], "environment": run.environment}
    business_ctx = _enrich_job_context(conn, worker, run)
    payload = {
        **key,
        "project_id": run.project_id,
        "reason": reason,
        "transition": "firing",
        "event_id": uuid4().hex,
        "crawl_run_id": run.id,
        "execution_id": worker.id,
        "owner_epoch": worker.owner_epoch,
        "control_status": worker.control_status,
        "exit_status": worker.exit_status,
        "acceptance_status": run.acceptance_status,
        "checked_at": checked_at,
        "starts_at": checked_at,
        **business_ctx,
        "stage": _ALERT_STAGE[reason],
        "auto_recovery_attempt": attempt_no,
        "auto_recovery_max_retries": max_retries,
        "auto_recovery_strategy": strategy,
        "auto_recovery_detail": detail,
    }
    conn.execute(alert_notification.insert().values(**key, reason=reason, payload=payload))
    return payload


def enqueue_replace_abort_alert(
    conn,
    *,
    current_job,
    environment: str,
    target_run_id: str | None,
    pending_trigger_id: str,
    abort_reason: str,
    now: datetime | None = None,
) -> dict:
    """将 REPLACE 停旧启新因安全闸门或超时中止的事件写入现有 alert_notification Outbox。"""
    reason = "replace_aborted"
    checked_at = _iso_utc(now or datetime.now(UTC))
    key = {"job_id": current_job.id, "environment": environment}
    run_row = (
        conn.execute(sa.select(crawl_run).where(crawl_run.c.id == target_run_id)).one_or_none()
        if target_run_id
        else None
    )
    worker_row = (
        conn.execute(
            sa.select(execution)
            .where(execution.c.crawl_run_id == target_run_id, ~execution.c.superseded)
            .order_by(execution.c.role.desc(), execution.c.slot, execution.c.id)
            .limit(1)
        ).one_or_none()
        if target_run_id
        else None
    )
    if run_row is not None and worker_row is not None:
        business_ctx = _enrich_job_context(conn, worker_row, run_row)
    else:
        owner_username = (
            conn.scalar(
                sa.select(account.c.username).where(account.c.id == current_job.owner_account_id)
            )
            if current_job.owner_account_id
            else None
        )
        display_name = (
            current_job.display_name.strip()
            if isinstance(current_job.display_name, str) and current_job.display_name.strip()
            else current_job.entry
        )
        tags = (
            [t for t in current_job.tags if isinstance(t, str) and t.strip()]
            if isinstance(current_job.tags, list)
            else []
        )
        runbook_excerpt = _sanitize_runbook_excerpt(current_job.runbook_note)
        business_ctx = {
            "entry": current_job.entry,
            "job_display_name": display_name,
            "owner_username": owner_username,
            "tags": tags,
            "confirmed_facts": f"停旧启新中止原因 {abort_reason}",
            "auto_recovery_in_progress": False,
            **({"runbook_excerpt": runbook_excerpt} if runbook_excerpt else {}),
        }
    payload = {
        **key,
        "project_id": current_job.project_id,
        "reason": reason,
        "transition": "firing",
        "event_id": uuid4().hex,
        "crawl_run_id": target_run_id or "",
        "execution_id": worker_row.id if worker_row is not None else "",
        "owner_epoch": worker_row.owner_epoch if worker_row is not None else None,
        "control_status": worker_row.control_status if worker_row is not None else None,
        "exit_status": worker_row.exit_status if worker_row is not None else None,
        "acceptance_status": run_row.acceptance_status if run_row is not None else None,
        "checked_at": checked_at,
        "starts_at": checked_at,
        **business_ctx,
        "stage": _ALERT_STAGE[reason],
        "pending_trigger_id": pending_trigger_id,
        "replace_abort_reason": abort_reason,
    }
    conn.execute(alert_notification.insert().values(**key, reason=reason, payload=payload))
    return payload


def _record(conn, worker, run, verdicts, *, members=None):
    key = {"job_id": run.snapshot["job_id"], "environment": run.environment}
    owner = run.snapshot["execution_id"] if "members" in run.snapshot else worker.id
    generation = original_claims(conn, owner)[job_slot(key["job_id"])]
    business_ctx = _enrich_job_context(conn, worker, run, members=members)
    stmt = insert(alert_state).values(**key, conditions={})
    conn.execute(stmt.on_duplicate_key_update(job_id=key["job_id"]))
    conditions = conn.scalar(sa.select(alert_state.c.conditions).filter_by(**key).with_for_update())
    conditions = dict(conditions) if isinstance(conditions, dict) else {}
    changed = False
    for reason, active in verdicts.items():
        previous = conditions.get(reason, {"generation": 0, "active": False})
        raw_prev_gen = previous.get("generation", 0) if isinstance(previous, dict) else 0
        prev_gen = (
            raw_prev_gen
            if isinstance(raw_prev_gen, int) and not isinstance(raw_prev_gen, bool)
            else 0
        )
        # 释放计算槽后旧运行仍可补交付证据，不能覆盖更新一代的结论。
        if generation < prev_gen:
            continue
        same_state = generation == prev_gen and active == bool(previous.get("active", False))
        if same_state and _is_v2_entry(previous):
            continue
        checked_at = worker.checked_at.isoformat() + "Z"
        was_active = bool(previous.get("active", False))
        # 若旧条目为 v1 结构，先尝试从历史通知恢复原始 starts_at，避免原地升级重置首次触发时间。
        prior_for_time = previous
        if reason in conditions and not _is_v2_entry(previous):
            recovered, _ = _recover_legacy_entry(
                conn, key["job_id"], key["environment"], reason, previous, now_utc=worker.checked_at
            )
            prior_for_time = recovered
        prior_start_raw = prior_for_time.get("starts_at") if isinstance(prior_for_time, dict) else None
        prior_start = prior_start_raw if _parse_iso_utc(prior_start_raw) is not None else None
        prior_resolved_raw = prior_for_time.get("resolved_at") if isinstance(prior_for_time, dict) else None
        prior_resolved = prior_resolved_raw if _parse_iso_utc(prior_resolved_raw) is not None else None
        if active:
            starts_at = prior_start if (was_active and prior_start is not None) else checked_at
            resolved_at = None
        else:
            starts_at = prior_start if prior_start is not None else checked_at
            resolved_at = checked_at if was_active else prior_resolved
            if resolved_at is not None:
                s_dt = _parse_iso_utc(starts_at)
                r_dt = _parse_iso_utc(resolved_at)
                if s_dt is not None and r_dt is not None and s_dt > r_dt:
                    starts_at = resolved_at
        payload = {
            **key,
            "project_id": run.project_id,
            "reason": reason,
            "transition": "firing" if active else "resolved",
            "event_id": (
                prior_for_time.get("payload", {}).get("event_id")
                if same_state and isinstance(prior_for_time.get("payload"), dict) and prior_for_time["payload"].get("event_id")
                else uuid4().hex
            ),
            "crawl_run_id": run.id,
            "execution_id": worker.id,
            "owner_epoch": worker.owner_epoch,
            "job_generation": generation,
            "control_status": worker.control_status,
            "exit_status": worker.exit_status,
            "acceptance_status": run.acceptance_status,
            "checked_at": checked_at,
            "starts_at": starts_at,
            **({"resolved_at": resolved_at} if resolved_at is not None else {}),
            **business_ctx,
            "stage": _ALERT_STAGE.get(reason, "execution_runtime"),
        }
        entry = {
            "schema_version": ALERT_CONDITION_SCHEMA_VERSION,
            "generation": generation,
            "active": active,
            "starts_at": starts_at,
            "resolved_at": resolved_at,
            "payload": payload,
        }
        conditions[reason] = entry
        changed = True
        if was_active == active:
            continue
        conn.execute(alert_notification.insert().values(**key, reason=reason, payload=payload))
    if changed:
        conn.execute(alert_state.update().filter_by(**key).values(conditions=conditions))


SCRIPT_STAGE_ALERT_REASONS = (
    "session_manual_intervention_required",
    "node_helper_errors",
    "silent_zero_write",
)


def sync_script_stage_alerts(
    conn,
    *,
    run_id: str,
    rbm_values: dict,
    checked_at: datetime,
    preserve_prior_telemetry: bool = False,
    sampled_execution_id: str | None = None,
) -> dict[str, bool]:
    """基于已落库的 PythonScript 业务监控指标同步阶段异常告警（firing / resolved）。

    安全边界：
    - 严格排除 dry_run 运行（绝不写 alert_state / alert_notification）；
    - 若采样期间已有新 attempt 替代执行，则校验 sampled_execution_id 避免跨代错归属；
    - silent_zero_write 仅在快照与数据库均确认 VERIFIED 成功终态时触发，避免运行中尚未 flush 误报；
    - 自动消警严格要求快照与数据库同为 VERIFIED 成功且具备完整/部分可观测遥测，绝不因遥测缺失误消警。
    """
    if rbm_values.get("spider_kind") != "PythonScript" or rbm_values.get("is_dry_run") is True:
        return {}
    if preserve_prior_telemetry:
        return {}

    run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run_id)).one_or_none()
    if run is None or not isinstance(run.snapshot, dict) or run.snapshot.get("dry_run") is True:
        return {}
    if run.snapshot.get("spider_kind") != "PythonScript":
        return {}

    worker = conn.execute(
        sa.select(execution, sa.literal(checked_at).label("checked_at"))
        .where(execution.c.crawl_run_id == run_id, ~execution.c.superseded)
        .order_by(execution.c.attempt.desc(), execution.c.id.desc())
        .limit(1)
    ).one_or_none()
    if worker is None:
        return {}
    if sampled_execution_id is not None and worker.id != sampled_execution_id:
        return {}

    custom = rbm_values.get("custom_metrics")
    custom_map = custom if isinstance(custom, dict) else {}
    manual_cnt = custom_map.get("session_manual_intervention")
    node_fail = custom_map.get("node_helper_failures")
    processed = rbm_values.get("script_processed")
    written = rbm_values.get("script_written")
    completeness = rbm_values.get("telemetry_completeness")
    has_observed_telemetry = completeness in ("complete", "partial_gaps")
    succeeded_verified = (
        rbm_values.get("control_status") == "succeeded"
        and worker.control_status == "succeeded"
        and worker.exit_status == "VERIFIED"
    )
    can_resolve = succeeded_verified and has_observed_telemetry

    verdicts: dict[str, bool] = {}
    if type(manual_cnt) in (int, float) and manual_cnt > 0:
        verdicts["session_manual_intervention_required"] = True
    elif can_resolve:
        verdicts["session_manual_intervention_required"] = False

    if type(node_fail) in (int, float) and node_fail > 0:
        verdicts["node_helper_errors"] = True
    elif can_resolve:
        verdicts["node_helper_errors"] = False

    if succeeded_verified:
        if type(processed) is int and processed > 0 and type(written) is int and written == 0:
            verdicts["silent_zero_write"] = True
        elif can_resolve and (
            (type(written) is int and written > 0)
            or (type(processed) is int and processed == 0)
        ):
            verdicts["silent_zero_write"] = False

    if not verdicts:
        return {}

    has_firing = any(v is True for v in verdicts.values())
    if not has_firing:
        existing_conds = conn.scalar(
            sa.select(alert_state.c.conditions).where(
                alert_state.c.job_id == run.snapshot["job_id"],
                alert_state.c.environment == run.environment,
            )
        )
        if not isinstance(existing_conds, dict) or not any(
            isinstance(existing_conds.get(r), dict) and existing_conds[r].get("active") is True
            for r in verdicts
        ):
            return {}

    _record(conn, worker, run, verdicts)
    return verdicts


def scan(engine, limit=32):
    ex = execution.c
    for _ in range(limit):
        with _engine_db_lock(engine), engine.begin() as conn:
            worker = conn.execute(
                sa.select(execution, NOW.label("checked_at"))
                .where(ex.alert_due_at <= NOW)
                .order_by(ex.alert_due_at, ex.id)
                .limit(1)
                .with_for_update(skip_locked=True)
            ).one_or_none()
            if worker is None:
                break
            others = []
            if worker.role in ("seeder", "consumer"):
                # 同组告警必须基于同一份锁内读数。其他扫描器或派发器持锁时保留到期标记。
                others = conn.execute(
                    sa.select(execution, sa.literal(worker.checked_at).label("checked_at"))
                    .where(ex.crawl_run_id == worker.crawl_run_id, ex.id != worker.id)
                    .order_by(ex.id).with_for_update(skip_locked=True)
                ).all()
            run = conn.execute(
                sa.select(crawl_run).where(crawl_run.c.id == worker.crawl_run_id)
            ).one()
            if isinstance(run.snapshot, dict) and run.snapshot.get("dry_run") is True:
                conn.execute(execution.update().where(ex.id == worker.id).values(alert_due_at=None))
                continue
            verdicts, due = _verdicts(conn, worker, run.acceptance_status)
            if "members" in run.snapshot:
                if len(others) + 1 != len(run.snapshot["members"]):
                    break
                # 一个正常成员不能解除同组尚未核实的故障。
                peers = [_verdicts(conn, w, run.acceptance_status)[0] for w in others]
                verdicts = {
                    reason: active for reason, active in verdicts.items()
                    if active or all(peer.get(reason) is False for peer in peers)
                }
            if verdicts:
                _record(
                    conn,
                    worker,
                    run,
                    verdicts,
                    members=[worker, *others] if "members" in run.snapshot else None,
                )
            conn.execute(execution.update().where(ex.id == worker.id).values(alert_due_at=due))


def _claim(engine):
    notice = alert_notification.c
    older = alert_notification.alias().c
    # 同一原因的恢复必须等先前故障收到 2xx。其他作业和原因仍可前进。
    pending = (
        sa.select(older.id)
        .where(
            older.job_id == notice.job_id,
            older.environment == notice.environment,
            older.reason == notice.reason,
            older.sent_at.is_(None),
            older.id < notice.id,
        )
        .exists()
    )
    with _engine_db_lock(engine), engine.begin() as conn:
        row = conn.execute(
            sa.select(alert_notification)
            .where(
                notice.sent_at.is_(None),
                notice.reason != "dead_letter",
                notice.retry_at <= NOW,
                ~pending,
            )
            .order_by(notice.retry_at, notice.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        ).one_or_none()
        if row:
            conn.execute(
                alert_notification.update()
                .where(notice.id == row.id)
                .values(attempts=row.attempts + 1, retry_at=NOW + sa.text("INTERVAL 30 SECOND"))
            )
        return row


_ALERT_STAGE = {
    "start_overdue": "dispatch_activation",
    "run_failed": "execution_runtime",
    "exit_unverified": "exit_verification",
    "delivery_abnormal": "delivery_settlement",
    "auto_recovery_exhausted": "auto_recovery",
    "auto_recovery_blocked": "auto_recovery",
    "replace_aborted": "overlap_policy",
    "session_manual_intervention_required": "session_prepare",
    "node_helper_errors": "request_processor",
    "silent_zero_write": "data_output",
}
_ALERT_STAGE_ZH = {
    "dispatch_activation": "派发激活阶段",
    "execution_runtime": "运行执行阶段",
    "exit_verification": "退出核验阶段",
    "delivery_settlement": "交付结算阶段",
    "auto_recovery": "自动恢复策略",
    "overlap_policy": "停旧启新策略",
    "session_prepare": "会话准备阶段",
    "request_processor": "请求处理阶段",
    "data_output": "数据产出阶段",
}
_RUNBOOK_SECRET_RE = re.compile(
    r"(?:"
    r"[a-zA-Z][a-zA-Z0-9+.-]*://\S+"
    r"|(?:Proxy-)?Authorization\s*:\s*(?:(?:Bearer|Basic|Digest|Token)\s+)?\S+"
    r"|Cookie\s*:\s*[^\s;]+(?:\s*;\s*[A-Za-z0-9_.-]+=[^\s;]+)*"
    r"|(?:Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{4,}"
    r"|eyJ[A-Za-z0-9_-]{10,}(?:\.[A-Za-z0-9_-]*)*"
    r"|[A-Za-z0-9_.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|apikey|access[_-]?key|accesskey|private[_-]?key|credential|dsn)[A-Za-z0-9_.-]*\s*[:=]\s*(?:\"(?:\\.|[^\"])*\"|'(?:\\.|[^'])*'|\S+)"
    r")",
    re.IGNORECASE,
)
_ALERT_NEXT_STEPS = {
    "start_overdue": "核对目标部署控制路由、节点心跳与执行槽位，确认未卡在启动前。",
    "run_failed": "打开运行详情核对退出证明、实例日志与目标端交付覆盖。",
    "exit_unverified": "严禁直接释放资源；先到宿主机或控制端核实原进程是否物理退出。",
    "delivery_abnormal": "核对目标端提交证据、收据覆盖缺口与业务队列库存，必要时走人工核对工单。",
    "auto_recovery_exhausted": "自动恢复预算已耗尽；请打开运行详情排查根因，修复后再手动恢复或重跑。",
    "auto_recovery_blocked": "自动恢复因安全闸门或资源条件被阻止；请先人工核实后再决定恢复动作。",
    "replace_aborted": "停旧启新已中止。请核对中止原因、原触发记录和旧运行的实际退出状态。已发出的停止请求仍然有效。",
    "session_manual_intervention_required": "共享会话触发风控/人工验证闸门；请通过受控流程完成验证并更新外部会话存储后，再触发恢复或重跑。",
    "node_helper_errors": "脚本调用本地 Node.js Helper 出现异常或超时；请打开运行详情检查 component=node 日志与输入输出协议。",
    "silent_zero_write": "脚本正常退出且已处理上游记录，但有效写入量为 0；请排查目标站结构变更、过滤条件或下游写入路径。",
}
_ALERT_SEVERITY = {
    "start_overdue": "warning",
    "run_failed": "critical",
    "exit_unverified": "critical",
    "delivery_abnormal": "warning",
    "auto_recovery_exhausted": "critical",
    "auto_recovery_blocked": "warning",
    "replace_aborted": "warning",
    "session_manual_intervention_required": "critical",
    "node_helper_errors": "warning",
    "silent_zero_write": "warning",
}


def format_alertmanager_payload(
    payload: dict,
    *,
    console_base_url: str | None = None,
    ends_at: str | None = None,
) -> list[dict]:
    """将平台业务事实告警转换为 Alertmanager /api/v2/alerts 协议数组。

    labels 保持低基数且以 (job_id, environment, reason) 为唯一指纹，
    高基数定位信息与业务上下文（display_name、负责人、标签、阶段、已确认事实、运维提示）写入 annotations。
    """
    reason = str(payload.get("reason", "unknown"))
    transition = payload.get("transition", "firing")
    checked_at = str(payload.get("checked_at", ""))
    starts_at = str(payload.get("starts_at") or checked_at)
    resolved_at = str(payload.get("resolved_at") or checked_at)
    labels = {
        "alertname": f"Strider_{reason}",
        "service": "strider-console",
        "source": "business_fact",
        "severity": _ALERT_SEVERITY.get(reason, "warning"),
        "project_id": str(payload.get("project_id", "")),
        "environment": str(payload.get("environment", "")),
        "job_id": str(payload.get("job_id", "")),
        "reason": reason,
    }
    entry_name = str(payload.get("entry") or "").strip()
    display_name = str(payload.get("job_display_name") or "").strip()
    owner_username = str(payload.get("owner_username") or "").strip()
    raw_tags = payload.get("tags")
    tags_list = (
        [t.strip() for t in raw_tags if isinstance(t, str) and t.strip()]
        if isinstance(raw_tags, list)
        else []
    )
    stage = str(payload.get("stage") or _ALERT_STAGE.get(reason, "")).strip()
    confirmed_facts = str(payload.get("confirmed_facts") or "").strip()
    runbook_excerpt = _sanitize_runbook_excerpt(payload.get("runbook_excerpt"))

    if display_name:
        job_title = (
            f"{display_name}（{entry_name}）"
            if entry_name and entry_name != display_name
            else display_name
        )
    elif entry_name:
        job_title = entry_name
    else:
        job_title = labels["job_id"]
    stage_zh = _ALERT_STAGE_ZH.get(stage, "")
    stage_part = f"在{stage_zh}" if stage_zh else ""
    owner_part = f" · 负责人 {owner_username}" if owner_username else ""
    summary = (
        f"[{labels['project_id']}/{labels['environment']}] "
        f"作业 {job_title} {stage_part}触发 {reason}（{transition}）{owner_part}"
    )

    annotations = {
        "summary": summary,
        "crawl_run_id": str(payload.get("crawl_run_id", "")),
        "execution_id": str(payload.get("execution_id", "")),
        "owner_epoch": str(payload.get("owner_epoch", "")),
        "control_status": str(payload.get("control_status", "")),
        "exit_status": str(payload.get("exit_status", "")),
        "acceptance_status": str(payload.get("acceptance_status", "")),
        "next_step": _ALERT_NEXT_STEPS.get(reason, "在 Strider Console 运行详情中核对退出与交付证据。"),
        "event_id": str(payload.get("event_id", "")),
    }
    if entry_name:
        annotations["entry"] = entry_name
    if display_name:
        annotations["job_display_name"] = display_name
    if owner_username:
        annotations["owner"] = owner_username
    if tags_list:
        annotations["tags"] = ", ".join(tags_list)
    if stage:
        annotations["stage"] = stage
    if confirmed_facts:
        annotations["confirmed_facts"] = confirmed_facts
    if payload.get("auto_recovery_in_progress"):
        annotations["auto_recovery_in_progress"] = "true"
    if payload.get("auto_recovery_detail"):
        annotations["auto_recovery_detail"] = str(payload["auto_recovery_detail"])
    if payload.get("replace_abort_reason"):
        annotations["replace_abort_reason"] = str(payload["replace_abort_reason"])
    if runbook_excerpt:
        annotations["runbook"] = runbook_excerpt
    alert: dict = {"labels": labels, "annotations": annotations}
    final_ends_at = ends_at if ends_at is not None else (resolved_at if transition == "resolved" and resolved_at else None)
    final_starts_at = starts_at
    if transition == "resolved" and final_starts_at and final_ends_at:
        s_dt = _parse_iso_utc(final_starts_at)
        e_dt = _parse_iso_utc(final_ends_at)
        if s_dt is not None and e_dt is not None and s_dt > e_dt:
            final_starts_at = final_ends_at
    if final_starts_at:
        alert["startsAt"] = final_starts_at
    if final_ends_at is not None:
        alert["endsAt"] = final_ends_at
    if console_base_url and payload.get("crawl_run_id"):
        alert["generatorURL"] = f"{console_base_url.rstrip('/')}/runs/{payload['crawl_run_id']}"
    return [alert]


class Webhook:
    def __init__(
        self,
        url,
        *,
        format: str = "custom",
        console_base_url: str | None = None,
        resync_interval_sec: float = DEFAULT_AM_RESYNC_INTERVAL_SEC,
        alert_ttl_sec: float = DEFAULT_AM_ALERT_TTL_SEC,
        resolved_resend_window_sec: float = DEFAULT_AM_RESOLVED_WINDOW_SEC,
        incomplete_retry_interval_sec: float = 300.0,
    ):
        target = urlsplit(url)
        if target.scheme == "https" and target.hostname:
            self.connection = http.client.HTTPSConnection
        elif target.scheme == "http" and target.hostname in ("127.0.0.1", "::1"):
            self.connection = http.client.HTTPConnection
        else:
            raise ValueError("告警 Webhook 需要 HTTPS（本机回环可用 HTTP）")
        if target.username is not None or target.fragment:
            raise ValueError("告警 Webhook 不接受用户信息或片段")
        if format not in ("custom", "alertmanager"):
            raise ValueError("告警 Webhook 格式仅支持 custom 或 alertmanager")
        if (
            resync_interval_sec <= 0
            or alert_ttl_sec <= 0
            or resolved_resend_window_sec < 0
            or incomplete_retry_interval_sec < 0
        ):
            raise ValueError("Alertmanager 续报周期与有效期必须为正数")
        self.host, self.port = target.hostname, target.port
        self.path = target.path or "/"
        if target.query:
            self.path += "?" + target.query
        self.format = format
        self.console_base_url = console_base_url
        self.resync_interval_sec = float(resync_interval_sec)
        self.alert_ttl_sec = float(alert_ttl_sec)
        self.resolved_resend_window_sec = float(resolved_resend_window_sec)
        self.incomplete_retry_interval_sec = float(incomplete_retry_interval_sec)
        self._last_synced: dict[tuple[str, str, str], tuple[bool, str | None, float]] = {}
        self.legacy_entries_migrated_total: int = 0
        self.legacy_migration_failures_total: int = 0
        self.incomplete_migrations: list[tuple[str, str, str, str]] = []
        self._warned_incomplete: set[tuple[str, str, str, str]] = set()
        self._last_incomplete_retry_mono: float | None = None
        self.last_sync_success_at: datetime | None = None

    def encode_payload(self, payload, *, ends_at: str | None = None):
        if self.format == "alertmanager":
            return format_alertmanager_payload(
                payload,
                console_base_url=self.console_base_url,
                ends_at=ends_at,
            )
        return payload

    def _post_json_result(self, body_obj, *, idempotency_key: str) -> str:
        client = self.connection(self.host, self.port, timeout=2)
        try:
            body = json.dumps(body_obj, ensure_ascii=False).encode("utf-8")
            client.request(
                "POST",
                self.path,
                body,
                {"Content-Type": "application/json", "Idempotency-Key": idempotency_key},
            )
            with client.getresponse() as response:
                if 200 <= response.status < 300:
                    return "sent"
                if 400 <= response.status < 500 and response.status not in (408, 429):
                    return "dead_letter"
                return "retry"
        except (OSError, http.client.HTTPException):
            return "retry"
        finally:
            client.close()

    def _post_json(self, body_obj, *, idempotency_key: str) -> bool:
        return self._post_json_result(body_obj, idempotency_key=idempotency_key) == "sent"

    def send(self, payload, *, ends_at: str | None = None):
        return self._post_json(
            self.encode_payload(payload, ends_at=ends_at),
            idempotency_key=payload["event_id"],
        )

    def send_result(self, payload, *, ends_at: str | None = None) -> str:
        return self._post_json_result(
            self.encode_payload(payload, ends_at=ends_at),
            idempotency_key=payload["event_id"],
        )

    def deliver(self, engine, limit=8):
        for _ in range(limit):
            row = _claim(engine)
            if row is None:
                break
            result = self.send_result(row.payload)
            if result == "sent":
                with _engine_db_lock(engine), engine.begin() as conn:
                    conn.execute(
                        alert_notification.update()
                        .filter_by(id=row.id, attempts=row.attempts + 1)
                        .values(sent_at=NOW)
                    )
                continue
            if result == "dead_letter" or row.attempts >= MAX_ALERT_DELIVERY_ATTEMPTS:
                payload = dict(row.payload or {})
                payload.update(
                    {
                        "delivery_status": "dead_letter",
                        "original_reason": row.reason,
                        "delivery_attempts": int(row.attempts) + 1,
                    }
                )
                with _engine_db_lock(engine), engine.begin() as conn:
                    conn.execute(
                        alert_notification.update()
                        .filter_by(id=row.id, attempts=row.attempts + 1)
                        .values(reason="dead_letter", payload=payload)
                    )
                log.error("告警通知进入 dead letter：%s", row.payload["event_id"])
                continue
            delay = min(MAX_ALERT_RETRY_DELAY_SEC, 30 * (2 ** max(0, row.attempts - 1)))
            with _engine_db_lock(engine), engine.begin() as conn:
                conn.execute(
                    alert_notification.update()
                    .filter_by(id=row.id, attempts=row.attempts + 1)
                    .values(retry_at=NOW + sa.text(f"INTERVAL {delay} SECOND"))
                )
            log.warning("告警通知等待重试：%s", row.payload["event_id"])

    def sync_alertmanager(
        self,
        engine,
        *,
        now_utc: datetime | None = None,
        monotonic_now: float | None = None,
        batch_size: int = 64,
    ) -> int:
        """基于持久化 alert_state 周期向 Alertmanager 续报活跃告警，并在恢复后短窗口重报 resolved。

        返回本轮成功同步的告警条目数。仅在 format=='alertmanager' 时生效；
        重启后内存同步表清空，首轮即全量重建当前 active 状态并覆盖 Alertmanager 重启场景。
        """
        if self.format != "alertmanager":
            return 0
        mono_now = time.monotonic() if monotonic_now is None else float(monotonic_now)

        with _engine_db_lock(engine), engine.connect() as conn:
            if now_utc is None:
                db_now = conn.scalar(sa.select(NOW))
                utc_now = (
                    db_now.astimezone(UTC).replace(tzinfo=None)
                    if isinstance(db_now, datetime) and db_now.tzinfo is not None
                    else (db_now if isinstance(db_now, datetime) else datetime.now(UTC).replace(tzinfo=None))
                )
            else:
                utc_now = now_utc.astimezone(UTC).replace(tzinfo=None) if now_utc.tzinfo else now_utc
            rows = conn.execute(
                sa.select(
                    alert_state.c.job_id,
                    alert_state.c.environment,
                    alert_state.c.conditions,
                )
            ).all()

        # 首次遇到尚未处理的旧版告警 JSON 时立即回填并持久化 v2 结构；
        # 已持久化标记 incomplete 的条目按 incomplete_retry_interval_sec 低频重试，元数据恢复后可自动自愈。
        has_unprocessed_legacy = any(
            isinstance(conditions, dict)
            and any(
                isinstance(entry, dict)
                and not _is_v2_entry(entry)
                and entry.get("migration_status") != "incomplete"
                for entry in conditions.values()
            )
            for _, _, conditions in rows
        )
        has_incomplete_legacy = any(
            isinstance(conditions, dict)
            and any(
                isinstance(entry, dict)
                and not _is_v2_entry(entry)
                and entry.get("migration_status") == "incomplete"
                for entry in conditions.values()
            )
            for _, _, conditions in rows
        )
        retry_incomplete_due = has_incomplete_legacy and (
            self._last_incomplete_retry_mono is None
            or (mono_now - self._last_incomplete_retry_mono) >= self.incomplete_retry_interval_sec
        )
        if has_unprocessed_legacy or retry_incomplete_due:
            mig = migrate_legacy_alert_states(
                engine,
                now_utc=utc_now,
                include_incomplete=retry_incomplete_due,
            )
            self.legacy_entries_migrated_total += mig["migrated"]
            self.legacy_migration_failures_total += mig["newly_incomplete"]
            if retry_incomplete_due or mig["incomplete"] > 0:
                self._last_incomplete_retry_mono = mono_now
            with _engine_db_lock(engine), engine.connect() as conn:
                rows = conn.execute(
                    sa.select(
                        alert_state.c.job_id,
                        alert_state.c.environment,
                        alert_state.c.conditions,
                    )
                ).all()

        due_items: list[tuple[tuple[str, str, str], bool, str | None, dict]] = []
        active_keys: set[tuple[str, str, str]] = set()
        incomplete_now: list[tuple[str, str, str, str]] = []
        for job_id, environment, conditions in rows:
            if not isinstance(conditions, dict):
                continue
            for reason, entry in conditions.items():
                if not isinstance(entry, dict):
                    continue
                key = (str(job_id), str(environment), str(reason))
                is_active = bool(entry.get("active", False))
                raw_payload = entry.get("payload")
                payload = dict(raw_payload) if isinstance(raw_payload, dict) else {}
                if (
                    entry.get("migration_status") == "incomplete"
                    or not str(payload.get("project_id") or "").strip()
                ):
                    if is_active:
                        err = str(entry.get("migration_error") or "missing_project_id")
                        inc_item = (str(job_id), str(environment), str(reason), err)
                        incomplete_now.append(inc_item)
                        if inc_item not in self._warned_incomplete:
                            self._warned_incomplete.add(inc_item)
                            log.warning(
                                "跳过身份不完整的旧活跃告警续报：job_id=%s environment=%s reason=%s error=%s",
                                job_id,
                                environment,
                                reason,
                                err,
                            )
                    continue
                payload.setdefault("job_id", job_id)
                payload.setdefault("environment", environment)
                payload.setdefault("reason", reason)
                payload.setdefault("event_id", f"resync-{job_id}-{environment}-{reason}")

                if is_active:
                    active_keys.add(key)
                    starts_at = entry.get("starts_at") or payload.get("starts_at") or payload.get("checked_at")
                    starts_dt = _parse_iso_utc(starts_at)
                    if starts_dt is None:
                        incomplete_now.append((str(job_id), str(environment), str(reason), "missing_starts_at"))
                        continue
                    payload["transition"] = "firing"
                    payload["starts_at"] = starts_at
                    prev_sync = self._last_synced.get(key)
                    if (
                        prev_sync is not None
                        and prev_sync[0] is True
                        and prev_sync[1] == starts_at
                        and (mono_now - prev_sync[2]) < self.resync_interval_sec
                    ):
                        continue
                    ends_dt = (
                        max(utc_now, starts_dt) + timedelta(seconds=self.alert_ttl_sec)
                        if now_utc is None
                        else utc_now + timedelta(seconds=self.alert_ttl_sec)
                    )
                    ends_at = _iso_utc(ends_dt)
                    alert_obj = format_alertmanager_payload(
                        payload,
                        console_base_url=self.console_base_url,
                        ends_at=ends_at,
                    )[0]
                    due_items.append((key, True, starts_at, alert_obj))
                else:
                    resolved_at = entry.get("resolved_at") or payload.get("resolved_at")
                    resolved_dt = _parse_iso_utc(resolved_at)
                    if resolved_dt is None:
                        continue
                    age_sec = (utc_now - resolved_dt).total_seconds()
                    if age_sec < 0 or age_sec > self.resolved_resend_window_sec:
                        continue
                    active_keys.add(key)
                    cand_starts = entry.get("starts_at") or payload.get("starts_at")
                    starts_dt = _parse_iso_utc(cand_starts)
                    if starts_dt is None or starts_dt > resolved_dt:
                        starts_at = resolved_at
                    else:
                        starts_at = cand_starts
                    payload["transition"] = "resolved"
                    payload["starts_at"] = starts_at
                    payload["resolved_at"] = resolved_at
                    prev_sync = self._last_synced.get(key)
                    if (
                        prev_sync is not None
                        and prev_sync[0] is False
                        and prev_sync[1] == resolved_at
                        and (mono_now - prev_sync[2]) < self.resync_interval_sec
                    ):
                        continue
                    alert_obj = format_alertmanager_payload(
                        payload,
                        console_base_url=self.console_base_url,
                        ends_at=resolved_at,
                    )[0]
                    due_items.append((key, False, resolved_at, alert_obj))

        self.incomplete_migrations = incomplete_now
        self._warned_incomplete.intersection_update(incomplete_now)

        # 清理已脱离活跃与恢复重报窗口的旧键，防止内存无限增长
        for stale_key in list(self._last_synced):
            if stale_key not in active_keys:
                self._last_synced.pop(stale_key, None)

        synced = 0
        all_batches_ok = True
        chunk_size = max(1, int(batch_size))
        for idx in range(0, len(due_items), chunk_size):
            chunk = due_items[idx : idx + chunk_size]
            batch_alerts = [item[3] for item in chunk]
            if not self._post_json(batch_alerts, idempotency_key=f"resync-{uuid4().hex}"):
                all_batches_ok = False
                log.warning("Alertmanager 周期状态同步失败，将在下一轮重试（%d 条）", len(chunk))
                break
            for key, is_active, marker, _ in chunk:
                self._last_synced[key] = (is_active, marker, mono_now)
            synced += len(chunk)
        if all_batches_ok and (synced > 0 or (not due_items and not incomplete_now)):
            self.last_sync_success_at = utc_now
        return synced


def monitor(engine, hook: Webhook, stop: threading.Event):
    while not stop.is_set():
        try:
            scan(engine)
            hook.deliver(engine)
            hook.sync_alertmanager(engine)
        except sa.exc.SQLAlchemyError as exc:
            log.error("告警存储暂不可用：%s", type(exc).__name__)
        stop.wait(1)

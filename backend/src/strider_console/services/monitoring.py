"""业务监控只读查询与 6 步异常下钻服务（严格遵守项目/环境 RBAC 与低基数约束，不访问业务库）。"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Any

import sqlalchemy as sa

from strider_console.manifest import ManifestError, MonitoringConfig, parse_manifest
from strider_console.models import (
    crawl_run,
    deployment,
    job,
    release,
    run_business_metrics,
    run_field_quality,
    run_quality_samples,
)
from strider_console.services import access
from strider_console.services.history import utc_text
from strider_console.services.monitoring_rollup import read_run_business_summary
from strider_console.services.triggers import NotFound, authorize_run

WINDOW_SECONDS = {
    "24h": 86400,
    "7d": 7 * 86400,
    "30d": 30 * 86400,
}
MAX_OVERVIEW_RUNS = 200
MAX_FIELD_POINTS = 200
_SAFE_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}")


class InvalidMonitoringQuery(ValueError):
    pass


def _detect_script_stage_anomalies(row) -> list[dict[str, Any]]:
    """基于 run_business_metrics 既有列识别普通脚本阶段级异常（零新 DDL）。"""
    if row is None or getattr(row, "spider_kind", None) != "PythonScript":
        return []
    anomalies: list[dict[str, Any]] = []
    stage = getattr(row, "current_stage", None)
    custom = getattr(row, "custom_metrics", None)
    custom_map = custom if isinstance(custom, dict) else {}

    manual_cnt = custom_map.get("session_manual_intervention")
    if type(manual_cnt) in (int, float) and manual_cnt > 0:
        anomalies.append(
            {
                "code": "session_manual_intervention_required",
                "severity": "critical",
                "stage": stage or "session_prepare",
                "count": int(manual_cnt),
            }
        )
    sess_fail = custom_map.get("session_refresh_failures")
    if type(sess_fail) in (int, float) and sess_fail > 0:
        anomalies.append(
            {
                "code": "session_refresh_failed",
                "severity": "warning",
                "stage": stage or "session_prepare",
                "count": int(sess_fail),
            }
        )
    node_fail = custom_map.get("node_helper_failures")
    if type(node_fail) in (int, float) and node_fail > 0:
        anomalies.append(
            {
                "code": "node_helper_errors",
                "severity": "warning",
                "stage": stage,
                "count": int(node_fail),
            }
        )
    processed = getattr(row, "script_processed", None)
    written = getattr(row, "script_written", None)
    if type(processed) is int and processed > 0 and type(written) is int and written == 0:
        anomalies.append(
            {
                "code": "silent_zero_write",
                "severity": "warning",
                "stage": stage,
                "processed": processed,
                "written": 0,
            }
        )
    script_errors = getattr(row, "script_errors", None)
    if type(script_errors) is int and script_errors > 0:
        anomalies.append(
            {
                "code": "script_stage_errors",
                "severity": "warning",
                "stage": stage,
                "count": script_errors,
            }
        )
    return anomalies


def _parse_window(raw: str | None) -> tuple[str, int]:
    key = (raw or "7d").strip()
    if key not in WINDOW_SECONDS:
        raise InvalidMonitoringQuery("invalid_monitoring_window")
    return key, WINDOW_SECONDS[key]


def _effective_failed(row) -> int | None:
    if row.requests_failed is not None:
        return int(row.requests_failed)
    if row.requests_dead is not None:
        return int(row.requests_dead)
    return None


def _job_monitoring_configs(conn, job_rows) -> dict[str, MonitoringConfig]:
    rel_cache: dict[str, dict[str, MonitoringConfig]] = {}
    out: dict[str, MonitoringConfig] = {}
    for row in job_rows:
        rid = row.release_id
        if rid not in rel_cache:
            parsed: dict[str, MonitoringConfig] = {}
            try:
                manifest = parse_manifest(row.manifest, framework_version=row.framework_version)
                parsed = {name: sp.monitoring for name, sp in manifest.spiders.items()}
            except ManifestError:
                parsed = {}
            rel_cache[rid] = parsed
        out[row.id] = rel_cache[rid].get(row.entry, MonitoringConfig())
    return out


def overview(
    conn,
    actor: access.Session,
    project_id: str,
    environment: str,
    *,
    job_id: str | None = None,
    window: str | None = "7d",
    include_dry_run: bool = False,
) -> dict[str, Any]:
    win_key, win_sec = _parse_window(window)
    if (
        not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(environment)
        or (job_id is not None and not access.VALID_NAME.fullmatch(job_id))
    ):
        raise InvalidMonitoringQuery("invalid_request")
    environment = access.known_environment(conn, project_id, environment)
    grant = access.authorize(conn, actor, "metrics.read", project_id, environment, project_id)
    j, d, r = job.c, deployment.c, release.c
    job_rows = conn.execute(
        sa.select(
            j.id,
            j.entry,
            j.display_name,
            j.deployment_id,
            r.id.label("release_id"),
            r.manifest,
            r.framework_version,
        )
        .select_from(job.join(deployment).join(release))
        .where(j.project_id == project_id, d.environment == environment)
        .order_by(j.created_at.desc(), j.id)
    ).all()
    job_map = {row.id: row for row in job_rows}
    if job_id is not None:
        if job_id not in job_map:
            raise NotFound
        grant = access.Grant(actor, "metrics.read", project_id, environment, job_id, grant.role)

    mon_cfgs = _job_monitoring_configs(conn, job_rows)
    now_dt = datetime.now(UTC).replace(tzinfo=None)
    since_dt = now_dt - timedelta(seconds=win_sec)

    rbm = run_business_metrics.c
    base_conds = [
        rbm.project_id == project_id,
        rbm.environment == environment,
        rbm.started_at >= since_dt,
    ]
    if job_id is not None:
        base_conds.append(rbm.job_id == job_id)

    dry_run_count = int(
        conn.scalar(
            sa.select(sa.func.count())
            .select_from(run_business_metrics)
            .where(*base_conds, rbm.is_dry_run.is_(True))
        )
        or 0
    )
    conds = list(base_conds)
    if not include_dry_run:
        conds.append(rbm.is_dry_run.is_(False))

    recent_desc = conn.execute(
        sa.select(run_business_metrics)
        .where(*conds)
        .order_by(rbm.started_at.desc(), rbm.crawl_run_id.desc())
        .limit(MAX_OVERVIEW_RUNS)
    ).all()
    runs = list(reversed(recent_desc))

    def _job_label(jid: str, entry: str) -> str:
        jr = job_map.get(jid)
        if jr and jr.display_name:
            return jr.display_name
        return entry

    # KPI 汇总
    total_runs = len(runs)
    passed_runs = sum(1 for x in runs if x.acceptance_status == "PASSED")
    not_configured_runs = sum(1 for x in runs if x.acceptance_status == "NOT_CONFIGURED")
    not_instrumented_runs = sum(1 for x in runs if x.telemetry_completeness == "not_instrumented")
    failed_runs = sum(
        1 for x in runs if x.acceptance_status == "FAILED" or x.control_status == "failed"
    )
    active_runs = sum(1 for x in runs if not x.finalized)
    stalled_runs = sum(1 for x in runs if not x.finalized and x.eta_status == "stalled")
    anomaly_runs = sum(1 for x in runs if (x.field_anomaly_count or 0) > 0)
    total_committed = sum(int(x.items_committed or 0) for x in runs)
    total_req_s = 0
    total_req_f = 0
    for x in runs:
        eff_f = _effective_failed(x)
        if x.requests_succeeded is not None and eff_f is not None:
            total_req_s += int(x.requests_succeeded)
            total_req_f += eff_f
    avg_success_ratio = (
        round(total_req_s / (total_req_s + total_req_f), 4)
        if (total_req_s + total_req_f) > 0
        else None
    )

    completeness_counts: dict[str, int] = {}
    request_parse_series = []
    output_series = []
    release_markers = []
    prev_rel_by_job: dict[str, str] = {}

    for x in runs:
        completeness_counts[x.telemetry_completeness] = (
            completeness_counts.get(x.telemetry_completeness, 0) + 1
        )
        jlabel = _job_label(x.job_id, x.entry)
        started_iso = utc_text(x.started_at)
        rs = x.requests_succeeded
        rf = x.requests_failed
        eff_f = _effective_failed(x)
        denom = (int(rs) + eff_f) if (rs is not None and eff_f is not None) else 0
        ratio = round(int(rs) / denom, 4) if (rs is not None and eff_f is not None and denom > 0) else None
        request_parse_series.append(
            {
                "crawl_run_id": x.crawl_run_id,
                "job_id": x.job_id,
                "job_label": jlabel,
                "entry": x.entry,
                "spider_kind": x.spider_kind,
                "release_id": x.release_id,
                "git_sha": x.git_sha,
                "started_at": started_iso,
                "duration_seconds": x.duration_seconds,
                "requests_succeeded": rs,
                "requests_failed": rf,
                "requests_dead": x.requests_dead,
                "requests_uncertain": x.requests_uncertain,
                "success_ratio": ratio,
                "parse_errors": x.parse_errors,
                "retries_total": x.retries_total,
                "avg_latency_ms": x.avg_latency_ms,
                "p95_latency_ms": x.p95_latency_ms,
                "acceptance_status": x.acceptance_status,
                "control_status": x.control_status,
                "telemetry_completeness": x.telemetry_completeness,
                "current_stage": x.current_stage,
                "script_processed": x.script_processed,
                "script_written": x.script_written,
                "script_errors": x.script_errors,
                "field_anomaly_count": x.field_anomaly_count,
            }
        )
        output_series.append(
            {
                "crawl_run_id": x.crawl_run_id,
                "job_id": x.job_id,
                "job_label": jlabel,
                "entry": x.entry,
                "release_id": x.release_id,
                "started_at": started_iso,
                "items_extracted": x.items_extracted,
                "items_validated": x.items_validated,
                "items_committed": x.items_committed,
                "items_inserted": x.items_inserted,
                "items_updated": x.items_updated,
                "items_ignored": x.items_ignored,
                "items_failed": x.items_failed,
                "sink_breakdown": x.sink_breakdown or {},
            }
        )
        prev_rel = prev_rel_by_job.get(x.job_id)
        if prev_rel is not None and prev_rel != x.release_id:
            release_markers.append(
                {
                    "crawl_run_id": x.crawl_run_id,
                    "job_id": x.job_id,
                    "job_label": jlabel,
                    "started_at": started_iso,
                    "from_release_id": prev_rel,
                    "to_release_id": x.release_id,
                    "git_sha": x.git_sha,
                }
            )
        prev_rel_by_job[x.job_id] = x.release_id

    # 字段质量最新汇总与前序对比（严格按运行 started_at 顺序，避免后对账的旧运行覆盖最新值）
    run_ids = [x.crawl_run_id for x in runs]
    run_order = {x.crawl_run_id: idx for idx, x in enumerate(runs)}
    field_quality_summary = []
    if run_ids:
        rfq = run_field_quality.c
        fq_rows = conn.execute(
            sa.select(run_field_quality).where(rfq.crawl_run_id.in_(run_ids))
        ).all()
        fq_rows.sort(key=lambda fr: (run_order.get(fr.crawl_run_id, -1), fr.id))
        grouped_fq: dict[tuple[str, str, str, str], list] = {}
        for fr in fq_rows:
            grouped_fq.setdefault((fr.job_id, fr.target_name, fr.field_name, fr.stage), []).append(fr)
        for (jid, tname, fname, stage), seq in grouped_fq.items():
            latest = seq[-1]
            prev = seq[-2] if len(seq) >= 2 else None
            cur_ratio = (
                round(latest.valid_count / latest.total_records, 4)
                if latest.total_records > 0
                else None
            )
            prev_ratio = (
                round(prev.valid_count / prev.total_records, 4)
                if (prev is not None and prev.total_records > 0)
                else None
            )
            delta = (
                round(cur_ratio - prev_ratio, 4)
                if (cur_ratio is not None and prev_ratio is not None)
                else None
            )
            jr = job_map.get(jid)
            field_quality_summary.append(
                {
                    "job_id": jid,
                    "job_label": _job_label(jid, jr.entry if jr else jid),
                    "target_name": tname,
                    "field_name": fname,
                    "field_type": latest.field_type,
                    "stage": stage,
                    "total_records": latest.total_records,
                    "valid_count": latest.valid_count,
                    "missing_count": latest.missing_count,
                    "null_count": latest.null_count,
                    "empty_count": latest.empty_count,
                    "type_error_count": latest.type_error_count,
                    "rule_error_count": latest.rule_error_count,
                    "valid_ratio": cur_ratio,
                    "prev_valid_ratio": prev_ratio,
                    "delta": delta,
                    "sample_rate": latest.sample_rate,
                    "min_valid_ratio": latest.min_valid_ratio,
                    "is_anomalous": bool(latest.is_anomalous),
                    "latest_crawl_run_id": latest.crawl_run_id,
                    "latest_recorded_at": utc_text(latest.recorded_at),
                    "points_count": len(seq),
                }
            )
        field_quality_summary.sort(
            key=lambda item: (
                not item["is_anomalous"],
                item["valid_ratio"] if item["valid_ratio"] is not None else 2.0,
                item["target_name"],
                item["field_name"],
            )
        )

    # 进度与时效板（优先活跃/停滞运行，补充最近运行至多 30 条）
    board_runs = sorted(
        runs,
        key=lambda x: (
            x.finalized,
            x.eta_status != "stalled",
            -x.started_at.replace(tzinfo=UTC).timestamp(),
        ),
    )[:30]
    progress_board = []
    for x in board_runs:
        slowest_parser = None
        if isinstance(x.parser_breakdown, dict) and x.parser_breakdown:
            ranked = [
                (pname, float(ps["avg_latency_ms"]))
                for pname, ps in x.parser_breakdown.items()
                if isinstance(ps, dict) and type(ps.get("avg_latency_ms")) in (int, float)
            ]
            if ranked:
                sp_name, sp_lat = max(ranked, key=lambda pair: pair[1])
                slowest_parser = {"name": sp_name, "avg_latency_ms": sp_lat}
        stage_anomalies = _detect_script_stage_anomalies(x)
        progress_board.append(
            {
                "crawl_run_id": x.crawl_run_id,
                "job_id": x.job_id,
                "job_label": _job_label(x.job_id, x.entry),
                "entry": x.entry,
                "spider_kind": x.spider_kind,
                "release_id": x.release_id,
                "started_at": utc_text(x.started_at),
                "duration_seconds": x.duration_seconds,
                "control_status": x.control_status,
                "acceptance_status": x.acceptance_status,
                "telemetry_completeness": x.telemetry_completeness,
                "current_stage": x.current_stage,
                "script_processed": x.script_processed,
                "script_written": x.script_written,
                "script_errors": x.script_errors,
                "stage_anomaly_codes": [a["code"] for a in stage_anomalies],
                "finalized": bool(x.finalized),
                "work_total": x.work_total,
                "work_done": x.work_done,
                "work_todo": x.work_todo,
                "work_doing": x.work_doing,
                "work_failed": x.work_failed,
                "effective_rate_per_min": x.effective_rate_per_min,
                "last_progress_at": utc_text(x.last_progress_at) if x.last_progress_at else None,
                "eta_seconds": x.eta_seconds,
                "eta_status": x.eta_status,
                "eta_reason": x.eta_reason,
                "overrun_risk": bool(x.overrun_risk),
                "slowest_parser": slowest_parser,
            }
        )

    # 自定义业务指标序列（结合 manifest 声明元数据）
    declared_meta: dict[str, dict] = {}
    target_job_ids = [job_id] if job_id is not None else list(job_map)
    for jid in target_job_ids:
        cfg = mon_cfgs.get(jid)
        if cfg:
            for decl in cfg.custom_metrics:
                declared_meta.setdefault(decl.name, decl.as_dict())
    custom_series_map: dict[str, list[dict]] = {}
    for x in runs:
        if not isinstance(x.custom_metrics, dict):
            continue
        for mname, mval in x.custom_metrics.items():
            if type(mval) in (int, float):
                custom_series_map.setdefault(mname, []).append(
                    {
                        "crawl_run_id": x.crawl_run_id,
                        "job_id": x.job_id,
                        "started_at": utc_text(x.started_at),
                        "release_id": x.release_id,
                        "value": mval,
                    }
                )
    custom_metrics = []
    for mname in sorted(set(declared_meta) | set(custom_series_map)):
        meta = declared_meta.get(
            mname,
            {
                "name": mname,
                "label": mname,
                "kind": "counter",
                "unit": "",
                "group": "自定义指标",
                "chart": "line",
            },
        )
        pts = custom_series_map.get(mname, [])
        if pts:
            custom_metrics.append({**meta, "points": pts})

    stage_anomaly_runs = sum(1 for x in runs if _detect_script_stage_anomalies(x))
    grant.record(conn, "read")
    return {
        "project_id": project_id,
        "environment": environment,
        "job_id": job_id,
        "window": win_key,
        "include_dry_run": include_dry_run,
        "generated_at": utc_text(now_dt),
        "jobs": [
            {
                "job_id": jr.id,
                "entry": jr.entry,
                "display_name": jr.display_name,
            }
            for jr in job_rows
        ],
        "kpi": {
            "total_runs": total_runs,
            "passed_runs": passed_runs,
            "not_configured_runs": not_configured_runs,
            "not_instrumented_runs": not_instrumented_runs,
            "failed_runs": failed_runs,
            "active_runs": active_runs,
            "stalled_runs": stalled_runs,
            "anomaly_runs": anomaly_runs,
            "stage_anomaly_runs": stage_anomaly_runs,
            "dry_run_runs": dry_run_count,
            "total_committed": total_committed,
            "avg_success_ratio": avg_success_ratio,
        },
        "completeness_counts": completeness_counts,
        "request_parse_series": request_parse_series,
        "output_series": output_series,
        "field_quality_summary": field_quality_summary,
        "progress_board": progress_board,
        "custom_metrics": custom_metrics,
        "release_markers": release_markers,
    }


def field_trend(
    conn,
    actor: access.Session,
    project_id: str,
    environment: str,
    *,
    target_name: str,
    field_name: str,
    job_id: str | None = None,
    stage: str | None = None,
    window: str | None = "7d",
) -> dict[str, Any]:
    win_key, win_sec = _parse_window(window)
    if (
        not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(environment)
        or (job_id is not None and not access.VALID_NAME.fullmatch(job_id))
        or not _SAFE_TOKEN_RE.fullmatch(target_name)
        or not _SAFE_TOKEN_RE.fullmatch(field_name)
    ):
        raise InvalidMonitoringQuery("invalid_request")
    if stage is not None and stage not in ("extract", "validate", "commit"):
        raise InvalidMonitoringQuery("invalid_request")
    environment = access.known_environment(conn, project_id, environment)
    grant = access.authorize(conn, actor, "metrics.read", project_id, environment, project_id)
    if job_id is not None:
        exists = conn.scalar(
            sa.select(job.c.id)
            .select_from(job.join(deployment))
            .where(
                job.c.id == job_id,
                job.c.project_id == project_id,
                deployment.c.environment == environment,
            )
        )
        if not exists:
            raise NotFound
        grant = access.Grant(actor, "metrics.read", project_id, environment, job_id, grant.role)

    now_dt = datetime.now(UTC).replace(tzinfo=None)
    since_dt = now_dt - timedelta(seconds=win_sec)
    rfq = run_field_quality.c
    rbm = run_business_metrics.c
    sort_ts = sa.func.coalesce(rbm.started_at, rfq.recorded_at)
    conds = [
        rfq.project_id == project_id,
        rfq.environment == environment,
        rfq.target_name == target_name,
        rfq.field_name == field_name,
        sort_ts >= since_dt,
        sa.or_(rbm.is_dry_run.is_(False), rbm.crawl_run_id.is_(None)),
    ]
    if job_id is not None:
        conds.append(rfq.job_id == job_id)
    if stage is not None:
        conds.append(rfq.stage == stage)

    rows = conn.execute(
        sa.select(
            run_field_quality,
            rbm.release_id,
            rbm.git_sha,
            rbm.started_at,
            rbm.entry,
        )
        .select_from(
            run_field_quality.outerjoin(
                run_business_metrics, rfq.crawl_run_id == rbm.crawl_run_id
            )
        )
        .where(*conds)
        .order_by(sort_ts.desc(), rfq.crawl_run_id.desc(), rfq.id.desc())
        .limit(MAX_FIELD_POINTS)
    ).all()
    points = []
    for row in reversed(rows):
        ratio = round(row.valid_count / row.total_records, 4) if row.total_records > 0 else None
        points.append(
            {
                "crawl_run_id": row.crawl_run_id,
                "job_id": row.job_id,
                "entry": row.entry,
                "release_id": row.release_id,
                "git_sha": row.git_sha,
                "stage": row.stage,
                "field_type": row.field_type,
                "started_at": utc_text(row.started_at) if row.started_at else utc_text(row.recorded_at),
                "recorded_at": utc_text(row.recorded_at),
                "total_records": row.total_records,
                "valid_count": row.valid_count,
                "missing_count": row.missing_count,
                "null_count": row.null_count,
                "empty_count": row.empty_count,
                "type_error_count": row.type_error_count,
                "rule_error_count": row.rule_error_count,
                "valid_ratio": ratio,
                "sample_rate": row.sample_rate,
                "min_valid_ratio": row.min_valid_ratio,
                "is_anomalous": bool(row.is_anomalous),
            }
        )
    grant.record(conn, "read")
    return {
        "project_id": project_id,
        "environment": environment,
        "job_id": job_id,
        "target_name": target_name,
        "field_name": field_name,
        "stage": stage,
        "window": win_key,
        "points": points,
    }


def run_quality(conn, actor: access.Session, run_id: str) -> dict[str, Any]:
    """返回单次运行的 6 步异常下钻上下文：冻结版本、前序正常对比、字段质量、解析器拆解与脱敏样本。"""
    run = conn.execute(
        sa.select(crawl_run).where(crawl_run.c.id == run_id)
    ).one_or_none()
    if run is None:
        raise NotFound
    grant = authorize_run(conn, actor, run, "metrics.read")
    snap = run.snapshot if isinstance(run.snapshot, dict) else {}
    dep = snap.get("deployment") or {}
    rel = snap.get("release") or {}
    env = str(dep.get("environment") or "")
    jid = str(snap.get("job_id") or "")

    summary = read_run_business_summary(conn, run_id)
    rbm_row = conn.execute(
        sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == run_id)
    ).one_or_none()

    # 查找同作业前一次健康（PASSED 且无字段异常）运行，用于定位版本/配置变更
    prev_healthy = None
    diff = {"release_changed": False, "config_changed": False, "params_changed": False, "changed_param_keys": []}
    if jid:
        rbm = run_business_metrics.c
        settle_adapter = (snap.get("settlement") or {}).get("adapter_id")
        healthy_statuses = (
            ("PASSED", "NOT_CONFIGURED")
            if settle_adapter == "script.process_exit"
            else ("PASSED",)
        )
        prev_row = conn.execute(
            sa.select(rbm.crawl_run_id, rbm.started_at)
            .where(
                rbm.job_id == jid,
                rbm.environment == env,
                rbm.is_dry_run.is_(False),
                rbm.crawl_run_id != run_id,
                rbm.started_at < run.created_at,
                rbm.acceptance_status.in_(healthy_statuses),
                rbm.field_anomaly_count == 0,
            )
            .order_by(rbm.started_at.desc(), rbm.crawl_run_id.desc())
            .limit(1)
        ).one_or_none()
        if prev_row is not None:
            prev_snap = conn.scalar(
                sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == prev_row.crawl_run_id)
            )
            if isinstance(prev_snap, dict):
                prel = prev_snap.get("release") or {}
                pdep = prev_snap.get("deployment") or {}
                pparams = prev_snap.get("parameters") or {}
                cparams = snap.get("parameters") or {}
                changed_keys = sorted(
                    k for k in (set(pparams) | set(cparams)) if pparams.get(k) != cparams.get(k)
                )
                prev_healthy = {
                    "crawl_run_id": prev_row.crawl_run_id,
                    "started_at": utc_text(prev_row.started_at),
                    "release_id": prel.get("id"),
                    "git_sha": prel.get("git_sha"),
                    "config_revision": pdep.get("config_revision"),
                    "parameters": pparams,
                }
                diff = {
                    "release_changed": prel.get("id") != rel.get("id") or prel.get("git_sha") != rel.get("git_sha"),
                    "config_changed": pdep.get("config_revision") != dep.get("config_revision"),
                    "params_changed": bool(changed_keys),
                    "changed_param_keys": changed_keys,
                }

    fq_rows = conn.execute(
        sa.select(run_field_quality)
        .where(run_field_quality.c.crawl_run_id == run_id)
        .order_by(
            run_field_quality.c.is_anomalous.desc(),
            run_field_quality.c.target_name,
            run_field_quality.c.field_name,
        )
    ).all()
    fields = []
    for fr in fq_rows:
        ratio = round(fr.valid_count / fr.total_records, 4) if fr.total_records > 0 else None
        fields.append(
            {
                "target_name": fr.target_name,
                "field_name": fr.field_name,
                "field_type": fr.field_type,
                "stage": fr.stage,
                "total_records": fr.total_records,
                "valid_count": fr.valid_count,
                "missing_count": fr.missing_count,
                "null_count": fr.null_count,
                "empty_count": fr.empty_count,
                "type_error_count": fr.type_error_count,
                "rule_error_count": fr.rule_error_count,
                "valid_ratio": ratio,
                "sample_rate": fr.sample_rate,
                "min_valid_ratio": fr.min_valid_ratio,
                "is_anomalous": bool(fr.is_anomalous),
            }
        )

    sample_rows = conn.execute(
        sa.select(run_quality_samples)
        .where(run_quality_samples.c.crawl_run_id == run_id)
        .order_by(run_quality_samples.c.occurred_at.asc(), run_quality_samples.c.id.asc())
        .limit(20)
    ).all()
    samples = [
        {
            "execution_id": sr.execution_id,
            "target_name": sr.target_name,
            "parser_name": sr.parser_name,
            "field_name": sr.field_name,
            "stage": sr.stage,
            "error_code": sr.error_code,
            "expected_type": sr.expected_type,
            "actual_type": sr.actual_type,
            "record_fingerprint": sr.record_fingerprint,
            "safe_hint": sr.safe_hint,
            "occurred_at": utc_text(sr.occurred_at),
        }
        for sr in sample_rows
    ]

    parsers = []
    if rbm_row is not None and isinstance(rbm_row.parser_breakdown, dict):
        for pname, pstat in rbm_row.parser_breakdown.items():
            if isinstance(pstat, dict):
                parsers.append({"name": pname, **pstat})
        parsers.sort(key=lambda item: float(item.get("avg_latency_ms") or 0.0), reverse=True)

    script_stage_anomalies = _detect_script_stage_anomalies(rbm_row)
    grant.record(conn, "read")
    return {
        "crawl_run_id": run_id,
        "project_id": snap.get("project_id"),
        "environment": env,
        "job_id": jid,
        "entry": snap.get("entry"),
        "spider_kind": snap.get("spider_kind"),
        "is_dry_run": bool(snap.get("dry_run") is True),
        "acceptance_status": run.acceptance_status,
        "created_at": utc_text(run.created_at),
        "version": {
            "release_id": rel.get("id"),
            "git_sha": rel.get("git_sha"),
            "image_digest": rel.get("image_digest"),
            "framework_version": rel.get("framework_version"),
            "config_revision": dep.get("config_revision"),
            "binding_revision": dep.get("binding_revision"),
            "parameters": snap.get("parameters") or {},
        },
        "previous_healthy": prev_healthy,
        "diff": diff,
        "summary": summary,
        "script_stage_anomalies": script_stage_anomalies,
        "parsers": parsers,
        "fields": fields,
        "samples": samples,
        "can_rerun": access.permits(grant.role, env, "run.start"),
    }

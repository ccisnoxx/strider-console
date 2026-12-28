"""业务监控有界汇总引擎（Dispatcher 异步驱动）：

1. 事务外读取本地 Journal 或远程节点代理（<= 2s 超时）的有界 summary.json，绝不在平台 MySQL 事务内执行外部 I/O。
2. 权威产出（committed/inserted/updated/ignored）严格来自 MySQL delivery_summary；
   框架提取/字段质量/脱敏样本来自 Telemetry v2 摘要，未采集项严格保留 NULL，绝不伪造归零。
3. 基于有界 progress_samples 环形缓冲计算滑动窗口有效速率、ETA 与停滞状态；总量未知或样本不足时显式标注原因。
"""

from __future__ import annotations

import logging
import math
import os
import re
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import sqlalchemy as sa

from strider_console.manifest import ManifestError, MonitoringConfig, parse_manifest
from strider_console.models import (
    crawl_run,
    execution,
    release,
    resource_claim,
    run_business_metrics,
    run_event,
    run_field_quality,
    run_quality_samples,
)
from strider_console.services import diagnostic_summary, logs
from strider_console.services.commits import read_revisions
from strider_console.services.evidence import review_state
from strider_console.services.history import utc_text
from strider_console.services.stops import TERMINAL

LOG = logging.getLogger(__name__)

ACTIVE_REFRESH_SECONDS = 30.0
UNSETTLED_REFRESH_SECONDS = 120.0
PROXY_FINALIZE_GRACE_SECONDS = 3600.0
DEFAULT_ROLLUP_BUDGET_SEC = 8.0
VELOCITY_WINDOW_SECONDS = 300.0
MIN_VELOCITY_SPAN_SECONDS = 30.0
MAX_PROGRESS_SAMPLES = 24
DEFAULT_FIELD_MIN_VALID_RATIO = 0.95
_SAFE_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}")
_HINT_SECRET_RE = re.compile(
    r"(?:"
    r"[a-zA-Z][a-zA-Z0-9+.-]*://\S+"
    r"|(?:Proxy-)?Authorization\s*:\s*(?:(?:Bearer|Basic|Digest|Token)\s+)?\S+"
    r"|Cookie\s*:\s*[^\s;]+(?:\s*;\s*[A-Za-z0-9_.-]+=[^\s;]+)*"
    r"|(?:Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{4,}"
    r"|eyJ[A-Za-z0-9_-]{10,}(?:\.[A-Za-z0-9_-]*)*"
    r"|[A-Za-z0-9_.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|credential|dsn)[A-Za-z0-9_.-]*\s*[:=]\s*(?:\"(?:\\.|[^\"])*\"|'(?:\\.|[^'])*'|\S+)"
    r")",
    re.IGNORECASE,
)


def _to_naive_utc(dt: datetime) -> datetime:
    if dt.tzinfo is not None:
        return dt.astimezone(UTC).replace(tzinfo=None)
    return dt


def _sanitize_hint(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    cleaned = " ".join(raw.replace("\r", " ").replace("\n", " ").split())
    if not cleaned:
        return None
    cleaned = _HINT_SECRET_RE.sub("[redacted]", cleaned)
    return cleaned[:128]


def _load_monitoring_config(
    conn, release_id: str, entry: str, cache: dict[str, dict[str, MonitoringConfig]]
) -> MonitoringConfig:
    if release_id not in cache:
        row = conn.execute(
            sa.select(release.c.manifest, release.c.framework_version).where(
                release.c.id == release_id
            )
        ).one_or_none()
        parsed_map: dict[str, MonitoringConfig] = {}
        if row is not None:
            try:
                manifest = parse_manifest(row.manifest, framework_version=row.framework_version)
                parsed_map = {name: sp.monitoring for name, sp in manifest.spiders.items()}
            except ManifestError:
                parsed_map = {}
        cache[release_id] = parsed_map
    return cache[release_id].get(entry, MonitoringConfig())


def _merge_member_summaries(
    member_summaries: list[tuple[str, dict]],
    *,
    mon_cfg: MonitoringConfig | None = None,
) -> dict:
    """将协作组各成员的有界遥测摘要安全归并（遵守 64 字段 / 20 样本 / 16 解析器 / 16 自定义指标上限）。"""
    if not member_summaries:
        return {
            "has_telemetry": False,
            "has_gaps": False,
            "truncated": False,
            "metric": None,
            "script_metric": None,
            "field_quality": [],
            "samples": [],
        }
    has_gaps = False
    truncated = False
    metric_agg: dict[str, Any] = {}
    script_metric_agg: dict[str, Any] = {}
    script_last_progress_ts: float | None = None
    script_reports_by_id: dict[str, int] = {}
    latency_weighted_sum = 0.0
    latency_weight_total = 0.0
    p95_max: float | None = None
    custom_kinds = {m.name: m.kind for m in (mon_cfg.custom_metrics if mon_cfg else ())}
    custom_sum: dict[str, float] = {}
    custom_cnt: dict[str, int] = {}
    custom_all_int: dict[str, bool] = {}
    parsers_agg: dict[str, dict[str, Any]] = {}
    field_agg: dict[tuple[str, str, str], dict[str, Any]] = {}
    samples_agg: list[dict[str, Any]] = []

    for exec_id, summary in member_summaries:
        if summary.get("has_gaps"):
            has_gaps = True
        if summary.get("truncated"):
            truncated = True
        metric = summary.get("metric")
        if isinstance(metric, dict):
            for key in (
                "succeeded",
                "failed",
                "parse_errors",
                "retries",
                "items_extracted",
                "items_validated",
            ):
                val = metric.get(key)
                if type(val) is int and val >= 0:
                    metric_agg[key] = int(metric_agg.get(key, 0)) + val
            avg_lat = metric.get("avg_latency_ms")
            if type(avg_lat) in (int, float) and math.isfinite(float(avg_lat)) and float(avg_lat) >= 0:
                weight = max(1, int(metric.get("succeeded", 0) or 0) + int(metric.get("failed", 0) or 0))
                latency_weighted_sum += float(avg_lat) * weight
                latency_weight_total += weight
            p95 = metric.get("p95_latency_ms")
            if type(p95) in (int, float) and math.isfinite(float(p95)) and float(p95) >= 0:
                p95_max = float(p95) if p95_max is None else max(p95_max, float(p95))
            raw_custom = metric.get("custom")
            if isinstance(raw_custom, dict):
                for ck, cv in raw_custom.items():
                    if ck not in custom_sum and len(custom_sum) >= 16:
                        truncated = True
                        continue
                    if type(cv) in (int, float) and math.isfinite(float(cv)) and float(cv) >= 0:
                        custom_sum[ck] = custom_sum.get(ck, 0.0) + float(cv)
                        custom_cnt[ck] = custom_cnt.get(ck, 0) + 1
                        custom_all_int[ck] = custom_all_int.get(ck, True) and (type(cv) is int)
            raw_parsers = metric.get("parsers")
            if isinstance(raw_parsers, dict):
                for pname, pstat in raw_parsers.items():
                    if pname not in parsers_agg and len(parsers_agg) >= 16:
                        truncated = True
                        continue
                    if not isinstance(pstat, dict):
                        continue
                    cur = parsers_agg.setdefault(
                        pname, {"succeeded": 0, "errors": 0, "items": 0, "_lat_sum": 0.0, "_lat_w": 0.0}
                    )
                    for ck in ("succeeded", "errors", "items"):
                        v = pstat.get(ck)
                        if type(v) is int and v >= 0:
                            cur[ck] += v
                    plat = pstat.get("avg_latency_ms")
                    if type(plat) in (int, float) and math.isfinite(float(plat)) and float(plat) >= 0:
                        pw = max(1, int(pstat.get("succeeded", 0) or 0) + int(pstat.get("errors", 0) or 0))
                        cur["_lat_sum"] += float(plat) * pw
                        cur["_lat_w"] += pw

        smetric = summary.get("script_metric")
        if isinstance(smetric, dict):
            stage = smetric.get("stage")
            if isinstance(stage, str) and re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_.-]{0,47}", stage):
                script_metric_agg["stage"] = stage
            sstatus = smetric.get("stage_status")
            if sstatus in ("running", "ok", "degraded", "failed"):
                script_metric_agg["stage_status"] = sstatus
            for skey in ("processed", "written", "errors"):
                sval = smetric.get(skey)
                if type(sval) is int and sval >= 0:
                    script_metric_agg[skey] = int(script_metric_agg.get(skey, 0)) + sval
            lpa = smetric.get("last_progress_at")
            if type(lpa) in (int, float) and math.isfinite(float(lpa)) and 0 < float(lpa) < 253402300799:
                f_lpa = float(lpa)
                script_last_progress_ts = (
                    f_lpa
                    if script_last_progress_ts is None
                    else max(script_last_progress_ts, f_lpa)
                )
            raw_scustom = smetric.get("custom")
            if isinstance(raw_scustom, dict):
                for ck, cv in raw_scustom.items():
                    if ck not in custom_sum and len(custom_sum) >= 16:
                        truncated = True
                        continue
                    if type(cv) in (int, float) and math.isfinite(float(cv)) and float(cv) >= 0:
                        custom_sum[ck] = custom_sum.get(ck, 0.0) + float(cv)
                        custom_cnt[ck] = custom_cnt.get(ck, 0) + 1
                        custom_all_int[ck] = custom_all_int.get(ck, True) and (type(cv) is int)
            raw_sreports = smetric.get("artifact_reports")
            if isinstance(raw_sreports, list):
                for rep in raw_sreports[:8]:
                    if not isinstance(rep, dict):
                        continue
                    aid = rep.get("id")
                    cnt = rep.get("reported_records")
                    if (
                        isinstance(aid, str)
                        and _SAFE_TOKEN_RE.fullmatch(aid)
                        and type(cnt) is int
                        and cnt >= 0
                        and (aid in script_reports_by_id or len(script_reports_by_id) < 8)
                    ):
                        script_reports_by_id[aid] = cnt

        for fq in summary.get("field_quality") or []:
            if not isinstance(fq, dict):
                continue
            tname = fq.get("target_name")
            fname = fq.get("field_name")
            stage = fq.get("stage")
            ftype = fq.get("field_type", "any")
            rate = fq.get("sample_rate", 1.0)
            rounded_rate = (
                round(float(rate), 4)
                if type(rate) in (int, float) and math.isfinite(float(rate))
                else 0.0
            )
            if (
                not isinstance(tname, str)
                or not _SAFE_TOKEN_RE.fullmatch(tname)
                or not isinstance(fname, str)
                or not _SAFE_TOKEN_RE.fullmatch(fname)
                or stage not in ("extract", "validate", "commit")
                or ftype not in ("string", "integer", "number", "boolean", "array", "object", "any")
                or type(rate) not in (int, float)
                or not math.isfinite(float(rate))
                or not 0.0 < float(rate) <= 1.0
                or rounded_rate <= 0.0
            ):
                continue
            counts = {}
            valid_counts = True
            for k in (
                "total_records",
                "valid_count",
                "missing_count",
                "null_count",
                "empty_count",
                "type_error_count",
                "rule_error_count",
            ):
                v = fq.get(k, 0)
                if type(v) is not int or v < 0:
                    valid_counts = False
                    break
                counts[k] = v
            if not valid_counts:
                continue
            if (
                counts["valid_count"]
                + counts["missing_count"]
                + counts["null_count"]
                + counts["empty_count"]
                + counts["type_error_count"]
                + counts["rule_error_count"]
                != counts["total_records"]
            ):
                continue
            key = (tname, fname, stage)
            if key not in field_agg:
                if len(field_agg) >= 64:
                    truncated = True
                    continue
                field_agg[key] = {
                    "target_name": tname,
                    "field_name": fname,
                    "field_type": ftype,
                    "stage": stage,
                    "sample_rate": rounded_rate,
                    **counts,
                }
            else:
                cur = field_agg[key]
                for k, v in counts.items():
                    cur[k] += v
                cur["sample_rate"] = min(cur["sample_rate"], rounded_rate)

        for sample in summary.get("samples") or []:
            if len(samples_agg) >= 20:
                truncated = True
                break
            if not isinstance(sample, dict):
                continue
            tname = sample.get("target_name")
            fname = sample.get("field_name")
            stage = sample.get("stage", "extract")
            ecode = sample.get("error_code")
            fp = sample.get("record_fingerprint")
            if (
                not isinstance(tname, str)
                or not _SAFE_TOKEN_RE.fullmatch(tname)
                or not isinstance(fname, str)
                or not _SAFE_TOKEN_RE.fullmatch(fname)
                or stage not in ("extract", "validate", "commit")
                or ecode
                not in (
                    "missing",
                    "null_value",
                    "empty_value",
                    "type_mismatch",
                    "rule_failed",
                    "parse_exception",
                )
                or not isinstance(fp, str)
                or not re.fullmatch(r"[0-9a-fA-F:_-]{8,32}", fp)
            ):
                continue
            obs_ts = sample.get("occurred_at")
            occ_dt = (
                datetime.fromtimestamp(float(obs_ts), UTC).replace(tzinfo=None)
                if type(obs_ts) in (int, float) and 0 < float(obs_ts) < 253402300799
                else None
            )
            samples_agg.append(
                {
                    "execution_id": exec_id,
                    "target_name": tname,
                    "parser_name": (
                        sample["parser_name"]
                        if isinstance(sample.get("parser_name"), str)
                        and _SAFE_TOKEN_RE.fullmatch(sample["parser_name"])
                        else None
                    ),
                    "field_name": fname,
                    "stage": stage,
                    "error_code": ecode,
                    "expected_type": (
                        str(sample["expected_type"])[:24]
                        if isinstance(sample.get("expected_type"), str)
                        else None
                    ),
                    "actual_type": (
                        str(sample["actual_type"])[:24]
                        if isinstance(sample.get("actual_type"), str)
                        else None
                    ),
                    "record_fingerprint": fp[:32],
                    "safe_hint": _sanitize_hint(sample.get("safe_hint")),
                    "occurred_at": occ_dt,
                }
            )

    if latency_weight_total > 0:
        metric_agg["avg_latency_ms"] = round(latency_weighted_sum / latency_weight_total, 3)
    if p95_max is not None:
        metric_agg["p95_latency_ms"] = round(p95_max, 3)
    if custom_sum:
        custom_agg: dict[str, float | int] = {}
        for ck, total_v in custom_sum.items():
            if custom_kinds.get(ck) == "gauge" and custom_cnt[ck] > 0:
                custom_agg[ck] = round(total_v / custom_cnt[ck], 3)
            elif custom_all_int.get(ck):
                custom_agg[ck] = int(round(total_v))
            else:
                custom_agg[ck] = round(total_v, 3)
        metric_agg["custom"] = custom_agg
    if parsers_agg:
        final_parsers = {}
        for pname, cur in parsers_agg.items():
            entry: dict[str, Any] = {
                "succeeded": cur["succeeded"],
                "errors": cur["errors"],
                "items": cur["items"],
            }
            if cur["_lat_w"] > 0:
                entry["avg_latency_ms"] = round(cur["_lat_sum"] / cur["_lat_w"], 3)
            final_parsers[pname] = entry
        metric_agg["parsers"] = final_parsers

    if script_last_progress_ts is not None:
        script_metric_agg["last_progress_at"] = script_last_progress_ts
    if script_reports_by_id:
        script_metric_agg["artifact_reports"] = [
            {"id": aid, "reported_records": cnt}
            for aid, cnt in script_reports_by_id.items()
        ]

    has_any_payload = bool(
        metric_agg or script_metric_agg or field_agg or samples_agg or has_gaps or truncated
    )
    return {
        "has_telemetry": has_any_payload,
        "has_gaps": has_gaps,
        "truncated": truncated,
        "metric": metric_agg or None,
        "script_metric": script_metric_agg or None,
        "field_quality": list(field_agg.values()),
        "samples": samples_agg,
    }


def _compute_progress_and_eta(
    *,
    spider_kind: str,
    control_status: str | None,
    exit_status: str,
    started_at: datetime,
    now_dt: datetime,
    duration_seconds: float | None,
    assessment: dict,
    requests_succeeded: int | None,
    requests_failed: int | None,
    prior_samples: list[dict] | None,
    prior_last_progress_at: datetime | None,
    mon_cfg: MonitoringConfig,
    script_processed: int | None = None,
    script_errors: int | None = None,
    script_last_progress_at: datetime | None = None,
) -> dict[str, Any]:
    """诚实计算有效处理速率、最后进展时间、ETA 与停滞状态（样本不足或总量未知时绝不编造 ETA）。"""
    work_total: int | None = None
    work_done: int | None = None
    work_todo: int | None = None
    work_doing: int | None = None
    work_failed: int | None = None

    task_mon = assessment.get("task_monitor") if isinstance(assessment.get("task_monitor"), dict) else None
    batch_mon = assessment.get("batch_monitor") if isinstance(assessment.get("batch_monitor"), dict) else None
    inv = assessment.get("inventory") if isinstance(assessment.get("inventory"), dict) else None
    queue = inv.get("queue") if isinstance(inv, dict) and isinstance(inv.get("queue"), dict) else None

    sample_source = None
    if spider_kind == "TaskSpider":
        task_mon = task_mon or {}
        stock = task_mon.get("stock") if isinstance(task_mon.get("stock"), dict) else None
        settled = task_mon.get("settlement") if isinstance(task_mon.get("settlement"), dict) else None
        if stock:
            sample_source = "stock"
            work_total = stock.get("total") if type(stock.get("total")) is int else None
            work_todo = stock.get("todo") if type(stock.get("todo")) is int else None
            work_doing = stock.get("doing") if type(stock.get("doing")) is int else None
            s_ok = stock.get("succeeded") if type(stock.get("succeeded")) is int else None
            s_fail = stock.get("failed") if type(stock.get("failed")) is int else None
            if s_ok is not None and s_fail is not None:
                work_done = s_ok + s_fail
            work_failed = s_fail
        elif settled and task_mon.get("confirmed"):
            sample_source = "settlement"
            work_done = settled.get("done") if type(settled.get("done")) is int else None
            work_failed = settled.get("failed") if type(settled.get("failed")) is int else None
    elif spider_kind == "BatchSpider":
        bset = (
            batch_mon.get("settlement")
            if batch_mon and batch_mon.get("confirmed") and isinstance(batch_mon.get("settlement"), dict)
            else None
        )
        if bset:
            sample_source = "settlement"
            work_total = bset.get("total") if type(bset.get("total")) is int else None
            work_done = bset.get("done") if type(bset.get("done")) is int else None
            work_failed = bset.get("failed") if type(bset.get("failed")) is int else None
            if work_total is not None and work_done is not None:
                work_todo = max(0, work_total - work_done)
            work_doing = 0
        elif queue:
            work_todo = queue.get("ready") if type(queue.get("ready")) is int else None
            work_doing = queue.get("processing") if type(queue.get("processing")) is int else None
    elif spider_kind == "PythonScript":
        work_done = script_processed
        work_failed = script_errors
    else:
        work_done = requests_succeeded
        work_failed = requests_failed
        if queue:
            work_todo = queue.get("ready") if type(queue.get("ready")) is int else None
            work_doing = queue.get("processing") if type(queue.get("processing")) is int else None

    now_ts = now_dt.replace(tzinfo=UTC).timestamp()
    samples = [dict(p) for p in (prior_samples or []) if isinstance(p, dict) and type(p.get("ts")) in (int, float)]
    progress_val = work_done
    last_progress_at = prior_last_progress_at
    if spider_kind in ("TaskSpider", "BatchSpider"):
        # 升级前的样本可能是请求数。全表库存和本次结算也不能组成同一条速度曲线。
        samples = [p for p in samples if sample_source and p.get("source") == sample_source]
        if not samples:
            last_progress_at = None
    elif work_done is None:
        progress_val = requests_succeeded

    if script_last_progress_at is not None and (
        last_progress_at is None or script_last_progress_at > last_progress_at
    ):
        last_progress_at = script_last_progress_at
    if progress_val is not None:
        prev_val = None
        for pt in reversed(samples):
            pv = pt.get("done")
            if type(pv) is int:
                prev_val = pv
                break
        if prev_val is None:
            if progress_val > 0 and last_progress_at is None:
                last_progress_at = now_dt
        elif progress_val > prev_val:
            last_progress_at = now_dt

        should_append = not samples or (now_ts - float(samples[-1]["ts"])) >= 5.0 or (
            prev_val is not None and progress_val != prev_val
        )
        if should_append:
            point = {"ts": round(now_ts, 3), "done": int(progress_val)}
            if sample_source:
                point["source"] = sample_source
            samples.append(point)
            if len(samples) > MAX_PROGRESS_SAMPLES:
                samples = samples[-MAX_PROGRESS_SAMPLES:]

    # 滑动窗口（最近 5 分钟）速率估算，要求至少 2 个点且跨度 >= 30 秒
    effective_rate_per_min: float | None = None
    window_points = [p for p in samples if type(p.get("done")) is int and (now_ts - float(p["ts"])) <= VELOCITY_WINDOW_SECONDS]
    if len(window_points) < 2 and len(samples) >= 2:
        window_points = [p for p in samples[-2:] if type(p.get("done")) is int]
    if len(window_points) >= 2:
        first_p, last_p = window_points[0], window_points[-1]
        span = float(last_p["ts"]) - float(first_p["ts"])
        if span >= MIN_VELOCITY_SPAN_SECONDS:
            delta = max(0, int(last_p["done"]) - int(first_p["done"]))
            effective_rate_per_min = round(delta / (span / 60.0), 3)

    eta_seconds: int | None = None
    eta_reason: str | None = None
    if exit_status == "NOT_STARTED":
        eta_status = "not_applicable"
        eta_reason = "not_started"
    elif spider_kind == "PythonScript" and work_total is None and progress_val is None and not samples:
        eta_status = "not_applicable"
        eta_reason = "script_uninstrumented"
    elif control_status in TERMINAL:
        eta_status = "completed"
        eta_seconds = 0
        eta_reason = control_status
    else:
        ref_dt = last_progress_at or started_at
        idle_sec = max(0.0, (now_dt - ref_dt).total_seconds())
        progress_observable = (progress_val is not None) or bool(samples)
        has_active_work = control_status == "running" or ((work_todo or 0) + (work_doing or 0) > 0)
        if progress_observable and has_active_work and idle_sec >= mon_cfg.stall_timeout_seconds:
            eta_status = "stalled"
            eta_reason = "no_progress_window"
        elif work_total is None or work_total <= 0:
            eta_status = "total_unknown"
            eta_reason = (
                "script_total_unbounded"
                if spider_kind == "PythonScript"
                else (
                    "spider_kind_unbounded"
                    if spider_kind in ("Spider", "AirSpider")
                    else "total_not_reported"
                )
            )
        elif not progress_observable:
            eta_status = "insufficient_samples"
            eta_reason = "progress_unobserved"
        elif effective_rate_per_min is None:
            eta_status = "insufficient_samples"
            eta_reason = "warmup_window"
        elif effective_rate_per_min <= 0:
            eta_status = "insufficient_samples"
            eta_reason = "zero_velocity"
        else:
            remaining = max(0, work_total - (work_done or 0))
            eta_seconds = int(round(remaining / (effective_rate_per_min / 60.0)))
            eta_status = "estimated"

    overrun_risk = False
    if mon_cfg.expected_duration_seconds is not None and control_status not in TERMINAL:
        projected = (duration_seconds or 0.0) + float(eta_seconds or 0)
        if eta_status == "stalled" or projected > mon_cfg.expected_duration_seconds:
            overrun_risk = True

    return {
        "work_total": work_total,
        "work_done": work_done,
        "work_todo": work_todo,
        "work_doing": work_doing,
        "work_failed": work_failed,
        "effective_rate_per_min": effective_rate_per_min,
        "last_progress_at": last_progress_at,
        "eta_seconds": eta_seconds,
        "eta_status": eta_status,
        "eta_reason": eta_reason,
        "overrun_risk": overrun_risk,
        "progress_samples": samples or None,
    }


def _aggregate_run_state(exec_rows) -> tuple[str | None, str, datetime | None, bool]:
    active_rows = [e for e in exec_rows if not e.superseded]
    if not active_rows:
        return None, "PENDING", None, False
    if all(e.exit_status == "NOT_STARTED" for e in active_rows):
        return None, "NOT_STARTED", max((e.observed_at for e in active_rows if e.observed_at), default=None), True
    if any(e.control_status == "failed" for e in active_rows):
        ctrl = "failed"
    elif any(e.control_status == "running" for e in active_rows):
        ctrl = "running"
    elif any(e.control_status == "stopping" for e in active_rows):
        ctrl = "stopping"
    elif any(e.control_status == "queued" for e in active_rows):
        ctrl = "queued"
    elif any(e.control_status == "stopped" for e in active_rows):
        ctrl = "stopped"
    elif all(e.control_status == "succeeded" for e in active_rows):
        ctrl = "succeeded"
    else:
        ctrl = active_rows[0].control_status

    if any(e.exit_status == "UNVERIFIED" for e in active_rows):
        ex_status = "UNVERIFIED"
    elif all(e.exit_status in ("VERIFIED", "NOT_STARTED") for e in active_rows):
        ex_status = "VERIFIED"
    else:
        ex_status = "PENDING"

    terminal = all(
        e.exit_status in ("VERIFIED", "NOT_STARTED") or e.control_status in TERMINAL
        for e in active_rows
    )
    fin_candidates = [
        e.exit_verified_at or e.observed_at
        for e in active_rows
        if (e.exit_verified_at or e.observed_at) is not None
    ]
    finished_at = max(fin_candidates) if terminal and fin_candidates else None
    return ctrl, ex_status, finished_at, terminal


def rollup_runs(
    engine: sa.Engine,
    *,
    limit: int = 32,
    log_root: str | Path | None = None,
    node_proxies: dict[str, dict] | None = None,
    now: datetime | None = None,
    time_budget_sec: float = DEFAULT_ROLLUP_BUDGET_SEC,
) -> int:
    """扫描未封口、状态变更或新建的 crawl_run，事务外读取遥测摘要并按单条短事务无死锁落库。"""
    from strider_console.dispatcher.isolation import engine_db_lock

    resolved_log_root = os.environ.get("CONSOLE_LOG_ROOT") if log_root is None else str(log_root)
    if node_proxies is None:
        try:
            resolved_proxies = logs.parse_node_proxies(os.environ.get("CONSOLE_NODE_LOG_PROXIES"))
        except ValueError:
            LOG.warning("CONSOLE_NODE_LOG_PROXIES 格式无效，已跳过远程节点遥测拉取")
            resolved_proxies = {}
    else:
        resolved_proxies = node_proxies
    now_dt = _to_naive_utc(now) if now is not None else datetime.now(UTC).replace(tzinfo=None)
    stale_before = now_dt - timedelta(seconds=ACTIVE_REFRESH_SECONDS)
    unsettled_before = now_dt - timedelta(seconds=UNSETTLED_REFRESH_SECONDS)

    # 1. 短读事务收集候选运行上下文（零外部 I/O；新运行与状态变更优先，其余按最久未更新轮转防饥饿）
    candidates: list[dict[str, Any]] = []
    mon_cache: dict[str, dict[str, MonitoringConfig]] = {}
    with engine_db_lock(engine), engine.connect() as conn:
        cr = crawl_run.c
        rbm = run_business_metrics.c
        priority = sa.case(
            (rbm.crawl_run_id.is_(None), 0),
            (rbm.acceptance_status != cr.acceptance_status, 1),
            else_=2,
        )
        rows = conn.execute(
            sa.select(
                cr.id,
                cr.snapshot,
                cr.acceptance_status,
                cr.created_at,
                rbm.crawl_run_id.label("rbm_id"),
                rbm.finalized,
                rbm.acceptance_status.label("rbm_acceptance_status"),
                rbm.updated_at.label("rbm_updated_at"),
                rbm.progress_samples,
                rbm.last_progress_at,
            )
            .select_from(crawl_run.outerjoin(run_business_metrics, cr.id == rbm.crawl_run_id))
            .where(
                sa.or_(
                    rbm.crawl_run_id.is_(None),
                    rbm.acceptance_status != cr.acceptance_status,
                    sa.and_(rbm.finalized.is_(False), rbm.updated_at <= stale_before),
                )
            )
            .order_by(priority.asc(), rbm.updated_at.asc(), cr.created_at.desc(), cr.id.desc())
            .limit(max(limit * 2, 64))
        ).all()

        for row in rows:
            if len(candidates) >= limit:
                break
            ex = execution.c
            exec_rows = conn.execute(
                sa.select(
                    ex.id, ex.role, ex.slot, ex.superseded, ex.control_status, ex.exit_status, ex.exit_verified_at,
                    ex.observed_at, ex.control_run_id, ex.owner_epoch,
                    ex.recovery["node"].label("recovery_node"),
                )
                .where(execution.c.crawl_run_id == row.id, ~execution.c.superseded)
            )
            exec_rows = diagnostic_summary.ordered_executions(exec_rows)
            ctrl_status, ex_status, finished_at, terminal = _aggregate_run_state(exec_rows)
            status_changed = (row.rbm_id is not None) and (
                row.rbm_acceptance_status != row.acceptance_status
            )
            if not status_changed and row.rbm_updated_at is not None:
                cutoff = unsettled_before if terminal else stale_before
                if _to_naive_utc(row.rbm_updated_at) > cutoff:
                    continue

            has_claim = (
                conn.scalar(
                    sa.select(sa.literal(1))
                    .where(resource_claim.c.crawl_run_id == row.id)
                    .limit(1)
                )
                is not None
            )
            snap = row.snapshot if isinstance(row.snapshot, dict) else {}
            primary_exec = exec_rows[0] if exec_rows else None
            manual_closed = False
            if terminal and not has_claim and row.acceptance_status == "UNKNOWN" and primary_exec:
                _, manual_closed = review_state(conn, row.id, primary_exec.id)

            ev = run_event.c
            assess_conds = [ev.crawl_run_id == row.id, ev.source == "assessment"]
            if primary_exec is not None:
                assess_conds.append(ev.execution_id == primary_exec.id)
                if "members" not in snap and primary_exec.owner_epoch is not None:
                    assess_conds.append(ev.owner_epoch == primary_exec.owner_epoch)
            elif snap.get("execution_id"):
                assess_conds.append(ev.execution_id == snap.get("execution_id"))
            assess_row = (
                conn.scalar(
                    sa.select(diagnostic_summary.event_payload)
                    .where(*assess_conds)
                    .order_by(ev.observed_at.desc(), ev.event_key.desc(), ev.id.desc())
                    .limit(1)
                )
                or {}
            )
            delivery_revs = assess_row.get("delivery_revisions") if isinstance(assess_row, dict) else None
            sink_summaries = (
                read_revisions(conn, row.id, delivery_revs)
                if "sink_targets" in (snap.get("deployment") or {})
                else []
            )
            rel_id = str((snap.get("release") or {}).get("id") or "")
            entry = str(snap.get("entry") or "")
            mon_cfg = _load_monitoring_config(conn, rel_id, entry, mon_cache) if rel_id else MonitoringConfig()
            candidates.append(
                {
                    "run_id": row.id,
                    "existed_before": row.rbm_id is not None,
                    "status_changed": status_changed,
                    "snapshot": snap,
                    "acceptance_status": row.acceptance_status,
                    "created_at": _to_naive_utc(row.created_at),
                    "exec_rows": exec_rows,
                    "primary_execution_id": primary_exec.id if primary_exec is not None else None,
                    "control_status": ctrl_status,
                    "exit_status": ex_status,
                    "finished_at": _to_naive_utc(finished_at) if finished_at else None,
                    "terminal": terminal,
                    "has_claim": has_claim,
                    "manual_closed": manual_closed,
                    "assessment": assess_row if isinstance(assess_row, dict) else {},
                    "sink_summaries": sink_summaries,
                    "mon_cfg": mon_cfg,
                    "prior_samples": row.progress_samples,
                    "prior_last_progress_at": (
                        _to_naive_utc(row.last_progress_at) if row.last_progress_at else None
                    ),
                }
            )

    if not candidates:
        return 0

    # 2. 事务外读取本地或远程节点代理的有界遥测摘要（严格总预算与同轮失联节点短路）
    deadline = time.monotonic() + max(0.5, float(time_budget_sec))
    failed_nodes: set[str] = set()
    prepared: list[tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]] = []
    for item in candidates:
        snap = item["snapshot"]
        dep = snap.get("deployment") or {}
        backend = dep.get("backend", "docker" if dep.get("node") else "local")
        roster = {m["execution_id"]: m for m in snap.get("members", []) if isinstance(m, dict)}
        member_summaries: list[tuple[str, dict]] = []
        proxy_attempted = False
        proxy_failed = False

        for e in item["exec_rows"]:
            if not e.owner_epoch or e.owner_epoch < 1:
                continue
            member_node = (
                roster[e.id].get("node")
                if e.id in roster
                else (e.recovery_node if isinstance(e.recovery_node, dict) else dep.get("node"))
            )
            node_id = member_node.get("id") if isinstance(member_node, dict) else None
            summary = None
            if resolved_log_root:
                summary = logs.read_journal_summary(
                    resolved_log_root, e.control_run_id, e.owner_epoch, node_id=node_id
                )
            if summary is None and backend == "docker" and node_id and node_id in resolved_proxies:
                proxy_attempted = True
                remaining_budget = deadline - time.monotonic()
                if node_id in failed_nodes or remaining_budget <= 0.05:
                    proxy_failed = True
                else:
                    summary = logs.fetch_proxy_summary(
                        resolved_proxies[node_id],
                        e.control_run_id,
                        e.owner_epoch,
                        timeout=min(1.5, max(0.2, remaining_budget)),
                    )
                    if summary is None:
                        proxy_failed = True
                        failed_nodes.add(node_id)
            if summary is not None:
                member_summaries.append((e.id, summary))

        mon_cfg: MonitoringConfig = item["mon_cfg"]
        merged = _merge_member_summaries(member_summaries, mon_cfg=mon_cfg)
        assessment = item["assessment"]
        run_res = assessment.get("run_result") if isinstance(assessment.get("run_result"), dict) else {}
        tmetric = merged["metric"] or {}
        smetric = merged["script_metric"] or {}
        script_stage = smetric.get("stage")
        script_processed = (
            smetric.get("processed")
            if type(smetric.get("processed")) is int and 0 <= smetric.get("processed") <= 9223372036854775807
            else None
        )
        script_written = (
            smetric.get("written")
            if type(smetric.get("written")) is int and 0 <= smetric.get("written") <= 9223372036854775807
            else None
        )
        script_errors = (
            smetric.get("errors")
            if type(smetric.get("errors")) is int and 0 <= smetric.get("errors") <= 9223372036854775807
            else None
        )
        script_artifact_reports = smetric.get("artifact_reports") or None
        script_lpa_ts = smetric.get("last_progress_at")
        script_lpa_dt = (
            datetime.fromtimestamp(float(script_lpa_ts), UTC).replace(tzinfo=None)
            if type(script_lpa_ts) in (int, float) and 0 < float(script_lpa_ts) < 253402300799
            else None
        )

        # 请求与解析指标（权威 run_result 优先，遥测补充解析/重试/耗时）
        req_succ = (
            run_res["succeeded"]
            if type(run_res.get("succeeded")) is int
            else (tmetric["succeeded"] if type(tmetric.get("succeeded")) is int else None)
        )
        req_failed = tmetric["failed"] if type(tmetric.get("failed")) is int else None
        req_dead = run_res["dead"] if type(run_res.get("dead")) is int else None
        req_uncertain = run_res["uncertain"] if type(run_res.get("uncertain")) is int else None

        # 权威数据产出（严格来自 MySQL delivery_summary，未确认计数保留 None 绝不伪造归零）
        sink_breakdown: dict[str, dict[str, Any]] = {}
        committed_sum = inserted_sum = updated_sum = ignored_sum = failed_sum = 0
        any_sink = False
        all_committed_known = True
        all_failed_known = True
        any_ambiguous = False
        for sdata in item["sink_summaries"] or []:
            if not isinstance(sdata, dict):
                continue
            sink_id = str(sdata.get("sink_id") or "").strip()
            if not sink_id:
                continue
            any_sink = True
            c_cnt = sdata.get("committed_count") if type(sdata.get("committed_count")) is int else None
            f_cnt = sdata.get("failed_count") if type(sdata.get("failed_count")) is int else None
            ambig = bool(sdata.get("breakdown_ambiguous"))
            ins = sdata.get("inserted_count") if not ambig and type(sdata.get("inserted_count")) is int else None
            upd = sdata.get("updated_count") if not ambig and type(sdata.get("updated_count")) is int else None
            ign = sdata.get("ignored_count") if not ambig and type(sdata.get("ignored_count")) is int else None
            if c_cnt is None:
                all_committed_known = False
            else:
                committed_sum += c_cnt
            if f_cnt is None:
                all_failed_known = False
            else:
                failed_sum += f_cnt
            if ambig or ins is None or upd is None or ign is None:
                any_ambiguous = True
            else:
                inserted_sum += ins
                updated_sum += upd
                ignored_sum += ign
            sink_breakdown[sink_id] = {
                "committed": c_cnt,
                "inserted": ins,
                "updated": upd,
                "ignored": ign,
                "failed": f_cnt,
                "breakdown_ambiguous": ambig,
            }

        # 字段质量与异常计数
        exp_map = {(f.target, f.field): f.min_valid_ratio for f in mon_cfg.field_expectations}
        fq_rows: list[dict[str, Any]] = []
        stages_seen: set[str] = set()
        field_sample_total = 0
        min_sample_rate: float | None = None
        anomaly_count = 0
        for fq in merged["field_quality"]:
            threshold = exp_map.get((fq["target_name"], fq["field_name"]), DEFAULT_FIELD_MIN_VALID_RATIO)
            total_rec = fq["total_records"]
            ratio = (fq["valid_count"] / total_rec) if total_rec > 0 else None
            is_anom = ratio is not None and ratio < threshold
            if is_anom:
                anomaly_count += 1
            stages_seen.add(fq["stage"])
            field_sample_total = max(field_sample_total, total_rec)
            min_sample_rate = (
                fq["sample_rate"]
                if min_sample_rate is None
                else min(min_sample_rate, fq["sample_rate"])
            )
            fq_rows.append(
                {
                    "crawl_run_id": item["run_id"],
                    "project_id": str(snap.get("project_id") or ""),
                    "environment": str(dep.get("environment") or ""),
                    "job_id": str(snap.get("job_id") or ""),
                    "target_name": fq["target_name"],
                    "field_name": fq["field_name"],
                    "field_type": fq["field_type"],
                    "stage": fq["stage"],
                    "total_records": total_rec,
                    "valid_count": fq["valid_count"],
                    "missing_count": fq["missing_count"],
                    "null_count": fq["null_count"],
                    "empty_count": fq["empty_count"],
                    "type_error_count": fq["type_error_count"],
                    "rule_error_count": fq["rule_error_count"],
                    "sample_rate": fq["sample_rate"],
                    "min_valid_ratio": threshold,
                    "is_anomalous": is_anom,
                    "recorded_at": now_dt,
                }
            )

        if len(stages_seen) == 1:
            fq_stage = next(iter(stages_seen))
        elif len(stages_seen) > 1:
            fq_stage = "mixed"
        else:
            fq_stage = None

        spider_kind_str = str(snap.get("spider_kind") or "Spider")
        is_script = spider_kind_str == "PythonScript"
        declared_tel_mode = (snap.get("capabilities") or {}).get(
            "telemetry_mode", "none" if is_script else "strider"
        )
        proxy_transient_failure = bool(proxy_attempted and proxy_failed and not merged["has_telemetry"])
        if merged["has_telemetry"]:
            completeness = (
                "partial_gaps" if (merged["has_gaps"] or merged["truncated"] or proxy_failed) else "complete"
            )
        elif proxy_transient_failure:
            completeness = "unavailable"
        elif is_script:
            completeness = (
                "unavailable" if (declared_tel_mode == "sdk" and item["terminal"]) else "not_instrumented"
            )
        else:
            completeness = "legacy_only"

        started_at = item["created_at"]
        finished_at = item["finished_at"]
        ref_end = finished_at or now_dt
        duration_sec = round(max(0.0, (ref_end - started_at).total_seconds()), 3)

        prog = _compute_progress_and_eta(
            spider_kind=spider_kind_str,
            control_status=item["control_status"],
            exit_status=item["exit_status"],
            started_at=started_at,
            now_dt=now_dt,
            duration_seconds=duration_sec,
            assessment=assessment,
            requests_succeeded=req_succ,
            requests_failed=req_failed,
            prior_samples=item["prior_samples"],
            prior_last_progress_at=item["prior_last_progress_at"],
            mon_cfg=mon_cfg,
            script_processed=script_processed,
            script_errors=script_errors,
            script_last_progress_at=script_lpa_dt,
        )

        # 仅在终态、资源占用已释放、验收态已收敛（未知态须已人工结案）且非代理瞬时故障时封口
        proxy_grace_expired = (
            finished_at is not None
            and (now_dt - finished_at).total_seconds() >= PROXY_FINALIZE_GRACE_SECONDS
        )
        settled_verdict = (
            item["exit_status"] == "NOT_STARTED"
            or (
                not item["has_claim"]
                and (
                    item["acceptance_status"] in ("PASSED", "FAILED", "NOT_APPLICABLE", "NOT_CONFIGURED")
                    or (item["acceptance_status"] == "UNKNOWN" and item["manual_closed"])
                )
            )
        )
        finalized = bool(
            item["terminal"]
            and settled_verdict
            and (not proxy_transient_failure or proxy_grace_expired)
        )

        rel_snap = snap.get("release") or {}
        rbm_values = {
            "crawl_run_id": item["run_id"],
            "project_id": str(snap.get("project_id") or ""),
            "environment": str(dep.get("environment") or ""),
            "job_id": str(snap.get("job_id") or ""),
            "entry": str(snap.get("entry") or ""),
            "release_id": str(rel_snap.get("id") or ""),
            "git_sha": str(rel_snap.get("git_sha") or "")[:40],
            "spider_kind": str(snap.get("spider_kind") or "Spider"),
            "started_at": started_at,
            "finished_at": finished_at,
            "duration_seconds": duration_sec,
            "control_status": item["control_status"],
            "acceptance_status": item["acceptance_status"],
            "requests_succeeded": req_succ,
            "requests_failed": req_failed,
            "requests_dead": req_dead,
            "requests_uncertain": req_uncertain,
            "parse_errors": tmetric.get("parse_errors"),
            "retries_total": tmetric.get("retries"),
            "avg_latency_ms": tmetric.get("avg_latency_ms"),
            "p95_latency_ms": tmetric.get("p95_latency_ms"),
            "items_extracted": tmetric.get("items_extracted"),
            "items_validated": tmetric.get("items_validated"),
            "items_committed": committed_sum if (any_sink and all_committed_known) else None,
            "items_inserted": inserted_sum if (any_sink and not any_ambiguous) else None,
            "items_updated": updated_sum if (any_sink and not any_ambiguous) else None,
            "items_ignored": ignored_sum if (any_sink and not any_ambiguous) else None,
            "items_failed": failed_sum if (any_sink and all_failed_known) else None,
            "sink_breakdown": sink_breakdown or None,
            "field_quality_stage": fq_stage,
            "field_sample_total": field_sample_total if fq_rows else None,
            "field_sample_rate": min_sample_rate,
            "field_anomaly_count": anomaly_count,
            "telemetry_completeness": completeness,
            "custom_metrics": tmetric.get("custom"),
            "parser_breakdown": tmetric.get("parsers"),
            "current_stage": script_stage,
            "script_processed": script_processed,
            "script_written": script_written,
            "script_errors": script_errors,
            "script_artifact_reports": script_artifact_reports,
            "is_dry_run": bool(snap.get("dry_run") is True),
            **prog,
            "finalized": finalized,
            "updated_at": now_dt,
        }
        sample_rows = [
            {
                "crawl_run_id": item["run_id"],
                "execution_id": s["execution_id"],
                "target_name": s["target_name"],
                "parser_name": s["parser_name"],
                "field_name": s["field_name"],
                "stage": s["stage"],
                "error_code": s["error_code"],
                "expected_type": s["expected_type"],
                "actual_type": s["actual_type"],
                "record_fingerprint": s["record_fingerprint"],
                "safe_hint": s["safe_hint"],
                "occurred_at": s["occurred_at"] or now_dt,
            }
            for s in merged["samples"]
        ]
        meta = {
            "existed_before": item["existed_before"],
            "status_changed": item["status_changed"],
            "has_telemetry": merged["has_telemetry"],
            "preserve_prior_telemetry": proxy_transient_failure,
            "primary_execution_id": item["primary_execution_id"],
        }
        prepared.append((rbm_values, fq_rows, sample_rows, meta))

    # 3. 逐条独立短写事务落库（不先对缺失行 FOR UPDATE，避免 InnoDB 间隙锁死锁并防护旧快照回退覆盖）
    _TELEMETRY_PRESERVE_COLS = (
        "parse_errors",
        "retries_total",
        "avg_latency_ms",
        "p95_latency_ms",
        "items_extracted",
        "items_validated",
        "field_quality_stage",
        "field_sample_total",
        "field_sample_rate",
        "field_anomaly_count",
        "custom_metrics",
        "parser_breakdown",
        "current_stage",
        "script_processed",
        "script_written",
        "script_errors",
        "script_artifact_reports",
    )
    written = 0
    prepared.sort(key=lambda entry: entry[0]["crawl_run_id"])
    for rbm_values, fq_rows, sample_rows, meta in prepared:
        run_id = rbm_values["crawl_run_id"]
        try:
            with engine_db_lock(engine), engine.begin() as conn:
                inserted = False
                if not meta["existed_before"]:
                    try:
                        with conn.begin_nested():
                            conn.execute(run_business_metrics.insert().values(**rbm_values))
                        inserted = True
                    except sa.exc.IntegrityError:
                        inserted = False

                if not inserted:
                    existing = conn.execute(
                        sa.select(run_business_metrics)
                        .where(run_business_metrics.c.crawl_run_id == run_id)
                        .with_for_update()
                    ).one_or_none()
                    if existing is None:
                        conn.execute(run_business_metrics.insert().values(**rbm_values))
                    else:
                        live_acc = conn.scalar(
                            sa.select(crawl_run.c.acceptance_status).where(crawl_run.c.id == run_id)
                        )
                        same_verdict = existing.acceptance_status == live_acc
                        if existing.finalized and same_verdict and not rbm_values["finalized"]:
                            continue
                        if (
                            existing.updated_at is not None
                            and _to_naive_utc(existing.updated_at) > rbm_values["updated_at"]
                            and same_verdict
                        ):
                            continue
                        update_cols = {k: v for k, v in rbm_values.items() if k != "crawl_run_id"}
                        if meta["preserve_prior_telemetry"]:
                            for col in _TELEMETRY_PRESERVE_COLS:
                                update_cols[col] = getattr(existing, col)
                            if update_cols["requests_succeeded"] is None and existing.requests_succeeded is not None:
                                update_cols["requests_succeeded"] = existing.requests_succeeded
                            if update_cols["requests_failed"] is None and existing.requests_failed is not None:
                                update_cols["requests_failed"] = existing.requests_failed
                            if existing.telemetry_completeness in ("complete", "partial_gaps"):
                                update_cols["telemetry_completeness"] = "partial_gaps"
                        conn.execute(
                            run_business_metrics.update()
                            .where(run_business_metrics.c.crawl_run_id == run_id)
                            .values(**update_cols)
                        )

                if not meta["preserve_prior_telemetry"]:
                    if fq_rows:
                        conn.execute(
                            run_field_quality.delete().where(run_field_quality.c.crawl_run_id == run_id)
                        )
                        conn.execute(run_field_quality.insert(), fq_rows)
                    elif meta["status_changed"] and meta["has_telemetry"]:
                        conn.execute(
                            run_field_quality.delete().where(run_field_quality.c.crawl_run_id == run_id)
                        )
                    if sample_rows:
                        conn.execute(
                            run_quality_samples.delete().where(run_quality_samples.c.crawl_run_id == run_id)
                        )
                        conn.execute(run_quality_samples.insert(), sample_rows)
                    elif meta["has_telemetry"]:
                        conn.execute(
                            run_quality_samples.delete().where(run_quality_samples.c.crawl_run_id == run_id)
                        )
            written += 1
            if (
                rbm_values.get("spider_kind") == "PythonScript"
                and rbm_values.get("is_dry_run") is not True
                and not meta["preserve_prior_telemetry"]
            ):
                try:
                    from strider_console.services import alerts

                    with engine_db_lock(engine), engine.begin() as alert_conn:
                        alerts.sync_script_stage_alerts(
                            alert_conn,
                            run_id=run_id,
                            rbm_values=rbm_values,
                            checked_at=now_dt,
                            preserve_prior_telemetry=False,
                            sampled_execution_id=meta["primary_execution_id"],
                        )
                except Exception as exc:
                    LOG.warning(
                        "同步脚本运行 %s 阶段异常告警失败（不影响监控落库）: %s",
                        run_id,
                        type(exc).__name__,
                    )
        except sa.exc.OperationalError as exc:
            LOG.warning("写入运行 %s 业务监控汇总遇到瞬时数据库争用，已延后重试: %s", run_id, type(exc).__name__)
    return written


def read_run_business_summary(conn, run_id: str) -> dict | None:
    """按主键单行读取运行业务监控摘要，供 RunDetail / BatchMonitor / TaskMonitor 展示速率与 ETA。"""
    row = conn.execute(
        sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == run_id)
    ).one_or_none()
    if row is None:
        return None
    slowest_parser = None
    if isinstance(row.parser_breakdown, dict) and row.parser_breakdown:
        ranked = [
            (pname, float(pstat["avg_latency_ms"]))
            for pname, pstat in row.parser_breakdown.items()
            if isinstance(pstat, dict) and type(pstat.get("avg_latency_ms")) in (int, float)
        ]
        if ranked:
            pname, plat = max(ranked, key=lambda x: x[1])
            slowest_parser = {"name": pname, "avg_latency_ms": plat}
    return {
        "duration_seconds": row.duration_seconds,
        "requests_succeeded": row.requests_succeeded,
        "requests_failed": row.requests_failed,
        "parse_errors": row.parse_errors,
        "retries_total": row.retries_total,
        "avg_latency_ms": row.avg_latency_ms,
        "p95_latency_ms": row.p95_latency_ms,
        "items_extracted": row.items_extracted,
        "items_validated": row.items_validated,
        "items_committed": row.items_committed,
        "field_quality_stage": row.field_quality_stage,
        "field_sample_total": row.field_sample_total,
        "field_sample_rate": row.field_sample_rate,
        "field_anomaly_count": row.field_anomaly_count,
        "telemetry_completeness": row.telemetry_completeness,
        "work_total": row.work_total,
        "work_done": row.work_done,
        "work_todo": row.work_todo,
        "work_doing": row.work_doing,
        "work_failed": row.work_failed,
        "effective_rate_per_min": row.effective_rate_per_min,
        "last_progress_at": utc_text(row.last_progress_at) if row.last_progress_at else None,
        "eta_seconds": row.eta_seconds,
        "eta_status": row.eta_status,
        "eta_reason": row.eta_reason,
        "overrun_risk": bool(row.overrun_risk),
        "slowest_parser": slowest_parser,
        "custom_metrics": row.custom_metrics or {},
        "current_stage": row.current_stage,
        "script_processed": row.script_processed,
        "script_written": row.script_written,
        "script_errors": row.script_errors,
        "script_artifact_reports": row.script_artifact_reports or [],
        "is_dry_run": bool(row.is_dry_run),
        "updated_at": utc_text(row.updated_at),
    }

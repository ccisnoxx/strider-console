"""独立 Prometheus Exposition Exporter（Text Format 0.0.4）与低基数护栏。

边界约束：
1. 与单运行只读 JSON 接口 `/runs/<id>/metrics` 严格分离，绝不在 Prometheus 抓取时扫描业务库或业务 Redis。
2. 禁止高基数字段（crawl_run_id、execution_id、request_id、container_id、trace_id、url 等）进入指标标签。
3. 缺失数据时仅暴露新鲜度时间戳与缺口计数，绝不补零掩盖采样中断。
4. 平台指标与日志只用于趋势、容量与排障告警，绝不替代 MySQL 中的退出证明与提交证据。
"""

from __future__ import annotations

import hmac
import logging
import math
import threading
import time
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable

import sqlalchemy as sa

from strider_console.dispatcher.isolation import RouteTracker, engine_db_lock
from strider_console.models import (
    alert_notification,
    crawl_run,
    dispatch_outbox,
    execution,
    execution_node,
    resource_claim,
    trigger_record,
)
from strider_console.services import artifact_verifier, logs, publications
from strider_console.services.evidence import open_manual_review_clause
from strider_console.services.platform_metrics_rollup import (
    read_platform_metric_rollup,
    refresh_platform_metric_rollup,
)

LOG = logging.getLogger(__name__)
PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

FORBIDDEN_LABELS = frozenset(
    {
        "crawl_run_id",
        "execution_id",
        "control_run_id",
        "request_id",
        "container_id",
        "trace_id",
        "url",
        "error_message",
        "field_name",
        "parser_name",
        "target_name",
    }
)
DEFAULT_LATENCY_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0)


def _escape_label_value(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_labels(labels: dict[str, str] | None) -> str:
    if not labels:
        return ""
    bad = FORBIDDEN_LABELS & labels.keys()
    if bad:
        raise ValueError(f"禁止高基数指标标签: {sorted(bad)}")
    parts = [f'{k}="{_escape_label_value(str(v))}"' for k, v in sorted(labels.items())]
    return "{" + ",".join(parts) + "}"


def _format_number(value: int | float) -> str:
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, int):
        return str(value)
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "+Inf" if value > 0 else "-Inf"
    return f"{value:.6f}".rstrip("0").rstrip(".") or "0"


class LatencyHistogram:
    """线程安全的 Prometheus 累积直方图。"""

    def __init__(self, buckets: tuple[float, ...] = DEFAULT_LATENCY_BUCKETS):
        self.buckets = tuple(sorted(float(b) for b in buckets))
        self._lock = threading.Lock()
        self._counts = [0 for _ in self.buckets]
        self._total_count = 0
        self._total_sum = 0.0

    def observe(self, value: float) -> None:
        v = max(0.0, float(value))
        with self._lock:
            for idx, bound in enumerate(self.buckets):
                if v <= bound:
                    self._counts[idx] += 1
            self._total_count += 1
            self._total_sum += v

    def snapshot(self) -> tuple[list[tuple[str, int]], int, float]:
        with self._lock:
            rows = [(_format_number(bound), cnt) for bound, cnt in zip(self.buckets, self._counts)]
            rows.append(("+Inf", self._total_count))
            return rows, self._total_count, self._total_sum


class RuntimeMetrics:
    """派发器进程内运行态延迟与调度心跳观测容器。"""

    def __init__(self, *, max_tracked_stops: int = 2048) -> None:
        self._lock = threading.Lock()
        self._last_scheduler_tick: float | None = None
        self._stop_confirmed_at: dict[str, datetime] = {}
        self._max_tracked_stops = max(16, int(max_tracked_stops))
        self.schedule_due_lag = LatencyHistogram()
        self.dispatch_start_confirm = LatencyHistogram()
        self.stop_request_to_confirm = LatencyHistogram()
        self.stop_confirm_to_exit = LatencyHistogram()
        self._retention_pruned: dict[str, int] = {
            "delivery_commit": 0,
            "run_checkpoint": 0,
            "run_quality_samples": 0,
            "alert_notification": 0,
            "login_session": 0,
        }
        self._retention_errors_total: int = 0
        self._retention_last_success_ts: float | None = None
        self._maintenance: dict[str, dict[str, Any]] = {}

    def record_maintenance_start(self, task_id: str, timestamp: float | None = None) -> None:
        ts = time.time() if timestamp is None else float(timestamp)
        with self._lock:
            state = self._maintenance.setdefault(task_id, {})
            state["last_started_ts"] = ts

    def record_maintenance_finish(
        self, task_id: str, *, success: bool, timestamp: float | None = None
    ) -> None:
        ts = time.time() if timestamp is None else float(timestamp)
        with self._lock:
            state = self._maintenance.setdefault(task_id, {})
            if success:
                state["last_success_ts"] = ts
                state["consecutive_failures"] = 0
            else:
                state["last_error_ts"] = ts
                state["consecutive_failures"] = int(state.get("consecutive_failures", 0)) + 1

    def maintenance_snapshot(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return {key: dict(value) for key, value in self._maintenance.items()}

    def record_retention_pass(
        self,
        pruned_by_target: dict[str, int],
        *,
        errors: int = 0,
        timestamp: float | None = None,
    ) -> None:
        ts = time.time() if timestamp is None else float(timestamp)
        with self._lock:
            for target, cnt in pruned_by_target.items():
                if target in self._retention_pruned and type(cnt) is int and cnt > 0:
                    self._retention_pruned[target] += cnt
            err_n = max(0, int(errors))
            self._retention_errors_total += err_n
            if err_n == 0:
                self._retention_last_success_ts = ts

    def retention_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "pruned_by_target": dict(self._retention_pruned),
                "errors_total": self._retention_errors_total,
                "last_success_ts": self._retention_last_success_ts,
            }

    def record_scheduler_tick(self, timestamp: float | None = None) -> None:
        ts = time.time() if timestamp is None else float(timestamp)
        with self._lock:
            self._last_scheduler_tick = ts

    @property
    def last_scheduler_tick(self) -> float | None:
        with self._lock:
            return self._last_scheduler_tick

    @staticmethod
    def _delta_seconds(end_dt: datetime | None, start_dt: datetime | None) -> float | None:
        if end_dt is None or start_dt is None:
            return None
        end_utc = end_dt.replace(tzinfo=UTC) if end_dt.tzinfo is None else end_dt.astimezone(UTC)
        start_utc = (
            start_dt.replace(tzinfo=UTC) if start_dt.tzinfo is None else start_dt.astimezone(UTC)
        )
        return max(0.0, (end_utc - start_utc).total_seconds())

    def observe_schedule_due_lag(self, observed_at: datetime, scheduled_at: datetime) -> None:
        lag = self._delta_seconds(observed_at, scheduled_at)
        if lag is not None:
            self.schedule_due_lag.observe(lag)

    def observe_start_confirmed(self, confirmed_at: datetime, created_at: datetime | None) -> None:
        lag = self._delta_seconds(confirmed_at, created_at)
        if lag is not None:
            self.dispatch_start_confirm.observe(lag)

    def record_stop_confirmed(
        self,
        execution_id: str,
        confirmed_at: datetime,
        requested_at: datetime | None,
    ) -> None:
        lag = self._delta_seconds(confirmed_at, requested_at)
        if lag is not None:
            self.stop_request_to_confirm.observe(lag)
        with self._lock:
            self._stop_confirmed_at[execution_id] = confirmed_at
            while len(self._stop_confirmed_at) > self._max_tracked_stops:
                oldest = next(iter(self._stop_confirmed_at))
                if oldest == execution_id:
                    break
                self._stop_confirmed_at.pop(oldest, None)

    def observe_stop_exit_verified(
        self,
        execution_id: str,
        verified_at: datetime,
        fallback_requested_at: datetime | None = None,
    ) -> None:
        with self._lock:
            confirmed_at = self._stop_confirmed_at.pop(execution_id, None)
        origin = confirmed_at or fallback_requested_at
        lag = self._delta_seconds(verified_at, origin)
        if lag is not None:
            self.stop_confirm_to_exit.observe(lag)


class PrometheusTextBuilder:
    def __init__(self) -> None:
        self._lines: list[str] = []

    def add_metric(
        self,
        name: str,
        metric_type: str,
        help_text: str,
        samples: list[tuple[dict[str, str] | None, int | float]],
    ) -> None:
        self._lines.append(f"# HELP {name} {help_text}")
        self._lines.append(f"# TYPE {name} {metric_type}")
        for labels, value in samples:
            self._lines.append(f"{name}{_format_labels(labels)} {_format_number(value)}")

    def add_histogram(
        self,
        name: str,
        help_text: str,
        histogram: LatencyHistogram,
        labels: dict[str, str] | None = None,
    ) -> None:
        buckets, total_count, total_sum = histogram.snapshot()
        self._lines.append(f"# HELP {name} {help_text}")
        self._lines.append(f"# TYPE {name} histogram")
        base = dict(labels or {})
        for le, count in buckets:
            self._lines.append(
                f"{name}_bucket{_format_labels({**base, 'le': le})} {_format_number(count)}"
            )
        self._lines.append(f"{name}_sum{_format_labels(base)} {_format_number(total_sum)}")
        self._lines.append(f"{name}_count{_format_labels(base)} {_format_number(total_count)}")

    def render(self) -> str:
        return "\n".join(self._lines) + ("\n" if self._lines else "")


def _age_seconds(dt: datetime | str | None, now_dt: datetime) -> float | None:
    if dt is None:
        return None
    if isinstance(dt, str):
        try:
            parsed = datetime.fromisoformat(dt.replace("Z", "+00:00"))
        except ValueError:
            return None
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(UTC).replace(tzinfo=None)
        dt = parsed
    elif dt.tzinfo is not None:
        dt = dt.astimezone(UTC).replace(tzinfo=None)
    return max(0.0, (now_dt - dt).total_seconds())


def collect_platform_metrics(
    engine: sa.Engine,
    *,
    tracker: RouteTracker | None = None,
    publications_root: str | Path | None = None,
    runtime_metrics: RuntimeMetrics | None = None,
    now: float | None = None,
) -> str:
    """采集平台 MySQL、调度隔离池、节点心跳与告警 Outbox 指标（不访问任何业务库）。"""
    now_ts = time.time() if now is None else float(now)
    now_dt = datetime.fromtimestamp(now_ts, UTC).replace(tzinfo=None)
    builder = PrometheusTextBuilder()

    # 业务指标先推进受水位保护的低基数投影。后续查询只读取投影表，避免每次
    # Prometheus scrape 对 run_business_metrics 历史全表执行聚合。
    try:
        refresh_platform_metric_rollup(engine, now=now_dt)
    except Exception:
        LOG.exception("平台业务指标增量 rollup 刷新失败")

    with engine_db_lock(engine):
        with engine.connect() as conn:
            # 1. 计划与触发统计
            trigger_rows = conn.execute(
                sa.select(
                    trigger_record.c.source,
                    trigger_record.c.decision,
                    sa.func.count(),
                ).group_by(trigger_record.c.source, trigger_record.c.decision)
            ).all()

            # 2. 派发与停止积压
            pending_start_count, oldest_start_dt = conn.execute(
                sa.select(sa.func.count(), sa.func.min(dispatch_outbox.c.created_at))
                .select_from(dispatch_outbox.join(execution))
                .where(
                    ~execution.c.superseded,
                    dispatch_outbox.c.action == "START",
                    dispatch_outbox.c.phase.in_(("PENDING", "CLAIMED")),
                )
            ).one()

            pending_stop_count, oldest_stop_dt = conn.execute(
                sa.select(sa.func.count(), sa.func.min(dispatch_outbox.c.created_at))
                .select_from(dispatch_outbox.join(execution))
                .where(
                    ~execution.c.superseded,
                    dispatch_outbox.c.action == "STOP",
                    dispatch_outbox.c.phase != "CONFIRMED",
                )
            ).one()

            # 3. 结算、合作组、资源占用与人工核对
            held_exists = sa.exists().where(resource_claim.c.crawl_run_id == execution.c.crawl_run_id)
            exited_unsettled_count, oldest_unsettled_dt = conn.execute(
                sa.select(
                    sa.func.count(),
                    sa.func.min(
                        sa.func.coalesce(
                            execution.c.exit_verified_at,
                            execution.c.observed_at,
                            execution.c.created_at,
                        )
                    ),
                ).where(
                    ~execution.c.superseded,
                    execution.c.exit_status == "VERIFIED",
                    held_exists,
                )
            ).one()

            coop_waiting = conn.scalar(
                sa.select(sa.func.count())
                .select_from(execution)
                .where(
                    ~execution.c.superseded,
                    execution.c.role == "seeder",
                    held_exists,
                )
            ) or 0

            held_claims_count, oldest_claim_dt = conn.execute(
                sa.select(sa.func.count(), sa.func.min(crawl_run.c.created_at))
                .select_from(resource_claim.join(crawl_run, resource_claim.c.crawl_run_id == crawl_run.c.id))
                .where(resource_claim.c.crawl_run_id.is_not(None))
            ).one()

            session_claims_count, oldest_session_claim_dt = conn.execute(
                sa.select(sa.func.count(), sa.func.min(crawl_run.c.created_at))
                .select_from(resource_claim.join(crawl_run, resource_claim.c.crawl_run_id == crawl_run.c.id))
                .where(
                    resource_claim.c.crawl_run_id.is_not(None),
                    resource_claim.c.resource_key.startswith('["session",', autoescape=True),
                )
            ).one()

            manual_open_count = conn.scalar(
                sa.select(sa.func.count())
                .select_from(execution)
                .where(
                    ~execution.c.superseded,
                    open_manual_review_clause(execution.c.id, execution.c.owner_epoch),
                )
            ) or 0

            # 4. 节点容量与槽位占用（按 environment, pool 聚合）
            node_rows = conn.execute(
                sa.select(
                    execution_node.c.environment,
                    execution_node.c.pool,
                    sa.func.sum(execution_node.c.capacity),
                    sa.func.sum(sa.case((execution_node.c.accepting.is_(True), 1), else_=0)),
                    sa.func.count(),
                ).group_by(execution_node.c.environment, execution_node.c.pool)
            ).all()

            node_slot_keys = conn.execute(
                sa.select(resource_claim.c.resource_key).where(
                    resource_claim.c.crawl_run_id.is_not(None),
                    resource_claim.c.resource_key.startswith('["node",', autoescape=True),
                )
            ).scalars().all()

            # 5. 告警 Outbox 积压与重试
            pending_alerts = conn.execute(
                sa.select(alert_notification.c.attempts, alert_notification.c.payload).where(
                    alert_notification.c.sent_at.is_(None),
                    alert_notification.c.reason != "dead_letter",
                )
            ).all()

            # 6. 业务监控严格低基数汇总从增量投影读取，不扫描 run_business_metrics 历史表。
            rollup_rows = read_platform_metric_rollup(conn)
            biz_scopes = sorted(
                (str(row.project_id), str(row.environment))
                for row in rollup_rows
                if row.metric_name == "business_scope"
            )
            biz_run_rows = [
                (row.project_id, row.environment, row.acceptance_status, row.value)
                for row in rollup_rows
                if row.metric_name == "business_runs"
            ]
            biz_committed_rows = [
                (row.project_id, row.environment, row.job_id, row.value)
                for row in rollup_rows
                if row.metric_name == "business_items_committed"
            ]
            biz_stalled_rows = [
                (row.project_id, row.environment, row.value)
                for row in rollup_rows
                if row.metric_name == "business_stalled_runs"
            ]
            biz_anomaly_rows = [
                (row.project_id, row.environment, row.value)
                for row in rollup_rows
                if row.metric_name == "business_field_anomaly_jobs"
            ]

    # 计划指标
    if runtime_metrics is not None:
        if runtime_metrics.last_scheduler_tick is not None:
            builder.add_metric(
                "strider_scheduler_last_tick_timestamp_seconds",
                "gauge",
                "Unix timestamp of the most recent scheduler tick.",
                [(None, runtime_metrics.last_scheduler_tick)],
            )
        builder.add_histogram(
            "strider_schedule_due_lag_seconds",
            "Lag between schedule due time and trigger acceptance.",
            runtime_metrics.schedule_due_lag,
        )
        builder.add_histogram(
            "strider_dispatch_start_confirm_seconds",
            "Latency from trigger acceptance to START confirmation.",
            runtime_metrics.dispatch_start_confirm,
        )
        builder.add_histogram(
            "strider_stop_request_to_confirm_seconds",
            "Latency from STOP request to control confirmation.",
            runtime_metrics.stop_request_to_confirm,
        )
        builder.add_histogram(
            "strider_stop_confirm_to_exit_seconds",
            "Latency from STOP confirmation to verified worker exit.",
            runtime_metrics.stop_confirm_to_exit,
        )
        ret_snap = runtime_metrics.retention_snapshot()
        builder.add_metric(
            "strider_retention_pruned_rows_total",
            "counter",
            "Cumulative platform rows pruned safely by background retention maintenance.",
            [
                ({"target": target}, int(cnt))
                for target, cnt in sorted(ret_snap["pruned_by_target"].items())
            ],
        )
        builder.add_metric(
            "strider_retention_errors_total",
            "counter",
            "Cumulative errors observed during platform retention maintenance passes.",
            [(None, int(ret_snap["errors_total"]))],
        )
        if ret_snap["last_success_ts"] is not None:
            builder.add_metric(
                "strider_retention_last_success_timestamp_seconds",
                "gauge",
                "Unix timestamp of the most recent error-free platform retention pass.",
                [(None, float(ret_snap["last_success_ts"]))],
            )
        maintenance = runtime_metrics.maintenance_snapshot()
        if maintenance:
            builder.add_metric(
                "strider_maintenance_task_consecutive_failures",
                "gauge",
                "Consecutive failures for each bounded maintenance task.",
                [
                    ({"task": task}, int(state.get("consecutive_failures", 0)))
                    for task, state in sorted(maintenance.items())
                ],
            )
            builder.add_metric(
                "strider_maintenance_task_last_started_timestamp_seconds",
                "gauge",
                "Unix timestamp of the most recent maintenance task start.",
                [
                    ({"task": task}, float(state.get("last_started_ts") or 0.0))
                    for task, state in sorted(maintenance.items())
                ],
            )
            builder.add_metric(
                "strider_maintenance_task_last_success_timestamp_seconds",
                "gauge",
                "Unix timestamp of the most recent successful maintenance task run.",
                [
                    ({"task": task}, float(state.get("last_success_ts") or 0.0))
                    for task, state in sorted(maintenance.items())
                ],
            )
            builder.add_metric(
                "strider_maintenance_task_last_error_timestamp_seconds",
                "gauge",
                "Unix timestamp of the most recent failed maintenance task run.",
                [
                    ({"task": task}, float(state.get("last_error_ts") or 0.0))
                    for task, state in sorted(maintenance.items())
                ],
            )

    builder.add_metric(
        "strider_triggers_total",
        "counter",
        "Total trigger decisions grouped by source and decision.",
        [
            ({"source": str(src), "decision": str(dec)}, int(cnt))
            for src, dec, cnt in trigger_rows
        ],
    )

    # 派发与停止积压
    builder.add_metric(
        "strider_dispatch_pending_count",
        "gauge",
        "Current START intents waiting for dispatch.",
        [(None, int(pending_start_count or 0))],
    )
    if pending_start_count and oldest_start_dt is not None:
        age = _age_seconds(oldest_start_dt, now_dt)
        if age is not None:
            builder.add_metric(
                "strider_dispatch_pending_oldest_age_seconds",
                "gauge",
                "Age in seconds of the oldest pending START intent.",
                [(None, age)],
            )

    builder.add_metric(
        "strider_stop_pending_count",
        "gauge",
        "Current STOP intents awaiting confirmation.",
        [(None, int(pending_stop_count or 0))],
    )
    if pending_stop_count and oldest_stop_dt is not None:
        age = _age_seconds(oldest_stop_dt, now_dt)
        if age is not None:
            builder.add_metric(
                "strider_stop_pending_oldest_age_seconds",
                "gauge",
                "Age in seconds of the oldest unconfirmed STOP intent.",
                [(None, age)],
            )

    # 隔离池与路由指标
    if tracker is not None:
        pools = tracker.pool_snapshot()
        builder.add_metric(
            "strider_dispatch_pool_workers",
            "gauge",
            "Configured worker threads per isolated dispatcher pool.",
            [({"pool": name}, info["max_workers"]) for name, info in sorted(pools.items())],
        )
        builder.add_metric(
            "strider_dispatch_pool_running",
            "gauge",
            "Currently executing tasks per isolated dispatcher pool.",
            [({"pool": name}, info["running"]) for name, info in sorted(pools.items())],
        )
        builder.add_metric(
            "strider_dispatch_pool_queued",
            "gauge",
            "Currently queued tasks per isolated dispatcher pool.",
            [({"pool": name}, info["queued"]) for name, info in sorted(pools.items())],
        )
        maintenance_pool = pools.get("maintenance")
        if maintenance_pool is not None:
            builder.add_metric(
                "strider_maintenance_queue_depth",
                "gauge",
                "Current number of maintenance tasks waiting for a worker.",
                [(None, int(maintenance_pool["queued"]))],
            )
            builder.add_metric(
                "strider_maintenance_queue_running",
                "gauge",
                "Current number of maintenance tasks running.",
                [(None, int(maintenance_pool["running"]))],
            )
            builder.add_metric(
                "strider_maintenance_queue_capacity",
                "gauge",
                "Configured maintenance worker and queue capacity.",
                [
                    (
                        None,
                        int(maintenance_pool["max_workers"] + maintenance_pool["max_queued"]),
                    )
                ],
            )
            builder.add_metric(
                "strider_maintenance_queue_lag_seconds",
                "gauge",
                "Age in seconds of the oldest queued maintenance task.",
                [(None, float(maintenance_pool["queued_oldest_age_seconds"]))],
            )
        builder.add_metric(
            "strider_dispatch_pool_rejected_queue_full_total",
            "counter",
            "Submissions deferred because the bounded pool queue was full.",
            [({"pool": name}, info["rejected_queue_full"]) for name, info in sorted(pools.items())],
        )

        # 按低基数 control_ref 聚合路由健康度
        by_ctrl: dict[str, dict[str, float | int]] = {}
        for (control_ref, _ns), st in tracker.snapshot().items():
            agg = by_ctrl.setdefault(
                control_ref,
                {"in_flight": 0, "max_failures": 0, "max_backoff": 0.0, "backed_off": 0},
            )
            agg["in_flight"] = int(agg["in_flight"]) + int(st["in_flight"])
            agg["max_failures"] = max(int(agg["max_failures"]), int(st["consecutive_failures"]))
            agg["max_backoff"] = max(float(agg["max_backoff"]), float(st["backoff_remaining_sec"]))
            if st["backed_off"]:
                agg["backed_off"] = int(agg["backed_off"]) + 1
        if by_ctrl:
            builder.add_metric(
                "strider_route_in_flight",
                "gauge",
                "Active in-flight operations aggregated by control_ref.",
                [({"control_ref": ref}, data["in_flight"]) for ref, data in sorted(by_ctrl.items())],
            )
            builder.add_metric(
                "strider_route_consecutive_failures_max",
                "gauge",
                "Maximum consecutive transport failures across namespaces on a control_ref.",
                [({"control_ref": ref}, data["max_failures"]) for ref, data in sorted(by_ctrl.items())],
            )
            builder.add_metric(
                "strider_route_backoff_remaining_max_seconds",
                "gauge",
                "Maximum remaining backoff delay in seconds on a control_ref.",
                [({"control_ref": ref}, data["max_backoff"]) for ref, data in sorted(by_ctrl.items())],
            )
            builder.add_metric(
                "strider_route_backed_off_count",
                "gauge",
                "Number of namespaces currently backed off on a control_ref.",
                [({"control_ref": ref}, data["backed_off"]) for ref, data in sorted(by_ctrl.items())],
            )

    # 结算、合作组、资源占用与人工核对
    builder.add_metric(
        "strider_runs_exited_unsettled",
        "gauge",
        "Verified-exit executions whose crawl_run still holds resource claims.",
        [(None, int(exited_unsettled_count or 0))],
    )
    if exited_unsettled_count and oldest_unsettled_dt is not None:
        age = _age_seconds(oldest_unsettled_dt, now_dt)
        if age is not None:
            builder.add_metric(
                "strider_runs_exited_unsettled_oldest_age_seconds",
                "gauge",
                "Age in seconds of the oldest verified-exit unsettled execution.",
                [(None, age)],
            )
    builder.add_metric(
        "strider_cooperation_groups_waiting",
        "gauge",
        "Cooperative seeder groups still holding resource claims.",
        [(None, int(coop_waiting))],
    )
    builder.add_metric(
        "strider_resource_claims_held",
        "gauge",
        "Total active resource claims currently held by runs.",
        [(None, int(held_claims_count or 0))],
    )
    if held_claims_count and oldest_claim_dt is not None:
        age = _age_seconds(oldest_claim_dt, now_dt)
        if age is not None:
            builder.add_metric(
                "strider_resource_claims_oldest_age_seconds",
                "gauge",
                "Age in seconds of the oldest run still holding resource claims.",
                [(None, age)],
            )
    builder.add_metric(
        "strider_session_claims_held",
        "gauge",
        "Active exclusive shared-session resource claims currently held by runs.",
        [(None, int(session_claims_count or 0))],
    )
    if session_claims_count and oldest_session_claim_dt is not None:
        age = _age_seconds(oldest_session_claim_dt, now_dt)
        if age is not None:
            builder.add_metric(
                "strider_session_claims_oldest_age_seconds",
                "gauge",
                "Age in seconds of the oldest run still holding an exclusive session_slot claim.",
                [(None, age)],
            )
    builder.add_metric(
        "strider_manual_review_open",
        "gauge",
        "Executions currently awaiting manual review closure.",
        [(None, int(manual_open_count))],
    )

    # 节点槽位与心跳年龄
    used_by_pool: dict[tuple[str, str], int] = {}
    import json

    for raw_key in node_slot_keys:
        try:
            parts = json.loads(raw_key)
        except ValueError:
            continue
        if isinstance(parts, list) and len(parts) >= 4 and parts[0] == "node":
            scope = (str(parts[2]), str(parts[3]))
            used_by_pool[scope] = used_by_pool.get(scope, 0) + 1

    if node_rows:
        builder.add_metric(
            "strider_node_slots_total",
            "gauge",
            "Total registered execution node slots by environment and pool.",
            [({"environment": env, "pool": pool}, int(cap or 0)) for env, pool, cap, _, _ in node_rows],
        )
        builder.add_metric(
            "strider_node_slots_used",
            "gauge",
            "Currently occupied execution node slots by environment and pool.",
            [
                ({"environment": env, "pool": pool}, used_by_pool.get((env, pool), 0))
                for env, pool, _, _, _ in node_rows
            ],
        )
        builder.add_metric(
            "strider_node_accepting_count",
            "gauge",
            "Number of nodes currently accepting work by environment and pool.",
            [({"environment": env, "pool": pool}, int(acc or 0)) for env, pool, _, acc, _ in node_rows],
        )
        builder.add_metric(
            "strider_node_registered_count",
            "gauge",
            "Total registered nodes by environment and pool.",
            [({"environment": env, "pool": pool}, int(cnt or 0)) for env, pool, _, _, cnt in node_rows],
        )

    if publications_root:
        live_root = Path(publications_root) / "live"
        max_hb_age: dict[str, float] = {}
        if live_root.is_dir():
            for status_file in live_root.glob("*/nodes/*/status.json"):
                try:
                    data = json.loads(status_file.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                obs = data.get("observed_at")
                dep_id = status_file.parents[2].name
                if type(obs) is int:
                    age = max(0.0, now_ts - float(obs))
                    prev = max_hb_age.get(dep_id)
                    if prev is None or age > prev:
                        max_hb_age[dep_id] = age
        if max_hb_age:
            builder.add_metric(
                "strider_node_heartbeat_max_age_seconds",
                "gauge",
                "Maximum node heartbeat age in seconds observed under publications/live.",
                [({"deployment": dep}, age) for dep, age in sorted(max_hb_age.items())],
            )

    # 告警 Outbox 指标
    if biz_run_rows:
        builder.add_metric(
            "strider_business_runs_current",
            "gauge",
            "Current finalized production runs grouped by project, environment, and acceptance status.",
            [
                (
                    {"project_id": str(p), "environment": str(e), "acceptance_status": str(acc)},
                    int(cnt),
                )
                for p, e, acc, cnt in biz_run_rows
            ],
        )
    if biz_committed_rows:
        builder.add_metric(
            "strider_business_items_committed_current",
            "gauge",
            "Current authoritative committed items grouped by project, environment, and job.",
            [
                ({"project_id": str(p), "environment": str(e), "job_id": str(jid)}, int(total or 0))
                for p, e, jid, total in biz_committed_rows
            ],
        )
    stalled_map = {(str(p), str(e)): int(cnt) for p, e, cnt in biz_stalled_rows}
    anomaly_map = {(str(p), str(e)): int(cnt) for p, e, cnt in biz_anomaly_rows}
    builder.add_metric(
        "strider_business_stalled_runs",
        "gauge",
        "Active runs currently detected as stalled without progress.",
        [
            ({"project_id": p, "environment": e}, stalled_map.get((p, e), 0))
            for p, e in biz_scopes
        ]
        if biz_scopes
        else [(None, 0)],
    )
    builder.add_metric(
        "strider_business_field_anomaly_jobs",
        "gauge",
        "Jobs whose latest run observed field quality anomalies.",
        [
            ({"project_id": p, "environment": e}, anomaly_map.get((p, e), 0))
            for p, e in biz_scopes
        ]
        if biz_scopes
        else [(None, 0)],
    )

    builder.add_metric(
        "strider_alert_outbox_pending",
        "gauge",
        "Unsent notifications currently queued in the alert outbox.",
        [(None, len(pending_alerts))],
    )
    total_failed_attempts = sum(max(0, int(att or 0)) for att, _ in pending_alerts)
    builder.add_metric(
        "strider_alert_outbox_failed_attempts_total",
        "gauge",
        "Accumulated delivery retry attempts across currently pending alert notifications.",
        [(None, total_failed_attempts)],
    )
    oldest_alert_age: float | None = None
    for _, payload in pending_alerts:
        if isinstance(payload, dict):
            age = _age_seconds(payload.get("checked_at"), now_dt)
            if age is not None and (oldest_alert_age is None or age > oldest_alert_age):
                oldest_alert_age = age
    if oldest_alert_age is not None:
        builder.add_metric(
            "strider_alert_outbox_oldest_age_seconds",
            "gauge",
            "Age in seconds of the oldest unsent alert notification.",
            [(None, oldest_alert_age)],
        )

    return builder.render()


def collect_node_metrics(agent) -> str:
    """采集远程执行节点侧的容量、采集器健康、Journal 磁盘占用与按执行去重的 Worker 增量吞吐。"""
    builder = PrometheusTextBuilder()
    node_label = {"node": agent.config.node_id}
    backend = agent.backend
    stats = backend.telemetry_snapshot() if backend is not None else {}
    dir_count, total_bytes = logs.journal_disk_usage(agent.config.log_root)

    builder.add_metric(
        "strider_node_agent_capacity",
        "gauge",
        "Configured concurrent slot capacity of the node agent.",
        [(node_label, agent.config.capacity)],
    )
    builder.add_metric(
        "strider_node_agent_active_collectors",
        "gauge",
        "Number of currently active Docker log collector threads on this node.",
        [(node_label, backend.active_collectors if backend is not None else 0)],
    )
    builder.add_metric(
        "strider_node_agent_reattached_runs_total",
        "counter",
        "Total runs reattached for log collection after node agent restart.",
        [(node_label, agent.health_status()["reattached_runs"])],
    )
    dropped_map = stats.get("dropped_by_stream") or {"stdout": 0, "stderr": 0}
    builder.add_metric(
        "strider_telemetry_dropped_total",
        "counter",
        "Total log/metric lines dropped under collector backpressure.",
        [
            ({**node_label, "stream": stream}, int(cnt))
            for stream, cnt in sorted(dropped_map.items())
        ],
    )
    builder.add_metric(
        "strider_telemetry_write_failed_total",
        "counter",
        "Total Journal write failures observed by the node collector.",
        [(node_label, int(stats.get("write_failed_total", 0)))],
    )
    builder.add_metric(
        "strider_telemetry_collector_interrupted_total",
        "counter",
        "Total Docker log collector interruptions (non-zero exit, timeout, or stream error).",
        [(node_label, int(stats.get("collector_interrupted_total", 0)))],
    )
    last_ts = stats.get("last_sample_timestamp")
    if last_ts is not None:
        builder.add_metric(
            "strider_telemetry_last_sample_timestamp_seconds",
            "gauge",
            "Unix timestamp of the most recent metric sample observed by this node.",
            [(node_label, float(last_ts))],
        )
    builder.add_metric(
        "strider_telemetry_journal_bytes",
        "gauge",
        "Total local Journal buffer size in bytes under log_root.",
        [(node_label, total_bytes)],
    )
    builder.add_metric(
        "strider_telemetry_journal_dirs",
        "gauge",
        "Number of execution Journal directories currently retained under log_root.",
        [(node_label, dir_count)],
    )
    art_dirs, art_bytes = (
        artifact_verifier.artifact_storage_usage(agent.config.artifact_root, node_id=agent.config.node_id)
        if agent.config.artifact_root
        else (0, 0)
    )
    art_gc = agent.health_status().get("artifact_gc") or {}
    builder.add_metric(
        "strider_artifact_storage_bytes",
        "gauge",
        "Total local script artifact storage size in bytes under artifact_root for this node.",
        [(node_label, art_bytes)],
    )
    builder.add_metric(
        "strider_artifact_storage_dirs",
        "gauge",
        "Number of per-run artifact directories currently retained under artifact_root for this node.",
        [(node_label, art_dirs)],
    )
    builder.add_metric(
        "strider_artifact_pruned_dirs_total",
        "counter",
        "Cumulative historical artifact directories pruned by node agent GC.",
        [(node_label, int(art_gc.get("pruned_dirs_total", 0)))],
    )
    builder.add_metric(
        "strider_artifact_pruned_bytes_total",
        "counter",
        "Cumulative bytes freed by node agent artifact GC.",
        [(node_label, int(art_gc.get("pruned_bytes_total", 0)))],
    )
    builder.add_metric(
        "strider_worker_requests_succeeded_total",
        "counter",
        "Deduplicated cumulative succeeded requests across short-lived workers on this node.",
        [(node_label, int(stats.get("worker_requests_succeeded_total", 0)))],
    )
    builder.add_metric(
        "strider_worker_requests_failed_total",
        "counter",
        "Deduplicated cumulative failed requests across short-lived workers on this node.",
        [(node_label, int(stats.get("worker_requests_failed_total", 0)))],
    )
    return builder.render()


class MetricsSnapshotCache:
    """有时间界限的后台指标快照缓存：隔离 /metrics 抓取成本，同时暴露快照新鲜度、采集耗时与错误状态。"""

    def __init__(
        self,
        collector: Callable[[], str],
        *,
        scope: str = "platform",
        refresh_interval_sec: float = 10.0,
        stale_after_sec: float | None = None,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if refresh_interval_sec <= 0:
            raise ValueError("refresh_interval_sec 必须大于 0")
        self._collector = collector
        self._scope = str(scope)
        self._refresh_interval = float(refresh_interval_sec)
        self._stale_after = (
            float(stale_after_sec)
            if stale_after_sec is not None
            else max(self._refresh_interval * 2.5, self._refresh_interval + 5.0)
        )
        self._clock = clock
        self._monotonic = monotonic
        self._state_lock = threading.Lock()
        self._refresh_lock = threading.Lock()
        self._lifecycle_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._generation: int = 0
        self._cached_body: str | None = None
        self._last_success_ts: float | None = None
        self._last_success_mono: float | None = None
        self._last_attempt_mono: float | None = None
        self._last_duration_sec: float = 0.0
        self._collection_errors_total: int = 0
        self._last_failed: bool = False

    def refresh(self, *, force: bool = True) -> bool:
        """执行单飞（singleflight）指标采集并更新缓存；非强制调用在锁内复核冷却窗口，防止惊群与故障风暴。"""
        with self._refresh_lock:
            if not force:
                with self._state_lock:
                    if (
                        self._last_attempt_mono is not None
                        and (self._monotonic() - self._last_attempt_mono) < self._refresh_interval
                    ):
                        return not self._last_failed
            t0 = self._monotonic()
            try:
                body = self._collector()
            except Exception:
                now_mono = self._monotonic()
                dur = max(0.0, now_mono - t0)
                with self._state_lock:
                    self._last_attempt_mono = now_mono
                    self._last_duration_sec = dur
                    self._collection_errors_total += 1
                    self._last_failed = True
                LOG.exception("后台指标快照采集失败 (scope=%s)", self._scope)
                return False
            now_mono = self._monotonic()
            dur = max(0.0, now_mono - t0)
            now_wall = self._clock()
            with self._state_lock:
                self._cached_body = body
                self._last_success_ts = now_wall
                self._last_success_mono = now_mono
                self._last_attempt_mono = now_mono
                self._last_duration_sec = dur
                self._last_failed = False
            return True

    def start(self) -> None:
        with self._lifecycle_lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            gen = self._generation
        self.refresh()
        with self._lifecycle_lock:
            if self._stop.is_set() or self._generation != gen:
                return
            if self._thread is not None and self._thread.is_alive():
                return

            def _loop() -> None:
                while not self._stop.wait(self._refresh_interval):
                    self.refresh()

            thread = threading.Thread(
                target=_loop,
                name=f"strider-metrics-cache-{self._scope}",
                daemon=True,
            )
            thread.start()
            self._thread = thread

    def stop(self) -> None:
        with self._lifecycle_lock:
            self._generation += 1
            self._stop.set()
            thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=3.0)

    def render(self) -> str:
        """返回最新缓存快照并附带快照新鲜度、采集耗时与错误自监控指标。"""
        with self._state_lock:
            due = (
                self._last_attempt_mono is None
                or (self._monotonic() - self._last_attempt_mono) >= self._refresh_interval
            )
            has_cache = self._cached_body is not None
        if due and (self._thread is None or not self._thread.is_alive() or not has_cache):
            self.refresh(force=False)

        with self._state_lock:
            body = self._cached_body
            last_ts = self._last_success_ts
            last_mono = self._last_success_mono
            last_dur = self._last_duration_sec
            err_total = self._collection_errors_total
            last_failed = self._last_failed

        if body is None or last_ts is None or last_mono is None:
            raise RuntimeError(f"指标快照尚不可用 (scope={self._scope})")

        age = max(0.0, self._monotonic() - last_mono)
        stale = 1 if (last_failed or age > self._stale_after) else 0
        meta = PrometheusTextBuilder()
        lbl = {"scope": self._scope}
        meta.add_metric(
            "strider_metrics_snapshot_timestamp_seconds",
            "gauge",
            "Unix timestamp of the last successful metrics snapshot.",
            [(lbl, last_ts)],
        )
        meta.add_metric(
            "strider_metrics_snapshot_age_seconds",
            "gauge",
            "Age in seconds of the currently served metrics snapshot.",
            [(lbl, age)],
        )
        meta.add_metric(
            "strider_metrics_collection_duration_seconds",
            "gauge",
            "Duration in seconds of the most recent metrics snapshot collection.",
            [(lbl, last_dur)],
        )
        meta.add_metric(
            "strider_metrics_collection_errors_total",
            "counter",
            "Cumulative count of failed metrics snapshot collections.",
            [(lbl, err_total)],
        )
        meta.add_metric(
            "strider_metrics_snapshot_stale",
            "gauge",
            "Whether the served metrics snapshot is stale or the latest refresh failed (1=stale, 0=fresh).",
            [(lbl, stale)],
        )
        prefix = body if (not body or body.endswith("\n")) else body + "\n"
        return prefix + meta.render()


class MetricsServer:
    """轻量独立 Prometheus /metrics HTTP 暴露服务（支持可选后台快照缓存，绝不承载业务 API）。"""

    STATE_NEW = "NEW"
    STATE_STARTING = "STARTING"
    STATE_RUNNING = "RUNNING"
    STATE_CLOSED = "CLOSED"

    def __init__(
        self,
        *,
        host: str,
        port: int,
        collector: Callable[[], str],
        token: str | None = None,
        refresh_interval_sec: float = 0.0,
        scope: str = "platform",
    ):
        self._cache: MetricsSnapshotCache | None = (
            MetricsSnapshotCache(
                collector,
                scope=scope,
                refresh_interval_sec=refresh_interval_sec,
            )
            if refresh_interval_sec > 0
            else None
        )
        self._collector = self._cache.render if self._cache is not None else collector
        self._token = token
        self._server = self._build_server(host, port)
        self._state_lock = threading.Lock()
        self._state = self.STATE_NEW
        self._thread: threading.Thread | None = None
        self._closed_event = threading.Event()

    @property
    def state(self) -> str:
        with self._state_lock:
            return self._state

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    @property
    def base_url(self) -> str:
        host = self._server.server_address[0]
        if host in ("0.0.0.0", ""):
            host = "127.0.0.1"
        return f"http://{host}:{self.port}"

    def _build_server(self, host: str, port: int) -> ThreadingHTTPServer:
        collector = self._collector
        expected_auth = f"Bearer {self._token}" if self._token else None

        class _Server(ThreadingHTTPServer):
            allow_reuse_address = True
            daemon_threads = True

        class _Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path.split("?", 1)[0] != "/metrics":
                    self.send_response(404)
                    self.end_headers()
                    return
                if expected_auth is not None:
                    auth = self.headers.get("Authorization") or ""
                    if not hmac.compare_digest(auth, expected_auth):
                        self.send_response(401)
                        self.end_headers()
                        return
                try:
                    body = collector().encode("utf-8")
                except Exception:
                    LOG.exception("采集 Prometheus 指标失败")
                    self.send_response(500)
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Type", PROMETHEUS_CONTENT_TYPE)
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, fmt: str, *args: Any) -> None:
                LOG.debug("metrics-server %s " + fmt, self.address_string(), *args)

        return _Server((host, port), _Handler)

    def start(self) -> None:
        with self._state_lock:
            if self._state in (self.STATE_STARTING, self.STATE_RUNNING):
                return
            if self._state == self.STATE_CLOSED:
                raise RuntimeError("MetricsServer 已关闭，不可重新启动")
            self._state = self.STATE_STARTING
        cache_started = False
        try:
            # 锁外启动快照缓存（可能触发首次同步指标采集），避免阻塞并发 stop() 或自死锁。
            if self._cache is not None:
                self._cache.start()
                cache_started = True
            with self._state_lock:
                if self._state != self.STATE_STARTING:
                    if cache_started and self._cache is not None:
                        self._cache.stop()
                    return
                thread = threading.Thread(
                    target=self._server.serve_forever,
                    kwargs={"poll_interval": 0.2},
                    name="strider-metrics-server",
                    daemon=True,
                )
                thread.start()
                self._thread = thread
                self._state = self.STATE_RUNNING
        except BaseException:
            if cache_started and self._cache is not None:
                try:
                    self._cache.stop()
                except Exception:
                    pass
            with self._state_lock:
                if self._state == self.STATE_STARTING:
                    self._state = self.STATE_NEW
            raise

    def stop(self) -> None:
        with self._state_lock:
            if self._state == self.STATE_CLOSED:
                already_closed = True
                prev_state = self.STATE_CLOSED
                thread = None
            else:
                already_closed = False
                prev_state = self._state
                thread = self._thread
                self._state = self.STATE_CLOSED
                self._thread = None
        if already_closed:
            self._closed_event.wait(timeout=3.0)
            return
        fatal: BaseException | None = None
        try:
            if prev_state == self.STATE_RUNNING:
                try:
                    self._server.shutdown()
                except BaseException as exc:
                    fatal = exc
            if self._cache is not None:
                try:
                    self._cache.stop()
                except BaseException as exc:
                    if fatal is None:
                        fatal = exc
        finally:
            try:
                try:
                    self._server.server_close()
                except BaseException as exc:
                    if fatal is None:
                        fatal = exc
                if thread is not None:
                    try:
                        thread.join(timeout=3.0)
                    except BaseException as exc:
                        if fatal is None:
                            fatal = exc
            finally:
                self._closed_event.set()
        if fatal is not None:
            raise fatal

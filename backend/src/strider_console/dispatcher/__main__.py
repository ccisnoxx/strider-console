"""独立后台进程。启动核对失败时退出，不能跳过核对直接派发。"""

import argparse
import json
import logging
import os
import signal
import threading
import time
from pathlib import Path

from strider_console.adapters.strider.dispatch import Control
from strider_console.db import platform_engine
from strider_console.dispatcher import cycle
from strider_console.dispatcher.diagnostics import process_one
from strider_console.dispatcher.isolation import (
    DispatchPolicy,
    IoDeadlineExceeded,
    RouteTracker,
    engine_db_lock,
    operation_deadline,
)
from strider_console.dispatcher.auto_recovery import process_auto_recovery
from strider_console.dispatcher.manual_review import process_manual_review
from strider_console.dispatcher.recovery import process_recovery
from strider_console.metrics import MetricsServer, RuntimeMetrics, collect_platform_metrics
from strider_console.scheduler import tick as scheduler_tick
from strider_console.scheduler.pending import promote as promote_pending_triggers
from strider_console.services import alerts
from strider_console.services.monitoring_rollup import rollup_runs
from strider_console.services.platform_metrics_rollup import refresh_platform_metric_rollup
from strider_console.services.retention import RetentionPolicy, RetentionRunner

log = logging.getLogger(__name__)


def _touch_health(path: str | None) -> None:
    if not path:
        return
    target = Path(path)
    tmp = target.with_suffix(target.suffix + ".tmp")
    tmp.write_text(str(int(time.time())), encoding="utf-8")
    os.replace(tmp, target)


def _scheduler_loop(
    engine,
    stop: threading.Event,
    interval: float,
    runtime_metrics: RuntimeMetrics | None = None,
) -> None:
    """独立计划推进循环：只访问平台数据库，不被任何故障控制路由阻塞。"""
    while not stop.wait(interval):
        try:
            with engine_db_lock(engine):
                promote_pending_triggers(engine)
                scheduler_tick(engine, runtime_metrics=runtime_metrics)
            if runtime_metrics is not None:
                runtime_metrics.record_scheduler_tick()
        except Exception:
            log.exception("独立计划推进周期异常")


def _parse_bind(raw: str) -> tuple[str, int]:
    host, sep, port_str = raw.rpartition(":")
    if not sep or not port_str.isdecimal():
        raise ValueError(f"无效的指标监听地址: {raw!r}（格式应为 host:port）")
    port = int(port_str)
    if not 0 <= port <= 65535:
        raise ValueError(f"无效的指标监听端口: {port}")
    return host or "127.0.0.1", port


def _requires_metrics_token(host: str) -> bool:
    """Require bearer authentication whenever metrics are reachable beyond loopback."""
    return host not in {"127.0.0.1", "localhost", "::1"}


def dispatch_maintenance(
    engine,
    control,
    tracker: RouteTracker,
    *,
    sync: bool = False,
    retention_runner: RetentionRunner | None = None,
    runtime_metrics: RuntimeMetrics | None = None,
) -> dict[str, str]:
    """将诊断、恢复、人工核对、监控汇总与节流留存清理提交到独立有界维护通道；常驻循环绝不同步等待慢维护。"""
    raw_tasks = [
        ("maint:diagnostics", lambda: process_one(engine, control)),
        ("maint:recovery", lambda: process_recovery(engine, control)),
        ("maint:auto_recovery", lambda: process_auto_recovery(engine, control)),
        ("maint:manual_review", lambda: process_manual_review(engine, control)),
        ("maint:monitoring_rollup", lambda: rollup_runs(engine)),
        ("maint:platform_metrics_rollup", lambda: refresh_platform_metric_rollup(engine)),
    ]
    if retention_runner is not None and retention_runner.is_due():
        raw_tasks.append(("maint:retention", lambda: retention_runner.run_if_due(engine)))
    tasks = []
    for item_id, fn in raw_tasks:
        def _wrapped(fn=fn, item_id=item_id):
            if runtime_metrics is not None:
                runtime_metrics.record_maintenance_start(item_id)
            try:
                result = fn()
            except IoDeadlineExceeded:
                raise
            except Exception:
                if runtime_metrics is not None:
                    runtime_metrics.record_maintenance_finish(item_id, success=False)
                raise
            if runtime_metrics is not None:
                runtime_metrics.record_maintenance_finish(item_id, success=True)
            return result
        tasks.append((item_id, _wrapped))
    results: dict[str, str] = {}
    if sync or tracker.executor_for("maintenance") is None:
        for item_id, fn in tasks:
            try:
                with operation_deadline(
                    tracker.policy.maintenance_io_deadline_sec, clock=tracker.now
                ):
                    fn()
                results[item_id] = "sync_done"
            except IoDeadlineExceeded:
                if runtime_metrics is not None:
                    runtime_metrics.record_maintenance_finish(item_id, success=False)
                log.warning("维护任务 %s 达到总 I/O 截止时间", item_id)
                results[item_id] = "deadline_exceeded"
        return results

    for item_id, fn in tasks:
        _, reason = tracker.submit_maintenance(
            item_id,
            fn,
            on_timeout=(
                lambda item_id=item_id: runtime_metrics.record_maintenance_finish(
                    item_id, success=False
                )
                if runtime_metrics is not None
                else None
            ),
        )
        results[item_id] = "submitted" if reason is None else reason
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="执行一次启动核对及派发批次后退出")
    args = parser.parse_args()
    routes = json.loads(os.environ["CONSOLE_CONTROL_ROUTES"])
    if not isinstance(routes, dict) or not routes:
        raise ValueError("需要按部署修订登记控制路由")
    policy = DispatchPolicy.from_env()
    control = Control(routes)
    url = os.environ.get("CONSOLE_ALERT_WEBHOOK")
    alert_format = os.environ.get("CONSOLE_ALERT_FORMAT", "custom").strip() or "custom"
    console_public_url = os.environ.get("CONSOLE_PUBLIC_URL")
    am_resync_sec = float(
        os.environ.get("CONSOLE_ALERTMANAGER_RESYNC_SEC", str(alerts.DEFAULT_AM_RESYNC_INTERVAL_SEC))
    )
    am_ttl_sec = float(
        os.environ.get("CONSOLE_ALERTMANAGER_TTL_SEC", str(alerts.DEFAULT_AM_ALERT_TTL_SEC))
    )
    am_resolved_window_sec = float(
        os.environ.get(
            "CONSOLE_ALERTMANAGER_RESOLVED_WINDOW_SEC",
            str(alerts.DEFAULT_AM_RESOLVED_WINDOW_SEC),
        )
    )
    hook = (
        alerts.Webhook(
            url,
            format=alert_format,
            console_base_url=console_public_url,
            resync_interval_sec=am_resync_sec,
            alert_ttl_sec=am_ttl_sec,
            resolved_resend_window_sec=am_resolved_window_sec,
        )
        if url
        else None
    )
    health_file = os.environ.get("CONSOLE_DISPATCHER_HEALTH_FILE")
    metrics_bind = os.environ.get("CONSOLE_METRICS_BIND")
    metrics_token = os.environ.get("CONSOLE_METRICS_TOKEN")
    metrics_refresh_sec = float(os.environ.get("CONSOLE_METRICS_REFRESH_SEC", "10"))
    publications_root = os.environ.get("CONSOLE_PUBLICATIONS")
    stop = threading.Event()

    def _request_stop(_signum, _frame):
        stop.set()

    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)
    monitor = None
    scheduler_thread = None
    metrics_server = None
    engine = platform_engine()
    tracker = RouteTracker(policy)
    runtime_metrics = RuntimeMetrics()
    retention_runner = RetentionRunner(
        RetentionPolicy.from_env(), runtime_metrics=runtime_metrics
    )
    try:
        if metrics_bind and not args.once:
            m_host, m_port = _parse_bind(metrics_bind)
            if _requires_metrics_token(m_host) and not metrics_token:
                raise RuntimeError(
                    "CONSOLE_METRICS_TOKEN is required when CONSOLE_METRICS_BIND is not loopback"
                )
            metrics_server = MetricsServer(
                host=m_host,
                port=m_port,
                collector=lambda: collect_platform_metrics(
                    engine,
                    tracker=tracker,
                    publications_root=publications_root,
                    runtime_metrics=runtime_metrics,
                ),
                refresh_interval_sec=max(0.0, metrics_refresh_sec),
                token=metrics_token,
                scope="platform",
            )
            metrics_server.start()
        cycle(
            engine,
            control,
            startup=True,
            tracker=tracker,
            policy=policy,
            run_scheduler=True,
            runtime_metrics=runtime_metrics,
        )
        runtime_metrics.record_scheduler_tick()
        dispatch_maintenance(
            engine,
            control,
            tracker,
            sync=args.once,
            retention_runner=retention_runner,
            runtime_metrics=runtime_metrics,
        )
        _touch_health(health_file)
        if not args.once:
            scheduler_thread = threading.Thread(
                target=_scheduler_loop,
                args=(engine, stop, policy.scheduler_interval_sec, runtime_metrics),
                name="scheduler",
                daemon=True,
            )
            scheduler_thread.start()
        if hook:
            if args.once:
                alerts.scan(engine)
                hook.deliver(engine)
                hook.sync_alertmanager(engine)
            else:
                monitor = threading.Thread(
                    target=alerts.monitor, args=(engine, hook, stop), name="alerts", daemon=True
                )
                monitor.start()
        while not args.once and not stop.wait(1):
            cycle(
                engine,
                control,
                startup=False,
                tracker=tracker,
                policy=policy,
                run_scheduler=False,
                runtime_metrics=runtime_metrics,
            )
            dispatch_maintenance(
                engine,
                control,
                tracker,
                sync=False,
                retention_runner=retention_runner,
                runtime_metrics=runtime_metrics,
            )
            _touch_health(health_file)
    finally:
        stop.set()
        if scheduler_thread:
            scheduler_thread.join(timeout=3)
        if monitor:
            monitor.join(timeout=3)
        if metrics_server:
            metrics_server.stop()
        tracker.close(wait=True)
        engine.dispose()


if __name__ == "__main__":
    main()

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
from strider_console.dispatcher.isolation import DispatchPolicy, RouteTracker, engine_db_lock
from strider_console.dispatcher.manual_review import process_manual_review
from strider_console.dispatcher.recovery import process_recovery
from strider_console.scheduler import tick as scheduler_tick
from strider_console.services import alerts

log = logging.getLogger(__name__)


def _touch_health(path: str | None) -> None:
    if not path:
        return
    target = Path(path)
    tmp = target.with_suffix(target.suffix + ".tmp")
    tmp.write_text(str(int(time.time())), encoding="utf-8")
    os.replace(tmp, target)


def _scheduler_loop(engine, stop: threading.Event, interval: float) -> None:
    """独立计划推进循环：只访问平台数据库，不被任何故障控制路由阻塞。"""
    while not stop.wait(interval):
        try:
            with engine_db_lock(engine):
                scheduler_tick(engine)
        except Exception:
            log.exception("独立计划推进周期异常")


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
    hook = alerts.Webhook(url) if url else None
    health_file = os.environ.get("CONSOLE_DISPATCHER_HEALTH_FILE")
    stop = threading.Event()

    def _request_stop(_signum, _frame):
        stop.set()

    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)
    monitor = None
    scheduler_thread = None
    engine = platform_engine()
    tracker = RouteTracker(policy)
    try:
        cycle(engine, control, startup=True, tracker=tracker, policy=policy, run_scheduler=True)
        process_one(engine, control)
        process_recovery(engine, control)
        process_manual_review(engine, control)
        _touch_health(health_file)
        if not args.once:
            scheduler_thread = threading.Thread(
                target=_scheduler_loop,
                args=(engine, stop, policy.scheduler_interval_sec),
                name="scheduler",
                daemon=True,
            )
            scheduler_thread.start()
        if hook:
            if args.once:
                alerts.scan(engine)
                hook.deliver(engine)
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
            )
            process_one(engine, control)
            process_recovery(engine, control)
            process_manual_review(engine, control)
            _touch_health(health_file)
    finally:
        stop.set()
        if scheduler_thread:
            scheduler_thread.join(timeout=3)
        if monitor:
            monitor.join(timeout=3)
        tracker.close(wait=True)
        engine.dispose()


if __name__ == "__main__":
    main()

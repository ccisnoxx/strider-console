"""独立后台进程。启动核对失败时退出，不能跳过核对直接派发。"""

import argparse
import json
import os
import threading
import time

from strider_console.adapters.strider.dispatch import Control
from strider_console.db import platform_engine
from strider_console.dispatcher import cycle
from strider_console.manifest import RECOVERY_VERSIONS, TASK_VERSIONS
from strider_console.services import alerts


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="执行一次启动核对及派发批次后退出")
    args = parser.parse_args()
    routes = json.loads(os.environ["CONSOLE_CONTROL_ROUTES"])
    if not isinstance(routes, dict) or not routes:
        raise ValueError("需要按部署修订登记控制路由")
    control = Control(routes)
    url = os.environ.get("CONSOLE_ALERT_WEBHOOK")
    hook = alerts.Webhook(url) if url else None
    stop = threading.Event()
    monitor = None
    engine = platform_engine()
    try:
        cycle(engine, control, startup=True)
        if control.version in TASK_VERSIONS:
            from strider_console.dispatcher.diagnostics import process_one

            process_one(engine, control)
        if control.version in RECOVERY_VERSIONS:
            from strider_console.dispatcher.recovery import process_recovery

            process_recovery(engine, control)
        if hook:
            if args.once:
                alerts.scan(engine)
                hook.deliver(engine)
            else:
                monitor = threading.Thread(
                    target=alerts.monitor, args=(engine, hook, stop), name="alerts", daemon=True
                )
                monitor.start()
        while not args.once:
            time.sleep(1)
            cycle(engine, control, startup=False)
            if control.version in TASK_VERSIONS:
                process_one(engine, control)
            if control.version in RECOVERY_VERSIONS:
                process_recovery(engine, control)
    finally:
        if monitor:
            stop.set()
            monitor.join(timeout=3)
        engine.dispose()


if __name__ == "__main__":
    main()

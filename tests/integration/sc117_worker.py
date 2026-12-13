"""独立 Supervisor。屏障只延迟真实写入；采集、滚动、磁盘错误与退出均由实际代码处理。"""

import os
import sys
import threading
import time
from pathlib import Path

from redis import Redis
from strider.control import WorkerSupervisor
from strider_console.adapters.strider.output import LoggingBackend
from strider_console.services.logs import Journal
from supervise import WORKER_ENV, service

REGISTRY = {"catalog_list": "sc117_target:build"}


def supervise(namespace):
    folder = Path(os.environ["CATALOG_TRACE"]).parent
    mode = os.environ["SC117_MODE"]

    def observe_writer(frame, event, arg):
        if frame.f_code is not Journal.emit.__code__:
            return
        if mode == "pressure" and event == "call" and not (folder / "writer_stalled").exists():
            (folder / "writer_stalled").touch()
            deadline = time.monotonic() + 40
            while not (folder / "writer_released").exists():
                assert time.monotonic() < deadline
                time.sleep(0.01)
        if event == "return" and frame.f_locals["self"].failed:
            (folder / "write_failed").touch()

    threading.setprofile(observe_writer)
    backend = LoggingBackend(
        os.environ["CONSOLE_LOG_ROOT"],
        segment_bytes=1024,
        keep=5,
        capacity=8 if mode == "pressure" else 256,
    )
    with Redis(host="control", decode_responses=True) as c:
        svc = service(c, namespace)
        sup = WorkerSupervisor(
            svc.store,
            svc.command_queue,
            REGISTRY,
            execution_backend=backend,
            env_allowlist=WORKER_ENV | {"SC117_MODE", "CATALOG_OBSERVE", "CATALOG_SAMPLE_SECONDS"},
            grace_period_seconds=20,
            owner_lease_seconds=90,
        )
        try:
            assert sup.process_once(timeout=4)
            deadline = time.monotonic() + 55
            while not sup.reap_finished():
                assert time.monotonic() < deadline
                time.sleep(0.01)
            (folder / "reaped").touch()
        finally:
            sup.stop()
            assert backend.flush(timeout=20)


if __name__ == "__main__":
    supervise(sys.argv[1])

"""SC-115 的真实 Worker 退出屏障。预检照常构造、关闭，不设置屏障。"""

import atexit
import os
import sys
import time
from pathlib import Path

from catalog.workers import build_list
from redis import Redis
from strider.control import WorkerSupervisor
from supervise import WORKER_ENV, ObservedLocalBackend, StopObserver, service

REGISTRY = {"catalog_list": "sc115_worker:held_catalog"}


def held_catalog(*, run_id, parameters, stop_event):
    directory = Path(os.environ["CATALOG_TRACE"]).parent
    if (directory / "hold").exists():

        @atexit.register
        def wait_for_exit():
            (directory / "receipt").touch()
            deadline = time.monotonic() + 60
            while not (directory / "exit").exists():
                if time.monotonic() >= deadline:
                    os._exit(73)
                time.sleep(0.01)

    return build_list(run_id=run_id, parameters=parameters, stop_event=stop_event)


def supervise(namespace, *, queued):
    directory = Path(os.environ["CATALOG_TRACE"]).parent
    with Redis(host="control", decode_responses=True) as client:
        svc = service(client, namespace)
        sup = WorkerSupervisor(
            svc.store,
            svc.command_queue,
            REGISTRY,
            execution_backend=StopObserver() if queued else ObservedLocalBackend(),
            env_allowlist=WORKER_ENV,
            owner_lease_seconds=90,
            worker_heartbeat_interval_seconds=20,
            grace_period_seconds=25,
        )
        try:
            assert sup.process_once(timeout=3)
            if queued:
                assert sup.process_once(timeout=3)
                return
            (directory / "started").touch()
            sys.stdin.readline()
            deadline = time.monotonic() + 15
            while not sup.reap_finished():
                assert time.monotonic() < deadline
                time.sleep(0.01)
        finally:
            sup.stop()


if __name__ == "__main__":
    supervise(sys.argv[1], queued=sys.argv[2:] == ["queued"])

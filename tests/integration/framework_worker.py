"""仅复制进专项镜像：延迟投种封口或进程退出，不创建替代回执或结算。"""

import atexit
import os
import time
from dataclasses import replace
from pathlib import Path

from catalog.workers import CatalogWorker, log
from strider.control import cooperative_factory


def hold(name):
    deadline = time.monotonic() + 45
    while Path("/signals", name).exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(name)
        time.sleep(0.05)


class Worker(CatalogWorker):
    def run_blocking(self, *, seed=True):
        stream = self.executor.seed_stream
        if seed and stream:

            def finish(cursor, complete):
                Path("/signals/enqueued").touch()
                hold("hold-seal")
                stream.report(cursor, complete)

            self.executor.seed_stream = replace(stream, report=finish)
        super().run_blocking(seed=seed)


@cooperative_factory("catalog-v1")
def build(*, run_id, parameters, stop_event, control_run_id=None):
    os.environ["CATALOG_CONTROL_ID"] = control_run_id or run_id
    log(run_id, "factory")
    if Path("/signals/hold-exit").exists():
        atexit.register(hold, "hold-exit")
    return Worker(run_id, parameters)

"""G4：普通与协作入口共用目录解析器和双目标事务写入。"""

import json
import os
import time
from pathlib import Path
from threading import Event, Thread

from strider.control import cooperative_factory

from catalog.workers import CatalogWorker, log


class MeasuredWorker(CatalogWorker):
    """在隔离 Worker 内采集自身 cgroup v2，不向 Worker 开放 Docker 引擎。"""

    def run_blocking(self, *, seed=True):
        # 在开始采集和投种前同步成员。短批次不能让先到者在末位首次心跳前取完任务。
        failure = Path("/signals/fail-seeder")
        gate = failure if failure.exists() else Path("/signals/hold-start")
        if gate.exists():
            Path("/signals", "joined-" + os.environ["CATALOG_CONTROL_ID"]).touch()
            deadline = time.monotonic() + 30
            while gate.exists():
                if time.monotonic() > deadline:
                    raise TimeoutError(f"启动屏障未放行：{gate.name}")
                time.sleep(0.05)
            if seed and gate == failure:
                raise RuntimeError("隔离演练：投种者在封口前失败")
        stopped = Event()
        root = Path("/sys/fs/cgroup")
        target = Path("/signals") / (os.environ["CATALOG_CONTROL_ID"] + ".jsonl")

        def sample():
            cpu = dict(line.split() for line in (root / "cpu.stat").read_text().splitlines())
            row = [
                time.time_ns(),
                int(cpu["usage_usec"]),
                int((root / "memory.current").read_text()),
            ]
            with target.open("a") as stream:
                stream.write(json.dumps(row) + "\n")

        def collect():
            while not stopped.wait(0.1):
                sample()

        sample()
        task = Thread(target=collect, daemon=True)
        task.start()
        try:
            return super().run_blocking(seed=seed)
        finally:
            stopped.set()
            task.join()
            sample()


@cooperative_factory("catalog-v1")
def build_delivery(*, run_id, parameters, stop_event, control_run_id=None):
    # 一个容器只运行一个控制身份。普通实例沿用单 ID。
    os.environ["CATALOG_CONTROL_ID"] = control_run_id or run_id
    worker = MeasuredWorker(run_id, parameters, delivery=True)
    context = worker.context
    log(
        run_id,
        "ready",
        queue=context.queue.queue_id,
        outbox=context.event_outbox.namespace,
        strict=context.config.strict_run_id,
        threads=context.config.thread_count,
    )
    return worker

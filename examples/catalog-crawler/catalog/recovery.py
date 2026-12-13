"""目录输入 P01–P10 和双事务目标仅在固定恢复制品中声明。"""

import os
import threading
import time
from dataclasses import replace
from pathlib import Path

from strider.control import RecoveryPlan, recovery_factory
from strider.queue import RedisLeaseQueue

from catalog.workers import CatalogWorker, log
from catalog.workers import build_delivery as ordinary

# 覆盖平台首次对账的 10 秒窗口，探针先确认标记存在，再等待真实到期。
DRILL_TTL_SECONDS = 20
PLANS = [
    RecoveryPlan(mode, "catalog-v1", "P01-P10-v1", 10)
    for mode in ("checkpoint", "consume_only", "deterministic_reseed")
]


@recovery_factory(*PLANS)
def build_delivery(*, run_id, parameters, stop_event, run_context=None):
    if run_context is None:
        return ordinary(run_id=run_id, parameters=parameters, stop_event=stop_event)
    if run_id != run_context.runtime_run_id:
        raise ValueError("Runtime 身份不一致")
    log(run_id, "factory", control=run_context.control_run_id, mode=run_context.plan.mode)
    queue = None
    if os.environ.get("CATALOG_RECOVERY_DRILL") == "1":
        queue = _drill(run_context)
    return CatalogWorker(
        run_id, parameters, delivery=True, run_context=run_context, queue_factory=queue
    )


def _drill(context):
    """仅隔离验收镜像从本地屏障读取中断点；不接受作业参数指定故障。"""
    signals = Path("/signals")
    marker = signals / "cut"
    cut = None
    if marker.exists():
        cut = marker.read_text()
        marker.unlink()
    rid = context.runtime_run_id
    ctrl = context.control_run_id
    reseed = context.plan.mode == "deterministic_reseed"

    def barrier():
        (signals / f"{ctrl}.waiting").touch()
        deadline = time.monotonic() + 120
        while not (signals / f"{ctrl}.go").exists():
            if time.monotonic() >= deadline:
                os._exit(85)
            time.sleep(0.02)
        os._exit(86)

    if cut == "complete":
        threading.Thread(target=barrier, daemon=True).start()

    class InterruptibleQueue(RedisLeaseQueue):
        taken = 0

        def claim(self, worker_id, **kwargs):
            if cut in ("complete", "after") and not reseed:
                if self.taken >= 5:
                    return []
                kwargs["count"] = 1
            leases = super().claim(worker_id, **kwargs)
            self.taken += len(leases)
            return leases

        def enqueue(self, request_id, *args, **kwargs):
            if request_id == "P06" and cut == "before":
                barrier()
            ok = super().enqueue(request_id, *args, **kwargs)
            log(rid, "enqueue", control=ctrl, key=request_id, inserted=ok)
            if request_id == "P06" and cut == "after":
                barrier()
            return ok

    def build(config):
        settings = config.queue_governance
        if reseed:
            settings = replace(settings, completed_tombstone_ttl_seconds=DRILL_TTL_SECONDS)
        return InterruptibleQueue(
            config.resolve_queue_namespace(rid),
            host=os.environ["CATALOG_REDIS_HOST"],
            db=0,
            governance=settings,
        )

    return build

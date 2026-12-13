"""G1b 的独立 Supervisor 与真实工厂：仅在最终采样前向本次隔离队列写入故障输入。"""

import json
import os
import sys
import threading
import time
from importlib.metadata import version
from pathlib import Path

from catalog.workers import CatalogWorker, build_list
from redis import Redis
from strider.control import WorkerSupervisor
from strider.core.events import RuntimeEvent
from strider.core.runtime import RuntimeExecutor
from strider.queue import RedisLeaseQueue, UncertaintyRecord
from strider_console.adapters.strider.output import LoggingBackend
from strider_console.adapters.strider.preflight import _observe
from supervise import WORKER_ENV, service

REGISTRY = {"catalog_list": "sc118_worker:build"}


def inspect_shared(*, run_id, parameters, stop_event):
    """只构造冲突部署，读回真实租约和资源。不开启第二个消费者。"""
    worker = build(run_id=run_id, parameters=parameters, stop_event=stop_event)
    try:
        observed = _observe(worker)
        observed["P05"] = worker.context.queue.get_request_state("P05")
        observed["strider"] = version("strider")
        observed["pid"] = os.getpid()
        Path(os.environ["CATALOG_TRACE"]).with_name("binding.json").write_text(json.dumps(observed))
    finally:
        worker.close()


def build(*, run_id, parameters, stop_event):
    if shared := os.environ.get("SC118_SHARED_QUEUE"):
        return CatalogWorker(
            run_id,
            parameters,
            queue_factory=lambda cfg: RedisLeaseQueue(shared, host=cfg.redis.host, db=cfg.redis.db),
        )
    if os.environ.get("SC118_RISKS") == "monitor":
        from sc115_worker import held_catalog
        from sc117_target import pause_sample

        threading.setprofile(pause_sample)
        return held_catalog(run_id=run_id, parameters=parameters, stop_event=stop_event)
    worker = build_list(run_id=run_id, parameters=parameters, stop_event=stop_event)
    risk = os.environ.get("SC118_RISKS")
    if not risk:
        return worker

    def inject(frame, event, arg):
        if (
            event != "call"
            or frame.f_code is not RuntimeExecutor._capture_run_result.__code__
            or not frame.f_locals["finalized"]
        ):
            return
        # 解析线程与 Outbox 派发已停。只使用 Strider 的真实写入口，不替换 stats 或回执。
        ctx = worker.context
        if risk == "missing_stats":
            # 此时两个索引均应为空。只占用本 Run 不存在的键，令实际 ZCARD 返回 WRONGTYPE。
            redis = ctx.queue.get_shared_redis_client()
            for key in (ctx.queue.key_uncertain, ctx.event_outbox.key_leased):
                assert redis.set(key, run_id, nx=True, ex=60)
            return
        event = RuntimeEvent(
            "notification", "notify", run_id=run_id, request_id="P05", event_id="hold-p05"
        )
        assert ctx.event_outbox.stage_events([event])[0] == 1
        queue = ctx.queue
        key = "uncertain-p05"
        assert queue.enqueue(key, "{}")
        (claim,) = queue.claim("test-sink")
        assert queue.record_uncertainty(
            key,
            claim.lease_token,
            UncertaintyRecord(
                run_id=run_id,
                request_id=key,
                pipeline_id="catalog.products",
                progress_key="P05",
                table="products",
                chunk_digest="sample",
                reason="unconfirmed_write",
            ),
        )

    sys.setprofile(inject)
    threading.setprofile(inject)
    return worker


def main(host, namespace, registry=REGISTRY):
    backend = LoggingBackend(os.environ["CONSOLE_LOG_ROOT"])
    with Redis(host=host, decode_responses=True) as client:
        svc = service(client, namespace)
        supervisor = WorkerSupervisor(
            svc.store,
            svc.command_queue,
            registry,
            execution_backend=backend,
            env_allowlist=WORKER_ENV | {"CATALOG_OBSERVE", "CATALOG_SAMPLE_SECONDS", "SC118_RISKS"},
            owner_lease_seconds=90,
            grace_period_seconds=20,
        )
        try:
            assert supervisor.process_once(timeout=5)
            deadline = time.monotonic() + 45
            while not supervisor.reap_finished():
                assert time.monotonic() < deadline
                time.sleep(0.02)
        finally:
            supervisor.stop()
            assert backend.flush()
    Path(os.environ["CATALOG_TRACE"]).with_name("reaped").touch()


if __name__ == "__main__":
    main(*sys.argv[1:])

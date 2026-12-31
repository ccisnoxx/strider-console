"""C03 真实 worker_entry 目标。本地和离线 Docker 使用同一文件。"""

import os
from importlib.metadata import version
from pathlib import Path

from strider.control import RecoveryPlan


def build_s(*, run_id, parameters, stop_event):
    assert version("strider") == "1.0.0a7"
    if parameters.get("threads") == 2:
        raise RuntimeError("本例应非零退出")
    if parameters.get("threads") == 3:
        Path(os.environ.get("C03_READY", "/tmp/c03-ready")).touch()
        if not stop_event.wait(30):
            raise TimeoutError("未收到主动停止")
    if "C03_DB" not in os.environ:
        return None

    from strider import AirSpider, Item
    from strider.db.mysqldb import MysqlDB
    from strider.pipelines.mysql_pipeline import MysqlPipeline
    from strider.pipelines.receipt import MysqlReceiptStore

    class Order(Item):
        __table_name__ = "orders"

    class Orders(AirSpider):
        name = "s"

        def start_requests(self):
            yield Order(id=1, v=1)

    db = MysqlDB(ip="localhost", user_name="root", user_pass="", db=os.environ["C03_DB"],
                 unix_socket=os.environ["CONSOLE_C06_MYSQL_SOCKET"])
    pipeline = MysqlPipeline(db=db, target_table="orders", pipeline_id="main", insert_policy="strict")
    worker = Orders.as_runtime_adapter(
        thread_count=1, run_id=run_id, pipelines=[pipeline], receipt_store=MysqlReceiptStore(db),
    )
    worker.pipeline = pipeline
    return worker


def redis_orders(*, run_id, parameters, stop_event, run_context=None):
    from redis import Redis
    from strider import Item, RedisEventOutboxStore, Request, Spider
    from strider.db.mysqldb import MysqlDB
    from strider.pipelines.mysql_pipeline import MysqlPipeline
    from strider.pipelines.receipt import MysqlReceiptStore
    from strider.queue import RedisLeaseQueue

    class Order(Item):
        __table_name__ = "orders"

    output = os.getenv("C03_OUTPUT")

    class Audit(Item):
        __table_name__ = "audit_log"

    class Orders(Spider):
        name = "s"

        def start_requests(self):
            if output == "interrupt" and run_context and run_context.resume_from:
                return
            if output == "scale":
                for start in range(1, 500002, int(os.environ["C03_BATCH_SIZE"])):
                    yield Request(f"https://example.invalid/{start}", request_id=str(start), auto_request=False)
                return
            yield Request("https://example.invalid/order", request_id="one", auto_request=False)
            if output == "sparse":
                for rid in ("audit", "empty", "skip"):
                    yield Request(f"https://example.invalid/{rid}", request_id=rid, auto_request=rid == "skip")

        def download_midware(self, request):
            return request, object()

        def validate(self, request, response):
            return request.request_id != "skip"

        def parse(self, request, response):
            if output == "scale":
                start = int(request.request_id)
                for i in range(start, min(start + int(os.environ["C03_BATCH_SIZE"]), 500002)):
                    yield Order(id=i, v=1)
            elif request.request_id == "audit":
                audit = Audit(id=2, v=1)
                audit.pipeline_routes = "audit"
                yield audit
            elif request.request_id == "one":
                yield Order(id=2 if output == "next_order" else 1, v=1)
                if output == "proof":
                    for rid in ("empty", "skip"):
                        yield Request(f"https://example.invalid/{rid}", request_id=rid, auto_request=rid == "skip")
                if output == "interrupt" and "C03_CHILD" in os.environ:
                    rid = os.environ["C03_CHILD"]
                    yield Request(f"https://example.invalid/{rid}", request_id=rid, auto_request=rid == "skip")
                    if os.getenv("C03_EXPIRE_CHILD"):
                        yield Request("https://example.invalid/later", request_id="later", priority=400, auto_request=False)
            elif request.request_id == "later":
                # 低优先级请求最后处理，只回拨已完成子请求的时间，清理由真实 ACK 执行。
                assert client.zadd(queue.key_completed, {os.environ["C03_CHILD"]: 1}, xx=True, ch=True) == 1
            else:
                assert request.request_id == "empty"

    client = Redis(port=int(os.environ["C03_QUEUE_PORT"]), decode_responses=True)
    namespace = f"s:{run_id}"
    db = MysqlDB(ip="localhost", user_name="root", user_pass="", db=os.environ["C03_DB"],
                 unix_socket=os.environ["CONSOLE_C06_MYSQL_SOCKET"])
    pipeline = MysqlPipeline(db=db, target_table="orders", pipeline_id="main", insert_policy="strict")
    from strider.queue import QueueGovernanceConfig
    governance = QueueGovernanceConfig(max_completed_tombstones=1) if os.getenv("C03_EVICT") else QueueGovernanceConfig()
    queue = RedisLeaseQueue(namespace, redis_client=client, governance=governance)
    if output == "proof":
        freeze = queue.freeze_output

        def measured(lease, run, kind, digest, counts):
            ok = freeze(lease, run, kind, digest, counts)
            client.rpush("c03:freezes", kind)
            return ok

        queue.freeze_output = measured
    worker = Orders.as_runtime_adapter(
        thread_count=1, keep_alive=False, run_id=run_id, run_context=run_context, require_idempotent_sinks=True,
        queue=queue,
        event_outbox=RedisEventOutboxStore(namespace, redis_client=client),
        pipelines=[pipeline], receipt_store=MysqlReceiptStore(db),
        pipeline_routes={"audit": [MysqlPipeline(db=db, target_table="audit_log", pipeline_id="aux",
                                                  insert_policy="strict")]} if output == "sparse" else {},
    )
    worker.pipeline = pipeline
    if output == "scale":
        import json
        import sys
        import threading
        import time
        from collections import Counter

        # 仅为实机诊断记录各忙碌线程停留的函数，不记录局部变量、参数或输入。
        original = worker.run_blocking

        def profile(**kwargs):
            counts = Counter()
            last = {}
            stop = threading.Event()

            def collect():
                while not stop.wait(0.013):
                    frames = sys._current_frames()
                    for thread in threading.enumerate():
                        if thread is threading.current_thread() or thread.ident not in frames:
                            continue
                        try:
                            fields = Path(f"/proc/self/task/{thread.native_id}/stat").read_text().rsplit(")", 1)[1].split()
                        except FileNotFoundError:
                            continue
                        ticks = int(fields[11]) + int(fields[12])
                        diff = ticks - last.get(thread.native_id, ticks)
                        last[thread.native_id] = ticks
                        if diff > 0:
                            frame = frames[thread.ident]
                            name = Path(frame.f_code.co_filename).name
                            counts[name + ":" + frame.f_code.co_name] += diff
                    del frames

            t = threading.Thread(target=collect)
            t.start()
            try:
                return original(**kwargs)
            finally:
                stop.set()
                t.join()
                Path(os.environ["C03_PROFILE"]).write_text(json.dumps(
                    [time.process_time(), sum(counts.values()), counts.most_common(30)]))

        worker.run_blocking = profile
    if output == "interrupt" and (run_context is None or not run_context.previous_control_run_id):
        execute = worker.run_blocking

        def fail_after_delivery(*, seed=True):
            execute(seed=seed)
            os._exit(1)  # ACK 后进程中断，尚无终态回执。

        worker.run_blocking = fail_after_delivery
    return worker


redis_orders.__strider_recovery_plans__ = tuple(
    RecoveryPlan(mode, "orders", "one", 1)
    for mode in ("checkpoint", "consume_only", "deterministic_reseed")
)

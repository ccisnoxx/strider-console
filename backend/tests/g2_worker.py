"""私有网络内的 G2 订单工厂。预检只构造实例，跑起来才记录真实调用。"""

import json
import os
import time

from redis import Redis
from strider import Item, RedisEventOutboxStore, Request, Spider
from strider.control import RecoveryPlan
from strider.core.legacy_adapter import LegacySpiderAdapter
from strider.db.mysqldb import MysqlDB
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue import RedisLeaseQueue


class Order(Item):
    __table_name__ = "orders"


def orders(*, run_id, parameters, stop_event, control_run_id=None, run_context=None):
    member = control_run_id or (run_context.control_run_id if run_context else run_id)
    initial = run_context and run_context.previous_control_run_id is None
    client = Redis(host="g1biz", decode_responses=True)
    namespace = "orders:" + run_id
    port = os.environ["G1_HTTP"]

    class Orders(Spider):
        name = "orders"
        # 测试只共享线程安全的 Redis 客户端。允许消费线程在投种游标暂停时提交第一条。
        thread_safe = True

        def start_requests(self):
            client.rpush(run_id + ":generators", member)
            if control_run_id and not client.blpop(run_id + ":go", timeout=25):
                raise TimeoutError("等待核对双成员屏障超时")
            offset = run_context.resume_from if run_context else 0
            for number in (1, 2)[offset:]:
                client.rpush(run_id + ":generated", number)
                yield Request(f"http://127.0.0.1:{port}/orders/{number}", request_id=str(number))
                if initial and number == 1 and parameters["scenario"] != 2:
                    if not client.blpop(run_id + ":interrupt", timeout=25):
                        raise TimeoutError("等待首条业务提交超时")
                    raise RuntimeError("首条业务提交后中断初次投种")

        def parse(self, request, response):
            number = int(response.text)
            assert str(number) == request.request_id
            client.rpush(run_id + ":requests", request.request_id)
            if control_run_id:
                client.sadd(run_id + ":participants", member)
                until = time.monotonic() + 12
                while client.scard(run_id + ":participants") != 2:
                    if time.monotonic() > until:
                        raise RuntimeError("同伴没有参与消费")
                    time.sleep(0.02)
                if number == 1 and client.set(run_id + ":retry", member, nx=True):
                    raise RuntimeError("请求 1 仅首次解析失败")
            yield Order(id=number, amount=number * 100)

    class Attempt(LegacySpiderAdapter):
        def run_blocking(self, *, seed=True):
            client.rpush(run_id + ":calls", member)
            if run_context:
                client.rpush(run_id + ":contexts", json.dumps(run_context.to_dict()))
            if run_context and not initial:
                # 恢复可能只剩一条请求，甚至无需投种。等控制器核实本次启动后再继续。
                key = "g2:resume:" + member
                client.rpush(key + ":ready", member)
                release = client.blpop(key + ":go", timeout=18)
                if not release or release[1] != member:
                    raise RuntimeError("恢复启动未获控制器确认")
            super().run_blocking(seed=seed)
            if initial and parameters["scenario"] == 2:
                client.set(run_id + ":drained", member)
                client.blpop(run_id + ":interrupt", timeout=25)
                raise RuntimeError("运行已成功却报告失败，必须拒绝冲突回执")

    db = MysqlDB(ip="g1db", user_name="root", user_pass=os.environ["G1_PASSWORD"], db=os.environ["G1_BUSINESS"])
    pipe = MysqlPipeline(db=db, target_table="orders", pipeline_id="main", insert_policy="strict")
    worker = Attempt(
        Orders, spider_name="orders", run_id=run_id, run_context=run_context,
        queue=RedisLeaseQueue(namespace, redis_client=client), queue_backend="redis",
        thread_count=1, keep_alive=False, require_idempotent_sinks=True,
        event_outbox=RedisEventOutboxStore(namespace, redis_client=client),
        pipelines=[pipe], receipt_store=MysqlReceiptStore(db),
    )
    worker.pipeline = pipe
    return worker


orders.__strider_cooperation_binding__ = dict(binding_id="binding", snapshot_id="snapshot", seed_count=2)
orders.__strider_recovery_plans__ = tuple(
    RecoveryPlan(mode, "binding", "snapshot", 2)
    for mode in ("checkpoint", "consume_only", "deterministic_reseed")
)

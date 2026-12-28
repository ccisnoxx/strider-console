"""真实子进程工厂。队列、屏障与 ACK 都由实装 Strider 管理。"""

from strider import Request
from strider.control import RecoveryPlan
from strider.core.base_parser import BaseParser
from strider.core.legacy_adapter import LegacySpiderAdapter
from strider.queue import RedisLeaseQueue


def _orders(*, run_id, control_run_id, parameters, stop_event):
    queue = RedisLeaseQueue(f"orders_sync:{run_id}", port=parameters["port"])
    client = queue.get_shared_redis_client()

    class Orders(BaseParser):
        def start_requests(self):
            client.rpush(f"{run_id}:seeders", control_run_id)
            for key in parameters["orders"].split():
                yield Request(f"https://example.invalid/{key}", request_id=key, auto_request=False)

        def parse(self, request, response):
            if client.incr(f"{run_id}:tries:{request.request_id}") == 1:
                raise RuntimeError("首次消费失败，按原发布身份重试")
            client.rpush(f"{run_id}:consumed", request.request_id)

    return LegacySpiderAdapter(
        Orders(), spider_name="orders_sync", run_id=run_id, queue=queue, queue_backend="redis",
        thread_count=1, pipelines=[], require_idempotent_sinks=True, keep_alive=False,
    )


def three(**kwargs):
    return _orders(**kwargs)


def two(**kwargs):
    return _orders(**kwargs)


def empty(**kwargs):
    return _orders(**kwargs)


for factory, count in ((three, 3), (two, 2), (empty, 0)):
    factory.__strider_cooperation_binding__ = {
        "binding_id": "bind_orders", "snapshot_id": "snap_orders", "seed_count": count,
    }


def recover_orders(*, run_id, parameters, stop_event, run_context):
    """首轮在投种中途或耗尽后退出。按运行记录两轮生成与实际消费的请求。"""
    queue = RedisLeaseQueue(f"orders_sync:{run_id}", port=parameters["port"])
    client = queue.get_shared_redis_client()
    first = run_context.previous_control_run_id is None
    consume_only = run_context.recovery_plan.mode == "consume_only"

    class Orders(BaseParser):
        def start_requests(self):
            for key in ("first", "last")[run_context.resume_from:]:
                client.rpush(f"{run_id}:issued", f"{run_context.control_run_id}:{key}")
                yield Request(f"https://example.invalid/{key}", request_id=key, auto_request=False)
                if first and not consume_only:
                    raise RuntimeError("第一条种子已发布")

        def parse(self, request, response):
            client.rpush(f"{run_id}:parsed", request.request_id)

    class Attempt(LegacySpiderAdapter):
        def run_blocking(self, *, seed=True):
            super().run_blocking(seed=seed)
            if first and consume_only:
                raise RuntimeError("已耗尽种子")

    return Attempt(
        Orders(), spider_name="orders_sync", run_id=run_id, run_context=run_context, queue=queue,
        queue_backend="redis", thread_count=1, pipelines=[], require_idempotent_sinks=True, keep_alive=False,
    )


recover_orders.__strider_recovery_plans__ = tuple(
    RecoveryPlan(mode, "bind_orders", "snap_orders", 2)
    for mode in ("checkpoint", "consume_only", "deterministic_reseed")
)

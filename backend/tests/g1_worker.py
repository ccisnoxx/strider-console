"""G1 隔离部署的普通 Spider。只访问本轮测试网络和进程内 HTTP 数据源。"""

import os
import time
from pathlib import Path

from redis import Redis
from strider import Item, RedisEventOutboxStore, Request, Spider
from strider.db.mysqldb import MysqlDB
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue import RedisLeaseQueue


class Order(Item):
    __table_name__ = "orders"


def build_orders(*, run_id, parameters, stop_event):
    case = parameters["scenario"]
    if case == 1:
        raise RuntimeError("G1 业务工厂启动失败")

    class Orders(Spider):
        name = "orders"

        def start_callback(self):
            if case == 3:
                # 在执行器主循环开始检查空队列前等待真实 STOP，避免与空投种和解析线程退出竞争。
                Path("/tmp/g1-started").touch()
                deadline = time.monotonic() + 30
                if not stop_event.wait(30):
                    raise TimeoutError("未收到 STOP")
                # 信号转发先设置工厂事件，再通知执行器。两步都要完成。
                while worker.executor.status not in ("stopping", "stopped"):
                    if time.monotonic() >= deadline:
                        raise TimeoutError("执行器未进入停止状态")
                    time.sleep(0.01)

        def start_requests(self):
            if case == 3:
                raise AssertionError("STOP 场景不应开始投种")
            for number in (1, 2):
                yield Request(f"http://127.0.0.1:{os.environ['G1_HTTP']}/orders/{number}")

        def parse(self, request, response):
            number = int(response.text)
            if case == 2 and number == 2:
                raise ValueError("G1 第二条订单不可解析")
            yield Order(id=number, amount=number * 100)

    client = Redis(host="g1biz", decode_responses=True)
    namespace = f"orders:{run_id}"
    db = MysqlDB(ip="g1db", user_name="root", user_pass=os.environ["G1_PASSWORD"],
                 db=os.environ["G1_BUSINESS"])
    pipeline = MysqlPipeline(db=db, target_table="orders", pipeline_id="main", insert_policy="strict")
    worker = Orders.as_runtime_adapter(
        run_id=run_id, thread_count=1, keep_alive=False, custom_setting={"SPIDER_MAX_RETRY_TIMES": 0},
        queue=RedisLeaseQueue(namespace, redis_client=client),
        event_outbox=RedisEventOutboxStore(namespace, redis_client=client),
        pipelines=[pipeline], receipt_store=MysqlReceiptStore(db),
    )
    worker.pipeline = pipeline
    return worker

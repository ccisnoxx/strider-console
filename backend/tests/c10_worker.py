"""C10 独占验收工厂。故障窗口只等待外部信号，仍调用原生任务源、派发和事务写端。"""
import os
from redis import Redis
from strider import BatchSpider, Item, RedisEventOutboxStore, Request, TaskSpider
from strider.core.task_runtime import MysqlBatchCoordinator, MysqlTaskSource
from strider.core.task_dispatch import MysqlTaskDispatchStore
from strider.db.mysqldb import MysqlDB
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue import RedisLeaseQueue


class Order(Item):
    __table_name__ = "orders"


class Orders:
    name = "orders"

    def start_requests(self, task):
        if task["id"] == 13:
            raise ValueError("任务样本投种失败")
        if os.environ["G1_BUSINESS"] in ("orders_tasknodes", "orders_tasklost"):
            yield Request("http://127.0.0.1:" + os.environ["G1_HTTP"] + "/orders/1")
            return
        epoch = self.runner._active_batch_epoch or 0
        yield Order(id=100 * epoch + task["id"], amount=task["id"] * 100)

    def parse(self, request, response):
        assert response.text == "1"
        with Redis(host="g1biz", decode_responses=True) as client:
            barrier(client, self.context.run_id, "node")
        yield Order(id=1, amount=100)


class Tasks(Orders, TaskSpider):
    pass


class Batches(Orders, BatchSpider):
    pass


def database():
    return MysqlDB(ip="g1db", user_name="root", user_pass=os.environ["G1_PASSWORD"], db=os.environ["G1_BUSINESS"])


def barrier(client, run, stage):
    key = f"c10:{run}:{stage}"
    client.set(key, "waiting")
    if not client.blpop(key + ":release", timeout=45):
        raise TimeoutError(stage)


def build(batch, run_id):
    client = Redis(host="g1biz", decode_responses=True)
    ns = "orders:" + run_id
    drift = os.environ["G1_BUSINESS"] == "orders_taskdrift" and client.get("c10:drift")
    table = "other_jobs" if drift else "jobs"
    if drift:
        import atexit
        import threading
        from strider.core.runtime_config import MysqlConfig

        before = set(threading.enumerate())
        cfg = MysqlConfig(host="g1db", username="root", password=os.environ["G1_PASSWORD"],
                          database=os.environ["G1_BUSINESS"])
        pipe = MysqlPipeline(mysql_config=cfg, target_table="orders", pipeline_id="main", insert_policy="strict")
        db = pipe.to_db
        queue = RedisLeaseQueue(ns, host="g1biz")
        owned, borrowed = queue.get_shared_redis_client().client_id(), client.client_id()

        # 不替换 Worker.close。仅当启跑前的清理已完成，才在进程退出前写入本次核验标记。
        def check_closed(_owned_client):
            assert db.connect_pool is None
            assert owned not in {int(row["id"]) for row in client.client_list()}
            assert client.client_id() == borrowed
            assert not set(threading.enumerate()) - before
            client.set("c10:closed", run_id)
            client.close()

        # 保留自建客户端的强引用，防止析构断开连接掩盖漏关。
        atexit.register(check_closed, queue.get_shared_redis_client())
    else:
        db = database()
        pipe = MysqlPipeline(db=db, target_table="orders", pipeline_id="main", insert_policy="strict")
        queue = RedisLeaseQueue(ns, redis_client=client)
    source = MysqlTaskSource(table, ["id"], mysqldb=db)
    dispatch = MysqlTaskDispatchStore(db, task_table=table, fenced_with_task_table=True)
    settings = {}
    if batch:
        settings.update(batch_coordinator=MysqlBatchCoordinator("calendar", "daily", mysqldb=db),
                        max_batches=1, batch_record_table="calendar", batch_name="daily")
    worker = (Batches if batch else Tasks)(
        task_table=table, task_keys=["id"], task_source=source, dispatch_store=dispatch,
        run_id=run_id, thread_count=1, check_task_interval=0.05, keep_alive=False,
        max_dispatch_retries=1, task_lease_seconds=4,
        queue=queue,
        event_outbox=RedisEventOutboxStore(ns, redis_client=client),
        pipelines=[pipe], receipt_store=MysqlReceiptStore(db), **settings,
    )
    worker.runner = worker._ensure_task_runner()
    worker.context, worker.pipeline = worker.runner.context, pipe
    case = os.environ["G1_BUSINESS"].removeprefix("orders_")
    if case.endswith("pending"):
        mark = dispatch.mark_seed_items_committed

        def after_write(*args, **kwargs):
            barrier(client, run_id, "written")
            return mark(*args, **kwargs)

        dispatch.mark_seed_items_committed = after_write
    if case.endswith("unsettled"):
        settle = dispatch.mark_source_settled

        def before_settle(*args, **kwargs):
            barrier(client, run_id, "settling")
            return settle(*args, **kwargs)

        dispatch.mark_source_settled = before_settle
    if case.endswith("takeover"):
        commit = worker.runner._commit_seed_items

        def before_commit(*args, **kwargs):
            barrier(client, run_id, "writing")
            try:
                return commit(*args, **kwargs)
            except Exception as exc:
                client.set(f"c10:{run_id}:error", type(exc).__name__)
                raise
            finally:
                client.set(f"c10:{run_id}:return", "1")

        worker.runner._commit_seed_items = before_commit
    if case == "batchpeer":
        finish = worker.runner._finish_batch

        def before_close(*args, **kwargs):
            barrier(client, run_id, "drained")
            return finish(*args, **kwargs)

        worker.runner._finish_batch = before_close
    return worker


def tasks(*, run_id, parameters, stop_event):
    return build(False, run_id)


def batches(*, run_id, parameters, stop_event):
    return build(True, run_id)

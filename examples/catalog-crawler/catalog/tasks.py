"""每条任务描述一个商品区间。仍由 TaskSpider 的 V2 Runner 认领、派发和结算。"""

import os

from strider import Request, TaskSpider
from strider.core.events import TaskStateEvent
from strider.core.task_dispatch import MysqlTaskDispatchStore
from strider.core.task_runtime import MysqlTaskSource
from strider.pipelines.mysql_pipeline import MysqlPipeline

from catalog.telemetry import emit, reporting
from catalog.workers import (
    CatalogParser,
    CatalogReceipts,
    MirrorPipeline,
    database,
    log,
)


class CatalogRanges:
    """单次领取与按批重置共用相同的任务、请求及事务写入合同。"""

    parse = CatalogParser.parse

    def coordination(self):
        return {}

    def __init__(self, run_id, parameters, table):
        self.site = os.environ["CATALOG_SITE"]
        self.runtime_id = run_id
        self.db = database()
        self.pipeline = MysqlPipeline(
            db=self.db, pipeline_id="catalog.products", insert_policy="strict"
        )
        source = MysqlTaskSource(
            table, ["id", "first_key", "last_key"], mysqldb=self.db
        )
        super().__init__(
            task_source=source,
            **self.coordination(),
            dispatch_store=MysqlTaskDispatchStore(
                self.db, task_table=source.task_table, fenced_with_task_table=True
            ),
            run_id=run_id,
            parameters=parameters,
            strict_run_id=True,
            thread_count=parameters["threads"],
            check_task_interval=0.05,
            keep_alive=False,
            custom_setting={
                "REDISDB_IP_PORTS": os.environ["CATALOG_REDIS_HOST"] + ":6379",
                "REDISDB_DB": 0,
                "RANDOM_HEADERS": False,
                "SPIDER_MAX_RETRY_TIMES": 2,
            },
            pipelines=[
                self.pipeline,
                MirrorPipeline(
                    db=self.db, pipeline_id="catalog.mirror", insert_policy="upsert"
                ),
            ],
            receipt_store=CatalogReceipts(self.db, commit_table="strider_sink_commits"),
            require_idempotent_sinks=True,
        )
        # 预检和实际运行使用同一个 Runner，预检只构造，不领取任务。
        self.runner = self._ensure_task_runner()
        self.context = self.runner.context

    def start_requests(self, task):
        first, last = task["first_key"], task["last_key"]
        if not 1 <= first <= last <= 10:
            yield TaskStateEvent(task["id"], state=-1)
            return
        for index in range(first, last + 1):
            key = f"P{index:02d}"
            log(self.runtime_id, "seed", key=key, task_id=task["id"])
            yield Request(f"{self.site}/{self.runtime_id}/{key}", request_id=key)

    def run_blocking(self):
        emit("catalog.started")
        with reporting(self.executor):
            self.run()
        emit("catalog.finished")


class CatalogTaskSpider(CatalogRanges, TaskSpider):
    name = "catalog_task"


def ready(worker):
    run_id = worker.runtime_id
    log(
        run_id,
        "ready",
        parent=os.getppid(),
        runner=type(worker.runner).__name__,
        queue=worker.context.queue.queue_id,
        outbox=worker.context.event_outbox.namespace,
    )
    return worker


def build_task(*, run_id, parameters, stop_event):
    return ready(CatalogTaskSpider(run_id, parameters, "catalog_tasks"))

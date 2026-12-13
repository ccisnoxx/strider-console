"""真实 Spider、AirSpider 和 V2 工厂；故障只由隔离测试环境注入。"""

import json
import os
import time
from contextlib import nullcontext
from importlib.metadata import version
from pathlib import Path
from urllib.request import urlopen

from strider import AirSpider, Item, Request, Spider
from strider.core.legacy_adapter import LegacySpiderAdapter
from strider.db.mysqldb import MysqlDB
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore

from catalog.telemetry import emit, reporting


def log(run_id, event, **fields):
    record = dict(at=time.time(), pid=os.getpid(), run_id=run_id, event=event, **fields)
    if "CATALOG_CONTROL_ID" in os.environ:
        record["control"] = os.environ["CATALOG_CONTROL_ID"]
    with open(os.environ["CATALOG_TRACE"], "a") as stream:
        stream.write(json.dumps(record) + "\n")


def database():
    return MysqlDB(
        ip=os.environ["CATALOG_MYSQL_HOST"],
        port=3306,
        db=os.environ.get("CATALOG_MYSQL_DATABASE", "catalog"),
        user_name="crawler",
        user_pass=os.environ["CATALOG_MYSQL_PASSWORD"],
        connect_timeout=3,
    )


class Product(Item):
    __table_name__ = "products"


class CatalogParser:
    def __init__(self, run_id, site):
        super().__init__(run_id=run_id)
        self.runtime_id = run_id
        self.site = site
        self.resume_from = 0

    def start_requests(self):
        log(self.runtime_id, "seed_batch")
        for index in range(self.resume_from + 1, 11):
            key = f"P{index:02d}"
            log(self.runtime_id, "seed", key=key)
            yield Request(f"{self.site}/{self.runtime_id}/{key}", request_id=key)

    def parse(self, request, response):
        if response.status_code != 200:
            raise ValueError(f"{request.url.rsplit('/', 1)[1]} HTTP {response.status_code}")
        row = response.json
        if "CATALOG_CONTROL_ID" in os.environ:
            log(self.runtime_id, "parsed", key=request.request_id)
        if os.environ.get("CATALOG_DRILL") and row["product_key"] == "P05":
            # 隔离副本：保留真实执行者，在下一次领取前交给验收进程演练原生死信。
            Path("/signals/paused").write_text(self.runtime_id)
            deadline = time.monotonic() + 150
            while Path("/signals/hold-parser").exists():
                if time.monotonic() >= deadline:
                    raise TimeoutError("诊断演练屏障超时")
                time.sleep(0.05)
        if os.environ.get("CATALOG_OBSERVE") == "1":
            emit(f"catalog.product {request.url.rsplit('/', 1)[-1]}")
        yield Product(
            runtime_run_id=self.runtime_id,
            product_key=row["product_key"],
            price_cents=row["price_cents"],
        )


class CatalogSpider(CatalogParser, Spider):
    """按运行隔离的 Redis 队列。"""


class CatalogAirSpider(CatalogParser, AirSpider):
    """仅在当前 Worker 内持有队列和事件。"""


class CatalogReceipts(MysqlReceiptStore):
    def execute_batch_in_transaction(self, *, business_fn=None, **kwargs):
        # 在原事务已执行 INSERT、尚未 commit 时通知站点；锁、收据及回滚仍由 Strider 管理。
        if kwargs["request_id"] == "P05" and business_fn is not None:

            def write_then_wait(conn, cursor, indices):
                business_fn(conn, cursor, indices)
                url = f"{os.environ['CATALOG_SITE']}/{kwargs['run_id']}/P05"
                with urlopen(url, data=b"", timeout=18):
                    pass

            return super().execute_batch_in_transaction(business_fn=write_then_wait, **kwargs)
        return super().execute_batch_in_transaction(business_fn=business_fn, **kwargs)


class MirrorPipeline(MysqlPipeline):
    """同一商品的第二个独立写入目标，保留默认路由的独立收据身份。"""

    def commit_with_receipts(self, table, items, **kwargs):
        return super().commit_with_receipts("product_mirror", items, **kwargs)


class CatalogWorker(LegacySpiderAdapter):
    def __init__(self, run_id, parameters, *, queue_factory=None, delivery=False, air=False, run_context=None):
        site = os.environ["CATALOG_SITE"]
        settings = {"SPIDER_MAX_RETRY_TIMES": 2, "RANDOM_HEADERS": False}
        if not air:
            settings.update(
                REDISDB_IP_PORTS=os.environ["CATALOG_REDIS_HOST"] + ":6379", REDISDB_DB=0
            )
        self.replay = run_context is None and delivery and not air and os.environ.get("CATALOG_REPLAY") == "1"
        if self.replay:
            from functools import partial

            from catalog.drain import replay_queue

            queue_factory = partial(replay_queue, run_id=run_id)
        self.db = database()
        self.pipeline = MysqlPipeline(
            db=self.db, pipeline_id="catalog.products", insert_policy="strict"
        )
        pipelines = [self.pipeline]
        if delivery:
            pipelines.append(
                MirrorPipeline(db=self.db, pipeline_id="catalog.mirror", insert_policy="upsert")
            )
        # 新版单目标清单也要求真实事务提交证据，不能只生成收据。
        if delivery or version("strider") == "1.0.0a2+st402.1":
            receipts = CatalogReceipts(self.db, commit_table="strider_sink_commits")
        else:
            receipts = CatalogReceipts(self.db)
        spider = (CatalogAirSpider if air else CatalogSpider)(run_id, site)
        self.run_context = run_context
        if run_context:
            spider.resume_from = run_context.resume_from
        super().__init__(
            spider,
            spider_name="catalog_air" if air else "catalog_list",
            run_id=run_id,
            parameters=parameters,
            thread_count=parameters["threads"],
            keep_alive=False,
            queue_backend="memory" if air else "redis",
            queue_factory=queue_factory,
            strict_run_id=True,
            custom_setting=settings,
            pipelines=pipelines,
            receipt_store=receipts,
            require_idempotent_sinks=True,
            event_handlers={"notify:catalog": self.notify} if self.replay else None,
        )

    def notify(self, event):
        if event.run_id != self.context.run_id:
            raise ValueError("通知不属于当前运行")
        log(event.run_id, "notification", key=event.request_id)

    def stop(self, *, graceful=True):
        super().stop(graceful=graceful)
        log(self.context.run_id, "stop", graceful=graceful)

    def run_blocking(self, *, seed=True):
        if self.run_context:
            ctx = self.context
            log(ctx.run_id, "ready", control=self.run_context.control_run_id, seed=seed,
                cursor=self.run_context.resume_from, queue=ctx.queue.queue_id,
                outbox=ctx.event_outbox.namespace, strict=ctx.config.strict_run_id)
        observed = os.environ.get("CATALOG_OBSERVE") == "1"
        if observed:
            emit("catalog.started")
        gate = self.context.queue.accepting(self.context.run_id) if self.replay else nullcontext()
        with gate, reporting(self.executor) if observed else nullcontext():
            super().run_blocking(seed=seed)
        if observed:
            emit("catalog.finished")
        ctx = self.context
        log(
            ctx.run_id,
            "end",
            attempted=ctx.enqueue_attempted,
            inserted=ctx.enqueue_inserted,
            duplicate=ctx.enqueue_duplicate,
        )
        if os.environ.get("C1_EXIT_BEFORE_RECEIPT") == "1":
            # 仅 B02 的独立 Worker：真实写入已结束，不返回 worker_entry 写终态回执。
            log(ctx.run_id, "exit_before_receipt")
            os._exit(0)

    def close(self):
        self.context.close()
        self.db.close()


def build_list(*, run_id, parameters, stop_event):
    return _build(run_id, parameters, delivery=False)


def build_delivery(*, run_id, parameters, stop_event):
    return _build(run_id, parameters, delivery=True)


def build_air(*, run_id, parameters, stop_event):
    return _build(run_id, parameters, delivery=True, air=True)


def _build(run_id, parameters, *, delivery, air=False):
    log(run_id, "factory", threads=parameters["threads"])
    worker = CatalogWorker(run_id, parameters, delivery=delivery, air=air)
    ctx = worker.context
    log(
        ctx.run_id,
        "ready",
        queue=None if air else ctx.queue.queue_id,
        outbox=None if air else ctx.event_outbox.namespace,
        queue_type=type(ctx.queue).__name__,
        outbox_type=type(ctx.event_outbox).__name__,
        parent=os.getppid(),
        strict=ctx.config.strict_run_id,
        threads=ctx.config.thread_count,
    )
    return worker

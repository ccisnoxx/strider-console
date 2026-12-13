"""一次只启动一个版本的真实控制端、Supervisor 与批次 Worker。"""

import os
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import strider
from catalog.site import serve
from catalog.workers import CatalogParser, CatalogReceipts, database, log
from redis import Redis
from strider import Request
from strider.control import (
    RedisCommandQueue,
    RedisRunStore,
    RunService,
    WorkerSupervisor,
)
from strider.core.base_parser import BaseParser
from strider.core.events import NotificationEvent, RedisEventOutboxStore
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import MysqlTaskDispatchStore
from strider.core.task_runtime import (
    MysqlBatchCoordinator,
    MysqlTaskSource,
    TaskBatchRunner,
)
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.queue import (
    PartitionedQueueBackend,
    QueueGovernanceConfig,
    RedisLeaseQueue,
)
from strider_console.adapters.strider.readiness import Reporter
from supervise import REGISTRY as BUSINESS_REGISTRY
from supervise import WORKER_ENV, ObservedLocalBackend

REGISTRY = {**BUSINESS_REGISTRY, "catalog_batch": "cold_worker:build"}


def version():
    path = Path(strider.__file__).resolve()
    return path.with_name("VERSION").read_text().strip()


def stores(db):
    return (
        MysqlTaskSource("catalog_batch_tasks", ["id"], mysqldb=db),
        MysqlBatchCoordinator(
            "catalog_batches", "catalog_daily", batch_interval_days=0, mysqldb=db
        ),
        MysqlTaskDispatchStore(db, task_table="catalog_batch_tasks", fenced_with_task_table=True),
    )


class ProductParser(BaseParser):
    parse = CatalogParser.parse

    def __init__(self, run_id):
        super().__init__()
        self.runtime_id = run_id

    def start_requests(self, task):
        key = f"P{int(task['id']):02d}"
        log(self.runtime_id, "seed", key=key)
        yield Request(f"{os.environ['CATALOG_SITE']}/{self.runtime_id}/{key}", request_id=key)
        yield NotificationEvent("catalog", payload={"key": key}, event_id=self.runtime_id + key)


def build(*, run_id, parameters, stop_event):
    log(run_id, "factory", version=version(), parent=os.getppid())
    db = database()
    source, batch, dispatch = stores(db)
    ns = "catalog_batch:" + run_id
    client = Redis(host="queue", decode_responses=True)
    return TaskBatchRunner(
        RuntimeConfig(spider_name="catalog_batch", thread_count=1, require_idempotent_sinks=True),
        run_id=run_id,
        parser_registry=ParserRegistry([ProductParser(run_id)]),
        task_source=source,
        batch_coordinator=batch,
        auto_start_next_batch=False,
        max_batches=1,
        dispatch_store=dispatch,
        queue=RedisLeaseQueue(ns, redis_client=client),
        event_outbox=RedisEventOutboxStore(ns, redis_client=client),
        event_handlers={
            "notify:catalog": lambda event: log(run_id, "notify", key=event.payload["key"])
        },
        pipelines=[MysqlPipeline(db=db, pipeline_id="catalog.products", insert_policy="strict")],
        receipt_store=CatalogReceipts(db),
    )


def route_proof():
    from check_env import bindings

    return Reporter(
        Path("/proof/live/prior"),
        {"id": "prior", "namespace": "baseline", "bindings": bindings()},
        {
            "id": "prior",
            "git_sha": os.environ["SC305_PRIOR"],
            "framework_version": "1.0.0a2",
            "registry": BUSINESS_REGISTRY,
        },
    )


def supervise(namespace):
    with Redis(host="control", decode_responses=True) as client:
        supervisor = WorkerSupervisor(
            RedisRunStore(client, namespace),
            RedisCommandQueue(client, namespace),
            REGISTRY,
            execution_backend=ObservedLocalBackend(),
            grace_period_seconds=25,
            env_allowlist=WORKER_ENV,
        )
        supervisor.start()
        report = route_proof() if namespace == "baseline" else None
        try:
            if report:
                report.publish({"strider": version()}, capacity=1)
            Path(os.environ["CATALOG_TRACE"]).with_name("ready").touch()
            sys.stdin.read()
        finally:
            if report:
                report.publish({"strider": version()}, capacity=0)
            supervisor.stop(timeout=30)


def wait_for(proc, check):
    deadline = time.monotonic() + 65
    while not check():
        if proc.poll() is not None or time.monotonic() >= deadline:
            raise RuntimeError(f"Supervisor 未完成：{proc.poll()}")
        time.sleep(0.04)


def canary(stage):
    from fixture import EXPECTED, connect, logs, read_db, save, setup

    prior = stage != "upgrade"
    assert Path(strider.__file__).is_relative_to("/prior") == prior
    from candidate import expected

    assert version() == ("1.0.0a2" if prior else expected("1.0.0a2+st302.1"))
    db = database()
    if stage == "baseline":
        # /prior 覆盖了导入路径，安装元数据仍指向升级目标的 wheel。
        setup("SC-305", source_framework=(version(), os.environ["SC305_PRIOR"]))
        with connect() as cn, cn.cursor() as cur:
            cur.execute(
                "CREATE TABLE catalog_batch_tasks (id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB"
            )
            cur.executemany(
                "INSERT INTO catalog_batch_tasks(id) VALUES (%s)",
                [(i,) for i in range(1, 11)],
            )
        for store in stores(db):
            store.ensure_schema()
    else:
        # 用目标二进制核对所有历史幂等身份。若框架试图重写任何一条，业务事务立即失败。
        with connect() as cn, cn.cursor() as cur:
            cur.execute(
                "SELECT run_id,request_id,item_key,pipeline_name,fencing_token FROM strider_sink_receipts"
            )
            history = cur.fetchall()
        assert len(history) == (10 if stage == "upgrade" else 20)
        if stage == "rollback":
            with Redis(host="queue", decode_responses=True) as client:
                restored = PartitionedQueueBackend.redis(
                    "catalog_partitions",
                    redis_client=client,
                    num_partitions=2,
                    enable_priority_fairness=False,
                    governance=QueueGovernanceConfig(max_queue_size=200),
                )
                assert restored.is_completed("cutover")
                assert not restored.enqueue("cutover", "{}") and not restored.claim("rollback")
        receipts = CatalogReceipts(db)
        for rid, request, key, sink, token in history:

            def duplicate(*_):
                raise AssertionError("历史收据未去重")

            _, reserved = receipts.execute_batch_in_transaction(
                run_id=rid,
                request_id=request,
                item_keys=[key],
                pipeline_name=sink,
                fencing_token=token,
                business_fn=duplicate,
            )
            assert not reserved
    db.close()
    with (
        TemporaryDirectory() as tmp,
        serve(slow=True) as site,
        Redis(host="control", decode_responses=True) as client,
    ):
        trace = Path(tmp) / "trace.jsonl"
        env = {**os.environ, "CATALOG_SITE": site.url, "CATALOG_TRACE": str(trace)}
        runs = RunService(
            RedisRunStore(client, stage),
            RedisCommandQueue(client, stage),
            allowed_spiders=REGISTRY,
        )
        with subprocess.Popen(
            [sys.executable, "-m", "cold_worker", "supervise", stage],
            stdin=subprocess.PIPE,
            env=env,
        ) as proc:
            try:
                wait_for(proc, trace.with_name("ready").exists)
                if stage == "baseline":
                    wait_for(
                        proc,
                        lambda: Path("/proof/activated").exists() or Path("/proof/abort").exists(),
                    )
                    if Path("/proof/abort").exists():
                        raise RuntimeError("默认版本激活失败，原实例未启动")
                rid = runs.create_run("catalog_batch", {}).run_id
                wait_for(
                    proc,
                    lambda: site.arrived.is_set() or runs.get_run(rid).status.is_terminal,
                )
                if not site.arrived.is_set():
                    raise AssertionError(f"未到达 P05，{runs.get_run(rid).status}")
                if stage == "baseline":
                    # 控制端冻结输入，外部只读检查真实在途库存后让旧消费者继续。
                    Path("/proof/inflight").write_text(rid)
                    wait_for(proc, Path("/proof/drain").exists)
                site.release.set()
                wait_for(proc, lambda: runs.get_run(rid).status.is_terminal)
                wait_for(proc, trace.with_name("exit.jsonl").exists)
            finally:
                site.release.set()
                proc.stdin.close()
                proc.wait(timeout=40)
        final = runs.get_run(rid)
        assert proc.returncode == final.exit_code == 0 and final.status.value == "succeeded"
        assert final.terminal_receipt["owner_epoch"] == final.owner_epoch == 1
        result = final.terminal_receipt["run_result"]
        assert result["delivery_status"] == "complete" and result["succeeded"] == 10
        (exit_row,) = logs(trace.with_name("exit.jsonl"))
        assert exit_row["verified"] and exit_row["exit_code"] == exit_row["returncode"] == 0
        events = logs(trace)
        (factory,) = [e for e in events if e["event"] == "factory"]
        assert factory["version"] == version() and factory["pid"] == exit_row["pid"]
        assert factory["parent"] == proc.pid == exit_row["supervisor_pid"]
        assert sorted((k, status) for run, k, status in site.requests if run == rid) == [
            (k, 200) for k in EXPECTED
        ]
        for kind in ("seed", "notify"):
            assert sorted(e["key"] for e in events if e["event"] == kind) == list(EXPECTED)
        actual = read_db(rid)
        assert dict(actual["rows"]) == EXPECTED and not actual["duplicates"]
        assert actual["receipts"] == list(EXPECTED), actual["receipts"]
        save(
            stage,
            {
                "stage": stage,
                "version": version(),
                "run_id": rid,
                "factory": factory,
                "owner": final.owner_epoch,
                "exit": exit_row,
                "result": result,
                "actual": actual,
                "requests": [k for _, k, _ in site.requests],
                "partition_duplicate_rejected": stage == "rollback",
                "history_deduplicated": 0 if stage == "baseline" else len(history),
            },
        )


if __name__ == "__main__":
    if sys.argv[1] == "supervise":
        supervise(sys.argv[2])
    else:
        canary(sys.argv[1])

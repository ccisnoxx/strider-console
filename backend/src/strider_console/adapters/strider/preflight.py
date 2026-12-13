"""按指定框架版本，用实际 worker_entry 构造但不启动商品目录 Worker。"""

import importlib
import json
import os
import platform
import subprocess
import sys
from importlib.metadata import version
from uuid import uuid4

from strider_console.manifest import (
    BATCH,
    CATALOG_TARGETS,
    COMMIT_VERSIONS,
    FRAMEWORK_VERSIONS,
    STRIDER_VERSION,
    TASK_TABLE,
    Spider,
    valid_targets,
)

_TARGET = "strider_console.adapters.strider.preflight:inspect_worker"
_MARKER = "C1_PREFLIGHT "
_ALIASES = {
    "Spider": {"catalog_mysql", "catalog_redis"},
    "BatchSpider": {"catalog_mysql", "catalog_redis"},
    "TaskSpider": {"catalog_mysql", "catalog_redis"},
    "AirSpider": {"catalog_mysql"},
}


class PreflightError(RuntimeError):
    def __init__(self, report):
        self.report = report
        super().__init__("预检未通过：" + ", ".join(report["errors"]))


def preflight(
    entry: Spider,
    supplied: dict,
    *,
    registry: dict,
    bindings: dict,
    env: dict,
    python: str = sys.executable,
    framework_version: str = STRIDER_VERSION,
) -> dict:
    """registry、资源标识和完整子进程白名单环境来自部署，不能取自运行参数。"""
    if framework_version not in FRAMEWORK_VERSIONS:
        raise PreflightError({"errors": ["strider"]})
    parameters = entry.resolve(supplied)
    if registry.get(entry.name) != entry.factory:
        raise PreflightError({"errors": ["registry"]})
    if parameters.keys() != {"threads"}:
        raise PreflightError({"errors": ["parameters"]})
    if (
        set(entry.connections) != _ALIASES[entry.kind]
        or bindings.keys() != _ALIASES[entry.kind]
        or any(
            not isinstance(value, dict) or value.keys() != {"instance", "db"}
            for value in bindings.values()
        )
    ):
        raise PreflightError({"errors": ["connections"]})
    run_id = f"run_{uuid4().hex}"
    payload = {
        "name": entry.name,
        "kind": entry.kind,
        "factory": entry.factory,
        "recovery_modes": entry.recovery_modes,
        "cooperative": entry.cooperative,
        "parameters": parameters,
        "python": python,
        "python_version": platform.python_version(),
        "strider": framework_version,
        "bindings": bindings,
    }
    proc = subprocess.run(
        [
            python,
            "-m",
            "strider.control.worker_entry",
            "--target",
            _TARGET,
            "--run-id",
            run_id,
            "--params-stdin",
        ],
        env=env,
        text=True,
        input=json.dumps(payload),
        capture_output=True,
        timeout=30,
        check=False,
    )
    reports = [
        line.removeprefix(_MARKER) for line in proc.stdout.splitlines() if line.startswith(_MARKER)
    ]
    if proc.returncode or len(reports) != 1:
        raise PreflightError(
            {"run_id": run_id, "errors": ["worker_entry"], "exit_code": proc.returncode}
        )
    report = json.loads(reports[0])
    if report["errors"]:
        raise PreflightError(report)
    return report


def _observe(worker):
    from strider import (
        AirSpider,
        BatchSpider,
        InMemoryEventOutboxStore,
        RedisEventOutboxStore,
        Spider,
        TaskSpider,
    )
    from strider.pipelines.mysql_pipeline import MysqlPipeline
    from strider.queue import InMemoryLeaseQueue, RedisLeaseQueue

    ctx = worker.context
    task = isinstance(worker, (TaskSpider, BatchSpider))
    registry = worker.runner.parser_registry if task else worker.registry
    ((_, parser),) = registry.shared_parsers()
    bindings = {}
    if (
        isinstance(parser, AirSpider)
        and isinstance(ctx.queue, InMemoryLeaseQueue)
        and isinstance(ctx.event_outbox, InMemoryEventOutboxStore)
    ):
        kind = "AirSpider"
        queue = outbox = None
    elif (
        isinstance(parser, (Spider, TaskSpider, BatchSpider))
        and isinstance(ctx.queue, RedisLeaseQueue)
        and isinstance(ctx.event_outbox, RedisEventOutboxStore)
    ):
        kind = "Spider"
        if task and parser is worker:
            kind = "BatchSpider" if isinstance(worker, BatchSpider) else "TaskSpider"
        queue, outbox = ctx.queue.queue_id, ctx.event_outbox.namespace
        client = ctx.queue.get_shared_redis_client()
        bindings["catalog_redis"] = {
            "instance": client.info("server")["run_id"],
            "db": int(client.client_info()["db"]),
        }
    else:
        raise TypeError("爬虫类型与实际队列或事件后端不匹配")
    stats = worker.executor.stats()
    pipeline = worker.pipeline
    # 路由中的实例已由 Strider 包装；核对实际默认路由与 Runtime 持有的收据库。
    if version("strider") in COMMIT_VERSIONS:
        from strider.pipelines import resolve_commit_evidence
        from strider.pipelines.sink_router import resolve_pipeline_id

        targets = {}
        for pipe in ctx.pipelines:
            name = resolve_pipeline_id(pipe)
            if name not in CATALOG_TARGETS or not resolve_commit_evidence(pipe, ctx.receipt_store):
                raise TypeError("需要可验证的商品目录提交证据")
            targets[name] = CATALOG_TARGETS[name]
        if (
            not valid_targets(targets)
            or len(targets) != len(ctx.pipelines)
            or ctx.receipt_store.commit_table != "strider_sink_commits"
        ):
            raise TypeError("写入端身份或证据表不匹配")
        sink = next(p for p in ctx.pipelines if p.pipeline_id == pipeline.pipeline_id)
    else:
        (sink,) = ctx.pipelines
        targets = {}
    if (
        not isinstance(pipeline, MysqlPipeline)
        or sink.pipeline_id != pipeline.pipeline_id
        or not pipeline.supports_receipt_store(ctx.receipt_store)
    ):
        raise TypeError("需要同库事务收据")
    db = pipeline.to_db
    if task:
        from strider.core.task_runtime import MysqlBatchCoordinator, MysqlTaskSource
        from strider.diagnostics import dispatch_inventory, task_inventory

        source = worker.runner.task_source
        if (
            not isinstance(source, MysqlTaskSource)
            or source.db is not db
            or source.task_table != (BATCH["source"] if kind == "BatchSpider" else TASK_TABLE)
            or task_inventory(source).missing
            or dispatch_inventory(worker.runner.dispatch_store, ctx.run_id).missing
        ):
            raise TypeError("任务源或派发表与部署不匹配")
        if kind == "BatchSpider":
            coordinator = worker.runner.batch_coordinator
            if (
                not isinstance(coordinator, MysqlBatchCoordinator)
                or coordinator._db is not db
                or coordinator._table != BATCH["table"]
                or coordinator.batch_name != BATCH["name"]
                or coordinator._legacy_unscoped_batch_table
                or worker.runner._max_batches != 1
            ):
                raise TypeError("单批协调器与部署不匹配")
    conn, cursor = db.get_connection()
    try:
        cursor.execute("SELECT DATABASE(), @@server_uuid")
        database, server = cursor.fetchone()
        cursor.execute("SELECT runtime_run_id,product_key,price_cents FROM products LIMIT 0")
        cursor.execute("SELECT run_id,request_id FROM strider_sink_receipts LIMIT 0")
        cursor.execute("SELECT run_id,request_id FROM strider_task_fences LIMIT 0")
        if kind == "BatchSpider":
            cursor.execute(
                "SELECT id,batch_name,batch_epoch,opening_stage,is_done,total_count,done_count,"
                "fail_count FROM catalog_batches LIMIT 0"
            )
            cursor.execute(
                "SELECT runtime_run_id,coordinator,batch_name,origin,batch_id,batch_epoch,closed_by "
                "FROM catalog_batch_runs LIMIT 0"
            )
            cursor.execute("SELECT id,state,batch_epoch FROM catalog_batch_tasks LIMIT 0")
        if targets:
            cursor.execute(
                "SELECT run_id,sink_id,commit_id,result FROM strider_sink_commits LIMIT 0"
            )
            if "product_mirror" in targets.values():
                cursor.execute(
                    "SELECT runtime_run_id,product_key,price_cents FROM product_mirror LIMIT 0"
                )
    finally:
        db.close_connection(conn, cursor)
    return {
        "name": ctx.config.spider_name,
        "runtime_run_id": ctx.run_id,
        "state": stats.status,
        "threads": ctx.config.thread_count,
        "strict": ctx.config.strict_run_id,
        # TaskBatchRunner 内部让执行器常驻以等待新派发，退出策略由外层 Runner 决定。
        "keep_alive": worker.runner.config.keep_alive if task else ctx.config.keep_alive,
        "namespace": ctx.queue_namespace,
        "kind": kind,
        **({"task_table": source.task_table} if kind == "TaskSpider" else {}),
        **({"batch": BATCH} if kind == "BatchSpider" else {}),
        "queue": queue,
        "outbox": outbox,
        "seeded": stats.seeded_count,
        "enqueued": stats.enqueue_attempted,
        "events": sum(ctx.event_outbox.stats().values()),
        "pipeline": sink.pipeline_id,
        **({"sink_targets": targets} if targets else {}),
        "delivery": [s["delivery_guarantee"] for s in ctx.sink_health()],
        "bindings": {
            **bindings,
            "catalog_mysql": {"instance": server, "db": database},
        },
    }


def inspect_worker(*, run_id, parameters, stop_event):
    """仅限独立预检进程。返回 None，避免 worker_entry 自动运行工厂产物。"""
    name = parameters["name"]
    factory = parameters["factory"]
    namespace = f"{name}:{run_id}"
    expected = {
        "python": parameters["python"],
        "python_version": parameters["python_version"],
        "strider": parameters["strider"],
        "name": name,
        "runtime_run_id": run_id,
        "threads": parameters["parameters"]["threads"],
        "strict": True,
        "keep_alive": False,
        "namespace": namespace,
        "kind": parameters["kind"],
        "queue": namespace if parameters["kind"] != "AirSpider" else None,
        "outbox": namespace if parameters["kind"] != "AirSpider" else None,
        "state": "created",
        "seeded": 0,
        "enqueued": 0,
        "events": 0,
        "pipeline": "catalog.products",
        "delivery": ["transactional"],
        "bindings": parameters["bindings"],
    }
    actual = {
        "python": sys.executable,
        "python_version": platform.python_version(),
        "strider": version("strider"),
    }
    errors = [key for key in actual if actual[key] != expected[key]]
    for alias, required in {
        "catalog_redis": ("CATALOG_REDIS_HOST",),
        "catalog_mysql": ("CATALOG_MYSQL_HOST", "CATALOG_MYSQL_PASSWORD"),
    }.items():
        if alias in parameters["bindings"] and not all(os.environ.get(key) for key in required):
            errors.append(alias)
    if not errors:
        module, attr = factory.split(":")
        phase = "factory"
        try:
            target = getattr(importlib.import_module(module), attr)
            options = {}
            if parameters.get("cooperative"):
                if getattr(target, "__strider_cooperation_binding__", None) != "catalog-v1":
                    errors.append("cooperation_contract")
                options["control_run_id"] = "run_" + uuid4().hex
            if parameters.get("recovery_modes"):
                from strider.control import RecoveryPlan, RunContext

                from strider_console.manifest import catalog_plan

                plans = {RecoveryPlan(**catalog_plan(m)) for m in parameters["recovery_modes"]}
                if getattr(target, "__strider_recovery_plans__", None) != plans:
                    errors.append("recovery_contract")
                # 只构造，不投种。执行身份不同，实际队列与事务写入仍须属于原 Runtime。
                options["run_context"] = RunContext(
                    "run_" + uuid4().hex, run_id, RecoveryPlan(**catalog_plan("checkpoint")),
                    previous_control_run_id=run_id, resume_from=5,
                )
            worker = target(
                run_id=run_id, parameters=parameters["parameters"], stop_event=stop_event, **options
            )
            phase = "capabilities"
            try:
                actual.update(_observe(worker))
                if "run_context" in options and worker.run_context != options["run_context"]:
                    errors.append("recovery_context")
            finally:
                worker.close()
        except Exception as exc:  # noqa: BLE001 - 跨进程只传阶段和错误类型，不回传连接异常正文
            errors.append(f"{phase}:{type(exc).__name__}")
        else:
            if parameters["strider"] in COMMIT_VERSIONS:
                expected["delivery"] = ["transactional"] * len(actual["sink_targets"])
            errors.extend(k for k in expected if expected[k] != actual[k])
    report = {
        "run_id": run_id,
        "pid": os.getpid(),
        "factory": factory,
        "expected": expected,
        "actual": actual,
        "errors": errors,
    }
    print(_MARKER + json.dumps(report), flush=True)

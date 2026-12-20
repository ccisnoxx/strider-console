"""在隔离子进程中用实际 worker_entry 构造但不启动 Worker，验证入口能力与连接绑定。"""

import importlib
import json
import os
import platform
import re
import subprocess
import sys
from importlib.metadata import version
from uuid import uuid4

from strider_console.manifest import (
    CONCURRENT_WRITE_POLICIES,
    SCRIPT_KIND,
    VERSION_RE,
    Spider,
    valid_identifier,
    valid_targets,
)

_TARGET = "strider_console.adapters.strider.preflight:inspect_worker"
_MARKER = "STRIDER_PREFLIGHT "
_FACTORY_RE = re.compile(r"[a-zA-Z_]\w*(?:\.[a-zA-Z_]\w*)*:[a-zA-Z]\w*", re.ASCII)


class PreflightError(RuntimeError):
    def __init__(self, report):
        self.report = report
        super().__init__("预检未通过：" + ", ".join(report["errors"]))


def _valid_bindings(entry: Spider, bindings: dict) -> bool:
    if not isinstance(bindings, dict) or bindings.keys() != set(entry.connections):
        return False
    kinds = []
    for value in bindings.values():
        if not isinstance(value, dict):
            return False
        kind = value.get("kind")
        if kind == "mysql":
            if value.keys() != {"kind", "instance", "db"}:
                return False
        elif kind == "redis":
            if not {"kind", "instance", "db"} <= value.keys() or value.keys() - {
                "kind",
                "instance",
                "db",
                "generation",
            }:
                return False
            if "generation" in value and (
                type(value["generation"]) is not int or value["generation"] < 1
            ):
                return False
        else:
            return False
        kinds.append(kind)
    if entry.kind == SCRIPT_KIND:
        return not entry.connections and not bindings
    expected_kinds = ["mysql"] if entry.kind == "AirSpider" else ["mysql", "redis"]
    return sorted(kinds) == expected_kinds


def preflight(
    entry: Spider,
    supplied: dict,
    *,
    registry: dict,
    bindings: dict,
    env: dict,
    python: str = sys.executable,
    framework_version: str | None = None,
) -> dict:
    """registry、资源标识和完整子进程白名单环境来自部署，不能取自运行参数。"""
    if framework_version is not None and not VERSION_RE.fullmatch(framework_version):
        raise PreflightError({"errors": ["strider"]})
    parameters = entry.resolve(supplied)
    factory_spec = registry.get(entry.name)
    if entry.is_script:
        if not isinstance(factory_spec, str) or not _FACTORY_RE.fullmatch(factory_spec):
            raise PreflightError({"errors": ["registry"]})
    elif factory_spec != entry.factory:
        raise PreflightError({"errors": ["registry"]})
    if not _valid_bindings(entry, bindings):
        raise PreflightError({"errors": ["connections"]})
    run_id = f"run_{uuid4().hex}"
    payload = {
        "name": entry.name,
        "kind": entry.kind,
        "factory": factory_spec,
        "recovery_modes": list(entry.recovery_modes),
        "cooperative_consumers": entry.cooperative_consumers,
        "parameters": parameters,
        "python": python,
        "python_version": platform.python_version(),
        "strider": framework_version,
        "bindings": bindings,
        "resource_policy": entry.resource_policy.as_frozen(),
    }
    if entry.is_script and entry.script is not None:
        payload["script"] = entry.script.as_dict()
        payload["runtime_stack"] = entry.runtime_stack
        payload["settlement_adapter"] = entry.settlement_adapter or "script.process_exit"
        if entry.artifacts:
            payload["artifacts"] = [a.as_dict() for a in entry.artifacts]
        if entry.capabilities.session_mode == "shared_ref" and entry.capabilities.session_ref:
            payload["session_ref"] = entry.capabilities.session_ref
        if entry.capabilities.secret_ref:
            payload["secret_ref"] = entry.capabilities.secret_ref
        if entry.capabilities.checkpoint_mode == "file_cursor":
            payload["checkpoint_mode"] = "file_cursor"
            payload["checkpoint_max_bytes"] = entry.capabilities.checkpoint_max_bytes or 65536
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


def _pipeline_table(pipe):
    for obj in (pipe, getattr(pipe, "_inner", None)):
        if obj is None:
            continue
        for attr in ("table", "table_name", "target_table"):
            table = getattr(obj, attr, None)
            if valid_identifier(table):
                return table
    return None


def _pipeline_write_policy(pipe) -> str | None:
    for obj in (pipe, getattr(pipe, "_inner", None)):
        if obj is None:
            continue
        raw = getattr(obj, "insert_policy", None)
        if raw is not None:
            val = getattr(raw, "value", raw)
            if isinstance(val, str) and val.strip():
                return val.strip().lower()
    return None


def probe_mysql_sink_isolation(
    cursor,
    database: str,
    table: str,
    *,
    policy: dict,
    pipeline_write_policy: str | None = None,
) -> dict:
    """查询 MySQL information_schema 自动核验目标表的分区唯一约束或并发写入幂等唯一索引。"""
    lock_mode = policy.get("sink_lock")
    cursor.execute(
        "SELECT COLUMN_NAME, IS_NULLABLE, EXTRA "
        "FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s",
        (database, table),
    )
    columns = {
        str(col): (str(nullable or "").upper() == "NO", str(extra or "").lower())
        for col, nullable, extra in cursor.fetchall()
    }
    if not columns:
        if lock_mode == "partition_mutex":
            return {
                "mode": "partition_mutex",
                "partition_column": policy.get("partition_column"),
                "unique_constraint": False,
                "source": "information_schema",
                "error": "table_metadata_missing",
            }
        return {
            "mode": "concurrent_write",
            "write_policy": pipeline_write_policy,
            "idempotent": False,
            "source": "information_schema",
            "error": "table_metadata_missing",
        }

    cursor.execute(
        "SELECT INDEX_NAME, COLUMN_NAME, SEQ_IN_INDEX, SUB_PART "
        "FROM information_schema.STATISTICS "
        "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND NON_UNIQUE = 0 "
        "ORDER BY INDEX_NAME, SEQ_IN_INDEX",
        (database, table),
    )
    unique_indexes: dict[str, list[tuple[str | None, int | None]]] = {}
    for index_name, col_name, _seq, sub_part in cursor.fetchall():
        unique_indexes.setdefault(str(index_name), []).append(
            (None if col_name is None else str(col_name), sub_part)
        )

    def _is_surrogate_auto_pk(idx_name: str, cols: list[tuple[str | None, int | None]]) -> bool:
        if idx_name.upper() != "PRIMARY" or len(cols) != 1:
            return False
        col_name, sub_part = cols[0]
        if col_name is None or sub_part is not None:
            return False
        return "auto_increment" in columns.get(col_name, (False, ""))[1]

    if lock_mode == "partition_mutex":
        col = policy.get("partition_column")
        if not valid_identifier(col) or col not in columns:
            return {
                "mode": "partition_mutex",
                "partition_column": col,
                "unique_constraint": False,
                "source": "information_schema",
                "error": "partition_column_missing",
            }
        not_null, _ = columns[col]
        if not not_null:
            return {
                "mode": "partition_mutex",
                "partition_column": col,
                "unique_constraint": False,
                "source": "information_schema",
                "error": "partition_column_nullable",
            }
        covering = [
            idx
            for idx, cols in unique_indexes.items()
            if any(c == col and sub is None for c, sub in cols)
        ]
        if not covering:
            return {
                "mode": "partition_mutex",
                "partition_column": col,
                "unique_constraint": False,
                "source": "information_schema",
                "error": "missing_partition_unique_index",
            }
        unscoped = [
            idx
            for idx, cols in unique_indexes.items()
            if idx not in covering and not _is_surrogate_auto_pk(idx, cols)
        ]
        if unscoped:
            return {
                "mode": "partition_mutex",
                "partition_column": col,
                "unique_constraint": False,
                "source": "information_schema",
                "error": f"unscoped_unique_index:{sorted(unscoped)[0]}",
            }
        return {
            "mode": "partition_mutex",
            "partition_column": col,
            "unique_constraint": True,
            "verified_indexes": sorted(covering),
            "source": "information_schema",
        }

    if lock_mode == "concurrent_write":
        expected = policy.get("write_policy")
        if expected not in CONCURRENT_WRITE_POLICIES or pipeline_write_policy != expected:
            return {
                "mode": "concurrent_write",
                "write_policy": pipeline_write_policy,
                "idempotent": False,
                "source": "information_schema",
                "error": "write_policy_mismatch",
            }
        business_uniques = [
            idx for idx, cols in unique_indexes.items() if not _is_surrogate_auto_pk(idx, cols)
        ]
        if not business_uniques:
            return {
                "mode": "concurrent_write",
                "write_policy": pipeline_write_policy,
                "idempotent": False,
                "source": "information_schema",
                "error": "missing_idempotent_unique_index",
            }
        return {
            "mode": "concurrent_write",
            "write_policy": pipeline_write_policy,
            "idempotent": True,
            "verified_indexes": sorted(business_uniques),
            "source": "information_schema",
        }

    raise ValueError(f"不支持探测的资源锁策略: {lock_mode}")


def _isolation_verified(policy: dict | None, sink_targets: dict, sink_isolation: dict | None) -> bool:
    if not isinstance(policy, dict) or policy.get("sink_lock", "exclusive_table") == "exclusive_table":
        return True
    if not isinstance(sink_isolation, dict) or set(sink_isolation) != set(sink_targets):
        return False
    mode = policy.get("sink_lock")
    for sink_id in sink_targets:
        spec = sink_isolation.get(sink_id)
        if not isinstance(spec, dict) or spec.get("mode") != mode:
            return False
        if mode == "partition_mutex":
            if (
                spec.get("partition_column") != policy.get("partition_column")
                or spec.get("unique_constraint") is not True
            ):
                return False
        elif mode == "concurrent_write":
            if (
                spec.get("write_policy") != policy.get("write_policy")
                or spec.get("idempotent") is not True
            ):
                return False
        else:
            return False
    return True


def _observe(worker, bindings_spec: dict, resource_policy: dict | None = None):
    from strider import (
        AirSpider,
        BatchSpider,
        InMemoryEventOutboxStore,
        RedisEventOutboxStore,
        Spider,
        TaskSpider,
    )
    from strider.pipelines import resolve_commit_evidence
    from strider.pipelines.mysql_pipeline import MysqlPipeline
    from strider.pipelines.sink_router import resolve_pipeline_id
    from strider.queue import InMemoryLeaseQueue, RedisLeaseQueue

    from strider_console.adapters.strider.redis_identity import read_redis_identity

    ctx = worker.context
    task = isinstance(worker, (TaskSpider, BatchSpider))
    registry = worker.runner.parser_registry if task else worker.registry
    ((_, parser),) = registry.shared_parsers()
    redis_alias = next((k for k, v in bindings_spec.items() if v["kind"] == "redis"), None)
    mysql_alias = next(k for k, v in bindings_spec.items() if v["kind"] == "mysql")
    bindings = {}
    redis_process_ids = {}
    redis_generations = {}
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
        and redis_alias is not None
    ):
        kind = "Spider"
        if task and parser is worker:
            kind = "BatchSpider" if isinstance(worker, BatchSpider) else "TaskSpider"
        tombstone_ttl = getattr(ctx.queue.governance, "completed_tombstone_ttl_seconds", None)
        if tombstone_ttl is None or tombstone_ttl <= 0:
            raise TypeError("需要启用已完成请求墓碑以支持重启核验")
        queue, outbox = ctx.queue.queue_id, ctx.event_outbox.namespace
        client = ctx.queue.get_shared_redis_client()
        ident = read_redis_identity(client)
        spec = bindings_spec[redis_alias]
        observed_redis = {
            "kind": "redis",
            "instance": ident.dataset_id,
            "db": int(client.client_info()["db"]),
        }
        if "generation" in spec:
            observed_redis["generation"] = ident.generation
        elif ident.generation != 1:
            raise ValueError("Redis 数据集世代需显式声明")
        bindings[redis_alias] = observed_redis
        redis_process_ids[redis_alias] = ident.process_run_id
        redis_generations[redis_alias] = ident.generation
    else:
        raise TypeError("爬虫类型与实际队列或事件后端不匹配")

    stats = worker.executor.stats()
    pipeline = worker.pipeline
    targets = {}
    pipe_write_policies = {}
    for pipe in ctx.pipelines:
        sink_id = resolve_pipeline_id(pipe)
        table = _pipeline_table(pipe)
        if not table or not resolve_commit_evidence(pipe, ctx.receipt_store):
            raise TypeError("需要可验证的事务提交证据与目标表")
        targets[sink_id] = table
        pipe_write_policies[sink_id] = _pipeline_write_policy(pipe)
    if (
        not valid_targets(targets)
        or len(targets) != len(ctx.pipelines)
        or getattr(ctx.receipt_store, "commit_table", None) != "strider_sink_commits"
    ):
        raise TypeError("写入端身份或证据表不匹配")
    sink = next(p for p in ctx.pipelines if p.pipeline_id == pipeline.pipeline_id)
    if (
        not isinstance(pipeline, MysqlPipeline)
        or sink.pipeline_id != pipeline.pipeline_id
        or not pipeline.supports_receipt_store(ctx.receipt_store)
    ):
        raise TypeError("需要同库事务收据")

    db = pipeline.to_db
    batch_config = None
    if task:
        from strider.core.task_runtime import MysqlBatchCoordinator, MysqlTaskSource
        from strider.diagnostics import dispatch_inventory, task_inventory

        source = worker.runner.task_source
        if (
            not isinstance(source, MysqlTaskSource)
            or source.db is not db
            or not valid_identifier(source.task_table)
            or task_inventory(source).missing
            or dispatch_inventory(worker.runner.dispatch_store, ctx.run_id).missing
        ):
            raise TypeError("任务源或派发表与部署不匹配")
        if kind == "BatchSpider":
            coordinator = worker.runner.batch_coordinator
            if (
                not isinstance(coordinator, MysqlBatchCoordinator)
                or coordinator._db is not db
                or not valid_identifier(coordinator._table)
                or coordinator._legacy_unscoped_batch_table
                or worker.runner._max_batches != 1
            ):
                raise TypeError("单批协调器与部署不匹配")
            batch_config = {
                "source": source.task_table,
                "table": coordinator._table,
                "name": coordinator.batch_name,
            }
            runs_table = getattr(worker, "batch_runs_table", None)
            if not valid_identifier(runs_table):
                raise TypeError("批次运行记录表名称无效")
            batch_config["runs_table"] = runs_table

    sink_isolation = {}
    lock_mode = (
        resource_policy.get("sink_lock", "exclusive_table")
        if isinstance(resource_policy, dict)
        else "exclusive_table"
    )
    conn, cursor = db.get_connection()
    try:
        cursor.execute("SELECT DATABASE(), @@server_uuid")
        database, server = cursor.fetchone()
        cursor.execute("SELECT run_id,request_id FROM strider_sink_receipts LIMIT 0")
        cursor.execute("SELECT run_id,request_id FROM strider_task_fences LIMIT 0")
        cursor.execute("SELECT run_id,sink_id,commit_id,result FROM strider_sink_commits LIMIT 0")
        for table in set(targets.values()):
            cursor.execute(f"SELECT 1 FROM {table} LIMIT 0")
        if lock_mode in ("partition_mutex", "concurrent_write"):
            for sink_id, table in sorted(targets.items()):
                sink_isolation[sink_id] = probe_mysql_sink_isolation(
                    cursor,
                    database,
                    table,
                    policy=resource_policy,
                    pipeline_write_policy=pipe_write_policies.get(sink_id),
                )
        if batch_config:
            cursor.execute(
                "SELECT id,batch_name,batch_epoch,opening_stage,is_done,total_count,done_count,"
                f"fail_count FROM {batch_config['table']} LIMIT 0"
            )
            cursor.execute(f"SELECT id,state,batch_epoch FROM {batch_config['source']} LIMIT 0")
            if batch_config.get("runs_table"):
                cursor.execute(
                    "SELECT runtime_run_id,coordinator,batch_name,origin,batch_id,batch_epoch,"
                    f"closed_by FROM {batch_config['runs_table']} LIMIT 0"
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
        **({"batch": batch_config} if batch_config else {}),
        "queue": queue,
        "outbox": outbox,
        "seeded": stats.seeded_count,
        "enqueued": stats.enqueue_attempted,
        "events": sum(ctx.event_outbox.stats().values()),
        "pipeline": sink.pipeline_id,
        "sink_targets": targets,
        **({"sink_isolation": sink_isolation} if sink_isolation else {}),
        "delivery": [s["delivery_guarantee"] for s in ctx.sink_health()],
        **({"redis_process_ids": redis_process_ids} if redis_process_ids else {}),
        **({"redis_generations": redis_generations} if redis_generations else {}),
        "bindings": {
            **bindings,
            mysql_alias: {"kind": "mysql", "instance": server, "db": database},
        },
    }


def _plan_meta(plan) -> dict:
    meta = {"binding_id": plan.binding_id, "snapshot_id": plan.snapshot_id}
    if getattr(plan, "seed_count", None) is not None:
        meta["seed_count"] = plan.seed_count
    return meta


def _observe_script(runner, parameters: dict) -> dict:
    from pathlib import Path

    from strider_console.runners.python_script import PythonScriptRunner, resolve_script_paths
    from strider_console.services.artifact_verifier import parquet_support_available

    if not isinstance(runner, PythonScriptRunner):
        raise TypeError("PythonScript 入口工厂必须返回 PythonScriptRunner")
    if runner.state != "created" or runner.pid is not None:
        raise RuntimeError("PythonScriptRunner 构造期不得启动子进程")
    resolve_script_paths(runner.spec, runner.config.resolved_root())

    expected_artifacts = list(parameters.get("artifacts") or [])
    actual_artifacts = [dict(a) for a in runner.artifact_specs]
    parquet_ok = True
    if any(a.get("format") == "parquet" for a in expected_artifacts):
        parquet_ok = parquet_support_available()

    artifact_root_ok = True
    if runner.settlement_adapter == "script.artifact_check":
        env_art_root = os.environ.get("CONSOLE_ARTIFACT_ROOT", "").strip()
        if env_art_root:
            p = Path(env_art_root)
            artifact_root_ok = p.is_dir() and os.access(p, os.W_OK | os.X_OK)

    script_contract: dict = {
        "runner": "python_script",
        "runtime_stack": runner.runtime_stack,
        "script": runner.spec.as_dict(),
        "settlement_adapter": runner.settlement_adapter,
    }
    if actual_artifacts:
        script_contract["artifacts"] = actual_artifacts
    if runner.session_ref:
        script_contract["session_ref"] = runner.session_ref
    secret_probe = runner.secret_provider_preflight()
    if runner.secret_ref:
        script_contract["secret_ref"] = runner.secret_ref
    if runner.checkpoint_mode == "file_cursor":
        script_contract["checkpoint_mode"] = "file_cursor"
        script_contract["checkpoint_max_bytes"] = runner.checkpoint_max_bytes or 65536

    return {
        "name": runner.entry_name,
        "kind": SCRIPT_KIND,
        "state": runner.state,
        "pid": runner.pid,
        "strict": True,
        "script": runner.spec.as_dict(),
        "runtime_stack": runner.runtime_stack,
        "settlement_adapter": runner.settlement_adapter,
        "artifacts": actual_artifacts,
        "session_ref": runner.session_ref,
        "secret_ref": runner.secret_ref,
        "secret_provider": secret_probe,
        "checkpoint_mode": runner.checkpoint_mode,
        "checkpoint_max_bytes": runner.checkpoint_max_bytes,
        "parquet_support": parquet_ok,
        "artifact_root_accessible": artifact_root_ok,
        "bindings": parameters["bindings"],
        "script_contract": script_contract,
    }


def inspect_worker(*, run_id, parameters, stop_event):
    """仅限独立预检进程。返回 None，避免 worker_entry 自动运行工厂产物。"""
    name = parameters["name"]
    factory = parameters["factory"]
    if parameters.get("kind") == SCRIPT_KIND:
        expected = {
            "python": parameters["python"],
            "python_version": parameters["python_version"],
            "name": name,
            "kind": SCRIPT_KIND,
            "state": "created",
            "pid": None,
            "strict": True,
            "script": parameters.get("script"),
            "runtime_stack": parameters.get("runtime_stack", "python"),
            "settlement_adapter": parameters.get("settlement_adapter") or "script.process_exit",
            "artifacts": list(parameters.get("artifacts") or []),
            "session_ref": parameters.get("session_ref"),
            "secret_ref": parameters.get("secret_ref"),
            "checkpoint_mode": parameters.get("checkpoint_mode", "none"),
            "checkpoint_max_bytes": parameters.get("checkpoint_max_bytes"),
            "parquet_support": True,
            "artifact_root_accessible": True,
            "bindings": parameters["bindings"],
        }
        if parameters.get("strider") is not None:
            expected["strider"] = parameters["strider"]
        actual = {
            "python": sys.executable,
            "python_version": platform.python_version(),
            "strider": version("strider"),
        }
        errors = [key for key in actual if key in expected and actual[key] != expected[key]]
        if not errors:
            module, attr = factory.split(":")
            phase = "factory"
            try:
                target = getattr(importlib.import_module(module), attr)
                runner = target(
                    run_id=run_id,
                    parameters=parameters["parameters"],
                    stop_event=stop_event,
                )
                phase = "capabilities"
                try:
                    actual.update(_observe_script(runner, parameters))
                finally:
                    runner.close()
            except Exception as exc:  # noqa: BLE001 - 跨进程只传阶段和错误类型
                error_code = getattr(exc, "error_code", None)
                if isinstance(error_code, str):
                    errors.append(f"reason:{error_code}")
                    phase = "capabilities"
                errors.append(f"{phase}:{type(exc).__name__}")
            else:
                for k in expected:
                    if expected[k] != actual.get(k):
                        if k == "parquet_support":
                            errors.append("parquet_verifier_unavailable")
                        else:
                            errors.append(k)
        report = {
            "run_id": run_id,
            "pid": os.getpid(),
            "factory": factory,
            "expected": expected,
            "actual": actual,
            "errors": errors,
        }
        print(_MARKER + json.dumps(report), flush=True)
        return

    namespace = f"{name}:{run_id}"
    expected = {
        "python": parameters["python"],
        "python_version": parameters["python_version"],
        "name": name,
        "runtime_run_id": run_id,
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
        "bindings": parameters["bindings"],
    }
    if parameters.get("strider") is not None:
        expected["strider"] = parameters["strider"]
    if "threads" in parameters["parameters"]:
        expected["threads"] = parameters["parameters"]["threads"]

    actual = {
        "python": sys.executable,
        "python_version": platform.python_version(),
        "strider": version("strider"),
    }
    errors = [key for key in actual if key in expected and actual[key] != expected[key]]
    if not errors:
        module, attr = factory.split(":")
        phase = "factory"
        try:
            target = getattr(importlib.import_module(module), attr)
            options = {}
            if parameters.get("cooperative_consumers"):
                binding = getattr(target, "__strider_cooperation_binding__", None)
                if isinstance(binding, dict):
                    actual["cooperation_binding"] = binding
                elif isinstance(binding, str) and binding:
                    plan = getattr(target, "__strider_cooperation_plan__", None)
                    if isinstance(plan, dict):
                        actual["cooperation_binding"] = {"binding_id": binding, **plan}
                    else:
                        errors.append("cooperation_contract")
                else:
                    errors.append("cooperation_contract")
                options["control_run_id"] = "run_" + uuid4().hex
            if parameters.get("recovery_modes"):
                from strider.control import RunContext

                plans = getattr(target, "__strider_recovery_plans__", None)
                by_mode = {p.mode: p for p in plans} if plans else {}
                declared = parameters["recovery_modes"]
                if not all(mode in by_mode for mode in declared):
                    errors.append("recovery_contract")
                else:
                    metas = [_plan_meta(by_mode[mode]) for mode in declared]
                    if any(meta != metas[0] for meta in metas[1:]):
                        errors.append("recovery_contract")
                    else:
                        actual["recovery_plan"] = metas[0]
                        sample = by_mode[declared[0]]
                        options["run_context"] = RunContext(
                            "run_" + uuid4().hex,
                            run_id,
                            sample,
                            previous_control_run_id=run_id,
                            resume_from=0,
                        )
            worker = target(
                run_id=run_id, parameters=parameters["parameters"], stop_event=stop_event, **options
            )
            phase = "capabilities"
            try:
                actual.update(_observe(worker, parameters["bindings"], parameters.get("resource_policy")))
                if "run_context" in options and worker.run_context != options["run_context"]:
                    errors.append("recovery_context")
            finally:
                worker.close()
        except Exception as exc:  # noqa: BLE001 - 跨进程只传阶段和错误类型，不回传连接异常正文
            errors.append(f"{phase}:{type(exc).__name__}")
        else:
            expected["delivery"] = ["transactional"] * len(actual["sink_targets"])
            errors.extend(k for k in expected if expected[k] != actual.get(k))
            if not _isolation_verified(
                parameters.get("resource_policy"),
                actual["sink_targets"],
                actual.get("sink_isolation"),
            ):
                errors.append("sink_isolation")
    report = {
        "run_id": run_id,
        "pid": os.getpid(),
        "factory": factory,
        "expected": expected,
        "actual": actual,
        "errors": errors,
    }
    print(_MARKER + json.dumps(report), flush=True)

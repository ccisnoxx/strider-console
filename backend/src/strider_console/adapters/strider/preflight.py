"""在隔离子进程中用实际 worker_entry 构造但不启动 Worker，验证入口能力与连接绑定。"""

from copy import deepcopy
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
    valid_binding_meta,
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


def _partition_value_matches(cursor, database, table, column, value):
    """锁按原值区分，禁止 MySQL 隐式转换或排序规则合并两个不同锁值。"""
    cursor.execute(
        "SELECT DATA_TYPE, COLUMN_TYPE, CHARACTER_MAXIMUM_LENGTH, COLLATION_NAME "
        "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s AND COLUMN_NAME=%s",
        (database, table, column),
    )
    (kind, definition, width, collation), = cursor.fetchall()
    if type(value) is str:
        return kind in ("char", "varchar") and collation.endswith("_bin") and len(value) <= width
    bits = {"tinyint": 8, "smallint": 16, "mediumint": 24, "int": 32, "bigint": 64}.get(kind)
    if type(value) is not int or not bits:
        return False
    if "unsigned" in definition:
        return 0 <= value < 2 ** bits
    return -(2 ** (bits - 1)) <= value < 2 ** (bits - 1)


def _partition_triggers_clear(cursor, database, table):
    # MySQL 过滤不可见的触发器。仅接受可直接核实的授权，部分撤销下全局授权不足为证。
    cursor.execute(
        """
        SELECT @@GLOBAL.partial_revokes,
               EXISTS(SELECT 1 FROM information_schema.USER_PRIVILEGES
                      WHERE PRIVILEGE_TYPE='TRIGGER' AND BINARY GRANTEE=account),
               EXISTS(SELECT 1 FROM information_schema.SCHEMA_PRIVILEGES
                      WHERE TABLE_SCHEMA=%s AND PRIVILEGE_TYPE='TRIGGER' AND BINARY GRANTEE=account)
               OR EXISTS(SELECT 1 FROM information_schema.TABLE_PRIVILEGES
                         WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s AND PRIVILEGE_TYPE='TRIGGER'
                         AND BINARY GRANTEE=account),
               EXISTS(SELECT 1 FROM information_schema.TRIGGERS
                      WHERE TRIGGER_SCHEMA=%s AND EVENT_OBJECT_TABLE=%s
                      AND EVENT_MANIPULATION IN ('INSERT','UPDATE') AND ACTION_TIMING='BEFORE')
        FROM (SELECT CONCAT(QUOTE(SUBSTRING_INDEX(CURRENT_USER(),'@',1)), '@',
                            QUOTE(SUBSTRING_INDEX(CURRENT_USER(),'@',-1))) AS account
              WHERE LENGTH(CURRENT_USER()) - LENGTH(REPLACE(CURRENT_USER(),'@','')) = 1) AS viewer
        """,
        (database, database, table, database, table),
    )
    rows = cursor.fetchall()
    if len(rows) != 1:
        return False
    partial, global_grant, local_grant, rewrites = rows[0]
    return rewrites == 0 and (local_grant == 1 or (partial == 0 and global_grant == 1))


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
        if "auto_increment" in columns[col][1]:
            return {"mode": lock_mode, "partition_column": col, "unique_constraint": False,
                    "source": "information_schema", "error": "partition_column_generated"}
        if "partition_value" in policy and not _partition_value_matches(
            cursor, database, table, col, policy["partition_value"],
        ):
            return {"mode": lock_mode, "partition_column": col, "unique_constraint": False,
                    "source": "information_schema", "error": "partition_value_mismatch"}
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
        if not _partition_triggers_clear(cursor, database, table):
            return {"mode": lock_mode, "partition_column": col, "unique_constraint": False,
                    "source": "information_schema", "error": "partition_trigger_unverified"}
        return {
            "mode": "partition_mutex",
            "partition_column": col,
            "unique_constraint": True,
            "verified_indexes": sorted(covering),
            **({"surrogate_key": unique_indexes["PRIMARY"][0][0]}
               if "PRIMARY" in unique_indexes and "PRIMARY" not in covering else {}),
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


def observe_sinks(worker):
    from strider.runtime_bindings import describe_mysql_sinks

    from strider_console.adapters.strider import commit_schema

    binding, db = describe_mysql_sinks(worker.context, worker.pipeline)
    if (not valid_targets(binding.targets) or binding.commit_table != commit_schema.COMMITS
            or binding.receipt_table != commit_schema.RECEIPTS or binding.fence_table != commit_schema.FENCES):
        raise TypeError("写入端身份或证据表不匹配")
    return binding.targets, binding.policies, db


def queue_governance(queue):
    from strider_console.services.settlement import valid_queue_governance

    config = queue.governance
    value = {
        "completed_tombstone_ttl_seconds": config.completed_tombstone_ttl_seconds,
        "max_completed_tombstones": config.max_completed_tombstones,
    }
    if not valid_queue_governance(value):
        raise TypeError("需要有效的完成墓碑期限与容量以支持重启核验")
    return value


def memory_runtime(ctx):
    from strider.diagnostics import event_inventory
    from strider.queue import InMemoryLeaseQueue

    # RuntimeContext 会把事件箱绑定到运行视图，按原生库存核对实际后端与运行。
    return (isinstance(ctx.queue, InMemoryLeaseQueue)
            and event_inventory(ctx.event_outbox, runtime_run_id=ctx.run_id).scope.backend == "memory_outbox")


def _observe(worker, bindings_spec: dict, resource_policy: dict | None = None, *, resolved_parameters=None):
    from strider import (
        AirSpider,
        BatchSpider,
        Spider,
        TaskSpider,
    )
    from strider.queue import RedisLeaseQueue

    from strider_console.adapters.strider import commit_schema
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
    # a3 RuntimeContext 将 Redis 事件箱绑定到本次运行，不能按视图的具体类型判断后端。
    events = None
    if task or isinstance(parser, Spider):
        from strider.runtime_bindings import describe_redis

        events = describe_redis(ctx)
    if isinstance(parser, AirSpider) and memory_runtime(ctx):
        kind = "AirSpider"
        queue = outbox = None
    elif (
        isinstance(parser, (Spider, TaskSpider, BatchSpider))
        and isinstance(ctx.queue, RedisLeaseQueue)
        and events is not None
        and redis_alias is not None
    ):
        kind = "Spider"
        if task and parser is worker:
            kind = "BatchSpider" if isinstance(worker, BatchSpider) else "TaskSpider"
        queue, outbox = ctx.queue.queue_id, events.scope.namespace
        client = ctx.queue.get_shared_redis_client()
        ident = read_redis_identity(client)
        spec = bindings_spec[redis_alias]
        observed_redis = {
            "kind": "redis",
            "instance": ident.dataset_id,
            "db": int(client.client_info()["db"]),
        }
        origin = events.scope.sources[0]
        if origin.db != observed_redis["db"] or origin.process_run_id != ident.process_run_id:
            raise TypeError("任务事件与队列所在 Redis 实例不匹配")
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
    targets, pipe_write_policies, db = observe_sinks(worker)
    batch_config = None
    if task:
        from strider.runtime_bindings import describe_batch, standard_not_due_path, verify_task_runner

        from strider_console.adapters.strider.batches import batch_facts
        from strider_console.adapters.strider.commits import ReadConnection
        from strider_console.adapters.strider.tasks import check_task_source, task_facts
        from strider_console.manifest import valid_current_batch
        from strider_console.services.task_facts import fresh_source

        verify_task_runner(worker)
        if parser is not worker:
            raise TypeError("任务运行器与实际 Worker 不匹配")
        source = worker.runner.task_source
        check_task_source(source, worker.runner.dispatch_store, db)
        if kind == "BatchSpider":
            from strider_console.services.snapshots import request_digest

            batch_config = {
                **describe_batch(worker, db),
                "not_due_parameters_digest": (
                    request_digest(resolved_parameters)
                    if resolved_parameters is not None and standard_not_due_path(worker) else None
                ),
            }
            if not valid_current_batch(batch_config):
                raise TypeError("批次运行记录表与同版协调器不匹配")
        elif worker.runner.batch_coordinator is not None:
            raise TypeError("普通任务不能使用批次协调器")

    sink_isolation = {}
    lock_mode = (
        resource_policy.get("sink_lock", "exclusive_table")
        if isinstance(resource_policy, dict)
        else "exclusive_table"
    )
    conn, cursor = db.get_connection()
    try:
        if task:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            cursor.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
        cursor.execute("SELECT DATABASE(), @@server_uuid")
        # a3 默认使用流式 SSCursor，下一条语句前须连同结果结束标志一起读完。
        (database, server), = cursor.fetchall()
        commit_schema.check_commit_schema(cursor)
        for ledger in (commit_schema.RECEIPTS, commit_schema.FENCES, commit_schema.COMMITS):
            cursor.execute(f"SELECT * FROM {ledger} LIMIT 0")
            cursor.fetchall()
        for table in set(targets.values()):
            cursor.execute(f"SELECT 1 FROM {table} LIMIT 0")
            cursor.fetchall()
        if lock_mode in ("partition_mutex", "concurrent_write"):
            for sink_id, table in sorted(targets.items()):
                sink_isolation[sink_id] = probe_mysql_sink_isolation(
                    cursor,
                    database,
                    table,
                    policy=resource_policy,
                    pipeline_write_policy=pipe_write_policies.get(sink_id),
                )
        if task:
            reader = ReadConnection(conn)
            facts = (
                batch_facts(reader, batch_config, ctx.run_id)
                if batch_config else task_facts(reader, source.task_table, ctx.run_id)
            )
            if not fresh_source(kind, facts):
                raise TypeError("任务库存、运行收据、开批或派发状态未通过预检")
    finally:
        try:
            if task:
                conn.rollback()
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
        **({"queue_governance": queue_governance(ctx.queue)} if queue else {}),
        "seeded": stats.seeded_count,
        "enqueued": stats.enqueue_attempted,
        "events": sum((events if events is not None else ctx.event_outbox.stats()).values()),
        "pipeline": worker.pipeline.pipeline_id,
        "sink_targets": targets,
        **({"sink_isolation": sink_isolation} if sink_isolation else {}),
        "delivery": ["transactional"] * len(targets),
        **({"redis_process_ids": redis_process_ids} if redis_process_ids else {}),
        **({"redis_generations": redis_generations} if redis_generations else {}),
        "bindings": {
            **bindings,
            mysql_alias: {"kind": "mysql", "instance": server, "db": database},
        },
    }


def _cooperation_binding(target):
    binding = getattr(target, "__strider_cooperation_binding__", None)
    if isinstance(binding, str):
        plan = getattr(target, "__strider_cooperation_plan__", None)
        if not isinstance(plan, dict) or "binding_id" in plan:
            return None
        binding = {"binding_id": binding, **plan}
    return binding if valid_binding_meta(binding) else None


def _recovery_plans(target, modes):
    from strider.control import RecoveryPlan

    # Worker 对每种请求模式只接受一份原生计划，不能用字典覆盖重名声明。
    plans = getattr(target, "__strider_recovery_plans__", ())
    declared = [p for p in plans if isinstance(p, RecoveryPlan) and p.mode in modes]
    if len(declared) != len(modes) or {p.mode for p in declared} != set(modes):
        return None
    bindings = [{k: v for k, v in p.to_dict().items() if k != "mode"} for p in declared]
    if not all(valid_binding_meta(meta) and meta == bindings[0] for meta in bindings):
        return None
    return bindings[0], next(p for p in declared if p.mode == modes[0])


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
    from strider.control.worker_entry import load_target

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
            phase = "factory"
            try:
                target = load_target(factory)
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
        phase = "factory"
        try:
            target = load_target(factory)
            options = {}
            if parameters.get("cooperative_consumers"):
                binding = _cooperation_binding(target)
                if binding is None:
                    errors.append("cooperation_contract")
                else:
                    actual["cooperation_binding"] = binding
                options["control_run_id"] = "run_" + uuid4().hex
            if parameters.get("recovery_modes"):
                from strider.control import RunContext

                plans = _recovery_plans(target, parameters["recovery_modes"])
                if plans is None:
                    errors.append("recovery_contract")
                else:
                    actual["recovery_plan"], sample = plans
                    options["run_context"] = RunContext(
                        "run_" + uuid4().hex, run_id, sample, previous_control_run_id=run_id
                    )
            # 工厂可能消耗参数。留存解析后的原值供批次钩子路径核对。
            worker = target(
                run_id=run_id, parameters=deepcopy(parameters["parameters"]), stop_event=stop_event, **options
            )
            phase = "capabilities"
            try:
                actual.update(_observe(
                    worker, parameters["bindings"], parameters.get("resource_policy"),
                    resolved_parameters=parameters["parameters"],
                ))
                if "run_context" in options and worker.run_context != options["run_context"]:
                    errors.append("recovery_context")
            finally:
                from strider.runtime_bindings import close_unstarted_worker

                close_unstarted_worker(worker)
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

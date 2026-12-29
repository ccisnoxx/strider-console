"""在 a4 原生执行、恢复绑定及投种之前，检查本次工厂实际构造的写入端。"""

import json
import os
from copy import deepcopy
from functools import wraps

from strider_console.services.run_directives import (
    assert_required_directives,
    expected_directive_kind,
    parse_and_verify_directives,
    run_directive_redis_key,
    sink_digest,
)


def launch_directives(resolver, run_id, kwargs):
    if callable(resolver):
        data = resolver(run_id, kwargs.get("target"))
    elif expected_directive_kind(run_id) in ("sinks", "dry_sinks"):
        # 独立本地 Supervisor 没有 Node Agent，复用同一份受信 bootstrap 控制库配置。
        from strider.control.worker_entry import connect_worker_store

        config = kwargs["bootstrap_envelope"]["store_config"]
        store, client = connect_worker_store(config)
        if store is None:
            raise RuntimeError("directive_store_unavailable")
        try:
            record = store.get(run_id)
            raw = client.get(run_directive_redis_key(config["namespace"], run_id))
            data = parse_and_verify_directives(raw, expected_digest=record.request_digest)
        finally:
            client.close()
    else:
        data = None
    assert_required_directives(run_id, data)
    return data


def guarded_environment(kwargs, directives):
    if not directives or "sink_digest" not in directives:
        return {}
    target = kwargs["target"]
    kwargs["target"] = "strider_console.adapters.strider.sink_guard:build"
    return {
        "CONSOLE_SINK_FACTORY": target,
        "CONSOLE_SINK_DIGEST": directives["sink_digest"],
        "CONSOLE_SINK_POLICY": directives.get("write_policy", ""),
        "CONSOLE_PARTITION": json.dumps(directives.get("partition")),
        "CONSOLE_VERIFY_RESOURCES": "1" if directives.get("verify_resources") else "0",
        "CONSOLE_RETAIN_OUTPUT_PROOF": "0" if directives.get("retain_output_proof") is False else "1",
    }


def actual_resources(worker, db):
    from strider import AirSpider, BatchSpider, Spider, TaskSpider
    from strider.runtime_bindings import describe_batch, describe_redis, verify_task_runner

    from strider_console.adapters.strider.preflight import memory_runtime, queue_governance
    from strider_console.adapters.strider.redis_identity import read_redis_identity
    from strider_console.adapters.strider.tasks import check_task_source
    from strider_console.services.resources import redis_key

    ctx = worker.context
    if not isinstance(worker, (TaskSpider, BatchSpider)):
        ((_, parser),) = worker.registry.shared_parsers()
        if isinstance(parser, AirSpider) and memory_runtime(ctx):
            return {"kind": "AirSpider"}
        if not isinstance(parser, Spider):
            raise ValueError("worker_kind_mismatch")
    events = describe_redis(ctx)
    client = ctx.queue.get_shared_redis_client()
    identity = read_redis_identity(client)
    origin, = events.scope.sources
    number = int(client.client_info()["db"])
    if origin.db != number or origin.process_run_id != identity.process_run_id:
        raise ValueError("worker_outbox_binding_mismatch")
    keys = [redis_key(identity.dataset_id, number, space, ctx.queue.queue_id, generation=identity.generation)
            for space in ("queue", "outbox")]
    result = {"redis": sorted(keys), "governance": queue_governance(ctx.queue)}
    if isinstance(worker, (TaskSpider, BatchSpider)):
        verify_task_runner(worker)
        runner = worker.runner
        check_task_source(runner.task_source, runner.dispatch_store, db)
        result["task_table"] = runner.task_source.task_table
        if isinstance(worker, BatchSpider):
            result.update(kind="BatchSpider", batch=describe_batch(worker, db))
        elif runner.batch_coordinator is not None:
            raise ValueError("worker_batch_binding_mismatch")
        else:
            result["kind"] = "TaskSpider"
    else:
        result["kind"] = "Spider"
    return result


def verify_worker(worker, run_id, parameters, expected, policy, *, verify_resources=False, partition=None,
                  retain_proof=True):
    from strider.pipelines.receipt import MysqlWriteConstraint
    from strider.runtime_bindings import bind_mysql_writes, bind_output_routes

    from strider_console.adapters.strider.preflight import observe_sinks, probe_mysql_sink_isolation

    targets, policies, db = observe_sinks(worker)
    if worker.context.run_id != run_id or (policy and set(policies.values()) != {policy}):
        raise ValueError("worker_sink_binding_mismatch")
    constraints = {}
    conn, cursor = db.get_connection()
    try:
        cursor.execute("SELECT DATABASE(), @@server_uuid")
        (database, server), = cursor.fetchall()
        if partition or policy:
            lock = ({"sink_lock": "partition_mutex", **partition} if partition
                    else {"sink_lock": "concurrent_write", "write_policy": policy})
            for sink, table in targets.items():
                evidence = probe_mysql_sink_isolation(
                    cursor, database, table, policy=lock, pipeline_write_policy=policies[sink],
                )
                if not evidence.get("unique_constraint" if partition else "idempotent"):
                    if evidence.get("error") == "partition_trigger_unverified":
                        raise ValueError("worker_sink_isolation_mismatch: partition_trigger_unverified")
                    raise ValueError("worker_sink_isolation_mismatch")
                constraints[sink] = MysqlWriteConstraint(
                    table, write_policy=policy, surrogate_key=evidence.get("surrogate_key"), **(partition or {}),
                )
    finally:
        db.close_connection(conn, cursor)
    binding = actual_resources(worker, db) if verify_resources else None
    if binding and binding["kind"] == "Spider" and not retain_proof:
        binding["retain_output_proof"] = False
    if sink_digest(run_id, parameters, server, database, targets, policy, binding, partition) != expected:
        raise ValueError("worker_sink_binding_mismatch")
    if binding and binding["kind"] == "Spider":
        bind_output_routes(worker.context.queue, binding["redis"], retain_proof=retain_proof)
    if constraints:
        bind_mysql_writes(worker.context, constraints)


def checked_factory(factory, expected, policy, *, verify_resources=False, partition=None, retain_proof=True):
    @wraps(factory)
    def build(**kwargs):
        parameters = deepcopy(kwargs["parameters"])
        worker = factory(**kwargs)
        try:
            verify_worker(worker, kwargs["run_id"], parameters, expected, policy,
                          verify_resources=verify_resources, partition=partition, retain_proof=retain_proof)
        except Exception:
            from strider.runtime_bindings import close_unstarted_worker

            close_unstarted_worker(worker)
            raise
        return worker

    return build


def __getattr__(name):
    # a4 在调用工厂前读取其协作、恢复声明。保留原工厂属性，且只在 Worker 进程加载。
    if name != "build":
        raise AttributeError(name)
    from strider.control.worker_entry import load_target

    return checked_factory(
        load_target(os.environ["CONSOLE_SINK_FACTORY"]),
        os.environ["CONSOLE_SINK_DIGEST"],
        os.environ["CONSOLE_SINK_POLICY"] or None,
        partition=json.loads(os.environ.get("CONSOLE_PARTITION", "null")),
        verify_resources=os.environ.get("CONSOLE_VERIFY_RESOURCES") == "1",
        retain_proof=os.environ.get("CONSOLE_RETAIN_OUTPUT_PROOF") != "0",
    )

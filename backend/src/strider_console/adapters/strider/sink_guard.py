"""在 a4 原生执行、恢复绑定及投种之前，检查本次工厂实际构造的写入端。"""

import os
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
        from strider.control.worker_entry import _connect_worker_store

        config = kwargs["bootstrap_envelope"]["store_config"]
        store, client = _connect_worker_store(config)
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
    }


def verify_worker(worker, run_id, parameters, expected, policy):
    from strider_console.adapters.strider.preflight import observe_sinks

    targets, policies, db = observe_sinks(worker)
    if worker.context.run_id != run_id or (policy and set(policies.values()) != {policy}):
        raise ValueError("worker_sink_binding_mismatch")
    conn, cursor = db.get_connection()
    try:
        cursor.execute("SELECT DATABASE(), @@server_uuid")
        (database, server), = cursor.fetchall()
    finally:
        db.close_connection(conn, cursor)
    if sink_digest(run_id, parameters, server, database, targets, policy) != expected:
        raise ValueError("worker_sink_binding_mismatch")


def checked_factory(factory, expected, policy):
    @wraps(factory)
    def build(**kwargs):
        worker = factory(**kwargs)
        try:
            verify_worker(worker, kwargs["run_id"], kwargs["parameters"], expected, policy)
        except Exception:
            worker.close()
            raise
        return worker

    return build


def __getattr__(name):
    # a4 在调用工厂前读取其协作、恢复声明。保留原工厂属性，且只在 Worker 进程加载。
    if name != "build":
        raise AttributeError(name)
    from strider.control.worker_entry import _load_target

    return checked_factory(
        _load_target(os.environ["CONSOLE_SINK_FACTORY"]),
        os.environ["CONSOLE_SINK_DIGEST"],
        os.environ["CONSOLE_SINK_POLICY"] or None,
    )

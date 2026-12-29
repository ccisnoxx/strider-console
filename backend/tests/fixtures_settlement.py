"""手工拼装的运行也要带上当时冻结的事务适配器。"""

from strider_console.services.settlement import default_adapter_for, settlement_config_digest


def observed_governance(*entries):
    from strider.queue import QueueGovernanceConfig

    defaults = QueueGovernanceConfig()
    return {entry: {"completed_tombstone_ttl_seconds": defaults.completed_tombstone_ttl_seconds,
                    "max_completed_tombstones": defaults.max_completed_tombstones} for entry in entries}


def freeze_transaction(snapshot, version="2"):
    kind = snapshot.setdefault("spider_kind", "Spider")
    dep = snapshot["deployment"]
    if version == "2" and kind in ("Spider", "TaskSpider", "BatchSpider"):
        dep.setdefault("queue_governance", observed_governance("entry")["entry"])
    snapshot["settlement"] = {
        "adapter_id": default_adapter_for(kind).adapter_id,
        "version": version,
        "config_digest": settlement_config_digest(
            spider_kind=kind, sink_targets=dep["sink_targets"],
            task_table=dep.get("task_table") if kind == "TaskSpider" else None,
            batch=dep.get("batch") if kind == "BatchSpider" else None,
            acceptance_rules=snapshot.get("acceptance_rules"),
        ),
    }
    return snapshot


def single_route(pipe, receipt_store):
    """只测隔离索引或 Redis 身份的夹具也要暴露 a4 的实际收据绑定。"""
    from types import SimpleNamespace

    from strider.pipelines.receipt import IdempotentPipelineWrapper
    from strider.pipelines.sink_router import resolve_pipeline_id

    pid = resolve_pipeline_id(pipe)
    target = SimpleNamespace(
        pid=pid, guarantee="transactional",
        pipe=IdempotentPipelineWrapper(pipe, receipt_store, pipeline_name=pid),
    )
    return SimpleNamespace(
        _default_slots=[[target]], _named_route_slots={}, _static_ids={pid},
        _allow_legacy_item_pipelines=False,
    )


def redis_only_inventory(endpoint, snapshot, *, admission=True):
    """仅在没有业务 MySQL 的小型分层夹具中，将原生只读结果配对给既有 SQL 样本。"""
    from redis import Redis
    from strider.diagnostics import InventoryUnavailable
    from strider.exact_view import ReadBudget, exact_view
    from strider.queue import RedisLeaseQueue
    from strider_console.adapters.strider.evidence import _inventory

    inv, gaps = _inventory(endpoint, snapshot, admission=admission)
    if not admission or inv is None:
        return inv, gaps
    run = snapshot["runtime_run_id"]
    with Redis(**endpoint, decode_responses=True) as client:
        queue = RedisLeaseQueue(snapshot["entry"] + ":" + run, redis_client=client)
        try:
            with exact_view(run, queue=queue) as view:
                assert view.total <= 500
                cursor, budget = None, ReadBudget()
                keys = {"pending_keys": [], "completed_keys": []}
                while True:
                    page = view.read(cursor, budget=budget)
                    assert not page.reason
                    if page.complete:
                        assert page.seal
                        break
                    for row in page.rows:
                        key = "completed_keys" if row["kind"] == "completed" else "pending_keys"
                        keys[key].append(row["request_id"])
                    cursor = page.cursor
        except InventoryUnavailable:
            return None, ["queue_unavailable"]
    inv["queue"].update(keys)
    return inv, gaps


def redis_only_facts(route, snapshot, check):
    inventory, gaps = redis_only_inventory(route["business"]["redis"], snapshot)
    return {"inventory": inventory, "gaps": gaps, "check": check}

"""日常库存只传递计数和身份。准入使用原始事实，不能用此投影证明请求覆盖。"""

import sqlalchemy as sa

from strider_console.models import run_event, run_operation

_QUEUE = (
    "ready", "processing", "delayed", "completed", "dead", "uncertain", "staged",
    "pending_acks", "pending_root_acks", "failure_receipts", "prior_failures", "tombstone_evictions", "cooperative_acks",
)
_OUTBOX = ("pending", "leased", "succeeded", "dead")
_DISPATCH = ("active", "unsettled", "pending_nodes")
_SETTLEMENT = ("done", "succeeded", "failed")


def ordered_executions(rows):
    # MySQL filesort 会连同 JSON_EXTRACT 的原列一起排序。只对已投影的执行行排序。
    by_slot = sorted(rows, key=lambda row: (row.slot, row.id))
    return sorted(by_slot, key=lambda row: row.role, reverse=True)


def _counts(raw, fields):
    if not isinstance(raw, dict):
        return None
    return {
        key: raw[key] for key in fields
        if type(raw.get(key)) is int and raw[key] >= 0
    }


def _scalars(raw, fields):
    return {
        key: raw[key] for key in fields
        if key in raw and (raw[key] is None or type(raw[key]) in (str, int, bool))
    }


def inventory_summary(raw):
    if not isinstance(raw, dict):
        return None
    result = {}
    for key, fields in (("queue", _QUEUE), ("outbox", _OUTBOX), ("task_dispatch", _DISPATCH)):
        if key in raw:
            result[key] = _counts(raw[key], fields)
    if raw.get("before_first_claim") is True:
        result["before_first_claim"] = True
    if raw.get("task_dispatch") == "NOT_APPLICABLE":
        result["task_dispatch"] = "NOT_APPLICABLE"
    if isinstance(raw.get("identity"), dict):
        result["identity"] = _scalars(
            raw["identity"], ("dataset_id", "generation", "process_run_id", "restarted")
        )
    return result


def summarize(payload):
    """只投影库存相关字段，保留同一事件的裁决、缺口和交付修订等其他证据。"""
    if not isinstance(payload, dict):
        return payload
    result = payload.copy()
    if "inventory" in payload:
        result["inventory"] = inventory_summary(payload["inventory"])
    manual = payload.get("evidence_summary")
    if isinstance(manual, dict) and "inventory" in manual:
        result["evidence_summary"] = {**manual, "inventory": inventory_summary(manual["inventory"])}
    task = payload.get("task_monitor")
    if isinstance(task, dict):
        view = _scalars(task, ("stock_missing", "missing", "confirmed"))
        if "stock" in task:
            view["stock"] = _counts(task["stock"], (*_SETTLEMENT, "total", "todo", "doing"))
        for key in ("settlement", "retained"):
            if key in task:
                view[key] = _counts(task[key], _SETTLEMENT)
        result["task_monitor"] = view
    batch = payload.get("batch_monitor")
    if isinstance(batch, dict):
        view = _scalars(batch, (
            "coordinator", "batch_name", "origin", "batch_id", "batch_epoch",
            "closed_by", "missing", "confirmed",
        ))
        for key in ("settlement", "retained"):
            if key in batch:
                view[key] = _counts(batch[key], (*_SETTLEMENT, "total"))
        result["batch_monitor"] = view
    return result


class _SummaryJSON(sa.TypeDecorator):
    """仅用于下面的只读投影，不改变表列或原始历史记录。"""

    impl = sa.JSON
    cache_ok = True

    def process_result_value(self, value, dialect):
        return summarize(value)


def _without_legacy_keys(column):
    # 旧版已写入的两个大数组在数据库侧去除，其余字段按新写入的同一规则投影。
    paths = [
        f"{base}.inventory.queue.{key}"
        for base in ("$", "$.evidence_summary")
        for key in ("pending_keys", "completed_keys")
    ]
    return sa.func.json_remove(column, *paths, type_=_SummaryJSON()).label(column.name)


def _ordered_projection(column):
    # MySQL 排序时即使只返回 JSON_REMOVE 的结果，也可能复制整份旧 JSON。
    # 排序查询只引用外表主键，在同一条语句中按主键取投影，保留原游标顺序。
    table = column.table
    source = table.alias("evidence_body")
    return (
        sa.select(_without_legacy_keys(source.c[column.name]))
        .where(source.c.id == table.c.id)
        .correlate(table)
        .scalar_subquery()
        .label(column.name)
    )


event_payload = _ordered_projection(run_event.c.payload)
events = sa.select(*(event_payload if c.name == "payload" else c for c in run_event.c))
operation_history = sa.select(*(
    _ordered_projection(c) if c.name == "response" else c for c in run_operation.c
))
# 幂等回读需要在外层锁定行上同时读取响应。关联子查询不会继承外层的共享锁。
operations = sa.select(*(
    _without_legacy_keys(c) if c.name == "response" else c for c in run_operation.c
))

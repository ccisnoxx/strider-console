def _count(value, field):
    if type(value) is not int or value < 0:
        raise ValueError(f"库存计数缺失或无效 {field}")
    return value


def queue_inventory(queue):
    """只读物理索引。 ACK 待处理记录和全组历史 ACK 是两份不同的证据。"""
    client = getattr(queue, "_redis", None)
    if client is None:
        raise ValueError("缺少队列库存连接")
    # 同一队列内的领取、重排不能穿插在各索引读数之间。
    pipe = client.pipeline(transaction=True)
    fields = ("ready", "delayed", "processing", "completed", "dead", "uncertain")
    for name in fields:
        pipe.zcard(_index(queue, name))
    pipe.hlen(_index(queue, "staged"))
    pipe.hlen(_index(queue, "acknowledged_epochs"))
    pipe.hlen(_index(queue, "delivery_receipts"))
    names = (*fields, "staged", "pending_acks", "failure_receipts")
    return {k: _count(v, k) for k, v in zip(names, pipe.execute(), strict=True)}


def _index(queue, name):
    key = getattr(queue, f"key_{name}", None)
    if not key:
        raise ValueError(f"缺少队列库存索引 {name}")
    return key


def event_inventory(box):
    stats = getattr(box, "stats", None)
    counts = stats() if callable(stats) else None
    if not isinstance(counts, dict):
        raise ValueError("缺少事件库存")
    return {k: _count(counts.get(k), k) for k in ("pending", "leased", "succeeded", "dead")}


def command_inventory(queue):
    return {"dead": _count(getattr(queue.stats(), "dead", None), "dead")}

"""样本只向已绑定的 stdout 发送固定字段。交付回执仍由 Strider 独立保存。"""

import os
import threading
import time
from contextlib import contextmanager

from redis.exceptions import RedisError
from strider.queue import QueueConnectionError


def emit(message):
    try:
        os.write(1, (message + "\n").encode("ascii", "replace"))
    except OSError:
        # 观测故障不改变业务。后续样本或结束帧的时间槽揭示缺失。
        return


def _sample(executor, sequence):
    stats = executor.stats()
    sinks = executor.context.sink_health()
    events = executor.context.event_outbox.stats()
    queue = stats.queue
    # 仅传固定的计数，不把 Sink 地址、错误文本或任意事件内容带出进程。
    counts = (
        stats.succeeded,
        stats.failed,
        queue.ready,
        queue.processing,
        queue.delayed,
        queue.dead,
        queue.uncertain,
        stats.alive_workers,
        stats.idle_workers,
        stats.stale,
        stats.uncertain,
        len(sinks),
        sum(s["state"] != "closed" for s in sinks),
        sum(s["queue_depth"] for s in sinks),
        sum(s["total_failed"] for s in sinks),
        events["pending"],
        events["leased"],
        events["succeeded"],
        events["dead"],
    )
    return f"catalog.metric {sequence} " + " ".join(map(str, counts))


@contextmanager
def reporting(executor):
    try:
        interval = float(os.environ.get("CATALOG_SAMPLE_SECONDS", "10"))
        if not 0.1 <= interval <= 3600:
            raise ValueError
    except ValueError:
        emit("catalog.metrics.unavailable")
        yield
        return
    stop = threading.Event()
    start = time.monotonic()

    def due():
        return 1 + int((time.monotonic() - start) / interval)

    def report():
        while not stop.is_set():
            seq = due()
            try:
                message = _sample(executor, seq)
            except (QueueConnectionError, RedisError, ValueError):
                message = f"catalog.metric {seq} unavailable"
            # 跨槽才取得的快照不能补写到旧时段；下一帧或结束帧会标出缺口。
            if due() == seq and not stop.is_set():
                emit(message)
            if stop.wait(max(0, start + seq * interval - time.monotonic())):
                break

    emit("catalog.metrics.start")
    thread = threading.Thread(target=report, name="catalog-metrics", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=0.2)
        emit(f"catalog.metrics.end {due()}")

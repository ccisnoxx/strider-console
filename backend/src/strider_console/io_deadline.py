"""线程级总 I/O 操作截止时间上下文，供派发器与控制/结算适配层共享（零业务依赖）。"""

from __future__ import annotations

import threading
import time
from contextlib import contextmanager

_IO_DEADLINE = threading.local()


class IoDeadlineExceeded(TimeoutError):
    """单次派发/核对操作耗尽总 I/O 截止时间，触发安全中断与路由退避，绝不释放未知占用。"""


@contextmanager
def operation_deadline(timeout_sec: float | None, *, clock=time.monotonic):
    """为当前线程上的完整 I/O 操作（bind + observe/stop + settlement）绑定总截止时间。"""
    if timeout_sec is None or timeout_sec <= 0.0:
        yield
        return
    prev = getattr(_IO_DEADLINE, "current", None)
    new_deadline = clock() + float(timeout_sec)
    if prev is not None and prev[1] is clock:
        effective_deadline = min(prev[0], new_deadline)
    else:
        effective_deadline = new_deadline
    _IO_DEADLINE.current = (effective_deadline, clock)
    try:
        yield
    finally:
        if prev is None:
            try:
                delattr(_IO_DEADLINE, "current")
            except AttributeError:
                pass
        else:
            _IO_DEADLINE.current = prev


def remaining_io_timeout(default: float, *, minimum: float = 0.05) -> float:
    """按当前线程总 deadline 计算剩余单次 I/O 超时秒数；已超期则抛出 IoDeadlineExceeded。"""
    current = getattr(_IO_DEADLINE, "current", None)
    if current is None:
        return float(default)
    deadline, clock = current
    rem = deadline - clock()
    if rem <= 0.0:
        raise IoDeadlineExceeded("io_deadline_exceeded")
    return max(minimum, min(float(default), rem))

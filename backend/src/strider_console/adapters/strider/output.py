"""仅由本地 Supervisor 加载。管道排空不等待磁盘、Web 客户端或遥测处理。"""

import logging
import os
import re
import time
from contextlib import ExitStack
from importlib.metadata import version
from queue import Full, Queue
from threading import Event, Lock, Thread

from strider.control import LocalProcessExecutionBackend

from strider_console.manifest import OUTPUT_VERSIONS
from strider_console.services.logs import Journal, directory

LOG = logging.getLogger(__name__)
MAX_LINE = 8192
METRIC_FIELDS = (
    "succeeded",
    "failed",
    "ready",
    "processing",
    "delayed",
    "dead",
    "queue_uncertain",
    "alive_workers",
    "idle_workers",
    "stale",
    "uncertain",
    "sinks",
    "sink_circuits",
    "sink_pending",
    "sink_failed",
    "events_pending",
    "events_leased",
    "events_succeeded",
    "events_dead",
)
# ST-103 早期样本只上报前三项，不为它补造其余库存。
METRIC = re.compile(
    r"catalog\.metric ([0-9]{1,12}) (?:unavailable|([0-9]{1,18}(?: [0-9]{1,18}){2,18}))"
)
CATALOG = re.compile(r"catalog\.(?:started|finished|ready|product P(?:0[1-9]|10))")
FAILURE = re.compile(
    r"Worker fatal error for run_id=run_[0-9a-f]{32}: "
    r"(ImportError|ModuleNotFoundError|AttributeError|ValueError|RuntimeError|TypeError):"
)


def _safe_log(text):
    # G1 只投影认识的日志格式。任意正文、跨行凭据与异常参数不能靠替换少数字段来脱敏。
    if CATALOG.fullmatch(text):
        return text
    if failure := FAILURE.search(text):
        return "Worker fatal error: " + failure[1]
    if "Worker fatal error for run_id=" in text:
        return "Worker fatal error"
    if "Worker SpiderRuntimeError for run_id=" in text:
        return "Worker SpiderRuntimeError"
    if "Distributed queue backend (RedisLeaseQueue) initialized without field_encryptor" in text:
        return "RedisLeaseQueue: field encryption disabled"
    if match := re.search(r"\|\s*(DEBUG|INFO|WARNING|ERROR|CRITICAL)\s*\|", text):
        return match[1] + " [redacted]"
    return "[redacted]"


class Capture:
    def __init__(self, journal, capacity):
        self.journal = journal
        self.queue = Queue(maxsize=capacity)
        self.done = Event()
        self.sequence = 0
        self.metrics_active = False

    def drain(self, channel, pipe):
        # 限制未换行的长度。只在整条边界丢弃，不能把被截断的凭据后缀当成新日志。
        dropped = 0
        metrics_lost = False
        try:
            with pipe:
                while line := pipe.readline(MAX_LINE + 1):
                    if len(line) > MAX_LINE:
                        while line and not line.endswith(b"\n"):
                            line = pipe.readline(MAX_LINE + 1)
                        line = b""
                    try:
                        self.queue.put_nowait((channel, line, dropped, metrics_lost, time.time()))
                        dropped = 0
                        metrics_lost = False
                    except Full:
                        dropped += 1
                        if channel == "stdout" and line.startswith(b"catalog.metric"):
                            metrics_lost = True
        finally:
            # EOF 后才允许等待队列空位，此时已经没有子进程向这条管道写入。
            while not self.done.is_set():
                try:
                    self.queue.put((channel, None, dropped, metrics_lost, time.time()), timeout=0.2)
                    break
                except Full:
                    continue

    def record(self, channel, line, observed):
        base = {"stream": channel, "at": observed}
        if not line:
            self.journal.emit({**base, "type": "gap", "reason": "line_too_long"})
            return
        text = line.rstrip(b"\r\n").decode("utf-8", "replace")
        if channel == "stdout":
            if text == "catalog.metrics.start":
                self.metrics_active = True
                return
            if text == "catalog.metrics.unavailable":
                self.journal.emit({**base, "type": "gap", "reason": "metrics_unavailable"})
                return
            sample = METRIC.fullmatch(text)
            ended = re.fullmatch(r"catalog\.metrics\.end ([0-9]{1,12})", text)
            if sample or ended:
                current = int((sample or ended)[1])
                missing = current - self.sequence - int(bool(sample))
                if missing > 0:
                    self.journal.emit(
                        {
                            **base,
                            "type": "gap",
                            "reason": "metrics_missing",
                            "count": missing,
                        }
                    )
                if ended:
                    self.metrics_active = False
                elif current > self.sequence:
                    self.metrics_active = True
                    self.sequence = current
                    values = (sample[2] or "").split()
                    if len(values) not in (3, len(METRIC_FIELDS)):
                        self.journal.emit(
                            {
                                **base,
                                "type": "gap",
                                "reason": "metrics_unavailable",
                                "sample": current,
                            }
                        )
                        return
                    counts = dict(zip(METRIC_FIELDS, map(int, values)))
                    total = counts["succeeded"] + counts["failed"]
                    self.journal.emit(
                        {
                            **base,
                            "type": "metric",
                            "sample": current,
                            **counts,
                            "success_ratio": counts["succeeded"] / total if total else None,
                        }
                    )
                return
        self.journal.emit({**base, "type": "log", "message": _safe_log(text)})

    def persist(self):
        with self.journal.writing():
            active = 2
            while active:
                channel, line, dropped, metrics_lost, observed = self.queue.get()
                if dropped:
                    self.journal.emit(
                        {
                            "type": "gap",
                            "reason": "backpressure",
                            "count": dropped,
                            "metrics_lost": metrics_lost,
                            "stream": channel,
                            "at": observed,
                        }
                    )
                if line is None:
                    active -= 1
                else:
                    self.record(channel, line, observed)
            if self.metrics_active:
                self.journal.emit({"type": "gap", "reason": "metrics_interrupted"})
            self.journal.emit({"type": "end"})


class LoggingBackend(LocalProcessExecutionBackend):
    """使用 ST-103 的本地后端。每次 spawn 独立建管道，不替换进程全局标准流。"""

    def __init__(
        self,
        root,
        *,
        segment_bytes=1048576,
        keep=5,
        capacity=256,
        python_executable=None,
    ):
        super().__init__(python_executable=python_executable)
        if version("strider") not in OUTPUT_VERSIONS:
            raise RuntimeError("实例输出绑定需要已验证的 ST-103 或 ST-201 候选")
        if segment_bytes < 512 or keep < 1 or capacity < 1:
            raise ValueError("日志分段、保留数或队列容量无效")
        self.root = root
        self.segment_bytes = segment_bytes
        self.keep = keep
        self.capacity = capacity
        self._lock = Lock()
        self._writers = set()

    def _persist(self, capture):
        try:
            capture.persist()
        except OSError as exc:
            LOG.error("实例日志存储不可用：%s", type(exc).__name__)
        finally:
            capture.done.set()
            with self._lock:
                self._writers.remove(capture)

    def spawn(self, *, run_id, owner_epoch, **kwargs):
        path = directory(self.root, run_id, owner_epoch)
        capture = Capture(Journal(path, self.segment_bytes, self.keep), self.capacity)
        with ExitStack() as handles:
            sinks = {}
            for channel in ("stdout", "stderr"):
                read_fd, write_fd = os.pipe()
                sinks[channel] = handles.enter_context(os.fdopen(write_fd, "wb", buffering=0))
                pipe = os.fdopen(read_fd, "rb")
                Thread(target=capture.drain, args=(channel, pipe), daemon=True).start()
            capture.thread = Thread(target=self._persist, args=(capture,), daemon=True)
            with self._lock:
                capture.thread.start()
                self._writers.add(capture)

            def output(rid, epoch, channel):
                if (rid, epoch) != (run_id, owner_epoch):
                    raise ValueError("实例身份不匹配")
                return sinks[channel]

            backend = LocalProcessExecutionBackend(
                python_executable=self.python_executable, output_factory=output
            )
            return backend.spawn(run_id=run_id, owner_epoch=owner_epoch, **kwargs)

    def flush(self, timeout=3):
        """停止 Supervisor 后等待日志落盘。不得用此结果推断 Worker 已退出。"""
        deadline = time.monotonic() + timeout
        with self._lock:
            pending = list(self._writers)
        for capture in pending:
            capture.thread.join(max(0, deadline - time.monotonic()))
        return not any(c.thread.is_alive() for c in pending)

"""仅由本地 Supervisor 加载。管道排空不等待磁盘、Web 客户端或遥测处理。"""

import json
import logging
import os
import re
import subprocess
import time
from contextlib import ExitStack
from queue import Full, Queue
from threading import Event, Lock, Thread

from strider.control import DockerExecutionBackend, LocalProcessExecutionBackend

from strider_console.services.logs import Journal, directory

LOG = logging.getLogger(__name__)
MAX_LINE = 8192
STRUCTURED_EVENT_PREFIX = "strider.event "
STRUCTURED_METRIC_PREFIX = "strider.metric.json "
SAFE_KEY_RE = re.compile(r"[a-zA-Z][a-zA-Z0-9_.-]{0,47}")
SENSITIVE_KEY_RE = re.compile(
    r"(?:pass|pwd|secret|token|key|auth|cookie|cred|dsn|uri|url|bearer|private|cert|signature)",
    re.IGNORECASE,
)
SECRET_VALUE_RE = re.compile(
    r"(?:[a-zA-Z][a-zA-Z0-9+.-]*://\S+|Bearer\s+\S+|eyJ[A-Za-z0-9_-]{10,})",
    re.IGNORECASE,
)
LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})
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
METRIC = re.compile(
    r"strider\.metric ([0-9]{1,12}) (?:unavailable|([0-9]{1,18}(?: [0-9]{1,18}){2,18}))"
)
FAILURE = re.compile(
    r"Worker fatal error for run_id=run_[0-9a-f]{32}: "
    r"(ImportError|ModuleNotFoundError|AttributeError|ValueError|RuntimeError|TypeError):"
)


def _redact_text(text: str, *, max_len: int = 256) -> str:
    cleaned = SECRET_VALUE_RE.sub("[redacted]", text.strip())
    if len(cleaned) > max_len:
        return cleaned[: max_len - 1] + "…"
    return cleaned


def _safe_fields(raw) -> dict:
    if not isinstance(raw, dict):
        return {}
    safe = {}
    for k, v in raw.items():
        if len(safe) >= 16:
            break
        if not isinstance(k, str) or not SAFE_KEY_RE.fullmatch(k) or SENSITIVE_KEY_RE.search(k):
            continue
        if type(v) in (int, float, bool):
            safe[k] = v
        elif isinstance(v, str) and v.isprintable():
            safe[k] = _redact_text(v, max_len=64)
    return safe


def _parse_structured_event(text: str) -> dict | None:
    if not text.startswith(STRUCTURED_EVENT_PREFIX):
        return None
    try:
        raw = json.loads(text[len(STRUCTURED_EVENT_PREFIX) :])
    except ValueError:
        return None
    if not isinstance(raw, dict):
        return None
    level = raw.get("level", "INFO")
    if level not in LEVELS:
        level = "INFO"
    event_code = raw.get("event")
    if not isinstance(event_code, str) or not SAFE_KEY_RE.fullmatch(event_code):
        event_code = None
    component = raw.get("component")
    if not isinstance(component, str) or not SAFE_KEY_RE.fullmatch(component):
        component = None
    msg = raw.get("message")
    safe_msg = _redact_text(msg) if isinstance(msg, str) and msg.strip() else (event_code or "[event]")
    fields = _safe_fields(raw.get("fields"))
    result = {"level": level, "message": safe_msg}
    if event_code:
        result["event"] = event_code
    if component:
        result["component"] = component
    if fields:
        result["fields"] = fields
    return result


def _parse_structured_metric(text: str) -> tuple[int, dict] | None:
    if not text.startswith(STRUCTURED_METRIC_PREFIX):
        return None
    try:
        raw = json.loads(text[len(STRUCTURED_METRIC_PREFIX) :])
    except ValueError:
        return None
    if not isinstance(raw, dict):
        return None
    sample = raw.get("sample")
    if type(sample) is not int or sample < 1:
        return None
    counts = {}
    for key in ("succeeded", "failed", "ready"):
        val = raw.get(key)
        if type(val) is not int or val < 0:
            return None
        counts[key] = val
    for key in METRIC_FIELDS[3:]:
        if key in raw and type(raw[key]) is int and raw[key] >= 0:
            counts[key] = raw[key]
    custom = {}
    if isinstance(raw.get("custom"), dict):
        for k, v in raw["custom"].items():
            if len(custom) >= 16:
                break
            if (
                isinstance(k, str)
                and SAFE_KEY_RE.fullmatch(k)
                and not SENSITIVE_KEY_RE.search(k)
                and type(v) in (int, float)
                and v >= 0
            ):
                custom[k] = v
    if custom:
        counts["custom"] = custom
    return sample, counts


def _safe_log(text):
    # 只投影已知安全日志格式。任意正文、跨行凭据与异常参数不能靠替换少数字段来脱敏。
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
    def __init__(self, journal, capacity, *, execution_id=None, owner_epoch=None):
        self.journal = journal
        self.queue = Queue(maxsize=capacity)
        self.done = Event()
        self.sequence = 0
        self.event_seq = 0
        self.metrics_active = False
        self.execution_id = execution_id
        self.owner_epoch = owner_epoch

    def _emit(self, payload: dict) -> None:
        self.event_seq += 1
        enriched = {**payload, "seq": self.event_seq}
        if self.execution_id is not None:
            enriched.setdefault("execution_id", self.execution_id)
        if self.owner_epoch is not None:
            enriched.setdefault("owner_epoch", self.owner_epoch)
        self.journal.emit(enriched)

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
                        if channel == "stdout" and line.startswith(b"strider.metric"):
                            metrics_lost = True
        finally:
            # EOF 后才允许等待队列空位，此时已经没有子进程向这条管道写入。
            while not self.done.is_set():
                try:
                    self.queue.put((channel, None, dropped, metrics_lost, time.time()), timeout=0.2)
                    break
                except Full:
                    continue

    def _emit_metric_sample(self, base: dict, current: int, counts: dict) -> None:
        missing = current - self.sequence - 1
        if missing > 0:
            self._emit(
                {
                    **base,
                    "type": "gap",
                    "reason": "metrics_missing",
                    "count": missing,
                }
            )
        if current > self.sequence:
            self.metrics_active = True
            self.sequence = current
            total = counts["succeeded"] + counts["failed"]
            self._emit(
                {
                    **base,
                    "type": "metric",
                    "sample": current,
                    **counts,
                    "success_ratio": counts["succeeded"] / total if total else None,
                }
            )

    def record(self, channel, line, observed):
        base = {"stream": channel, "at": observed}
        if not line:
            self._emit({**base, "type": "gap", "reason": "line_too_long"})
            return
        text = line.rstrip(b"\r\n").decode("utf-8", "replace")
        if channel == "stdout":
            if text == "strider.metrics.start":
                self.metrics_active = True
                return
            if text == "strider.metrics.unavailable":
                self._emit({**base, "type": "gap", "reason": "metrics_unavailable"})
                return
            structured_metric = _parse_structured_metric(text)
            if structured_metric is not None:
                sample_num, counts = structured_metric
                self._emit_metric_sample(base, sample_num, counts)
                return
            sample = METRIC.fullmatch(text)
            ended = re.fullmatch(r"strider\.metrics\.end ([0-9]{1,12})", text)
            if sample or ended:
                current = int((sample or ended)[1])
                missing = current - self.sequence - int(bool(sample))
                if missing > 0:
                    self._emit(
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
                        self._emit(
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
                    self._emit(
                        {
                            **base,
                            "type": "metric",
                            "sample": current,
                            **counts,
                            "success_ratio": counts["succeeded"] / total if total else None,
                        }
                    )
                return
        structured = _parse_structured_event(text)
        if structured is not None:
            self._emit({**base, "type": "log", **structured})
            return
        self._emit({**base, "type": "log", "message": _safe_log(text)})

    def persist(self):
        with self.journal.writing():
            active = 2
            while active:
                channel, line, dropped, metrics_lost, observed = self.queue.get()
                if dropped:
                    self._emit(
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
                self._emit({"type": "gap", "reason": "metrics_interrupted"})
            self.journal.emit({"type": "end"})


class LoggingBackend(LocalProcessExecutionBackend):
    """本地实例输出绑定后端。每次 spawn 独立建管道，不替换进程全局标准流。"""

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
        capture = Capture(
            Journal(path, self.segment_bytes, self.keep),
            self.capacity,
            owner_epoch=owner_epoch,
        )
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


class DockerLoggingBackend(DockerExecutionBackend):
    """Docker 节点输出采集后端：spawn 后异步拉流落盘，采集异常绝不阻塞 Worker 启动或执行。"""

    def __init__(
        self,
        image: str,
        log_root,
        *,
        node_id: str | None = None,
        segment_bytes: int = 1048576,
        keep: int = 5,
        capacity: int = 256,
        log_stream_factory=None,
        **kwargs,
    ):
        super().__init__(image, **kwargs)
        if segment_bytes < 512 or keep < 1 or capacity < 1:
            raise ValueError("日志分段、保留数或队列容量无效")
        self.log_root = log_root
        self.node_id = node_id
        self.segment_bytes = segment_bytes
        self.keep = keep
        self.capacity = capacity
        self._log_stream_factory = log_stream_factory
        self._lock = Lock()
        self._writers: set[Capture] = set()

    def _open_container_streams(self, container_ref: str):
        if self._log_stream_factory is not None:
            return self._log_stream_factory(container_ref)
        container = container_ref.removeprefix("docker:")
        proc = subprocess.Popen(
            [self.docker_bin, "logs", "--follow", container],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        return proc, proc.stdout, proc.stderr

    def _collect(self, capture: Capture, container_ref: str) -> None:
        proc = None
        try:
            opened = self._open_container_streams(container_ref)
            if len(opened) == 3:
                proc, stdout_pipe, stderr_pipe = opened
            else:
                stdout_pipe, stderr_pipe = opened
            t_out = Thread(target=capture.drain, args=("stdout", stdout_pipe), daemon=True)
            t_err = Thread(target=capture.drain, args=("stderr", stderr_pipe), daemon=True)
            t_out.start()
            t_err.start()
            capture.persist()
            t_out.join(timeout=1.0)
            t_err.join(timeout=1.0)
        except Exception as exc:
            # 采集故障不得影响容器 Worker 生命周期；尽可能写入中断缺口标记后静默结束。
            LOG.warning("Docker 日志采集异常（不影响 Worker 运行）%s: %s", container_ref, type(exc).__name__)
            try:
                with capture.journal.writing():
                    capture.journal.emit({"type": "gap", "reason": "collector_interrupted"})
            except OSError:
                pass
        finally:
            if proc is not None and proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=1.0)
                except Exception:
                    pass
            capture.done.set()
            with self._lock:
                self._writers.discard(capture)

    def spawn(self, *, run_id, owner_epoch, **kwargs):
        spawned = super().spawn(run_id=run_id, owner_epoch=owner_epoch, **kwargs)
        ref = getattr(spawned, "execution_ref", None)
        if ref:
            try:
                path = directory(self.log_root, run_id, owner_epoch, node_id=self.node_id)
                capture = Capture(
                    Journal(path, self.segment_bytes, self.keep),
                    self.capacity,
                    owner_epoch=owner_epoch,
                )
                capture.thread = Thread(
                    target=self._collect, args=(capture, ref), daemon=True
                )
                with self._lock:
                    self._writers.add(capture)
                    capture.thread.start()
            except Exception as exc:
                LOG.warning("启动 Docker 日志采集器失败（Worker 已正常创建）: %s", type(exc).__name__)
        return spawned

    def flush(self, timeout: float = 3.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._lock:
            pending = list(self._writers)
        for capture in pending:
            capture.thread.join(max(0.0, deadline - time.monotonic()))
        return not any(c.thread.is_alive() for c in pending)

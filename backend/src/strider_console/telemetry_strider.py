"""Strider Runtime V2 零样板自动遥测适配器（仅依赖标准库与 strider_console.telemetry）。

设计原则：
1. 构造期零副作用：attach_runtime_telemetry() 不启动后台线程、不发网络请求、不破坏
   isinstance(worker, (AirSpider, Spider, TaskSpider, BatchSpider))，与 preflight.py 完全兼容。
2. 对接框架公开只读接口：
   - RuntimeExecutor.stats() -> 周期采样队列积压、成功/失败/死信/不确定计数与 Worker 状态；
   - RuntimeContext.hook_event_sink -> 自动汇总解析器耗时、P95 延迟、解析错误、重试与受控异常事件；
   - worker.result -> 运行结束时输出脱敏终态计数摘要（绝不输出原始记录或敏感字段）。
3. 可选叠加业务扩展：支持业务爬虫通过 custom_provider 补充自定义指标、通过 FieldQualityTracker 自动冲刷字段质量统计。
"""

from __future__ import annotations

import logging
import math
import re
import threading
from collections import deque
from typing import Any, Callable

from strider_console.telemetry import (
    _CUSTOM_SENSITIVE_KEY_RE,
    _HINT_SECRET_RE,
    _SAFE_TOKEN_RE,
    FieldQualityTracker,
    PeriodicMetricSampler,
    TelemetryEmitter,
    TelemetryIdentity,
    TelemetryLogHandler,
)

_SAFE_PARSER_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}")
_ERROR_PEM_SECRET_RE = re.compile(
    r"-----BEGIN [A-Z0-9 ]+PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z0-9 ]+PRIVATE KEY-----|$)",
    re.IGNORECASE,
)
_MAX_TRACKED_PARSERS = 16
_MAX_CUSTOM_METRICS = 16
_MAX_LATENCY_WINDOW = 512
_MAX_ERROR_EVENTS = 64


def _redact_hook_error(raw: Any) -> str:
    text = str(raw)
    text = _ERROR_PEM_SECRET_RE.sub("[redacted]", text)
    text = _HINT_SECRET_RE.sub("[redacted]", text)
    text = " ".join(text.replace("\r", " ").replace("\n", " ").split())
    return text[:256]


def _sanitize_custom_metrics(raw: Any) -> dict[str, int | float]:
    if not isinstance(raw, dict):
        return {}
    out: dict[str, int | float] = {}
    for k, v in raw.items():
        if len(out) >= _MAX_CUSTOM_METRICS:
            break
        if (
            not isinstance(k, str)
            or not _SAFE_TOKEN_RE.fullmatch(k)
            or _CUSTOM_SENSITIVE_KEY_RE.search(k)
        ):
            continue
        if type(v) is int and v >= 0:
            out[k] = v
        elif type(v) is float and math.isfinite(v) and v >= 0.0:
            out[k] = round(v, 3)
    return out


def _safe_nonneg_int(val: Any) -> int | None:
    if type(val) is int and val >= 0:
        return val
    return None


def _safe_nonneg_float(val: Any) -> float | None:
    if type(val) in (int, float):
        f = float(val)
        if math.isfinite(f) and f >= 0.0:
            return f
    return None


def _sanitize_parser_name(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    name = raw.strip()
    if _SAFE_PARSER_RE.fullmatch(name):
        return name
    cleaned = re.sub(r"[^A-Za-z0-9_.:-]+", "_", name).strip("_.:-")[:64]
    if cleaned and _SAFE_PARSER_RE.fullmatch(cleaned):
        return cleaned
    return None


class StriderRuntimeTelemetryBridge:
    """将 Strider Runtime V2 公开运行时接口自动桥接至 Console Telemetry v2 协议。"""

    def __init__(
        self,
        worker: Any,
        *,
        emitter: TelemetryEmitter | None = None,
        interval_sec: float = 5.0,
        custom_provider: Callable[[], dict[str, int | float]] | None = None,
        field_tracker: FieldQualityTracker | None = None,
        max_error_events: int = _MAX_ERROR_EVENTS,
    ) -> None:
        if interval_sec <= 0.0:
            raise ValueError("interval_sec 必须大于 0")
        self.worker = worker
        self.emitter = emitter or TelemetryEmitter(TelemetryIdentity.from_env())
        self.interval_sec = float(interval_sec)
        self.custom_provider = custom_provider
        self.field_tracker = field_tracker
        self.max_error_events = max(1, int(max_error_events))

        self._lock = threading.Lock()
        self._started = False
        self._stopped = False
        self._sampler: PeriodicMetricSampler | None = None
        self._pending_logger: tuple[str | None, int] | None = None
        self._attached_logger: tuple[logging.Logger, logging.Handler] | None = None
        self._prev_hook_sink: Callable[[Any], None] | None = None
        self._hook_attached = False
        self._ctx_hook_attached = False
        self._worker_v2_hook_attached = False

        # HookEvent 聚合统计（内存有界）
        self._parse_errors = 0
        self._retries = 0
        self._items_extracted = 0
        self._items_validated = 0
        self._has_extracted = False
        self._has_validated = False
        self._latencies_ms: deque[float] = deque(maxlen=_MAX_LATENCY_WINDOW)
        self._parsers: dict[str, dict[str, float | int]] = {}
        self._emitted_error_events = 0
        self._suppressed_error_events = 0

    def _resolve_executor(self) -> Any:
        return getattr(self.worker, "executor", None)

    def _resolve_context(self) -> Any:
        ctx = getattr(self.worker, "context", None)
        if ctx is not None:
            return ctx
        executor = self._resolve_executor()
        return getattr(executor, "context", None) if executor is not None else None

    def _is_own_sink(self, fn: Any) -> bool:
        return getattr(fn, "_strider_telemetry_bridge", None) is self

    def attach_hook_sink(self) -> bool:
        """串联挂载到 RuntimeContext.hook_event_sink 或 Spider 懒构建 _v2_hook_event_sink（幂等且不重复计数）。"""
        with self._lock:
            ctx = self._resolve_context()
            if ctx is not None:
                cur = getattr(ctx, "_hook_event_sink", None)
                if not self._ctx_hook_attached and not self._is_own_sink(cur):
                    prev = cur if callable(cur) else None
                    self._prev_hook_sink = prev

                    def _chained_ctx_sink(event: Any) -> None:
                        try:
                            self.on_hook_event(event)
                        finally:
                            if prev is not None:
                                prev(event)

                    _chained_ctx_sink._strider_telemetry_bridge = self  # type: ignore[attr-defined]
                    ctx._hook_event_sink = _chained_ctx_sink
                self._ctx_hook_attached = True
                self._hook_attached = True
                return True

            if hasattr(self.worker, "_v2_hook_event_sink"):
                cur_v2 = getattr(self.worker, "_v2_hook_event_sink", None)
                if not self._worker_v2_hook_attached and not self._is_own_sink(cur_v2):
                    prev_v2 = cur_v2 if callable(cur_v2) else None
                    self._prev_hook_sink = prev_v2

                    def _chained_v2_sink(event: Any) -> None:
                        try:
                            self.on_hook_event(event)
                        finally:
                            if prev_v2 is not None:
                                prev_v2(event)

                    _chained_v2_sink._strider_telemetry_bridge = self  # type: ignore[attr-defined]
                    self.worker._v2_hook_event_sink = _chained_v2_sink
                self._worker_v2_hook_attached = True
                self._hook_attached = True
                return True

            return False

    def configure_logger(
        self,
        logger_name: str | None = None,
        *,
        level: int = logging.INFO,
    ) -> None:
        """延迟记录 logger 配置，待 run_blocking()/run() 真正启动时挂载，保持构造期零副作用。"""
        with self._lock:
            self._pending_logger = (logger_name, level)

    def attach_logger(
        self,
        logger_name: str | None = None,
        *,
        level: int = logging.INFO,
    ) -> TelemetryLogHandler:
        """可选挂载标准 logging Handler；重复挂载先卸载旧句柄，finish()/detach() 自动卸载。"""
        logger = logging.getLogger(logger_name)
        handler = TelemetryLogHandler(self.emitter)
        handler.setLevel(level)
        old_attached: tuple[logging.Logger, logging.Handler] | None = None
        with self._lock:
            old_attached = self._attached_logger
            self._attached_logger = (logger, handler)
        if old_attached is not None:
            try:
                old_attached[0].removeHandler(old_attached[1])
            except Exception:
                pass
        logger.addHandler(handler)
        return handler

    def on_hook_event(self, event: Any) -> None:
        """处理单条 Strider HookEvent，聚合解析器指标并对异常事件限流转发。"""
        parser_name = _sanitize_parser_name(getattr(event, "parser_name", None))
        hook_type = str(getattr(event, "hook_type", "") or "").strip().lower()
        status = str(getattr(event, "status", "") or "").strip().lower()
        details = getattr(event, "details", None)
        details_dict = details if isinstance(details, dict) else {}
        error_text = getattr(event, "error", None)

        lat_ms = _safe_nonneg_float(
            details_dict.get("duration_ms")
            if "duration_ms" in details_dict
            else details_dict.get("latency_ms")
        )
        items_cnt = _safe_nonneg_int(
            details_dict.get("items")
            if "items" in details_dict
            else details_dict.get("items_count")
        )
        validated_cnt = _safe_nonneg_int(details_dict.get("items_validated"))
        is_retry = (
            "retry" in hook_type
            or status in ("retry", "retried")
            or details_dict.get("retry") is True
        )
        is_error = status in ("failed", "error", "dead")
        is_ok = status in ("succeeded", "ok")

        should_emit_err = False
        with self._lock:
            if is_retry:
                self._retries += 1
            if is_error:
                self._parse_errors += 1
            if items_cnt is not None:
                self._items_extracted += items_cnt
                self._has_extracted = True
            if validated_cnt is not None:
                self._items_validated += validated_cnt
                self._has_validated = True
            if lat_ms is not None:
                self._latencies_ms.append(lat_ms)

            if parser_name is not None:
                pstat = self._parsers.get(parser_name)
                if pstat is None and len(self._parsers) < _MAX_TRACKED_PARSERS:
                    pstat = {
                        "succeeded": 0,
                        "errors": 0,
                        "items": 0,
                        "lat_sum": 0.0,
                        "lat_count": 0,
                    }
                    self._parsers[parser_name] = pstat
                if pstat is not None:
                    if is_ok:
                        pstat["succeeded"] = int(pstat["succeeded"]) + 1
                    elif is_error:
                        pstat["errors"] = int(pstat["errors"]) + 1
                    if items_cnt is not None:
                        pstat["items"] = int(pstat["items"]) + items_cnt
                    if lat_ms is not None:
                        pstat["lat_sum"] = float(pstat["lat_sum"]) + lat_ms
                        pstat["lat_count"] = int(pstat["lat_count"]) + 1

            if is_error:
                if self._emitted_error_events < self.max_error_events:
                    self._emitted_error_events += 1
                    should_emit_err = True
                else:
                    self._suppressed_error_events += 1

        if should_emit_err:
            fields: dict[str, Any] = {
                "hook_type": hook_type[:48] or "hook",
                "status": status[:24],
            }
            if parser_name:
                fields["parser"] = parser_name
            if lat_ms is not None:
                fields["latency_ms"] = round(lat_ms, 3)
            msg = _redact_hook_error(error_text) if error_text else f"hook {hook_type or 'event'} {status}"
            self.emitter.emit_event(
                "strider.hook.error",
                msg,
                level="ERROR" if status == "dead" else "WARNING",
                component="strider_runtime",
                fields=fields,
            )

    def collect_metrics(self) -> dict[str, Any]:
        """从 RuntimeExecutor.stats() 与 HookEvent 聚合视图构造单次 Telemetry v2 指标快照。"""
        if not self._ctx_hook_attached:
            self.attach_hook_sink()
        executor = self._resolve_executor()
        if executor is None or not callable(getattr(executor, "stats", None)):
            raise RuntimeError("strider_executor_unavailable")
        stats = executor.stats()
        q = getattr(stats, "queue", None)
        if q is None:
            raise RuntimeError("strider_queue_stats_unavailable")

        payload: dict[str, Any] = {
            "succeeded": max(0, int(getattr(stats, "succeeded", 0))),
            "failed": max(0, int(getattr(stats, "failed", 0))),
            "ready": max(0, int(getattr(q, "ready", 0))),
        }
        extra_map = (
            ("delayed", getattr(q, "delayed", None)),
            ("processing", getattr(q, "processing", None)),
            ("dead", getattr(q, "dead", None)),
            ("uncertain", getattr(stats, "uncertain", None)),
            ("stale", getattr(stats, "stale", None)),
            ("seeded", getattr(stats, "seeded_count", None)),
            ("alive_workers", getattr(stats, "alive_workers", None)),
            ("idle_workers", getattr(stats, "idle_workers", None)),
            ("enqueue_attempted", getattr(stats, "enqueue_attempted", None)),
            ("enqueue_inserted", getattr(stats, "enqueue_inserted", None)),
            ("enqueue_duplicate", getattr(stats, "enqueue_duplicate", None)),
        )
        for key, raw_v in extra_map:
            iv = _safe_nonneg_int(raw_v)
            if iv is not None:
                payload[key] = iv

        with self._lock:
            if self._parse_errors > 0 or self._parsers:
                payload["parse_errors"] = self._parse_errors
            if self._retries > 0:
                payload["retries"] = self._retries
            if self._has_extracted:
                payload["items_extracted"] = self._items_extracted
            if self._has_validated:
                payload["items_validated"] = self._items_validated
            if self._latencies_ms:
                ordered = sorted(self._latencies_ms)
                payload["avg_latency_ms"] = round(sum(ordered) / len(ordered), 3)
                p95_idx = min(len(ordered) - 1, max(0, math.ceil(0.95 * len(ordered)) - 1))
                payload["p95_latency_ms"] = round(ordered[p95_idx], 3)
            if self._parsers:
                parsers_out: dict[str, dict[str, int | float]] = {}
                for pname, pstat in self._parsers.items():
                    entry: dict[str, int | float] = {
                        "succeeded": int(pstat["succeeded"]),
                        "errors": int(pstat["errors"]),
                        "items": int(pstat["items"]),
                    }
                    lcnt = int(pstat["lat_count"])
                    if lcnt > 0:
                        entry["avg_latency_ms"] = round(float(pstat["lat_sum"]) / lcnt, 3)
                    parsers_out[pname] = entry
                payload["parsers"] = parsers_out

        if callable(self.custom_provider):
            try:
                custom = _sanitize_custom_metrics(self.custom_provider())
                if custom:
                    payload["custom"] = custom
            except Exception:
                # 业务自定义指标异常不得破坏框架核心遥测采样
                pass

        return payload

    def start(self) -> None:
        """在 run_blocking()/run() 启动时启动后台周期采样器（与 finish 互斥防线程泄漏）。"""
        with self._lock:
            if self._started or self._stopped:
                return
            self._started = True
            pending_log = self._pending_logger
        self.attach_hook_sink()
        if pending_log is not None:
            self.attach_logger(logger_name=pending_log[0], level=pending_log[1])
        self.emitter.emit_event(
            "strider.runtime.started",
            "strider runtime telemetry bridge started",
            level="INFO",
            component="strider_runtime",
            fields={"interval_sec": self.interval_sec},
        )
        sampler = PeriodicMetricSampler(
            self.emitter, self.collect_metrics, interval_sec=self.interval_sec
        )
        with self._lock:
            if self._stopped:
                return
            self._sampler = sampler
            sampler.start()

    def finish(self, *, error: BaseException | None = None) -> None:
        """在运行结束时停止采样器、冲刷末次指标与字段质量统计、输出脱敏终态事件并卸载 logger。"""
        with self._lock:
            if not self._started:
                self._stopped = True
                should_emit = False
                sampler = None
                suppressed = 0
            elif self._stopped:
                return
            else:
                self._stopped = True
                should_emit = True
                sampler = self._sampler
                self._sampler = None
                suppressed = self._suppressed_error_events

        if not should_emit:
            self.detach()
            return

        try:
            if sampler is not None:
                sampler.stop(final_sample=True)

            if self.field_tracker is not None:
                try:
                    self.field_tracker.flush(self.emitter)
                except Exception:
                    pass

            fields: dict[str, Any] = {}
            result = getattr(self.worker, "result", None)
            if result is not None:
                for attr in ("succeeded", "failed", "dead", "uncertain"):
                    iv = _safe_nonneg_int(getattr(result, attr, None))
                    if iv is not None:
                        fields[attr] = iv
                missing = getattr(result, "missing_evidence", None)
                if isinstance(missing, (list, tuple, set)):
                    fields["missing_evidence_count"] = len(missing)
            if suppressed > 0:
                fields["suppressed_hook_errors"] = suppressed
            if error is not None:
                fields["error_type"] = type(error).__name__

            self.emitter.emit_event(
                "strider.runtime.finished",
                "strider runtime finished" if error is None else f"strider runtime failed: {type(error).__name__}",
                level="ERROR" if error is not None else "INFO",
                component="strider_runtime",
                fields=fields or None,
            )
        finally:
            self.detach()

    def detach(self) -> None:
        """清理可选 logger Handler（供 close() 阶段调用；未启动时不发射任何事件）。"""
        with self._lock:
            attached = self._attached_logger
            self._attached_logger = None
        if attached is not None:
            logger, handler = attached
            try:
                logger.removeHandler(handler)
            except Exception:
                pass


def attach_runtime_telemetry(
    worker: Any,
    *,
    emitter: TelemetryEmitter | None = None,
    interval_sec: float = 5.0,
    custom_provider: Callable[[], dict[str, int | float]] | None = None,
    field_tracker: FieldQualityTracker | None = None,
    attach_logging: bool = False,
    logger_name: str | None = None,
    log_level: int = logging.INFO,
) -> Any:
    """原地为 Strider 爬虫/执行器挂载 Runtime V2 自动遥测并返回原 worker 对象。

    - 构造期零线程、零 I/O，保留原始类型身份，兼容 preflight 静态核验；
    - 实际执行 run_blocking() / run() 时自动启动周期采样、聚合 HookEvent 并于退出时冲刷末次指标。
    """
    bridge = StriderRuntimeTelemetryBridge(
        worker,
        emitter=emitter,
        interval_sec=interval_sec,
        custom_provider=custom_provider,
        field_tracker=field_tracker,
    )
    bridge.attach_hook_sink()
    if attach_logging:
        bridge.configure_logger(logger_name=logger_name, level=log_level)

    orig_run_blocking = getattr(worker, "run_blocking", None)
    if callable(orig_run_blocking):
        def _wrapped_run_blocking(*args: Any, **kwargs: Any) -> Any:
            bridge.start()
            err: BaseException | None = None
            try:
                return orig_run_blocking(*args, **kwargs)
            except BaseException as exc:
                err = exc
                raise
            finally:
                bridge.finish(error=err)

        worker.run_blocking = _wrapped_run_blocking

    orig_run = getattr(worker, "run", None)
    if callable(orig_run) and orig_run is not orig_run_blocking:
        def _wrapped_run(*args: Any, **kwargs: Any) -> Any:
            bridge.start()
            err: BaseException | None = None
            try:
                return orig_run(*args, **kwargs)
            except BaseException as exc:
                err = exc
                raise
            finally:
                bridge.finish(error=err)

        worker.run = _wrapped_run

    orig_close = getattr(worker, "close", None)
    if callable(orig_close):
        def _wrapped_close(*args: Any, **kwargs: Any) -> Any:
            try:
                return orig_close(*args, **kwargs)
            finally:
                bridge.finish()
                bridge.detach()

        worker.close = _wrapped_close

    worker._telemetry_bridge = bridge
    return worker

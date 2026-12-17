"""WP28 单元测试：Strider Runtime V2 自动遥测适配器（零构造副作用、stats 采样、HookEvent 聚合与限流）。"""

from __future__ import annotations

import io
import json
import logging
import time
from types import SimpleNamespace

import pytest
from strider.core.runtime import HookEvent, RuntimeStats
from strider.queue import QueueStats

from strider_console.adapters.strider import output as strider_output
from strider_console.adapters.strider.output import RunTelemetrySummary
from strider_console.telemetry import FieldQualityTracker, FieldRule, TelemetryEmitter, TelemetryIdentity
from strider_console.telemetry_strider import StriderRuntimeTelemetryBridge, attach_runtime_telemetry


class _FakeContext:
    def __init__(self, hook_event_sink=None) -> None:
        self._hook_event_sink = hook_event_sink

    def emit_hook(self, ev: HookEvent) -> None:
        if self._hook_event_sink is not None:
            self._hook_event_sink(ev)


class _FakeExecutor:
    def __init__(self, ctx: _FakeContext) -> None:
        self.context = ctx
        self.succeeded = 0
        self.failed = 0
        self.ready = 10

    def stats(self) -> RuntimeStats:
        return RuntimeStats(
            status="running",
            worker_count=4,
            alive_workers=4,
            idle_workers=1,
            seeding_done=True,
            seeded_count=12,
            succeeded=self.succeeded,
            failed=self.failed,
            stale=0,
            uncertain=1,
            queue=QueueStats(ready=self.ready, delayed=2, processing=3, dead=1, uncertain=1),
            enqueue_attempted=15,
            enqueue_inserted=12,
            enqueue_duplicate=3,
        )


class _FakeStriderWorker:
    def __init__(self, *, existing_sink=None, on_run=None, fail_on_run: bool = False) -> None:
        self.context = _FakeContext(hook_event_sink=existing_sink)
        self.executor = _FakeExecutor(self.context)
        self.result = SimpleNamespace(
            succeeded=10, failed=1, dead=1, uncertain=0, missing_evidence=["ev1"]
        )
        self._on_run = on_run
        self._fail_on_run = fail_on_run
        self.closed = False

    def run_blocking(self) -> None:
        if callable(self._on_run):
            self._on_run(self)
        if self._fail_on_run:
            raise RuntimeError("boom_runtime")

    def close(self) -> None:
        self.closed = True


def _parse_stream_lines(buf: io.StringIO) -> tuple[list[dict], list[dict], bool]:
    events: list[dict] = []
    metrics: list[dict] = []
    ended = False
    for raw in buf.getvalue().splitlines():
        if raw.startswith("strider.event "):
            events.append(json.loads(raw[len("strider.event ") :]))
        elif raw.startswith("strider.metric.json "):
            metrics.append(json.loads(raw[len("strider.metric.json ") :]))
        elif raw.startswith("strider.metrics.end"):
            ended = True
    return events, metrics, ended


def test_attach_runtime_telemetry_is_preflight_safe_zero_side_effects():
    """构造期调用 attach_runtime_telemetry + close() 不启动线程、不发任何事件或指标，且保留原始类型身份。"""
    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(project="p1", control_run_id="r1"), stream=buf)
    worker = _FakeStriderWorker()
    wrapped = attach_runtime_telemetry(worker, emitter=emitter, interval_sec=0.05)

    assert wrapped is worker
    assert isinstance(wrapped, _FakeStriderWorker)
    assert buf.getvalue() == ""
    assert worker._telemetry_bridge._sampler is None

    # 模拟 preflight.py 静态检查后直接 close()
    wrapped.close()
    assert worker.closed is True
    assert buf.getvalue() == ""


def test_strider_telemetry_bridge_collects_stats_hooks_latency_quality_and_chains_sink():
    """运行期自动采样 RuntimeExecutor.stats()、汇总 HookEvent 解析器与 P95、冲刷字段质量并串联原 sink。"""
    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(project="p1", control_run_id="r1"), stream=buf)
    tracker = FieldQualityTracker(
        "products",
        [FieldRule("sku_id", field_type="string"), FieldRule("price", field_type="number")],
    )
    chained_events: list[HookEvent] = []

    def _drive_run(w: _FakeStriderWorker) -> None:
        w.executor.succeeded = 10
        w.executor.failed = 1
        w.executor.ready = 2
        for idx, lat in enumerate((12.0, 20.0, 35.0, 80.0, 120.0)):
            w.context.emit_hook(
                HookEvent(
                    event_id=f"e_{idx}",
                    run_id="r1",
                    request_id=f"req_{idx}",
                    parser_name="parse_detail",
                    hook_type="parse_callback",
                    status="succeeded",
                    timestamp=time.time(),
                    details={"duration_ms": lat, "items": 2, "items_validated": 2},
                )
            )
        w.context.emit_hook(
            HookEvent(
                event_id="e_retry",
                run_id="r1",
                request_id="req_r",
                parser_name="parse_detail",
                hook_type="request_retry",
                status="retried",
                timestamp=time.time(),
                details={"retry": True},
            )
        )
        w.context.emit_hook(
            HookEvent(
                event_id="e_err",
                run_id="r1",
                request_id="req_bad",
                parser_name="parse_detail",
                hook_type="parse_callback",
                status="failed",
                timestamp=time.time(),
                error="KeyError: missing sku",
                details={"duration_ms": 15.0},
            )
        )
        tracker.observe_record({"sku_id": "SKU-1", "price": 19.9}, parser="parse_detail", record_key="k1")
        tracker.observe_record({"sku_id": "SKU-2", "price": None}, parser="parse_detail", record_key="k2")
        time.sleep(0.08)

    worker = _FakeStriderWorker(existing_sink=chained_events.append, on_run=_drive_run)
    attach_runtime_telemetry(
        worker,
        emitter=emitter,
        interval_sec=0.04,
        custom_provider=lambda: {"cache_hits": 7},
        field_tracker=tracker,
    )
    worker.run_blocking()

    assert len(chained_events) == 7
    events, metrics, ended = _parse_stream_lines(buf)
    assert ended is True
    assert any(ev["event"] == "strider.runtime.started" for ev in events)
    assert any(ev["event"] == "strider.hook.error" for ev in events)
    fin = next(ev for ev in events if ev["event"] == "strider.runtime.finished")
    assert fin["fields"]["succeeded"] == 10
    assert fin["fields"]["missing_evidence_count"] == 1

    assert metrics
    last_m = metrics[-1]
    assert last_m["succeeded"] == 10
    assert last_m["failed"] == 1
    assert last_m["ready"] == 2
    assert last_m["delayed"] == 2
    assert last_m["processing"] == 3
    assert last_m["dead"] == 1
    assert last_m["parse_errors"] == 1
    assert last_m["retries"] == 1
    assert last_m["items_extracted"] == 10
    assert last_m["items_validated"] == 10
    assert last_m["p95_latency_ms"] == 120.0
    assert last_m["custom"] == {"cache_hits": 7}
    assert last_m["parsers"]["parse_detail"]["succeeded"] == 5
    assert last_m["parsers"]["parse_detail"]["errors"] == 1
    assert last_m["parsers"]["parse_detail"]["items"] == 10

    # 验证输出行可直接被 Console output.py 的解析器与 RunTelemetrySummary 完整解析
    summary = RunTelemetrySummary()
    for line in buf.getvalue().splitlines():
        if line.startswith("strider.metric.json "):
            parsed_m = strider_output._parse_structured_metric(line)
            assert parsed_m is not None
            summary.record_metric(parsed_m[1], time.time())
        elif line.startswith("strider.field_quality.json "):
            parsed_fq = strider_output._parse_field_quality(line)
            assert parsed_fq is not None
            summary.record_field_quality(parsed_fq)
    exported = summary.export(time.time())
    assert exported["metric"]["succeeded"] == 10
    assert exported["metric"]["parse_errors"] == 1
    assert exported["metric"]["parsers"]["parse_detail"]["succeeded"] == 5
    assert exported["field_quality"]  # 字段质量已被自动冲刷


def test_strider_telemetry_bridge_rate_limits_hook_errors_and_handles_run_failure():
    """大量解析错误触发限流计数而非洪泛 stdout，且异常退出仍落盘终态事件与卸载 logger。"""
    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(project="p1", control_run_id="r2"), stream=buf)
    test_logger_name = "test.wp28.attached"

    def _burst_errors(w: _FakeStriderWorker) -> None:
        assert len(logging.getLogger(test_logger_name).handlers) == 1
        logging.getLogger(test_logger_name).info("hello from attached logger")
        for i in range(15):
            w.context.emit_hook(
                HookEvent(
                    event_id=f"eb_{i}",
                    run_id="r2",
                    request_id=f"req_{i}",
                    parser_name="bad_parser",
                    hook_type="parse_callback",
                    status="dead",
                    timestamp=time.time(),
                    error=f"parse failed #{i}",
                )
            )

    worker = _FakeStriderWorker(on_run=_burst_errors, fail_on_run=True)
    attach_runtime_telemetry(
        worker,
        emitter=emitter,
        interval_sec=0.5,
        attach_logging=True,
        logger_name=test_logger_name,
    )
    worker._telemetry_bridge.max_error_events = 5
    # 构造期零副作用：尚未 run_blocking() 前不得提前向全局 logger 挂入 handler
    logger = logging.getLogger(test_logger_name)
    logger.setLevel(logging.INFO)
    assert len(logger.handlers) == 0

    with pytest.raises(RuntimeError, match="boom_runtime"):
        worker.run_blocking()

    events, _, ended = _parse_stream_lines(buf)
    assert ended is True
    assert any(ev.get("message") == "hello from attached logger" for ev in events)
    err_evs = [ev for ev in events if ev["event"] == "strider.hook.error"]
    assert len(err_evs) == 5
    fin = next(ev for ev in events if ev["event"] == "strider.runtime.finished")
    assert fin["level"] == "ERROR"
    assert fin["fields"]["error_type"] == "RuntimeError"
    assert fin["fields"]["suppressed_hook_errors"] == 10

    # finish() 即自动卸载 logger handler，无需依赖 close()；随后 close() 保持幂等
    assert len(logger.handlers) == 0
    worker.close()
    assert len(logger.handlers) == 0

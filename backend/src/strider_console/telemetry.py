"""生产级结构化事件与周期指标发射 SDK（零平台依赖，供业务爬虫与 Worker 直接调用）。

通过稳定接口输出 `strider.event <json>`、`strider.metric.json <json>` 与 `strider.metrics.end <n>`，
自动补齐执行身份与单调采样序号，避免业务项目自行拼接日志字符串。
"""

from __future__ import annotations

import json
import logging
import os
import sys
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, TextIO

EVENT_PREFIX = "strider.event "
METRIC_PREFIX = "strider.metric.json "
METRIC_END_PREFIX = "strider.metrics.end "
METRIC_UNAVAILABLE = "strider.metrics.unavailable"
VALID_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})


def _clean_str(value: Any, *, max_len: int = 128) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = " ".join(value.replace("\r", " ").replace("\n", " ").split())
    if not cleaned:
        return None
    return cleaned[:max_len]


@dataclass(frozen=True)
class TelemetryIdentity:
    """统一执行归属与身份字段组（归属 + 逻辑运行 + 具体执行）。"""

    project: str | None = None
    environment: str | None = None
    deployment: str | None = None
    node: str | None = None
    crawl_run_id: str | None = None
    execution_id: str | None = None
    control_run_id: str | None = None
    owner_epoch: int | None = None

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "TelemetryIdentity":
        src = os.environ if env is None else env
        raw_epoch = src.get("STRIDER_OWNER_EPOCH", "").strip()
        epoch = int(raw_epoch) if raw_epoch.isdecimal() and int(raw_epoch) >= 1 else None
        return cls(
            project=_clean_str(src.get("STRIDER_PROJECT_ID"), max_len=64),
            environment=_clean_str(src.get("STRIDER_ENVIRONMENT"), max_len=64),
            deployment=_clean_str(src.get("STRIDER_DEPLOYMENT_ID"), max_len=64),
            node=_clean_str(src.get("STRIDER_NODE_ID"), max_len=64),
            crawl_run_id=_clean_str(src.get("STRIDER_CRAWL_RUN_ID"), max_len=64),
            execution_id=_clean_str(src.get("STRIDER_EXECUTION_ID"), max_len=64),
            control_run_id=_clean_str(src.get("STRIDER_CONTROL_RUN_ID"), max_len=64),
            owner_epoch=epoch,
        )

    def as_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        for key in (
            "project",
            "environment",
            "deployment",
            "node",
            "crawl_run_id",
            "execution_id",
            "control_run_id",
        ):
            val = getattr(self, key)
            if val:
                payload[key] = val
        if self.owner_epoch is not None and self.owner_epoch >= 1:
            payload["owner_epoch"] = self.owner_epoch
        return payload


class TelemetryEmitter:
    """线程安全的结构化事件与指标发射器。"""

    def __init__(
        self,
        identity: TelemetryIdentity | None = None,
        *,
        stream: TextIO | None = None,
    ):
        self.identity = identity or TelemetryIdentity.from_env()
        self._stream = stream
        self._lock = threading.Lock()
        self._sample_seq = 0
        self._metrics_started = False

    def _write_line(self, line: str) -> None:
        target = self._stream if self._stream is not None else sys.stdout
        with self._lock:
            target.write(line + "\n")
            target.flush()

    def emit_event(
        self,
        event: str,
        message: str,
        *,
        level: str = "INFO",
        component: str | None = None,
        fields: dict[str, Any] | None = None,
        trace_id: str | None = None,
        commit_id: str | None = None,
        ticket_id: str | None = None,
        evidence_ref: str | None = None,
    ) -> dict[str, Any]:
        lvl = level.upper() if isinstance(level, str) and level.upper() in VALID_LEVELS else "INFO"
        payload: dict[str, Any] = {
            **self.identity.as_dict(),
            "level": lvl,
            "event": _clean_str(event, max_len=48) or "app.event",
            "message": _clean_str(message, max_len=512) or "[event]",
        }
        if comp := _clean_str(component, max_len=48):
            payload["component"] = comp
        if isinstance(fields, dict) and fields:
            payload["fields"] = fields
        if tid := _clean_str(trace_id, max_len=64):
            payload["trace_id"] = tid
        if cid := _clean_str(commit_id, max_len=64):
            payload["commit_id"] = cid
        if tk := _clean_str(ticket_id, max_len=64):
            payload["ticket_id"] = tk
        if eref := _clean_str(evidence_ref, max_len=128):
            payload["evidence_ref"] = eref

        line = EVENT_PREFIX + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        self._write_line(line)
        return payload

    def emit_metric(
        self,
        *,
        succeeded: int,
        failed: int,
        ready: int,
        extra_counts: dict[str, int] | None = None,
        custom: dict[str, int | float] | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            self._sample_seq += 1
            sample = self._sample_seq
            self._metrics_started = True
        payload: dict[str, Any] = {
            "sample": sample,
            "succeeded": max(0, int(succeeded)),
            "failed": max(0, int(failed)),
            "ready": max(0, int(ready)),
        }
        if isinstance(extra_counts, dict):
            for key, val in extra_counts.items():
                if key not in payload and type(val) is int and val >= 0:
                    payload[key] = val
        if isinstance(custom, dict) and custom:
            payload["custom"] = custom
        line = METRIC_PREFIX + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        self._write_line(line)
        return payload

    def emit_metrics_unavailable(self) -> None:
        self._write_line(METRIC_UNAVAILABLE)

    def end_metrics(self) -> None:
        with self._lock:
            if not self._metrics_started:
                return
            seq = self._sample_seq
            self._metrics_started = False
        self._write_line(f"{METRIC_END_PREFIX}{seq}")


class TelemetryLogHandler(logging.Handler):
    """标准 logging.Handler：把业务爬虫日志转换为受控 strider.event 结构化行。"""

    def __init__(self, emitter: TelemetryEmitter, *, default_event: str = "log.record"):
        super().__init__()
        self.emitter = emitter
        self.default_event = default_event

    def emit(self, record: logging.LogRecord) -> None:
        try:
            event_code = getattr(record, "event", None) or self.default_event
            component = getattr(record, "component", None) or record.name
            fields = getattr(record, "fields", None)
            self.emitter.emit_event(
                event=str(event_code),
                message=record.getMessage(),
                level=record.levelname,
                component=str(component),
                fields=fields if isinstance(fields, dict) else None,
                trace_id=getattr(record, "trace_id", None),
                commit_id=getattr(record, "commit_id", None),
                ticket_id=getattr(record, "ticket_id", None),
                evidence_ref=getattr(record, "evidence_ref", None),
            )
        except Exception:
            self.handleError(record)


class PeriodicMetricSampler:
    """Worker 侧后台周期指标采样器；采样回调异常不中断业务进程，改发 unavailable 缺口。"""

    def __init__(
        self,
        emitter: TelemetryEmitter,
        collect_fn: Callable[[], dict[str, Any]],
        *,
        interval_sec: float = 5.0,
    ):
        if interval_sec <= 0.0:
            raise ValueError("interval_sec 必须大于 0")
        self.emitter = emitter
        self.collect_fn = collect_fn
        self.interval_sec = float(interval_sec)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def sample_once(self) -> bool:
        try:
            data = self.collect_fn()
            if not isinstance(data, dict):
                raise ValueError("采样结果必须为 dict")
            succeeded = int(data["succeeded"])
            failed = int(data["failed"])
            ready = int(data["ready"])
            extra = {
                k: v
                for k, v in data.items()
                if k not in ("succeeded", "failed", "ready", "custom") and type(v) is int and v >= 0
            }
            custom = data.get("custom") if isinstance(data.get("custom"), dict) else None
            self.emitter.emit_metric(
                succeeded=succeeded,
                failed=failed,
                ready=ready,
                extra_counts=extra or None,
                custom=custom,
            )
            return True
        except Exception:
            self.emitter.emit_metrics_unavailable()
            return False

    def _run(self) -> None:
        while not self._stop.wait(self.interval_sec):
            self.sample_once()

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="strider-metric-sampler", daemon=True
        )
        self._thread.start()

    def stop(self, *, final_sample: bool = True) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=max(1.0, self.interval_sec))
            self._thread = None
        if final_sample:
            self.sample_once()
        self.emitter.end_metrics()

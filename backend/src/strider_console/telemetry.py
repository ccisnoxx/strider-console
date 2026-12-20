"""生产级结构化事件与周期指标发射 SDK（零平台依赖，供业务爬虫与 Worker 直接调用）。

通过稳定接口输出 `strider.event <json>`、`strider.metric.json <json>` 与 `strider.metrics.end <n>`，
自动补齐执行身份与单调采样序号，避免业务项目自行拼接日志字符串。
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import random
import re
import sys
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, TextIO

EVENT_PREFIX = "strider.event "
METRIC_PREFIX = "strider.metric.json "
SCRIPT_METRIC_PREFIX = "strider.script_metric.json "
METRIC_END_PREFIX = "strider.metrics.end "
METRIC_UNAVAILABLE = "strider.metrics.unavailable"
FIELD_QUALITY_PREFIX = "strider.field_quality.json "
QUALITY_SAMPLE_PREFIX = "strider.quality_sample.json "
VALID_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})
SCRIPT_STAGE_STATUSES = frozenset({"running", "ok", "degraded", "failed"})
FIELD_TYPES = frozenset({"string", "integer", "number", "boolean", "array", "object", "any"})
QUALITY_STAGES = frozenset({"extract", "validate", "commit"})
SAMPLE_ERROR_CODES = frozenset(
    {"missing", "null_value", "empty_value", "type_mismatch", "rule_failed", "parse_exception"}
)
_SAFE_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}")
_SAFE_STAGE_RE = re.compile(r"[a-zA-Z][a-zA-Z0-9_.-]{0,47}")
_CUSTOM_SENSITIVE_KEY_RE = re.compile(
    r"(?:pass|pwd|secret|token|cookie|cred|dsn|private|cert|signature"
    r"|api[_-]?key|apikey|access[_-]?key|accesskey|authorization|auth[_-]|[_-]auth$|^auth$)",
    re.IGNORECASE,
)
_HINT_SECRET_RE = re.compile(
    r"(?:"
    r"[a-zA-Z][a-zA-Z0-9+.-]*://\S+"
    r"|(?:Proxy-)?Authorization\s*:\s*(?:(?:Bearer|Basic|Digest|Token)\s+)?\S+"
    r"|Cookie\s*:\s*[^\s;]+(?:\s*;\s*[A-Za-z0-9_.-]+=[^\s;]+)*"
    r"|(?:Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{4,}"
    r"|eyJ[A-Za-z0-9_-]{10,}(?:\.[A-Za-z0-9_-]*)*"
    r"|[A-Za-z0-9_.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|credential|cookie|dsn)[A-Za-z0-9_.-]*\s*[:=]\s*(?:\"(?:\\.|[^\"])*\"|'(?:\\.|[^'])*'|\S+)"
    r")",
    re.IGNORECASE,
)
_MAX_TELEMETRY_BYTES = 64 * 1024
_MAX_TELEMETRY_DEPTH = 4
_MAX_TELEMETRY_ITEMS = 32
_MAX_TELEMETRY_STRING = 512


def _sanitize_value(value: Any, *, key: str | None = None, depth: int = 0) -> Any:
    """Bound and redact caller-provided telemetry before it reaches stdout or a Journal."""
    if key and _CUSTOM_SENSITIVE_KEY_RE.search(key):
        return "[REDACTED]"
    if depth >= _MAX_TELEMETRY_DEPTH:
        return "[TRUNCATED]"
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        cleaned = " ".join(value.replace("\r", " ").replace("\n", " ").split())
        if len(cleaned) > _MAX_TELEMETRY_STRING:
            cleaned = cleaned[:_MAX_TELEMETRY_STRING] + "[TRUNCATED]"
        cleaned = _HINT_SECRET_RE.sub("[REDACTED]", cleaned)
        return cleaned[:_MAX_TELEMETRY_STRING]
    if isinstance(value, dict):
        result: dict[str, Any] = {}
        for raw_key, raw_value in list(value.items())[:_MAX_TELEMETRY_ITEMS]:
            name = str(raw_key)[:96]
            if _CUSTOM_SENSITIVE_KEY_RE.search(name):
                continue
            result[name] = _sanitize_value(raw_value, key=name, depth=depth + 1)
        if len(value) > _MAX_TELEMETRY_ITEMS:
            result["_truncated_items"] = len(value) - _MAX_TELEMETRY_ITEMS
        return result
    if isinstance(value, (list, tuple)):
        result = [_sanitize_value(item, depth=depth + 1) for item in value[:_MAX_TELEMETRY_ITEMS]]
        if len(value) > _MAX_TELEMETRY_ITEMS:
            result.append(f"[TRUNCATED {len(value) - _MAX_TELEMETRY_ITEMS} ITEMS]")
        return result
    return _sanitize_value(str(value), depth=depth + 1)


def _bounded_line(prefix: str, payload: dict[str, Any]) -> str:
    """Keep a single telemetry record bounded even when a caller supplies large nested data."""
    line = prefix + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    if len(line.encode("utf-8")) <= _MAX_TELEMETRY_BYTES:
        return line
    payload.clear()
    payload["telemetry_truncated"] = True
    payload["reason"] = "max_bytes"
    return prefix + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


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
            payload["fields"] = _sanitize_value(fields)
        if tid := _clean_str(trace_id, max_len=64):
            payload["trace_id"] = tid
        if cid := _clean_str(commit_id, max_len=64):
            payload["commit_id"] = cid
        if tk := _clean_str(ticket_id, max_len=64):
            payload["ticket_id"] = tk
        if eref := _clean_str(evidence_ref, max_len=128):
            payload["evidence_ref"] = eref

        line = _bounded_line(EVENT_PREFIX, payload)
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
        parse_errors: int | None = None,
        retries: int | None = None,
        avg_latency_ms: float | None = None,
        p95_latency_ms: float | None = None,
        items_extracted: int | None = None,
        items_validated: int | None = None,
        parsers: dict[str, dict[str, int | float]] | None = None,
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
        for name, val in (
            ("parse_errors", parse_errors),
            ("retries", retries),
            ("items_extracted", items_extracted),
            ("items_validated", items_validated),
        ):
            if val is not None and type(val) is int and val >= 0:
                payload[name] = val
        for name, val in (
            ("avg_latency_ms", avg_latency_ms),
            ("p95_latency_ms", p95_latency_ms),
        ):
            if (
                val is not None
                and type(val) in (int, float)
                and not math.isnan(float(val))
                and not math.isinf(float(val))
                and float(val) >= 0.0
            ):
                payload[name] = round(float(val), 3)
        if isinstance(extra_counts, dict):
            for key, val in extra_counts.items():
                if key not in payload and type(val) is int and val >= 0:
                    payload[key] = val
        if isinstance(custom, dict) and custom:
            payload["custom"] = _sanitize_value(custom)
        if isinstance(parsers, dict) and parsers:
            clean_parsers: dict[str, dict[str, int | float]] = {}
            for pname, pstat in parsers.items():
                if len(clean_parsers) >= 16:
                    break
                if not isinstance(pname, str) or not _SAFE_TOKEN_RE.fullmatch(pname):
                    continue
                if not isinstance(pstat, dict):
                    continue
                entry: dict[str, int | float] = {}
                for ck in ("succeeded", "errors", "items"):
                    cv = pstat.get(ck)
                    if type(cv) is int and cv >= 0:
                        entry[ck] = cv
                lat = pstat.get("avg_latency_ms")
                if (
                    type(lat) in (int, float)
                    and not math.isnan(float(lat))
                    and not math.isinf(float(lat))
                    and float(lat) >= 0.0
                ):
                    entry["avg_latency_ms"] = round(float(lat), 3)
                if entry:
                    clean_parsers[pname] = entry
            if clean_parsers:
                payload["parsers"] = clean_parsers
        line = _bounded_line(METRIC_PREFIX, payload)
        self._write_line(line)
        return payload

    def emit_script_metric(
        self,
        *,
        stage: str | None = None,
        stage_status: str | None = None,
        processed: int | None = None,
        written: int | None = None,
        errors: int | None = None,
        last_progress_at: float | None = None,
        custom: dict[str, int | float] | None = None,
        artifact_reports: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """无队列普通脚本轻量进度发射：仅 sample 必填，未上报项保持省略绝不补 0。"""
        with self._lock:
            self._sample_seq += 1
            sample = self._sample_seq
            self._metrics_started = True
        payload: dict[str, Any] = {"sample": sample}
        if isinstance(stage, str) and _SAFE_STAGE_RE.fullmatch(stage):
            payload["stage"] = stage
        if isinstance(stage_status, str) and stage_status in SCRIPT_STAGE_STATUSES:
            payload["stage_status"] = stage_status
        for name, val in (
            ("processed", processed),
            ("written", written),
            ("errors", errors),
        ):
            if val is not None and type(val) is int and 0 <= val <= 9223372036854775807:
                payload[name] = val
        if (
            last_progress_at is not None
            and type(last_progress_at) in (int, float)
            and math.isfinite(float(last_progress_at))
            and 0.0 < float(last_progress_at) < 253402300799.0
        ):
            payload["last_progress_at"] = round(float(last_progress_at), 3)
        if isinstance(custom, dict) and custom:
            clean_custom: dict[str, int | float] = {}
            for k, v in custom.items():
                if len(clean_custom) >= 16:
                    break
                if (
                    isinstance(k, str)
                    and _SAFE_STAGE_RE.fullmatch(k)
                    and not _CUSTOM_SENSITIVE_KEY_RE.search(k)
                    and type(v) in (int, float)
                    and math.isfinite(float(v))
                    and float(v) >= 0.0
                ):
                    clean_custom[k] = v
            if clean_custom:
                payload["custom"] = clean_custom
        if isinstance(artifact_reports, list) and artifact_reports:
            clean_reports: list[dict[str, Any]] = []
            seen_ids: set[str] = set()
            for item in artifact_reports:
                if len(clean_reports) >= 8:
                    break
                if not isinstance(item, dict):
                    continue
                aid = item.get("id")
                cnt = item.get("reported_records")
                if (
                    isinstance(aid, str)
                    and _SAFE_TOKEN_RE.fullmatch(aid)
                    and aid not in seen_ids
                    and type(cnt) is int
                    and 0 <= cnt <= 9223372036854775807
                ):
                    seen_ids.add(aid)
                    clean_reports.append({"id": aid, "reported_records": cnt})
            if clean_reports:
                payload["artifact_reports"] = clean_reports
        line = SCRIPT_METRIC_PREFIX + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        self._write_line(line)
        return payload

    def emit_field_quality(
        self,
        target: str,
        fields: list[dict[str, Any]],
        *,
        stage: str = "extract",
        sample_rate: float = 1.0,
        truncated: bool = False,
    ) -> dict[str, Any]:
        """发射严格分类的字段质量快照（遵守 6 项互斥计数守恒，0 与 False 计为合法值）。"""
        if not isinstance(target, str) or not _SAFE_TOKEN_RE.fullmatch(target):
            raise ValueError(f"无效的 target 标识: {target!r}")
        if stage not in QUALITY_STAGES:
            raise ValueError(f"无效的字段质量阶段: {stage!r}")
        rate = float(sample_rate)
        rounded_rate = round(rate, 4) if not (math.isnan(rate) or math.isinf(rate)) else 0.0
        if math.isnan(rate) or math.isinf(rate) or not 0.0 < rate <= 1.0 or rounded_rate <= 0.0:
            raise ValueError("sample_rate 必须在 [0.0001, 1] 区间内")
        bounded_fields = []
        for item in fields[:64]:
            if not isinstance(item, dict):
                continue
            fname = item.get("field")
            ftype = item.get("field_type", "any")
            if (
                not isinstance(fname, str)
                or not _SAFE_TOKEN_RE.fullmatch(fname)
                or ftype not in FIELD_TYPES
            ):
                continue
            counts = {}
            for k in (
                "total_records",
                "valid_count",
                "missing_count",
                "null_count",
                "empty_count",
                "type_error_count",
                "rule_error_count",
            ):
                v = item.get(k, 0)
                if type(v) is not int or v < 0:
                    raise ValueError(f"字段质量计数必须为非负整数: {fname}.{k}")
                counts[k] = v
            if (
                counts["valid_count"]
                + counts["missing_count"]
                + counts["null_count"]
                + counts["empty_count"]
                + counts["type_error_count"]
                + counts["rule_error_count"]
                != counts["total_records"]
            ):
                raise ValueError(f"字段质量六项计数之和必须等于 total_records: {fname}")
            bounded_fields.append({"field": fname, "field_type": ftype, **counts})
        is_truncated = bool(truncated) or len(fields) > 64
        payload = {
            "target": target,
            "stage": stage,
            "sample_rate": rounded_rate,
            "fields": bounded_fields,
            **({"truncated": True} if is_truncated else {}),
        }
        # 按每批 16 个字段分片发射，确保单行 JSON 远小于采集边界 MAX_LINE(8192B)。
        if not bounded_fields:
            self._write_line(
                FIELD_QUALITY_PREFIX + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
            )
        else:
            for start in range(0, len(bounded_fields), 16):
                chunk = bounded_fields[start : start + 16]
                chunk_payload = {
                    "target": target,
                    "stage": stage,
                    "sample_rate": rounded_rate,
                    "fields": chunk,
                    **({"truncated": True} if is_truncated and start == 0 else {}),
                }
                self._write_line(
                    FIELD_QUALITY_PREFIX
                    + json.dumps(chunk_payload, ensure_ascii=False, separators=(",", ":"))
                )
        return payload

    def emit_quality_sample(
        self,
        *,
        target: str,
        field: str,
        error_code: str,
        stage: str = "extract",
        parser: str | None = None,
        expected_type: str | None = None,
        actual_type: str | None = None,
        record_fingerprint: str | None = None,
        safe_hint: str | None = None,
    ) -> dict[str, Any]:
        """发射脱敏结构化异常样本摘要（严禁携带原始字段值、正文或凭据）。"""
        if not isinstance(target, str) or not _SAFE_TOKEN_RE.fullmatch(target):
            raise ValueError(f"无效的 target: {target!r}")
        if not isinstance(field, str) or not _SAFE_TOKEN_RE.fullmatch(field):
            raise ValueError(f"无效的 field: {field!r}")
        if stage not in QUALITY_STAGES or error_code not in SAMPLE_ERROR_CODES:
            raise ValueError("无效的 stage 或 error_code")
        fp = (
            record_fingerprint[:32]
            if isinstance(record_fingerprint, str) and re.fullmatch(r"[0-9a-fA-F:_-]{8,32}", record_fingerprint)
            else hashlib.sha256(f"{target}:{field}:{time.time_ns()}".encode()).hexdigest()[:16]
        )
        cleaned_hint = None
        if isinstance(safe_hint, str):
            normalized = " ".join(safe_hint.replace("\r", " ").replace("\n", " ").split())
            if normalized:
                cleaned_hint = _HINT_SECRET_RE.sub("[redacted]", normalized)[:128]
        payload: dict[str, Any] = {
            "target": target,
            "field": field,
            "stage": stage,
            "error_code": error_code,
            "record_fingerprint": fp,
        }
        if isinstance(parser, str) and _SAFE_TOKEN_RE.fullmatch(parser):
            payload["parser"] = parser
        if isinstance(expected_type, str) and _SAFE_TOKEN_RE.fullmatch(expected_type):
            payload["expected_type"] = expected_type[:24]
        if isinstance(actual_type, str) and _SAFE_TOKEN_RE.fullmatch(actual_type):
            payload["actual_type"] = actual_type[:24]
        if cleaned_hint:
            payload["safe_hint"] = cleaned_hint
        self._write_line(
            QUALITY_SAMPLE_PREFIX + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        )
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
            reserved = {
                "succeeded",
                "failed",
                "ready",
                "custom",
                "parse_errors",
                "retries",
                "avg_latency_ms",
                "p95_latency_ms",
                "items_extracted",
                "items_validated",
                "parsers",
            }
            extra = {
                k: v
                for k, v in data.items()
                if k not in reserved and type(v) is int and v >= 0
            }
            custom = data.get("custom") if isinstance(data.get("custom"), dict) else None
            parsers = data.get("parsers") if isinstance(data.get("parsers"), dict) else None
            self.emitter.emit_metric(
                succeeded=succeeded,
                failed=failed,
                ready=ready,
                extra_counts=extra or None,
                custom=custom,
                parse_errors=data.get("parse_errors"),
                retries=data.get("retries"),
                avg_latency_ms=data.get("avg_latency_ms"),
                p95_latency_ms=data.get("p95_latency_ms"),
                items_extracted=data.get("items_extracted"),
                items_validated=data.get("items_validated"),
                parsers=parsers,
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


@dataclass(frozen=True)
class FieldRule:
    """字段质量规则：显式区分 missing、null、类型错、空值与业务规则错，0/False 对数值和布尔类型严格合法。"""

    name: str
    field_type: str = "any"
    nullable: bool = False
    allow_empty: bool = False
    validator: Callable[[Any], bool] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not _SAFE_TOKEN_RE.fullmatch(self.name):
            raise ValueError(f"无效的字段名: {self.name!r}")
        if self.field_type not in FIELD_TYPES:
            raise ValueError(f"不支持的字段类型: {self.field_type!r}")


def _matches_field_type(field_type: str, value: Any) -> bool:
    if field_type == "any":
        return True
    if field_type == "boolean":
        return type(value) is bool
    if field_type == "integer":
        return type(value) is int
    if field_type == "number":
        return (
            type(value) in (int, float)
            and not math.isnan(float(value))
            and not math.isinf(float(value))
        )
    if field_type == "string":
        return type(value) is str
    if field_type == "array":
        return isinstance(value, (list, tuple))
    if field_type == "object":
        return isinstance(value, dict)
    return False


class FieldQualityTracker:
    """线程安全的严格字段质量统计器（支持抽样、硬上限截断与脱敏异常样本收集）。"""

    def __init__(
        self,
        target: str,
        rules: list[FieldRule] | tuple[FieldRule, ...],
        *,
        stage: str = "extract",
        sample_rate: float = 1.0,
        max_fields: int = 64,
        max_samples: int = 20,
        emitter: TelemetryEmitter | None = None,
    ):
        if not isinstance(target, str) or not _SAFE_TOKEN_RE.fullmatch(target):
            raise ValueError(f"无效的 target: {target!r}")
        if stage not in QUALITY_STAGES:
            raise ValueError(f"无效的 stage: {stage!r}")
        rate = float(sample_rate)
        rounded_rate = round(rate, 4) if not (math.isnan(rate) or math.isinf(rate)) else 0.0
        if math.isnan(rate) or math.isinf(rate) or not 0.0 < rate <= 1.0 or rounded_rate <= 0.0:
            raise ValueError("sample_rate 必须在 [0.0001, 1] 区间内")
        self.target = target
        self.stage = stage
        self.sample_rate = rounded_rate
        self.max_fields = max(1, min(64, int(max_fields)))
        self.max_samples = max(0, min(20, int(max_samples)))
        self.emitter = emitter
        self._lock = threading.Lock()
        self._rules: list[FieldRule] = list(rules[: self.max_fields])
        self._truncated_fields = len(rules) > self.max_fields
        self._stats: dict[str, dict[str, int]] = {
            r.name: {
                "total_records": 0,
                "valid_count": 0,
                "missing_count": 0,
                "null_count": 0,
                "empty_count": 0,
                "type_error_count": 0,
                "rule_error_count": 0,
            }
            for r in self._rules
        }
        self._samples: list[dict[str, Any]] = []
        self._emitted_sample_idx = 0

    def observe_record(
        self,
        record: dict[str, Any],
        *,
        parser: str | None = None,
        record_key: str | None = None,
        force_sample: bool = False,
    ) -> bool:
        """评估一条业务记录；若因抽样跳过返回 False。"""
        if not isinstance(record, dict):
            return False
        if not force_sample and self.sample_rate < 1.0 and random.random() >= self.sample_rate:
            return False
        fp_seed = record_key if isinstance(record_key, str) and record_key else f"{time.time_ns()}:{id(record)}"
        fp = hashlib.sha256(f"{self.target}:{fp_seed}".encode("utf-8", "replace")).hexdigest()[:16]

        with self._lock:
            for rule in self._rules:
                st = self._stats[rule.name]
                st["total_records"] += 1
                err_code: str | None = None
                expected_t: str | None = None
                actual_t: str | None = None
                hint: str | None = None

                if rule.name not in record:
                    st["missing_count"] += 1
                    err_code = "missing"
                    expected_t = rule.field_type
                else:
                    val = record[rule.name]
                    if val is None:
                        if rule.nullable:
                            st["valid_count"] += 1
                        else:
                            st["null_count"] += 1
                            err_code = "null_value"
                            expected_t = rule.field_type
                            actual_t = "NoneType"
                    elif not _matches_field_type(rule.field_type, val):
                        st["type_error_count"] += 1
                        err_code = "type_mismatch"
                        expected_t = rule.field_type
                        actual_t = type(val).__name__
                    elif (
                        not rule.allow_empty
                        and isinstance(val, (str, list, tuple, dict))
                        and (len(val.strip()) == 0 if isinstance(val, str) else len(val) == 0)
                    ):
                        st["empty_count"] += 1
                        err_code = "empty_value"
                        expected_t = rule.field_type
                        actual_t = type(val).__name__
                        hint = "len=0"
                    elif rule.validator is not None:
                        try:
                            passed = bool(rule.validator(val))
                        except Exception as exc:
                            passed = False
                            hint = f"validator:{type(exc).__name__}"
                        if passed:
                            st["valid_count"] += 1
                        else:
                            st["rule_error_count"] += 1
                            err_code = "rule_failed"
                            expected_t = rule.field_type
                            actual_t = type(val).__name__
                            hint = hint or "validator_rejected"
                    else:
                        st["valid_count"] += 1

                if err_code is not None and len(self._samples) < self.max_samples:
                    self._samples.append(
                        {
                            "target": self.target,
                            "field": rule.name,
                            "stage": self.stage,
                            "error_code": err_code,
                            "parser": parser,
                            "expected_type": expected_t,
                            "actual_type": actual_t,
                            "record_fingerprint": fp,
                            "safe_hint": hint,
                        }
                    )
        return True

    def snapshot(self) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {"field": r.name, "field_type": r.field_type, **self._stats[r.name]}
                for r in self._rules
            ]

    def samples(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(s) for s in self._samples]

    def flush(self, emitter: TelemetryEmitter | None = None) -> dict[str, Any]:
        target_emitter = emitter or self.emitter
        if target_emitter is None:
            raise ValueError("flush() 需要提供 TelemetryEmitter")
        fields = self.snapshot()
        with self._lock:
            pending_samples = self._samples[self._emitted_sample_idx :]
            self._emitted_sample_idx = len(self._samples)
        emitted = target_emitter.emit_field_quality(
            self.target,
            fields,
            stage=self.stage,
            sample_rate=self.sample_rate,
            truncated=self._truncated_fields,
        )
        for sample in pending_samples:
            target_emitter.emit_quality_sample(**sample)
        return emitted

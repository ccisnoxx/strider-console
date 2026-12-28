"""仅由本地 Supervisor 加载。管道排空不等待磁盘、Web 客户端或遥测处理。"""

import hashlib
import inspect
import json
import logging
import math
import os
import re
import subprocess
import time
from contextlib import ExitStack
from datetime import UTC, datetime
from queue import Full, Queue
from threading import Event, Lock, Thread, local

from strider.control import DockerExecutionBackend, LocalProcessExecutionBackend

from strider_console.profiles import (
    docker_resource_args,
    get_profile,
    merge_docker_args,
    validate_profile_overrides,
)
from strider_console.services.artifact_verifier import (
    CONTAINER_ARTIFACT_MOUNT,
    prepare_artifact_run_directory,
)
from strider_console.adapters.strider.sink_guard import guarded_environment, launch_directives
from strider_console.services.checkpoints import (
    CHECKPOINT_FILENAME,
    CONTAINER_CHECKPOINT_IN_MOUNT,
    CONTAINER_CHECKPOINT_OUT_MOUNT,
    prepare_checkpoint_directories,
    resolve_checkpoint_root,
)
from strider_console.services.logs import (
    Journal,
    directory,
    inspect_journal_state,
    read_journal_summary,
)

LOG = logging.getLogger(__name__)
MAX_LINE = 8192
STRUCTURED_EVENT_PREFIX = "strider.event "
STRUCTURED_METRIC_PREFIX = "strider.metric.json "
SCRIPT_METRIC_PREFIX = "strider.script_metric.json "
FIELD_QUALITY_PREFIX = "strider.field_quality.json "
QUALITY_SAMPLE_PREFIX = "strider.quality_sample.json "
SCRIPT_STAGE_STATUSES = frozenset({"running", "ok", "degraded", "failed"})
SAFE_KEY_RE = re.compile(r"[a-zA-Z][a-zA-Z0-9_.-]{0,47}")
SAFE_REF_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
SAFE_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}")
SENSITIVE_KEY_RE = re.compile(
    r"(?:pass|pwd|secret|token|key|auth|cookie|cred|dsn|uri|url|bearer|private|cert|signature)",
    re.IGNORECASE,
)
CUSTOM_METRIC_SENSITIVE_KEY_RE = re.compile(
    r"(?:pass|pwd|secret|token|cookie|cred|dsn|private|cert|signature"
    r"|api[_-]?key|apikey|access[_-]?key|accesskey|authorization|auth[_-]|[_-]auth$|^auth$)",
    re.IGNORECASE,
)
SECRET_VALUE_RE = re.compile(
    r"(?:"
    r"[a-zA-Z][a-zA-Z0-9+.-]*://\S+"
    r"|(?:Proxy-)?Authorization\s*:\s*(?:(?:Bearer|Basic|Digest|Token)\s+)?\S+"
    r"|Cookie\s*:\s*[^\s;]+(?:\s*;\s*[A-Za-z0-9_.-]+=[^\s;]+)*"
    r"|(?:Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{4,}"
    r"|eyJ[A-Za-z0-9_-]{10,}(?:\.[A-Za-z0-9_-]*)*"
    r"|[A-Za-z0-9_.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|credential|dsn)[A-Za-z0-9_.-]*\s*[:=]\s*(?:\"(?:\\.|[^\"])*\"|'(?:\\.|[^'])*'|\S+)"
    r")",
    re.IGNORECASE,
)
QUALITY_STAGES = frozenset({"extract", "validate", "commit"})
QUALITY_FIELD_TYPES = frozenset({"string", "integer", "number", "boolean", "array", "object", "any"})
SAMPLE_ERROR_CODES = frozenset(
    {"missing", "null_value", "empty_value", "type_mismatch", "rule_failed", "parse_exception"}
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
    except (ValueError, RecursionError):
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
    # 安全透传统一归属、排障追踪与证据关联引用（仅接受白名单安全标识，不替代权威证据）。
    for ref_key in (
        "project",
        "environment",
        "deployment",
        "node",
        "crawl_run_id",
        "execution_id",
        "control_run_id",
        "trace_id",
        "commit_id",
        "ticket_id",
        "evidence_ref",
    ):
        val = raw.get(ref_key)
        if isinstance(val, str) and SAFE_REF_RE.fullmatch(val):
            result[ref_key] = val
    return result


def _parse_structured_metric(text: str) -> tuple[int, dict] | None:
    if not text.startswith(STRUCTURED_METRIC_PREFIX):
        return None
    try:
        raw = json.loads(text[len(STRUCTURED_METRIC_PREFIX) :])
    except (ValueError, RecursionError):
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
    for key in ("parse_errors", "retries", "items_extracted", "items_validated"):
        if key in raw and type(raw[key]) is int and raw[key] >= 0:
            counts[key] = raw[key]
    for key in ("avg_latency_ms", "p95_latency_ms"):
        v = raw.get(key)
        if type(v) in (int, float) and not math.isnan(float(v)) and not math.isinf(float(v)) and float(v) >= 0:
            counts[key] = round(float(v), 3)
    if isinstance(raw.get("parsers"), dict):
        parsers = {}
        for pname, pstat in raw["parsers"].items():
            if len(parsers) >= 16:
                break
            if not isinstance(pname, str) or not SAFE_TOKEN_RE.fullmatch(pname) or not isinstance(pstat, dict):
                continue
            entry = {}
            for ck in ("succeeded", "errors", "items"):
                cv = pstat.get(ck)
                if type(cv) is int and cv >= 0:
                    entry[ck] = cv
            lat = pstat.get("avg_latency_ms")
            if (
                type(lat) in (int, float)
                and not math.isnan(float(lat))
                and not math.isinf(float(lat))
                and float(lat) >= 0
            ):
                entry["avg_latency_ms"] = round(float(lat), 3)
            if entry:
                parsers[pname] = entry
        if parsers:
            counts["parsers"] = parsers
    custom = {}
    if isinstance(raw.get("custom"), dict):
        for k, v in raw["custom"].items():
            if len(custom) >= 16:
                break
            if (
                isinstance(k, str)
                and SAFE_KEY_RE.fullmatch(k)
                and not CUSTOM_METRIC_SENSITIVE_KEY_RE.search(k)
                and type(v) in (int, float)
                and not math.isnan(float(v))
                and not math.isinf(float(v))
                and v >= 0
            ):
                custom[k] = v
    if custom:
        counts["custom"] = custom
    return sample, counts


def _parse_script_metric(text: str) -> tuple[int, dict] | None:
    if not text.startswith(SCRIPT_METRIC_PREFIX):
        return None
    try:
        raw = json.loads(text[len(SCRIPT_METRIC_PREFIX) :])
    except (ValueError, RecursionError):
        return None
    if not isinstance(raw, dict):
        return None
    sample = raw.get("sample")
    if type(sample) is not int or not 1 <= sample <= 9223372036854775807:
        return None
    out: dict = {}
    stage = raw.get("stage")
    if isinstance(stage, str) and SAFE_KEY_RE.fullmatch(stage):
        out["stage"] = stage
    stage_status = raw.get("stage_status")
    if isinstance(stage_status, str) and stage_status in SCRIPT_STAGE_STATUSES:
        out["stage_status"] = stage_status
    for key in ("processed", "written", "errors"):
        val = raw.get(key)
        if type(val) is int and 0 <= val <= 9223372036854775807:
            out[key] = val
    lpa = raw.get("last_progress_at")
    if (
        type(lpa) in (int, float)
        and math.isfinite(float(lpa))
        and 0.0 < float(lpa) < 253402300799.0
    ):
        out["last_progress_at"] = round(float(lpa), 3)
    custom = {}
    if isinstance(raw.get("custom"), dict):
        for k, v in raw["custom"].items():
            if len(custom) >= 16:
                break
            if (
                isinstance(k, str)
                and SAFE_KEY_RE.fullmatch(k)
                and not CUSTOM_METRIC_SENSITIVE_KEY_RE.search(k)
                and type(v) in (int, float)
                and math.isfinite(float(v))
                and v >= 0
            ):
                custom[k] = v
    if custom:
        out["custom"] = custom
    reports = []
    if isinstance(raw.get("artifact_reports"), list):
        seen_ids: set[str] = set()
        for item in raw["artifact_reports"]:
            if len(reports) >= 8:
                break
            if not isinstance(item, dict):
                continue
            aid = item.get("id")
            cnt = item.get("reported_records")
            if (
                isinstance(aid, str)
                and SAFE_TOKEN_RE.fullmatch(aid)
                and aid not in seen_ids
                and type(cnt) is int
                and 0 <= cnt <= 9223372036854775807
            ):
                seen_ids.add(aid)
                reports.append({"id": aid, "reported_records": cnt})
    if reports:
        out["artifact_reports"] = reports
    return sample, out


def _parse_field_quality(text: str) -> dict | None:
    if not text.startswith(FIELD_QUALITY_PREFIX):
        return None
    try:
        raw = json.loads(text[len(FIELD_QUALITY_PREFIX) :])
    except (ValueError, RecursionError):
        return None
    if not isinstance(raw, dict):
        return None
    target = raw.get("target")
    stage = raw.get("stage", "extract")
    sample_rate = raw.get("sample_rate", 1.0)
    raw_fields = raw.get("fields")
    rounded_rate = (
        round(float(sample_rate), 4)
        if type(sample_rate) in (int, float) and math.isfinite(float(sample_rate))
        else 0.0
    )
    if (
        not isinstance(target, str)
        or not SAFE_TOKEN_RE.fullmatch(target)
        or stage not in QUALITY_STAGES
        or type(sample_rate) not in (int, float)
        or not math.isfinite(float(sample_rate))
        or not 0.0 < float(sample_rate) <= 1.0
        or rounded_rate <= 0.0
        or not isinstance(raw_fields, list)
    ):
        return None
    parsed_fields = []
    truncated = bool(raw.get("truncated")) or len(raw_fields) > 64
    for item in raw_fields[:64]:
        if not isinstance(item, dict):
            continue
        fname = item.get("field")
        ftype = item.get("field_type", "any")
        if (
            not isinstance(fname, str)
            or not SAFE_TOKEN_RE.fullmatch(fname)
            or ftype not in QUALITY_FIELD_TYPES
        ):
            continue
        cnt = {}
        ok = True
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
                ok = False
                break
            cnt[k] = v
        if not ok:
            continue
        if (
            cnt["valid_count"]
            + cnt["missing_count"]
            + cnt["null_count"]
            + cnt["empty_count"]
            + cnt["type_error_count"]
            + cnt["rule_error_count"]
            != cnt["total_records"]
        ):
            continue
        parsed_fields.append(
            {
                "target_name": target,
                "field_name": fname,
                "field_type": ftype,
                "stage": stage,
                "sample_rate": rounded_rate,
                **cnt,
            }
        )
    return {"fields": parsed_fields, "truncated": truncated}


def _parse_quality_sample(text: str) -> dict | None:
    if not text.startswith(QUALITY_SAMPLE_PREFIX):
        return None
    try:
        raw = json.loads(text[len(QUALITY_SAMPLE_PREFIX) :])
    except ValueError:
        return None
    if not isinstance(raw, dict):
        return None
    target = raw.get("target")
    field = raw.get("field")
    stage = raw.get("stage", "extract")
    error_code = raw.get("error_code")
    fp = raw.get("record_fingerprint")
    if (
        not isinstance(target, str)
        or not SAFE_TOKEN_RE.fullmatch(target)
        or not isinstance(field, str)
        or not SAFE_TOKEN_RE.fullmatch(field)
        or stage not in QUALITY_STAGES
        or error_code not in SAMPLE_ERROR_CODES
        or not isinstance(fp, str)
        or not re.fullmatch(r"[0-9a-fA-F:_-]{8,32}", fp)
    ):
        return None
    out: dict = {
        "target_name": target,
        "field_name": field,
        "stage": stage,
        "error_code": error_code,
        "record_fingerprint": fp[:32],
    }
    parser = raw.get("parser")
    if isinstance(parser, str) and SAFE_TOKEN_RE.fullmatch(parser):
        out["parser_name"] = parser
    for tk in ("expected_type", "actual_type"):
        tv = raw.get(tk)
        if isinstance(tv, str) and SAFE_TOKEN_RE.fullmatch(tv):
            out[tk] = tv[:24]
    hint = raw.get("safe_hint")
    if isinstance(hint, str) and hint.strip() and hint.isprintable():
        out["safe_hint"] = _redact_text(hint.replace("\r", " ").replace("\n", " "), max_len=128)
    return out


class RunTelemetrySummary:
    """采集边界内维护的有界运行遥测摘要（<=64 字段、<=20 样本、<=16 自定义指标与解析器）。"""

    def __init__(self, initial: dict | None = None) -> None:
        self.latest_metric: dict | None = None
        self.latest_script_metric: dict | None = None
        self.last_metric_at: float | None = None
        self.field_quality: dict[tuple[str, str, str], dict] = {}
        self.samples: list[dict] = []
        self.has_gaps: bool = False
        self.truncated: bool = False
        self._dirty: bool = False
        self._last_flush_at: float = 0.0
        if isinstance(initial, dict):
            self.load_from(initial)

    def load_from(self, data: dict | None) -> None:
        """节点重启 reattach 时回载已有 summary.json，避免续采刷新覆盖历史字段质量与样本。"""
        if not isinstance(data, dict):
            return
        if isinstance(data.get("metric"), dict):
            self.latest_metric = dict(data["metric"])
        if isinstance(data.get("script_metric"), dict):
            self.latest_script_metric = dict(data["script_metric"])
        if type(data.get("last_metric_at")) in (int, float) and math.isfinite(float(data["last_metric_at"])):
            self.last_metric_at = float(data["last_metric_at"])
        self.has_gaps = bool(data.get("has_gaps"))
        self.truncated = bool(data.get("truncated"))
        for item in data.get("field_quality") or []:
            if not isinstance(item, dict) or len(self.field_quality) >= 64:
                continue
            tname = item.get("target_name")
            fname = item.get("field_name")
            stage = item.get("stage")
            if isinstance(tname, str) and isinstance(fname, str) and stage in QUALITY_STAGES:
                self.field_quality[(tname, fname, stage)] = dict(item)
        for sample in data.get("samples") or []:
            if len(self.samples) >= 20:
                break
            if isinstance(sample, dict):
                self.samples.append(dict(sample))

    def record_metric(self, counts: dict, observed_at: float) -> None:
        self.latest_metric = dict(counts)
        self.last_metric_at = float(observed_at)
        self._dirty = True

    def record_script_metric(self, payload: dict, observed_at: float) -> None:
        self.latest_script_metric = dict(payload)
        self.last_metric_at = float(observed_at)
        self._dirty = True

    def record_field_quality(self, parsed: dict) -> None:
        if parsed.get("truncated"):
            self.truncated = True
        for item in parsed.get("fields", []):
            key = (item["target_name"], item["field_name"], item["stage"])
            if key not in self.field_quality and len(self.field_quality) >= 64:
                self.truncated = True
                continue
            self.field_quality[key] = item
            self._dirty = True

    def record_sample(self, sample: dict, observed_at: float) -> None:
        if len(self.samples) >= 20:
            self.truncated = True
            return
        self.samples.append({**sample, "occurred_at": float(observed_at)})
        self._dirty = True

    def mark_gap(self) -> None:
        self.has_gaps = True
        self._dirty = True

    def should_flush(self, now: float, *, force: bool = False) -> bool:
        if not self._dirty:
            return False
        if force:
            return True
        return (now - self._last_flush_at) >= 10.0

    def export(self, now: float) -> dict:
        self._dirty = False
        self._last_flush_at = float(now)
        return {
            "schema_version": 2,
            "updated_at": float(now),
            "last_metric_at": self.last_metric_at,
            "has_gaps": self.has_gaps,
            "truncated": self.truncated,
            "metric": self.latest_metric,
            "script_metric": self.latest_script_metric,
            "field_quality": list(self.field_quality.values()),
            "samples": list(self.samples),
        }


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


_DOCKER_CLI_DIAGNOSTICS = (
    ("configured logging driver does not support reading", "docker_logs: logging driver does not support reading"),
    ("Error: No such container", "docker_logs: container not found"),
    ("Cannot connect to the Docker daemon", "docker_logs: docker daemon unreachable"),
    ("permission denied while trying to connect to the Docker daemon", "docker_logs: docker daemon permission denied"),
    ("failed to connect to the docker API", "docker_logs: docker API unreachable"),
    ("Error response from daemon:", "docker_logs: daemon error"),
)


def _docker_cli_diagnostic(text: str) -> str | None:
    """将已知 Docker CLI 诊断文本安全投影，与容器业务 stderr 区分开且绝不泄露敏感正文。"""
    for marker, projected in _DOCKER_CLI_DIAGNOSTICS:
        if marker in text:
            return projected
    return None


_DOCKER_TS_RE = re.compile(
    rb"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2}) (.*)$",
    re.DOTALL,
)


def _parse_docker_timestamp_line(line: bytes) -> tuple[str | None, int | None, bytes]:
    """解析 docker logs --timestamps 前缀的 RFC3339Nano 源时间，返回 (规范 UTC 字符串, 纳秒时间戳, 原始正文)。"""
    match = _DOCKER_TS_RE.match(line)
    if not match:
        return None, None, line
    base_bytes, frac_bytes, tz_bytes, body = match.groups()
    base_str = base_bytes.decode("ascii")
    tz_str = tz_bytes.decode("ascii")
    try:
        dt = datetime.fromisoformat(base_str + ("+00:00" if tz_str == "Z" else tz_str))
    except ValueError:
        return None, None, line
    dt_utc = dt.astimezone(UTC)
    sec = int(dt_utc.timestamp())
    frac_str = (frac_bytes.decode("ascii") if frac_bytes else "").ljust(9, "0")[:9]
    ns = sec * 1_000_000_000 + int(frac_str)
    canonical = dt_utc.strftime("%Y-%m-%dT%H:%M:%S") + f".{frac_str}Z"
    return canonical, ns, body


def _source_fingerprint(channel: str, source_ts_ns: int | None, payload: bytes) -> str:
    """生成不含明文凭据的稳定源日志指纹，用于重启重叠窗口去重。"""
    h = hashlib.sha256()
    h.update(channel.encode("ascii", "replace"))
    h.update(b"\x00")
    h.update(str(source_ts_ns if source_ts_ns is not None else "").encode("ascii"))
    h.update(b"\x00")
    h.update(payload.rstrip(b"\r\n"))
    return h.hexdigest()[:32]


class TelemetryStats:
    """长生命周期节点采集统计：活跃运行基线随生命周期保留，已结束运行单独进入有界去重历史。"""

    def __init__(self, *, max_tracked_runs: int = 2048):
        self._lock = Lock()
        self._max_tracked = max(16, int(max_tracked_runs))
        self.dropped_by_stream: dict[str, int] = {"stdout": 0, "stderr": 0}
        self.write_failed_total: int = 0
        self.collector_interrupted_total: int = 0
        self.last_sample_timestamp: float | None = None
        self.worker_requests_succeeded_total: int = 0
        self.worker_requests_failed_total: int = 0
        self._active_worker_counts: dict[tuple[str, int], tuple[int, int]] = {}
        self._finished_worker_counts: dict[tuple[str, int], tuple[int, int]] = {}

    def record_dropped(self, stream: str, count: int) -> None:
        if count <= 0:
            return
        with self._lock:
            self.dropped_by_stream[stream] = self.dropped_by_stream.get(stream, 0) + int(count)

    def record_write_failed(self, count: int = 1) -> None:
        if count <= 0:
            return
        with self._lock:
            self.write_failed_total += int(count)

    def record_interrupted(self) -> None:
        with self._lock:
            self.collector_interrupted_total += 1

    def register_run(
        self,
        run_key: tuple[str, int],
        *,
        initial_succeeded: int = 0,
        initial_failed: int = 0,
    ) -> None:
        """登记活跃运行基线；在运行结束前绝不因短任务周转被淘汰。"""
        with self._lock:
            prev = self._active_worker_counts.get(run_key)
            if prev is None:
                prev = self._finished_worker_counts.pop(run_key, (0, 0))
            self._active_worker_counts[run_key] = (
                max(prev[0], max(0, int(initial_succeeded))),
                max(prev[1], max(0, int(initial_failed))),
            )

    def finish_run(self, run_key: tuple[str, int]) -> None:
        """将已结束或断开的运行基线转入有界历史去重缓存（LRU 淘汰）。"""
        with self._lock:
            counts = self._active_worker_counts.pop(run_key, None)
            if counts is None:
                return
            self._finished_worker_counts.pop(run_key, None)
            self._finished_worker_counts[run_key] = counts
            while len(self._finished_worker_counts) > self._max_tracked:
                oldest = next(iter(self._finished_worker_counts))
                if oldest == run_key:
                    break
                self._finished_worker_counts.pop(oldest, None)

    def record_metric_sample(
        self,
        run_key: tuple[str, int],
        *,
        succeeded: int,
        failed: int,
        observed_at: float,
        active: bool | None = None,
    ) -> None:
        """按 (control_run_id, owner_epoch) 计算非负增量，活跃基线独立于历史淘汰缓存。"""
        with self._lock:
            if self.last_sample_timestamp is None or observed_at > self.last_sample_timestamp:
                self.last_sample_timestamp = float(observed_at)
            in_active = run_key in self._active_worker_counts
            if in_active or active is True:
                prev_s, prev_f = (
                    self._active_worker_counts[run_key]
                    if in_active
                    else self._finished_worker_counts.pop(run_key, (0, 0))
                )
                if succeeded > prev_s:
                    self.worker_requests_succeeded_total += succeeded - prev_s
                    prev_s = succeeded
                if failed > prev_f:
                    self.worker_requests_failed_total += failed - prev_f
                    prev_f = failed
                self._active_worker_counts[run_key] = (prev_s, prev_f)
                return

            prev_s, prev_f = self._finished_worker_counts.pop(run_key, (0, 0))
            if succeeded > prev_s:
                self.worker_requests_succeeded_total += succeeded - prev_s
                prev_s = succeeded
            if failed > prev_f:
                self.worker_requests_failed_total += failed - prev_f
                prev_f = failed
            self._finished_worker_counts[run_key] = (prev_s, prev_f)
            while len(self._finished_worker_counts) > self._max_tracked:
                oldest = next(iter(self._finished_worker_counts))
                if oldest == run_key:
                    break
                self._finished_worker_counts.pop(oldest, None)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "dropped_by_stream": dict(self.dropped_by_stream),
                "write_failed_total": self.write_failed_total,
                "collector_interrupted_total": self.collector_interrupted_total,
                "last_sample_timestamp": self.last_sample_timestamp,
                "worker_requests_succeeded_total": self.worker_requests_succeeded_total,
                "worker_requests_failed_total": self.worker_requests_failed_total,
                "active_tracked_runs": len(self._active_worker_counts),
                "finished_tracked_runs": len(self._finished_worker_counts),
            }


class Capture:
    def __init__(
        self,
        journal,
        capacity,
        *,
        execution_id=None,
        owner_epoch=None,
        control_run_id: str | None = None,
        collector_source: str | None = None,
        initial_event_seq: int = 0,
        initial_metric_sequence: int = 0,
        initial_metric_counts: tuple[int, int] | None = None,
        stats: TelemetryStats | None = None,
        parse_docker_timestamps: bool = False,
        resume_floor_ns: int | None = None,
        resume_seen_fingerprints: dict[str, int] | None = None,
        initial_summary: dict | None = None,
    ):
        self.journal = journal
        self.queue = Queue(maxsize=capacity)
        self.done = Event()
        self.sequence = max(0, int(initial_metric_sequence))
        self.event_seq = max(0, int(initial_event_seq))
        self.metrics_active = False
        self.execution_id = execution_id
        self.owner_epoch = owner_epoch
        self.control_run_id = control_run_id
        self.collector_source = collector_source
        self.stats = stats
        self.parse_docker_timestamps = bool(parse_docker_timestamps)
        self._resume_floor_ns = resume_floor_ns
        self._resume_seen_fps: dict[str, int] = dict(resume_seen_fingerprints or {})
        self._initial_metric_counts = initial_metric_counts
        self.summary = RunTelemetrySummary(initial_summary)
        if hasattr(self.journal, "set_identity"):
            self.journal.set_identity(
                {
                    "control_run_id": control_run_id,
                    "execution_id": execution_id,
                    "owner_epoch": owner_epoch,
                }
            )

    def _run_key(self) -> tuple[str, int]:
        return (self.control_run_id or self.execution_id or "unknown", int(self.owner_epoch or 0))

    def _emit(self, payload: dict) -> None:
        self.event_seq += 1
        enriched = {**payload, "seq": self.event_seq}
        if "ts_ns" not in enriched:
            if type(enriched.get("source_ts_ns")) is int:
                enriched["ts_ns"] = enriched["source_ts_ns"]
            elif type(enriched.get("at")) in (int, float):
                enriched["ts_ns"] = int(float(enriched["at"]) * 1_000_000_000)
        # 采集边界必须强制覆盖运行身份，严禁允许 Worker stdout 伪造控制 ID/代次跨运行注入 Loki。
        if self.control_run_id is not None:
            enriched["control_run_id"] = self.control_run_id
        if self.execution_id is not None:
            enriched["execution_id"] = self.execution_id
        if self.owner_epoch is not None:
            enriched["owner_epoch"] = self.owner_epoch
        failed_before = getattr(self.journal, "failed_total", self.journal.failed)
        self.journal.emit(enriched)
        failed_after = getattr(self.journal, "failed_total", self.journal.failed)
        if self.stats is not None and failed_after > failed_before:
            self.stats.record_write_failed(failed_after - failed_before)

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
                        payload_part = (
                            _parse_docker_timestamp_line(line)[2]
                            if self.parse_docker_timestamps
                            else line
                        )
                        if channel == "stdout" and payload_part.startswith(
                            (
                                b"strider.metric",
                                b"strider.script_metric.json ",
                                b"strider.field_quality.json ",
                                b"strider.quality_sample.json ",
                            )
                        ):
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
            self.summary.mark_gap()
            self._emit(
                {
                    **base,
                    "type": "gap",
                    "reason": "metrics_missing",
                    "count": missing,
                    "permanent": True,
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
            obs_ts = base.get("observed_at", base.get("at", time.time()))
            self.summary.record_metric(counts, obs_ts)
            if hasattr(self.journal, "write_summary") and self.summary.should_flush(obs_ts):
                self.journal.write_summary(self.summary.export(obs_ts))
            if self.stats is not None:
                self.stats.record_metric_sample(
                    self._run_key(),
                    succeeded=counts["succeeded"],
                    failed=counts["failed"],
                    observed_at=obs_ts,
                    active=True,
                )

    def _emit_script_metric_sample(self, base: dict, current: int, payload: dict) -> None:
        missing = current - self.sequence - 1
        if missing > 0:
            self.summary.mark_gap()
            self._emit(
                {
                    **base,
                    "type": "gap",
                    "reason": "metrics_missing",
                    "count": missing,
                    "permanent": True,
                }
            )
        if current > self.sequence:
            self.metrics_active = True
            self.sequence = current
            self._emit(
                {
                    **base,
                    "type": "script_metric",
                    "sample": current,
                    **payload,
                }
            )
            obs_ts = base.get("observed_at", base.get("at", time.time()))
            self.summary.record_script_metric(payload, obs_ts)
            if hasattr(self.journal, "write_summary") and self.summary.should_flush(obs_ts):
                self.journal.write_summary(self.summary.export(obs_ts))

    def record(self, channel, line, observed):
        if not line:
            if channel == "stdout":
                self.summary.mark_gap()
            self._emit(
                {
                    "stream": channel,
                    "at": observed,
                    "observed_at": observed,
                    "type": "gap",
                    "reason": "line_too_long",
                    "permanent": True,
                }
            )
            return

        source_ts = None
        source_ts_ns = None
        payload = line
        if self.parse_docker_timestamps:
            source_ts, source_ts_ns, payload = _parse_docker_timestamp_line(line)

        fp = _source_fingerprint(channel, source_ts_ns, payload)
        if self._resume_floor_ns is not None and source_ts_ns is not None:
            if source_ts_ns < self._resume_floor_ns:
                return
            seen_left = self._resume_seen_fps.get(fp, 0)
            if seen_left > 0:
                if seen_left == 1:
                    self._resume_seen_fps.pop(fp, None)
                else:
                    self._resume_seen_fps[fp] = seen_left - 1
                return
        elif self._resume_seen_fps and fp in self._resume_seen_fps:
            seen_left = self._resume_seen_fps[fp]
            if seen_left <= 1:
                self._resume_seen_fps.pop(fp, None)
            else:
                self._resume_seen_fps[fp] = seen_left - 1
            return

        base = {
            "stream": channel,
            "at": (source_ts_ns / 1_000_000_000) if source_ts_ns is not None else observed,
            "observed_at": observed,
            "source_fp": fp,
        }
        if source_ts is not None and source_ts_ns is not None:
            base["source_ts"] = source_ts
            base["source_ts_ns"] = source_ts_ns

        text = payload.rstrip(b"\r\n").decode("utf-8", "replace")
        if channel == "stdout":
            if text == "strider.metrics.start":
                self.metrics_active = True
                return
            if text == "strider.metrics.unavailable":
                self.summary.mark_gap()
                self._emit({**base, "type": "gap", "reason": "metrics_unavailable"})
                return
            fq = _parse_field_quality(text)
            if fq is not None:
                self.summary.record_field_quality(fq)
                if hasattr(self.journal, "write_summary") and self.summary.should_flush(observed):
                    self.journal.write_summary(self.summary.export(observed))
                return
            qs = _parse_quality_sample(text)
            if qs is not None:
                self.summary.record_sample(qs, observed)
                if hasattr(self.journal, "write_summary") and self.summary.should_flush(observed):
                    self.journal.write_summary(self.summary.export(observed))
                return
            script_metric = _parse_script_metric(text)
            if script_metric is not None:
                sample_num, sm_payload = script_metric
                self._emit_script_metric_sample(base, sample_num, sm_payload)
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
                    self.summary.mark_gap()
                    self._emit(
                        {
                            **base,
                            "type": "gap",
                            "reason": "metrics_missing",
                            "count": missing,
                            "permanent": True,
                        }
                    )
                if ended:
                    self.metrics_active = False
                elif current > self.sequence:
                    self.metrics_active = True
                    self.sequence = current
                    values = (sample[2] or "").split()
                    if len(values) not in (3, len(METRIC_FIELDS)):
                        self.summary.mark_gap()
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
                    if self.stats is not None:
                        self.stats.record_metric_sample(
                            self._run_key(),
                            succeeded=counts["succeeded"],
                            failed=counts["failed"],
                            observed_at=base.get("observed_at", base.get("at", time.time())),
                            active=True,
                        )
                return
        if channel == "stderr" and self.collector_source == "docker_logs":
            cli_diag = _docker_cli_diagnostic(text)
            if cli_diag is not None:
                self._emit(
                    {
                        "stream": "collector",
                        "source": "docker_cli",
                        "at": observed,
                        "observed_at": observed,
                        "type": "log",
                        "message": cli_diag,
                    }
                )
                return
        structured = _parse_structured_event(text)
        if structured is not None:
            self._emit({**base, "type": "log", **structured})
            return
        self._emit({**base, "type": "log", "message": _safe_log(text)})

    def persist(self, *, on_open=None, finalize=None):
        run_key = self._run_key()
        if self.stats is not None:
            init_s, init_f = self._initial_metric_counts or (0, 0)
            self.stats.register_run(run_key, initial_succeeded=init_s, initial_failed=init_f)
        try:
            with self.journal.writing():
                if on_open is not None:
                    on_open(self)
                active = 2
                while active:
                    channel, line, dropped, metrics_lost, observed = self.queue.get()
                    if dropped:
                        if channel == "stdout" or metrics_lost:
                            self.summary.mark_gap()
                        if self.stats is not None:
                            self.stats.record_dropped(channel, dropped)
                        self._emit(
                            {
                                "type": "gap",
                                "reason": "backpressure",
                                "count": dropped,
                                "metrics_lost": metrics_lost,
                                "permanent": True,
                                "stream": channel,
                                "at": observed,
                                "observed_at": observed,
                            }
                        )
                    if line is None:
                        active -= 1
                    else:
                        self.record(channel, line, observed)
                if self.metrics_active:
                    now_ts = time.time()
                    self.summary.mark_gap()
                    self._emit(
                        {
                            "type": "gap",
                            "reason": "metrics_interrupted",
                            "permanent": True,
                            "at": now_ts,
                            "observed_at": now_ts,
                        }
                    )
                if finalize is None:
                    self._emit({"type": "end"})
                else:
                    finalize(self)
                if hasattr(self.journal, "write_summary") and self.summary.should_flush(
                    time.time(), force=True
                ):
                    self.journal.write_summary(self.summary.export(time.time()))
        finally:
            if self.stats is not None:
                self.stats.finish_run(run_key)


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
        artifact_root=None,
        artifact_targets=None,
        checkpoint_root=None,
        checkpoint_targets=None,
        directive_resolver=None,
    ):
        super().__init__(python_executable=python_executable)
        if segment_bytes < 512 or keep < 1 or capacity < 1:
            raise ValueError("日志分段、保留数或队列容量无效")
        self.root = root
        self.segment_bytes = segment_bytes
        self.keep = keep
        self.capacity = capacity
        self.artifact_root = artifact_root
        self._artifact_targets = frozenset(artifact_targets or ())
        self.checkpoint_root = checkpoint_root
        self._checkpoint_targets = frozenset(checkpoint_targets or ())
        self._directive_resolver = directive_resolver
        self._lock = Lock()
        self._writers = set()

    def _persist(self, capture):
        try:
            capture.persist()
        except OSError as exc:
            LOG.error("实例日志存储不可用：%s", type(exc).__name__)
        finally:
            capture.journal.release_reservation()
            capture.done.set()
            with self._lock:
                self._writers.discard(capture)

    def spawn(self, *, run_id, owner_epoch, **kwargs):
        spawn_kwargs = dict(kwargs)
        art_root = self.artifact_root or os.environ.get("CONSOLE_ARTIFACT_ROOT")
        target_spec = spawn_kwargs.get("target")
        merged_env = dict(spawn_kwargs.get("env") or {})
        env_changed = False
        directives = launch_directives(self._directive_resolver, run_id, spawn_kwargs)
        if guard := guarded_environment(spawn_kwargs, directives):
            merged_env.update(guard)
            env_changed = True
        if isinstance(directives, dict):
            if directives.get("dry_run") is True:
                merged_env["STRIDER_DRY_RUN"] = "1"
                env_changed = True
                if type(directives.get("timeout_seconds")) is int:
                    merged_env["STRIDER_DRY_RUN_TIMEOUT_SECONDS"] = str(
                        directives["timeout_seconds"]
                    )
        if art_root and target_spec in self._artifact_targets:
            run_art_dir = prepare_artifact_run_directory(art_root, run_id, int(owner_epoch))
            merged_env["STRIDER_ARTIFACT_DIR"] = str(run_art_dir)
            env_changed = True
        cp_in = (
            directives.get("checkpoint_in")
            if isinstance(directives, dict)
            else None
        )
        if target_spec in self._checkpoint_targets or cp_in is not None:
            cp_root = resolve_checkpoint_root(
                self.checkpoint_root, artifact_root=art_root
            )
            if cp_root is None:
                if cp_in is not None:
                    raise RuntimeError("checkpoint_root_unconfigured")
            else:
                in_dir, out_dir = prepare_checkpoint_directories(
                    cp_root,
                    run_id,
                    int(owner_epoch),
                    checkpoint_in=cp_in,
                )
                merged_env["STRIDER_CHECKPOINT_OUT"] = str(out_dir / CHECKPOINT_FILENAME)
                if in_dir is not None:
                    merged_env["STRIDER_CHECKPOINT_IN"] = str(in_dir / CHECKPOINT_FILENAME)
                env_changed = True
        if env_changed:
            spawn_kwargs["env"] = merged_env

        path = directory(self.root, run_id, owner_epoch)
        journal = Journal(path, self.segment_bytes, self.keep)
        journal.reserve()
        capture = Capture(
            journal,
            self.capacity,
            owner_epoch=owner_epoch,
            control_run_id=run_id,
        )
        started = False
        try:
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
                    started = True
                    self._writers.add(capture)

                def output(rid, epoch, channel):
                    if (rid, epoch) != (run_id, owner_epoch):
                        raise ValueError("实例身份不匹配")
                    return sinks[channel]

                try:
                    backend = LocalProcessExecutionBackend(
                        python_executable=self.python_executable, output_factory=output
                    )
                except TypeError:
                    # Strider 1.0.0a2 removed output_factory from the constructor.
                    backend = LocalProcessExecutionBackend(python_executable=self.python_executable)
                return backend.spawn(run_id=run_id, owner_epoch=owner_epoch, **spawn_kwargs)
        finally:
            if not started:
                journal.release_reservation()

    def flush(self, timeout=3):
        """停止 Supervisor 后等待日志落盘。不得用此结果推断 Worker 已退出。"""
        deadline = time.monotonic() + timeout
        with self._lock:
            pending = list(self._writers)
        for capture in pending:
            capture.thread.join(max(0, deadline - time.monotonic()))
        return not any(c.thread.is_alive() for c in pending)


def _accepts_three_positional(fn) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return True
    positional = 0
    for param in sig.parameters.values():
        if param.kind == inspect.Parameter.VAR_POSITIONAL:
            return True
        if param.kind in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        ):
            positional += 1
    return positional >= 3


def adapt_strider_command_runner(runner):
    """将自定义 1 参数测试桩或 Strider 标准 3 参数 CommandRunner 统一为 (argv, input_bytes, timeout) 契约。"""
    if runner is None or _accepts_three_positional(runner):
        return runner

    def _adapted(argv, _input_bytes=None, _timeout=None):
        return runner(argv)

    return _adapted


def invoke_docker_command_runner(runner, cmd: list[str], *, input_bytes: bytes | None = None, timeout: float = 5.0):
    """按 Strider 标准 3 参数契约调用 command_runner，同时兼容 1 参数测试桩。"""
    if _accepts_three_positional(runner):
        return runner(cmd, input_bytes, timeout)
    return runner(cmd)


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
        expected_image_id: str | None = None,
        verify_container_image: bool = False,
        profile_resolver=None,
        seed_profile_resolver=None,
        profile_overrides: dict | None = None,
        artifact_root=None,
        artifact_targets=None,
        checkpoint_root=None,
        checkpoint_targets=None,
        directive_resolver=None,
        init_targets=None,
        secret_provider_mounts=None,
        **kwargs,
    ):
        self._tls_extra_args = local()
        self._base_extra_run_args: tuple[str, ...] = ()
        raw_runner = kwargs.get("command_runner")
        adapted_runner = adapt_strider_command_runner(raw_runner)
        if raw_runner is not None:
            kwargs = {**kwargs, "command_runner": adapted_runner}
        super().__init__(image, **kwargs)
        if segment_bytes < 512 or keep < 1 or capacity < 1:
            raise ValueError("日志分段、保留数或队列容量无效")
        self.log_root = log_root
        self.node_id = node_id
        self.segment_bytes = segment_bytes
        self.keep = keep
        self.capacity = capacity
        self._log_stream_factory = log_stream_factory
        self._audit_command_runner = adapted_runner
        self.expected_image_id = expected_image_id
        self.verify_container_image = bool(verify_container_image)
        self._profile_resolver = profile_resolver
        self._seed_profile_resolver = seed_profile_resolver
        self._profile_overrides = validate_profile_overrides(profile_overrides)
        self.artifact_root = artifact_root
        self._artifact_targets = frozenset(artifact_targets or ())
        self.checkpoint_root = checkpoint_root
        self._checkpoint_targets = frozenset(checkpoint_targets or ())
        self._directive_resolver = directive_resolver
        self._init_targets = frozenset(init_targets or ())
        self._secret_provider_mounts = tuple(secret_provider_mounts or ())
        for mount in self._secret_provider_mounts:
            if (
                not isinstance(mount, (tuple, list))
                or len(mount) != 2
                or not all(isinstance(path, str) and path.startswith("/") for path in mount)
                or any(any(ch.isspace() for ch in path) or "," in path for path in mount)
            ):
                raise ValueError("secret_provider_mounts must contain safe absolute source/target paths")
        self._lock = Lock()
        self._writers: set[Capture] = set()
        self._attached: set[tuple[str, int]] = set()
        self.telemetry_stats = TelemetryStats()

    @property
    def extra_run_args(self) -> tuple[str, ...]:
        tls = getattr(self, "_tls_extra_args", None)
        if tls is not None:
            override = getattr(tls, "value", None)
            if override is not None:
                return override
        return getattr(self, "_base_extra_run_args", ())

    @extra_run_args.setter
    def extra_run_args(self, value) -> None:
        self._base_extra_run_args = tuple(value)

    def _inspect_container_image(self, container_ref: str) -> str | None:
        container = container_ref.removeprefix("docker:")
        cmd = [self.docker_bin, "inspect", "--format", "{{.Image}}", container]
        try:
            if callable(self._audit_command_runner):
                proc = self._audit_command_runner(cmd, None, 3.0)
            else:
                proc = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    timeout=3.0,
                    check=False,
                )
            if getattr(proc, "returncode", 1) == 0:
                out = str(getattr(proc, "stdout", "") or "").strip()
                if out:
                    return out.splitlines()[0].strip()
        except Exception as exc:
            LOG.warning("核验容器实际镜像 ID 失败 %s: %s", container_ref, type(exc).__name__)
        return None

    def telemetry_snapshot(self) -> dict:
        return self.telemetry_stats.snapshot()

    @property
    def active_collectors(self) -> int:
        with self._lock:
            return len(self._writers)

    def active_run_keys(self) -> set[tuple[str, int]]:
        with self._lock:
            return {
                (c.control_run_id, int(c.owner_epoch))
                for c in self._writers
                if c.control_run_id and c.owner_epoch is not None
            }

    def _open_container_streams(self, container_ref: str, *, since: str | int | None = None):
        if self._log_stream_factory is not None:
            if since is not None:
                try:
                    return self._log_stream_factory(container_ref, since=since)
                except TypeError:
                    return self._log_stream_factory(container_ref)
            return self._log_stream_factory(container_ref)
        container = container_ref.removeprefix("docker:")
        cmd = [self.docker_bin, "logs", "--follow", "--timestamps"]
        if since is not None:
            cmd.extend(["--since", str(since)])
        cmd.append(container)
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        return proc, proc.stdout, proc.stderr

    def _collect(
        self,
        capture: Capture,
        container_ref: str,
        *,
        attach_key: tuple[str, int] | None = None,
        since: str | int | None = None,
        reattached: bool = False,
        verify_image_id: str | None = None,
    ) -> None:
        proc = None
        try:
            opened = self._open_container_streams(container_ref, since=since)
            if len(opened) == 3:
                proc, stdout_pipe, stderr_pipe = opened
            else:
                stdout_pipe, stderr_pipe = opened
            t_out = Thread(target=capture.drain, args=("stdout", stdout_pipe), daemon=True)
            t_err = Thread(target=capture.drain, args=("stderr", stderr_pipe), daemon=True)
            t_out.start()
            t_err.start()
            container_image_audit: tuple[str | None, str] | None = None
            if verify_image_id is not None:
                actual_img = self._inspect_container_image(container_ref)
                container_image_audit = (actual_img, verify_image_id)

            def _on_open(cap: Capture) -> None:
                if container_image_audit is not None:
                    actual_img, expected_img = container_image_audit
                    now_ts = time.time()
                    matched = actual_img == expected_img
                    cap._emit(
                        {
                            "type": "log" if matched else "gap",
                            "stream": "collector",
                            "source": "docker_cli",
                            "reason": "worker_image_mismatch" if not matched else "image_verified",
                            "event": "container.image_verified" if matched else "container.image_mismatch",
                            "message": (
                                f"容器实际镜像已核验: {actual_img}"
                                if matched
                                else f"容器实际镜像与发布物不符: actual={actual_img} expected={expected_img}"
                            ),
                            "fields": {
                                "actual_image_id": actual_img or "unknown",
                                "expected_image_id": expected_img,
                                "matched": matched,
                            },
                            "at": now_ts,
                            "observed_at": now_ts,
                        }
                    )
                    if not matched:
                        LOG.error(
                            "容器 %s 实际镜像与发布物不符: actual=%s expected=%s",
                            container_ref,
                            actual_img,
                            expected_img,
                        )
                if not reattached:
                    return
                now_ts = time.time()
                marker = {
                    "type": "gap",
                    "reason": "collector_reattached",
                    "source": "docker_logs",
                    "at": now_ts,
                    "observed_at": now_ts,
                }
                if since is not None:
                    marker["since"] = since if isinstance(since, str) else int(since)
                cap._emit(marker)

            def _finalize_docker_capture(cap: Capture) -> None:
                t_out.join(timeout=1.0)
                t_err.join(timeout=1.0)
                if proc is None:
                    cap._emit({"type": "end"})
                    return
                try:
                    rc = proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    try:
                        proc.terminate()
                        rc = proc.wait(timeout=1.0)
                    except Exception:
                        rc = proc.poll()
                    now_ts = time.time()
                    cap.summary.mark_gap()
                    gap = {
                        "type": "gap",
                        "reason": "collector_interrupted",
                        "source": "docker_logs",
                        "permanent": True,
                        "at": now_ts,
                        "observed_at": now_ts,
                    }
                    if rc is not None:
                        gap["exit_code"] = rc
                    cap._emit(gap)
                    self.telemetry_stats.record_interrupted()
                    LOG.warning("Docker 日志采集进程退出超时（不影响 Worker 运行）%s", container_ref)
                    return
                if rc == 0:
                    cap._emit({"type": "end"})
                    return
                now_ts = time.time()
                cap.summary.mark_gap()
                cap._emit(
                    {
                        "type": "gap",
                        "reason": "collector_interrupted",
                        "source": "docker_logs",
                        "permanent": True,
                        "exit_code": rc,
                        "at": now_ts,
                        "observed_at": now_ts,
                    }
                )
                self.telemetry_stats.record_interrupted()
                LOG.warning(
                    "Docker 日志采集进程异常退出（不影响 Worker 运行）%s: exit_code=%s",
                    container_ref,
                    rc,
                )

            capture.persist(on_open=_on_open, finalize=_finalize_docker_capture)
        except Exception as exc:
            # 采集故障不得影响容器 Worker 生命周期；尽可能写入中断缺口标记后静默结束。
            self.telemetry_stats.record_interrupted()
            LOG.warning("Docker 日志采集异常（不影响 Worker 运行）%s: %s", container_ref, type(exc).__name__)
            try:
                now_ts = time.time()
                capture.summary.mark_gap()
                with capture.journal.writing():
                    capture._emit(
                        {
                            "type": "gap",
                            "reason": "collector_interrupted",
                            "source": "docker_logs",
                            "permanent": True,
                            "at": now_ts,
                            "observed_at": now_ts,
                        }
                    )
                    if hasattr(capture.journal, "write_summary"):
                        capture.journal.write_summary(capture.summary.export(now_ts))
            except OSError:
                pass
        finally:
            if proc is not None and proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=1.0)
                except Exception:
                    pass
            capture.journal.release_reservation()
            capture.done.set()
            with self._lock:
                self._writers.discard(capture)
                if attach_key is not None:
                    self._attached.discard(attach_key)

    def spawn(self, *, run_id, owner_epoch, **kwargs):
        target_spec = kwargs.get("target")
        resolved_profile = None
        extra_args = list(self._base_extra_run_args)
        seeded = "docker_seed" in kwargs["bootstrap_envelope"]
        if seeded and (
            not self.verify_container_image or self.image != self.expected_image_id
            or not callable(self._seed_profile_resolver)
        ):
            raise RuntimeError("Docker 投种缺少已核实的节点镜像")
        if seeded or callable(self._profile_resolver):
            try:
                resolved_profile = (
                    self._seed_profile_resolver(run_id, owner_epoch, target_spec)
                    if seeded else self._profile_resolver(run_id, target_spec)
                )
                if resolved_profile is not None:
                    prof = get_profile(resolved_profile)
                    res_args = docker_resource_args(
                        prof, overrides=self._profile_overrides.get(prof.name)
                    )
                    extra_args = list(merge_docker_args(self._base_extra_run_args, res_args))
            except Exception as exc:
                if seeded:
                    raise
                LOG.warning("解析或渲染运行 %s 资源模板失败，沿用节点默认参数: %s", run_id, type(exc).__name__)
        directives = launch_directives(self._directive_resolver, run_id, kwargs)
        for name, value in guarded_environment(kwargs, directives).items():
            extra_args.extend(["-e", f"{name}={value}"])
        if isinstance(directives, dict) and directives.get("dry_run") is True:
            extra_args.extend(["-e", "STRIDER_DRY_RUN=1"])
            if type(directives.get("timeout_seconds")) is int:
                extra_args.extend(
                    ["-e", f"STRIDER_DRY_RUN_TIMEOUT_SECONDS={directives['timeout_seconds']}"]
                )
        if target_spec in self._init_targets and "--init" not in extra_args:
            extra_args.append("--init")
        for source, target in self._secret_provider_mounts:
            extra_args.extend(
                [
                    "--mount",
                    f"type=bind,src={source},dst={target},readonly",
                ]
            )
        if self.artifact_root and target_spec in self._artifact_targets:
            run_art_dir = prepare_artifact_run_directory(
                self.artifact_root, run_id, int(owner_epoch), node_id=self.node_id
            )
            extra_args.extend(
                [
                    "-v",
                    f"{run_art_dir}:{CONTAINER_ARTIFACT_MOUNT}:rw",
                    "-e",
                    f"STRIDER_ARTIFACT_DIR={CONTAINER_ARTIFACT_MOUNT}",
                ]
            )
        cp_in = directives.get("checkpoint_in") if isinstance(directives, dict) else None
        if target_spec in self._checkpoint_targets or cp_in is not None:
            cp_root = resolve_checkpoint_root(
                self.checkpoint_root, artifact_root=self.artifact_root
            )
            if cp_root is None:
                if cp_in is not None:
                    raise RuntimeError("checkpoint_root_unconfigured")
            else:
                in_dir, out_dir = prepare_checkpoint_directories(
                    cp_root,
                    run_id,
                    int(owner_epoch),
                    node_id=self.node_id,
                    checkpoint_in=cp_in,
                )
                extra_args.extend(
                    [
                        "-v",
                        f"{out_dir}:{CONTAINER_CHECKPOINT_OUT_MOUNT}:rw",
                        "-e",
                        f"STRIDER_CHECKPOINT_OUT={CONTAINER_CHECKPOINT_OUT_MOUNT}/{CHECKPOINT_FILENAME}",
                    ]
                )
                if in_dir is not None:
                    extra_args.extend(
                        [
                            "-v",
                            f"{in_dir}:{CONTAINER_CHECKPOINT_IN_MOUNT}:ro",
                            "-e",
                            f"STRIDER_CHECKPOINT_IN={CONTAINER_CHECKPOINT_IN_MOUNT}/{CHECKPOINT_FILENAME}",
                        ]
                    )
        self._tls_extra_args.value = tuple(extra_args) if extra_args != list(self._base_extra_run_args) else None
        try:
            spawned = super().spawn(run_id=run_id, owner_epoch=owner_epoch, **kwargs)
        finally:
            self._tls_extra_args.value = None
        ref = getattr(spawned, "execution_ref", None)
        if ref:
            journal = None
            capture = None
            started = False
            key = (run_id, int(owner_epoch))
            try:
                verify_img = (
                    self.expected_image_id
                    if (self.verify_container_image and self.expected_image_id)
                    else None
                )
                path = directory(self.log_root, run_id, owner_epoch, node_id=self.node_id)
                journal = Journal(path, self.segment_bytes, self.keep)
                journal.reserve()
                capture = Capture(
                    journal,
                    self.capacity,
                    owner_epoch=owner_epoch,
                    control_run_id=run_id,
                    collector_source="docker_logs",
                    stats=self.telemetry_stats,
                    parse_docker_timestamps=True,
                )
                capture.thread = Thread(
                    target=self._collect,
                    args=(capture, ref),
                    kwargs={"attach_key": key, "verify_image_id": verify_img},
                    daemon=True,
                )
                with self._lock:
                    self._attached.add(key)
                    capture.thread.start()
                    self._writers.add(capture)
                    started = True
            except Exception as exc:
                LOG.warning("启动 Docker 日志采集器失败（Worker 已正常创建）: %s", type(exc).__name__)
            finally:
                if not started:
                    if journal is not None:
                        journal.release_reservation()
                    with self._lock:
                        if capture is not None:
                            self._writers.discard(capture)
                        self._attached.discard(key)
        return spawned

    def reattach(
        self,
        *,
        run_id: str,
        owner_epoch: int,
        execution_ref: str,
        since: str | int | None = None,
    ) -> bool:
        """节点重启后重新关联已有容器的日志采集；先同步取得写锁再检查状态，消除与 GC 删除的竞态窗口。"""
        if not execution_ref or type(owner_epoch) is not int or owner_epoch < 1:
            return False
        key = (run_id, owner_epoch)
        path = directory(self.log_root, run_id, owner_epoch, node_id=self.node_id)
        with self._lock:
            if key in self._attached:
                return False
            self._attached.add(key)
        journal = Journal(path, self.segment_bytes, self.keep, resume=True)
        existed_before = path.is_dir()
        reserved = False
        capture = None
        started = False
        try:
            # 非阻塞获取写锁：若旧节点进程仍持有该目录写锁，立即返回 False 绝不卡死心跳与启动主线程。
            reserved = journal.reserve(nonblocking=True)
            if not reserved:
                return False
            state = inspect_journal_state(path)
            if state["sealed"]:
                return False
            if since is not None:
                effective_since: str | int | None = since if isinstance(since, str) else int(since)
            else:
                effective_since = state.get("resume_since")
            prior_summary = (
                read_journal_summary(self.log_root, run_id, owner_epoch, node_id=self.node_id)
                if state["exists"]
                else None
            )
            capture = Capture(
                journal,
                self.capacity,
                owner_epoch=owner_epoch,
                control_run_id=run_id,
                collector_source="docker_logs",
                initial_event_seq=state["last_seq"],
                initial_metric_sequence=state.get("last_metric_sample", 0),
                initial_metric_counts=state.get("last_metric_counts"),
                stats=self.telemetry_stats,
                parse_docker_timestamps=True,
                resume_floor_ns=state.get("durable_source_ts_ns"),
                resume_seen_fingerprints=state.get("boundary_fingerprints"),
                initial_summary=prior_summary,
            )
            capture.thread = Thread(
                target=self._collect,
                args=(capture, execution_ref),
                kwargs={
                    "attach_key": key,
                    "since": effective_since,
                    "reattached": state["exists"],
                },
                daemon=True,
            )
            with self._lock:
                capture.thread.start()
                self._writers.add(capture)
                started = True
            return True
        except Exception as exc:
            LOG.warning("重启重关联 Docker 日志采集失败 %s: %s", execution_ref, type(exc).__name__)
            return False
        finally:
            if not started:
                try:
                    # 仅在当前调用确实持有排他写锁且目录系本次新建时，在释放锁之前于锁内安全清理空目录。
                    if reserved and not existed_before:
                        journal.cleanup_empty_reserved_dir()
                finally:
                    journal.release_reservation()
                    with self._lock:
                        if capture is not None:
                            self._writers.discard(capture)
                        self._attached.discard(key)

    def flush(self, timeout: float = 3.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._lock:
            pending = list(self._writers)
        for capture in pending:
            capture.thread.join(max(0.0, deadline - time.monotonic()))
        return not any(c.thread.is_alive() for c in pending)

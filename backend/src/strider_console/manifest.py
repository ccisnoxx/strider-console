"""strider.console/v1：声明只描述入口与能力，不在解析进程导入工厂。"""

import datetime as _dt
import math
import re
import re._parser as _re_parser
from dataclasses import dataclass

import yaml

from strider_console.release_manifest import PROTOCOL_VERSIONS

SUPPORTED_KINDS = ("Spider", "AirSpider", "TaskSpider", "BatchSpider")
SCRIPT_KIND = "PythonScript"
ALL_ENTRY_KINDS = (*SUPPORTED_KINDS, SCRIPT_KIND)
SCRIPT_ARG_MODES = ("cli_flags", "json_file", "env_only")
SCRIPT_LOG_MODES = ("structured_only", "redacted_lines")
RUNTIME_STACKS = ("python", "python-node", "python-browser", "python-node-browser")
CAP_DATA_SOURCES = ("html", "json_api", "mixed")
CAP_TRANSPORTS = ("http", "browser", "mixed")
CAP_REQUEST_PROCESSORS = ("none", "python", "javascript")
CAP_SESSION_MODES = ("none", "per_run", "shared_ref")
CAP_SESSION_RESTORE_STRATEGIES = (
    "none",
    "cookies_only",
    "storage_state",
    "cookie_and_storage",
    "custom",
)
CAP_TELEMETRY_MODES = ("none", "sdk", "strider")
CAP_CHECKPOINT_MODES = ("none", "file_cursor")
SCRIPT_RECOVERY_MODES = ("file_cursor",)
CHECKPOINT_DEFAULT_MAX_BYTES = 65536
CHECKPOINT_MIN_MAX_BYTES = 1024
CHECKPOINT_MAX_BYTES_LIMIT = 262144
CHECKPOINT_FORMATS = ("json",)
STRING_FORMATS = ("date",)
DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
SCRIPT_PATH_SEGMENT_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
SCRIPT_MODULE_RE = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*(?:\.[a-zA-Z_][a-zA-Z0-9_]*)*")
ARTIFACT_FORMATS = ("jsonl", "csv", "json", "parquet", "file")
ARTIFACT_MAX_ITEMS = 8
ARTIFACT_MAX_FIELDS = 32
ARTIFACT_DEFAULT_MAX_BYTES = 512 * 1024 * 1024
ARTIFACT_MAX_BYTES_LIMIT = 4 * 1024 * 1024 * 1024
ARTIFACT_PLACEHOLDER_RE = re.compile(r"\{([a-zA-Z][a-zA-Z0-9_]*)\}")
ARTIFACT_SAFE_PARAM_VAL_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
ARTIFACT_FIELD_NAME_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
BROWSER_ENGINES = ("chromium", "firefox", "webkit")
NODE_VERSION_RE = re.compile(r"\d+\.\d+\.\d+")
BROWSER_VERSION_RE = re.compile(r"[0-9][0-9A-Za-z._-]{0,63}")
SHA256_DIGEST_RE = re.compile(r"sha256:[0-9a-f]{64}")
SESSION_SCOPES = ("project_env", "job", "deployment")
SESSION_REFRESH_OWNERS = ("single_refresher", "external_cron", "manual")
RECOVERY_MODES = ("checkpoint", "consume_only", "deterministic_reseed")
RESOURCE_LOCK_MODES = ("exclusive_table", "partition_mutex", "concurrent_write")
CONCURRENT_WRITE_POLICIES = ("upsert", "ignore_duplicate")
MONITORING_METRIC_KINDS = ("counter", "gauge")
MONITORING_CHART_TYPES = ("line", "bar", "stat")
MONITORING_FIELD_TYPES = ("string", "integer", "number", "boolean", "array", "object", "any")
MONITORING_METRIC_NAME_RE = re.compile(r"[a-zA-Z][a-zA-Z0-9_.-]{0,47}")
MAX_SAFE_INT = (1 << 53) - 1
MIN_SAFE_INT = -MAX_SAFE_INT

VERSION_RE = re.compile(r"[0-9A-Za-z][0-9A-Za-z._+-]{0,63}")
IDENTIFIER_RE = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]{0,63}")
SINK_ID_RE = re.compile(r"[A-Za-z0-9_.:-]{1,255}")
SAFE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}")
SAFE_PARTITION_VALUE_RE = re.compile(r"[a-zA-Z0-9_.:-]{1,64}")
PARAM_SENSITIVE_KEY_RE = re.compile(
    r"(?:pass|pwd|secret|token|cookie|cred|dsn|private|cert|signature"
    r"|api[_-]?key|apikey|access[_-]?key|accesskey|authorization|auth[_-]|[_-]auth$|^auth$)",
    re.IGNORECASE,
)
PARAM_SECRET_VALUE_RE = re.compile(
    r"(?:[a-zA-Z][a-zA-Z0-9+.-]*://\S+|(?:Bearer|Basic)\s+\S+|eyJ[A-Za-z0-9_-]{10,})",
    re.IGNORECASE,
)
_REPEAT_OPS = frozenset(
    op
    for name in ("MAX_REPEAT", "MIN_REPEAT", "POSSESSIVE_REPEAT")
    if (op := getattr(_re_parser, name, None)) is not None
)
_FORBIDDEN_REGEX_OPS = frozenset(
    op
    for name in ("GROUPREF", "GROUPREF_EXISTS", "ASSERT", "ASSERT_NOT")
    if (op := getattr(_re_parser, name, None)) is not None
)


def uses_nodes(deployment: dict | None) -> bool:
    """按部署声明的执行后端决定是否启用远程节点池调度。"""
    return isinstance(deployment, dict) and deployment.get("backend") == "docker"


def supports_seed_plan(deployment: dict) -> bool:
    """节点必须冻结已核验的 Worker 协议。历史部署和快照不推断新能力。"""
    return not uses_nodes(deployment) or (
        deployment.get("docker_seed_protocol") == PROTOCOL_VERSIONS
        and isinstance(deployment.get("node_checks"), str) and bool(deployment["node_checks"])
    )


def available_recovery_modes(entry, readiness):
    if entry.is_script or supports_seed_plan(readiness):
        return entry.recovery_modes
    return ()


def valid_identifier(value) -> bool:
    return isinstance(value, str) and bool(IDENTIFIER_RE.fullmatch(value))


def valid_targets(targets) -> bool:
    return (
        isinstance(targets, dict)
        and bool(targets)
        and all(
            isinstance(sink, str)
            and bool(SINK_ID_RE.fullmatch(sink))
            and valid_identifier(table)
            for sink, table in targets.items()
        )
    )


# a3 的原生派发诊断固定从此表核对开批身份，不能与另一个决定表混读。
BATCH_RUNS_TABLE = "strider_batch_runs"


def valid_current_batch(batch) -> bool:
    return (
        valid_batch_config(batch, require_runs_table=True)
        and batch["runs_table"] == BATCH_RUNS_TABLE
        and "not_due_parameters_digest" in batch
    )


def valid_batch_config(batch, *, require_runs_table: bool = False) -> bool:
    if not isinstance(batch, dict):
        return False
    required = {"source", "table", "name"}
    if not required <= batch.keys() or batch.keys() - required - {"runs_table", "not_due_parameters_digest"}:
        return False
    digest = batch.get("not_due_parameters_digest")
    if digest is not None and (not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest)):
        return False
    if not valid_identifier(batch["source"]) or not valid_identifier(batch["table"]):
        return False
    if not isinstance(batch["name"], str) or not SAFE_ID_RE.fullmatch(batch["name"]):
        return False
    if require_runs_table:
        return valid_identifier(batch.get("runs_table"))
    if "runs_table" in batch and batch["runs_table"] is not None:
        return valid_identifier(batch["runs_table"])
    return True


def valid_binding_meta(meta) -> bool:
    """a3 计划冻结的是有序根请求总数，未知数量不能用空序列替代。"""
    return (
        isinstance(meta, dict)
        and meta.keys() == {"binding_id", "snapshot_id", "seed_count"}
        and all(isinstance(meta[k], str) and SAFE_ID_RE.fullmatch(meta[k])
                for k in ("binding_id", "snapshot_id"))
        and type(meta["seed_count"]) is int
        and 0 <= meta["seed_count"] <= 2**31 - 1
    )


def valid_recovery_plan(plan) -> bool:
    return (
        isinstance(plan, dict)
        and plan.get("mode") in RECOVERY_MODES
        and valid_binding_meta({k: v for k, v in plan.items() if k != "mode"})
    )


def valid_cooperation_binding(binding, entry) -> bool:
    return (
        isinstance(binding, dict)
        and binding.get("entry") == entry.name
        and type(binding.get("consumers")) is int
        and binding["consumers"] == entry.cooperative_consumers > 0
        and valid_binding_meta({k: v for k, v in binding.items() if k not in ("entry", "consumers")})
    )


class ManifestError(ValueError):
    pass


class _Loader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        result = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=True)
            if not isinstance(key, str) or key in result:
                raise ManifestError(f"第 {key_node.start_mark.line + 1} 行：非字符串键或重复键")
            result[key] = self.construct_object(value_node, deep=deep)
        return result


def _fields(obj, path, names):
    if not isinstance(obj, dict) or obj.keys() != set(names.split()):
        raise ManifestError(f"{path} 必须且只能包含 {names}")


def _name(value, path):
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]*", value):
        raise ManifestError(f"{path} 名称无效")
    return value


def _check_safe_string_value(key: str, value) -> str:
    if (
        type(value) is not str
        or "\r" in value
        or "\n" in value
        or not value.isprintable()
        or PARAM_SECRET_VALUE_RE.search(value)
    ):
        raise ManifestError(f"{key} 包含不允许的控制字符或凭据样式内容")
    return value


def _audit_regex_ast(key: str, parsed, *, in_loop: bool, unbounded_count: list[int]) -> None:
    """基于正则 AST 拦截 ReDoS 构造：禁止反向引用、零宽断言、循环内嵌套量词或分支，以及过多无界量词。"""
    for op, av in parsed:
        if op in _FORBIDDEN_REGEX_OPS:
            raise ManifestError(f"{key} 的 pattern 不允许反向引用或零宽断言")
        if op in _REPEAT_OPS:
            _min_rep, max_rep, sub = av
            is_unbounded = max_rep == _re_parser.MAXREPEAT
            if not is_unbounded and max_rep > 128:
                raise ManifestError(f"{key} 的 pattern 量词上限不能超过 128")
            is_loop = is_unbounded or max_rep > 1
            if in_loop and is_loop:
                raise ManifestError(f"{key} 的 pattern 不允许嵌套重复量词")
            if is_unbounded:
                unbounded_count[0] += 1
                if unbounded_count[0] > 3:
                    raise ManifestError(f"{key} 的 pattern 最多允许 3 个无界量词")
            _audit_regex_ast(
                key, sub, in_loop=(in_loop or is_loop), unbounded_count=unbounded_count
            )
        elif op == _re_parser.SUBPATTERN:
            _audit_regex_ast(key, av[3], in_loop=in_loop, unbounded_count=unbounded_count)
        elif op == _re_parser.BRANCH:
            if in_loop:
                raise ManifestError(f"{key} 的 pattern 不允许在重复量词内使用分支")
            for branch in av[1]:
                _audit_regex_ast(key, branch, in_loop=in_loop, unbounded_count=unbounded_count)


def _compile_safe_pattern(key: str, pattern) -> re.Pattern[str]:
    if (
        type(pattern) is not str
        or not 1 <= len(pattern) <= 128
        or "\r" in pattern
        or "\n" in pattern
        or not pattern.isprintable()
    ):
        raise ManifestError(f"{key} 的 pattern 正则不安全或超长")
    try:
        parsed = _re_parser.parse(pattern)
    except re.error as exc:
        raise ManifestError(f"{key} 的 pattern 正则语法无效") from exc
    _audit_regex_ast(key, parsed, in_loop=False, unbounded_count=[0])
    try:
        return re.compile(pattern)
    except re.error as exc:
        raise ManifestError(f"{key} 的 pattern 正则语法无效") from exc


@dataclass(frozen=True)
class Integer:
    minimum: int
    maximum: int
    default: int
    type: str = "integer"

    def check(self, key, value):
        if type(value) is not int or not self.minimum <= value <= self.maximum:
            raise ManifestError(f"{key} 必须是 {self.minimum}～{self.maximum} 的整数")
        return value

    def to_schema(self) -> dict:
        return {
            "type": "integer",
            "minimum": self.minimum,
            "maximum": self.maximum,
            "default": self.default,
        }


@dataclass(frozen=True)
class Boolean:
    default: bool
    type: str = "boolean"

    def check(self, key, value):
        if type(value) is not bool:
            raise ManifestError(f"{key} 必须是布尔值")
        return value

    def to_schema(self) -> dict:
        return {"type": "boolean", "default": self.default}


@dataclass(frozen=True)
class Enum:
    values: tuple[str, ...]
    default: str
    type: str = "enum"

    def check(self, key, value):
        if type(value) is not str or value not in self.values:
            raise ManifestError(f"{key} 必须是已声明的枚举值之一")
        return value

    def to_schema(self) -> dict:
        return {"type": "enum", "values": list(self.values), "default": self.default}


@dataclass(frozen=True)
class BoundedString:
    min_length: int
    max_length: int
    default: str
    pattern: str | None = None
    format: str | None = None
    type: str = "string"

    def check(self, key, value):
        text = _check_safe_string_value(key, value)
        if not self.min_length <= len(text) <= self.max_length:
            raise ManifestError(f"{key} 长度必须在 {self.min_length}～{self.max_length} 之间")
        if self.pattern is not None and not re.fullmatch(self.pattern, text):
            raise ManifestError(f"{key} 不符合声明的格式约束")
        if self.format == "date":
            if not DATE_RE.fullmatch(text):
                raise ManifestError(f"{key} 必须是有效的 YYYY-MM-DD 日期")
            try:
                _dt.date.fromisoformat(text)
            except ValueError as exc:
                raise ManifestError(f"{key} 必须是有效的 YYYY-MM-DD 日期") from exc
        return text

    def to_schema(self) -> dict:
        out = {
            "type": "string",
            "minLength": self.min_length,
            "maxLength": self.max_length,
            "default": self.default,
        }
        if self.pattern is not None:
            out["pattern"] = self.pattern
        if self.format is not None:
            out["format"] = self.format
        return out


ParamRule = Integer | Boolean | Enum | BoundedString
ParamValue = int | bool | str


@dataclass(frozen=True)
class ResourcePolicy:
    """受信任、可冻结的目标表锁策略声明；未声明时默认整表独占。"""

    sink_lock: str = "exclusive_table"
    partition_param: str | None = None
    partition_column: str | None = None
    write_policy: str | None = None

    def as_frozen(self, parameters: dict | None = None) -> dict:
        data: dict = {"sink_lock": self.sink_lock}
        if self.sink_lock == "partition_mutex":
            data["partition_param"] = self.partition_param
            data["partition_column"] = self.partition_column
            if parameters is not None and self.partition_param in parameters:
                data["partition_value"] = parameters[self.partition_param]
        elif self.sink_lock == "concurrent_write":
            data["write_policy"] = self.write_policy
        return data


@dataclass(frozen=True)
class CustomMetricDecl:
    name: str
    label: str
    kind: str = "counter"
    unit: str = ""
    group: str = "业务指标"
    chart: str = "line"

    def as_dict(self) -> dict:
        return {
            "name": self.name,
            "label": self.label,
            "kind": self.kind,
            "unit": self.unit,
            "group": self.group,
            "chart": self.chart,
        }


@dataclass(frozen=True)
class FieldExpectationDecl:
    target: str
    field: str
    field_type: str = "any"
    nullable: bool = False
    allow_empty: bool = False
    min_valid_ratio: float = 0.95

    def as_dict(self) -> dict:
        return {
            "target": self.target,
            "field": self.field,
            "type": self.field_type,
            "nullable": self.nullable,
            "allow_empty": self.allow_empty,
            "min_valid_ratio": self.min_valid_ratio,
        }


@dataclass(frozen=True)
class MonitoringConfig:
    """可选的爬虫级业务监控声明（自定义指标元信息、字段质量门槛与 SLA 停滞阈值）。"""

    custom_metrics: tuple[CustomMetricDecl, ...] = ()
    field_expectations: tuple[FieldExpectationDecl, ...] = ()
    expected_duration_seconds: int | None = None
    stall_timeout_seconds: int = 600

    def as_dict(self) -> dict:
        return {
            "custom_metrics": [m.as_dict() for m in self.custom_metrics],
            "field_expectations": [f.as_dict() for f in self.field_expectations],
            "sla": {
                "expected_duration_seconds": self.expected_duration_seconds,
                "stall_timeout_seconds": self.stall_timeout_seconds,
            },
        }


@dataclass(frozen=True)
class ScriptSpec:
    """不可变普通 Python 脚本运行规格声明（路径与工作目录均限制在发布根内）。"""

    path: str | None = None
    module: str | None = None
    workdir: str = "."
    arg_mode: str = "cli_flags"
    timeout_seconds: int = 3600
    grace_period_seconds: int = 3
    log_mode: str = "structured_only"

    def as_dict(self) -> dict:
        data: dict = {
            "workdir": self.workdir,
            "arg_mode": self.arg_mode,
            "timeout_seconds": self.timeout_seconds,
            "grace_period_seconds": self.grace_period_seconds,
            "log_mode": self.log_mode,
        }
        if self.path is not None:
            data["path"] = self.path
        if self.module is not None:
            data["module"] = self.module
        return data


@dataclass(frozen=True)
class ArtifactSpec:
    """不可变脚本输出产物验收声明（路径模板仅允许引用已声明的安全参数）。"""

    id: str
    relative_path: str
    format: str
    required_fields: tuple[str, ...] = ()
    min_records: int = 1
    max_bytes: int = ARTIFACT_DEFAULT_MAX_BYTES

    def as_dict(self) -> dict:
        return {
            "id": self.id,
            "relative_path": self.relative_path,
            "format": self.format,
            "required_fields": list(self.required_fields),
            "min_records": self.min_records,
            "max_bytes": self.max_bytes,
        }

    def resolve_path(self, parameters: dict[str, ParamValue]) -> str:
        """按冻结后的运行参数渲染产物相对路径，并再次执行防穿越与字符白名单校验。"""
        if not isinstance(parameters, dict):
            raise ManifestError(f"产物 {self.id} 路径渲染缺少有效参数")

        def _sub(match: re.Match[str]) -> str:
            key = match.group(1)
            if key not in parameters:
                raise ManifestError(f"产物 {self.id} 引用的参数 {key} 缺失")
            raw_val = parameters[key]
            if type(raw_val) is bool or not isinstance(raw_val, (str, int)):
                raise ManifestError(f"产物 {self.id} 参数 {key} 类型不允许参与路径渲染")
            rendered_val = str(raw_val)
            if (
                not ARTIFACT_SAFE_PARAM_VAL_RE.fullmatch(rendered_val)
                or ".." in rendered_val
                or rendered_val in (".", "..")
            ):
                raise ManifestError(f"产物 {self.id} 参数 {key} 包含非法路径字符")
            return rendered_val

        rendered = ARTIFACT_PLACEHOLDER_RE.sub(_sub, self.relative_path)
        if "{" in rendered or "}" in rendered:
            raise ManifestError(f"产物 {self.id} 路径模板包含未解析占位符")
        return _validate_relative_path(
            rendered, require_py=False, allow_dot=False, label=f"artifact.{self.id}.relative_path"
        )


@dataclass(frozen=True)
class EntryCapabilities:
    """入口声明的能力元数据，用于预检核验、快照冻结与界面动态裁剪。"""

    data_sources: tuple[str, ...] = ()
    transport: str = "http"
    request_processor: str = "none"
    session_mode: str = "none"
    session_ref: str | None = None
    session_restore_strategy: str | None = None
    secret_ref: str | None = None
    telemetry_mode: str = "strider"
    checkpoint_mode: str = "none"
    checkpoint_max_bytes: int | None = None
    checkpoint_format: str | None = None

    def as_dict(self) -> dict:
        session: dict = {"mode": self.session_mode, "ref": self.session_ref}
        if self.session_restore_strategy is not None:
            session["restore_strategy"] = self.session_restore_strategy
        out = {
            "data_sources": list(self.data_sources),
            "transport": self.transport,
            "request_processor": self.request_processor,
            "session": session,
            "telemetry_mode": self.telemetry_mode,
            "checkpoint_mode": self.checkpoint_mode,
        }
        if self.secret_ref is not None:
            out["secret"] = {"ref": self.secret_ref}
        if self.checkpoint_mode == "file_cursor":
            out["checkpoint_max_bytes"] = (
                self.checkpoint_max_bytes
                if self.checkpoint_max_bytes is not None
                else CHECKPOINT_DEFAULT_MAX_BYTES
            )
            out["checkpoint_format"] = self.checkpoint_format or "json"
        return out


@dataclass(frozen=True)
class Spider:
    name: str
    factory: str
    connections: tuple[str, ...]
    properties: dict[str, ParamRule]
    kind: str = "Spider"
    recovery_modes: tuple[str, ...] = ()
    cooperative_consumers: int = 0
    settlement_adapter: str | None = None
    settlement_version: str | None = None
    resource_policy: ResourcePolicy = ResourcePolicy()
    monitoring: MonitoringConfig = MonitoringConfig()
    resource_profile: str | None = None
    script: ScriptSpec | None = None
    runtime_stack: str = "python"
    capabilities: EntryCapabilities = EntryCapabilities()
    artifacts: tuple[ArtifactSpec, ...] = ()

    @property
    def cooperative(self) -> bool:
        return self.cooperative_consumers > 0

    @property
    def runner_type(self) -> str:
        return "python_script" if self.kind == SCRIPT_KIND else "strider"

    @property
    def is_script(self) -> bool:
        return self.kind == SCRIPT_KIND

    def resolve(self, supplied: dict) -> dict[str, ParamValue]:
        if not isinstance(supplied, dict) or supplied.keys() - self.properties.keys():
            raise ManifestError("参数必须是对象且不能包含未声明的字段")
        resolved = {
            key: rule.check(key, supplied.get(key, rule.default))
            for key, rule in self.properties.items()
        }
        for art in self.artifacts:
            art.resolve_path(resolved)
        return resolved


Entry = Spider


@dataclass(frozen=True)
class Manifest:
    project: str
    framework_version: str
    spiders: dict[str, Spider]

    @property
    def entries(self) -> dict[str, Spider]:
        return self.spiders


def _parameters(schema):
    _fields(schema, "parameters", "type additionalProperties properties")
    if (
        schema["type"] != "object"
        or schema["additionalProperties"] is not False
        or not isinstance(schema["properties"], dict)
    ):
        raise ManifestError("参数必须为封闭对象")
    properties = {}
    for key, rule in schema["properties"].items():
        _name(key, "参数")
        if key in {
            "run_id",
            "control_run_id",
            "runtime_run_id",
            "parent_run_id",
            "run_context",
            "previous_control_run_id",
            "resume_from",
            "recovery_plan",
            "recovery_mode",
            "crawl_run_id",
            "trigger_id",
            "execution_id",
            "owner_epoch",
            "stop_event",
            "queue_id",
            "redis_key",
            "worker_group_id",
            "cooperation",
            "cooperative_consumers",
            "seeder_id",
            "consumer_ids",
            "namespace",
            "strict_run_id",
            "factory",
            "connections",
            "credentials",
            "password",
            "python_executable",
            "spider_name",
        }:
            raise ManifestError("运行上下文不能作为参数")
        if PARAM_SENSITIVE_KEY_RE.search(key):
            raise ManifestError(f"{key} 疑似敏感凭据键名，不能作为运行参数声明")
        if not isinstance(rule, dict):
            raise ManifestError(f"{key} 参数声明必须为对象")
        param_type = rule.get("type")
        if param_type == "integer":
            _fields(rule, key, "type minimum maximum default")
            if type(rule["minimum"]) is not int or type(rule["maximum"]) is not int:
                raise ManifestError(f"{key} 只支持有界整数")
            if not (MIN_SAFE_INT <= rule["minimum"] <= rule["maximum"] <= MAX_SAFE_INT):
                raise ManifestError(f"{key} 整数边界须在 {MIN_SAFE_INT}～{MAX_SAFE_INT} 之间且下界不大于上界")
            parsed: ParamRule = Integer(rule["minimum"], rule["maximum"], rule["default"])
        elif param_type == "boolean":
            _fields(rule, key, "type default")
            if type(rule["default"]) is not bool:
                raise ManifestError(f"{key} 默认值必须为布尔值")
            parsed = Boolean(rule["default"])
        elif param_type == "enum":
            _fields(rule, key, "type values default")
            raw_values = rule["values"]
            if (
                not isinstance(raw_values, list)
                or not 1 <= len(raw_values) <= 64
                or any(type(v) is not str or not 1 <= len(v) <= 64 for v in raw_values)
            ):
                raise ManifestError(f"{key} 枚举必须包含 1～64 个非空短字符串")
            for v in raw_values:
                _check_safe_string_value(key, v)
            if len(set(raw_values)) != len(raw_values):
                raise ManifestError(f"{key} 枚举值不能重复")
            parsed = Enum(tuple(raw_values), rule["default"])
        elif param_type == "string":
            fmt = rule.get("format")
            if fmt is not None and fmt not in STRING_FORMATS:
                raise ManifestError(f"{key} 字符串参数只支持 format=date")
            allowed_keys = {"type", "default", "minLength", "maxLength", "pattern", "format"}
            if rule.keys() - allowed_keys or "default" not in rule:
                raise ManifestError(
                    f"{key} 字符串参数只允许 type maxLength default 及可选 minLength pattern format"
                )
            if fmt == "date":
                max_len = rule.get("maxLength", 10)
                min_len = rule.get("minLength", 10)
            else:
                if "maxLength" not in rule:
                    raise ManifestError(
                        f"{key} 字符串参数只允许 type maxLength default 及可选 minLength pattern format"
                    )
                max_len = rule["maxLength"]
                min_len = rule.get("minLength", 0)
            if (
                type(max_len) is not int
                or type(min_len) is not int
                or not 1 <= max_len <= 128
                or not 0 <= min_len <= max_len
            ):
                raise ManifestError(f"{key} 字符串长度范围必须在 0..128 且 maxLength >= 1")
            if fmt == "date" and not (min_len <= 10 <= max_len):
                raise ManifestError(f"{key} 日期参数长度范围必须覆盖 10 位 YYYY-MM-DD")
            pattern = rule.get("pattern")
            if pattern is not None:
                _compile_safe_pattern(key, pattern)
            parsed = BoundedString(min_len, max_len, rule["default"], pattern, fmt)
        else:
            raise ManifestError(f"{key} 只支持 integer、boolean、enum 或受限 string 参数")
        parsed.check(key, parsed.default)
        properties[key] = parsed
    return properties


def _validate_relative_path(
    raw, *, require_py: bool, allow_dot: bool, label: str
) -> str:
    if (
        type(raw) is not str
        or not 1 <= len(raw) <= 256
        or "\r" in raw
        or "\n" in raw
        or "\x00" in raw
        or "\\" in raw
        or not raw.isprintable()
        or raw.startswith("/")
    ):
        raise ManifestError(f"{label} 必须为受控相对路径")
    if allow_dot and raw == ".":
        return "."
    parts = raw.split("/")
    if any(not seg or seg in (".", "..") or not SCRIPT_PATH_SEGMENT_RE.fullmatch(seg) for seg in parts):
        raise ManifestError(f"{label} 包含非法路径段或目录穿越")
    normalized = "/".join(parts)
    if require_py and (not normalized.endswith(".py") or parts[-1] == ".py"):
        raise ManifestError(f"{label} 必须指向 .py 文件")
    return normalized


def _script_spec(raw, *, entry_name: str) -> ScriptSpec:
    if not isinstance(raw, dict):
        raise ManifestError(f"{entry_name} 缺少有效的 script 声明")
    allowed = {
        "path",
        "module",
        "workdir",
        "arg_mode",
        "timeout_seconds",
        "grace_period_seconds",
        "log_mode",
    }
    if raw.keys() - allowed:
        raise ManifestError(f"{entry_name} 的 script 包含未允许字段")
    has_path = "path" in raw and raw["path"] is not None
    has_module = "module" in raw and raw["module"] is not None
    if has_path == has_module:
        raise ManifestError(f"{entry_name} 的 script 必须在 path 与 module 之间二选一")
    path = (
        _validate_relative_path(
            raw["path"], require_py=True, allow_dot=False, label=f"{entry_name}.script.path"
        )
        if has_path
        else None
    )
    module = None
    if has_module:
        mod_val = raw["module"]
        if type(mod_val) is not str or len(mod_val) > 128 or not SCRIPT_MODULE_RE.fullmatch(mod_val):
            raise ManifestError(f"{entry_name}.script.module 格式无效")
        module = mod_val
    workdir = "."
    if "workdir" in raw and raw["workdir"] is not None:
        workdir = _validate_relative_path(
            raw["workdir"], require_py=False, allow_dot=True, label=f"{entry_name}.script.workdir"
        )
    arg_mode = raw.get("arg_mode", "cli_flags")
    if arg_mode not in SCRIPT_ARG_MODES:
        raise ManifestError(f"{entry_name}.script.arg_mode 不受支持")
    timeout = raw.get("timeout_seconds", 3600)
    if type(timeout) is not int or not 10 <= timeout <= 86400:
        raise ManifestError(f"{entry_name}.script.timeout_seconds 须为 10～86400 整数秒")
    grace = raw.get("grace_period_seconds", 3)
    if type(grace) is not int or not 1 <= grace <= 60:
        raise ManifestError(f"{entry_name}.script.grace_period_seconds 须为 1～60 整数秒")
    log_mode = raw.get("log_mode", "structured_only")
    if log_mode not in SCRIPT_LOG_MODES:
        raise ManifestError(f"{entry_name}.script.log_mode 只支持 structured_only 或 redacted_lines")
    return ScriptSpec(
        path=path,
        module=module,
        workdir=workdir,
        arg_mode=arg_mode,
        timeout_seconds=timeout,
        grace_period_seconds=grace,
        log_mode=log_mode,
    )


def _runtime_stack(raw, *, entry_name: str) -> str:
    if raw is None:
        return "python"
    if not isinstance(raw, dict) or raw.keys() != {"stack"}:
        raise ManifestError(f"{entry_name} 的 runtime 只允许声明 stack")
    stack = raw["stack"]
    if stack not in RUNTIME_STACKS:
        raise ManifestError(f"{entry_name} 的 runtime.stack 不受支持")
    return stack


def _capabilities(raw, *, kind: str, entry_name: str) -> EntryCapabilities:
    default_telemetry = "none" if kind == SCRIPT_KIND else "strider"
    if raw is None:
        return EntryCapabilities(telemetry_mode=default_telemetry)
    if not isinstance(raw, dict):
        raise ManifestError(f"{entry_name} 的 capabilities 必须为对象")
    allowed = {
        "data_sources",
        "transport",
        "request_processor",
        "session",
        "secret",
        "telemetry",
        "checkpoint",
    }
    if raw.keys() - allowed:
        raise ManifestError(f"{entry_name} 的 capabilities 包含未允许字段")

    data_sources: tuple[str, ...] = ()
    if "data_sources" in raw and raw["data_sources"] is not None:
        ds = raw["data_sources"]
        if (
            not isinstance(ds, list)
            or not 1 <= len(ds) <= len(CAP_DATA_SOURCES)
            or any(v not in CAP_DATA_SOURCES for v in ds)
            or len(set(ds)) != len(ds)
        ):
            raise ManifestError(f"{entry_name}.capabilities.data_sources 无效")
        data_sources = tuple(ds)

    transport = raw.get("transport", "http")
    if transport not in CAP_TRANSPORTS:
        raise ManifestError(f"{entry_name}.capabilities.transport 无效")

    req_proc = raw.get("request_processor", "none")
    if req_proc not in CAP_REQUEST_PROCESSORS:
        raise ManifestError(f"{entry_name}.capabilities.request_processor 无效")

    session_mode = "none"
    session_ref = None
    session_restore = None
    if "session" in raw and raw["session"] is not None:
        sess = raw["session"]
        if not isinstance(sess, dict) or sess.keys() - {"mode", "ref", "restore_strategy"}:
            raise ManifestError(f"{entry_name}.capabilities.session 字段无效")
        session_mode = sess.get("mode", "none")
        if session_mode not in CAP_SESSION_MODES:
            raise ManifestError(f"{entry_name}.capabilities.session.mode 无效")
        raw_ref = sess.get("ref")
        if session_mode == "shared_ref":
            if (
                type(raw_ref) is not str
                or not SAFE_ID_RE.fullmatch(raw_ref)
                or PARAM_SECRET_VALUE_RE.search(raw_ref)
            ):
                raise ManifestError(f"{entry_name}.capabilities.session.ref 必须为受控标识")
            session_ref = raw_ref
        elif raw_ref is not None:
            raise ManifestError(f"{entry_name}.capabilities.session.ref 仅允许在 shared_ref 模式声明")
        raw_restore = sess.get("restore_strategy")
        if raw_restore is not None:
            if raw_restore not in CAP_SESSION_RESTORE_STRATEGIES:
                raise ManifestError(f"{entry_name}.capabilities.session.restore_strategy 无效")
            session_restore = raw_restore

    secret_ref = None
    if "secret" in raw and raw["secret"] is not None:
        if kind != SCRIPT_KIND:
            raise ManifestError(f"{entry_name}.capabilities.secret 仅支持 PythonScript 入口")
        secret = raw["secret"]
        if not isinstance(secret, dict) or secret.keys() != {"ref"}:
            raise ManifestError(f"{entry_name}.capabilities.secret 只允许声明 ref")
        raw_secret_ref = secret.get("ref")
        if (
            not isinstance(raw_secret_ref, str)
            or not SAFE_ID_RE.fullmatch(raw_secret_ref)
            or PARAM_SECRET_VALUE_RE.search(raw_secret_ref)
        ):
            raise ManifestError(f"{entry_name}.capabilities.secret.ref 必须为受控标识")
        secret_ref = raw_secret_ref

    telemetry_mode = default_telemetry
    if "telemetry" in raw and raw["telemetry"] is not None:
        tel = raw["telemetry"]
        if not isinstance(tel, dict) or tel.keys() != {"mode"}:
            raise ManifestError(f"{entry_name}.capabilities.telemetry 只允许声明 mode")
        telemetry_mode = tel["mode"]
        allowed_tel = ("none", "sdk") if kind == SCRIPT_KIND else CAP_TELEMETRY_MODES
        if telemetry_mode not in allowed_tel:
            raise ManifestError(f"{entry_name}.capabilities.telemetry.mode 不受支持")

    checkpoint_mode = "none"
    checkpoint_max_bytes = None
    checkpoint_format = None
    if "checkpoint" in raw and raw["checkpoint"] is not None:
        chk = raw["checkpoint"]
        if not isinstance(chk, dict) or not chk.get("mode"):
            raise ManifestError(f"{entry_name}.capabilities.checkpoint 必须包含 mode")
        chk_mode = chk["mode"]
        if kind != SCRIPT_KIND:
            if chk.keys() != {"mode"} or chk_mode != "none":
                raise ManifestError(f"{entry_name}.capabilities.checkpoint 在 Strider 入口仅支持 mode=none")
            checkpoint_mode = "none"
        else:
            if chk_mode == "none":
                if chk.keys() != {"mode"}:
                    raise ManifestError(f"{entry_name}.capabilities.checkpoint mode=none 时不允许附加字段")
                checkpoint_mode = "none"
            elif chk_mode == "file_cursor":
                if chk.keys() - {"mode", "max_bytes", "format"}:
                    raise ManifestError(f"{entry_name}.capabilities.checkpoint 包含未允许字段")
                raw_max = chk.get("max_bytes", CHECKPOINT_DEFAULT_MAX_BYTES)
                if type(raw_max) is not int or not CHECKPOINT_MIN_MAX_BYTES <= raw_max <= CHECKPOINT_MAX_BYTES_LIMIT:
                    raise ManifestError(
                        f"{entry_name}.capabilities.checkpoint.max_bytes 须为 "
                        f"{CHECKPOINT_MIN_MAX_BYTES}..{CHECKPOINT_MAX_BYTES_LIMIT} 之间的整数"
                    )
                raw_fmt = chk.get("format", "json")
                if raw_fmt not in CHECKPOINT_FORMATS:
                    raise ManifestError(f"{entry_name}.capabilities.checkpoint.format 仅支持 json")
                checkpoint_mode = "file_cursor"
                checkpoint_max_bytes = raw_max
                checkpoint_format = raw_fmt
            else:
                raise ManifestError(f"{entry_name}.capabilities.checkpoint.mode 不受支持")

    return EntryCapabilities(
        data_sources=data_sources,
        transport=transport,
        request_processor=req_proc,
        session_mode=session_mode,
        session_ref=session_ref,
        session_restore_strategy=session_restore,
        secret_ref=secret_ref,
        telemetry_mode=telemetry_mode,
        checkpoint_mode=checkpoint_mode,
        checkpoint_max_bytes=checkpoint_max_bytes,
        checkpoint_format=checkpoint_format,
    )


def _resolve_resource_profile(raw_profile, *, runtime_stack: str, entry_name: str) -> str | None:
    from strider_console.profiles import get_profile, validate_profile_name

    needs_browser = "browser" in runtime_stack
    if raw_profile is None:
        return "browser-medium" if needs_browser else None
    try:
        validated = validate_profile_name(raw_profile)
    except ValueError as exc:
        raise ManifestError(
            f"{entry_name} 声明了不受支持的资源规格模板: {raw_profile!r}"
        ) from exc
    if needs_browser and "browser" not in get_profile(validated).required_labels:
        raise ManifestError(f"{entry_name} 声明了浏览器运行时，资源规格必须要求 browser 节点标签")
    return validated


def _validate_artifact_template(
    raw, *, label: str, properties: dict[str, ParamRule]
) -> str:
    if (
        type(raw) is not str
        or not 1 <= len(raw) <= 256
        or "\r" in raw
        or "\n" in raw
        or "\x00" in raw
        or "\\" in raw
        or not raw.isprintable()
        or raw.startswith("/")
    ):
        raise ManifestError(f"{label} 必须为受控相对路径模板")

    placeholders = ARTIFACT_PLACEHOLDER_RE.findall(raw)
    substituted = ARTIFACT_PLACEHOLDER_RE.sub("p", raw)
    if "{" in substituted or "}" in substituted:
        raise ManifestError(f"{label} 包含非法占位符语法")
    parts = substituted.split("/")
    if any(not seg or seg in (".", "..") or not SCRIPT_PATH_SEGMENT_RE.fullmatch(seg) for seg in parts):
        raise ManifestError(f"{label} 包含非法路径段或目录穿越")

    for param_name in placeholders:
        rule = properties.get(param_name)
        if rule is None:
            raise ManifestError(f"{label} 引用了未声明的参数 {param_name}")
        if isinstance(rule, Integer):
            continue
        if isinstance(rule, Enum):
            if any(
                not ARTIFACT_SAFE_PARAM_VAL_RE.fullmatch(v) or ".." in v or v in (".", "..")
                for v in rule.values
            ):
                raise ManifestError(f"{label} 引用的枚举参数 {param_name} 包含非法路径字符")
            continue
        if isinstance(rule, BoundedString):
            if rule.format == "date":
                continue
            if (
                rule.min_length < 1
                or rule.max_length > 64
                or not ARTIFACT_SAFE_PARAM_VAL_RE.fullmatch(rule.default)
                or ".." in rule.default
                or rule.default in (".", "..")
            ):
                raise ManifestError(
                    f"{label} 引用的字符串参数 {param_name} 必须为非空安全短串（长度 1..64 且无路径字符）"
                )
            continue
        raise ManifestError(f"{label} 仅允许引用整数、安全枚举或安全字符串/日期参数")
    return raw


def _parse_artifact_specs(
    raw, *, entry_name: str, properties: dict[str, ParamRule]
) -> tuple[ArtifactSpec, ...]:
    if not isinstance(raw, list) or not 1 <= len(raw) <= ARTIFACT_MAX_ITEMS:
        raise ManifestError(f"{entry_name}.settlement.artifacts 必须为 1～{ARTIFACT_MAX_ITEMS} 项列表")
    allowed = {"id", "relative_path", "format", "required_fields", "min_records", "max_bytes"}
    specs: list[ArtifactSpec] = []
    seen_ids: set[str] = set()
    for idx, item in enumerate(raw):
        path_prefix = f"{entry_name}.settlement.artifacts[{idx}]"
        if not isinstance(item, dict) or not {"id", "relative_path", "format"} <= item.keys() or item.keys() - allowed:
            raise ManifestError(f"{path_prefix} 字段无效")
        aid = item["id"]
        if (
            type(aid) is not str
            or not SAFE_ID_RE.fullmatch(aid)
            or PARAM_SENSITIVE_KEY_RE.search(aid)
            or aid in seen_ids
        ):
            raise ManifestError(f"{path_prefix}.id 无效或重复")
        seen_ids.add(aid)
        fmt = item["format"]
        if fmt not in ARTIFACT_FORMATS:
            raise ManifestError(f"{path_prefix}.format 不受支持")
        rel_path = _validate_artifact_template(
            item["relative_path"], label=f"{path_prefix}.relative_path", properties=properties
        )
        raw_fields = item.get("required_fields", [])
        if raw_fields is None:
            raw_fields = []
        if (
            not isinstance(raw_fields, list)
            or len(raw_fields) > ARTIFACT_MAX_FIELDS
            or any(type(f) is not str or not ARTIFACT_FIELD_NAME_RE.fullmatch(f) for f in raw_fields)
            or len(set(raw_fields)) != len(raw_fields)
        ):
            raise ManifestError(f"{path_prefix}.required_fields 无效")
        if fmt == "file" and raw_fields:
            raise ManifestError(f"{path_prefix} format=file 不支持声明 required_fields")
        min_records = item.get("min_records", 1)
        if type(min_records) is not int or not 0 <= min_records <= MAX_SAFE_INT:
            raise ManifestError(f"{path_prefix}.min_records 须为非负安全整数")
        max_bytes = item.get("max_bytes", ARTIFACT_DEFAULT_MAX_BYTES)
        if type(max_bytes) is not int or not 1 <= max_bytes <= ARTIFACT_MAX_BYTES_LIMIT:
            raise ManifestError(f"{path_prefix}.max_bytes 须在 1..{ARTIFACT_MAX_BYTES_LIMIT} 字节之间")
        spec = ArtifactSpec(
            id=aid,
            relative_path=rel_path,
            format=fmt,
            required_fields=tuple(raw_fields),
            min_records=min_records,
            max_bytes=max_bytes,
        )
        # 用声明默认参数验证模板可渲染为合法相对路径
        spec.resolve_path({k: rule.default for k, rule in properties.items()})
        specs.append(spec)
    return tuple(specs)


def validate_runtime_attestation(
    raw, *, required_stacks: set[str] | frozenset[str] = frozenset()
) -> dict:
    """校验不可变制品中的 Node.js / Browser 运行时环境证明。"""
    if not isinstance(raw, dict):
        raise ValueError("runtime_attestation 必须为对象")
    allowed = {"stacks", "node_version", "npm_lock_digest", "browser_engine", "browser_version"}
    if "stacks" not in raw or raw.keys() - allowed:
        raise ValueError("runtime_attestation 字段无效")
    stacks = raw["stacks"]
    if (
        not isinstance(stacks, list)
        or not stacks
        or len(stacks) > len(RUNTIME_STACKS)
        or any(type(s) is not str or s not in RUNTIME_STACKS for s in stacks)
        or len(set(stacks)) != len(stacks)
    ):
        raise ValueError("runtime_attestation.stacks 无效")
    stack_set = set(stacks)
    if not set(required_stacks) <= stack_set:
        raise ValueError("runtime_attestation.stacks 未覆盖清单声明的运行时栈")

    needs_node = any("node" in s for s in stack_set)
    needs_browser = any("browser" in s for s in stack_set)
    normalized: dict = {"stacks": list(stacks)}

    if needs_node:
        nv = raw.get("node_version")
        nld = raw.get("npm_lock_digest")
        if type(nv) is not str or not NODE_VERSION_RE.fullmatch(nv):
            raise ValueError("runtime_attestation.node_version 格式无效")
        if type(nld) is not str or not SHA256_DIGEST_RE.fullmatch(nld):
            raise ValueError("runtime_attestation.npm_lock_digest 格式无效")
        normalized["node_version"] = nv
        normalized["npm_lock_digest"] = nld
    elif raw.get("node_version") is not None or raw.get("npm_lock_digest") is not None:
        raise ValueError("未声明 node 运行时栈时不能提供 node_version 或 npm_lock_digest")

    if needs_browser:
        be = raw.get("browser_engine")
        bv = raw.get("browser_version")
        if type(be) is not str or be not in BROWSER_ENGINES:
            raise ValueError("runtime_attestation.browser_engine 不受支持")
        if type(bv) is not str or not BROWSER_VERSION_RE.fullmatch(bv):
            raise ValueError("runtime_attestation.browser_version 格式无效")
        normalized["browser_engine"] = be
        normalized["browser_version"] = bv
    elif raw.get("browser_engine") is not None or raw.get("browser_version") is not None:
        raise ValueError("未声明 browser 运行时栈时不能提供 browser_engine 或 browser_version")

    return normalized


def validate_session_bindings(
    raw, *, required_refs: set[str] | frozenset[str] = frozenset()
) -> dict:
    """校验 targets.json 中的外部会话绑定元信息（严格白名单，绝不允许明文凭据/Cookie/Token）。"""
    if not isinstance(raw, dict):
        raise ValueError("session_bindings 必须为对象")
    allowed = {
        "provider",
        "scope",
        "allow_concurrent",
        "refresh_owner",
        "version_cas",
        "requires_manual_intervention",
    }
    required = {"provider", "scope", "allow_concurrent", "refresh_owner"}
    normalized: dict = {}
    for ref, spec in raw.items():
        if (
            type(ref) is not str
            or not SAFE_ID_RE.fullmatch(ref)
            or PARAM_SECRET_VALUE_RE.search(ref)
        ):
            raise ValueError(f"无效的 session_ref: {ref!r}")
        if not isinstance(spec, dict) or not required <= spec.keys() or spec.keys() - allowed:
            raise ValueError(f"session_bindings[{ref}] 包含缺失或未允许字段")
        provider = spec["provider"]
        scope = spec["scope"]
        allow_concurrent = spec["allow_concurrent"]
        refresh_owner = spec["refresh_owner"]
        version_cas = spec.get("version_cas", False)
        requires_manual = spec.get("requires_manual_intervention", False)
        if (
            type(provider) is not str
            or not SAFE_ID_RE.fullmatch(provider)
            or PARAM_SECRET_VALUE_RE.search(provider)
            or scope not in SESSION_SCOPES
            or type(allow_concurrent) is not bool
            or refresh_owner not in SESSION_REFRESH_OWNERS
            or type(version_cas) is not bool
            or type(requires_manual) is not bool
        ):
            raise ValueError(f"session_bindings[{ref}] 字段值无效")
        normalized[ref] = {
            "provider": provider,
            "scope": scope,
            "allow_concurrent": allow_concurrent,
            "refresh_owner": refresh_owner,
            "version_cas": version_cas,
            "requires_manual_intervention": requires_manual,
        }
    if not set(required_refs) <= set(normalized):
        raise ValueError("targets.json 缺少清单声明的 shared_ref 会话绑定")
    return normalized


def _parse_settlement_decl(
    obj,
    *,
    allow_artifacts: bool = False,
    entry_name: str = "",
    properties: dict[str, ParamRule] | None = None,
):
    settlement_adapter = None
    settlement_version = None
    artifacts: tuple[ArtifactSpec, ...] = ()
    if "settlement" in obj and obj["settlement"] is not None:
        settlement_decl = obj["settlement"]
        allowed_keys = {"adapter", "version", "artifacts"} if allow_artifacts else {"adapter", "version"}
        if (
            not isinstance(settlement_decl, dict)
            or "adapter" not in settlement_decl
            or settlement_decl.keys() - allowed_keys
            or not isinstance(settlement_decl["adapter"], str)
            or not SAFE_ID_RE.fullmatch(settlement_decl["adapter"])
            or (
                "version" in settlement_decl
                and (
                    not isinstance(settlement_decl["version"], str)
                    or not VERSION_RE.fullmatch(settlement_decl["version"])
                )
            )
        ):
            raise ManifestError("结算适配器声明无效")
        settlement_adapter = settlement_decl["adapter"]
        settlement_version = settlement_decl.get("version")
        raw_artifacts = settlement_decl.get("artifacts")
        if settlement_adapter == "script.artifact_check":
            if not allow_artifacts:
                raise ManifestError("仅 PythonScript 入口允许使用 script.artifact_check")
            artifacts = _parse_artifact_specs(
                raw_artifacts, entry_name=entry_name or "entry", properties=properties or {}
            )
        elif raw_artifacts is not None:
            raise ManifestError("仅 script.artifact_check 允许声明 artifacts")
    return settlement_adapter, settlement_version, artifacts


def _script_entry(obj):
    required = {"name", "kind", "script", "execution", "parameters"}
    optional = {
        "connections",
        "queue",
        "recovery",
        "settlement",
        "runtime",
        "capabilities",
        "monitoring",
        "resource_profile",
    }
    if not isinstance(obj, dict) or not required <= obj.keys() or obj.keys() - required - optional:
        raise ManifestError(
            "PythonScript 入口必须包含 name kind script execution parameters，且不能包含未允许字段"
        )
    name = _name(obj["name"], "入口")
    script = _script_spec(obj["script"], entry_name=name)
    execution = obj["execution"]
    if (
        not isinstance(execution, dict)
        or execution.keys() != {"mode", "replicas"}
        or execution.get("mode") != "oneshot"
        or type(execution.get("replicas")) is not int
        or execution["replicas"] != 1
    ):
        raise ManifestError(f"{name} 执行配置只支持 mode=oneshot 且 replicas=1")
    if "queue" in obj and obj["queue"] is not None and obj["queue"] != {"scope": "none"}:
        raise ManifestError(f"{name} 普通 Python 脚本不支持框架队列配置")
    if "recovery" in obj and obj["recovery"] is not None and obj["recovery"] != {"mode": "none"}:
        raise ManifestError(f"{name} 普通 Python 脚本一期不支持断点恢复声明")

    raw_connections = obj.get("connections", [])
    if not isinstance(raw_connections, list):
        raise ManifestError(f"{name} 连接别名必须为列表")
    connections = tuple(_name(alias, "连接") for alias in raw_connections)
    if len(set(connections)) != len(connections):
        raise ManifestError("连接别名重复")

    properties = _parameters(obj["parameters"])
    settlement_adapter, settlement_version, artifacts = _parse_settlement_decl(
        obj, allow_artifacts=True, entry_name=name, properties=properties
    )
    if settlement_adapter is None:
        settlement_adapter = "script.process_exit"
        settlement_version = "1"
    elif settlement_version is None:
        settlement_version = "1"

    monitoring = _monitoring_config(obj.get("monitoring"))
    runtime_stack = _runtime_stack(obj.get("runtime"), entry_name=name)
    capabilities = _capabilities(obj.get("capabilities"), kind=SCRIPT_KIND, entry_name=name)
    resource_profile = _resolve_resource_profile(
        obj.get("resource_profile"), runtime_stack=runtime_stack, entry_name=name
    )
    return Spider(
        name=name,
        factory="",
        connections=connections,
        properties=properties,
        kind=SCRIPT_KIND,
        recovery_modes=("file_cursor",) if capabilities.checkpoint_mode == "file_cursor" else (),
        cooperative_consumers=0,
        settlement_adapter=settlement_adapter,
        settlement_version=settlement_version,
        resource_policy=ResourcePolicy(),
        monitoring=monitoring,
        resource_profile=resource_profile,
        script=script,
        runtime_stack=runtime_stack,
        capabilities=capabilities,
        artifacts=artifacts,
    )


def _entry(obj, *, allow_script: bool = False):
    if not isinstance(obj, dict):
        raise ManifestError("入口声明必须为对象")
    kind = obj.get("kind")
    if kind == SCRIPT_KIND:
        if not allow_script:
            raise ManifestError("PythonScript 入口必须在顶层 entries 中声明")
        return _script_entry(obj)

    required = {
        "name",
        "kind",
        "factory",
        "execution",
        "queue",
        "recovery",
        "connections",
        "parameters",
    }
    optional = {"settlement", "resources", "monitoring", "resource_profile", "runtime", "capabilities"}
    if not required <= obj.keys() or obj.keys() - required - optional:
        raise ManifestError(
            "spider 必须包含 name kind factory execution queue recovery connections parameters"
        )
    name = _name(obj["name"], "spider")
    if kind not in SUPPORTED_KINDS:
        raise ManifestError(f"{name} 使用了不受支持的爬虫类型")

    settlement_adapter, settlement_version, _ = _parse_settlement_decl(obj, allow_artifacts=False)

    modes = ()
    recovery = obj["recovery"]
    if recovery != {"mode": "none"}:
        if (
            kind != "Spider"
            or not isinstance(recovery, dict)
            or recovery.keys() != {"modes"}
            or not isinstance(recovery["modes"], list)
            or not recovery["modes"]
            or len(set(recovery["modes"])) != len(recovery["modes"])
            or any(mode not in RECOVERY_MODES for mode in recovery["modes"])
        ):
            raise ManifestError("恢复能力声明无效")
        modes = tuple(recovery["modes"])

    execution = obj["execution"]
    cooperative_consumers = 0
    if not isinstance(execution, dict):
        raise ManifestError(f"{name} 执行配置无效")
    if "cooperative_consumers" in execution:
        consumers = execution["cooperative_consumers"]
        if (
            kind != "Spider"
            or execution.keys() != {"mode", "replicas", "cooperative_consumers"}
            or type(consumers) is not int
            or consumers < 1
        ):
            raise ManifestError(f"{name} 协作配置无效")
        cooperative_consumers = consumers
    elif execution.keys() != {"mode", "replicas"}:
        raise ManifestError(f"{name} 需要受支持的按运行隔离的执行配置")

    if (
        execution.get("mode") != "oneshot"
        or type(execution.get("replicas")) is not int
        or execution["replicas"] != 1
        or obj["queue"] != {"scope": "run"}
    ):
        raise ManifestError(f"{name} 需要受支持的按运行隔离的执行配置")

    factory = obj["factory"]
    if not isinstance(factory, str) or not re.fullmatch(
        r"[a-zA-Z_]\w*(?:\.[a-zA-Z_]\w*)*:[a-zA-Z]\w*", factory, re.ASCII
    ):
        raise ManifestError("工厂必须是 module:callable")
    aliases = obj["connections"]
    if not isinstance(aliases, list) or not aliases:
        raise ManifestError("必须声明连接别名")
    connections = tuple(_name(alias, "连接") for alias in aliases)
    if len(set(connections)) != len(connections):
        raise ManifestError("连接别名重复")
    properties = _parameters(obj["parameters"])
    resource_policy = _resource_policy(obj.get("resources"), properties)
    monitoring = _monitoring_config(obj.get("monitoring"))
    runtime_stack = _runtime_stack(obj.get("runtime"), entry_name=name)
    capabilities = _capabilities(obj.get("capabilities"), kind=kind, entry_name=name)
    resource_profile = _resolve_resource_profile(
        obj.get("resource_profile"), runtime_stack=runtime_stack, entry_name=name
    )
    return Spider(
        name,
        factory,
        connections,
        properties,
        kind,
        modes,
        cooperative_consumers,
        settlement_adapter,
        settlement_version,
        resource_policy,
        monitoring,
        resource_profile,
        None,
        runtime_stack,
        capabilities,
    )


def _safe_label(raw, *, max_len: int, path: str, allow_empty: bool = False) -> str:
    if (
        type(raw) is not str
        or "\r" in raw
        or "\n" in raw
        or not raw.isprintable()
        or PARAM_SECRET_VALUE_RE.search(raw)
    ):
        raise ManifestError(f"{path} 必须为单行安全文本")
    cleaned = raw.strip()
    if (not cleaned and not allow_empty) or len(cleaned) > max_len:
        raise ManifestError(f"{path} 长度无效（上限 {max_len}）")
    return cleaned


def _monitoring_config(raw) -> MonitoringConfig:
    if raw is None:
        return MonitoringConfig()
    if not isinstance(raw, dict) or raw.keys() - {"custom_metrics", "field_expectations", "sla"}:
        raise ManifestError("monitoring 声明只允许 custom_metrics、field_expectations 与 sla")

    custom_list: list[CustomMetricDecl] = []
    if "custom_metrics" in raw:
        items = raw["custom_metrics"]
        if not isinstance(items, list) or len(items) > 16:
            raise ManifestError("monitoring.custom_metrics 必须为不超过 16 项的列表")
        seen_names: set[str] = set()
        for item in items:
            if (
                not isinstance(item, dict)
                or not {"name", "label"} <= item.keys()
                or item.keys() - {"name", "label", "kind", "unit", "group", "chart"}
            ):
                raise ManifestError("custom_metrics 项字段无效")
            mname = item["name"]
            if (
                type(mname) is not str
                or not MONITORING_METRIC_NAME_RE.fullmatch(mname)
                or PARAM_SENSITIVE_KEY_RE.search(mname)
                or mname in seen_names
            ):
                raise ManifestError(f"custom_metrics 名称无效或重复: {mname!r}")
            seen_names.add(mname)
            mkind = item.get("kind", "counter")
            mchart = item.get("chart", "line")
            if mkind not in MONITORING_METRIC_KINDS or mchart not in MONITORING_CHART_TYPES:
                raise ManifestError(f"custom_metrics {mname} 的 kind 或 chart 不受支持")
            custom_list.append(
                CustomMetricDecl(
                    name=mname,
                    label=_safe_label(item["label"], max_len=48, path=f"custom_metrics.{mname}.label"),
                    kind=mkind,
                    unit=_safe_label(
                        item.get("unit", ""),
                        max_len=16,
                        path=f"custom_metrics.{mname}.unit",
                        allow_empty=True,
                    ),
                    group=_safe_label(
                        item.get("group", "业务指标"),
                        max_len=32,
                        path=f"custom_metrics.{mname}.group",
                    ),
                    chart=mchart,
                )
            )

    field_list: list[FieldExpectationDecl] = []
    if "field_expectations" in raw:
        items = raw["field_expectations"]
        if not isinstance(items, list) or len(items) > 64:
            raise ManifestError("monitoring.field_expectations 必须为不超过 64 项的列表")
        seen_fields: set[tuple[str, str]] = set()
        for item in items:
            if (
                not isinstance(item, dict)
                or not {"target", "field"} <= item.keys()
                or item.keys() - {"target", "field", "type", "nullable", "allow_empty", "min_valid_ratio"}
            ):
                raise ManifestError("field_expectations 项字段无效")
            target = item["target"]
            fname = item["field"]
            if (
                type(target) is not str
                or not SAFE_ID_RE.fullmatch(target)
                or type(fname) is not str
                or not SAFE_ID_RE.fullmatch(fname)
            ):
                raise ManifestError("field_expectations 的 target 或 field 标识无效")
            if (target, fname) in seen_fields:
                raise ManifestError(f"field_expectations 重复声明: {target}.{fname}")
            seen_fields.add((target, fname))
            ftype = item.get("type", "any")
            if ftype not in MONITORING_FIELD_TYPES:
                raise ManifestError(f"field_expectations {target}.{fname} 类型不受支持")
            nullable = item.get("nullable", False)
            allow_empty = item.get("allow_empty", False)
            if type(nullable) is not bool or type(allow_empty) is not bool:
                raise ManifestError(f"field_expectations {target}.{fname} nullable/allow_empty 须为布尔值")
            ratio = item.get("min_valid_ratio", 0.95)
            if (
                type(ratio) not in (int, float)
                or math.isnan(float(ratio))
                or math.isinf(float(ratio))
                or not 0.0 <= float(ratio) <= 1.0
            ):
                raise ManifestError(f"field_expectations {target}.{fname} min_valid_ratio 须在 0～1")
            field_list.append(
                FieldExpectationDecl(
                    target=target,
                    field=fname,
                    field_type=ftype,
                    nullable=nullable,
                    allow_empty=allow_empty,
                    min_valid_ratio=float(ratio),
                )
            )

    expected_duration = None
    stall_timeout = 600
    if "sla" in raw:
        sla = raw["sla"]
        if not isinstance(sla, dict) or sla.keys() - {
            "expected_duration_seconds",
            "stall_timeout_seconds",
        }:
            raise ManifestError("monitoring.sla 只允许 expected_duration_seconds 与 stall_timeout_seconds")
        if "expected_duration_seconds" in sla and sla["expected_duration_seconds"] is not None:
            dur = sla["expected_duration_seconds"]
            if type(dur) is not int or not 60 <= dur <= 604800:
                raise ManifestError("expected_duration_seconds 须为 60～604800 的整数秒")
            expected_duration = dur
        if "stall_timeout_seconds" in sla and sla["stall_timeout_seconds"] is not None:
            st = sla["stall_timeout_seconds"]
            if type(st) is not int or not 60 <= st <= 86400:
                raise ManifestError("stall_timeout_seconds 须为 60～86400 的整数秒")
            stall_timeout = st

    return MonitoringConfig(
        custom_metrics=tuple(custom_list),
        field_expectations=tuple(field_list),
        expected_duration_seconds=expected_duration,
        stall_timeout_seconds=stall_timeout,
    )


def _resource_policy(raw, properties: dict[str, ParamRule]) -> ResourcePolicy:
    if raw is None:
        return ResourcePolicy()
    if not isinstance(raw, dict):
        raise ManifestError("资源锁策略声明无效")
    lock_mode = raw.get("sink_lock")
    if lock_mode not in RESOURCE_LOCK_MODES:
        raise ManifestError("sink_lock 必须为 exclusive_table、partition_mutex 或 concurrent_write")
    if lock_mode == "exclusive_table":
        if raw.keys() != {"sink_lock"}:
            raise ManifestError("exclusive_table 不能附加分区或并发写入字段")
        return ResourcePolicy(sink_lock="exclusive_table")
    if lock_mode == "partition_mutex":
        if raw.keys() != {"sink_lock", "partition_param", "partition_column"}:
            raise ManifestError("partition_mutex 必须声明 partition_param 与 partition_column")
        param = raw["partition_param"]
        col = raw["partition_column"]
        rule = properties.get(param)
        valid_partition_param = isinstance(rule, Integer) or (
            isinstance(rule, Enum)
            and all(SAFE_PARTITION_VALUE_RE.fullmatch(v) for v in rule.values)
        )
        if not valid_partition_param or not valid_identifier(col):
            raise ManifestError(
                "partition_param 必须引用已声明的有界整数或安全枚举参数，且 partition_column 须为合法列名"
            )
        return ResourcePolicy(
            sink_lock="partition_mutex",
            partition_param=param,
            partition_column=col,
        )
    if raw.keys() != {"sink_lock", "write_policy"}:
        raise ManifestError("concurrent_write 必须且只能声明 write_policy")
    policy = raw["write_policy"]
    if policy not in CONCURRENT_WRITE_POLICIES:
        raise ManifestError("concurrent_write 只允许幂等写入策略（upsert / ignore_duplicate）")
    return ResourcePolicy(sink_lock="concurrent_write", write_policy=policy)


def parse_manifest(text: str, *, framework_version: str | None = None) -> Manifest:
    try:
        doc = yaml.load(text, Loader=_Loader)
    except yaml.YAMLError as exc:
        raise ManifestError("清单 YAML 无效") from exc
    if not isinstance(doc, dict):
        raise ManifestError("清单必须且只能包含 apiVersion project framework spiders 或 entries")
    has_spiders = "spiders" in doc
    has_entries = "entries" in doc
    if has_spiders == has_entries:
        raise ManifestError("清单必须在 spiders 与 entries 之间二选一")
    list_key = "entries" if has_entries else "spiders"
    _fields(doc, "清单", f"apiVersion project framework {list_key}")
    if doc["apiVersion"] != "strider.console/v1":
        raise ManifestError("不支持的清单版本")
    framework = doc["framework"]
    if (
        not isinstance(framework, dict)
        or framework.keys() != {"name", "version"}
        or framework["name"] != "strider"
        or not isinstance(framework["version"], str)
        or not VERSION_RE.fullmatch(framework["version"])
    ):
        raise ManifestError("框架声明无效")
    declared_version = framework["version"]
    if framework_version is not None and declared_version != framework_version:
        raise ManifestError("框架版本与登记版本不一致")
    raw_items = doc[list_key]
    if not isinstance(raw_items, list) or not raw_items:
        raise ManifestError("缺少入口")
    entries = {}
    for obj in raw_items:
        entry = _entry(obj, allow_script=has_entries)
        if entry.name in entries:
            raise ManifestError(f"重复入口 {entry.name}")
        entries[entry.name] = entry
    return Manifest(_name(doc["project"], "项目"), declared_version, entries)

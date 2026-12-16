"""strider.console/v1：声明只描述入口与能力，不在解析进程导入工厂。"""

import math
import re
import re._parser as _re_parser
from dataclasses import dataclass

import yaml

SUPPORTED_KINDS = ("Spider", "AirSpider", "TaskSpider", "BatchSpider")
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


def valid_batch_config(batch, *, require_runs_table: bool = False) -> bool:
    if not isinstance(batch, dict):
        return False
    required = {"source", "table", "name"}
    if not required <= batch.keys() or batch.keys() - required - {"runs_table"}:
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


def valid_recovery_plan(plan) -> bool:
    if not isinstance(plan, dict):
        return False
    required = {"mode", "binding_id", "snapshot_id"}
    if not required <= plan.keys() or plan.keys() - required - {"seed_count"}:
        return False
    if plan["mode"] not in RECOVERY_MODES:
        return False
    if not isinstance(plan["binding_id"], str) or not SAFE_ID_RE.fullmatch(plan["binding_id"]):
        return False
    if not isinstance(plan["snapshot_id"], str) or not SAFE_ID_RE.fullmatch(plan["snapshot_id"]):
        return False
    seed_count = plan.get("seed_count")
    if seed_count is not None and (type(seed_count) is not int or seed_count < 0):
        return False
    return True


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
    type: str = "string"

    def check(self, key, value):
        text = _check_safe_string_value(key, value)
        if not self.min_length <= len(text) <= self.max_length:
            raise ManifestError(f"{key} 长度必须在 {self.min_length}～{self.max_length} 之间")
        if self.pattern is not None and not re.fullmatch(self.pattern, text):
            raise ManifestError(f"{key} 不符合声明的格式约束")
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

    @property
    def cooperative(self) -> bool:
        return self.cooperative_consumers > 0

    def resolve(self, supplied: dict) -> dict[str, ParamValue]:
        if not isinstance(supplied, dict) or supplied.keys() - self.properties.keys():
            raise ManifestError("参数必须是对象且不能包含未声明的字段")
        return {
            key: rule.check(key, supplied.get(key, rule.default))
            for key, rule in self.properties.items()
        }


@dataclass(frozen=True)
class Manifest:
    project: str
    framework_version: str
    spiders: dict[str, Spider]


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
            required = {"type", "maxLength", "default"}
            if not required <= rule.keys() or rule.keys() - required - {"minLength", "pattern"}:
                raise ManifestError(f"{key} 字符串参数只允许 type maxLength default 及可选 minLength pattern")
            max_len = rule["maxLength"]
            min_len = rule.get("minLength", 0)
            if (
                type(max_len) is not int
                or type(min_len) is not int
                or not 1 <= max_len <= 128
                or not 0 <= min_len <= max_len
            ):
                raise ManifestError(f"{key} 字符串长度范围必须在 0..128 且 maxLength >= 1")
            pattern = rule.get("pattern")
            if pattern is not None:
                _compile_safe_pattern(key, pattern)
            parsed = BoundedString(min_len, max_len, rule["default"], pattern)
        else:
            raise ManifestError(f"{key} 只支持 integer、boolean、enum 或受限 string 参数")
        parsed.check(key, parsed.default)
        properties[key] = parsed
    return properties


def _entry(obj):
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
    if (
        not isinstance(obj, dict)
        or not required <= obj.keys()
        or obj.keys() - required - {"settlement", "resources", "monitoring", "resource_profile"}
    ):
        raise ManifestError(
            "spider 必须包含 name kind factory execution queue recovery connections parameters"
        )
    name = _name(obj["name"], "spider")
    kind = obj["kind"]
    if kind not in SUPPORTED_KINDS:
        raise ManifestError(f"{name} 使用了不受支持的爬虫类型")

    settlement_adapter = None
    settlement_version = None
    if "settlement" in obj:
        settlement_decl = obj["settlement"]
        if (
            not isinstance(settlement_decl, dict)
            or "adapter" not in settlement_decl
            or settlement_decl.keys() - {"adapter", "version"}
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
    resource_profile = None
    if "resource_profile" in obj and obj["resource_profile"] is not None:
        from strider_console.profiles import validate_profile_name

        try:
            resource_profile = validate_profile_name(obj["resource_profile"])
        except ValueError as exc:
            raise ManifestError(f"{name} 声明了不受支持的资源规格模板: {obj['resource_profile']!r}") from exc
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
    _fields(doc, "清单", "apiVersion project framework spiders")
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
    if not isinstance(doc["spiders"], list) or not doc["spiders"]:
        raise ManifestError("缺少入口")
    spiders = {}
    for obj in doc["spiders"]:
        entry = _entry(obj)
        if entry.name in spiders:
            raise ManifestError(f"重复入口 {entry.name}")
        spiders[entry.name] = entry
    return Manifest(_name(doc["project"], "项目"), declared_version, spiders)

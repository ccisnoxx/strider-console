"""strider.console/v1：声明只描述入口与能力，不在解析进程导入工厂。"""

import re
from dataclasses import dataclass

import yaml

SUPPORTED_KINDS = ("Spider", "AirSpider", "TaskSpider", "BatchSpider")
RECOVERY_MODES = ("checkpoint", "consume_only", "deterministic_reseed")
RESOURCE_LOCK_MODES = ("exclusive_table", "partition_mutex", "concurrent_write")
CONCURRENT_WRITE_POLICIES = ("upsert", "ignore_duplicate")

VERSION_RE = re.compile(r"[0-9A-Za-z][0-9A-Za-z._+-]{0,63}")
IDENTIFIER_RE = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]{0,63}")
SINK_ID_RE = re.compile(r"[A-Za-z0-9_.:-]{1,255}")
SAFE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}")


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


@dataclass(frozen=True)
class Integer:
    minimum: int
    maximum: int
    default: int

    def check(self, key, value):
        if type(value) is not int or not self.minimum <= value <= self.maximum:
            raise ManifestError(f"{key} 必须是 {self.minimum}～{self.maximum} 的整数")
        return value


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
class Spider:
    name: str
    factory: str
    connections: tuple[str, ...]
    properties: dict[str, Integer]
    kind: str = "Spider"
    recovery_modes: tuple[str, ...] = ()
    cooperative_consumers: int = 0
    settlement_adapter: str | None = None
    settlement_version: str | None = None
    resource_policy: ResourcePolicy = ResourcePolicy()

    @property
    def cooperative(self) -> bool:
        return self.cooperative_consumers > 0

    def resolve(self, supplied: dict) -> dict[str, int]:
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
        _fields(rule, key, "type minimum maximum default")
        if (
            rule["type"] != "integer"
            or type(rule["minimum"]) is not int
            or type(rule["maximum"]) is not int
        ):
            raise ManifestError(f"{key} 只支持有界整数")
        integer = Integer(rule["minimum"], rule["maximum"], rule["default"])
        integer.check(key, integer.default)
        properties[key] = integer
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
        or obj.keys() - required - {"settlement", "resources"}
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
    )


def _resource_policy(raw, properties: dict[str, Integer]) -> ResourcePolicy:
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
        if param not in properties or not valid_identifier(col):
            raise ManifestError("partition_param 必须引用已声明的有界参数且 partition_column 须为合法列名")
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

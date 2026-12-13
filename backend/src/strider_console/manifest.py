"""strider.console/v1：声明只描述入口，不在解析进程导入工厂。"""

import re
from dataclasses import dataclass

import yaml

STRIDER_VERSION = "1.0.0a2"
DISPATCH_VERSION = "1.0.0a2+st101.1"
EXIT_VERSION = "1.0.0a2+st102.1"
OUTPUT_VERSION = "1.0.0a2+st103.1"
COMMIT_VERSION = "1.0.0a2+st201.1"
TASK_VERSION = "1.0.0a2+st301.1"
RECOVERY_VERSION = "1.0.0a2+st302.1"
REMOTE_VERSION = "1.0.0a2+st401.1"
COOPERATION_VERSION = "1.0.0a2+st402.1"
REMOTE_VERSIONS = (REMOTE_VERSION, COOPERATION_VERSION)
RECOVERY_VERSIONS = (RECOVERY_VERSION, COOPERATION_VERSION)
TASK_VERSIONS = (TASK_VERSION, *RECOVERY_VERSIONS)
COMMIT_VERSIONS = (COMMIT_VERSION, TASK_VERSION, RECOVERY_VERSION, *REMOTE_VERSIONS)
RECOVERY_MODES = ("checkpoint", "consume_only", "deterministic_reseed")


def uses_nodes(version, deployment):
    # ST-402 同时支持两种后端。既有远程部署缺省仍须走节点，不能因心跳缺失退回本地。
    return version in REMOTE_VERSIONS and not (
        version == COOPERATION_VERSION and deployment.get("backend") == "local"
    )


def catalog_plan(mode):
    return {"mode": mode, "binding_id": "catalog-v1", "snapshot_id": "P01-P10-v1", "seed_count": 10}

OUTPUT_VERSIONS = (OUTPUT_VERSION, *COMMIT_VERSIONS)
EXIT_VERSIONS = (EXIT_VERSION, *OUTPUT_VERSIONS)
FRAMEWORK_VERSIONS = (STRIDER_VERSION, DISPATCH_VERSION, *EXIT_VERSIONS)


# 当前商品目录的已知读写表。作业参数、HTTP、日志均不能指定表名。
CATALOG_ENTRIES = {"catalog_list": "Spider", "catalog_air": "AirSpider"}
TASK_ENTRIES = {**CATALOG_ENTRIES, "catalog_task": "TaskSpider"}
BATCH_ENTRIES = {**TASK_ENTRIES, "catalog_batch": "BatchSpider"}
TASK_TABLE = "catalog_tasks"
BATCH = {"source": "catalog_batch_tasks", "table": "catalog_batches", "name": "catalog_daily"}
PRIMARY_SINK = "default:catalog.products"
CATALOG_TARGETS = {PRIMARY_SINK: "products", "default:catalog.mirror": "product_mirror"}


def valid_targets(targets):
    return (
        isinstance(targets, dict)
        and PRIMARY_SINK in targets
        and all(k in CATALOG_TARGETS and v == CATALOG_TARGETS[k] for k, v in targets.items())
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
class Spider:
    name: str
    factory: str
    connections: tuple[str, ...]
    properties: dict[str, Integer]
    kind: str = "Spider"
    recovery_modes: tuple[str, ...] = ()
    cooperative: bool = False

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


def _entry(obj, framework_version):
    _fields(obj, "spider", "name kind factory execution queue recovery connections parameters")
    name = _name(obj["name"], "spider")
    supported = ("Spider", "AirSpider") if framework_version in COMMIT_VERSIONS else ("Spider",)
    if framework_version in TASK_VERSIONS:
        supported += ("TaskSpider", "BatchSpider")
    modes = ()
    if obj["recovery"] != {"mode": "none"}:
        if not (
            framework_version in RECOVERY_VERSIONS
            and name == "catalog_list" and obj["kind"] == "Spider"
            and obj["factory"] == "catalog.recovery:build_delivery"
            and obj["recovery"] == {"modes": list(RECOVERY_MODES)}
        ):
            raise ManifestError("未验证的恢复能力")
        modes = RECOVERY_MODES
    cooperative = (
        framework_version == COOPERATION_VERSION
        and name == "catalog_list" and obj["kind"] == "Spider"
        and obj["factory"] == "catalog.cooperation:build_delivery"
        and obj["execution"] == {"mode": "oneshot", "replicas": 1, "cooperative_consumers": 2}
        and type(obj["execution"]["cooperative_consumers"]) is int
    )
    if (
        obj["kind"] not in supported
        or (not cooperative and obj["execution"] != {"mode": "oneshot", "replicas": 1})
        or type(obj["execution"]["replicas"]) is not int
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
    return Spider(name, factory, connections, _parameters(obj["parameters"]), obj["kind"], modes, cooperative)


def parse_manifest(text: str, *, framework_version: str = STRIDER_VERSION) -> Manifest:
    try:
        doc = yaml.load(text, Loader=_Loader)
    except yaml.YAMLError as exc:
        raise ManifestError("清单 YAML 无效") from exc
    _fields(doc, "清单", "apiVersion project framework spiders")
    if doc["apiVersion"] != "strider.console/v1":
        raise ManifestError("不支持的清单版本")
    if framework_version not in FRAMEWORK_VERSIONS or doc["framework"] != {
        "name": "strider",
        "version": framework_version,
    }:
        raise ManifestError("框架版本不受支持或与登记版本不一致")
    if not isinstance(doc["spiders"], list) or not doc["spiders"]:
        raise ManifestError("缺少入口")
    spiders = {}
    for obj in doc["spiders"]:
        entry = _entry(obj, framework_version)
        if entry.name in spiders:
            raise ManifestError(f"重复入口 {entry.name}")
        spiders[entry.name] = entry
    return Manifest(_name(doc["project"], "项目"), spiders)

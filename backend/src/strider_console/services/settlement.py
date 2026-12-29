"""通用结算适配器注册表与准入契约。执行前必须验证结算能力，并将适配器摘要冻结进运行快照。"""

from dataclasses import dataclass, replace
import math

from strider_console.manifest import (
    SAFE_ID_RE,
    VERSION_RE,
    valid_batch_config,
    valid_current_batch,
    valid_identifier,
    valid_targets,
)
from strider_console.release_manifest import PROTOCOL_VERSIONS
from strider_console.services.snapshots import request_digest

TRANSACTION_VERSION = PROTOCOL_VERSIONS["settlement_adapter_version"]


def valid_queue_governance(value):
    if not isinstance(value, dict) or set(value) != {"completed_tombstone_ttl_seconds", "max_completed_tombstones"}:
        return False
    ttl, capacity = value["completed_tombstone_ttl_seconds"], value["max_completed_tombstones"]
    return (type(ttl) in (int, float) and ttl > 0 and (type(ttl) is int or math.isfinite(ttl))
            and type(capacity) is int and capacity >= 0)


def uses_native_task_inventory(snapshot: dict) -> bool:
    return (
        snapshot.get("spider_kind") in ("TaskSpider", "BatchSpider")
        and (snapshot.get("settlement") or {}).get("version") == TRANSACTION_VERSION
    )


def same_redis_process(snapshot: dict, identity: dict) -> bool:
    frozen = snapshot["deployment"].get("redis_identity") or {}
    return (
        identity.get("restarted") is False and bool(identity.get("process_run_id"))
        and all(identity.get(k) is not None and identity[k] == frozen.get(k)
                for k in ("dataset_id", "generation", "process_run_id"))
    )


def uses_native_spider_inventory(snapshot: dict) -> bool:
    return (
        snapshot.get("spider_kind") == "Spider" and "cooperation" not in snapshot
        and (snapshot.get("settlement") or {}).get("version") == TRANSACTION_VERSION
    )


def allows_empty_spider(snapshot: dict) -> bool:
    """恢复执行必须独立证明队列连续性，不能用本次没有领取替代。"""
    return uses_native_spider_inventory(snapshot) and snapshot.get("recovery_mode", "none") == "none"


class UnsupportedSettlement(Exception):
    """入口、部署或验收规则没有匹配的已登记结算适配器。"""

    def __init__(self, reason: str = "unsupported_settlement", *, evidence_reason=None):
        self.evidence_reason = evidence_reason
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class SettlementAdapter:
    adapter_id: str
    version: str
    spider_kinds: tuple[str, ...]
    requires_redis: bool
    requires_mysql: bool = True
    requires_run_result: bool = True
    requires_task_table: bool = False
    requires_batch_config: bool = False
    requires_artifact_check: bool = False
    supported_rules: frozenset[str] = frozenset({"min_inserted"})


_V1_ADAPTERS = (
    SettlementAdapter(
        adapter_id="strider.spider.transactional",
        version="1",
        spider_kinds=("Spider",),
        requires_redis=True,
    ),
    SettlementAdapter(
        adapter_id="strider.air_spider.transactional",
        version="1",
        spider_kinds=("AirSpider",),
        requires_redis=False,
    ),
    SettlementAdapter(
        adapter_id="strider.task_spider.transactional",
        version="1",
        spider_kinds=("TaskSpider",),
        requires_redis=True,
        requires_task_table=True,
    ),
    SettlementAdapter(
        adapter_id="strider.batch_spider.transactional",
        version="1",
        spider_kinds=("BatchSpider",),
        requires_redis=True,
        requires_batch_config=True,
    ),
    SettlementAdapter(
        adapter_id="script.process_exit",
        version="1",
        spider_kinds=("PythonScript",),
        requires_redis=False,
        requires_mysql=False,
        requires_run_result=False,
        supported_rules=frozenset(),
    ),
    SettlementAdapter(
        adapter_id="script.artifact_check",
        version="1",
        spider_kinds=("PythonScript",),
        requires_redis=False,
        requires_mysql=False,
        requires_run_result=False,
        requires_artifact_check=True,
        supported_rules=frozenset({"min_records"}),
    ),
)

# 新事务默认选择联合清单版本。原 v1 只按历史快照的显式版本读取。
BUILTIN_ADAPTERS = tuple(
    replace(adapter, version=TRANSACTION_VERSION) for adapter in _V1_ADAPTERS if adapter.requires_mysql
) + _V1_ADAPTERS

_REGISTRY: dict[tuple[str, str], SettlementAdapter] = {
    (adapter.adapter_id, adapter.version): adapter for adapter in BUILTIN_ADAPTERS
}
_DEFAULT_BY_KIND: dict[str, tuple[str, str]] = {}
for _adapter in BUILTIN_ADAPTERS:
    for _kind in _adapter.spider_kinds:
        _DEFAULT_BY_KIND.setdefault(_kind, (_adapter.adapter_id, _adapter.version))


def register_adapter(adapter: SettlementAdapter) -> None:
    if not SAFE_ID_RE.fullmatch(adapter.adapter_id) or not VERSION_RE.fullmatch(adapter.version):
        raise ValueError("结算适配器标识或版本无效")
    _REGISTRY[(adapter.adapter_id, adapter.version)] = adapter


def unregister_adapter(adapter_id: str, version: str | None = None) -> None:
    if version is not None:
        _REGISTRY.pop((adapter_id, version), None)
        return
    for key in [k for k in _REGISTRY if k[0] == adapter_id]:
        _REGISTRY.pop(key, None)


def get_adapter(adapter_id: str, version: str | None = None) -> SettlementAdapter | None:
    if not isinstance(adapter_id, str):
        return None
    if version is not None:
        return _REGISTRY.get((adapter_id, version))
    matches = [adapter for (aid, _), adapter in _REGISTRY.items() if aid == adapter_id]
    if not matches:
        return None
    matches.sort(key=lambda item: item.version)
    return matches[-1]


def default_adapter_for(kind: str) -> SettlementAdapter | None:
    key = _DEFAULT_BY_KIND.get(kind)
    return _REGISTRY.get(key) if key else None


def entry_sink_targets(readiness: dict | None, entry_name: str) -> dict[str, str] | None:
    if not isinstance(readiness, dict):
        return None
    if isinstance(readiness.get("entry_contracts"), dict) and entry_name in readiness["entry_contracts"]:
        return None
    per_entry = readiness.get("entry_sink_targets")
    if isinstance(per_entry, dict) and entry_name in per_entry:
        targets = per_entry[entry_name]
    else:
        targets = readiness.get("sink_targets")
    return targets if valid_targets(targets) else None


def entry_delivery(readiness: dict | None, entry_name: str) -> list[str] | None:
    if not isinstance(readiness, dict):
        return None
    if isinstance(readiness.get("entry_contracts"), dict) and entry_name in readiness["entry_contracts"]:
        return None
    per_entry = readiness.get("entry_deliveries")
    if isinstance(per_entry, dict) and entry_name in per_entry:
        delivery = per_entry[entry_name]
    else:
        delivery = readiness.get("delivery")
    return delivery if isinstance(delivery, list) else None


def valid_acceptance_rules(
    rules,
    sink_targets: dict[str, str],
    *,
    supported_rules: frozenset[str] = frozenset({"min_inserted"}),
    artifact_floors: dict[str, int] | None = None,
) -> bool:
    if not isinstance(rules, dict) or rules.keys() - supported_rules:
        return False
    if "min_inserted" in rules:
        limits = rules["min_inserted"]
        if (
            not isinstance(limits, dict)
            or not limits.keys() <= sink_targets.keys()
            or any(type(v) is not int or not 0 <= v <= 2**63 - 1 for v in limits.values())
        ):
            return False
    if "min_records" in rules:
        floors = artifact_floors or {}
        limits = rules["min_records"]
        if (
            not isinstance(limits, dict)
            or not limits.keys() <= floors.keys()
            or any(
                type(v) is not int or not floors[k] <= v <= 2**63 - 1
                for k, v in limits.items()
            )
        ):
            return False
    return True


def expected_script_contract(entry, *, adapter_id: str | None = None) -> dict | None:
    if not getattr(entry, "is_script", False) or getattr(entry, "script", None) is None:
        return None
    resolved_adapter = adapter_id or entry.settlement_adapter or "script.process_exit"
    contract: dict = {
        "runner": "python_script",
        "runtime_stack": entry.runtime_stack,
        "script": entry.script.as_dict(),
        "settlement_adapter": resolved_adapter,
    }
    artifacts = getattr(entry, "artifacts", ()) or ()
    if artifacts:
        contract["artifacts"] = [a.as_dict() for a in artifacts]
    caps = getattr(entry, "capabilities", None)
    if caps is not None and caps.session_mode == "shared_ref" and caps.session_ref:
        contract["session_ref"] = caps.session_ref
    if caps is not None and getattr(caps, "secret_ref", None):
        contract["secret_ref"] = caps.secret_ref
    if caps is not None and caps.checkpoint_mode == "file_cursor":
        contract["checkpoint_mode"] = "file_cursor"
        contract["checkpoint_max_bytes"] = caps.checkpoint_max_bytes or 65536
    return contract


def entry_script_contract(readiness: dict | None, entry_name: str) -> dict | None:
    if not isinstance(readiness, dict):
        return None
    contracts = readiness.get("entry_contracts")
    if isinstance(contracts, dict) and isinstance(contracts.get(entry_name), dict):
        return contracts[entry_name]
    return None


def settlement_config_digest(
    *,
    spider_kind: str,
    sink_targets: dict[str, str] | None = None,
    task_table: str | None = None,
    batch: dict | None = None,
    acceptance_rules: dict | None = None,
    script_contract: dict | None = None,
) -> str:
    payload: dict = {"spider_kind": spider_kind}
    if script_contract is not None:
        payload["script_contract"] = script_contract
    else:
        payload["sink_targets"] = sink_targets
    if task_table is not None:
        payload["task_table"] = task_table
    if batch is not None:
        payload["batch"] = batch
    if acceptance_rules is not None:
        payload["acceptance_rules"] = acceptance_rules
    return request_digest(payload)


def resolve_settlement(
    entry,
    bindings: dict | None,
    readiness: dict | None,
    acceptance_rules: dict | None = None,
) -> dict:
    """在发布、建作业、激活和受理前验证入口具备已登记且完整的结算能力。"""
    if entry.settlement_adapter:
        adapter = get_adapter(entry.settlement_adapter, entry.settlement_version)
    else:
        adapter = default_adapter_for(entry.kind)
    if (
        adapter is None or entry.kind not in adapter.spider_kinds
        or (adapter.requires_mysql and adapter.version != TRANSACTION_VERSION)
    ):
        raise UnsupportedSettlement("unsupported_settlement")

    if not isinstance(readiness, dict) or readiness.get("ready") is not True or readiness.get("strict") is not True:
        raise UnsupportedSettlement("unsupported_settlement")

    resources = readiness.get("resources")
    if not isinstance(bindings, dict) or not isinstance(resources, dict):
        raise UnsupportedSettlement("unsupported_settlement")
    if resources.keys() != bindings.keys() or not set(entry.connections) <= bindings.keys():
        raise UnsupportedSettlement("unsupported_settlement")

    if not adapter.requires_mysql:
        if entry.connections:
            raise UnsupportedSettlement("unsupported_settlement")
        expected_contract = expected_script_contract(entry, adapter_id=adapter.adapter_id)
        observed_contract = entry_script_contract(readiness, entry.name)
        if expected_contract is None or observed_contract != expected_contract:
            raise UnsupportedSettlement("unsupported_settlement")
        artifact_floors = None
        if adapter.requires_artifact_check:
            artifacts = getattr(entry, "artifacts", ()) or ()
            if not artifacts:
                raise UnsupportedSettlement("unsupported_settlement")
            artifact_floors = {a.id: a.min_records for a in artifacts}
        if acceptance_rules is not None and not valid_acceptance_rules(
            acceptance_rules,
            {},
            supported_rules=adapter.supported_rules,
            artifact_floors=artifact_floors,
        ):
            raise UnsupportedSettlement("unsupported_settlement")
        return {
            "adapter_id": adapter.adapter_id,
            "version": adapter.version,
            "config_digest": settlement_config_digest(
                spider_kind=entry.kind,
                script_contract=observed_contract,
                acceptance_rules=acceptance_rules,
            ),
        }

    sink_targets = entry_sink_targets(readiness, entry.name)
    if not sink_targets:
        raise UnsupportedSettlement("unsupported_settlement")

    delivery = entry_delivery(readiness, entry.name)
    if delivery != ["transactional"] * len(sink_targets):
        raise UnsupportedSettlement("unsupported_settlement")

    if not entry.connections:
        raise UnsupportedSettlement("unsupported_settlement")
    kinds = {
        resources[alias].get("kind")
        for alias in entry.connections
        if isinstance(resources.get(alias), dict)
    }
    expected_kinds = {"redis", "mysql"} if adapter.requires_redis else {"mysql"}
    if kinds != expected_kinds:
        raise UnsupportedSettlement("unsupported_settlement")

    task_table = None
    if adapter.requires_task_table:
        task_table = (readiness.get("task_tables") or {}).get(entry.name) or readiness.get("task_table")
        if not valid_identifier(task_table):
            raise UnsupportedSettlement("unsupported_settlement")

    batch = None
    if adapter.requires_batch_config:
        batch = (readiness.get("batches") or {}).get(entry.name) or readiness.get("batch")
        if not valid_current_batch(batch):
            raise UnsupportedSettlement("unsupported_settlement")

    if acceptance_rules is not None and not valid_acceptance_rules(
        acceptance_rules, sink_targets, supported_rules=adapter.supported_rules
    ):
        raise UnsupportedSettlement("unsupported_settlement")

    return {
        "adapter_id": adapter.adapter_id,
        "version": adapter.version,
        "config_digest": settlement_config_digest(
            spider_kind=entry.kind,
            sink_targets=sink_targets,
            task_table=task_table,
            batch=batch,
            acceptance_rules=acceptance_rules,
        ),
    }


def verify_snapshot_settlement(snapshot: dict) -> SettlementAdapter | None:
    """运行结算阶段按冻结快照复核结算适配器与配置摘要；缺证据或不匹配一律拒绝结算。"""
    if not isinstance(snapshot, dict):
        return None
    dep = snapshot.get("deployment")
    if not isinstance(dep, dict):
        return None
    kind = snapshot.get("spider_kind", "Spider")
    desc = snapshot.get("settlement")

    if (
        not isinstance(desc, dict)
        or desc.keys() != {"adapter_id", "version", "config_digest"}
        or not isinstance(desc["adapter_id"], str)
        or not isinstance(desc["version"], str)
        or not isinstance(desc["config_digest"], str)
    ):
        return None
    adapter = get_adapter(desc["adapter_id"], desc["version"])
    if adapter is None or kind not in adapter.spider_kinds:
        return None

    if not adapter.requires_mysql:
        script_contract = dep.get("script_contract")
        if not isinstance(script_contract, dict):
            return None
        if adapter.requires_artifact_check:
            from strider_console.services.artifact_verifier import validate_frozen_artifact_contract

            try:
                frozen_items = validate_frozen_artifact_contract(snapshot.get("artifact_contract"))
            except ValueError:
                return None
            declared_artifacts = script_contract.get("artifacts")
            if not isinstance(declared_artifacts, list) or len(declared_artifacts) != len(frozen_items):
                return None
            if {a.get("id") for a in declared_artifacts if isinstance(a, dict)} != {
                item["id"] for item in frozen_items
            }:
                return None
        expected = settlement_config_digest(
            spider_kind=kind,
            script_contract=script_contract,
            acceptance_rules=snapshot.get("acceptance_rules"),
        )
        if desc["config_digest"] != expected:
            return None
        return adapter

    sink_targets = dep.get("sink_targets")
    if not valid_targets(sink_targets):
        return None
    expected = settlement_config_digest(
        spider_kind=kind,
        sink_targets=sink_targets,
        task_table=dep.get("task_table") if adapter.requires_task_table else None,
        batch=dep.get("batch") if adapter.requires_batch_config else None,
        acceptance_rules=snapshot.get("acceptance_rules"),
    )
    if desc["config_digest"] != expected:
        return None

    if adapter.requires_task_table and not valid_identifier(dep.get("task_table")):
        return None
    if adapter.requires_batch_config and not valid_batch_config(
        dep.get("batch"), require_runs_table=True
    ):
        return None
    return adapter


def require_start_settlement(snapshot: dict) -> None:
    """只有与本代写端匹配的完整快照可以发 START。历史读取仍按原版解析。"""
    adapter = verify_snapshot_settlement(snapshot)
    if (adapter and adapter.requires_redis and adapter.version == TRANSACTION_VERSION
            and "queue_governance" not in snapshot["deployment"]):
        raise UnsupportedSettlement(evidence_reason="missing_queue_governance")
    if (
        adapter is None or (adapter.requires_mysql and adapter.version != TRANSACTION_VERSION)
        or (adapter.requires_redis and not valid_queue_governance(snapshot["deployment"].get("queue_governance")))
        or (adapter.requires_batch_config and not valid_current_batch(snapshot["deployment"].get("batch")))
    ):
        raise UnsupportedSettlement("unsupported_settlement")


def check_recovery_settlement(snapshot, entry, target) -> None:
    require_start_settlement(snapshot)
    if not entry.is_script and entry.kind != "AirSpider":
        actual = target.readiness.get("queue_governance")
        frozen = snapshot["deployment"].get("queue_governance")
        if (not valid_queue_governance(frozen) or not isinstance(actual, dict)
                or not valid_queue_governance(actual.get(entry.name)) or actual.get(entry.name) != frozen):
            raise UnsupportedSettlement("unsupported_settlement")
    current = resolve_settlement(entry, target.bindings, target.readiness, snapshot["acceptance_rules"])
    if current != snapshot["settlement"]:
        raise UnsupportedSettlement("unsupported_settlement")

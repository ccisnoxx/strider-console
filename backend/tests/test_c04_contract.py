"""a3 预检、冻结和实际发送使用同一份投种声明。"""

from types import SimpleNamespace

import pytest
from strider import control

from strider_console.adapters.strider.dispatch import InvalidStart, start_inputs
from strider_console.adapters.strider.preflight import _cooperation_binding, _recovery_plans
from strider_console.manifest import valid_binding_meta, valid_recovery_plan
from strider_console.services.resources import mysql_key, redis_key
from strider_console.services.run_directives import new_control_run_id
from strider_console.services.snapshots import request_digest
from tests.fixtures_settlement import freeze_transaction


@pytest.mark.parametrize("count", [0, 3, 2**31 - 1, None, True, False, -1, 1.0, "1", 2**31, "absent"])
def test_seed_count_parity(count):
    meta = {"binding_id": "b", "snapshot_id": "s"}
    if count != "absent":
        meta["seed_count"] = count
    target = SimpleNamespace(__strider_cooperation_binding__=meta)
    recovery = {"mode": "checkpoint", **meta}
    group = {
        "runtime_run_id": "group", "seeder_id": "a", "consumer_ids": ["b"], **meta,
    }
    run_id = new_control_run_id(spider=True)
    snapshot = {
        "entry": "orders", "spider_kind": "Spider", "control_run_id": run_id,
        "resource_keys": [
            mysql_key("server", "db", "orders"),
            *(redis_key("ds", 0, kind, f"orders:{run_id}", generation=1) for kind in ("queue", "outbox")),
        ], "parameters": {},
        "resource_policy": {"sink_lock": "exclusive_table"},
        "runtime_run_id": run_id, "recovery_plan": recovery, "recovery_mode": "checkpoint",
    }
    snapshot["deployment"] = {"sink_targets": {"s": "orders"}, "bindings": {"biz": "server"}}
    freeze_transaction(snapshot)
    if type(count) is int and count in (0, 3, 2**31 - 1):
        assert valid_binding_meta(meta) and valid_recovery_plan(recovery)
        assert _cooperation_binding(target) == meta
        assert control.CooperationPlan.from_dict(group).seed_count == count
        options, _ = start_inputs(snapshot, request_digest(snapshot), None)
        assert options["recovery_plan"].to_dict() == recovery
    else:
        assert not valid_binding_meta(meta) and not valid_recovery_plan(recovery)
        assert _cooperation_binding(target) is None
        with pytest.raises(ValueError):
            control.CooperationPlan.from_dict(group)
        with pytest.raises((TypeError, ValueError)):
            control.RecoveryPlan(**recovery)
        with pytest.raises(InvalidStart, match="invalid_start_plan"):
            start_inputs(snapshot, request_digest(snapshot), None)


def test_preflight_never_overwrites_binding_or_collapses_conflicting_plans():
    meta = {"snapshot_id": "s", "seed_count": 0}
    target = SimpleNamespace(__strider_cooperation_binding__="b", __strider_cooperation_plan__=meta)
    assert _cooperation_binding(target) == {"binding_id": "b", **meta}
    target.__strider_cooperation_plan__ = {**meta, "binding_id": "other"}
    assert _cooperation_binding(target) is None
    plan = control.RecoveryPlan("checkpoint", "b", "s", 0)
    target.__strider_recovery_plans__ = [plan, plan]
    assert _recovery_plans(target, ["checkpoint"]) is None
    modes = ["checkpoint", "consume_only"]
    target.__strider_recovery_plans__ = [plan, control.RecoveryPlan("consume_only", "b", "s", 1)]
    assert _recovery_plans(target, modes) is None
    target.__strider_recovery_plans__ = [plan, control.RecoveryPlan("consume_only", "b", "s", 0)]
    assert _recovery_plans(target, modes) == ({"binding_id": "b", **meta}, plan)


@pytest.mark.parametrize("missing", ["docker_seed_protocol", "node_checks", "old_protocol"])
def test_docker_recovery_cannot_replay_unverified_snapshot(missing):
    from strider_console.release_manifest import PROTOCOL_VERSIONS
    from strider_console.services.snapshots import supports_operation

    deployment = {
        "backend": "docker", "local_operations": ["diagnostics", "recovery", "rerun"],
        "sink_targets": {"s": "orders"}, "docker_seed_protocol": dict(PROTOCOL_VERSIONS),
        "node_checks": "a" * 64,
    }
    snapshot = {
        "entry": "orders", "spider_kind": "Spider", "control_run_id": "first", "runtime_run_id": "first",
        "recovery_mode": "checkpoint", "deployment": deployment,
        "recovery_plan": {"mode": "checkpoint", "snapshot_id": "s", "binding_id": "b", "seed_count": 1},
    }
    freeze_transaction(snapshot)
    assert supports_operation(snapshot, "recover") and supports_operation(snapshot, "rerun")
    if missing == "old_protocol":
        deployment["docker_seed_protocol"]["control_protocol_version"] = "2"
    else:
        deployment.pop(missing)
    assert supports_operation(snapshot, "diagnostics")
    assert not supports_operation(snapshot, "recover") and not supports_operation(snapshot, "rerun")
    with pytest.raises(InvalidStart, match="invalid_start_plan"):
        start_inputs(snapshot, request_digest(snapshot), None)

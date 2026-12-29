"""本地主进程和节点执行器共用的冻结写入范围。"""

import json

import pytest

from strider_console.adapters.strider.dispatch import InvalidStart, start_inputs
from strider_console.adapters.strider.sink_guard import guarded_environment, launch_directives
from strider_console.services.resources import mysql_key, redis_key
from strider_console.services.run_directives import new_control_run_id, parse_and_verify_directives
from strider_console.services.snapshots import request_digest
from tests.fixtures_settlement import freeze_transaction


def snapshot(dry_run=False):
    rid = new_control_run_id(spider=True, directive_kind="dry_run" if dry_run else None)
    return freeze_transaction({
        "entry": "orders", "spider_kind": "Spider", "runtime_run_id": rid, "control_run_id": rid,
        "deployment": {
            "bindings": {"business": "mysql"},
            "sink_targets": {"default:main": "orders", "audit:aux": "audit_log"},
        },
        "resource_keys": [
            redis_key("ds", 0, kind, f"orders:{rid}", generation=1) for kind in ("queue", "outbox")
        ] + [mysql_key("mysql", "biz", table) for table in ("orders", "audit_log")],
        "parameters": {"scenario": 1}, "resource_policy": {"sink_lock": "exclusive_table"},
        "dry_run": dry_run,
    })


@pytest.mark.parametrize("fault", ["lock", "server", "table", "untagged"])
def test_refuse_incomplete_sink_contract_before_start(fault):
    snap = snapshot()
    if fault == "lock":
        snap["resource_keys"].pop()
    elif fault == "server":
        snap["resource_keys"][-1] = mysql_key("other", "biz", "audit_log")
    elif fault == "table":
        snap["deployment"]["sink_targets"]["audit:aux"] = "orders"
    else:
        snap["control_run_id"] = new_control_run_id()
    with pytest.raises(InvalidStart):
        start_inputs(snap, request_digest(snap), None)


@pytest.mark.parametrize("dry_run", [True, False])
def test_required_guard_and_original_parameters(dry_run):
    snap = snapshot(dry_run)
    digest = request_digest(snap)
    _, pointer = start_inputs(snap, digest, None)
    assert request_digest(snap) == digest
    with pytest.raises(ValueError, match="digest_mismatch"):
        parse_and_verify_directives(json.dumps(pointer), expected_digest="other")
    opts = {"target": "app:orders", "bootstrap_envelope": {"parameters": snap["parameters"]}}
    cid = snap["control_run_id"]
    for broken in (None, {"dry_run": True}, {"sink_digest": "partial"}):
        with pytest.raises(RuntimeError):
            launch_directives(lambda *_: broken, cid, opts)
    parsed = parse_and_verify_directives(json.dumps(pointer), expected_digest=digest)
    if dry_run:
        with pytest.raises(RuntimeError, match="dry_run"):
            launch_directives(lambda *_: {"sink_digest": parsed["sink_digest"]}, cid, opts)
    env = guarded_environment(opts, launch_directives(lambda *_: parsed, cid, opts))
    assert env["CONSOLE_SINK_FACTORY"] == "app:orders" and "sink_guard" in opts["target"]
    assert opts["bootstrap_envelope"] == {"parameters": {"scenario": 1}}

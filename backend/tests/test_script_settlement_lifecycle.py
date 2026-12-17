"""WP4 单测：script.process_exit 结算准入、无连接资源锁、混合部署隔离与 NOT_CONFIGURED 验收矩阵。"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
import yaml

from strider_console.adapters.strider.evidence import settlement as read_settlement
from strider_console.manifest import parse_manifest
from strider_console.services.delivery import assess_observation
from strider_console.services.resources import job_slot, resource_keys
from strider_console.services.settlement import (
    UnsupportedSettlement,
    entry_sink_targets,
    expected_script_contract,
    resolve_settlement,
    verify_snapshot_settlement,
)


def _script_entry():
    manifest_text = yaml.safe_dump(
        {
            "apiVersion": "strider.console/v1",
            "project": "commerce",
            "framework": {"name": "strider", "version": "1.0.0a2+st402.1"},
            "entries": [
                {
                    "name": "daily_sync",
                    "kind": "PythonScript",
                    "script": {"path": "scripts/sync.py"},
                    "execution": {"mode": "oneshot", "replicas": 1},
                    "parameters": {
                        "type": "object",
                        "additionalProperties": False,
                        "properties": {
                            "biz_date": {
                                "type": "string",
                                "format": "date",
                                "default": "2026-12-17",
                            }
                        },
                    },
                }
            ],
        },
        sort_keys=False,
    )
    return parse_manifest(manifest_text).entries["daily_sync"]


def _script_readiness(entry, *, extra_sink_targets=None):
    readiness = {
        "ready": True,
        "strict": True,
        "entries": {entry.name: "PythonScript"},
        "entry_contracts": {entry.name: expected_script_contract(entry)},
        "resources": {},
    }
    if extra_sink_targets:
        readiness["sink_targets"] = extra_sink_targets
    return readiness


def _script_snapshot(entry, readiness):
    settled = resolve_settlement(entry, {}, readiness, {})
    return {
        "project_id": "commerce",
        "job_id": "job_1",
        "entry": entry.name,
        "entry_kind": "PythonScript",
        "spider_kind": "PythonScript",
        "runner_type": "python_script",
        "runtime_stack": "python",
        "trigger_id": "tr_1",
        "crawl_run_id": "run_1",
        "runtime_run_id": "rt_1",
        "execution_id": "exec_1",
        "control_run_id": "ctrl_1",
        "acceptance_rules": {},
        "deployment": {
            "id": "dep_1",
            "environment": "test",
            "backend": "local",
            "script_contract": readiness["entry_contracts"][entry.name],
            "local_operations": ["rerun"],
        },
        "settlement": settled,
    }


def _worker(**kwargs):
    defaults = {
        "id": "exec_1",
        "control_run_id": "ctrl_1",
        "owner_epoch": 1,
        "control_status": "succeeded",
        "exit_status": "VERIFIED",
        "exit_code": 0,
        "evidence_status": "CONFIRMED",
        "recovery": None,
    }
    defaults.update(kwargs)
    return SimpleNamespace(**defaults)


def test_script_settlement_admission_and_mixed_deployment_sink_isolation():
    entry = _script_entry()
    readiness = _script_readiness(entry, extra_sink_targets={"mysql_main": "items"})

    # 混合部署中 PythonScript 绝不误继承同发布 Strider 的 sink_targets
    assert entry_sink_targets(readiness, entry.name) is None

    resolved = resolve_settlement(entry, {}, readiness, {})
    assert resolved["adapter_id"] == "script.process_exit"
    assert resolved["version"] == "1"

    # 不允许给 process_exit 传入 min_inserted 等无效规则
    with pytest.raises(UnsupportedSettlement):
        resolve_settlement(entry, {}, readiness, {"min_inserted": {"mysql_main": 10}})

    # 无连接脚本仅占 job_slot
    keys = resource_keys("job_1", entry.name, entry.connections, {}, readiness, "rt_1", kind="PythonScript")
    assert keys == [job_slot("job_1")]


def test_script_snapshot_verification_and_evidence_shortcut():
    entry = _script_entry()
    readiness = _script_readiness(entry)
    snap = _script_snapshot(entry, readiness)

    adapter = verify_snapshot_settlement(snap)
    assert adapter is not None
    assert adapter.adapter_id == "script.process_exit"

    # 篡改 script_contract 必须被摘要核验拦截
    tampered = {**snap, "deployment": {**snap["deployment"], "script_contract": {"runner": "tampered"}}}
    assert verify_snapshot_settlement(tampered) is None

    # evidence.settlement 不需要连接任何业务 Redis/MySQL
    facts = read_settlement({}, snap)
    assert facts == {
        "inventory": None,
        "check": {"tasks": None, "inputs": {}, "failures": [], "gaps": []},
        "gaps": [],
    }


def test_script_assessment_truth_table():
    entry = _script_entry()
    readiness = _script_readiness(entry)
    snap = _script_snapshot(entry, readiness)
    empty_check = {"tasks": None, "inputs": {}, "failures": [], "gaps": []}

    # 1. 正常退出 exit_code=0 -> NOT_CONFIGURED 且可释放锁
    receipt_ok = {"run_id": "ctrl_1", "owner_epoch": 1, "status": "succeeded", "exit_code": 0, "run_result": None}
    res, unsettled = assess_observation(_worker(), snap, receipt_ok, empty_check, summaries=[])
    assert res["acceptance_status"] == "NOT_CONFIGURED"
    assert res["delivery_status"] == "not_applicable"
    assert res["run_result"] is None
    assert res["risks"] == []
    assert unsettled == []

    # 2. 非零退出 -> FAILED 且释放锁（无框架队列在途）
    receipt_fail = {"run_id": "ctrl_1", "owner_epoch": 1, "status": "failed", "exit_code": 2, "run_result": None}
    res_fail, unsettled_fail = assess_observation(
        _worker(control_status="failed", exit_code=2), snap, receipt_fail, empty_check, summaries=[]
    )
    assert res_fail["acceptance_status"] == "FAILED"
    assert "nonzero_exit" in res_fail["risks"]
    assert "control.failed" in res_fail["risks"]
    assert unsettled_fail == []

    # 3a. 退出未核实且仍在等待回执 -> PENDING 且保留锁
    res_wait, unsettled_wait = assess_observation(
        _worker(exit_status="UNVERIFIED", exit_code=None, evidence_status="PENDING"),
        snap,
        None,
        empty_check,
        summaries=[],
    )
    assert res_wait["acceptance_status"] == "PENDING"
    assert "exit_unverified" in unsettled_wait
    assert "missing_receipt" in unsettled_wait

    # 3b. 退出未核实且证据缺失 -> UNKNOWN 且保留锁转人工核对
    res_unv, unsettled_unv = assess_observation(
        _worker(exit_status="UNVERIFIED", exit_code=None, evidence_status="MISSING"),
        snap,
        None,
        empty_check,
        summaries=[],
    )
    assert res_unv["acceptance_status"] == "UNKNOWN"
    assert "exit_unverified" in unsettled_unv
    assert "missing_receipt" in unsettled_unv

    # 4. 回执冲突（退出码不一致） -> UNKNOWN 且保留锁
    receipt_bad = {"run_id": "ctrl_1", "owner_epoch": 1, "status": "succeeded", "exit_code": 9, "run_result": None}
    res_conf, unsettled_conf = assess_observation(_worker(), snap, receipt_bad, empty_check, summaries=[])
    assert res_conf["acceptance_status"] == "UNKNOWN"
    assert "receipt_conflict" in unsettled_conf

    # 5. 未启动 -> NOT_APPLICABLE 且无未决锁
    res_ns, unsettled_ns = assess_observation(
        _worker(control_status=None, exit_status="NOT_STARTED", exit_code=None, evidence_status="CONFIRMED"),
        snap,
        None,
        empty_check,
        summaries=[],
    )
    assert res_ns["acceptance_status"] == "NOT_APPLICABLE"
    assert unsettled_ns == []

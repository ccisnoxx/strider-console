"""RFC-002 Phase 3 Track C 独立安全与并发审计回归测试（覆盖 P0-1/2、P1-1/2/3/4、P2-1/2/3、P3-2）。"""

from __future__ import annotations

import errno
import json
import os
import stat
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import sqlalchemy as sa
import yaml

from strider_console.adapters.strider import evidence as strider_evidence
from strider_console.adapters.strider.output import DockerLoggingBackend, LoggingBackend
from strider_console.dispatcher import auto_recovery, recovery
from strider_console.models import (
    audit_log,
    auto_recovery_attempt,
    crawl_run,
    deployment,
    dispatch_outbox,
    execution,
    job,
    pending_trigger,
    release,
    resource_claim,
    run_checkpoint,
    run_operation,
    trigger_record,
)
from strider_console.node_agent import NodeAgent, NodeConfig
from strider_console.profiles import DEFAULT_PROFILE_NAME
from strider_console.manifest import ScriptSpec, parse_manifest
from strider_console.services.settlement import expected_script_contract
from strider_console.runners.python_script import PythonScriptRunner, ScriptRuntimeConfig
from strider_console.scheduler import pending as pending_scheduler
from strider_console.services import (
    access,
    checkpoints,
    details,
    evidence,
    history,
    jobs,
    logs,
    monitoring_rollup,
    publications,
    resources,
    schedules,
    stops,
    triggers,
)
from strider_console.services.run_directives import (
    build_run_directives,
    canonical_json_bytes,
    canonical_json_sha256,
    expected_directive_kind,
    new_control_run_id,
    parse_and_verify_directives,
    run_directive_redis_key,
)
from tests.test_script_checkpoint_recovery import (
    _FakeControl,
    _FakeRedis,
    _seed_docker_checkpoint_env,
)


def _complete_failed_script_run(
    engine,
    run_id: str,
    *,
    attempt: int = 1,
    cp_report: dict | None = None,
    exit_code: int = 2,
) -> object:
    with engine.begin() as conn:
        w = conn.execute(
            sa.select(execution).where(
                execution.c.crawl_run_id == run_id, execution.c.attempt == attempt
            )
        ).one()
        snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.execution_id == w.id, dispatch_outbox.c.action == "START")
            .values(phase="CONFIRMED")
        )
        settled = {
            "inventory": None,
            "check": {"tasks": None, "inputs": {}, "failures": [], "gaps": []},
            "gaps": [],
            **({"checkpoint": cp_report} if cp_report is not None else {}),
        }
        evidence.apply_observation(
            conn,
            w,
            snap,
            {
                "owner_epoch": 1,
                "status": "failed",
                "observation": {
                    "activation_stage": "finished",
                    "identity": {"pid": 3100 + attempt, "started_at": "2026-12-17T00:00:00Z"},
                    "launch_pending": False,
                    "termination_unverified": False,
                    "exit_code": exit_code,
                    "finished_at": f"2026-12-17T00:0{attempt}:00Z",
                    "exit_proof": {
                        "exit_code": exit_code,
                        "source": "docker",
                        "verified": True,
                        "observed_at": f"2026-12-17T00:0{attempt}:00Z",
                    },
                    "receipt": {
                        "run_id": w.control_run_id,
                        "owner_epoch": 1,
                        "status": "failed",
                        "exit_code": exit_code,
                        "run_result": None,
                    },
                    "receipt_at": f"2026-12-17T00:0{attempt}:00Z",
                },
            },
            settled,
            {"observed_at": sa.text("UTC_TIMESTAMP(6)"), "observation_failed_at": None},
        )
        return w


def _node_report_both(dep, ident, node_id):
    return {
        "namespace": publications.node_namespace("ns_cp_e2e", node_id),
        "capacity": 4,
        "labels": [],
        "observed_at": "2026-12-17T00:00:00Z",
        "checks": {},
    }


def _node_report_only(healthy_nodes: set[str]):
    def _fn(dep, ident, node_id):
        if node_id not in healthy_nodes:
            raise publications.Rejected("node_stale")
        return _node_report_both(dep, ident, node_id)

    return _fn


def _enqueue_op(conn, op_id: str, run_id: str, exec_id: str, kind: str) -> str:
    conn.execute(
        run_operation.insert().values(
            id=op_id,
            crawl_run_id=run_id,
            execution_id=exec_id,
            account_id="acc_cp_e2e",
            session_ref="tok_cp_e2e",
            kind=kind,
            request_key=f"rk_{op_id}",
            state="PENDING",
        )
    )
    return op_id


def test_p0_1_node_agent_uses_real_store_attribute():
    """P0-1: NodeAgent 仅拥有 self.store（无 self._store），profile 与 directive 解析不得触发 AttributeError。"""
    agent = object.__new__(NodeAgent)
    assert not hasattr(agent, "_store")
    agent.context = SimpleNamespace(node_namespace="ns_p01")
    agent._manifest_profile_by_factory = {"pkg:fn": "heavy-mem"}
    agent._redis = MagicMock()
    agent.store = MagicMock(spec_set=["get"])

    dry_rid = new_control_run_id(directive_kind="dry_run")
    agent.store.get.return_value = SimpleNamespace(
        request_digest="dig_p01",
        cooperation=None,
    )

    # 1. _resolve_run_profile 正确通过 self.store 校验 digest 并采用白名单模板
    agent._redis.get.return_value = json.dumps(
        {"profile": "heavy-mem", "digest": "dig_p01"}
    ).encode("utf-8")
    assert agent._resolve_run_profile(dry_rid, "pkg:fn") == "heavy-mem"

    # 摘要不符时安全回退默认模板（或清单模板），不静默忽略
    agent._redis.get.return_value = json.dumps(
        {"profile": "heavy-mem", "digest": "wrong"}
    ).encode("utf-8")
    assert agent._resolve_run_profile(dry_rid, None) == DEFAULT_PROFILE_NAME

    # 2. _resolve_run_directives 正确通过 self.store 校验 digest 并返回 dry_run 指令
    raw_dir = canonical_json_bytes(
        build_run_directives(
            {"dry_run": True, "dry_run_options": {"timeout_seconds": 90}},
            digest="dig_p01",
        )
    )
    agent._redis.get.return_value = raw_dir
    resolved = agent._resolve_run_directives(dry_rid, "pkg:fn")
    assert resolved == {"dry_run": True, "timeout_seconds": 90}
    agent.store.get.return_value = SimpleNamespace(request_digest="other")
    with pytest.raises(ValueError, match="directive_digest_mismatch"):
        agent._resolve_run_directives(dry_rid, "pkg:fn")


def test_p0_2_directives_fail_closed_on_missing_key_or_unverifiable_digest(tmp_path):
    """P0-2: 缺失 Redis 指令键或 expected_digest 为空时一律 fail-closed，严禁静默降级生产运行。"""
    dry_rid = new_control_run_id(directive_kind="dry_run")
    cp_rid = new_control_run_id(directive_kind="checkpoint")
    normal_rid = new_control_run_id()

    assert expected_directive_kind(dry_rid) == "dry_run"
    assert expected_directive_kind(cp_rid) == "checkpoint"
    assert expected_directive_kind(normal_rid) is None

    # 1. parse_and_verify_directives 绝不允许 expected_digest=None 或空串绕过摘要校验
    raw = canonical_json_bytes({"dry_run": True, "timeout_seconds": 60, "digest": "dig_ok"})
    with pytest.raises(ValueError, match="directive_digest_mismatch"):
        parse_and_verify_directives(raw, expected_digest=None)
    with pytest.raises(ValueError, match="directive_digest_mismatch"):
        parse_and_verify_directives(raw, expected_digest="")
    assert parse_and_verify_directives(raw, expected_digest="dig_ok") == {
        "dry_run": True,
        "timeout_seconds": 60,
    }

    # 2. NodeAgent._resolve_run_directives 在 Redis 丢键或 store 不可核验时 fail-closed
    agent = object.__new__(NodeAgent)
    agent.context = SimpleNamespace(node_namespace="ns_p02")
    agent._redis = MagicMock()
    agent.store = MagicMock(spec_set=["get"])
    agent._redis.get.return_value = None

    assert agent._resolve_run_directives(normal_rid) is None
    with pytest.raises(RuntimeError, match="missing_required_run_directives"):
        agent._resolve_run_directives(dry_rid)
    with pytest.raises(RuntimeError, match="missing_required_run_directives"):
        agent._resolve_run_directives(cp_rid)

    # Redis 有键但 store 无法提供 request_digest -> 拒绝启动
    agent._redis.get.return_value = raw
    agent.store.get.return_value = SimpleNamespace(request_digest=None)
    with pytest.raises(RuntimeError, match="directive_digest_unverifiable"):
        agent._resolve_run_directives(dry_rid)

    # 3. DockerLoggingBackend 与 LoggingBackend 在 directive_resolver 缺失或返回 None 时 fail-closed
    docker_backend = DockerLoggingBackend(
        "worker:test",
        tmp_path / "docker_logs",
        node_id="node-a",
        checkpoint_root=tmp_path / "cp",
        checkpoint_targets={"pkg:sync"},
        directive_resolver=lambda rid, tgt: None,
    )
    with pytest.raises(RuntimeError, match="missing_required_run_directives"):
        docker_backend.spawn(
            run_id=dry_rid,
            owner_epoch=1,
            target="pkg:sync",
            bootstrap_envelope={},
            activation_token="tok",
            activation_timeout_seconds=10,
            env={},
        )
    with pytest.raises(RuntimeError, match="missing_required_run_directives"):
        docker_backend.spawn(
            run_id=cp_rid,
            owner_epoch=1,
            target="pkg:sync",
            bootstrap_envelope={},
            activation_token="tok",
            activation_timeout_seconds=10,
            env={},
        )

    local_backend = LoggingBackend(
        tmp_path / "local_logs",
        checkpoint_root=tmp_path / "cp_local",
        checkpoint_targets={"pkg:sync"},
        directive_resolver=None,
    )
    with pytest.raises(RuntimeError, match="missing_required_run_directives"):
        local_backend.spawn(run_id=cp_rid, owner_epoch=1, target="pkg:sync")


def test_p1_1_script_checkpoint_not_started_releases_session_slot(console_engine):
    """P1-1: 携带非并发 shared_ref 会话的 script_checkpoint 恢复尝试 NOT_STARTED 时必须释放 session_slot。"""
    with console_engine.begin() as conn:
        dep_id, jid, op_sess = _seed_docker_checkpoint_env(conn)
        # 在发布清单与部署就绪证明中启用非并发 shared_ref 会话
        rel_id = conn.scalar(sa.select(deployment.c.release_id).where(deployment.c.id == dep_id))
        old_manifest, registered = conn.execute(
            sa.select(release.c.manifest, release.c.framework_version).where(release.c.id == rel_id)
        ).one()
        m_doc = yaml.safe_load(old_manifest)
        m_doc["entries"][0]["capabilities"]["session"] = {
            "mode": "shared_ref",
            "ref": "login_cookie_pool",
            "restore_strategy": "storage_state",
        }
        updated_manifest = yaml.safe_dump(m_doc, sort_keys=False)
        parsed = parse_manifest(updated_manifest, framework_version=registered)
        conn.execute(
            release.update().where(release.c.id == rel_id).values(manifest=updated_manifest)
        )
        old_readiness = conn.scalar(
            sa.select(deployment.c.readiness).where(deployment.c.id == dep_id)
        )
        new_readiness = {
            **old_readiness,
            "entry_contracts": {
                **(old_readiness.get("entry_contracts") or {}),
                "resumable_sync": expected_script_contract(parsed.entries["resumable_sync"]),
            },
            "session_bindings": {
                "login_cookie_pool": {
                    "kind": "storage_state",
                    "scope": "project_env",
                    "ttl_seconds": 3600,
                    "allow_concurrent": False,
                }
            },
        }
        conn.execute(
            deployment.update().where(deployment.c.id == dep_id).values(readiness=new_readiness)
        )

    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        run_id = triggers.submit(console_engine, op_sess, jid, "p1-1-run1", {})["crawl_run_id"]

    # 确认 attempt 1 确实占用了 session_slot
    with console_engine.connect() as conn:
        keys1 = conn.scalars(
            sa.select(resource_claim.c.resource_key).where(resource_claim.c.crawl_run_id == run_id)
        ).all()
        assert any(json.loads(k)[0] == "session" for k in keys1)

    cp1 = {"last_completed_page": 2}
    _complete_failed_script_run(
        console_engine,
        run_id,
        attempt=1,
        cp_report={
            "state": "COMMITTED",
            "payload_json": cp1,
            "payload_sha256": canonical_json_sha256(cp1),
            "payload_bytes": len(canonical_json_bytes(cp1)),
            "cursor_summary": checkpoints.build_cursor_summary(cp1),
            "error_code": None,
        },
    )

    # 发起 attempt 2 script_checkpoint 恢复 -> 占回 job/node/session 槽
    with console_engine.begin() as conn:
        w1 = conn.execute(
            sa.select(execution).where(execution.c.crawl_run_id == run_id, execution.c.attempt == 1)
        ).one()
        op_id = _enqueue_op(conn, "op_p1_1_rec1", run_id, w1.id, "recover")

    fake_ctrl = _FakeControl(dep_id, {}, _FakeRedis())
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        recovery.process_recovery(console_engine, fake_ctrl)

    with console_engine.begin() as conn:
        op_row = conn.execute(sa.select(run_operation).where(run_operation.c.id == op_id)).one()
        assert op_row.state == "ACCEPTED", op_row.reason
        w2 = conn.execute(
            sa.select(execution).where(execution.c.crawl_run_id == run_id, execution.c.attempt == 2)
        ).one()
        assert expected_directive_kind(w2.control_run_id) == "checkpoint"
        start2 = conn.execute(
            sa.select(dispatch_outbox).where(
                dispatch_outbox.c.execution_id == w2.id, dispatch_outbox.c.action == "START"
            )
        ).one()
        # 模拟 attempt 2 启动前被取消进入 NOT_STARTED
        stops.cancel_unstarted(conn, w2, start2, rejected=True, reason="operator_cancelled")

    # 关键断言：session_slot / job_slot / node_slot 必须全部清空，不能死锁
    with console_engine.connect() as conn:
        remaining = conn.scalars(
            sa.select(resource_claim.c.resource_key).where(resource_claim.c.crawl_run_id == run_id)
        ).all()
        assert remaining == []

    # 随后可继续再次发起恢复，不会因自己残留 session_slot 报 resource_busy
    with console_engine.begin() as conn:
        op_id2 = _enqueue_op(conn, "op_p1_1_rec2", run_id, w2.id, "recover")
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        recovery.process_recovery(console_engine, fake_ctrl)
    with console_engine.connect() as conn:
        op_row2 = conn.execute(sa.select(run_operation).where(run_operation.c.id == op_id2)).one()
        assert op_row2.state == "ACCEPTED", op_row2.reason


def test_p1_2_unobserved_attempt_forces_live_probe_and_prevents_invalid_bypass(console_engine):
    """P1-2: 结算采集 UNAVAILABLE 致最新 attempt 无记录时，强制阶段 2 在线核验，严禁越级回退或绕过 INVALID。"""
    with console_engine.begin() as conn:
        dep_id, jid, op_sess = _seed_docker_checkpoint_env(
            conn,
            auto_policy={
                "enabled": True,
                "strategy": "recover_then_rerun",
                "retry_on": ["runtime_failed"],
                "max_retries": 2,
                "initial_delay_seconds": 10,
                "backoff_multiplier": 2.0,
                "max_delay_seconds": 60,
                "window_seconds": 3600,
                "window_max_restarts": 5,
            },
        )

    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        run_id = triggers.submit(console_engine, op_sess, jid, "p1-2-run", {})["crawl_run_id"]

    cp1 = {"last_completed_page": 2}
    w1 = _complete_failed_script_run(
        console_engine,
        run_id,
        attempt=1,
        cp_report={
            "state": "COMMITTED",
            "payload_json": cp1,
            "payload_sha256": canonical_json_sha256(cp1),
            "payload_bytes": len(canonical_json_bytes(cp1)),
            "cursor_summary": checkpoints.build_cursor_summary(cp1),
            "error_code": None,
        },
    )

    # 恢复到 attempt 2
    with console_engine.begin() as conn:
        op1 = _enqueue_op(conn, "op_p1_2_rec1", run_id, w1.id, "recover")
    fake_ctrl = _FakeControl(dep_id, {}, _FakeRedis())
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        recovery.process_recovery(console_engine, fake_ctrl)
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(run_operation.c.state).where(run_operation.c.id == op1)) == "ACCEPTED"

    # attempt 2 失败结算时代理 UNAVAILABLE -> 表中无 attempt 2 记录
    w2 = _complete_failed_script_run(
        console_engine,
        run_id,
        attempt=2,
        cp_report={"state": "UNAVAILABLE", "error_code": "checkpoint_reader_unavailable"},
    )

    with console_engine.connect() as conn:
        cp_res, cp_err = checkpoints.resolve_recoverable_checkpoint(conn, run_id, up_to_attempt=2)
        assert cp_res is None
        assert cp_err == "checkpoint_unobserved"
        overview, _ = checkpoints.read_run_checkpoint_overview(conn, run_id, latest_attempt=2)
        assert overview["state"] == "UNOBSERVED"
        assert overview["recoverable"] is False

    # 场景 A：在线探针仍 UNAVAILABLE -> 必须 fail-closed 拒绝，绝不回退到 attempt 1
    with console_engine.begin() as conn:
        op_unavail = _enqueue_op(conn, "op_p1_2_unavail", run_id, w2.id, "recover")
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None), patch.object(
        strider_evidence,
        "_observe_script_checkpoint",
        return_value={"state": "UNAVAILABLE", "error_code": "checkpoint_reader_unavailable"},
    ):
        recovery.process_recovery(console_engine, fake_ctrl)
    with console_engine.connect() as conn:
        r_unavail = conn.execute(
            sa.select(run_operation).where(run_operation.c.id == op_unavail)
        ).one()
        assert r_unavail.state == "REJECTED"
        assert r_unavail.reason == "checkpoint_reader_unavailable"

    # 场景 B：在线探针发现 attempt 2 写出含密 INVALID 游标 -> 落库 INVALID 并阻断恢复
    with console_engine.begin() as conn:
        op_invalid = _enqueue_op(conn, "op_p1_2_invalid", run_id, w2.id, "recover")
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None), patch.object(
        strider_evidence,
        "_observe_script_checkpoint",
        return_value={"state": "INVALID", "error_code": "checkpoint_contains_secret"},
    ):
        recovery.process_recovery(console_engine, fake_ctrl)
    with console_engine.connect() as conn:
        r_invalid = conn.execute(
            sa.select(run_operation).where(run_operation.c.id == op_invalid)
        ).one()
        assert r_invalid.state == "REJECTED"
        assert r_invalid.reason == "checkpoint_contains_secret"

    # 场景 C：自动恢复遇到首轮 UNAVAILABLE（无记录）-> 选择 recover 并执行阶段 2 在线探针，绝不误降级为 rerun
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        run_auto = triggers.submit(console_engine, op_sess, jid, "p1-2-auto", {})["crawl_run_id"]
    _complete_failed_script_run(
        console_engine,
        run_auto,
        attempt=1,
        cp_report={"state": "UNAVAILABLE", "error_code": "checkpoint_reader_unavailable"},
    )
    auto_recovery.schedule_auto_recoveries(console_engine, limit=16)
    with console_engine.connect() as conn:
        ar_row = conn.execute(
            sa.select(auto_recovery_attempt).where(
                auto_recovery_attempt.c.crawl_run_id == run_auto
            )
        ).one()
        assert ar_row.state == "SCHEDULED"
        assert ar_row.strategy == "recover"

    probed_cp = {"last_completed_page": 4}
    future = datetime.now(UTC).replace(tzinfo=None) + timedelta(minutes=5)
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None), patch.object(
        strider_evidence,
        "_observe_script_checkpoint",
        return_value={
            "state": "COMMITTED",
            "payload_json": probed_cp,
            "payload_sha256": canonical_json_sha256(probed_cp),
            "payload_bytes": len(canonical_json_bytes(probed_cp)),
            "cursor_summary": checkpoints.build_cursor_summary(probed_cp),
            "error_code": None,
        },
    ):
        executed = auto_recovery.execute_due_auto_recoveries(
            console_engine, fake_ctrl, limit=4, now=future
        )
    assert executed >= 1
    with console_engine.connect() as conn:
        ar_after = conn.execute(
            sa.select(auto_recovery_attempt).where(
                auto_recovery_attempt.c.crawl_run_id == run_auto
            )
        ).one()
        assert ar_after.state == "ACCEPTED", ar_after.detail
        w_auto_2 = conn.execute(
            sa.select(execution).where(
                execution.c.crawl_run_id == run_auto, execution.c.attempt == 2
            )
        ).one()
        assert expected_directive_kind(w_auto_2.control_run_id) == "checkpoint"


def test_p1_3_and_p2_3_checkpoint_permissions_symlink_fifo_eacces_and_upsert(
    console_engine, tmp_path
):
    """P1-3 & P2-3: 校验 Local/Docker 权限分层、FIFO 无双关、符号链接/EACCES 归类与不降级返回值一致性。"""
    payload = {"page": 7}
    cp_in = {
        "checkpoint_id": "cp_perm",
        "payload_sha256": canonical_json_sha256(payload),
        "payload_json": payload,
    }
    rid = new_control_run_id(directive_kind="checkpoint")

    # Local 模式：严格 0700 / 0400
    in_local, out_local = checkpoints.prepare_checkpoint_directories(
        tmp_path / "local_cp", rid, 1, checkpoint_in=cp_in
    )
    assert in_local is not None
    assert (in_local.stat().st_mode & 0o777) == 0o700
    assert (out_local.stat().st_mode & 0o777) == 0o700
    assert ((in_local / "cursor.json").stat().st_mode & 0o777) == 0o400

    # Docker 模式（node_id 非空）：跨 UID 兼容 0755 / 0444 / 1777
    in_docker, out_docker = checkpoints.prepare_checkpoint_directories(
        tmp_path / "docker_cp", rid, 1, node_id="node-a", checkpoint_in=cp_in
    )
    assert in_docker is not None
    assert (in_docker.stat().st_mode & 0o777) == 0o755
    assert (out_docker.stat().st_mode & 0o1777) == 0o1777
    assert ((in_docker / "cursor.json").stat().st_mode & 0o777) == 0o444

    # 符号链接 run_dir 归类为 INVALID（checkpoint_unsafe_path）而非 MISSING
    real_dir = tmp_path / "real_dir"
    real_dir.mkdir()
    sym_dir = tmp_path / "sym_run_dir"
    sym_dir.symlink_to(real_dir)
    sym_res = checkpoints.read_and_validate_checkpoint(sym_dir)
    assert sym_res["state"] == "INVALID"
    assert sym_res["error_code"] == "checkpoint_unsafe_path"

    # FIFO 文件拒绝读取且仅关闭一次 FD（验证 os.close 调用计数无 double-close）
    fifo_run = tmp_path / "fifo_run"
    (fifo_run / "out").mkdir(parents=True)
    os.mkfifo(fifo_run / "out" / "cursor.json")
    closed_fds: list[int] = []
    real_close = os.close

    def _track_close(fd: int) -> None:
        closed_fds.append(fd)
        real_close(fd)

    with patch("os.close", side_effect=_track_close):
        fifo_res = checkpoints.read_and_validate_checkpoint(fifo_run)
    assert fifo_res["state"] == "INVALID"
    assert fifo_res["error_code"] == "checkpoint_unsafe_path"
    assert len(closed_fds) == len(set(closed_fds)), f"FD double-close detected: {closed_fds}"

    # EACCES 归类为 INVALID（checkpoint_unreadable）而非未捕获异常 HTTP 500
    eacces_run = tmp_path / "eacces_run"
    (eacces_run / "out").mkdir(parents=True)
    with patch(
        "strider_console.services.checkpoints._safe_open_checkpoint_file",
        side_effect=PermissionError(errno.EACCES, "Permission denied"),
    ):
        acc_res = checkpoints.read_and_validate_checkpoint(eacces_run)
    assert acc_res["state"] == "INVALID"
    assert acc_res["error_code"] == "checkpoint_unreadable"

    # P2-3: record_execution_checkpoint 已有 COMMITTED 时收到迟到 MISSING，返回值必须为库中 COMMITTED 真实字段
    with console_engine.begin() as conn:
        _, jid, op_sess = _seed_docker_checkpoint_env(conn)
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        run_id = triggers.submit(console_engine, op_sess, jid, "p2-3-run", {})["crawl_run_id"]
    with console_engine.begin() as conn:
        w = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run_id)).one()
        committed_ret = checkpoints.record_execution_checkpoint(
            conn,
            crawl_run_id=run_id,
            execution_id=w.id,
            attempt=1,
            owner_epoch=1,
            mode="file_cursor",
            report={
                "state": "COMMITTED",
                "payload_json": payload,
                "payload_sha256": canonical_json_sha256(payload),
                "payload_bytes": len(canonical_json_bytes(payload)),
                "cursor_summary": checkpoints.build_cursor_summary(payload),
                "error_code": None,
            },
        )
        late_missing_ret = checkpoints.record_execution_checkpoint(
            conn,
            crawl_run_id=run_id,
            execution_id=w.id,
            attempt=1,
            owner_epoch=1,
            mode="file_cursor",
            report={"state": "MISSING", "error_code": "checkpoint_missing"},
        )
        assert late_missing_ret["state"] == "COMMITTED"
        assert late_missing_ret["id"] == committed_ret["id"]
        assert late_missing_ret["payload_sha256"] == committed_ret["payload_sha256"]
        assert late_missing_ret["payload_bytes"] == committed_ret["payload_bytes"]
        assert late_missing_ret["error_code"] is None


def test_p1_4_cross_node_recovery_logs_and_monitoring_rollup_target_new_node(
    console_engine, tmp_path
):
    """P1-4: 跨节点漂移恢复（attempt 2 落到 node-b）后，日志查询与监控归并必须定向到 node-b。"""
    with console_engine.begin() as conn:
        dep_id, jid, op_sess = _seed_docker_checkpoint_env(conn)

    # attempt 1 落到 node-a
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications,
        "node_report",
        side_effect=_node_report_only({"node-a"}),
    ), patch.object(publications, "node_checks", return_value=None):
        run_id = triggers.submit(console_engine, op_sess, jid, "p1-4-run", {})["crawl_run_id"]

    cp1 = {"last_completed_page": 1}
    w1 = _complete_failed_script_run(
        console_engine,
        run_id,
        attempt=1,
        cp_report={
            "state": "COMMITTED",
            "payload_json": cp1,
            "payload_sha256": canonical_json_sha256(cp1),
            "payload_bytes": len(canonical_json_bytes(cp1)),
            "cursor_summary": checkpoints.build_cursor_summary(cp1),
            "error_code": None,
        },
    )

    # attempt 2 漂移到 node-b（仅 node-b 在线）
    with console_engine.begin() as conn:
        op_id = _enqueue_op(conn, "op_p1_4_rec", run_id, w1.id, "recover")
    fake_ctrl = _FakeControl(dep_id, {}, _FakeRedis())
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications,
        "node_report",
        side_effect=_node_report_only({"node-b"}),
    ), patch.object(publications, "node_checks", return_value=None):
        recovery.process_recovery(console_engine, fake_ctrl)

    with console_engine.begin() as conn:
        assert conn.scalar(sa.select(run_operation.c.state).where(run_operation.c.id == op_id)) == "ACCEPTED"
        w2 = conn.execute(
            sa.select(execution).where(execution.c.crawl_run_id == run_id, execution.c.attempt == 2)
        ).one()
        assert w2.recovery["node"]["id"] == "node-b"
        conn.execute(
            execution.update()
            .where(execution.c.id == w2.id)
            .values(owner_epoch=1, control_status="running")
        )
        # 1. logs.instance() 必须带出 execution.recovery
        inst = logs.instance(conn, op_sess, run_id, w2.id)
        assert isinstance(inst.recovery, dict)
        assert inst.recovery["node"]["id"] == "node-b"

    # 2. monitoring_rollup 必须向 node-b（而非旧快照中的 node-a）拉取 summary.json
    log_root = tmp_path / "central_logs"
    dir_b = logs.resolve_directory(log_root, w2.control_run_id, 1, node_id="node-b")
    dir_b.mkdir(parents=True, exist_ok=True)
    (dir_b / "summary.json").write_text(
        json.dumps(
            {
                "version": 1,
                "updated_at": time.time(),
                "script_metric": {
                    "stage": "sync_on_node_b",
                    "stage_status": "running",
                    "processed": 42,
                    "written": 40,
                    "errors": 0,
                },
            }
        ),
        encoding="utf-8",
    )
    updated = monitoring_rollup.rollup_runs(console_engine, log_root=str(log_root))
    assert updated >= 1
    with console_engine.connect() as conn:
        from strider_console.models import run_business_metrics

        rbm = conn.execute(
            sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == run_id)
        ).one()
        assert rbm.current_stage == "sync_on_node_b"
        assert rbm.script_processed == 42
        assert rbm.script_written == 40


def test_p2_1_dry_run_respects_active_pending_trigger(console_engine):
    """P2-1: 存在活跃等待槽（WAITING）且 job_slot 刚释放时，dry_run 不得插队抢槽，且正式 promote 仍可晋升。"""
    with console_engine.begin() as conn:
        _, jid, op_sess = _seed_docker_checkpoint_env(conn)
        conn.execute(
            job.update()
            .where(job.c.id == jid)
            .values(mutex_rules={"overlap": "COALESCE_ONE", "wait_timeout_seconds": 600})
        )
        # 插入一条活跃等待槽（模拟旧正式运行刚释放 job_slot，等待调度器晋升的窗口期）
        now_utc = datetime.now(UTC).replace(tzinfo=None)
        conn.execute(
            trigger_record.insert().values(
                id="tr_origin_wait",
                job_id=jid,
                trigger_key="origin:wait",
                source="schedule",
                caller="scheduler",
                decision="QUEUED",
                request_digest="d_orig",
                scheduled_at=now_utc,
                response={
                    "decision": "QUEUED", "pending_trigger_id": "pt_p21",
                    "schedule": {
                        "kind": "date", "id": "sch_wait", "revision": 1,
                        "environment": "prod", "timezone": "UTC", "catch_up_minutes": 10,
                        "scheduled_at": now_utc.isoformat() + "Z", "run_at": now_utc.isoformat() + "Z",
                    },
                },
            )
        )
        conn.execute(
            pending_trigger.insert().values(
                id="pt_p21",
                job_id=jid,
                active_slot=jid,
                environment="prod",
                mode="COALESCE_ONE",
                state="WAITING",
                source="schedule",
                caller="scheduler",
                origin_trigger_id="tr_origin_wait",
                target_run_id=None,
                supplied_parameters={"biz_date": "2026-12-17"},
                coalesced_count=0,
                deadline_at=now_utc + timedelta(minutes=10),
                updated_at=now_utc,
            )
        )

    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        dry_res = triggers.submit_dry_run(console_engine, op_sess, jid, "p2-1-dry", {})
        assert dry_res["decision"] == "SKIPPED"
        assert dry_res["reason"] == "job_overlap"

        # 确认正式 pending_trigger 仍能正常晋升（respect_pending=False 不自阻断）
        promoted = pending_scheduler.promote(console_engine)
        assert len(promoted) == 1
        assert promoted[0]["decision"] == "ACCEPTED"


def test_p2_2_dry_run_rerun_stays_isolated_in_jobs_and_history(console_engine):
    """P2-2: 对 dry_run 执行 rerun 后，新运行仍归入 last_dry_run 且被 include_dry_run=0 隐藏，不污染正式 last_run。"""
    with console_engine.begin() as conn:
        dep_id, jid, op_sess = _seed_docker_checkpoint_env(conn)

    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        prod_id = triggers.submit(console_engine, op_sess, jid, "p2-2-prod", {})["crawl_run_id"]
    _complete_failed_script_run(console_engine, prod_id, attempt=1)

    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        dry_id = triggers.submit_dry_run(console_engine, op_sess, jid, "p2-2-dry", {})[
            "crawl_run_id"
        ]
    w_dry = _complete_failed_script_run(console_engine, dry_id, attempt=1)
    assert expected_directive_kind(w_dry.control_run_id) == "dry_run"

    # 回拨原 dry_run 触发时间 5 秒，规避 SQLite 秒级时间戳平票
    with console_engine.begin() as conn:
        dry_tr_id = conn.scalar(sa.select(crawl_run.c.trigger_id).where(crawl_run.c.id == dry_id))
        conn.execute(
            trigger_record.update()
            .where(trigger_record.c.id == dry_tr_id)
            .values(created_at=datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=5))
        )
        op_id = _enqueue_op(conn, "op_p2_2_rerun", dry_id, w_dry.id, "rerun")
    fake_ctrl = _FakeControl(dep_id, {}, _FakeRedis())
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        recovery.process_recovery(console_engine, fake_ctrl)

    with console_engine.connect() as conn:
        op_row = conn.execute(sa.select(run_operation).where(run_operation.c.id == op_id)).one()
        assert op_row.state == "ACCEPTED", op_row.reason
        rerun_id = op_row.response["crawl_run_id"]
        rerun_exec = conn.execute(
            sa.select(execution).where(execution.c.crawl_run_id == rerun_id)
        ).one()
        # 干跑的 rerun 同样必须带有强制 dry_run 指令标记
        assert expected_directive_kind(rerun_exec.control_run_id) == "dry_run"

        # jobs.page()：正式 last_run 仍为 prod_id，last_dry_run 更新为 rerun_id
        listing = jobs.page(conn, op_sess, "demo_checkpoint_script", "prod", None)
        j_item = next(it for it in listing["jobs"] if it["job_id"] == jid)
        assert j_item["last_run"]["crawl_run_id"] == prod_id
        assert j_item["last_dry_run"]["crawl_run_id"] == rerun_id

        # history.page(include_dry_run=0)：同时过滤原始 dry_run 与 dry_run 的 rerun
        formal_page = history.page(
            conn,
            op_sess,
            {
                "project_id": "demo_checkpoint_script",
                "environment": "prod",
                "include_dry_run": "0",
            },
        )
        formal_ids = {it["crawl_run_id"] for it in formal_page["items"]}
        assert prod_id in formal_ids
        assert dry_id not in formal_ids
        assert rerun_id not in formal_ids


def test_p3_fixes_replay_audit_event_format_timeout_policy_and_checkpoint_gc(
    console_engine, tmp_path
):
    """P3-2: 验证干跑重放审计动作、检查点时间线格式化、干跑超时日志、禁用策略校验及独立 checkpoint_root GC。"""
    # 1. submit_dry_run 幂等重放审计动作必须为 run.dry_run
    with console_engine.begin() as conn:
        _, jid, op_sess = _seed_docker_checkpoint_env(conn)
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        first = triggers.submit_dry_run(console_engine, op_sess, jid, "p3-replay-key", {})
        replayed = triggers.submit_dry_run(console_engine, op_sess, jid, "p3-replay-key", {})
        assert replayed["crawl_run_id"] == first["crawl_run_id"]
    with console_engine.connect() as conn:
        replay_audits = conn.execute(
            sa.select(audit_log).where(audit_log.c.result == "replayed")
        ).all()
        assert replay_audits
        assert replay_audits[-1].action == "run.dry_run"

    # 2. details._format_event 保留 checkpoint 事件完整脱敏元信息
    ev = SimpleNamespace(
        source="checkpoint",
        owner_epoch=1,
        occurred_at=datetime(2026, 12, 17, 0, 0, 0),
        observed_at=datetime(2026, 12, 17, 0, 0, 1),
        event_key="checkpoint:1",
        payload={
            "id": "cp_fmt_1",
            "state": "COMMITTED",
            "mode": "file_cursor",
            "attempt": 1,
            "payload_sha256": "sha256:abc",
            "payload_bytes": 42,
            "cursor_summary": {"key_count": 1, "keys": ["page"], "preview": {"page": 3}},
            "error_code": None,
        },
    )
    formatted = details._format_event(ev, set())
    assert formatted["checkpoint_id"] == "cp_fmt_1"
    assert formatted["state"] == "COMMITTED"
    assert formatted["payload_bytes"] == 42
    assert formatted["cursor_summary"]["preview"] == {"page": 3}

    # 3. 策略禁用时允许从 file_cursor + recover_only 同步切换到 recovery_mode=none
    disabled_pol = schedules.validate_auto_recovery_policy(
        {"enabled": False, "strategy": "recover_only"},
        spider_kind="PythonScript",
        recovery_mode="none",
    )
    assert disabled_pol is not None and disabled_pol["enabled"] is False

    # 4. PythonScriptRunner 干跑超时日志报告收紧后的 effective_timeout 而非原始 timeout_seconds
    proj = tmp_path / "slow_proj"
    proj.mkdir()
    (proj / "slow.py").write_text("import time\ntime.sleep(5)\n", encoding="utf-8")
    spec = ScriptSpec(
        path="slow.py",
        module=None,
        workdir=".",
        arg_mode="cli_flags",
        log_mode="plain",
        timeout_seconds=3600,
        grace_period_seconds=1,
    )
    runner = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="slow",
            spec=spec,
            project_root=proj,
            python_executable=sys.executable,
        ),
        run_id="run_p3_timeout",
        parameters={},
        stop_event=threading.Event(),
    )
    emitted: list[tuple[str, str, dict]] = []
    runner._emitter.emit_event = lambda code, msg, **kw: emitted.append(
        (code, msg, kw.get("fields") or {})
    )
    with patch.object(runner, "_effective_timeout_seconds", return_value=1):
        with pytest.raises(Exception, match="script_timeout"):
            runner.run_blocking()
    timeout_ev = next(item for item in emitted if item[0] == "script.timeout")
    assert "1s" in timeout_ev[1]
    assert "3600s" not in timeout_ev[1]
    assert timeout_ev[2]["timeout_seconds"] == 1

    # 5. 仅配置 checkpoint_root（无 artifact_root）时 NodeAgent.prune_artifacts() 仍正常清理过期目录
    cp_root = tmp_path / "standalone_cp_root"
    old_rid = new_control_run_id()
    _, out_dir = checkpoints.prepare_checkpoint_directories(
        cp_root, old_rid, 1, node_id="node-gc"
    )
    (out_dir / "cursor.json").write_text('{"page":1}', encoding="utf-8")
    old_epoch_dir = out_dir.parent
    old_mtime = time.time() - 7200
    os.utime(old_epoch_dir, (old_mtime, old_mtime))

    agent = object.__new__(NodeAgent)
    agent.config = SimpleNamespace(
        node_id="node-gc",
        artifact_root=None,
        checkpoint_root=str(cp_root),
        artifact_max_total_bytes=1024 * 1024,
        artifact_max_age_seconds=60.0,
        artifact_min_grace_seconds=10.0,
    )
    agent._is_artifact_run_protected = lambda rid, ep: False
    agent._artifact_pruned_dirs_total = 0
    agent._artifact_pruned_bytes_total = 0
    agent._artifact_gc_skipped_last = 0
    agent._last_artifact_gc_at = 0.0
    gc_res = agent.prune_artifacts(now=time.time() + 7200)
    assert gc_res["removed_dirs"] == 1
    assert not old_epoch_dir.exists()

"""WP5 集成测试：PythonScript 全控制面闭环（发布/建作业/触发/结算/重跑/告警/诊断/历史与详情投影）。"""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
import yaml

from strider_console.adapters.strider.evidence import settlement as read_settlement
from strider_console.dispatcher.recovery import Blocked, _validate_business_facts
from strider_console.manifest import parse_manifest
from strider_console.models import (
    account,
    crawl_run,
    execution,
    login_session,
    member,
    project,
    resource_claim,
)
from strider_console.services import (
    access,
    alerts,
    details,
    evidence,
    history,
    jobs,
    publications,
    releases,
    schedules,
    triggers,
)
from strider_console.services.settlement import expected_script_contract
from strider_console.services.snapshots import request_digest
from tests.fixtures_release import CURRENT_STRIDER_VERSION


def _seed_auth(conn, project_id: str, environment: str = "test", role: str = "operator"):
    conn.execute(
        project.insert().values(id=project_id, repository=f"https://example.com/{project_id}.git")
    )
    if not conn.scalar(sa.select(account.c.id).where(account.c.id == "acc_script_op")):
        conn.execute(
            account.insert().values(id="acc_script_op", username="script_op", password_hash="x")
        )
        conn.execute(
            login_session.insert().values(
                token_hash="tok_script_op",
                account_id="acc_script_op",
                expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1),
            )
        )
    conn.execute(
        member.insert().values(
            project_id=project_id,
            environment=environment,
            account_id="acc_script_op",
            role=role,
        )
    )
    return access.Session("acc_script_op", "tok_script_op")


def _script_manifest_yaml(project_id: str) -> str:
    return yaml.safe_dump(
        {
            "apiVersion": "strider.console/v1",
            "project": project_id,
            "framework": {"name": "strider", "version": CURRENT_STRIDER_VERSION},
            "entries": [
                {
                    "name": "daily_sync",
                    "kind": "PythonScript",
                    "script": {
                        "path": "scripts/daily_sync.py",
                        "arg_mode": "cli_flags",
                        "log_mode": "structured_only",
                        "timeout_seconds": 900,
                        "grace_period_seconds": 10,
                    },
                    "execution": {"mode": "oneshot", "replicas": 1},
                    "runtime": {"stack": "python-node"},
                    "capabilities": {
                        "data_sources": ["json_api"],
                        "transport": "http",
                        "request_processor": "javascript",
                        "session": {"mode": "per_run"},
                        "telemetry": {"mode": "none"},
                    },
                    "connections": [],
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


def _write_script_publication(pub_root, *, project_id: str, build_id: str, target_id: str):
    manifest_text = _script_manifest_yaml(project_id)
    registry = {"daily_sync": "_strider_entries:daily_sync"}
    digest = "sha256:" + "d" * 64
    artifacts = {
        build_id: {
            "repository": f"https://example.com/{project_id}.git",
            "git_ref": "refs/heads/main",
            "git_sha": "2" * 40,
            "image_digest": digest,
            "image_id": digest,
            "source_digest": digest,
            "lock_digest": digest,
            "python_version": "3.12.13",
            "framework_version": CURRENT_STRIDER_VERSION,
            "manifest": manifest_text,
            "registry": registry,
            "passed": True,
            "runtime_attestation": {
                "stacks": ["python-node"],
                "node_version": "20.11.0",
                "npm_lock_digest": digest,
            },
        }
    }
    targets = {
        target_id: {
            "project_id": project_id,
            "environment": "test",
            "release_id": build_id,
            "pool": "default",
            "control_ref": "ctrl_local",
            "config_revision": "cfg_1",
            "binding_revision": "bind_1",
            "bindings": {},
        }
    }
    (pub_root / "artifacts.json").write_text(json.dumps(artifacts), encoding="utf-8")
    (pub_root / "targets.json").write_text(json.dumps(targets), encoding="utf-8")

    ver = publications._artifact(build_id, artifacts[build_id], project_id, artifacts[build_id]["repository"])
    plan = publications._target(target_id, targets[target_id], ver, "test")
    proof = publications.identity(plan, ver)

    parsed = parse_manifest(manifest_text, framework_version=CURRENT_STRIDER_VERSION)
    entry = parsed.entries["daily_sync"]
    checks = {
        "entries": {"daily_sync": "PythonScript"},
        "entry_contracts": {"daily_sync": expected_script_contract(entry)},
        "image_id": digest,
        "python": "3.12.13",
        "strider": CURRENT_STRIDER_VERSION,
        "registry_digest": request_digest(registry),
        "bindings": {},
        "strict": True,
        "preflight_pids": {"daily_sync": 2001},
        "runtime_attestation": {
            "stacks": ["python-node"],
            "node_version": "20.11.0",
            "npm_lock_digest": digest,
        },
    }
    live_dir = pub_root / "live" / target_id
    live_dir.mkdir(parents=True, exist_ok=True)
    (live_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": proof,
                "observed_at": int(time.time()),
                "capacity": 2,
                "checks": checks,
                "error": None,
            }
        ),
        encoding="utf-8",
    )


def test_python_script_full_control_plane_lifecycle(console_engine, tmp_path, monkeypatch):
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    project_id = "script_demo"
    _write_script_publication(
        tmp_path, project_id=project_id, build_id="rel_s1", target_id="dep_s1"
    )

    with console_engine.begin() as conn:
        op = _seed_auth(conn, project_id)
        rel_reply, rel_status = releases.publish(
            conn, op, "release.create", {"environment": "test", "artifact_id": "rel_s1"}, project_id=project_id
        )
        assert rel_status == 201
        dep_reply, dep_status = releases.publish(
            conn,
            op,
            "deployment.create",
            {"environment": "test", "release_id": "rel_s1", "target_id": "dep_s1"},
        )
        assert dep_status == 201
        act_reply, act_status = releases.publish(
            conn, op, "deployment.activate", {"expected_revision": 0}, deployment_id="dep_s1"
        )
        assert act_status == 200
        assert act_reply["revision"] == 1

        desc = releases.describe(conn, op, "dep_s1")
        assert "entry_contracts" in desc["checks"]

        # 建作业视图返回完整脚本能力元数据
        jobs_view = jobs.page(conn, op, project_id, "test", None)
        creation = jobs_view["creation"]
        assert creation["sink_ids"] == []
        assert len(creation["entries"]) == 1
        e_opt = creation["entries"][0]
        assert e_opt["kind"] == "PythonScript"
        assert e_opt["runner_type"] == "python_script"
        assert e_opt["runtime_stack"] == "python-node"
        assert e_opt["settlement_adapter"] == "script.process_exit"
        assert e_opt["script_log_mode"] == "structured_only"
        assert list(e_opt["recovery_modes"]) == []
        assert e_opt["sink_ids"] == []

        # 拦截非法参数/验收规则/恢复策略
        bad_min, bad_status = schedules.create_job(
            conn,
            op,
            {
                "project_id": project_id,
                "environment": "test",
                "expected_default_revision": 1,
                "entry": "daily_sync",
                "parameters": {"biz_date": "2026-12-17"},
                "min_inserted": {"mysql_main": 1},
            },
        )
        assert bad_status == 400
        assert bad_min["error"] == "invalid_delivery_rule"

        bad_ar, bad_ar_status = schedules.create_job(
            conn,
            op,
            {
                "project_id": project_id,
                "environment": "test",
                "expected_default_revision": 1,
                "entry": "daily_sync",
                "parameters": {"biz_date": "2026-12-17"},
                "auto_recovery_policy": {"enabled": True, "strategy": "recover_only"},
            },
        )
        assert bad_ar_status == 400

        # 正常创建作业（含 rerun_only 自动恢复）
        created, created_status = schedules.create_job(
            conn,
            op,
            {
                "project_id": project_id,
                "environment": "test",
                "expected_default_revision": 1,
                "entry": "daily_sync",
                "parameters": {"biz_date": "2026-12-17"},
                "auto_recovery_policy": {
                    "enabled": True,
                    "strategy": "rerun_only",
                    "retry_on": ["runtime_failed", "oom_killed"],
                },
            },
        )
        assert created_status == 201
        job_id = created["job_id"]

    # 手动触发运行
    trig = triggers.submit(
        console_engine, op, job_id, "k_script_1", {"parameters": {"biz_date": "2026-12-16"}}
    )
    assert trig["decision"] == "ACCEPTED"
    run_id = trig["crawl_run_id"]

    with console_engine.begin() as conn:
        run_row = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run_id)).one()
        snap = run_row.snapshot
        assert snap["entry_kind"] == "PythonScript"
        assert snap["runner_type"] == "python_script"
        assert snap["runtime_stack"] == "python-node"
        assert snap["deployment"]["local_operations"] == ["rerun"]
        assert "sink_targets" not in snap["deployment"]
        assert snap["settlement"]["adapter_id"] == "script.process_exit"

        # 重跑业务核对放行 fresh=True，拒绝 fresh=False 原地恢复
        facts = read_settlement({}, snap)
        assert _validate_business_facts(conn, snap, facts, fresh=True) == []
        with pytest.raises(Blocked) as blk:
            _validate_business_facts(conn, snap, facts, fresh=False)
        assert str(blk.value) == "unsupported_recovery"

        # 模拟成功退出观测（无 RunResult） -> 结算为 NOT_CONFIGURED 且释放资源锁
        exec_row = conn.execute(
            sa.select(execution).where(execution.c.crawl_run_id == run_id)
        ).one()
        now = datetime.now(UTC).replace(tzinfo=None)
        result_obs = {
            "source": "lookup",
            "control_run_id": exec_row.control_run_id,
            "request_digest": request_digest(snap),
            "status": "succeeded",
            "owner_epoch": 1,
            "observation": {
                "activation_stage": "activated",
                "launch_pending": False,
                "termination_unverified": False,
                "exit_proof": {
                    "source": "local_process",
                    "exit_code": 0,
                    "observed_at": time.time(),
                },
                "exit_code": 0,
                "finished_at": time.time(),
                "identity": {"pid": 12345},
                "receipt": {
                    "run_id": exec_row.control_run_id,
                    "owner_epoch": 1,
                    "status": "succeeded",
                    "exit_code": 0,
                    "run_result": None,
                },
                "receipt_at": time.time(),
            },
        }
        applied = evidence.apply_observation(
            conn, exec_row, snap, result_obs, facts, {"observed_at": now}
        )
        assert applied is True

        # 验证数据库终态与锁释放
        updated_run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run_id)).one()
        assert updated_run.acceptance_status == "NOT_CONFIGURED"
        held = conn.execute(
            sa.select(resource_claim).where(resource_claim.c.crawl_run_id == run_id)
        ).all()
        assert held == []

        # 验证告警裁决：NOT_CONFIGURED 将 delivery_abnormal 明确判 False（允许恢复消警）
        updated_exec = conn.execute(
            sa.select(execution).where(execution.c.id == exec_row.id)
        ).one()
        worker_for_alert = SimpleNamespace(**dict(updated_exec._mapping), checked_at=now)
        verdicts, _ = alerts._verdicts(conn, worker_for_alert, "NOT_CONFIGURED")
        assert verdicts["run_failed"] is False
        assert verdicts["delivery_abnormal"] is False

        # 验证历史筛选与详情投影
        hist = history.page(
            conn,
            op,
            {
                "project_id": project_id,
                "environment": "test",
                "acceptance_status": "NOT_CONFIGURED",
            },
        )
        assert len(hist["items"]) == 1
        item = hist["items"][0]
        assert item["queue_backend"] == "none"
        assert item["runner_type"] == "python_script"
        assert item["settlement_adapter"] == "script.process_exit"
        assert item["acceptance_status"] == "NOT_CONFIGURED"

    from strider_console.services import monitoring_rollup
    from strider_console.models import run_business_metrics

    # 验证 P1 #2：monitoring_rollup 对 NOT_CONFIGURED 正确封口（finalized=True），不永久滞留活跃列表
    monitoring_rollup.rollup_runs(console_engine)

    with console_engine.begin() as conn:
        run_detail = details.detail(conn, op, run_id)
        assert run_detail["runner_type"] == "python_script"
        assert run_detail["runtime_stack"] == "python-node"
        assert run_detail["settlement_adapter"] == "script.process_exit"
        assert run_detail["delivery_status"] == "not_applicable"
        assert run_detail["acceptance_status"] == "NOT_CONFIGURED"
        assert run_detail["settled"] is True
        assert run_detail["entry_capabilities"]["request_processor"] == "javascript"
        assert "delivery_summaries" not in run_detail

        rbm_row = conn.execute(
            sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == run_id)
        ).one()
        assert rbm_row.acceptance_status == "NOT_CONFIGURED"
        assert rbm_row.finalized is True
        assert rbm_row.eta_status == "not_applicable"
        assert rbm_row.eta_reason == "script_uninstrumented"

        # 验证 P2 #9：jobs.page 对作业列表透出 entry_kind / runner_type / runtime_stack
        jobs_after = jobs.page(conn, op, project_id, "test", job_id)
        assert jobs_after["jobs"][0]["entry_kind"] == "PythonScript"
        assert jobs_after["jobs"][0]["runner_type"] == "python_script"
        assert jobs_after["jobs"][0]["runtime_stack"] == "python-node"


def test_browser_script_profile_enforcement_and_diagnostics_denial(console_engine, tmp_path, monkeypatch):
    """回归 P2 #9（浏览器资源规格防绕过）与 P3 #10（diagnostics 返回 script_diagnostics_unsupported）。"""
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    project_id = "browser_script_demo"
    manifest_text = yaml.safe_dump(
        {
            "apiVersion": "strider.console/v1",
            "project": project_id,
            "framework": {"name": "strider", "version": CURRENT_STRIDER_VERSION},
            "entries": [
                {
                    "name": "browser_job",
                    "kind": "PythonScript",
                    "script": {"path": "scripts/browser_job.py"},
                    "execution": {"mode": "oneshot", "replicas": 1},
                    "runtime": {"stack": "python-browser"},
                    "connections": [],
                    "parameters": {"type": "object", "additionalProperties": False, "properties": {}},
                }
            ],
        },
        sort_keys=False,
    )
    registry = {"browser_job": "_strider_entries:browser_job"}
    digest = "sha256:" + "e" * 64
    (tmp_path / "artifacts.json").write_text(
        json.dumps(
            {
                "rel_b1": {
                    "repository": f"https://example.com/{project_id}.git",
                    "git_ref": "refs/heads/main",
                    "git_sha": "3" * 40,
                    "image_digest": digest,
                    "image_id": digest,
                    "source_digest": digest,
                    "lock_digest": digest,
                    "python_version": "3.12.13",
                    "framework_version": CURRENT_STRIDER_VERSION,
                    "manifest": manifest_text,
                    "registry": registry,
                    "passed": True,
                    "runtime_attestation": {
                        "stacks": ["python-browser"],
                        "browser_engine": "chromium",
                        "browser_version": "124.0.6367.207",
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "targets.json").write_text(
        json.dumps(
            {
                "dep_b1": {
                    "project_id": project_id,
                    "environment": "test",
                    "release_id": "rel_b1",
                    "pool": "default",
                    "control_ref": "ctrl_local",
                    "config_revision": "cfg_1",
                    "binding_revision": "bind_1",
                    "bindings": {},
                }
            }
        ),
        encoding="utf-8",
    )
    ver = publications.artifact("rel_b1", project_id, f"https://example.com/{project_id}.git")
    plan = publications.target("dep_b1", ver, "test")
    proof = publications.identity(plan, ver)
    parsed = parse_manifest(manifest_text, framework_version=CURRENT_STRIDER_VERSION)
    entry = parsed.entries["browser_job"]
    live_dir = tmp_path / "live" / "dep_b1"
    live_dir.mkdir(parents=True, exist_ok=True)
    (live_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": proof,
                "observed_at": int(time.time()),
                "capacity": 2,
                "checks": {
                    "entries": {"browser_job": "PythonScript"},
                    "entry_contracts": {"browser_job": expected_script_contract(entry)},
                    "image_id": digest,
                    "python": "3.12.13",
                    "strider": CURRENT_STRIDER_VERSION,
                    "registry_digest": request_digest(registry),
                    "bindings": {},
                    "strict": True,
                    "preflight_pids": {"browser_job": 2002},
                    "runtime_attestation": {
                        "stacks": ["python-browser"],
                        "browser_engine": "chromium",
                        "browser_version": "124.0.6367.207",
                    },
                },
                "error": None,
            }
        ),
        encoding="utf-8",
    )

    with console_engine.begin() as conn:
        op = _seed_auth(conn, project_id)
        assert releases.publish(
            conn, op, "release.create", {"environment": "test", "artifact_id": "rel_b1"}, project_id=project_id
        )[1] == 201
        assert releases.publish(
            conn, op, "deployment.create", {"environment": "test", "release_id": "rel_b1", "target_id": "dep_b1"}
        )[1] == 201
        assert releases.publish(
            conn, op, "deployment.activate", {"expected_revision": 0}, deployment_id="dep_b1"
        )[1] == 200

        # create_job 拒绝为 python-browser 入口配置非 browser 规格
        bad_res, bad_st = schedules.create_job(
            conn,
            op,
            {
                "project_id": project_id,
                "environment": "test",
                "expected_default_revision": 1,
                "entry": "browser_job",
                "parameters": {},
                "resource_profile": "http-small",
            },
        )
        assert bad_st == 400
        assert bad_res["error"] == "invalid_resource_profile"

        # 正常创建（默认沿用入口 browser-medium）
        ok_res, ok_st = schedules.create_job(
            conn,
            op,
            {
                "project_id": project_id,
                "environment": "test",
                "expected_default_revision": 1,
                "entry": "browser_job",
                "parameters": {},
            },
        )
        assert ok_st == 201
        jid = ok_res["job_id"]

        # update_job_policy 同样拒绝把 python-browser 作业改为 http-small
        upd_bad, upd_st = schedules.update_job_policy(
            conn,
            op,
            jid,
            {"expected_revision": 1, "resource_profile": "http-small"},
        )
        assert upd_st == 400
        assert upd_bad["error"] == "invalid_resource_profile"

        # 允许显式设为 browser-medium
        upd_ok, upd_ok_st = schedules.update_job_policy(
            conn,
            op,
            jid,
            {"expected_revision": 1, "resource_profile": "browser-medium"},
        )
        assert upd_ok_st == 200
        assert upd_ok["resource_profile"] == "browser-medium"

    # P3 #10：调用诊断接口返回明确的 409 script_diagnostics_unsupported（不再是不可达死代码）
    trig = triggers.submit(console_engine, op, jid, "k_browser_1", {"parameters": {}})
    assert trig["decision"] == "ACCEPTED"
    run_id = trig["crawl_run_id"]

    from flask import Flask
    import hashlib
    from strider_console.api import api as api_bp

    raw_token = "A" * 43
    with console_engine.begin() as conn:
        conn.execute(
            login_session.insert().values(
                token_hash=hashlib.sha256(raw_token.encode("ascii")).hexdigest(),
                account_id="acc_script_op",
                expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1),
            )
        )
    app = Flask(__name__, static_folder=None)
    app.extensions["console_engine"] = console_engine
    app.register_blueprint(api_bp)
    client = app.test_client()
    resp = client.post(
        f"/api/v1/runs/{run_id}/diagnostics",
        json={"kind": "request"},
        headers={"Authorization": f"Bearer {raw_token}"},
    )
    assert resp.status_code == 409
    assert resp.get_json()["error"] == "script_diagnostics_unsupported"

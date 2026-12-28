"""RFC-002 Phase 3 Track C：Alembic 0017 迁移往返与受控样本试运行（dry_run）五重隔离专项测试。"""

from __future__ import annotations

import importlib.util
import io
import os
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
import sqlalchemy as sa
import yaml
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from strider.core.exceptions import SpiderRuntimeError

from strider_console.api import create_app
from strider_console.dispatcher import auto_recovery
from strider_console.manifest import parse_manifest
from strider_console.models import (
    account,
    alert_notification,
    alert_state,
    auto_recovery_attempt,
    crawl_run,
    deployment,
    deployment_default,
    dispatch_outbox,
    execution,
    login_session,
    member,
    pending_trigger,
    project,
    release,
    run_business_metrics,
    run_checkpoint,
    run_field_quality,
    trigger_record,
)
from strider_console.runners.python_script import make_script_factory
from strider_console.services import (
    access,
    alerts,
    details,
    evidence,
    history,
    jobs,
    monitoring,
    monitoring_rollup,
    schedules,
    triggers,
)
from strider_console.services.run_directives import (
    build_run_directives,
    canonical_json_bytes,
    parse_and_verify_directives,
)
from strider_console.services.settlement import expected_script_contract
from strider_console.services.snapshots import supports_operation
from tests.fixtures_release import CURRENT_STRIDER_VERSION

REPO_ROOT = Path(__file__).resolve().parents[2]


def _seed_script_job(
    conn,
    *,
    project_id: str = "proj_dry_run",
    environment: str = "prod",
    timeout_seconds: int = 900,
    mutex_rules: dict | None = None,
    auto_recovery_policy: dict | None = None,
):
    conn.execute(
        project.insert().values(id=project_id, repository=f"https://example.com/{project_id}.git")
    )
    if not conn.scalar(sa.select(account.c.id).where(account.c.id == "acc_dry_op")):
        conn.execute(
            account.insert().values(id="acc_dry_op", username="dry_op", password_hash="x")
        )
        conn.execute(
            login_session.insert().values(
                token_hash=access._digest("DryRunTestToken_123456789012345678901234567"),
                account_id="acc_dry_op",
                expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=2),
            )
        )
    conn.execute(
        member.insert().values(
            project_id=project_id,
            environment=environment,
            account_id="acc_dry_op",
            role="operator",
        )
    )
    manifest_yaml = yaml.safe_dump(
        {
            "apiVersion": "strider.console/v1",
            "project": project_id,
            "framework": {"name": "strider", "version": CURRENT_STRIDER_VERSION},
            "entries": [
                {
                    "name": "sample_sync",
                    "kind": "PythonScript",
                    "script": {
                        "path": "scripts/sample_sync.py",
                        "arg_mode": "cli_flags",
                        "log_mode": "structured_only",
                        "timeout_seconds": timeout_seconds,
                        "grace_period_seconds": 3,
                    },
                    "execution": {"mode": "oneshot", "replicas": 1},
                    "runtime": {"stack": "python"},
                    "capabilities": {
                        "data_sources": ["json_api"],
                        "transport": "http",
                        "request_processor": "python",
                        "session": {"mode": "none"},
                        "telemetry": {"mode": "none"},
                        "checkpoint": {"mode": "file_cursor", "max_bytes": 65536, "format": "json"},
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
                            },
                            "limit_rows": {
                                "type": "integer",
                                "minimum": 1,
                                "maximum": 10000,
                                "default": 100,
                            },
                        },
                    },
                }
            ],
        },
        sort_keys=False,
    )
    parsed = parse_manifest(manifest_yaml, framework_version=CURRENT_STRIDER_VERSION)
    entry = parsed.entries["sample_sync"]
    rel_id = f"rel_{project_id}"
    dep_id = f"dep_{project_id}"
    conn.execute(
        release.insert().values(
            id=rel_id,
            project_id=project_id,
            git_sha="a" * 40,
            image_digest="sha256:" + "b" * 64,
            lock_digest="sha256:" + "c" * 64,
            manifest=manifest_yaml,
            registry={"sample_sync": "_strider_script_entries:sample_sync"},
            framework_version=CURRENT_STRIDER_VERSION,
            validation={"kind": "local", "verified": True},
        )
    )
    conn.execute(
        deployment.insert().values(
            id=dep_id,
            project_id=project_id,
            release_id=rel_id,
            environment=environment,
            pool="default",
            control_ref="redis://local",
            namespace=f"ns_{project_id}",
            config_revision="cfg_1",
            binding_revision="bind_1",
            bindings={},
            readiness={
                "ready": True,
                "strict": True,
                "resources": {},
                "backend": "local",
                "strider": CURRENT_STRIDER_VERSION,
                "entries": {"sample_sync": "PythonScript"},
                "entry_contracts": {"sample_sync": expected_script_contract(entry)},
            },
        )
    )
    conn.execute(
        deployment_default.insert().values(
            project_id=project_id,
            environment=environment,
            deployment_id=dep_id,
            revision=1,
        )
    )
    tok_hash = access._digest("DryRunTestToken_123456789012345678901234567")
    op_sess = access.Session("acc_dry_op", tok_hash)
    body = {
        "project_id": project_id,
        "environment": environment,
        "entry": "sample_sync",
        "expected_default_revision": 1,
        "parameters": {"biz_date": "2026-12-17", "limit_rows": 100},
        "recovery_mode": "file_cursor",
    }
    if mutex_rules is not None:
        body["mutex_rules"] = mutex_rules
    if auto_recovery_policy is not None:
        body["auto_recovery_policy"] = auto_recovery_policy
    res, status = schedules.create_job(conn, op_sess, body)
    assert status == 201, res
    return project_id, dep_id, res["job_id"], op_sess, "DryRunTestToken_123456789012345678901234567"


def _finish_run(engine, run_id: str, *, status: str = "succeeded", exit_code: int = 0) -> None:
    with engine.begin() as conn:
        worker = conn.execute(
            sa.select(execution).where(execution.c.crawl_run_id == run_id, ~execution.c.superseded)
        ).one()
        snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.execution_id == worker.id, dispatch_outbox.c.action == "START")
            .values(phase="CONFIRMED")
        )
        obs_result = {
            "owner_epoch": 1,
            "status": status,
            "observation": {
                "activation_stage": "finished",
                "identity": {"pid": 1234, "started_at": "2026-12-17T00:00:00Z"},
                "launch_pending": False,
                "termination_unverified": False,
                "exit_code": exit_code,
                "finished_at": "2026-12-17T00:01:00Z",
                "exit_proof": {
                    "exit_code": exit_code,
                    "source": "local",
                    "verified": True,
                    "observed_at": "2026-12-17T00:01:00Z",
                },
                "receipt": {
                    "run_id": worker.control_run_id,
                    "owner_epoch": 1,
                    "status": status,
                    "exit_code": exit_code,
                    "run_result": None,
                },
                "receipt_at": "2026-12-17T00:01:00Z",
            },
        }
        evidence.apply_observation(
            conn,
            worker,
            snap,
            obs_result,
            {"inventory": None, "check": {"tasks": None, "inputs": {}, "failures": [], "gaps": []}, "gaps": []},
            {"observed_at": sa.text("UTC_TIMESTAMP(6)"), "observation_failed_at": None},
        )


def test_alembic_0017_migration_roundtrip_and_offline_sql(console_engine):
    cfg = Config(str(REPO_ROOT / "backend" / "alembic.ini"))
    cfg.set_main_option("script_location", str(REPO_ROOT / "backend" / "migrations"))
    scripts = ScriptDirectory.from_config(cfg)
    assert scripts.get_heads() == ["0021"]
    rev = scripts.get_revision("0017")
    assert rev is not None and rev.down_revision == "0016"

    mod_path = REPO_ROOT / "backend" / "migrations" / "versions" / "0017_dry_run_and_script_checkpoints.py"
    spec = importlib.util.spec_from_file_location("mig_0017", mod_path)
    assert spec and spec.loader
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)

    with console_engine.begin() as conn:
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx):
            mig.downgrade()
        insp = sa.inspect(conn)
        assert "run_checkpoint" not in insp.get_table_names()
        rbm_cols = {c["name"] for c in insp.get_columns("run_business_metrics")}
        assert "is_dry_run" not in rbm_cols

        with Operations.context(ctx):
            mig.upgrade()
        insp2 = sa.inspect(conn)
        assert "run_checkpoint" in insp2.get_table_names()
        rbm_cols2 = {c["name"] for c in insp2.get_columns("run_business_metrics")}
        assert "is_dry_run" in rbm_cols2

    proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "verify-mysql-migrations"), "--check-sql-offline"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr + proc.stdout


def test_dry_run_api_timeout_tightening_and_replace_protection(console_engine):
    with console_engine.begin() as conn:
        _, _, jid, op_sess, raw_tok = _seed_script_job(
            conn,
            project_id="proj_dry_api",
            timeout_seconds=600,
            mutex_rules={"overlap": "REPLACE", "replace_timeout_seconds": 120},
        )

    headers = {"Authorization": f"Bearer {raw_tok}", "Content-Type": "application/json"}
    with patch("strider_console.api.platform_engine", return_value=console_engine):
        client = create_app().test_client()

        # 1. 不允许放宽 timeout_seconds 超过清单声明
        too_long = client.post(
            f"/api/v1/jobs/{jid}/dry-run",
            headers={**headers, "Idempotency-Key": "dry-too-long"},
            json={"timeout_seconds": 900},
        )
        assert too_long.status_code == 400

        # 2. 正常发起一次正式运行占住 job_slot（即使作业是 REPLACE 策略）
        prod_resp = client.post(
            f"/api/v1/jobs/{jid}/runs",
            headers={**headers, "Idempotency-Key": "prod-active-1"},
            json={},
        )
        assert prod_resp.status_code == 202
        prod_run_id = prod_resp.get_json()["crawl_run_id"]

        # 3. 正式运行期间发起 dry_run：绝不 REPLACE 停掉正式运行，也不入 pending_trigger
        dry_overlap = client.post(
            f"/api/v1/jobs/{jid}/dry-run",
            headers={**headers, "Idempotency-Key": "dry-during-prod"},
            json={"parameters": {"limit_rows": 5}, "timeout_seconds": 60},
        )
        assert dry_overlap.status_code == 200
        body = dry_overlap.get_json()
        assert body["decision"] == "SKIPPED"
        assert body["reason"] == "job_overlap"

        with console_engine.connect() as conn:
            prod_exec = conn.execute(
                sa.select(execution).where(execution.c.crawl_run_id == prod_run_id)
            ).one()
            assert prod_exec.desired_state == "RUN"
            assert conn.scalar(sa.select(sa.func.count()).select_from(pending_trigger)) == 0

        # 4. 正式运行结束后发起 dry_run（不传 timeout_seconds 默认收紧至 <= 300s），幂等键重放一致
        _finish_run(console_engine, prod_run_id, status="succeeded", exit_code=0)
        dry_ok = client.post(
            f"/api/v1/jobs/{jid}/dry-run",
            headers={**headers, "Idempotency-Key": "dry-ok-1"},
            json={"parameters": {"limit_rows": 3}},
        )
        assert dry_ok.status_code == 202
        dry_body = dry_ok.get_json()
        assert dry_body["decision"] == "ACCEPTED"
        assert dry_body["source"] == "dry_run"
        assert dry_body["is_dry_run"] is True
        dry_run_id = dry_body["crawl_run_id"]

        replay = client.post(
            f"/api/v1/jobs/{jid}/dry-run",
            headers={**headers, "Idempotency-Key": "dry-ok-1"},
            json={"parameters": {"limit_rows": 3}},
        )
        assert replay.status_code == 202
        assert replay.get_json()["crawl_run_id"] == dry_run_id

        with console_engine.connect() as conn:
            snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == dry_run_id))
            assert snap["dry_run"] is True
            assert snap["dry_run_options"] == {"timeout_seconds": 300}
            assert "auto_recovery_policy" not in snap
            assert supports_operation(snap, "recover") is False


def test_dry_run_five_way_isolation_alerts_auto_recovery_monitoring_jobs_and_history(console_engine):
    with console_engine.begin() as conn:
        pid, _, jid, op_sess, _ = _seed_script_job(
            conn,
            project_id="proj_dry_iso",
            environment="prod",
            auto_recovery_policy={
                "enabled": True,
                "strategy": "rerun_only",
                "retry_on": ["runtime_failed", "oom_killed"],
                "max_retries": 2,
                "initial_delay_seconds": 10,
                "backoff_multiplier": 2.0,
                "max_delay_seconds": 60,
                "window_seconds": 3600,
                "window_max_restarts": 5,
            },
        )

    # 1. 完成一次健康的正式运行（将其时间略微前移 5 秒，避免 SQLite 秒级时间戳与试运行同秒）
    prod_run_id = triggers.submit(console_engine, op_sess, jid, "iso-prod-1", {})["crawl_run_id"]
    with console_engine.begin() as conn:
        earlier = datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=5)
        conn.execute(
            crawl_run.update().where(crawl_run.c.id == prod_run_id).values(created_at=earlier)
        )
    _finish_run(console_engine, prod_run_id, status="succeeded", exit_code=0)

    # 2. 完成一次失败的样本试运行（exit 2）
    dry_resp = triggers.submit_dry_run(
        console_engine, op_sess, jid, "iso-dry-fail-1", {"parameters": {"limit_rows": 2}, "timeout_seconds": 45}
    )
    assert dry_resp["decision"] == "ACCEPTED"
    dry_run_id = dry_resp["crawl_run_id"]
    _finish_run(console_engine, dry_run_id, status="failed", exit_code=2)

    # 3. 注入一条附属于 dry_run 的字段质量记录，验证 field_trend 过滤
    with console_engine.begin() as conn:
        conn.execute(
            run_field_quality.insert().values(
                crawl_run_id=dry_run_id,
                project_id=pid,
                environment="prod",
                job_id=jid,
                target_name="items",
                field_name="sku_id",
                field_type="string",
                stage="extract",
                total_records=10,
                valid_count=1,
                missing_count=9,
                null_count=0,
                empty_count=0,
                type_error_count=0,
                rule_error_count=0,
                sample_rate=1.0,
                min_valid_ratio=0.95,
                is_anomalous=True,
            )
        )

    # 4. 执行告警扫描、自动恢复扫描与监控汇总
    alerts.scan(console_engine, limit=16)
    scheduled_ar = auto_recovery.schedule_auto_recoveries(console_engine, limit=16)
    monitoring_rollup.rollup_runs(console_engine, log_root="")

    with console_engine.begin() as conn:
        # 隔离 1：告警表无任何告警，且 dry_run execution.alert_due_at 已被清空
        assert conn.scalar(sa.select(sa.func.count()).select_from(alert_notification)) == 0
        dry_exec = conn.execute(
            sa.select(execution).where(execution.c.crawl_run_id == dry_run_id)
        ).one()
        assert dry_exec.alert_due_at is None
        alert_conds = conn.scalar(
            sa.select(alert_state.c.conditions).where(
                alert_state.c.job_id == jid, alert_state.c.environment == "prod"
            )
        )
        assert not alert_conds or not any(v.get("active") for v in alert_conds.values())

        # 隔离 2：自动恢复不触发
        assert scheduled_ar == 0
        assert conn.scalar(sa.select(sa.func.count()).select_from(auto_recovery_attempt)) == 0

        # 隔离 3：监控 KPI / 字段趋势 / 前序健康基线
        ov_default = monitoring.overview(conn, op_sess, pid, "prod", job_id=jid, window="7d")
        assert ov_default["include_dry_run"] is False
        assert ov_default["kpi"]["total_runs"] == 1
        assert ov_default["kpi"]["failed_runs"] == 0
        assert ov_default["kpi"]["dry_run_runs"] == 1

        ov_inc = monitoring.overview(
            conn, op_sess, pid, "prod", job_id=jid, window="7d", include_dry_run=True
        )
        assert ov_inc["kpi"]["total_runs"] == 2
        assert ov_inc["kpi"]["failed_runs"] == 1

        ft = monitoring.field_trend(
            conn, op_sess, pid, "prod", target_name="items", field_name="sku_id", job_id=jid
        )
        assert ft["points"] == []

        qual = monitoring.run_quality(conn, op_sess, dry_run_id)
        assert qual["is_dry_run"] is True
        assert qual["previous_healthy"] is not None
        assert qual["previous_healthy"]["crawl_run_id"] == prod_run_id

        # 隔离 4：作业页 last_run 保持正式运行，last_dry_run 独立展示
        jpage = jobs.page(conn, op_sess, pid, "prod", jid)
        jitem = jpage["jobs"][0]
        assert jitem["last_run"]["crawl_run_id"] == prod_run_id
        assert jitem["last_dry_run"]["crawl_run_id"] == dry_run_id

        # 隔离 5：历史列表支持 source 与 include_dry_run 精确过滤，运行详情透出 dry_run_options
        h_only_dry = history.page(
            conn, op_sess, {"project_id": pid, "environment": "prod", "source": "dry_run"}
        )
        assert [x["crawl_run_id"] for x in h_only_dry["items"]] == [dry_run_id]
        assert h_only_dry["items"][0]["is_dry_run"] is True

        h_no_dry = history.page(
            conn, op_sess, {"project_id": pid, "environment": "prod", "include_dry_run": "0"}
        )
        assert [x["crawl_run_id"] for x in h_no_dry["items"]] == [prod_run_id]

        det = details.detail(conn, op_sess, dry_run_id)
        assert det["is_dry_run"] is True
        assert det["dry_run_options"] == {"timeout_seconds": 45}


def test_dry_run_directives_digest_verification_and_runner_timeout(tmp_path: Path):
    # 1. 运行指令摘要防篡改（fail-closed）
    snap = {"dry_run": True, "dry_run_options": {"timeout_seconds": 15}}
    d = build_run_directives(snap, digest="dig_expected")
    assert d is not None
    raw = canonical_json_bytes(d)
    assert parse_and_verify_directives(raw, expected_digest="dig_expected") == {
        "dry_run": True,
        "timeout_seconds": 15,
    }
    with pytest.raises(ValueError, match="directive_digest_mismatch"):
        parse_and_verify_directives(raw, expected_digest="dig_tampered")

    # 2. PythonScriptRunner 透传 STRIDER_DRY_RUN=1 且只允许收紧超时（不允许放宽）
    script_file = tmp_path / "echo_env.py"
    script_file.write_text(
        "import os\n"
        "print('DRY_VAL=' + str(os.environ.get('STRIDER_DRY_RUN')))\n",
        encoding="utf-8",
    )
    factory = make_script_factory(
        entry_name="echo_env",
        script_path="echo_env.py",
        timeout_seconds=120,
        grace_period_seconds=2,
        log_mode="redacted_lines",
        project_root=tmp_path,
    )
    buf = io.StringIO()
    with patch.dict(
        os.environ,
        {"STRIDER_DRY_RUN": "1", "STRIDER_DRY_RUN_TIMEOUT_SECONDS": "30"},
        clear=False,
    ):
        runner = factory(run_id="run_" + "1" * 32, parameters={}, stop_event=threading.Event())
        runner._emitter._stream = buf
        assert runner._effective_timeout_seconds() == 30
        runner.run_blocking()
        assert runner.returncode == 0
    assert "DRY_VAL=1" in buf.getvalue()

    # 试图传入大于脚本声明的超时（999 > 120）不得放宽上限
    with patch.dict(
        os.environ,
        {"STRIDER_DRY_RUN": "1", "STRIDER_DRY_RUN_TIMEOUT_SECONDS": "999"},
        clear=False,
    ):
        runner2 = factory(run_id="run_" + "2" * 32, parameters={}, stop_event=threading.Event())
        assert runner2._effective_timeout_seconds() == 120

    # 超时触发真实中断并返回 124
    sleep_file = tmp_path / "slow.py"
    sleep_file.write_text("import time\ntime.sleep(30)\n", encoding="utf-8")
    slow_factory = make_script_factory(
        entry_name="slow",
        script_path="slow.py",
        timeout_seconds=60,
        grace_period_seconds=1,
        project_root=tmp_path,
    )
    with patch.dict(
        os.environ,
        {"STRIDER_DRY_RUN": "1", "STRIDER_DRY_RUN_TIMEOUT_SECONDS": "10"},
        clear=False,
    ):
        # 在单测中快速验证：通过覆盖 _effective_timeout_seconds 仅测试收紧逻辑 + 实际短超时
        r_slow = slow_factory(run_id="run_" + "3" * 32, parameters={}, stop_event=threading.Event())
        assert r_slow._effective_timeout_seconds() == 10
        r_slow._effective_timeout_seconds = lambda: 0.3  # type: ignore[method-assign]
        t0 = time.monotonic()
        with pytest.raises(SpiderRuntimeError) as exc_info:
            r_slow.run_blocking()
        assert exc_info.value.exit_code == 124
        assert time.monotonic() - t0 < 5.0

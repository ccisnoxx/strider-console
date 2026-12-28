"""Phase 2 WP12：Alembic 0016 迁移往返、not_instrumented 汇总、脚本进度与监控 API 测试。"""

from __future__ import annotations

import importlib.util
import json
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
import sqlalchemy as sa
from alembic.config import Config
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory

from strider_console.manifest import parse_manifest
from strider_console.models import (
    account,
    crawl_run,
    deployment,
    deployment_default,
    execution,
    login_session,
    member,
    project,
    release,
    run_business_metrics,
    run_event,
)
from strider_console.services import (
    access,
    evidence as svc_evidence,
    logs,
    monitoring,
    monitoring_rollup,
    schedules,
    settlement,
    triggers,
)
from tests.fixtures_release import CURRENT_STRIDER_VERSION as FW

REPO_ROOT = Path(__file__).resolve().parents[2]
SHA_A = "sha256:" + "a" * 64


def _manifest_for(project_id: str, *, telemetry_mode: str = "none") -> str:
    return f"""
apiVersion: strider.console/v1
project: {project_id}
framework:
  name: strider
  version: "{FW}"
entries:
  - name: sync_job
    kind: PythonScript
    script:
      path: scripts/sync.py
      arg_mode: cli_flags
      timeout_seconds: 600
      log_mode: structured_only
    execution:
      mode: oneshot
      replicas: 1
    runtime:
      stack: python
    connections: []
    capabilities:
      telemetry:
        mode: {telemetry_mode}
    monitoring:
      custom_metrics:
        - name: api_calls
          label: 接口调用次数
          kind: counter
          unit: 次
    parameters:
      type: object
      additionalProperties: false
      properties: {{}}
"""


def _seed_project(conn, *, telemetry_mode: str):
    suffix = uuid4().hex[:8]
    pid = f"mon_{suffix}"
    rel_id = f"rel_{suffix}"
    dep_id = f"dep_{suffix}"
    acc_id = f"acc_{suffix}"
    tok = f"tok_{suffix}"
    mtext = _manifest_for(pid, telemetry_mode=telemetry_mode)
    entry = parse_manifest(mtext, framework_version=FW).entries["sync_job"]
    contract = settlement.expected_script_contract(entry)

    conn.execute(project.insert().values(id=pid, repository=f"https://example.com/{pid}.git"))
    conn.execute(account.insert().values(id=acc_id, username=f"u_{suffix}", password_hash="x"))
    conn.execute(
        login_session.insert().values(
            token_hash=tok,
            account_id=acc_id,
            expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1),
        )
    )
    conn.execute(
        member.insert().values(
            account_id=acc_id, project_id=pid, environment="prod", role="operator"
        )
    )
    conn.execute(
        release.insert().values(
            id=rel_id,
            project_id=pid,
            git_sha="1" * 40,
            image_digest=SHA_A,
            lock_digest=SHA_A,
            manifest=mtext,
            registry={"sync_job": "_strider_script_entries:sync_job"},
            framework_version=FW,
            validation={
                "verified": True,
                "kind": "external_ci",
                "git_ref": "refs/heads/main",
                "image_id": SHA_A,
                "python_version": "3.12.13",
                "source_digest": SHA_A,
            },
        )
    )
    conn.execute(
        deployment.insert().values(
            id=dep_id,
            project_id=pid,
            release_id=rel_id,
            environment="prod",
            pool="default",
            control_ref="ctrl_1",
            namespace=f"{pid}:prod:{rel_id}:default:{dep_id}",
            config_revision="cfg_1",
            binding_revision="bind_1",
            bindings={},
            readiness={
                "ready": True,
                "strict": True,
                "backend": "local",
                "entries": {"sync_job": "PythonScript"},
                "entry_contracts": {"sync_job": contract},
                "resources": {},
                "python": "3.12.13",
                "strider": FW,
                "image_id": SHA_A,
            },
        )
    )
    conn.execute(
        deployment_default.insert().values(
            project_id=pid, environment="prod", deployment_id=dep_id, revision=1
        )
    )
    op = access.Session(acc_id, tok)
    res, code = schedules.create_job(
        conn,
        op,
        {
            "project_id": pid,
            "environment": "prod",
            "entry": "sync_job",
            "expected_default_revision": 1,
        },
    )
    assert code == 201
    return pid, res["job_id"], op


def _finish_run_ok(engine, run_id: str):
    with engine.connect() as conn:
        run_row = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run_id)).one()
        exec_row = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run_id)).one()
    snap = run_row.snapshot
    now_ts = time.time()
    obs = {
        "source": "lookup",
        "control_run_id": snap["control_run_id"],
        "request_digest": "d",
        "status": "succeeded",
        "owner_epoch": 1,
        "observation": {
            "activation_stage": "activated",
            "launch_pending": False,
            "termination_unverified": False,
            "exit_proof": {"source": "local", "exit_code": 0, "observed_at": now_ts},
            "exit_code": 0,
            "finished_at": now_ts,
            "identity": {"pid": 111},
            "receipt": {
                "run_id": snap["control_run_id"],
                "owner_epoch": 1,
                "status": "succeeded",
                "exit_code": 0,
                "run_result": None,
            },
            "receipt_at": now_ts,
        },
    }
    facts = {"inventory": None, "check": {"tasks": None, "inputs": {}, "failures": [], "gaps": []}, "gaps": []}
    with engine.begin() as conn:
        svc_evidence.apply_observation(
            conn,
            exec_row,
            snap,
            obs,
            facts,
            {"observed_at": datetime.now(UTC).replace(tzinfo=None)},
        )
    return snap["control_run_id"]


def test_alembic_0016_migration_graph_and_downgrade_upgrade_roundtrip(console_engine):
    cfg = Config(str(REPO_ROOT / "backend" / "alembic.ini"))
    cfg.set_main_option("script_location", str(REPO_ROOT / "backend" / "migrations"))
    scripts = ScriptDirectory.from_config(cfg)
    assert scripts.get_heads() == ["0021"]
    rev = scripts.get_revision("0016")
    assert rev is not None
    assert rev.down_revision == "0015"

    # 加载 0016 迁移模块并在真实 SQLite 表上执行 0016 -> 0015 -> 0016 完整往返（含 not_instrumented 数据降级）
    mod_path = REPO_ROOT / "backend" / "migrations" / "versions" / "0016_script_telemetry_metrics.py"
    spec = importlib.util.spec_from_file_location("mig_0016", mod_path)
    assert spec and spec.loader
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)

    # 先插入一条带 not_instrumented 与脚本进度的记录
    with console_engine.begin() as conn:
        pid, jid, op_sess = _seed_project(conn, telemetry_mode="none")
    run_id = triggers.submit(console_engine, op_sess, jid, "mig_run", {})["crawl_run_id"]
    _finish_run_ok(console_engine, run_id)
    monitoring_rollup.rollup_runs(console_engine, log_root="")

    with console_engine.begin() as conn:
        assert (
            conn.scalar(
                sa.select(run_business_metrics.c.telemetry_completeness).where(
                    run_business_metrics.c.crawl_run_id == run_id
                )
            )
            == "not_instrumented"
        )
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx):
            mig.downgrade()
        cols_after_down = {c["name"] for c in sa.inspect(conn).get_columns("run_business_metrics")}
        assert "current_stage" not in cols_after_down
        assert "script_processed" not in cols_after_down
        assert "script_artifact_reports" not in cols_after_down
        # 降级时 not_instrumented 已安全迁移为 legacy_only
        assert (
            conn.scalar(
                sa.text(
                    "SELECT telemetry_completeness FROM run_business_metrics WHERE crawl_run_id = :rid"
                ),
                {"rid": run_id},
            )
            == "legacy_only"
        )
        with Operations.context(ctx):
            mig.upgrade()
        cols_after_up = {c["name"] for c in sa.inspect(conn).get_columns("run_business_metrics")}
        assert {
            "current_stage",
            "script_processed",
            "script_written",
            "script_errors",
            "script_artifact_reports",
        } <= cols_after_up
        # 再次验证 CHECK 约束拦截负数 script_processed
        with pytest.raises(sa.exc.IntegrityError):
            conn.execute(
                sa.text(
                    "UPDATE run_business_metrics SET script_processed = -1 WHERE crawl_run_id = :rid"
                ),
                {"rid": run_id},
            )


def test_rollup_distinguishes_not_instrumented_vs_sdk_zero_vs_unavailable(console_engine, tmp_path):
    log_root = tmp_path / "logs"

    # 1. 无改造脚本（telemetry.mode=none，无 summary.json）-> not_instrumented 且所有计数为 NULL
    with console_engine.begin() as conn:
        pid1, jid1, op1 = _seed_project(conn, telemetry_mode="none")
    r1 = triggers.submit(console_engine, op1, jid1, "r1", {})["crawl_run_id"]
    _finish_run_ok(console_engine, r1)

    monitoring_rollup.rollup_runs(console_engine, log_root=str(log_root))

    with console_engine.connect() as conn:
        row1 = conn.execute(
            sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == r1)
        ).one()
        assert row1.telemetry_completeness == "not_instrumented"
        assert row1.acceptance_status == "NOT_CONFIGURED"
        assert row1.finalized is True
        assert row1.requests_succeeded is None
        assert row1.script_processed is None
        assert row1.script_written is None
        assert row1.script_errors is None
        assert row1.current_stage is None
        assert row1.eta_status == "not_applicable"
        assert row1.eta_reason == "script_uninstrumented"

        ov1 = monitoring.overview(conn, op1, pid1, "prod")
        assert ov1["kpi"]["not_configured_runs"] == 1
        assert ov1["kpi"]["not_instrumented_runs"] == 1
        assert ov1["completeness_counts"]["not_instrumented"] == 1

    # 2. 接入轻量 SDK 脚本（带真实 0 写入、自定义指标、自报产物与阶段）
    with console_engine.begin() as conn:
        pid2, jid2, op2 = _seed_project(conn, telemetry_mode="sdk")
    r2 = triggers.submit(console_engine, op2, jid2, "r2", {})["crawl_run_id"]
    ctrl2 = _finish_run_ok(console_engine, r2)
    jdir2 = logs.directory(log_root, ctrl2, 1)
    jdir2.mkdir(parents=True, exist_ok=True)
    (jdir2 / "summary.json").write_text(
        json.dumps(
            {
                "schema_version": 2,
                "updated_at": time.time(),
                "last_metric_at": time.time(),
                "has_gaps": False,
                "truncated": False,
                "metric": None,
                "script_metric": {
                    "stage": "write",
                    "stage_status": "ok",
                    "processed": 120,
                    "written": 0,
                    "errors": 1,
                    "last_progress_at": time.time(),
                    "custom": {"api_calls": 42},
                    "artifact_reports": [{"id": "price_jsonl", "reported_records": 0}],
                },
                "field_quality": [],
                "samples": [],
            }
        ),
        encoding="utf-8",
    )

    # 3. 声明 sdk 却终态无任何 summary.json -> unavailable（确保 r2 早于 r3）
    with console_engine.begin() as conn:
        earlier = datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=10)
        conn.execute(
            crawl_run.update().where(crawl_run.c.id == r2).values(created_at=earlier)
        )
    r3 = triggers.submit(console_engine, op2, jid2, "r3", {})["crawl_run_id"]
    _finish_run_ok(console_engine, r3)

    monitoring_rollup.rollup_runs(console_engine, log_root=str(log_root))

    with console_engine.connect() as conn:
        row2 = conn.execute(
            sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == r2)
        ).one()
        assert row2.telemetry_completeness == "complete"
        assert row2.current_stage == "write"
        assert row2.script_processed == 120
        assert row2.script_written == 0  # 真实上报零值精确保留
        assert row2.script_errors == 1
        assert row2.custom_metrics == {"api_calls": 42}
        assert row2.script_artifact_reports == [{"id": "price_jsonl", "reported_records": 0}]

        row3 = conn.execute(
            sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == r3)
        ).one()
        assert row3.telemetry_completeness == "unavailable"

        # 异常下钻中，script.process_exit 允许以 NOT_CONFIGURED 的前序 r2 作为 prev_healthy 基线
        dd = monitoring.run_quality(conn, op2, r3)
        assert dd["previous_healthy"] is not None
        assert dd["previous_healthy"]["crawl_run_id"] == r2

        ov2 = monitoring.overview(conn, op2, pid2, "prod")
        assert any(cm["name"] == "api_calls" and cm["points"][0]["value"] == 42 for cm in ov2["custom_metrics"])
        pb2 = next(p for p in ov2["progress_board"] if p["crawl_run_id"] == r2)
        assert pb2["current_stage"] == "write"
        assert pb2["script_processed"] == 120
        assert pb2["script_written"] == 0

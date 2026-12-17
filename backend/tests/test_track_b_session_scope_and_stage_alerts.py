"""Track B WP19 & WP20：session_slot 作用域精确化与阶段级异常诊断测试。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from strider_console.metrics import collect_platform_metrics
from strider_console.models import (
    crawl_run,
    deployment,
    execution,
    job,
    project,
    release,
    resource_claim,
    run_business_metrics,
    trigger_record,
)
from strider_console.services import access, details, monitoring, resources


def test_session_slot_scope_precision_and_claim_classification(console_engine):
    caps = SimpleNamespace(session_mode="shared_ref", session_ref="mall_sess")

    def _keys(scope: str, *, job_id: str, deployment_id: str):
        readiness = {
            "ready": True,
            "resources": {},
            "session_bindings": {
                "mall_sess": {
                    "provider": "external_vault",
                    "scope": scope,
                    "allow_concurrent": False,
                    "refresh_owner": "single_refresher",
                }
            },
        }
        return resources.resource_keys(
            job_id,
            "collect_script",
            (),
            {},
            readiness,
            "run_" + "a" * 32,
            kind="PythonScript",
            project_id="proj_scope",
            environment="prod",
            deployment_id=deployment_id,
            capabilities=caps,
        )

    # 1. project_env 作用域：跨部署、跨作业共享同一 session 锁（且向后兼容既有键格式）
    k_pe_1 = _keys("project_env", job_id="job_1", deployment_id="dep_1")
    k_pe_2 = _keys("project_env", job_id="job_2", deployment_id="dep_2")
    s_pe_1 = [k for k in k_pe_1 if k.startswith('["session",')][0]
    s_pe_2 = [k for k in k_pe_2 if k.startswith('["session",')][0]
    assert s_pe_1 == s_pe_2 == resources.session_slot("proj_scope", "prod", "mall_sess")

    # 2. deployment 作用域：同部署内跨作业互斥，不同部署互相隔离
    k_dep_1a = _keys("deployment", job_id="job_1", deployment_id="dep_1")
    k_dep_1b = _keys("deployment", job_id="job_2", deployment_id="dep_1")
    k_dep_2 = _keys("deployment", job_id="job_3", deployment_id="dep_2")
    s_dep_1a = [k for k in k_dep_1a if k.startswith('["session",')][0]
    s_dep_1b = [k for k in k_dep_1b if k.startswith('["session",')][0]
    s_dep_2 = [k for k in k_dep_2 if k.startswith('["session",')][0]
    assert s_dep_1a == s_dep_1b
    assert s_dep_1a != s_dep_2
    assert s_dep_1a != s_pe_1

    # 3. job 作用域：同部署不同作业各自独立
    k_job_1 = _keys("job", job_id="job_1", deployment_id="dep_1")
    k_job_2 = _keys("job", job_id="job_2", deployment_id="dep_1")
    s_job_1 = [k for k in k_job_1 if k.startswith('["session",')][0]
    s_job_2 = [k for k in k_job_2 if k.startswith('["session",')][0]
    assert s_job_1 != s_job_2
    assert s_job_1 != s_dep_1a

    # 4. 所有三种作用域均被 details._kind 归类为 session（业务锁）并计入 strider_session_claims_held
    for sk in (s_pe_1, s_dep_1a, s_job_1):
        assert details._kind(sk, set()) == "session"
        assert sk != resources.job_slot("job_1")

    # 5. metrics.collect_platform_metrics 准确汇总三种作用域的 session 锁
    with console_engine.begin() as conn:
        conn.execute(project.insert().values(id="proj_scope", repository="https://example.com/p.git"))
        conn.execute(
            release.insert().values(
                id="rel_sc",
                project_id="proj_scope",
                git_sha="1" * 40,
                image_digest="sha256:" + "1" * 64,
                lock_digest="sha256:" + "2" * 64,
                framework_version="1.0.0a2+st402.1",
                manifest="",
                registry={},
                validation={},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_1",
                project_id="proj_scope",
                environment="prod",
                release_id="rel_sc",
                pool="default",
                control_ref="ctrl_1",
                namespace="proj_scope:prod:dep_1",
                config_revision="c1",
                binding_revision="b1",
                bindings={},
                readiness={},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_1",
                project_id="proj_scope",
                deployment_id="dep_1",
                revision=1,
                entry="collect_script",
                parameters={},
                mutex_rules={"overlap": "SKIP"},
                recovery_mode="none",
                acceptance_rules={},
                metadata_revision=1,
            )
        )
        conn.execute(
            trigger_record.insert().values(
                id="trg_sc",
                job_id="job_1",
                trigger_key="manual:sc",
                source="manual",
                caller="u1",
                request_digest="0" * 64,
                decision="ACCEPTED",
                response={},
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id="cr_sc_1",
                trigger_id="trg_sc",
                runtime_run_id="run_" + "e" * 32,
                snapshot={"project_id": "proj_scope", "deployment": {"environment": "prod"}},
                acceptance_status="PENDING",
            )
        )
        for sk in (s_pe_1, s_dep_1a, s_job_1):
            conn.execute(
                resource_claim.insert().values(
                    resource_key=sk, crawl_run_id="cr_sc_1", generation=1, reason="START"
                )
            )
    text = collect_platform_metrics(console_engine)
    assert "strider_session_claims_held 3" in text


def test_stage_level_anomaly_diagnostics_in_overview_and_run_quality(console_engine):
    now = datetime.now(UTC).replace(tzinfo=None)
    with console_engine.begin() as conn:
        access.create_account(conn, "stage_admin", "StrongAdminPass_123!", [("stg_p", "prod")])
        tok = access.login(conn, "stage_admin", "StrongAdminPass_123!")["access_token"]
        actor = access.authenticate(conn, f"Bearer {tok}", "metrics.read")

        conn.execute(project.insert().values(id="stg_p", repository="https://example.com/stg.git"))
        conn.execute(
            release.insert().values(
                id="rel_stg",
                project_id="stg_p",
                git_sha="4" * 40,
                image_digest="sha256:" + "4" * 64,
                lock_digest="sha256:" + "5" * 64,
                framework_version="1.0.0a2+st402.1",
                manifest="",
                registry={},
                validation={},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_stg",
                project_id="stg_p",
                environment="prod",
                release_id="rel_stg",
                pool="default",
                control_ref="ctrl_stg",
                namespace="stg_p:prod:dep_stg",
                config_revision="c1",
                binding_revision="b1",
                bindings={},
                readiness={},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_stg",
                project_id="stg_p",
                deployment_id="dep_stg",
                revision=1,
                entry="hybrid_script",
                parameters={},
                mutex_rules={"overlap": "SKIP"},
                recovery_mode="none",
                acceptance_rules={},
                metadata_revision=1,
            )
        )

        # 运行 1：健康基线运行（处理 50 写入 50 无错误）
        conn.execute(
            trigger_record.insert().values(
                id="trg_ok",
                job_id="job_stg",
                trigger_key="manual:ok",
                source="manual",
                caller="stage_admin",
                request_digest="0" * 64,
                decision="ACCEPTED",
                response={},
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id="cr_stg_ok",
                trigger_id="trg_ok",
                runtime_run_id="run_" + "a" * 32,
                snapshot={
                    "project_id": "stg_p",
                    "job_id": "job_stg",
                    "entry": "hybrid_script",
                    "spider_kind": "PythonScript",
                    "deployment": {"id": "dep_stg", "environment": "prod", "config_revision": "c1"},
                    "release": {"id": "rel_stg", "git_sha": "4" * 40},
                    "settlement": {"adapter_id": "script.artifact_check", "version": "1"},
                    "parameters": {},
                },
                acceptance_status="PASSED",
                created_at=now - timedelta(minutes=10),
            )
        )
        conn.execute(
            run_business_metrics.insert().values(
                crawl_run_id="cr_stg_ok",
                project_id="stg_p",
                environment="prod",
                job_id="job_stg",
                entry="hybrid_script",
                spider_kind="PythonScript",
                release_id="rel_stg",
                git_sha="4" * 40,
                started_at=now - timedelta(minutes=10),
                control_status="succeeded",
                acceptance_status="PASSED",
                telemetry_completeness="complete",
                current_stage="finalize",
                script_processed=50,
                script_written=50,
                script_errors=0,
                custom_metrics={"node_helper_calls": 50, "node_helper_failures": 0},
                finalized=True,
                eta_status="completed",
            )
        )

        # 运行 2：触发全套阶段异常（静默空采 + Node helper 错误 + 会话刷新失败 + 人工介入）
        conn.execute(
            trigger_record.insert().values(
                id="trg_bad",
                job_id="job_stg",
                trigger_key="manual:bad",
                source="manual",
                caller="stage_admin",
                request_digest="1" * 64,
                decision="ACCEPTED",
                response={},
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id="cr_stg_bad",
                trigger_id="trg_bad",
                runtime_run_id="run_" + "b" * 32,
                snapshot={
                    "project_id": "stg_p",
                    "job_id": "job_stg",
                    "entry": "hybrid_script",
                    "spider_kind": "PythonScript",
                    "deployment": {"id": "dep_stg", "environment": "prod", "config_revision": "c1"},
                    "release": {"id": "rel_stg", "git_sha": "4" * 40},
                    "settlement": {"adapter_id": "script.artifact_check", "version": "1"},
                    "parameters": {},
                },
                acceptance_status="FAILED",
                created_at=now - timedelta(minutes=2),
            )
        )
        conn.execute(
            run_business_metrics.insert().values(
                crawl_run_id="cr_stg_bad",
                project_id="stg_p",
                environment="prod",
                job_id="job_stg",
                entry="hybrid_script",
                spider_kind="PythonScript",
                release_id="rel_stg",
                git_sha="4" * 40,
                started_at=now - timedelta(minutes=2),
                control_status="failed",
                acceptance_status="FAILED",
                telemetry_completeness="complete",
                current_stage="session_prepare",
                script_processed=40,
                script_written=0,
                script_errors=2,
                custom_metrics={
                    "node_helper_failures": 3,
                    "session_refresh_failures": 1,
                    "session_manual_intervention": 1,
                },
                finalized=True,
                eta_status="completed",
            )
        )

        ov = monitoring.overview(conn, actor, "stg_p", "prod", window="24h")
        assert ov["kpi"]["stage_anomaly_runs"] == 1
        by_run = {row["crawl_run_id"]: row for row in ov["progress_board"]}
        assert by_run["cr_stg_ok"]["stage_anomaly_codes"] == []
        assert set(by_run["cr_stg_bad"]["stage_anomaly_codes"]) == {
            "session_manual_intervention_required",
            "session_refresh_failed",
            "node_helper_errors",
            "silent_zero_write",
            "script_stage_errors",
        }

        q_ok = monitoring.run_quality(conn, actor, "cr_stg_ok")
        assert q_ok["script_stage_anomalies"] == []

        q_bad = monitoring.run_quality(conn, actor, "cr_stg_bad")
        codes = [a["code"] for a in q_bad["script_stage_anomalies"]]
        assert codes == [
            "session_manual_intervention_required",
            "session_refresh_failed",
            "node_helper_errors",
            "silent_zero_write",
            "script_stage_errors",
        ]
        assert q_bad["script_stage_anomalies"][0]["severity"] == "critical"
        assert q_bad["previous_healthy"]["crawl_run_id"] == "cr_stg_ok"

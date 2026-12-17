"""方向二回归测试（WP36–WP38）：
1. WP36: 按尝试代次展示脱敏检查点演进时间线（含历史可续跑锚点与无效/未提交尝试，零明文泄漏）。
2. WP37: 只读共享会话池状态 API（三类作用域绑定、独占锁、孤立锁、人工介入告警、近 7 天统计、RBAC 与审计、零明文凭据）。
3. WP38: 作业详情近期样本试运行对比列表（最多 5 条、按新到旧、排除正式运行、含冻结参数与脚本指标）。
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.manifest import parse_manifest
from strider_console.models import (
    alert_state,
    audit_log,
    crawl_run,
    deployment,
    dispatch_outbox,
    execution,
    job,
    project,
    release,
    resource_claim,
    run_business_metrics,
    run_checkpoint,
    trigger_record,
)
from strider_console.services import access, resources
from strider_console.services.run_directives import canonical_json_bytes, canonical_json_sha256
from strider_console.services.sessions import parse_session_slot_key
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_V2 = """apiVersion: strider.console/v1
project: proj_d2
framework:
  name: strider
  version: "1.0.0a2+st402.1"
entries:
  - name: resumable_script
    kind: PythonScript
    script:
      path: scripts/resumable.py
      arg_mode: cli_flags
      log_mode: redacted_lines
      timeout_seconds: 1800
      grace_period_seconds: 5
    execution:
      mode: oneshot
      replicas: 1
    runtime:
      stack: python
    settlement:
      adapter: script.process_exit
      version: "1"
    connections: []
    capabilities:
      data_sources: [json_api]
      transport: http
      request_processor: python
      session:
        mode: shared_ref
        ref: mall_cookie
        restore_strategy: storage_state
      telemetry:
        mode: sdk
      checkpoint:
        mode: file_cursor
        format: json
        max_bytes: 65536
    parameters:
      type: object
      additionalProperties: false
      properties:
        region:
          type: enum
          values: [east, west, south]
          default: east
        limit:
          type: integer
          minimum: 1
          maximum: 500
          default: 50
  - name: partner_sync
    kind: PythonScript
    script:
      path: scripts/partner.py
      arg_mode: cli_flags
      log_mode: redacted_lines
      timeout_seconds: 600
      grace_period_seconds: 5
    execution:
      mode: oneshot
      replicas: 1
    runtime:
      stack: python
    settlement:
      adapter: script.process_exit
      version: "1"
    connections: []
    capabilities:
      data_sources: [json_api]
      transport: http
      request_processor: python
      session:
        mode: shared_ref
        ref: partner_api
        restore_strategy: cookies_only
      telemetry:
        mode: sdk
    parameters:
      type: object
      additionalProperties: false
      properties:
        limit:
          type: integer
          minimum: 1
          maximum: 100
          default: 20
"""

MANIFEST_OTHER = """apiVersion: strider.console/v1
project: proj_other
framework:
  name: strider
  version: "1.0.0a2+st402.1"
entries:
  - name: other_script
    kind: PythonScript
    script:
      path: scripts/other.py
      arg_mode: cli_flags
      log_mode: redacted_lines
      timeout_seconds: 600
      grace_period_seconds: 5
    execution:
      mode: oneshot
      replicas: 1
    runtime:
      stack: python
    settlement:
      adapter: script.process_exit
      version: "1"
    connections: []
    capabilities:
      data_sources: [json_api]
      transport: http
      request_processor: python
      session:
        mode: shared_ref
        ref: other_secret_pool
        restore_strategy: cookies_only
      telemetry:
        mode: sdk
    parameters:
      type: object
      additionalProperties: false
      properties: {}
"""


def _setup_d2_env(tmp_path: Path):
    # 验证测试清单本身完全合法，防止静默跳过
    parse_manifest(MANIFEST_V2, framework_version="1.0.0a2+st402.1")
    parse_manifest(MANIFEST_OTHER, framework_version="1.0.0a2+st402.1")
    engine = make_sqlite_engine(tmp_path / "d2.db")
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="proj_d2", repository="https://example.com/d2.git"))
        conn.execute(project.insert().values(id="proj_other", repository="https://example.com/other.git"))
        conn.execute(
            release.insert().values(
                id="rel_d2",
                project_id="proj_d2",
                git_sha="1" * 40,
                image_digest="sha256:" + "a" * 64,
                lock_digest="sha256:" + "b" * 64,
                manifest=MANIFEST_V2,
                registry={
                    "resumable_script": "d2_pkg._entries:build_resumable",
                    "partner_sync": "d2_pkg._entries:build_partner",
                },
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True},
            )
        )
        conn.execute(
            release.insert().values(
                id="rel_other",
                project_id="proj_other",
                git_sha="2" * 40,
                image_digest="sha256:" + "c" * 64,
                lock_digest="sha256:" + "d" * 64,
                manifest=MANIFEST_OTHER,
                registry={"other_script": "other_pkg._entries:build_other"},
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True},
            )
        )
        session_bindings = {
            "mall_cookie": {
                "provider": "redis_vault",
                "scope": "project_env",
                "allow_concurrent": False,
                "refresh_owner": "single_refresher",
                "version_cas": True,
                "requires_manual_intervention": True,
            },
            "partner_api": {
                "provider": "external_vault",
                "scope": "deployment",
                "allow_concurrent": True,
                "refresh_owner": "single_refresher",
                "version_cas": True,
                "requires_manual_intervention": False,
            },
        }
        conn.execute(
            deployment.insert().values(
                id="dep_prod",
                project_id="proj_d2",
                release_id="rel_d2",
                environment="prod",
                pool="default",
                control_ref="ctrl-prod",
                namespace="proj_d2:prod:rel_d2:default:dep_prod",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={},
                readiness={"ready": True, "backend": "docker", "session_bindings": session_bindings},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_staging",
                project_id="proj_d2",
                release_id="rel_d2",
                environment="staging",
                pool="default",
                control_ref="ctrl-stg",
                namespace="proj_d2:staging:rel_d2:default:dep_staging",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={},
                readiness={"ready": True, "backend": "docker", "session_bindings": session_bindings},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_other",
                project_id="proj_other",
                release_id="rel_other",
                environment="prod",
                pool="default",
                control_ref="ctrl-other",
                namespace="proj_other:prod:rel_other:default:dep_other",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={},
                readiness={
                    "ready": True,
                    "backend": "docker",
                    "session_bindings": {
                        "other_secret_pool": {
                            "provider": "redis_vault",
                            "scope": "project_env",
                            "allow_concurrent": False,
                            "refresh_owner": "single_refresher",
                        }
                    },
                },
            )
        )
        conn.execute(
            job.insert().values(
                id="job_mall_a",
                project_id="proj_d2",
                deployment_id="dep_prod",
                revision=1,
                entry="resumable_script",
                display_name="华东商品同步",
                parameters={"region": "east", "limit": 50},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="file_cursor",
            )
        )
        conn.execute(
            job.insert().values(
                id="job_mall_b",
                project_id="proj_d2",
                deployment_id="dep_prod",
                revision=1,
                entry="resumable_script",
                display_name="华西商品同步",
                parameters={"region": "west", "limit": 100},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="file_cursor",
            )
        )
        conn.execute(
            job.insert().values(
                id="job_partner",
                project_id="proj_d2",
                deployment_id="dep_prod",
                revision=1,
                entry="partner_sync",
                display_name="合作方接口同步",
                parameters={"limit": 20},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="none",
            )
        )
        conn.execute(
            job.insert().values(
                id="job_staging",
                project_id="proj_d2",
                deployment_id="dep_staging",
                revision=1,
                entry="resumable_script",
                parameters={"region": "east", "limit": 10},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="file_cursor",
            )
        )
        conn.execute(
            job.insert().values(
                id="job_other",
                project_id="proj_other",
                deployment_id="dep_other",
                revision=1,
                entry="other_script",
                parameters={},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="none",
            )
        )

        access.create_account(conn, "d2_adm", "AdminPass_12345678!", [("proj_d2", "prod"), ("proj_d2", "staging")])
        vw_id = access.create_account(conn, "d2_vw", "ViewPass_123456789!")
        access.create_account(conn, "d2_out", "OutsPass_123456789!", [("proj_other", "prod")])
        adm_tok = access.login(conn, "d2_adm", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "proj_d2", "prod", vw_id, "viewer")
        vw_tok = access.login(conn, "d2_vw", "ViewPass_123456789!")["access_token"]
        out_tok = access.login(conn, "d2_out", "OutsPass_123456789!")["access_token"]

    return engine, adm_tok, vw_tok, out_tok


def _insert_run_and_exec(
    conn,
    *,
    run_id: str,
    project_id: str,
    env: str,
    dep_id: str,
    rel_id: str,
    git_sha: str,
    job_id: str,
    entry: str,
    created_at: datetime,
    source: str = "manual",
    control_status: str = "running",
    exit_status: str = "PENDING",
    exit_code: int | None = None,
    acceptance_status: str = "PENDING",
    parameters: dict | None = None,
    extra_snapshot: dict | None = None,
    insert_exec: bool = True,
):
    trig_id = f"trig_{run_id}"
    conn.execute(
        trigger_record.insert().values(
            id=trig_id,
            job_id=job_id,
            trigger_key=f"tk_{run_id}",
            source=source,
            caller="d2_adm",
            request_digest="d" * 64,
            decision="ACCEPTED",
            response={"crawl_run_id": run_id},
            created_at=created_at,
        )
    )
    snap = {
        "project_id": project_id,
        "job_id": job_id,
        "job_revision": 1,
        "entry": entry,
        "spider_kind": "PythonScript",
        "runner_type": "python_script",
        "runtime_stack": "python",
        "settlement_adapter": "process_exit",
        "recovery_mode": "none",
        "parameters": parameters if parameters is not None else {},
        "acceptance_rules": {},
        "resource_keys": [],
        "trigger_id": trig_id,
        "crawl_run_id": run_id,
        "runtime_run_id": f"rt_{run_id}",
        "execution_id": f"exec_{run_id}",
        "control_run_id": f"ctrl_{run_id}",
        "release": {
            "id": rel_id,
            "git_sha": git_sha,
            "framework_version": "1.0.0a2+st402.1",
            "image_digest": "sha256:" + "a" * 64,
        },
        "deployment": {
            "id": dep_id,
            "environment": env,
            "backend": "docker",
            "config_revision": "cfg-1",
            "binding_revision": "bind-1",
        },
        **(extra_snapshot or {}),
    }
    conn.execute(
        crawl_run.insert().values(
            id=run_id,
            trigger_id=trig_id,
            runtime_run_id=f"rt_{run_id}",
            snapshot=snap,
            acceptance_status=acceptance_status,
            created_at=created_at,
        )
    )
    if insert_exec:
        exec_id = f"exec_{run_id}"
        conn.execute(
            execution.insert().values(
                id=exec_id,
                crawl_run_id=run_id,
                control_run_id=f"ctrl_{run_id}",
                role="worker",
                slot=0,
                attempt=1,
                superseded=False,
                control_ref=f"ctrl-{env}",
                namespace=f"{project_id}:{env}:{rel_id}:default:{dep_id}",
                desired_state="RUN",
                control_status=control_status,
                exit_status=exit_status,
                exit_code=exit_code,
                evidence_status="CONFIRMED" if exit_status == "VERIFIED" else "PENDING",
                owner_epoch=1,
                observed_at=created_at + timedelta(seconds=10),
                created_at=created_at,
            )
        )
        conn.execute(
            dispatch_outbox.insert().values(
                id=f"out_{exec_id}",
                execution_id=exec_id,
                action="START",
                request_digest="d" * 64,
                phase="CONFIRMED",
                created_at=created_at,
            )
        )


def test_wp36_checkpoint_timeline_history_and_redaction(tmp_path: Path):
    engine, _adm_tok, vw_tok, _out_tok = _setup_d2_env(tmp_path)
    now = datetime.now(UTC).replace(tzinfo=None)
    run_id = "run_cp_timeline_1"
    run_invalid_id = "run_cp_timeline_invalid"

    cp1_payload = {"page": 10, "last_sku": "SKU-100", "raw_internal": "keep_private_1"}
    cp2_payload = {"page": 42, "last_sku": "SKU-998", "raw_internal": "keep_private_2"}
    cp1_sha = canonical_json_sha256(cp1_payload)
    cp2_sha = canonical_json_sha256(cp2_payload)
    cp1_bytes = len(canonical_json_bytes(cp1_payload))
    cp2_bytes = len(canonical_json_bytes(cp2_payload))

    with engine.begin() as conn:
        # 场景 A：3 次尝试 — #1 COMMITTED -> #2 继承 #1 并 COMMITTED（新锚点） -> #3 继承 #2 但 MISSING
        _insert_run_and_exec(
            conn,
            run_id=run_id,
            project_id="proj_d2",
            env="prod",
            dep_id="dep_prod",
            rel_id="rel_d2",
            git_sha="1" * 40,
            job_id="job_mall_a",
            entry="resumable_script",
            created_at=now - timedelta(minutes=30),
            acceptance_status="FAILED",
            parameters={"region": "east", "limit": 50},
            extra_snapshot={
                "recovery_mode": "file_cursor",
                "capabilities": {"checkpoint_mode": "file_cursor", "checkpoint_max_bytes": 65536},
            },
            insert_exec=False,
        )
        conn.execute(
            execution.insert().values(
                [
                    {
                        "id": "exec_cp_1",
                        "crawl_run_id": run_id,
                        "control_run_id": "ctrl_cp_1",
                        "role": "worker",
                        "slot": 0,
                        "attempt": 1,
                        "owner_epoch": 1,
                        "control_ref": "ctrl-prod",
                        "namespace": "proj_d2:prod:rel_d2:default:dep_prod",
                        "desired_state": "RUN",
                        "control_status": "failed",
                        "exit_status": "VERIFIED",
                        "exit_code": 1,
                        "evidence_status": "CONFIRMED",
                        "superseded": True,
                        "recovery": None,
                        "created_at": now - timedelta(minutes=30),
                    },
                    {
                        "id": "exec_cp_2",
                        "crawl_run_id": run_id,
                        "control_run_id": "ctrl_cp_2",
                        "role": "worker",
                        "slot": 0,
                        "attempt": 2,
                        "owner_epoch": 2,
                        "control_ref": "ctrl-prod",
                        "namespace": "proj_d2:prod:rel_d2:default:dep_prod",
                        "desired_state": "RUN",
                        "control_status": "failed",
                        "exit_status": "VERIFIED",
                        "exit_code": 2,
                        "evidence_status": "CONFIRMED",
                        "superseded": True,
                        "recovery": {"mode": "file_cursor", "checkpoint_id": "cp_rec_1"},
                        "created_at": now - timedelta(minutes=20),
                    },
                    {
                        "id": "exec_cp_3",
                        "crawl_run_id": run_id,
                        "control_run_id": "ctrl_cp_3",
                        "role": "worker",
                        "slot": 0,
                        "attempt": 3,
                        "owner_epoch": 3,
                        "control_ref": "ctrl-prod",
                        "namespace": "proj_d2:prod:rel_d2:default:dep_prod",
                        "desired_state": "RUN",
                        "control_status": "failed",
                        "exit_status": "VERIFIED",
                        "exit_code": 1,
                        "evidence_status": "CONFIRMED",
                        "superseded": False,
                        "recovery": {"mode": "file_cursor", "checkpoint_id": "cp_rec_2"},
                        "created_at": now - timedelta(minutes=10),
                    },
                ]
            )
        )
        conn.execute(
            dispatch_outbox.insert().values(
                [
                    {
                        "id": f"out_exec_cp_{i}",
                        "execution_id": f"exec_cp_{i}",
                        "action": "START",
                        "request_digest": "d" * 64,
                        "phase": "CONFIRMED",
                        "created_at": now - timedelta(minutes=30 - (i - 1) * 10),
                    }
                    for i in (1, 2, 3)
                ]
            )
        )
        conn.execute(
            run_checkpoint.insert().values(
                [
                    {
                        "id": "cp_rec_1",
                        "crawl_run_id": run_id,
                        "execution_id": "exec_cp_1",
                        "attempt": 1,
                        "owner_epoch": 1,
                        "mode": "file_cursor",
                        "state": "COMMITTED",
                        "payload_json": cp1_payload,
                        "payload_sha256": cp1_sha,
                        "payload_bytes": cp1_bytes,
                        "cursor_summary": {
                            "key_count": 3,
                            "keys": ["last_sku", "page"],
                            "preview": {"page": 10, "last_sku": "SKU-100"},
                        },
                        "error_code": None,
                        "verified_at": now - timedelta(minutes=29),
                        "created_at": now - timedelta(minutes=29),
                    },
                    {
                        "id": "cp_rec_2",
                        "crawl_run_id": run_id,
                        "execution_id": "exec_cp_2",
                        "attempt": 2,
                        "owner_epoch": 2,
                        "mode": "file_cursor",
                        "state": "COMMITTED",
                        "payload_json": cp2_payload,
                        "payload_sha256": cp2_sha,
                        "payload_bytes": cp2_bytes,
                        "cursor_summary": {
                            "key_count": 3,
                            "keys": ["last_sku", "page"],
                            "preview": {"page": 42, "last_sku": "SKU-998"},
                        },
                        "error_code": None,
                        "verified_at": now - timedelta(minutes=19),
                        "created_at": now - timedelta(minutes=19),
                    },
                    {
                        "id": "cp_rec_3",
                        "crawl_run_id": run_id,
                        "execution_id": "exec_cp_3",
                        "attempt": 3,
                        "owner_epoch": 3,
                        "mode": "file_cursor",
                        "state": "MISSING",
                        "payload_json": None,
                        "payload_sha256": None,
                        "payload_bytes": None,
                        "cursor_summary": None,
                        "error_code": "checkpoint_missing",
                        "verified_at": now - timedelta(minutes=9),
                        "created_at": now - timedelta(minutes=9),
                    },
                ]
            )
        )

        # 场景 B：历史尝试出现 INVALID（含敏感凭据），即使最新尝试为 MISSING 也必须 fail-closed 标记 INVALID
        _insert_run_and_exec(
            conn,
            run_id=run_invalid_id,
            project_id="proj_d2",
            env="prod",
            dep_id="dep_prod",
            rel_id="rel_d2",
            git_sha="1" * 40,
            job_id="job_mall_a",
            entry="resumable_script",
            created_at=now - timedelta(minutes=15),
            acceptance_status="FAILED",
            parameters={"region": "east", "limit": 50},
            extra_snapshot={
                "recovery_mode": "file_cursor",
                "capabilities": {"checkpoint_mode": "file_cursor", "checkpoint_max_bytes": 65536},
            },
            insert_exec=False,
        )
        conn.execute(
            execution.insert().values(
                [
                    {
                        "id": "exec_inv_1",
                        "crawl_run_id": run_invalid_id,
                        "control_run_id": "ctrl_inv_1",
                        "role": "worker",
                        "slot": 0,
                        "attempt": 1,
                        "owner_epoch": 1,
                        "control_ref": "ctrl-prod",
                        "namespace": "proj_d2:prod:rel_d2:default:dep_prod",
                        "desired_state": "RUN",
                        "control_status": "failed",
                        "exit_status": "VERIFIED",
                        "exit_code": 1,
                        "evidence_status": "CONFIRMED",
                        "superseded": True,
                        "recovery": None,
                        "created_at": now - timedelta(minutes=15),
                    },
                    {
                        "id": "exec_inv_2",
                        "crawl_run_id": run_invalid_id,
                        "control_run_id": "ctrl_inv_2",
                        "role": "worker",
                        "slot": 0,
                        "attempt": 2,
                        "owner_epoch": 2,
                        "control_ref": "ctrl-prod",
                        "namespace": "proj_d2:prod:rel_d2:default:dep_prod",
                        "desired_state": "RUN",
                        "control_status": "failed",
                        "exit_status": "VERIFIED",
                        "exit_code": 1,
                        "evidence_status": "CONFIRMED",
                        "superseded": False,
                        "recovery": None,
                        "created_at": now - timedelta(minutes=5),
                    },
                ]
            )
        )
        conn.execute(
            dispatch_outbox.insert().values(
                [
                    {
                        "id": f"out_exec_inv_{i}",
                        "execution_id": f"exec_inv_{i}",
                        "action": "START",
                        "request_digest": "d" * 64,
                        "phase": "CONFIRMED",
                        "created_at": now - timedelta(minutes=15 - (i - 1) * 10),
                    }
                    for i in (1, 2)
                ]
            )
        )
        conn.execute(
            run_checkpoint.insert().values(
                [
                    {
                        "id": "cp_inv_1",
                        "crawl_run_id": run_invalid_id,
                        "execution_id": "exec_inv_1",
                        "attempt": 1,
                        "owner_epoch": 1,
                        "mode": "file_cursor",
                        "state": "INVALID",
                        "payload_json": None,
                        "payload_sha256": None,
                        "payload_bytes": 120,
                        "cursor_summary": None,
                        "error_code": "checkpoint_contains_secret",
                        "verified_at": now - timedelta(minutes=14),
                        "created_at": now - timedelta(minutes=14),
                    },
                    {
                        "id": "cp_inv_2",
                        "crawl_run_id": run_invalid_id,
                        "execution_id": "exec_inv_2",
                        "attempt": 2,
                        "owner_epoch": 2,
                        "mode": "file_cursor",
                        "state": "MISSING",
                        "payload_json": None,
                        "payload_sha256": None,
                        "payload_bytes": None,
                        "cursor_summary": None,
                        "error_code": "checkpoint_missing",
                        "verified_at": now - timedelta(minutes=4),
                        "created_at": now - timedelta(minutes=4),
                    },
                ]
            )
        )

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        res = client.get(f"/api/v1/runs/{run_id}", headers={"Authorization": f"Bearer {vw_tok}"})
        res_inv = client.get(f"/api/v1/runs/{run_invalid_id}", headers={"Authorization": f"Bearer {vw_tok}"})

    assert res.status_code == 200, res.get_json()
    body = res.get_json()

    cp = body["checkpoint"]
    assert cp["recoverable"] is True
    assert cp["checkpoint_id"] == "cp_rec_2"
    assert cp["source_attempt"] == 2
    assert "payload_json" not in cp

    history = cp["history"]
    assert [(h["attempt"], h["owner_epoch"]) for h in history] == [(1, 1), (2, 2), (3, 3)]
    assert [h["state"] for h in history] == ["COMMITTED", "COMMITTED", "MISSING"]
    assert [h["is_selected_recoverable"] for h in history] == [False, True, False]
    assert history[0]["cursor_summary"]["preview"] == {"page": 10, "last_sku": "SKU-100"}
    assert history[1]["cursor_summary"]["preview"] == {"page": 42, "last_sku": "SKU-998"}
    assert history[2]["error_code"] == "checkpoint_missing"

    # 确保任何层级都不暴露原始 payload_json 或私密键 raw_internal
    serialized = json.dumps(body, ensure_ascii=False)
    assert "payload_json" not in serialized
    assert "keep_private_1" not in serialized
    assert "keep_private_2" not in serialized

    # 校验 attempts 保留上游注入的 checkpoint_id
    by_exec = {a["execution_id"]: a for a in body["attempts"]}
    assert by_exec["exec_cp_1"].get("checkpoint_id") is None
    assert by_exec["exec_cp_2"]["checkpoint_id"] == "cp_rec_1"
    assert by_exec["exec_cp_3"]["checkpoint_id"] == "cp_rec_2"

    # 校验场景 B：fail-closed 阻断且 state 与源检查点元数据精确指向触发阻断的 Attempt #1
    assert res_inv.status_code == 200, res_inv.get_json()
    inv_cp = res_inv.get_json()["checkpoint"]
    assert inv_cp["recoverable"] is False
    assert inv_cp["state"] == "INVALID"
    assert inv_cp["checkpoint_id"] == "cp_inv_1"
    assert inv_cp["source_execution_id"] == "exec_inv_1"
    assert inv_cp["source_attempt"] == 1
    assert inv_cp["error_code"] == "checkpoint_contains_secret"
    assert inv_cp["history_total"] == 2
    assert inv_cp["history_truncated"] is False
    assert [h["state"] for h in inv_cp["history"]] == ["INVALID", "MISSING"]
    assert [h["is_selected_recoverable"] for h in inv_cp["history"]] == [False, False]
    assert inv_cp["history"][0]["error_code"] == "checkpoint_contains_secret"


def test_wp36_checkpoint_history_truncation_preserves_active_anchor(tmp_path: Path):
    """P2 #6 回归：超过 50 条检查点记录时，强制在 history 中保留早于最近 50 条的生效续跑锚点并标注截断。"""
    engine, _adm_tok, vw_tok, _out_tok = _setup_d2_env(tmp_path)
    now = datetime.now(UTC).replace(tzinfo=None)
    run_id = "run_cp_long_55"
    anchor_payload = {"page": 7, "cursor": "ok_anchor"}
    anchor_sha = canonical_json_sha256(anchor_payload)
    anchor_bytes = len(canonical_json_bytes(anchor_payload))

    with engine.begin() as conn:
        _insert_run_and_exec(
            conn,
            run_id=run_id,
            project_id="proj_d2",
            env="prod",
            dep_id="dep_prod",
            rel_id="rel_d2",
            git_sha="1" * 40,
            job_id="job_mall_a",
            entry="resumable_script",
            created_at=now - timedelta(hours=2),
            acceptance_status="FAILED",
            extra_snapshot={
                "recovery_mode": "file_cursor",
                "capabilities": {"checkpoint_mode": "file_cursor", "checkpoint_max_bytes": 65536},
            },
            insert_exec=False,
        )
        exec_rows = []
        outbox_rows = []
        cp_rows = []
        for i in range(1, 56):
            eid = f"exec_long_{i}"
            ts = now - timedelta(minutes=60 - i)
            exec_rows.append(
                {
                    "id": eid,
                    "crawl_run_id": run_id,
                    "control_run_id": f"ctrl_long_{i}",
                    "role": "worker",
                    "slot": 0,
                    "attempt": i,
                    "owner_epoch": i,
                    "control_ref": "ctrl-prod",
                    "namespace": "proj_d2:prod:rel_d2:default:dep_prod",
                    "desired_state": "RUN",
                    "control_status": "failed",
                    "exit_status": "VERIFIED",
                    "exit_code": 1,
                    "evidence_status": "CONFIRMED",
                    "superseded": i < 55,
                    "recovery": None if i == 1 else {"mode": "file_cursor", "checkpoint_id": "cp_long_1"},
                    "created_at": ts,
                }
            )
            outbox_rows.append(
                {
                    "id": f"out_{eid}",
                    "execution_id": eid,
                    "action": "START",
                    "request_digest": "d" * 64,
                    "phase": "CONFIRMED",
                    "created_at": ts,
                }
            )
            if i == 1:
                cp_rows.append(
                    {
                        "id": "cp_long_1",
                        "crawl_run_id": run_id,
                        "execution_id": eid,
                        "attempt": 1,
                        "owner_epoch": 1,
                        "mode": "file_cursor",
                        "state": "COMMITTED",
                        "payload_json": anchor_payload,
                        "payload_sha256": anchor_sha,
                        "payload_bytes": anchor_bytes,
                        "cursor_summary": {"key_count": 2, "keys": ["cursor", "page"], "preview": anchor_payload},
                        "error_code": None,
                        "verified_at": ts,
                        "created_at": ts,
                    }
                )
            else:
                cp_rows.append(
                    {
                        "id": f"cp_long_{i}",
                        "crawl_run_id": run_id,
                        "execution_id": eid,
                        "attempt": i,
                        "owner_epoch": i,
                        "mode": "file_cursor",
                        "state": "MISSING",
                        "payload_json": None,
                        "payload_sha256": None,
                        "payload_bytes": None,
                        "cursor_summary": None,
                        "error_code": "checkpoint_missing",
                        "verified_at": ts,
                        "created_at": ts,
                    }
                )
        conn.execute(execution.insert().values(exec_rows))
        conn.execute(dispatch_outbox.insert().values(outbox_rows))
        conn.execute(run_checkpoint.insert().values(cp_rows))

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        res = client.get(f"/api/v1/runs/{run_id}", headers={"Authorization": f"Bearer {vw_tok}"})

    assert res.status_code == 200, res.get_json()
    cp = res.get_json()["checkpoint"]
    assert cp["recoverable"] is True
    assert cp["checkpoint_id"] == "cp_long_1"
    assert cp["history_total"] == 55
    assert cp["history_truncated"] is True
    assert len(cp["history"]) == 50
    assert cp["history"][0]["checkpoint_id"] == "cp_long_1"
    assert cp["history"][0]["is_selected_recoverable"] is True
    assert cp["history"][-1]["attempt"] == 55


def test_wp37_parse_session_slot_key_variants():
    assert parse_session_slot_key(resources.session_slot("p1", "prod", "mall_ref")) == {
        "scope": "project_env",
        "project_id": "p1",
        "environment": "prod",
        "scope_target_id": None,
        "ref": "mall_ref",
    }
    assert parse_session_slot_key(
        resources.session_slot("p1", "prod", "mall_ref", scope="deployment", deployment_id="dep_9")
    ) == {
        "scope": "deployment",
        "project_id": "p1",
        "environment": "prod",
        "scope_target_id": "dep_9",
        "ref": "mall_ref",
    }
    assert parse_session_slot_key(
        resources.session_slot("p1", "prod", "mall_ref", scope="job", job_id="job_9")
    ) == {
        "scope": "job",
        "project_id": "p1",
        "environment": "prod",
        "scope_target_id": "job_9",
        "ref": "mall_ref",
    }
    for bad in (
        "not-json",
        '["job","j1"]',
        '["session","p1"]',
        '["session","badscope","p1","prod","x","r"]',
        '["session","","prod","r"]',
    ):
        assert parse_session_slot_key(bad) is None


def test_wp37_shared_sessions_api_aggregation_isolation_and_rbac(tmp_path: Path):
    engine, _adm_tok, vw_tok, out_tok = _setup_d2_env(tmp_path)
    now = datetime.now(UTC).replace(tzinfo=None)

    with engine.begin() as conn:
        # 1. Pool A (mall_cookie, project_env): 持锁超 2 小时 + 活跃人工介入告警 + 近 7 天正式指标（及应被排除的 dry_run / 15 天前旧运行）
        _insert_run_and_exec(
            conn,
            run_id="run_mall_lock",
            project_id="proj_d2",
            env="prod",
            dep_id="dep_prod",
            rel_id="rel_d2",
            git_sha="1" * 40,
            job_id="job_mall_a",
            entry="resumable_script",
            created_at=now - timedelta(hours=2),
        )
        conn.execute(
            resource_claim.insert().values(
                resource_key=resources.session_slot("proj_d2", "prod", "mall_cookie"),
                crawl_run_id="run_mall_lock",
                generation=3,
                reason="session_exclusive",
            )
        )
        conn.execute(
            alert_state.insert().values(
                job_id="job_mall_a",
                environment="prod",
                conditions={
                    "session_manual_intervention_required": {
                        "schema_version": 2,
                        "generation": 5,
                        "active": True,
                        "starts_at": (now - timedelta(minutes=25)).isoformat() + "Z",
                        "resolved_at": None,
                        "payload": {
                            "crawl_run_id": "run_mall_lock",
                            "confirmed_facts": "控制态 failed · 退出 VERIFIED (退出码 1)",
                        },
                    }
                },
            )
        )
        # 2 条 7 天内正式运行 + 1 条 dry_run（必须排除） + 1 条 15 天前运行（必须排除）
        for rid, jid, ts, is_dry, status, acc, cmetrics in (
            ("run_mall_m1", "job_mall_a", now - timedelta(hours=1), False, "failed", "FAILED", {"session_manual_intervention": 1}),
            ("run_mall_m2", "job_mall_b", now - timedelta(days=2), False, "succeeded", "PASSED", {"session_refresh_failures": 2}),
            ("run_mall_dry", "job_mall_a", now - timedelta(minutes=10), True, "failed", "FAILED", {"session_refresh_failures": 9, "session_manual_intervention": 5}),
            ("run_mall_old", "job_mall_a", now - timedelta(days=15), False, "failed", "FAILED", {"session_refresh_failures": 7}),
        ):
            _insert_run_and_exec(
                conn,
                run_id=rid,
                project_id="proj_d2",
                env="prod",
                dep_id="dep_prod",
                rel_id="rel_d2",
                git_sha="1" * 40,
                job_id=jid,
                entry="resumable_script",
                created_at=ts,
                source="dry_run" if is_dry else "manual",
                control_status=status,
                exit_status="VERIFIED",
                acceptance_status=acc,
            )
            conn.execute(
                run_business_metrics.insert().values(
                    crawl_run_id=rid,
                    project_id="proj_d2",
                    environment="prod",
                    job_id=jid,
                    entry="resumable_script",
                    release_id="rel_d2",
                    git_sha="1" * 40,
                    spider_kind="PythonScript",
                    is_dry_run=is_dry,
                    control_status=status,
                    acceptance_status=acc,
                    started_at=ts,
                    custom_metrics=cmetrics,
                )
            )

        # 2. Pool B (partner_api, deployment, allow_concurrent=True): 1 条正常正式运行
        _insert_run_and_exec(
            conn,
            run_id="run_partner_ok",
            project_id="proj_d2",
            env="prod",
            dep_id="dep_prod",
            rel_id="rel_d2",
            git_sha="1" * 40,
            job_id="job_partner",
            entry="partner_sync",
            created_at=now - timedelta(hours=3),
            control_status="succeeded",
            exit_status="VERIFIED",
            acceptance_status="PASSED",
        )
        conn.execute(
            run_business_metrics.insert().values(
                crawl_run_id="run_partner_ok",
                project_id="proj_d2",
                environment="prod",
                job_id="job_partner",
                entry="partner_sync",
                release_id="rel_d2",
                git_sha="1" * 40,
                spider_kind="PythonScript",
                is_dry_run=False,
                control_status="succeeded",
                acceptance_status="PASSED",
                started_at=now - timedelta(hours=3),
                custom_metrics={},
            )
        )

        # 3. Pool C (legacy_orphan, job scope): 无现存作业绑定该 ref，但仍持有 session_slot 孤立锁
        _insert_run_and_exec(
            conn,
            run_id="run_orphan_lock",
            project_id="proj_d2",
            env="prod",
            dep_id="dep_prod",
            rel_id="rel_d2",
            git_sha="1" * 40,
            job_id="job_partner",
            entry="legacy_script",
            created_at=now - timedelta(minutes=15),
            extra_snapshot={
                "job_id": "job_deleted_legacy",
                "session_binding": {
                    "provider": "redis_vault",
                    "scope": "job",
                    "refresh_owner": "single_refresher",
                },
            },
        )
        conn.execute(
            resource_claim.insert().values(
                resource_key=resources.session_slot(
                    "proj_d2", "prod", "legacy_orphan", scope="job", job_id="job_deleted_legacy"
                ),
                crawl_run_id="run_orphan_lock",
                generation=1,
                reason="session_exclusive",
            )
        )

        # 4. 跨环境（staging）与跨项目（proj_other）锁，绝对不得泄漏进 proj_d2/prod
        _insert_run_and_exec(
            conn,
            run_id="run_stg_lock",
            project_id="proj_d2",
            env="staging",
            dep_id="dep_staging",
            rel_id="rel_d2",
            git_sha="1" * 40,
            job_id="job_staging",
            entry="resumable_script",
            created_at=now - timedelta(minutes=5),
        )
        conn.execute(
            resource_claim.insert().values(
                resource_key=resources.session_slot("proj_d2", "staging", "mall_cookie"),
                crawl_run_id="run_stg_lock",
                generation=1,
                reason="session_exclusive",
            )
        )
        _insert_run_and_exec(
            conn,
            run_id="run_other_lock",
            project_id="proj_other",
            env="prod",
            dep_id="dep_other",
            rel_id="rel_other",
            git_sha="2" * 40,
            job_id="job_other",
            entry="other_script",
            created_at=now - timedelta(minutes=5),
        )
        conn.execute(
            resource_claim.insert().values(
                resource_key=resources.session_slot("proj_other", "prod", "other_secret_pool"),
                crawl_run_id="run_other_lock",
                generation=1,
                reason="session_exclusive",
            )
        )

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        # Viewer 有权读取
        res = client.get(
            "/api/v1/projects/proj_d2/sessions?environment=prod",
            headers={"Authorization": f"Bearer {vw_tok}"},
        )
        res_out = client.get(
            "/api/v1/projects/proj_d2/sessions?environment=prod",
            headers={"Authorization": f"Bearer {out_tok}"},
        )
        res_bad = client.get(
            "/api/v1/projects/proj_d2/sessions?environment=prod&unknown=1",
            headers={"Authorization": f"Bearer {vw_tok}"},
        )

    assert res.status_code == 200, res.get_json()
    assert res.headers.get("Cache-Control") == "private, no-store"
    body = res.get_json()
    assert body["project_id"] == "proj_d2"
    assert body["environment"] == "prod"
    assert body["role"] == "viewer"
    assert body["summary"] == {
        "total_pools": 3,
        "manual_intervention_count": 1,
        "locked_exclusive_count": 2,
        "degraded_count": 1,
        "bound_jobs_count": 3,
    }

    # 按严重度排序：manual_intervention_required -> locked_exclusive -> healthy
    sessions = body["sessions"]
    assert [s["ref"] for s in sessions] == ["mall_cookie", "legacy_orphan", "partner_api"]
    assert [s["status"] for s in sessions] == ["manual_intervention_required", "locked_exclusive", "healthy"]

    mall = sessions[0]
    assert mall["scope"] == "project_env"
    assert mall["allow_concurrent"] is False
    assert {j["job_id"] for j in mall["bound_jobs"]} == {"job_mall_a", "job_mall_b"}
    assert mall["active_lock"]["crawl_run_id"] == "run_mall_lock"
    assert mall["active_lock"]["held_seconds"] >= 7100
    assert mall["manual_intervention_active"] is True
    assert len(mall["manual_alerts"]) == 1
    assert mall["manual_alerts"][0]["crawl_run_id"] == "run_mall_lock"
    # 7 天统计仅含 2 条正式运行，完全排除 dry_run 与 15 天前旧运行
    assert mall["recent_runs_7d"] == 2
    assert mall["manual_intervention_runs_7d"] == 1
    assert mall["refresh_failed_runs_7d"] == 1
    assert mall["latest_run"]["crawl_run_id"] == "run_mall_m1"
    # 同时触发人工介入指引（2 步）与长持锁指引（1 步）
    assert len(mall["disposal_guidance"]) == 3

    orphan = sessions[1]
    assert orphan["scope"] == "job"
    assert orphan["scope_target_id"] == "job_deleted_legacy"
    assert orphan["bound_jobs"] == []
    assert orphan["version_cas"] is False
    assert orphan["active_lock"]["crawl_run_id"] == "run_orphan_lock"

    partner = sessions[2]
    assert partner["scope"] == "deployment"
    assert partner["scope_target_id"] == "dep_prod"
    assert partner["allow_concurrent"] is True
    assert partner["active_lock"] is None
    assert partner["recent_runs_7d"] == 1
    assert partner["disposal_guidance"] == []

    # 确认无跨项目 / 跨环境数据泄漏，且无敏感凭据字段键名
    raw_text = json.dumps(body, ensure_ascii=False)
    assert "other_secret_pool" not in raw_text
    assert "run_stg_lock" not in raw_text
    assert "run_other_lock" not in raw_text
    for item in sessions:
        for forbidden_key in ("cookies", "token", "secret", "password", "storage_state_json", "raw_cookie"):
            assert forbidden_key not in item

    # 审计日志记录 session.read
    with engine.begin() as conn:
        actions = conn.scalars(
            sa.select(audit_log.c.action).where(
                audit_log.c.project_id == "proj_d2",
                audit_log.c.environment == "prod",
            )
        ).all()
    assert "session.read" in actions

    # 非成员 404，非法查询参数 400；校验端点名 <= 32 字符且 401/未知环境 404 不触发 audit_log 截断错误
    assert res_out.status_code == 404
    assert res_bad.status_code == 400

    with patch("strider_console.api.platform_engine", return_value=engine):
        app = create_app()
        sess_eps = [r.endpoint for r in app.url_map.iter_rules() if r.rule == "/api/v1/projects/<project_id>/sessions"]
        assert sess_eps == ["access.monitoring.sessions"]
        assert len(sess_eps[0]) <= 32
        client = app.test_client()
        assert client.get("/api/v1/projects/proj_d2/sessions?environment=prod").status_code == 401
        assert (
            client.get(
                "/api/v1/projects/proj_d2/sessions?environment=nonexistent_env",
                headers={"Authorization": f"Bearer {vw_tok}"},
            ).status_code
            == 404
        )
    with engine.connect() as conn:
        all_actions = conn.scalars(sa.select(audit_log.c.action)).all()
        assert all(len(a) <= 32 for a in all_actions), all_actions


def test_wp37_audit_regressions_db_aggregation_conflicts_and_orphan_alerts(tmp_path: Path):
    """P1 #2 + P2 #4 + P2 #5 回归：
    1. >200 条高频运行不截断且不挤占低频异常池（DB 侧 GROUP BY + ROW_NUMBER）；
    2. 跨部署配置冲突检测（allow_concurrent 冲突保守降为互斥 + config_conflict=True）；
    3. 孤立锁及 deployment 升级后旧部署持锁精确归属活跃人工介入告警与近 7 天指标。
    """
    engine, _adm_tok, vw_tok, _out_tok = _setup_d2_env(tmp_path)
    now = datetime.now(UTC).replace(tzinfo=None)

    with engine.begin() as conn:
        # 新增冲突部署 dep_prod_v2：mall_cookie 声明 allow_concurrent=True 与 dep_prod 冲突，partner_api 切到 dep_prod_v2
        conn.execute(
            deployment.insert().values(
                id="dep_prod_v2",
                project_id="proj_d2",
                release_id="rel_d2",
                environment="prod",
                pool="default",
                control_ref="ctrl-prod",
                namespace="proj_d2:prod:rel_d2:default:dep_prod_v2",
                config_revision="cfg-2",
                binding_revision="bind-2",
                bindings={},
                readiness={
                    "ready": True,
                    "backend": "docker",
                    "session_bindings": {
                        "mall_cookie": {
                            "provider": "redis_vault",
                            "scope": "project_env",
                            "allow_concurrent": True,
                            "refresh_owner": "single_refresher",
                            "version_cas": False,
                        },
                        "partner_api": {
                            "provider": "external_vault",
                            "scope": "deployment",
                            "allow_concurrent": False,
                            "refresh_owner": "single_refresher",
                        },
                    },
                },
            )
        )
        # job_mall_b 指向 dep_prod_v2（与 job_mall_a@dep_prod 共享 mall_cookie 但并发策略冲突）
        conn.execute(
            job.update().where(job.c.id == "job_mall_b").values(deployment_id="dep_prod_v2")
        )
        # job_partner 升级到 dep_prod_v2，而旧部署 dep_prod 仍有持锁运行并触发人工介入告警
        conn.execute(
            job.update().where(job.c.id == "job_partner").values(deployment_id="dep_prod_v2")
        )
        _insert_run_and_exec(
            conn,
            run_id="run_partner_old_dep_lock",
            project_id="proj_d2",
            env="prod",
            dep_id="dep_prod",
            rel_id="rel_d2",
            git_sha="1" * 40,
            job_id="job_partner",
            entry="partner_sync",
            created_at=now - timedelta(minutes=20),
            extra_snapshot={"session_binding": {"provider": "external_vault", "scope": "deployment"}},
        )
        conn.execute(
            resource_claim.insert().values(
                resource_key=resources.session_slot(
                    "proj_d2", "prod", "partner_api", scope="deployment", deployment_id="dep_prod"
                ),
                crawl_run_id="run_partner_old_dep_lock",
                generation=1,
                reason="session_exclusive",
            )
        )
        conn.execute(
            alert_state.insert().values(
                job_id="job_partner",
                environment="prod",
                conditions={
                    "session_manual_intervention_required": {
                        "schema_version": 2,
                        "generation": 1,
                        "active": True,
                        "starts_at": (now - timedelta(minutes=18)).isoformat() + "Z",
                        "resolved_at": None,
                        "payload": {
                            "project_id": "proj_d2",
                            "crawl_run_id": "run_partner_old_dep_lock",
                            "confirmed_facts": "旧部署持锁触发人工验证",
                        },
                    }
                },
            )
        )

        # 构造 215 条高频正常记录压在 job_mall_a 上（远超原 200 行上限），再写入 1 条更早的低频异常记录到 job_partner
        t_low = now - timedelta(days=3)
        _insert_run_and_exec(
            conn,
            run_id="run_low_degraded",
            project_id="proj_d2",
            env="prod",
            dep_id="dep_prod_v2",
            rel_id="rel_d2",
            git_sha="1" * 40,
            job_id="job_partner",
            entry="partner_sync",
            created_at=t_low,
            control_status="failed",
            exit_status="VERIFIED",
            acceptance_status="FAILED",
        )
        conn.execute(
            run_business_metrics.insert().values(
                crawl_run_id="run_low_degraded",
                project_id="proj_d2",
                environment="prod",
                job_id="job_partner",
                entry="partner_sync",
                release_id="rel_d2",
                git_sha="1" * 40,
                spider_kind="PythonScript",
                is_dry_run=False,
                control_status="failed",
                acceptance_status="FAILED",
                started_at=t_low,
                custom_metrics={"session_refresh_failures": 3},
            )
        )

        trig_rows = []
        run_rows = []
        rbm_rows = []
        for idx in range(215):
            ts = now - timedelta(minutes=220 - idx)
            rid = f"run_hi_{idx:03d}"
            tid = f"trig_hi_{idx:03d}"
            trig_rows.append(
                {
                    "id": tid,
                    "job_id": "job_mall_a",
                    "trigger_key": f"tk_hi_{idx:03d}",
                    "source": "schedule",
                    "caller": "scheduler",
                    "request_digest": "d" * 64,
                    "decision": "ACCEPTED",
                    "response": {"crawl_run_id": rid},
                    "created_at": ts,
                }
            )
            run_rows.append(
                {
                    "id": rid,
                    "trigger_id": tid,
                    "runtime_run_id": f"rt_hi_{idx:03d}",
                    "snapshot": {
                        "project_id": "proj_d2",
                        "job_id": "job_mall_a",
                        "entry": "resumable_script",
                        "deployment": {"id": "dep_prod", "environment": "prod"},
                    },
                    "acceptance_status": "PASSED",
                    "created_at": ts,
                }
            )
            rbm_rows.append(
                {
                    "crawl_run_id": rid,
                    "project_id": "proj_d2",
                    "environment": "prod",
                    "job_id": "job_mall_a",
                    "entry": "resumable_script",
                    "release_id": "rel_d2",
                    "git_sha": "1" * 40,
                    "spider_kind": "PythonScript",
                    "is_dry_run": False,
                    "control_status": "succeeded",
                    "acceptance_status": "PASSED",
                    "started_at": ts,
                    "custom_metrics": {},
                }
            )
        conn.execute(trigger_record.insert().values(trig_rows))
        conn.execute(crawl_run.insert().values(run_rows))
        conn.execute(run_business_metrics.insert().values(rbm_rows))

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        res = client.get(
            "/api/v1/projects/proj_d2/sessions?environment=prod",
            headers={"Authorization": f"Bearer {vw_tok}"},
        )
    assert res.status_code == 200, res.get_json()
    by_key = {(s["ref"], s["scope"], s["scope_target_id"]): s for s in res.get_json()["sessions"]}

    # 1. 高频池无 200 行截断，且正确检测出跨部署冲突（allow_concurrent 保守为 False）
    mall = by_key[("mall_cookie", "project_env", None)]
    assert mall["recent_runs_7d"] == 215
    assert mall["latest_run"]["crawl_run_id"] == "run_hi_214"
    assert mall["config_conflict"] is True
    assert mall["allow_concurrent"] is False
    assert mall["version_cas"] is False
    assert any("配置不一致" in g for g in mall["disposal_guidance"])

    # 2. 低频异常池未被 215 条高频池挤出，准确报告 degraded 与 latest_run
    partner_v2 = by_key[("partner_api", "deployment", "dep_prod_v2")]
    assert partner_v2["status"] == "degraded"
    assert partner_v2["recent_runs_7d"] == 1
    assert partner_v2["refresh_failed_runs_7d"] == 1
    assert partner_v2["latest_run"]["crawl_run_id"] == "run_low_degraded"
    assert partner_v2["manual_intervention_active"] is False

    # 3. 升级前的 dep_prod 孤立持锁池精确承接了 run_partner_old_dep_lock 的活跃人工介入告警
    partner_v1 = by_key[("partner_api", "deployment", "dep_prod")]
    assert partner_v1["status"] == "manual_intervention_required"
    assert partner_v1["manual_intervention_active"] is True
    assert partner_v1["manual_alerts"][0]["crawl_run_id"] == "run_partner_old_dep_lock"
    assert partner_v1["version_cas"] is False


def test_wp38_jobs_recent_dry_runs_history_and_comparison(tmp_path: Path):
    engine, _adm_tok, vw_tok, _out_tok = _setup_d2_env(tmp_path)
    now = datetime.now(UTC).replace(tzinfo=None)

    with engine.begin() as conn:
        # 写入 6 次 dry_run 和 2 次 formal（manual / schedule）运行
        for i in range(6):
            ts = now - timedelta(minutes=60 - i * 5)
            rid = f"run_dry_{i}"
            _insert_run_and_exec(
                conn,
                run_id=rid,
                project_id="proj_d2",
                env="prod",
                dep_id="dep_prod",
                rel_id="rel_d2",
                git_sha="1" * 40,
                job_id="job_mall_a",
                entry="resumable_script",
                created_at=ts,
                source="dry_run",
                control_status="succeeded" if i % 2 == 0 else "failed",
                exit_status="VERIFIED",
                exit_code=0 if i % 2 == 0 else 1,
                acceptance_status="PASSED" if i % 2 == 0 else "FAILED",
                parameters={"region": "south" if i == 5 else "east", "limit": 5 + i},
                extra_snapshot={
                    "dry_run": True,
                    "dry_run_options": {"timeout_seconds": 60 + i * 10},
                },
            )
            conn.execute(
                run_business_metrics.insert().values(
                    crawl_run_id=rid,
                    project_id="proj_d2",
                    environment="prod",
                    job_id="job_mall_a",
                    entry="resumable_script",
                    release_id="rel_d2",
                    git_sha="1" * 40,
                    spider_kind="PythonScript",
                    is_dry_run=True,
                    control_status="succeeded" if i % 2 == 0 else "failed",
                    acceptance_status="PASSED" if i % 2 == 0 else "FAILED",
                    started_at=ts,
                    duration_seconds=12.5 + i,
                    script_processed=10 + i,
                    script_written=10 + i,
                    script_errors=0 if i % 2 == 0 else 2,
                    current_stage="export" if i % 2 == 0 else "parse",
                )
            )

        # 补一条基于 dry_run 快照的衍生独立重跑（source='rerun' 且 snapshot.dry_run=True），应与 last_dry_run 口径一致被纳入
        ts_rerun = now - timedelta(minutes=2)
        _insert_run_and_exec(
            conn,
            run_id="run_dry_rerun",
            project_id="proj_d2",
            env="prod",
            dep_id="dep_prod",
            rel_id="rel_d2",
            git_sha="1" * 40,
            job_id="job_mall_a",
            entry="resumable_script",
            created_at=ts_rerun,
            source="rerun",
            control_status="succeeded",
            exit_status="VERIFIED",
            exit_code=0,
            acceptance_status="PASSED",
            parameters={"region": "west", "limit": 12},
            extra_snapshot={
                "dry_run": True,
                "dry_run_options": {"timeout_seconds": 90},
            },
        )
        conn.execute(
            run_business_metrics.insert().values(
                crawl_run_id="run_dry_rerun",
                project_id="proj_d2",
                environment="prod",
                job_id="job_mall_a",
                entry="resumable_script",
                release_id="rel_d2",
                git_sha="1" * 40,
                spider_kind="PythonScript",
                is_dry_run=True,
                control_status="succeeded",
                acceptance_status="PASSED",
                started_at=ts_rerun,
                duration_seconds=9.5,
                script_processed=12,
                script_written=12,
                script_errors=0,
                current_stage="export",
            )
        )

        # 正式运行不得混入 recent_dry_runs
        for src in ("manual", "schedule"):
            _insert_run_and_exec(
                conn,
                run_id=f"run_formal_{src}",
                project_id="proj_d2",
                env="prod",
                dep_id="dep_prod",
                rel_id="rel_d2",
                git_sha="1" * 40,
                job_id="job_mall_a",
                entry="resumable_script",
                created_at=now - timedelta(minutes=1),
                source=src,
                control_status="succeeded",
                exit_status="VERIFIED",
                exit_code=0,
                acceptance_status="PASSED",
                parameters={"region": "east", "limit": 50},
            )

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        res = client.get(
            "/api/v1/projects/proj_d2/jobs?environment=prod&job_id=job_mall_a",
            headers={"Authorization": f"Bearer {vw_tok}"},
        )
        res_empty = client.get(
            "/api/v1/projects/proj_d2/jobs?environment=prod&job_id=job_partner",
            headers={"Authorization": f"Bearer {vw_tok}"},
        )

    assert res.status_code == 200, res.get_json()
    body = res.get_json()
    dry_runs = body["recent_dry_runs"]
    # 最多返回 5 条且按新到旧排序（含衍生干跑 run_dry_rerun -> run_dry_5..2），排除较旧与正式运行
    assert [d["crawl_run_id"] for d in dry_runs] == ["run_dry_rerun", "run_dry_5", "run_dry_4", "run_dry_3", "run_dry_2"]

    newest = dry_runs[0]
    assert newest["parameters"] == {"region": "west", "limit": 12}
    assert newest["dry_run_options"] == {"timeout_seconds": 90}
    assert newest["duration_seconds"] == 9.5
    assert newest["script_processed"] == 12
    assert newest["script_written"] == 12
    assert newest["script_errors"] == 0
    assert newest["current_stage"] == "export"
    assert newest["exit_code"] == 0
    assert newest["control_status"] == "succeeded"

    second = dry_runs[1]
    assert second["parameters"] == {"region": "south", "limit": 10}
    assert second["dry_run_options"] == {"timeout_seconds": 110}
    assert second["duration_seconds"] == 17.5
    assert second["script_processed"] == 15
    assert second["script_written"] == 15
    assert second["script_errors"] == 2
    assert second["current_stage"] == "parse"
    assert second["exit_code"] == 1
    assert second["control_status"] == "failed"

    # 切换到无试运行的作业返回空列表
    assert res_empty.status_code == 200
    assert res_empty.get_json()["recent_dry_runs"] == []

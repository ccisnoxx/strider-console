"""Playwright 浏览器 E2E 专用临时后端服务：
以真实 Flask `create_app()` + 临时 SQLite 平台库 + 已构建的 `frontend/dist` 静态产物启动服务，
预置方向二（检查点时间线、共享会话池告警/独占锁、Schema 漂移试运行历史）真实数据。
"""

from __future__ import annotations

import os
import signal
import sys
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa
from werkzeug.serving import make_server

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "backend" / "src"))
sys.path.insert(0, str(REPO_ROOT / "backend"))

from strider_console.api import create_app  # noqa: E402
from strider_console.db import PLATFORM_SCHEMA_REVISION  # noqa: E402
from strider_console.manifest import parse_manifest  # noqa: E402
from strider_console.models import (  # noqa: E402
    alert_state,
    audit_log,
    crawl_run,
    deployment,
    deployment_default,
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
from strider_console.services import access, resources  # noqa: E402
from strider_console.services.settlement import expected_script_contract  # noqa: E402
from strider_console.services.run_directives import (  # noqa: E402
    canonical_json_bytes,
    canonical_json_sha256,
)
from tests._sqlite_compat import make_sqlite_engine  # noqa: E402

MANIFEST_E2E = """apiVersion: strider.console/v1
project: proj_e2e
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
        limit:
          type: integer
          minimum: 1
          maximum: 500
          default: 50
        dry_flag:
          type: boolean
          default: false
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


def _seed_db(db_path: Path):
    parsed_manifest = parse_manifest(MANIFEST_E2E, framework_version="1.0.0a2+st402.1")
    e2e_contracts = {
        name: expected_script_contract(entry)
        for name, entry in parsed_manifest.entries.items()
    }
    engine = make_sqlite_engine(db_path)
    now = datetime.now(UTC).replace(tzinfo=None)

    with engine.begin() as conn:
        # 写入当前平台迁移版本，使真实 /healthz 端点返回 200 ok
        conn.execute(sa.text("CREATE TABLE IF NOT EXISTS alembic_version (version_num VARCHAR(32) NOT NULL PRIMARY KEY)"))
        conn.execute(sa.text("DELETE FROM alembic_version"))
        conn.execute(
            sa.text("INSERT INTO alembic_version (version_num) VALUES (:revision)"),
            {"revision": PLATFORM_SCHEMA_REVISION},
        )

        conn.execute(project.insert().values(id="proj_e2e", repository="https://example.com/proj_e2e.git"))
        conn.execute(
            release.insert().values(
                id="rel_e2e_1",
                project_id="proj_e2e",
                git_sha="1" * 40,
                image_digest="sha256:" + "a" * 64,
                lock_digest="sha256:" + "b" * 64,
                manifest=MANIFEST_E2E,
                registry={
                    "resumable_script": "e2e_pkg._entries:build_resumable",
                    "partner_sync": "e2e_pkg._entries:build_partner",
                },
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
                "version_cas": False,
            },
        }
        conn.execute(
            release.insert().values(
                id="rel_e2e_prev",
                project_id="proj_e2e",
                git_sha="0" * 40,
                image_digest="sha256:" + "0" * 64,
                lock_digest="sha256:" + "0" * 64,
                manifest=MANIFEST_E2E,
                registry={
                    "resumable_script": "e2e_pkg._entries:build_resumable",
                    "partner_sync": "e2e_pkg._entries:build_partner",
                },
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True, "git_ref": "refs/tags/v0.9"},
                created_at=now - timedelta(hours=4),
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_e2e_prev",
                project_id="proj_e2e",
                release_id="rel_e2e_prev",
                environment="prod",
                pool="default",
                control_ref="ctrl-e2e-prev",
                namespace="proj_e2e:prod:rel_e2e_prev:default:dep_e2e_prev",
                config_revision="cfg-0",
                binding_revision="bind-0",
                bindings={},
                readiness={
                    "ready": True,
                    "strict": True,
                    "backend": "docker",
                    "identity": "e2e-prev-id",
                    "resources": {},
                    "entries": {"resumable_script": "PythonScript", "partner_sync": "PythonScript"},
                    "entry_contracts": e2e_contracts,
                    "session_bindings": session_bindings,
                },
                created_at=now - timedelta(hours=3),
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_e2e_prod",
                project_id="proj_e2e",
                release_id="rel_e2e_1",
                environment="prod",
                pool="default",
                control_ref="ctrl-e2e",
                namespace="proj_e2e:prod:rel_e2e_1:default:dep_e2e_prod",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={},
                readiness={
                    "ready": True,
                    "strict": True,
                    "backend": "docker",
                    "identity": "e2e-prod-id",
                    "resources": {},
                    "entries": {"resumable_script": "PythonScript", "partner_sync": "PythonScript"},
                    "entry_contracts": e2e_contracts,
                    "session_bindings": session_bindings,
                },
                created_at=now - timedelta(hours=1),
            )
        )
        conn.execute(
            deployment_default.insert().values(
                project_id="proj_e2e",
                environment="prod",
                deployment_id="dep_e2e_prod",
                revision=1,
            )
        )
        # 故意先创建 job_partner 再创建 job_mall_a，验证深链定位到非首条作业
        conn.execute(
            job.insert().values(
                id="job_partner",
                project_id="proj_e2e",
                deployment_id="dep_e2e_prod",
                revision=1,
                entry="partner_sync",
                display_name="合作方接口同步",
                parameters={"limit": 20},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="none",
                created_at=now - timedelta(minutes=2),
            )
        )
        conn.execute(
            job.insert().values(
                id="job_mall_a",
                project_id="proj_e2e",
                deployment_id="dep_e2e_prod",
                revision=1,
                entry="resumable_script",
                display_name="华东商品同步",
                parameters={"limit": 50, "dry_flag": False},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="file_cursor",
                created_at=now - timedelta(minutes=10),
            )
        )

        # 账号：e2e_op (operator)
        access.create_account(conn, "e2e_adm", "E2eAdminPass_123456!", [("proj_e2e", "prod")])
        op_id = access.create_account(conn, "e2e_op", "E2eOperPass_123456!")
        adm_tok = access.login(conn, "e2e_adm", "E2eAdminPass_123456!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "proj_e2e", "prod", op_id, "operator")
        conn.execute(
            audit_log.insert().values(
                action="deployment.activate",
                account_id=op_id,
                role="operator",
                project_id="proj_e2e",
                environment="prod",
                object_id="dep_e2e_prev",
                decision="ALLOW",
                reason="role_permits",
                result="activated",
                created_at=now - timedelta(hours=2),
            )
        )

        # 1. 多尝试检查点失败运行 run_cp_e2e_1（Attempt #1 COMMITTED 锚点 + Attempt #2 MISSING）
        cp_payload = {"page": 42, "last_sku": "SKU-42", "raw_secret_value": "DO_NOT_LEAK_E2E"}
        cp_sha = canonical_json_sha256(cp_payload)
        cp_bytes = len(canonical_json_bytes(cp_payload))
        t_cp = now - timedelta(minutes=40)
        conn.execute(
            trigger_record.insert().values(
                id="trig_cp_e2e",
                job_id="job_mall_a",
                trigger_key="tk_cp_e2e",
                source="manual",
                caller="e2e_op",
                request_digest="d" * 64,
                decision="ACCEPTED",
                response={"crawl_run_id": "run_cp_e2e_1"},
                created_at=t_cp,
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id="run_cp_e2e_1",
                trigger_id="trig_cp_e2e",
                runtime_run_id="rt_cp_e2e_1",
                acceptance_status="FAILED",
                created_at=t_cp,
                snapshot={
                    "project_id": "proj_e2e",
                    "job_id": "job_mall_a",
                    "job_revision": 1,
                    "entry": "resumable_script",
                    "spider_kind": "PythonScript",
                    "runner_type": "python_script",
                    "runtime_stack": "python",
                    "settlement_adapter": "script.process_exit",
                    "recovery_mode": "file_cursor",
                    "capabilities": {"checkpoint_mode": "file_cursor", "checkpoint_max_bytes": 65536},
                    "parameters": {"limit": 50, "dry_flag": False},
                    "acceptance_rules": {},
                    "resource_keys": [],
                    "trigger_id": "trig_cp_e2e",
                    "crawl_run_id": "run_cp_e2e_1",
                    "runtime_run_id": "rt_cp_e2e_1",
                    "execution_id": "exec_cp_e2e_2",
                    "control_run_id": "ctrl_cp_e2e_2",
                    "release": {
                        "id": "rel_e2e_1",
                        "git_sha": "1" * 40,
                        "framework_version": "1.0.0a2+st402.1",
                        "image_digest": "sha256:" + "a" * 64,
                    },
                    "deployment": {
                        "id": "dep_e2e_prod",
                        "environment": "prod",
                        "backend": "local",
                        "local_operations": ["recovery", "rerun"],
                        "config_revision": "cfg-1",
                        "binding_revision": "bind-1",
                    },
                },
            )
        )
        conn.execute(
            execution.insert().values(
                [
                    {
                        "id": "exec_cp_e2e_1",
                        "crawl_run_id": "run_cp_e2e_1",
                        "control_run_id": "ctrl_cp_e2e_1",
                        "role": "worker",
                        "slot": 0,
                        "attempt": 1,
                        "owner_epoch": 1,
                        "control_ref": "ctrl-e2e",
                        "namespace": "proj_e2e:prod:rel_e2e_1:default:dep_e2e_prod",
                        "desired_state": "RUN",
                        "control_status": "failed",
                        "exit_status": "VERIFIED",
                        "exit_code": 1,
                        "evidence_status": "CONFIRMED",
                        "superseded": True,
                        "recovery": None,
                        "created_at": t_cp,
                    },
                    {
                        "id": "exec_cp_e2e_2",
                        "crawl_run_id": "run_cp_e2e_1",
                        "control_run_id": "ctrl_cp_e2e_2",
                        "role": "worker",
                        "slot": 0,
                        "attempt": 2,
                        "owner_epoch": 2,
                        "control_ref": "ctrl-e2e",
                        "namespace": "proj_e2e:prod:rel_e2e_1:default:dep_e2e_prod",
                        "desired_state": "RUN",
                        "control_status": "failed",
                        "exit_status": "VERIFIED",
                        "exit_code": 1,
                        "evidence_status": "CONFIRMED",
                        "superseded": False,
                        "recovery": {"mode": "file_cursor", "checkpoint_id": "cp_e2e_1"},
                        "created_at": t_cp + timedelta(minutes=5),
                    },
                ]
            )
        )
        conn.execute(
            dispatch_outbox.insert().values(
                [
                    {
                        "id": "out_cp_e2e_1",
                        "execution_id": "exec_cp_e2e_1",
                        "action": "START",
                        "request_digest": "d" * 64,
                        "phase": "CONFIRMED",
                        "created_at": t_cp,
                    },
                    {
                        "id": "out_cp_e2e_2",
                        "execution_id": "exec_cp_e2e_2",
                        "action": "START",
                        "request_digest": "d" * 64,
                        "phase": "CONFIRMED",
                        "created_at": t_cp + timedelta(minutes=5),
                    },
                ]
            )
        )
        conn.execute(
            run_checkpoint.insert().values(
                [
                    {
                        "id": "cp_e2e_1",
                        "crawl_run_id": "run_cp_e2e_1",
                        "execution_id": "exec_cp_e2e_1",
                        "attempt": 1,
                        "owner_epoch": 1,
                        "mode": "file_cursor",
                        "state": "COMMITTED",
                        "payload_json": cp_payload,
                        "payload_sha256": cp_sha,
                        "payload_bytes": cp_bytes,
                        "cursor_summary": {
                            "key_count": 2,
                            "keys": ["last_sku", "page"],
                            "preview": {"page": 42, "last_sku": "SKU-42"},
                        },
                        "error_code": None,
                        "verified_at": t_cp + timedelta(minutes=1),
                        "created_at": t_cp + timedelta(minutes=1),
                    },
                    {
                        "id": "cp_e2e_2",
                        "crawl_run_id": "run_cp_e2e_1",
                        "execution_id": "exec_cp_e2e_2",
                        "attempt": 2,
                        "owner_epoch": 2,
                        "mode": "file_cursor",
                        "state": "MISSING",
                        "payload_json": None,
                        "payload_sha256": None,
                        "payload_bytes": None,
                        "cursor_summary": None,
                        "error_code": "checkpoint_missing",
                        "verified_at": t_cp + timedelta(minutes=6),
                        "created_at": t_cp + timedelta(minutes=6),
                    },
                ]
            )
        )

        # 2. 共享会话池独占锁与活跃人工介入告警
        conn.execute(
            resource_claim.insert().values(
                resource_key=resources.session_slot("proj_e2e", "prod", "mall_cookie"),
                crawl_run_id="run_cp_e2e_1",
                generation=2,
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
                        "generation": 2,
                        "active": True,
                        "starts_at": (now - timedelta(minutes=15)).isoformat() + "Z",
                        "resolved_at": None,
                        "payload": {
                            "project_id": "proj_e2e",
                            "crawl_run_id": "run_cp_e2e_1",
                            "confirmed_facts": "控制态 failed · 触发人工验证闸门",
                        },
                    }
                },
            )
        )
        conn.execute(
            run_business_metrics.insert().values(
                crawl_run_id="run_cp_e2e_1",
                project_id="proj_e2e",
                environment="prod",
                job_id="job_mall_a",
                entry="resumable_script",
                release_id="rel_e2e_1",
                git_sha="1" * 40,
                spider_kind="PythonScript",
                is_dry_run=False,
                control_status="failed",
                acceptance_status="FAILED",
                started_at=t_cp,
                custom_metrics={"session_manual_intervention": 1},
            )
        )

        # 3. 近期样本试运行（含 Schema 漂移字符串 "false" 用于端到端核验防布尔反转）
        t_dry = now - timedelta(minutes=8)
        conn.execute(
            trigger_record.insert().values(
                id="trig_dry_e2e_1",
                job_id="job_mall_a",
                trigger_key="tk_dry_e2e_1",
                source="dry_run",
                caller="e2e_op",
                request_digest="e" * 64,
                decision="ACCEPTED",
                response={"crawl_run_id": "run_dry_e2e_1"},
                created_at=t_dry,
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id="run_dry_e2e_1",
                trigger_id="trig_dry_e2e_1",
                runtime_run_id="rt_dry_e2e_1",
                acceptance_status="PASSED",
                created_at=t_dry,
                snapshot={
                    "project_id": "proj_e2e",
                    "job_id": "job_mall_a",
                    "job_revision": 1,
                    "entry": "resumable_script",
                    "spider_kind": "PythonScript",
                    "runner_type": "python_script",
                    "runtime_stack": "python",
                    "settlement_adapter": "script.process_exit",
                    "recovery_mode": "file_cursor",
                    "dry_run": True,
                    "parameters": {"limit": 12, "dry_flag": "false"},
                    "dry_run_options": {"timeout_seconds": 90},
                    "acceptance_rules": {},
                    "resource_keys": [],
                    "trigger_id": "trig_dry_e2e_1",
                    "crawl_run_id": "run_dry_e2e_1",
                    "runtime_run_id": "rt_dry_e2e_1",
                    "execution_id": "exec_dry_e2e_1",
                    "control_run_id": "ctrl_dry_e2e_1",
                    "release": {
                        "id": "rel_e2e_1",
                        "git_sha": "1" * 40,
                        "framework_version": "1.0.0a2+st402.1",
                        "image_digest": "sha256:" + "a" * 64,
                    },
                    "deployment": {
                        "id": "dep_e2e_prod",
                        "environment": "prod",
                        "backend": "local",
                        "local_operations": ["recovery", "rerun"],
                        "config_revision": "cfg-1",
                        "binding_revision": "bind-1",
                    },
                },
            )
        )
        conn.execute(
            execution.insert().values(
                id="exec_dry_e2e_1",
                crawl_run_id="run_dry_e2e_1",
                control_run_id="ctrl_dry_e2e_1",
                role="worker",
                slot=0,
                attempt=1,
                owner_epoch=1,
                control_ref="ctrl-e2e",
                namespace="proj_e2e:prod:rel_e2e_1:default:dep_e2e_prod",
                desired_state="RUN",
                control_status="succeeded",
                exit_status="VERIFIED",
                exit_code=0,
                evidence_status="CONFIRMED",
                superseded=False,
                created_at=t_dry,
            )
        )
        conn.execute(
            dispatch_outbox.insert().values(
                id="out_dry_e2e_1",
                execution_id="exec_dry_e2e_1",
                action="START",
                request_digest="e" * 64,
                phase="CONFIRMED",
                created_at=t_dry,
            )
        )
        conn.execute(
            run_business_metrics.insert().values(
                crawl_run_id="run_dry_e2e_1",
                project_id="proj_e2e",
                environment="prod",
                job_id="job_mall_a",
                entry="resumable_script",
                release_id="rel_e2e_1",
                git_sha="1" * 40,
                spider_kind="PythonScript",
                is_dry_run=True,
                control_status="succeeded",
                acceptance_status="PASSED",
                started_at=t_dry,
                duration_seconds=14.0,
                script_processed=12,
                script_written=12,
                script_errors=0,
                current_stage="export",
            )
        )
    return engine


def main() -> int:
    port = int(os.environ.get("PLAYWRIGHT_E2E_PORT", "28765"))
    ui_root = REPO_ROOT / "frontend" / "dist"
    if not (ui_root / "index.html").is_file():
        print(f"Missing built frontend dist at {ui_root}", file=sys.stderr)
        return 2

    os.environ["CONSOLE_UI_ROOT"] = str(ui_root)
    with tempfile.TemporaryDirectory(prefix="strider_e2e_") as tmp_dir:
        engine = _seed_db(Path(tmp_dir) / "e2e.db")
        with (
            patch("strider_console.api.platform_engine", return_value=engine),
            patch(
                "strider_console.services.publications.heartbeat",
                return_value={"observed_at": int(datetime.now(UTC).timestamp()), "capacity": 4},
            ),
        ):
            app = create_app()
            server = make_server("127.0.0.1", port, app, threaded=True)

            def _stop(_sig, _frame):
                server.shutdown()

            signal.signal(signal.SIGTERM, _stop)
            signal.signal(signal.SIGINT, _stop)
            print(f"Strider Console E2E server listening on http://127.0.0.1:{port}", flush=True)
            server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

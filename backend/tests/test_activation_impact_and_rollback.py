"""WP45 激活影响预检与受控回滚回归测试（零 DDL）：
1. GET /api/v1/deployments/<id>/impact 端点名 <= 32 字符、Cache-Control: private, no-store、防枚举与 RBAC。
2. 预检与 _activate 单一真相源一致性：兼容作业参数/会话差异、不兼容作业（缺入口/参数/恢复/资源规格/结算）拦截一致。
3. 共享存储跨协议冷切换冲突检测且绝不泄露跨项目/跨环境部署 ID。
4. projects.view 受控回滚候选（优先最近曾激活且就绪部署，降级最新就绪，全离线时显式标注未就绪）与 CAS 回滚执行。
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.models import (
    audit_log,
    crawl_run,
    dispatch_outbox,
    resource_claim,
    deployment,
    deployment_default,
    job,
    project,
    release,
)
from strider_console.services import access
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_V1 = f"""apiVersion: strider.console/v1
project: proj_rel
framework:
  name: strider
  version: "{CURRENT_STRIDER_VERSION}"
entries:
  - name: script_sync
    kind: PythonScript
    script:
      path: scripts/sync.py
      arg_mode: cli_flags
      log_mode: redacted_lines
      timeout_seconds: 600
      grace_period_seconds: 5
    execution:
      mode: oneshot
      replicas: 1
    runtime:
      stack: python
    capabilities:
      data_sources: [json_api]
      transport: http
      request_processor: none
      session:
        mode: shared_ref
        ref: mall_cookie_v1
        restore_strategy: cookies_only
      telemetry:
        mode: sdk
      checkpoint:
        mode: file_cursor
        max_bytes: 65536
        format: json
    settlement:
      adapter: script.process_exit
      version: "1"
    connections: []
    parameters:
      type: object
      additionalProperties: false
      properties:
        region:
          type: enum
          values: [east, west]
          default: east
        limit:
          type: integer
          minimum: 1
          maximum: 100
          default: 20
  - name: legacy_script
    kind: PythonScript
    script:
      path: scripts/legacy.py
      arg_mode: cli_flags
      log_mode: redacted_lines
      timeout_seconds: 300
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
    parameters:
      type: object
      additionalProperties: false
      properties: {{}}
"""

MANIFEST_V2_COMPAT = f"""apiVersion: strider.console/v1
project: proj_rel
framework:
  name: strider
  version: "{CURRENT_STRIDER_VERSION}"
entries:
  - name: script_sync
    kind: PythonScript
    script:
      path: scripts/sync.py
      arg_mode: cli_flags
      log_mode: redacted_lines
      timeout_seconds: 600
      grace_period_seconds: 5
    execution:
      mode: oneshot
      replicas: 1
    runtime:
      stack: python-node
    capabilities:
      data_sources: [json_api]
      transport: http
      request_processor: javascript
      session:
        mode: shared_ref
        ref: mall_cookie_v1
        restore_strategy: storage_state
      telemetry:
        mode: sdk
      checkpoint:
        mode: file_cursor
        max_bytes: 65536
        format: json
    settlement:
      adapter: script.process_exit
      version: "1"
    connections: []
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
        dry_hint:
          type: boolean
          default: false
  - name: legacy_script
    kind: PythonScript
    script:
      path: scripts/legacy.py
      arg_mode: cli_flags
      log_mode: redacted_lines
      timeout_seconds: 300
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
    parameters:
      type: object
      additionalProperties: false
      properties: {{}}
"""

# 故意移除 legacy_script、收紧 limit 上限、升级到 python-browser 且移除 file_cursor 恢复能力
MANIFEST_V3_BREAKING = f"""apiVersion: strider.console/v1
project: proj_rel
framework:
  name: strider
  version: "{CURRENT_STRIDER_VERSION}"
entries:
  - name: script_sync
    kind: PythonScript
    script:
      path: scripts/sync.py
      arg_mode: cli_flags
      log_mode: redacted_lines
      timeout_seconds: 600
      grace_period_seconds: 5
    execution:
      mode: oneshot
      replicas: 1
    runtime:
      stack: python-browser
    settlement:
      adapter: script.process_exit
      version: "1"
    connections: []
    parameters:
      type: object
      additionalProperties: false
      properties:
        region:
          type: enum
          values: [east]
          default: east
        limit:
          type: integer
          minimum: 1
          maximum: 10
          default: 5
"""


def _script_contract(
    path: str,
    stack: str,
    *,
    session_ref: str | None = None,
    checkpoint: bool = False,
):
    contract = {
        "runner": "python_script",
        "runtime_stack": stack,
        "script": {
            "workdir": ".",
            "path": path,
            "arg_mode": "cli_flags",
            "log_mode": "redacted_lines",
            "timeout_seconds": 600 if "sync" in path else 300,
            "grace_period_seconds": 5,
        },
        "settlement_adapter": "script.process_exit",
    }
    if session_ref:
        contract["session_ref"] = session_ref
    if checkpoint:
        contract["checkpoint_mode"] = "file_cursor"
        contract["checkpoint_max_bytes"] = 65536
    return contract


def _setup_impact_env(tmp_path: Path):
    engine = make_sqlite_engine(tmp_path / "impact.db")
    t0 = datetime.now(UTC).replace(tzinfo=None) - timedelta(hours=3)
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="proj_rel", repository="repo_rel"))
        conn.execute(project.insert().values(id="proj_secret", repository="repo_secret"))

        for rel_id, sha, manifest_text, fw in (
            ("rel_v1", "1" * 40, MANIFEST_V1, CURRENT_STRIDER_VERSION),
            ("rel_v2", "2" * 40, MANIFEST_V2_COMPAT, CURRENT_STRIDER_VERSION),
            ("rel_v3_break", "3" * 40, MANIFEST_V3_BREAKING, CURRENT_STRIDER_VERSION),
            ("rel_v4_proto", "4" * 40, MANIFEST_V1.replace(CURRENT_STRIDER_VERSION, "2.0.0"), "2.0.0"),
        ):
            conn.execute(
                release.insert().values(
                    id=rel_id,
                    project_id="proj_rel",
                    git_sha=sha,
                    image_digest="sha256:" + sha[0] * 64,
                    lock_digest="sha256:" + "f" * 64,
                    manifest=manifest_text,
                    registry={"script_sync": "pkg:build_sync"},
                    framework_version=fw,
                    validation={"verified": True, "git_ref": f"refs/tags/{rel_id}"},
                    created_at=t0,
                )
            )
        conn.execute(
            release.insert().values(
                id="rel_secret_v1",
                project_id="proj_secret",
                git_sha="9" * 40,
                image_digest="sha256:" + "9" * 64,
                lock_digest="sha256:" + "8" * 64,
                manifest=MANIFEST_V1.replace("proj_rel", "proj_secret"),
                registry={"script_sync": "pkg:build_sync"},
                framework_version=CURRENT_STRIDER_VERSION,
                validation={"verified": True, "git_ref": "refs/heads/main"},
                created_at=t0,
            )
        )

        readiness_v1 = {
            "ready": True,
            "strict": True,
            "backend": "local",
            "identity": "id-v1",
            "resources": {},
            "entries": {"script_sync": "PythonScript", "legacy_script": "PythonScript"},
            "entry_contracts": {
                "script_sync": _script_contract(
                    "scripts/sync.py", "python", session_ref="mall_cookie_v1", checkpoint=True
                ),
                "legacy_script": _script_contract("scripts/legacy.py", "python"),
            },
            "session_bindings": {
                "mall_cookie_v1": {
                    "scope": "project_env",
                    "refresh_owner": "single_refresher",
                    "max_concurrency": 2,
                    "ttl_seconds": 3600,
                    "version_cas": True,
                    "secret_should_never_leak": "TOP_SECRET_COOKIE",
                }
            },
        }
        readiness_v2 = {
            "ready": True,
            "strict": True,
            "backend": "local",
            "identity": "id-v2",
            "resources": {},
            "entries": {"script_sync": "PythonScript", "legacy_script": "PythonScript"},
            "entry_contracts": {
                "script_sync": _script_contract(
                    "scripts/sync.py", "python-node", session_ref="mall_cookie_v1", checkpoint=True
                ),
                "legacy_script": _script_contract("scripts/legacy.py", "python"),
            },
            "session_bindings": {
                "mall_cookie_v1": {
                    "scope": "project_env",
                    "refresh_owner": "single_refresher",
                    "max_concurrency": 4,
                    "ttl_seconds": 7200,
                    "version_cas": True,
                },
                "mall_extra_v2": {
                    "scope": "job",
                    "refresh_owner": "manual",
                    "max_concurrency": 1,
                    "ttl_seconds": 1800,
                    "version_cas": False,
                },
            },
        }
        readiness_v3 = {
            "ready": True,
            "strict": True,
            "backend": "local",
            "identity": "id-v3",
            "resources": {},
            "entries": {"script_sync": "PythonScript"},
            "entry_contracts": {
                "script_sync": _script_contract("scripts/sync.py", "python-browser"),
            },
        }
        readiness_proto = {
            "ready": True,
            "strict": True,
            "backend": "local",
            "identity": "id-v4",
            "resources": {"main_db": {"kind": "mysql", "db": "shared_db"}},
            "entries": {"script_sync": "PythonScript"},
            "entry_contracts": {
                "script_sync": _script_contract(
                    "scripts/sync.py", "python", session_ref="mall_cookie_v1", checkpoint=True
                ),
            },
        }
        readiness_secret = {
            "ready": True,
            "strict": True,
            "backend": "local",
            "identity": "id-sec",
            "resources": {"main_db": {"kind": "mysql", "db": "shared_db"}},
            "entries": {"script_sync": "PythonScript"},
        }

        for dep_id, pid, rel_id, env, bindings, rdy, created in (
            ("dep_v1", "proj_rel", "rel_v1", "prod", {}, readiness_v1, t0),
            ("dep_v2", "proj_rel", "rel_v2", "prod", {}, readiness_v2, t0 + timedelta(hours=1)),
            ("dep_v3_break", "proj_rel", "rel_v3_break", "prod", {}, readiness_v3, t0 + timedelta(hours=2)),
            (
                "dep_v4_proto",
                "proj_rel",
                "rel_v4_proto",
                "prod",
                {"main_db": "mysql-cluster-shared"},
                readiness_proto,
                t0 + timedelta(hours=2, minutes=30),
            ),
            ("dep_pinned_only", "proj_rel", "rel_v1", "prod", {}, readiness_v1, t0 - timedelta(hours=1)),
            (
                "dep_secret_prod",
                "proj_secret",
                "rel_secret_v1",
                "prod",
                {"main_db": "mysql-cluster-shared"},
                readiness_secret,
                t0,
            ),
        ):
            conn.execute(
                deployment.insert().values(
                    id=dep_id,
                    project_id=pid,
                    release_id=rel_id,
                    environment=env,
                    pool="default",
                    control_ref=f"ctrl-{dep_id}",
                    namespace=f"{pid}:{env}:{rel_id}:default:{dep_id}",
                    config_revision="cfg-1",
                    binding_revision="bind-1",
                    bindings=bindings,
                    readiness=rdy,
                    created_at=created,
                )
            )

        conn.execute(
            deployment_default.insert().values(
                [
                    {
                        "project_id": "proj_rel",
                        "environment": "prod",
                        "deployment_id": "dep_v1",
                        "revision": 1,
                    },
                    {
                        "project_id": "proj_secret",
                        "environment": "prod",
                        "deployment_id": "dep_secret_prod",
                        "revision": 1,
                    },
                ]
            )
        )

        # 跟随 dep_v1 的作业 + 独立绑定 dep_pinned_only 的作业
        conn.execute(
            job.insert().values(
                [
                    {
                        "id": "job_sync_1",
                        "project_id": "proj_rel",
                        "deployment_id": "dep_v1",
                        "revision": 1,
                        "entry": "script_sync",
                        "display_name": "华东商品同步",
                        "parameters": {"region": "west"},
                        "mutex_rules": {"overlap": "SKIP"},
                        "acceptance_rules": {},
                        "recovery_mode": "file_cursor",
                        "resource_profile": "http-small",
                    },
                    {
                        "id": "job_legacy_1",
                        "project_id": "proj_rel",
                        "deployment_id": "dep_v1",
                        "revision": 1,
                        "entry": "legacy_script",
                        "display_name": "历史脚本作业",
                        "parameters": {},
                        "mutex_rules": {"overlap": "SKIP"},
                        "acceptance_rules": {},
                        "recovery_mode": "none",
                        "resource_profile": None,
                    },
                    {
                        "id": "job_pinned_1",
                        "project_id": "proj_rel",
                        "deployment_id": "dep_pinned_only",
                        "revision": 1,
                        "entry": "legacy_script",
                        "display_name": "固定版本作业",
                        "parameters": {},
                        "mutex_rules": {"overlap": "SKIP"},
                        "acceptance_rules": {},
                        "recovery_mode": "none",
                        "resource_profile": None,
                    },
                ]
            )
        )

        op_id = access.create_account(
            conn, "op_rel", "OperatorPass123456!", admin_scopes=[("proj_rel", "prod")]
        )
        viewer_id = access.create_account(conn, "viewer_rel", "ViewerPass123456!")
        outsider_id = access.create_account(
            conn, "outsider_rel", "OutsiderPass123456!", admin_scopes=[("proj_secret", "prod")]
        )
        conn.execute(
            sa.text(
                "UPDATE member SET role = 'operator' WHERE account_id = :aid AND project_id = 'proj_rel'"
            ),
            {"aid": op_id},
        )
        conn.execute(
            sa.text(
                "INSERT INTO member (project_id, environment, account_id, role) "
                "VALUES ('proj_rel', 'prod', :aid, 'viewer')"
            ),
            {"aid": viewer_id},
        )
        # 写入初始 dep_v1 的激活历史记录
        conn.execute(
            audit_log.insert().values(
                action="deployment.activate",
                account_id=op_id,
                role="operator",
                project_id="proj_rel",
                environment="prod",
                object_id="dep_v1",
                decision="ALLOW",
                reason="role_permits",
                result="activated",
            )
        )

        op_token = access.login(conn, "op_rel", "OperatorPass123456!")["access_token"]
        viewer_token = access.login(conn, "viewer_rel", "ViewerPass123456!")["access_token"]
        outsider_token = access.login(conn, "outsider_rel", "OutsiderPass123456!")["access_token"]

    with patch("strider_console.api.platform_engine", return_value=engine):
        app = create_app()
    return app, engine, op_token, viewer_token, outsider_token


def _mock_heartbeat_factory(ready_ids: set[str]):
    def _hb(dep_id, proof):
        if dep_id not in ready_ids:
            from strider_console.services.publications import Rejected

            raise Rejected("deployment_not_ready", 409)
        return {"observed_at": 1766000000, "capacity": 4}

    return _hb


def test_wp45_impact_endpoint_contract_rbac_and_compatible_diffs(tmp_path: Path):
    app, _engine, op_token, viewer_token, outsider_token = _setup_impact_env(tmp_path)
    # 端点名必须严格 <= 32 字符以匹配 MySQL audit_log.action VARCHAR(32)
    impact_rules = [r for r in app.url_map.iter_rules() if r.rule.endswith("/impact")]
    assert len(impact_rules) == 1
    assert impact_rules[0].endpoint == "access.releases.impact"
    assert len(impact_rules[0].endpoint) <= 32

    client = app.test_client()
    ready = {"dep_v1", "dep_v2", "dep_v3_break", "dep_v4_proto", "dep_pinned_only"}
    with patch("strider_console.services.publications.heartbeat", side_effect=_mock_heartbeat_factory(ready)):
        # 禁止意外查询参数
        bad_q = client.get(
            "/api/v1/deployments/dep_v2/impact?foo=bar",
            headers={"Authorization": f"Bearer {op_token}"},
        )
        assert bad_q.status_code == 400

        # 跨项目外部用户必须收到 404 防枚举
        outsider_resp = client.get(
            "/api/v1/deployments/dep_v2/impact",
            headers={"Authorization": f"Bearer {outsider_token}"},
        )
        assert outsider_resp.status_code == 404

        # viewer 可以只读查看预检，但 can_publish=False
        viewer_resp = client.get(
            "/api/v1/deployments/dep_v2/impact",
            headers={"Authorization": f"Bearer {viewer_token}"},
        )
        assert viewer_resp.status_code == 200
        assert viewer_resp.headers.get("Cache-Control") == "private, no-store"
        vdata = viewer_resp.get_json()
        assert vdata["can_activate"] is True
        assert vdata["can_publish"] is False
        assert vdata["is_rollback"] is False
        assert vdata["summary"] == {
            "following_jobs_count": 2,
            "compatible_jobs_count": 2,
            "incompatible_jobs_count": 0,
            "jobs_with_diffs_count": 1,
            "unchanged_compatible_jobs_count": 1,
            "pinned_other_jobs_count": 1,
            "already_on_target_jobs_count": 0,
        }
        # session_binding_diff 仅暴露白名单元数据，绝不泄露 secret_should_never_leak
        raw_text = viewer_resp.get_data(as_text=True)
        assert "TOP_SECRET_COOKIE" not in raw_text
        assert "secret_should_never_leak" not in raw_text
        assert [x["ref"] for x in vdata["session_binding_diff"]["added"]] == ["mall_extra_v2"]
        assert [x["ref"] for x in vdata["session_binding_diff"]["changed"]] == ["mall_cookie_v1"]
        assert vdata["session_binding_diff"]["changed"][0]["before"]["max_concurrency"] == 2
        assert vdata["session_binding_diff"]["changed"][0]["after"]["max_concurrency"] == 4

        # 作业级参数与入口变更明细
        assert vdata["summary"]["unchanged_compatible_jobs_count"] == 1
        by_job = {j["job_id"]: j for j in vdata["jobs"]}
        sync_job = by_job["job_sync_1"]
        assert sync_job["compatible"] is True
        assert sync_job["has_diff"] is True
        assert sync_job["parameter_diff"]["added_defaults"] == [{"key": "dry_hint", "default": False}]
        assert sync_job["parameter_diff"]["default_changed"] == [
            {"key": "limit", "before": 20, "after": 50}
        ]
        # 仅改变 default 不得误报 constraint_changed；此处 limit/region 均变更了约束才报 constraint_changed
        assert {c["key"] for c in sync_job["parameter_diff"]["constraint_changed"]} == {
            "limit",
            "region",
        }
        assert all(
            "default" not in c["before"] and "default" not in c["after"]
            for c in sync_job["parameter_diff"]["constraint_changed"]
        )
        changed_fields = {c["field"]: (c["before"], c["after"]) for c in sync_job["entry_changes"]}
        assert changed_fields["runtime_stack"] == ("python", "python-node")
        assert changed_fields["session_restore_strategy"] == ("cookies_only", "storage_state")


def test_wp45_audit_regressions_default_only_diff_and_invalid_target_manifest(tmp_path: Path):
    """回归：仅变更参数 default 不误报 constraint_changed；目标历史清单解析失败时预检返回 200 阻断且激活返回 409（绝不 500）。"""
    app, engine, op_token, _viewer_token, _outsider_token = _setup_impact_env(tmp_path)
    t_now = datetime.now(UTC).replace(tzinfo=None)
    # 构造仅修改 limit.default（20 -> 30）而保持全部约束不变的清单
    manifest_default_only = MANIFEST_V1.replace("default: 20", "default: 30")
    readiness_v1 = {
        "ready": True,
        "strict": True,
        "backend": "local",
        "identity": "id-def",
        "resources": {},
        "entries": {"script_sync": "PythonScript", "legacy_script": "PythonScript"},
        "entry_contracts": {
            "script_sync": _script_contract(
                "scripts/sync.py", "python", session_ref="mall_cookie_v1", checkpoint=True
            ),
            "legacy_script": _script_contract("scripts/legacy.py", "python"),
        },
    }
    with engine.begin() as conn:
        conn.execute(
            release.insert().values(
                [
                    {
                        "id": "rel_default_only",
                        "project_id": "proj_rel",
                        "git_sha": "5" * 40,
                        "image_digest": "sha256:" + "5" * 64,
                        "lock_digest": "sha256:" + "5" * 64,
                        "manifest": manifest_default_only,
                        "registry": {"script_sync": "pkg:build_sync"},
                        "framework_version": CURRENT_STRIDER_VERSION,
                        "validation": {"verified": True, "git_ref": "refs/tags/def"},
                        "created_at": t_now,
                    },
                    {
                        "id": "rel_bad_manifest",
                        "project_id": "proj_rel",
                        "git_sha": "6" * 40,
                        "image_digest": "sha256:" + "6" * 64,
                        "lock_digest": "sha256:" + "6" * 64,
                        "manifest": "apiVersion: broken/v0\ninvalid: [",
                        "registry": {},
                        "framework_version": CURRENT_STRIDER_VERSION,
                        "validation": {"verified": True, "git_ref": "refs/tags/bad"},
                        "created_at": t_now,
                    },
                ]
            )
        )
        conn.execute(
            deployment.insert().values(
                [
                    {
                        "id": "dep_default_only",
                        "project_id": "proj_rel",
                        "release_id": "rel_default_only",
                        "environment": "prod",
                        "pool": "default",
                        "control_ref": "ctrl-def",
                        "namespace": "proj_rel:prod:rel_default_only:default:dep_default_only",
                        "config_revision": "cfg-1",
                        "binding_revision": "bind-1",
                        "bindings": {},
                        "readiness": readiness_v1,
                        "created_at": t_now,
                    },
                    {
                        "id": "dep_bad_manifest",
                        "project_id": "proj_rel",
                        "release_id": "rel_bad_manifest",
                        "environment": "prod",
                        "pool": "default",
                        "control_ref": "ctrl-bad",
                        "namespace": "proj_rel:prod:rel_bad_manifest:default:dep_bad_manifest",
                        "config_revision": "cfg-1",
                        "binding_revision": "bind-1",
                        "bindings": {},
                        "readiness": readiness_v1,
                        "created_at": t_now,
                    },
                ]
            )
        )

    client = app.test_client()
    ready = {"dep_v1", "dep_default_only", "dep_bad_manifest"}
    with patch("strider_console.services.publications.heartbeat", side_effect=_mock_heartbeat_factory(ready)):
        def_resp = client.get(
            "/api/v1/deployments/dep_default_only/impact",
            headers={"Authorization": f"Bearer {op_token}"},
        )
        assert def_resp.status_code == 200
        def_data = def_resp.get_json()
        sync_job = next(j for j in def_data["jobs"] if j["job_id"] == "job_sync_1")
        assert sync_job["parameter_diff"]["default_changed"] == [
            {"key": "limit", "before": 20, "after": 30}
        ]
        assert sync_job["parameter_diff"]["constraint_changed"] == []

        # 历史损坏/不兼容清单：预检必须返回 200 + invalid_manifest 阻断，激活返回 409 incompatible_job，绝不 500
        bad_resp = client.get(
            "/api/v1/deployments/dep_bad_manifest/impact",
            headers={"Authorization": f"Bearer {op_token}"},
        )
        assert bad_resp.status_code == 200
        bad_data = bad_resp.get_json()
        assert bad_data["can_activate"] is False
        assert bad_data["summary"]["incompatible_jobs_count"] == 2
        assert all(
            j["compatible"] is False and j["issues"][0]["code"] == "invalid_manifest"
            for j in bad_data["jobs"]
        )
        bad_act = client.post(
            "/api/v1/deployments/dep_bad_manifest/activate",
            headers={"Authorization": f"Bearer {op_token}"},
            json={"expected_revision": 1},
        )
        assert bad_act.status_code == 409
        assert bad_act.get_json() == {"error": "incompatible_job"}


def test_wp45_breaking_incompatibility_and_cold_cutover_parity(tmp_path: Path):
    app, _engine, op_token, _viewer_token, _outsider_token = _setup_impact_env(tmp_path)
    client = app.test_client()
    ready = {"dep_v1", "dep_v2", "dep_v3_break", "dep_v4_proto"}
    with patch("strider_console.services.publications.heartbeat", side_effect=_mock_heartbeat_factory(ready)):
        # 1. 不兼容版本预检：同时命中 entry_missing、invalid_parameters、unsupported_recovery_mode、incompatible_resource_profile
        resp = client.get(
            "/api/v1/deployments/dep_v3_break/impact",
            headers={"Authorization": f"Bearer {op_token}"},
        )
        assert resp.status_code == 200
        data = resp.get_json()
        assert data["can_activate"] is False
        assert data["summary"]["incompatible_jobs_count"] == 2
        assert any(b["code"] == "incompatible_job" and b["count"] == 2 for b in data["blockers"])
        by_job = {j["job_id"]: j for j in data["jobs"]}
        assert {i["code"] for i in by_job["job_legacy_1"]["issues"]} == {"entry_missing"}
        assert {i["code"] for i in by_job["job_sync_1"]["issues"]} == {
            "invalid_parameters",
            "unsupported_recovery_mode",
            "incompatible_resource_profile",
        }

        # 实际执行激活必须与预检单一真相源一致返回 409 incompatible_job
        act_resp = client.post(
            "/api/v1/deployments/dep_v3_break/activate",
            headers={"Authorization": f"Bearer {op_token}"},
            json={"expected_revision": 1},
        )
        assert act_resp.status_code == 409
        assert act_resp.get_json() == {"error": "incompatible_job"}

        # 2. 跨项目共享存储协议冲突：预检必须阻断且绝不泄露他项目 dep_secret_prod
        proto_resp = client.get(
            "/api/v1/deployments/dep_v4_proto/impact",
            headers={"Authorization": f"Bearer {op_token}"},
        )
        assert proto_resp.status_code == 200
        pdata = proto_resp.get_json()
        assert pdata["can_activate"] is False
        assert pdata["route_conflict"] == {"blocked": True, "causes": ["protocol_change"]}
        assert any(b["code"] == "cold_cutover_required" for b in pdata["blockers"])
        assert "dep_secret_prod" not in proto_resp.get_data(as_text=True)
        assert "proj_secret" not in proto_resp.get_data(as_text=True)

        # 实际激活同样返回 409 cold_cutover_required
        proto_act = client.post(
            "/api/v1/deployments/dep_v4_proto/activate",
            headers={"Authorization": f"Bearer {op_token}"},
            json={"expected_revision": 1},
        )
        assert proto_act.status_code == 409
        assert proto_act.get_json() == {"error": "cold_cutover_required"}


def test_wp45_controlled_rollback_candidate_and_execution(tmp_path: Path):
    app, engine, op_token, _viewer_token, _outsider_token = _setup_impact_env(tmp_path)
    client = app.test_client()
    ready = {"dep_v1", "dep_v2", "dep_pinned_only"}
    with patch("strider_console.services.publications.heartbeat", side_effect=_mock_heartbeat_factory(ready)):
        # 先从 dep_v1 切换至 dep_v2（修订 1 -> 2）
        act = client.post(
            "/api/v1/deployments/dep_v2/activate",
            headers={"Authorization": f"Bearer {op_token}"},
            json={"expected_revision": 1},
        )
        assert act.status_code == 200
        assert act.get_json() == {"deployment_id": "dep_v2", "revision": 2, "updated_jobs": 2}

        # 项目详情页应识别上一曾激活且就绪的 dep_v1 作为受控回滚候选
        proj_resp = client.get(
            "/api/v1/projects/proj_rel?environment=prod",
            headers={"Authorization": f"Bearer {op_token}"},
        )
        assert proj_resp.status_code == 200
        pdata = proj_resp.get_json()
        assert pdata["default_deployment_id"] == "dep_v2"
        assert pdata["default_revision"] == 2
        assert pdata["rollback_candidate"] == {
            "deployment_id": "dep_v1",
            "release_id": "rel_v1",
            "git_sha": "1" * 40,
            "ready": True,
            "reason": None,
            "source": "previous_active",
        }

        # 对 dep_v1 进行预检应标记 is_rollback=True 且可安全回滚
        rb_impact = client.get(
            "/api/v1/deployments/dep_v1/impact",
            headers={"Authorization": f"Bearer {op_token}"},
        )
        assert rb_impact.status_code == 200
        rb_data = rb_impact.get_json()
        assert rb_data["is_rollback"] is True
        assert rb_data["can_activate"] is True
        assert rb_data["summary"]["following_jobs_count"] == 2

        # 使用 CAS expected_revision=2 执行受控回滚至 dep_v1
        rb_act = client.post(
            "/api/v1/deployments/dep_v1/activate",
            headers={"Authorization": f"Bearer {op_token}"},
            json={"expected_revision": 2},
        )
        assert rb_act.status_code == 200
        assert rb_act.get_json() == {"deployment_id": "dep_v1", "revision": 3, "updated_jobs": 2}

    # 若候选版本全部离线，projects.view 仍返回最近曾激活版本且 ready=False 供前端显式提示原因
    with patch("strider_console.services.publications.heartbeat", side_effect=_mock_heartbeat_factory({"dep_v1"})):
        offline_proj = client.get(
            "/api/v1/projects/proj_rel?environment=prod",
            headers={"Authorization": f"Bearer {op_token}"},
        )
        assert offline_proj.status_code == 200
        cand = offline_proj.get_json()["rollback_candidate"]
        assert cand["deployment_id"] == "dep_v2"
        assert cand["ready"] is False
        assert cand["source"] == "previous_active"

    # 确认审计日志完整记录了正向切换与回滚
    with engine.begin() as conn:
        activated_objs = conn.execute(
            sa.select(audit_log.c.object_id)
            .where(
                audit_log.c.project_id == "proj_rel",
                audit_log.c.action == "deployment.activate",
                audit_log.c.result == "activated",
            )
            .order_by(audit_log.c.id.asc())
        ).scalars().all()
        assert activated_objs == ["dep_v1", "dep_v2", "dep_v1"]


def test_old_deployment_with_live_heartbeat_cannot_accept_or_reactivate(tmp_path: Path):
    app, engine, token, *_ = _setup_impact_env(tmp_path)
    client = app.test_client()
    headers = {"Authorization": f"Bearer {token}"}
    with engine.begin() as conn:
        conn.execute(
            release.update().where(release.c.id == "rel_v1").values(
                framework_version="1.0.0a3", manifest=MANIFEST_V1.replace(CURRENT_STRIDER_VERSION, "1.0.0a3")
            )
        )

    live = _mock_heartbeat_factory({"dep_v1", "dep_v2", "dep_pinned_only"})
    with patch("strider_console.services.publications.heartbeat", side_effect=live):
        for action in ("runs", "dry-run"):
            response = client.post(
                f"/api/v1/jobs/job_sync_1/{action}", json={"parameters": {}},
                headers={**headers, "Idempotency-Key": f"switch-{action}"},
            )
            assert response.status_code == 200
            assert response.get_json()["decision"] == "BLOCKED"
            assert response.get_json()["reason"] == "deployment_not_ready"
        with engine.connect() as conn:
            for table in (crawl_run, dispatch_outbox, resource_claim):
                assert conn.scalar(sa.select(sa.func.count()).select_from(table)) == 0

        current = client.post(
            "/api/v1/deployments/dep_v2/activate", json={"expected_revision": 1}, headers=headers
        )
        assert current.status_code == 200
        assert current.get_json()["revision"] == 2
        info = client.get("/api/v1/projects/proj_rel?environment=prod", headers=headers).get_json()
        candidate = info["rollback_candidate"]
        assert candidate["deployment_id"] == "dep_v1" and not candidate["ready"]
        assert candidate["reason"] == "framework_version_mismatch"
        impact = client.get("/api/v1/deployments/dep_v1/impact", headers=headers).get_json()
        assert not impact["can_activate"]
        assert {"code": "deployment_not_ready", "reason": "framework_version_mismatch"} in impact["blockers"]
        denied = client.post(
            "/api/v1/deployments/dep_v1/activate", json={"expected_revision": 2}, headers=headers
        )
        assert denied.status_code == 409 and denied.get_json() == {"error": "deployment_not_ready"}
        with engine.connect() as conn:
            active = conn.execute(
                sa.select(deployment_default).where(deployment_default.c.project_id == "proj_rel")
            ).one()
            assert (active.deployment_id, active.revision) == ("dep_v2", 2)

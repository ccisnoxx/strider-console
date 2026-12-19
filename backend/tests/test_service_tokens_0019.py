"""WP46 作用域 CI/CD 服务令牌与 0019 迁移安全回归测试：
1. 端点名 <= 32 字符（access.list_tokens / create_token / revoke_token），Cache-Control: private, no-store。
2. 仅 admin 可增删查服务令牌；防跨项目/环境枚举（404）；单作用域有效令牌上限 20。
3. 仅在 201 响应展示一次明文，DB 仅存 SHA-256 哈希，列表/审计永不回传明文或哈希。
4. readonly_ci 与 release_publisher 最小权限矩阵：严格禁止 deployment.activate、logout、成员/作业写入及跨作用域访问。
5. 吊销与过期立即生效（401），幂等吊销不覆盖首次吊销时间，last_used_at 节流更新。
6. 治理审计中心正确归因本作用域令牌名称，且绝不反查泄露跨项目令牌名称。
7. Alembic 0019 迁移往返（SQLite 实测 + MySQL 8 离线 DDL 校验）。
"""

from __future__ import annotations

import hashlib
import importlib.util
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory

from strider_console.api import create_app
from strider_console.models import (
    audit_log,
    deployment,
    deployment_default,
    project,
    release,
    service_token,
)
from strider_console.services import access
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_CI = """apiVersion: strider.console/v1
project: proj_ci
framework:
  name: strider
  version: "1.0.0a2+st402.1"
entries:
  - name: sync_job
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
    settlement:
      adapter: script.process_exit
      version: "1"
    connections: []
    parameters:
      type: object
      additionalProperties: false
      properties: {}
"""


def _setup_ci_env(tmp_path: Path):
    engine = make_sqlite_engine(tmp_path / "tokens.db")
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="proj_ci", repository="repo_ci"))
        conn.execute(project.insert().values(id="proj_other", repository="repo_other"))
        conn.execute(
            release.insert().values(
                id="rel_ci_1",
                project_id="proj_ci",
                git_sha="1" * 40,
                image_digest="sha256:" + "1" * 64,
                lock_digest="sha256:" + "2" * 64,
                manifest=MANIFEST_CI,
                registry={"sync_job": "ci_pkg:build"},
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True, "git_ref": "refs/tags/v1"},
            )
        )
        conn.execute(
            release.insert().values(
                id="rel_other_1",
                project_id="proj_other",
                git_sha="9" * 40,
                image_digest="sha256:" + "9" * 64,
                lock_digest="sha256:" + "8" * 64,
                manifest=MANIFEST_CI.replace("proj_ci", "proj_other"),
                registry={"sync_job": "other_pkg:build"},
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True, "git_ref": "refs/tags/v1"},
            )
        )
        for dep_id, pid, rel_id, env in (
            ("dep_ci_prod", "proj_ci", "rel_ci_1", "prod"),
            ("dep_ci_test", "proj_ci", "rel_ci_1", "test"),
            ("dep_other_prod", "proj_other", "rel_other_1", "prod"),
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
                    bindings={},
                    readiness={
                        "ready": True,
                        "strict": True,
                        "backend": "local",
                        "identity": f"id-{dep_id}",
                        "resources": {},
                        "entries": {"sync_job": "PythonScript"},
                    },
                )
            )
        conn.execute(
            deployment_default.insert().values(
                project_id="proj_ci",
                environment="prod",
                deployment_id="dep_ci_prod",
                revision=1,
            )
        )

        adm_id = access.create_account(
            conn, "ci_admin", "AdminPass12345678!", [("proj_ci", "prod"), ("proj_ci", "test")]
        )
        other_adm_id = access.create_account(
            conn, "other_admin", "OtherAdmin1234567!", [("proj_other", "prod")]
        )
        op_id = access.create_account(conn, "ci_op", "OperPass123456789!")
        vw_id = access.create_account(conn, "ci_vw", "ViewPass123456789!")

        adm_tok = access.login(conn, "ci_admin", "AdminPass12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "proj_ci", "prod", op_id, "operator")
        access.set_role(conn, adm_sess, "proj_ci", "prod", vw_id, "viewer")

        tokens = {
            "admin": adm_tok,
            "other_admin": access.login(conn, "other_admin", "OtherAdmin1234567!")["access_token"],
            "operator": access.login(conn, "ci_op", "OperPass123456789!")["access_token"],
            "viewer": access.login(conn, "ci_vw", "ViewPass123456789!")["access_token"],
        }
        _ = (adm_id, other_adm_id)

    with patch("strider_console.api.platform_engine", return_value=engine):
        app = create_app()
    return app, engine, tokens


def test_wp46_token_endpoints_rbac_one_time_reveal_and_cap(tmp_path: Path):
    app, engine, tokens = _setup_ci_env(tmp_path)
    token_rules = [r.endpoint for r in app.url_map.iter_rules() if "service-tokens" in r.rule]
    assert set(token_rules) == {"access.list_tokens", "access.create_token", "access.revoke_token"}
    assert all(len(ep) <= 32 for ep in token_rules), token_rules

    client = app.test_client()
    base = "/api/v1/projects/proj_ci/environments/prod/service-tokens"

    # 非 admin（operator/viewer/跨项目 admin）均不得管理服务令牌
    assert client.get(base, headers={"Authorization": f"Bearer {tokens['operator']}"}).status_code == 403
    assert client.get(base, headers={"Authorization": f"Bearer {tokens['viewer']}"}).status_code == 403
    assert client.get(base, headers={"Authorization": f"Bearer {tokens['other_admin']}"}).status_code == 404
    assert (
        client.post(
            base,
            headers={"Authorization": f"Bearer {tokens['operator']}"},
            json={"name": "ci", "profile": "readonly_ci", "expires_in_days": 30},
        ).status_code
        == 403
    )

    # 参数边界校验：bool、越界天数、前缀泄露样式、非法档案均拒 400
    for bad_body in (
        {"name": "bad-bool", "profile": "readonly_ci", "expires_in_days": True},
        {"name": "bad-zero", "profile": "readonly_ci", "expires_in_days": 0},
        {"name": "bad-high", "profile": "readonly_ci", "expires_in_days": 366},
        {"name": "stc_leaked_secret", "profile": "readonly_ci", "expires_in_days": 30},
        {"name": "bad-prof", "profile": "super_admin", "expires_in_days": 30},
    ):
        resp = client.post(
            base,
            headers={"Authorization": f"Bearer {tokens['admin']}"},
            json=bad_body,
        )
        assert resp.status_code == 400, bad_body

    # 正常签发：201 仅一次返回明文，Cache-Control: private, no-store
    created_resp = client.post(
        base,
        headers={"Authorization": f"Bearer {tokens['admin']}"},
        json={"name": "gh-actions-pub", "profile": "release_publisher", "expires_in_days": 30},
    )
    assert created_resp.status_code == 201
    assert created_resp.headers.get("Cache-Control") == "private, no-store"
    created = created_resp.get_json()
    raw_token = created["token"]
    assert raw_token.startswith("stc_") and len(raw_token) == 47
    assert created["token_prefix"] == raw_token[:12]

    # DB 仅保存 SHA-256 哈希，绝无明文；列表接口也不回传明文或哈希
    expected_hash = hashlib.sha256(raw_token.encode("ascii")).hexdigest()
    with engine.begin() as conn:
        row = conn.execute(
            sa.select(service_token).where(service_token.c.id == created["token_id"])
        ).one()
        assert row.token_hash == expected_hash
        assert raw_token not in str(dict(row._mapping))

    listed_resp = client.get(base, headers={"Authorization": f"Bearer {tokens['admin']}"})
    assert listed_resp.status_code == 200
    assert raw_token not in listed_resp.get_data(as_text=True)
    assert expected_hash not in listed_resp.get_data(as_text=True)
    listed = listed_resp.get_json()
    assert listed["active_count"] == 1
    assert listed["items"][0]["status"] == "active"
    assert listed["items"][0]["created_by_username"] == "ci_admin"

    # 单作用域有效令牌上限 20
    for idx in range(19):
        r = client.post(
            base,
            headers={"Authorization": f"Bearer {tokens['admin']}"},
            json={"name": f"ci-extra-{idx}", "profile": "readonly_ci", "expires_in_days": 7},
        )
        assert r.status_code == 201
    cap_resp = client.post(
        base,
        headers={"Authorization": f"Bearer {tokens['admin']}"},
        json={"name": "ci-over-cap", "profile": "readonly_ci", "expires_in_days": 7},
    )
    assert cap_resp.status_code == 409
    assert cap_resp.get_json() == {"error": "token_limit_reached"}


def test_wp46_token_scopes_profiles_revocation_expiry_and_audit(tmp_path: Path):
    app, engine, tokens = _setup_ci_env(tmp_path)
    client = app.test_client()
    base = "/api/v1/projects/proj_ci/environments/prod/service-tokens"
    other_base = "/api/v1/projects/proj_other/environments/prod/service-tokens"

    ro_created = client.post(
        base,
        headers={"Authorization": f"Bearer {tokens['admin']}"},
        json={"name": "ci-readonly", "profile": "readonly_ci", "expires_in_days": 14},
    ).get_json()
    pub_created = client.post(
        base,
        headers={"Authorization": f"Bearer {tokens['admin']}"},
        json={"name": "ci-publisher", "profile": "release_publisher", "expires_in_days": 14},
    ).get_json()
    other_created = client.post(
        other_base,
        headers={"Authorization": f"Bearer {tokens['other_admin']}"},
        json={"name": "SECRET_OTHER_TOKEN_NAME", "profile": "readonly_ci", "expires_in_days": 14},
    ).get_json()

    ro_hdr = {"Authorization": f"Bearer {ro_created['token']}"}
    pub_hdr = {"Authorization": f"Bearer {pub_created['token']}"}
    other_hdr = {"Authorization": f"Bearer {other_created['token']}"}

    def _hb(_dep_id, _proof):
        return {"observed_at": 1766000000, "capacity": 2}

    with patch("strider_console.services.publications.heartbeat", side_effect=_hb):
        # 1. readonly_ci 仅能看见单一绑定作用域，可读项目/影响预检/告警，不可写/不可读审计/不可登出/不可跨环境
        projs = client.get("/api/v1/projects", headers=ro_hdr)
        assert projs.status_code == 200
        assert projs.get_json() == {"projects": [{"project_id": "proj_ci", "environments": ["prod"]}]}

        assert client.get("/api/v1/projects/proj_ci?environment=prod", headers=ro_hdr).status_code == 200
        assert client.get("/api/v1/deployments/dep_ci_prod/impact", headers=ro_hdr).status_code == 200
        assert client.get("/api/v1/projects/proj_ci/alerts?environment=prod", headers=ro_hdr).status_code == 200

        # 严禁访问 test 环境或其他项目（404 防枚举）
        assert client.get("/api/v1/projects/proj_ci?environment=test", headers=ro_hdr).status_code == 404
        assert client.get("/api/v1/deployments/dep_ci_test/impact", headers=ro_hdr).status_code == 404
        assert client.get("/api/v1/deployments/dep_other_prod/impact", headers=ro_hdr).status_code == 404

        # 严禁越权读审计/制品清单/成员/执行发布或登出（403）
        assert client.get("/api/v1/projects/proj_ci/audits?environment=prod", headers=ro_hdr).status_code == 403
        assert client.get("/api/v1/projects/proj_ci/artifacts?environment=prod", headers=ro_hdr).status_code == 403
        assert client.get(base, headers=ro_hdr).status_code == 403
        assert client.post("/api/v1/auth/logout", headers=ro_hdr, json={}).status_code == 403
        assert (
            client.post(
                "/api/v1/deployments/dep_ci_prod/activate",
                headers=ro_hdr,
                json={"expected_revision": 1},
            ).status_code
            == 403
        )

        # 2. release_publisher 允许登记制品与部署，但严格禁止 deployment.activate！
        fake_artifact = {
            "id": "rel_ci_2",
            "project_id": "proj_ci",
            "git_sha": "2" * 40,
            "image_digest": "sha256:" + "2" * 64,
            "lock_digest": "sha256:" + "3" * 64,
            "manifest": MANIFEST_CI,
            "registry": {"sync_job": "ci_pkg:build"},
            "framework_version": "1.0.0a2+st402.1",
            "validation": {"verified": True, "git_ref": "refs/tags/v2"},
        }
        fake_dep = {
            "id": "dep_ci_prod_2",
            "project_id": "proj_ci",
            "release_id": "rel_ci_2",
            "environment": "prod",
            "pool": "default",
            "control_ref": "ctrl-prod-2",
            "namespace": "proj_ci:prod:rel_ci_2:default:dep_ci_prod_2",
            "config_revision": "cfg-2",
            "binding_revision": "bind-2",
            "bindings": {},
            "readiness": {
                "ready": True,
                "strict": True,
                "backend": "local",
                "identity": "id-dep2",
                "resources": {},
                "entries": {"sync_job": "PythonScript"},
            },
        }
        with (
            patch("strider_console.services.publications.artifact", return_value=fake_artifact),
            patch("strider_console.services.publications.checked_deployment", return_value=fake_dep),
        ):
            r_rel = client.post(
                "/api/v1/projects/proj_ci/releases",
                headers=pub_hdr,
                json={"environment": "prod", "artifact_id": "art_ci_2"},
            )
            assert r_rel.status_code == 201
            assert r_rel.get_json()["release_id"] == "rel_ci_2"

            r_dep = client.post(
                "/api/v1/deployments",
                headers=pub_hdr,
                json={"environment": "prod", "release_id": "rel_ci_2", "target_id": "tgt_ci_2"},
            )
            assert r_dep.status_code == 201
            assert r_dep.get_json()["deployment_id"] == "dep_ci_prod_2"

        # 绝不允许 release_publisher 激活默认版本
        r_act = client.post(
            "/api/v1/deployments/dep_ci_prod_2/activate",
            headers=pub_hdr,
            json={"expected_revision": 1},
        )
        assert r_act.status_code == 403
        assert r_act.get_json() == {"error": "forbidden"}

        # 3. 跨项目令牌探测 proj_ci 应返回 404，且 proj_ci 审计中心绝不反查泄露他项目令牌名称
        assert client.get("/api/v1/projects/proj_ci?environment=prod", headers=other_hdr).status_code == 404

        audits_resp = client.get(
            f"/api/v1/projects/proj_ci/audits?environment=prod&actor={pub_created['token_id']}",
            headers={"Authorization": f"Bearer {tokens['admin']}"},
        )
        assert audits_resp.status_code == 200
        audits_data = audits_resp.get_json()
        assert any(i["action"] == "release.create" and i["role"] == "service_token" for i in audits_data["items"])
        assert all(
            i["actor_username"] == f"[令牌] ci-publisher ({pub_created['token_prefix']}…)"
            for i in audits_data["items"]
        )

        all_audits_resp = client.get(
            "/api/v1/projects/proj_ci/audits?environment=prod&include_reads=true",
            headers={"Authorization": f"Bearer {tokens['admin']}"},
        )
        assert all_audits_resp.status_code == 200
        assert "SECRET_OTHER_TOKEN_NAME" not in all_audits_resp.get_data(as_text=True)

        # 4. last_used_at 已被更新
        listed_after = client.get(base, headers={"Authorization": f"Bearer {tokens['admin']}"}).get_json()
        pub_row = next(i for i in listed_after["items"] if i["token_id"] == pub_created["token_id"])
        assert pub_row["last_used_at"] is not None

        # 5. 吊销立即生效（401）且幂等吊销不覆盖原始吊销时间
        del1 = client.delete(
            f"{base}/{pub_created['token_id']}",
            headers={"Authorization": f"Bearer {tokens['admin']}"},
        )
        assert del1.status_code == 204
        assert client.get("/api/v1/projects", headers=pub_hdr).status_code == 401
        with engine.begin() as conn:
            first_revoked_at = conn.scalar(
                sa.select(service_token.c.revoked_at).where(
                    service_token.c.id == pub_created["token_id"]
                )
            )
        del2 = client.delete(
            f"{base}/{pub_created['token_id']}",
            headers={"Authorization": f"Bearer {tokens['admin']}"},
        )
        assert del2.status_code == 204
        with engine.begin() as conn:
            second_revoked_at = conn.scalar(
                sa.select(service_token.c.revoked_at).where(
                    service_token.c.id == pub_created["token_id"]
                )
            )
            assert second_revoked_at == first_revoked_at

        # 6. 过期令牌立即返回 401 且列表状态显示 expired
        past = datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=10)
        with engine.begin() as conn:
            conn.execute(
                service_token.update()
                .where(service_token.c.id == ro_created["token_id"])
                .values(expires_at=past)
            )
        assert client.get("/api/v1/projects", headers=ro_hdr).status_code == 401
        listed_exp = client.get(base, headers={"Authorization": f"Bearer {tokens['admin']}"}).get_json()
        ro_row = next(i for i in listed_exp["items"] if i["token_id"] == ro_created["token_id"])
        assert ro_row["status"] == "expired"


def test_alembic_0019_service_tokens_roundtrip_and_mysql_offline(tmp_path: Path):
    repo_root = Path(__file__).resolve().parents[2]
    cfg = Config(str(repo_root / "backend" / "alembic.ini"))
    cfg.set_main_option("script_location", str(repo_root / "backend" / "migrations"))
    scripts = ScriptDirectory.from_config(cfg)
    assert scripts.get_heads() == ["0019"]
    rev = scripts.get_revision("0019")
    assert rev is not None and rev.down_revision == "0018"

    mod_path = repo_root / "backend" / "migrations" / "versions" / "0019_service_tokens.py"
    spec = importlib.util.spec_from_file_location("mig_0019", mod_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    engine = make_sqlite_engine(tmp_path / "mig0019.db")
    with engine.begin() as conn:
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx):
            mod.downgrade()
            mod.upgrade()
        assert sa.inspect(conn).has_table("service_token")
        audit_idx_up = {idx["name"] for idx in sa.inspect(conn).get_indexes("audit_log")}
        assert "ix_audit_scope_action" in audit_idx_up
        with Operations.context(ctx):
            mod.downgrade()
        assert not sa.inspect(conn).has_table("service_token")
        audit_idx_down = {idx["name"] for idx in sa.inspect(conn).get_indexes("audit_log")}
        assert "ix_audit_scope_action" not in audit_idx_down
        with Operations.context(ctx):
            mod.upgrade()
        assert sa.inspect(conn).has_table("service_token")
        assert "ix_audit_scope_action" in {idx["name"] for idx in sa.inspect(conn).get_indexes("audit_log")}

    proc = subprocess.run(
        [sys.executable, str(repo_root / "scripts" / "verify-mysql-migrations"), "--check-sql-offline"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr + proc.stdout
    assert "0018 -> 0019" in proc.stdout


def test_wp46_audit_regressions_over_100_history_and_tok_human_username(tmp_path: Path):
    """回归：超过 100 条历史已吊销令牌时更早签发的活跃令牌仍置顶可见；tok_ 前缀合法人类用户名在审计筛选正常命中。"""
    app, engine, tokens = _setup_ci_env(tmp_path)
    now = datetime.now(UTC).replace(tzinfo=None)
    with engine.begin() as conn:
        # 1. 插入一条较早签发（10 天前）但仍有效的活跃令牌，以及 110 条更新的已吊销历史令牌
        conn.execute(
            service_token.insert().values(
                id="tok_" + "a" * 32,
                project_id="proj_ci",
                environment="prod",
                name="old-long-lived-active",
                profile="readonly_ci",
                token_prefix="stc_old12345",
                token_hash="1" * 64,
                expires_at=now + timedelta(days=300),
                created_at=now - timedelta(days=10),
            )
        )
        conn.execute(
            service_token.insert().values(
                [
                    {
                        "id": f"tok_{i:032x}",
                        "project_id": "proj_ci",
                        "environment": "prod",
                        "name": f"revoked-hist-{i}",
                        "profile": "readonly_ci",
                        "token_prefix": "stc_rev12345",
                        "token_hash": f"{i + 10:064x}",
                        "expires_at": now + timedelta(days=30),
                        "revoked_at": now - timedelta(minutes=1),
                        "created_at": now - timedelta(minutes=120 - i),
                    }
                    for i in range(110)
                ]
            )
        )
        # 2. 创建 tok_ 前缀合法人类账号并写入作用域审计记录
        human_id = access.create_account(conn, "tok_alice", "AlicePass12345678!")
        conn.execute(
            audit_log.insert().values(
                action="deployment.activate",
                account_id=human_id,
                role="operator",
                project_id="proj_ci",
                environment="prod",
                object_id="dep_ci_prod",
                decision="ALLOW",
                reason="role_permits",
                result="activated",
            )
        )

    client = app.test_client()
    listed = client.get(
        "/api/v1/projects/proj_ci/environments/prod/service-tokens",
        headers={"Authorization": f"Bearer {tokens['admin']}"},
    )
    assert listed.status_code == 200
    data = listed.get_json()
    assert data["active_count"] == 1
    assert len(data["items"]) == 100
    assert data["items"][0]["token_id"] == "tok_" + "a" * 32
    assert data["items"][0]["status"] == "active"

    # tok_alice 按用户名筛选必须命中
    audits = client.get(
        "/api/v1/projects/proj_ci/audits?environment=prod&actor=tok_alice",
        headers={"Authorization": f"Bearer {tokens['admin']}"},
    )
    assert audits.status_code == 200
    items = audits.get_json()["items"]
    assert len(items) == 1
    assert items[0]["actor_username"] == "tok_alice"

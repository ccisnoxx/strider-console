"""P1 / WP3 回归测试：作业业务元数据、独立乐观锁、暂停原因、活跃运行态同屏与 0012 健康检查。"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.models import (
    crawl_run,
    deployment,
    deployment_default,
    dispatch_outbox,
    execution,
    job,
    project,
    release,
    resource_claim,
    trigger_record,
)
from strider_console.services import access
from strider_console.services.resources import job_slot
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_YAML = f"""apiVersion: strider.console/v1
project: proj_meta
framework:
  name: strider
  version: {CURRENT_STRIDER_VERSION}
spiders:
  - name: books
    kind: Spider
    factory: proj_meta.workers:build_books
    execution:
      mode: oneshot
      replicas: 1
    queue:
      scope: run
    recovery:
      mode: none
    connections:
      - app_redis
      - app_mysql
    parameters:
      type: object
      additionalProperties: false
      properties:
        threads:
          type: integer
          minimum: 1
          maximum: 8
          default: 2
"""


def _setup_meta_env(tmp_path: Path):
    engine = make_sqlite_engine(tmp_path / "meta.db")
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="proj_meta", repository="repo_meta"))
        conn.execute(
            release.insert().values(
                id="rel_meta_1",
                project_id="proj_meta",
                git_sha="a" * 40,
                image_digest="sha256:" + "b" * 64,
                lock_digest="sha256:" + "c" * 64,
                manifest=MANIFEST_YAML,
                registry={"books": "proj_meta.workers:build_books"},
                framework_version=CURRENT_STRIDER_VERSION,
                validation={"verified": True},
            )
        )
        readiness = {
            "ready": True,
            "strict": True,
            "backend": "local",
            "sink_targets": {"books_sink": "books_tbl"},
            "delivery": ["transactional"],
            "resources": {
                "app_redis": {"kind": "redis", "db": 0, "generation": 1},
                "app_mysql": {"kind": "mysql", "db": "meta_db"},
            },
        }
        for env_name, dep_id in (("prod", "dep_meta_prod"), ("test", "dep_meta_test")):
            conn.execute(
                deployment.insert().values(
                    id=dep_id,
                    project_id="proj_meta",
                    release_id="rel_meta_1",
                    environment=env_name,
                    pool="local",
                    control_ref="ctrl-local",
                    namespace=f"proj_meta:{env_name}:rel_meta_1:local:{dep_id}",
                    config_revision="cfg-1",
                    binding_revision="bind-1",
                    bindings={"app_redis": "r1", "app_mysql": "m1"},
                    readiness=readiness,
                )
            )
            conn.execute(
                deployment_default.insert().values(
                    project_id="proj_meta",
                    environment=env_name,
                    deployment_id=dep_id,
                    revision=1,
                )
            )

        adm_id = access.create_account(
            conn,
            "meta_admin",
            "AdminPass_12345678!",
            [("proj_meta", "prod"), ("proj_meta", "test")],
        )
        op_id = access.create_account(conn, "meta_op", "OperPass_123456789!")
        dev_id = access.create_account(conn, "meta_dev", "DevPass_1234567890!")
        vw_id = access.create_account(conn, "meta_vw", "ViewPass_123456789!")
        outsider_id = access.create_account(conn, "meta_out", "OutsPass_123456789!")

        adm_tok = access.login(conn, "meta_admin", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        for env_name in ("prod", "test"):
            access.set_role(conn, adm_sess, "proj_meta", env_name, op_id, "operator")
            access.set_role(conn, adm_sess, "proj_meta", env_name, dev_id, "developer")
            access.set_role(conn, adm_sess, "proj_meta", env_name, vw_id, "viewer")

        tokens = {
            "adm": adm_tok,
            "op": access.login(conn, "meta_op", "OperPass_123456789!")["access_token"],
            "dev": access.login(conn, "meta_dev", "DevPass_1234567890!")["access_token"],
            "vw": access.login(conn, "meta_vw", "ViewPass_123456789!")["access_token"],
        }
    return engine, {
        "adm_id": adm_id,
        "op_id": op_id,
        "dev_id": dev_id,
        "vw_id": vw_id,
        "outsider_id": outsider_id,
        "tokens": tokens,
    }


def _hdr(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_job_metadata_lifecycle_pause_reason_and_active_run_projection(tmp_path: Path):
    engine, ctx = _setup_meta_env(tmp_path)
    toks = ctx["tokens"]

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()

        # 1. 创建作业携带非法跨项目负责人被拒绝 400 invalid_owner
        bad_owner = client.post(
            "/api/v1/jobs",
            json={
                "project_id": "proj_meta",
                "environment": "prod",
                "entry": "books",
                "expected_default_revision": 1,
                "owner_account_id": ctx["outsider_id"],
            },
            headers=_hdr(toks["op"]),
        )
        assert bad_owner.status_code == 400
        assert bad_owner.get_json()["error"] == "invalid_owner"

        # 2. 创建带业务元数据的 prod 作业（标签自动去重）
        created = client.post(
            "/api/v1/jobs",
            json={
                "project_id": "proj_meta",
                "environment": "prod",
                "entry": "books",
                "expected_default_revision": 1,
                "parameters": {"threads": 4},
                "display_name": "图书类目日更",
                "description": "每日定时采集全量图书目录",
                "owner_account_id": ctx["dev_id"],
                "tags": ["核心", "图书", "核心"],
                "source_summary": "开放书目列表页",
                "sink_summary": "books_tbl 业务表",
                "runbook_note": "失败时先核对上游限流状态",
            },
            headers=_hdr(toks["op"]),
        )
        assert created.status_code == 201
        job_id = created.get_json()["job_id"]
        assert created.get_json()["metadata_revision"] == 1

        # 3. developer 在 prod 不能改元数据（403），viewer 不能改（403）
        for role_key in ("dev", "vw"):
            denied = client.patch(
                f"/api/v1/jobs/{job_id}/metadata",
                json={"expected_metadata_revision": 1, "display_name": "越权修改"},
                headers=_hdr(toks[role_key]),
            )
            assert denied.status_code == 403

        # 4. operator 正常更新元数据：metadata_revision 递增至 2，job.revision 保持 1
        updated = client.patch(
            f"/api/v1/jobs/{job_id}/metadata",
            json={
                "expected_metadata_revision": 1,
                "display_name": "图书类目日更 V2",
                "tags": ["核心", "高优"],
            },
            headers=_hdr(toks["op"]),
        )
        assert updated.status_code == 200
        assert updated.get_json()["metadata_revision"] == 2
        assert updated.get_json()["display_name"] == "图书类目日更 V2"
        assert updated.get_json()["tags"] == ["核心", "高优"]

        # 5. 旧 metadata_revision 并发更新被乐观锁拒绝 409 metadata_changed
        stale = client.patch(
            f"/api/v1/jobs/{job_id}/metadata",
            json={"expected_metadata_revision": 1, "display_name": "旧修订覆盖"},
            headers=_hdr(toks["op"]),
        )
        assert stale.status_code == 409
        assert stale.get_json()["error"] == "metadata_changed"

        # 6. 定时计划配置、带原因暂停、启用时禁止传暂停原因并自动清空
        assert (
            client.put(
                f"/api/v1/jobs/{job_id}/schedule",
                json={
                    "expected_revision": 0,
                    "cron": "0 9 * * *",
                    "timezone": "Asia/Shanghai",
                    "catch_up_minutes": 30,
                },
                headers=_hdr(toks["op"]),
            ).status_code
            == 200
        )
        paused = client.put(
            f"/api/v1/jobs/{job_id}/schedule",
            json={"expected_revision": 1, "enabled": False, "pause_reason": "上游维护中"},
            headers=_hdr(toks["op"]),
        )
        assert paused.status_code == 200
        assert paused.get_json()["enabled"] is False
        assert paused.get_json()["pause_reason"] == "上游维护中"

        bad_resume = client.put(
            f"/api/v1/jobs/{job_id}/schedule",
            json={"expected_revision": 2, "enabled": True, "pause_reason": "不应保留"},
            headers=_hdr(toks["op"]),
        )
        assert bad_resume.status_code == 400

        resumed = client.put(
            f"/api/v1/jobs/{job_id}/schedule",
            json={"expected_revision": 2, "enabled": True},
            headers=_hdr(toks["op"]),
        )
        assert resumed.status_code == 200
        assert resumed.get_json()["pause_reason"] is None

        # 7. 模拟活跃运行占用 job_slot，并撤销原负责人 prod 权限以验证 active_in_scope=False
        now = datetime.now(UTC).replace(tzinfo=None)
        run_id = "cr_" + "b" * 32
        exec_id = "exec_" + "b" * 32
        ctrl_id = "run_" + "b" * 32
        with engine.begin() as conn:
            conn.execute(
                trigger_record.insert().values(
                    id="tr_meta_1",
                    job_id=job_id,
                    trigger_key="manual:meta1",
                    source="manual",
                    caller=ctx["op_id"],
                    request_digest="0" * 64,
                    decision="ACCEPTED",
                    response={
                        "project_id": "proj_meta",
                        "environment": "prod",
                        "job_id": job_id,
                        "trigger_id": "tr_meta_1",
                        "crawl_run_id": run_id,
                        "decision": "ACCEPTED",
                    },
                )
            )
            conn.execute(
                crawl_run.insert().values(
                    id=run_id,
                    trigger_id="tr_meta_1",
                    runtime_run_id=ctrl_id,
                    snapshot={
                        "project_id": "proj_meta",
                        "job_id": job_id,
                        "job_revision": 1,
                        "entry": "books",
                        "spider_kind": "Spider",
                        "recovery_mode": "none",
                        "parameters": {"threads": 4},
                        "release": {
                            "id": "rel_meta_1",
                            "git_sha": "a" * 40,
                            "image_digest": "sha256:" + "b" * 64,
                            "framework_version": CURRENT_STRIDER_VERSION,
                        },
                        "deployment": {
                            "id": "dep_meta_prod",
                            "environment": "prod",
                            "backend": "local",
                        },
                    },
                    acceptance_status="PENDING",
                )
            )
            conn.execute(
                execution.insert().values(
                    id=exec_id,
                    crawl_run_id=run_id,
                    control_run_id=ctrl_id,
                    role="worker",
                    slot=0,
                    attempt=1,
                    control_ref="ctrl-local",
                    namespace="proj_meta:prod:rel_meta_1:local:dep_meta_prod",
                    desired_state="RUN",
                    control_status="running",
                    activation_stage="activated",
                    owner_epoch=1,
                    exit_status="PENDING",
                    evidence_status="PENDING",
                    observed_at=now,
                )
            )
            conn.execute(
                dispatch_outbox.insert().values(
                    id="start_meta_1",
                    execution_id=exec_id,
                    action="START",
                    request_digest="e" * 64,
                    phase="CONFIRMED",
                )
            )
            conn.execute(
                resource_claim.insert().values(
                    resource_key=job_slot(job_id),
                    crawl_run_id=run_id,
                    generation=1,
                    reason="START",
                )
            )
            adm_sess = access.authenticate(conn, f"Bearer {toks['adm']}", "member.revoke")
            access.set_role(conn, adm_sess, "proj_meta", "prod", ctx["dev_id"], None)

        page_resp = client.get(
            "/api/v1/projects/proj_meta/jobs?environment=prod",
            headers=_hdr(toks["op"]),
        )
        assert page_resp.status_code == 200
        page = page_resp.get_json()
        assert page["can_edit_metadata"] is True
        assert page["can_stop"] is True
        item = page["jobs"][0]
        assert item["revision"] == 1
        assert item["metadata_revision"] == 2
        assert item["display_name"] == "图书类目日更 V2"
        assert item["owner"] == {
            "account_id": ctx["dev_id"],
            "username": "meta_dev",
            "active_in_scope": False,
        }
        assert item["active_run"]["crawl_run_id"] == run_id
        assert item["active_run"]["control_status"] == "running"
        assert item["active_run"]["actions"]["stop"]["enabled"] is True
        assert item["last_run"]["crawl_run_id"] == run_id

        # 8. 保留原已撤权负责人同时修改其他业务元数据应成功（不触发 400 invalid_owner），但改指其他外部账号仍拒绝
        keep_revoked_owner = client.patch(
            f"/api/v1/jobs/{job_id}/metadata",
            json={
                "expected_metadata_revision": 2,
                "owner_account_id": ctx["dev_id"],
                "description": "负责人撤权后仍可更新描述",
            },
            headers=_hdr(toks["op"]),
        )
        assert keep_revoked_owner.status_code == 200
        assert keep_revoked_owner.get_json()["metadata_revision"] == 3
        bad_new_owner = client.patch(
            f"/api/v1/jobs/{job_id}/metadata",
            json={"expected_metadata_revision": 3, "owner_account_id": ctx["outsider_id"]},
            headers=_hdr(toks["op"]),
        )
        assert bad_new_owner.status_code == 400
        assert bad_new_owner.get_json()["error"] == "invalid_owner"

        # 8b. 跨环境隔离：若历史运行快照属于 prod 而作业被迁至 test，test 环境视角绝不泄露 prod 的 active_run/last_run
        with engine.begin() as conn:
            conn.execute(
                job.update().where(job.c.id == job_id).values(deployment_id="dep_meta_test")
            )
        cross_env = client.get(
            "/api/v1/projects/proj_meta/jobs?environment=test",
            headers=_hdr(toks["vw"]),
        )
        assert cross_env.status_code == 200
        moved = next(j for j in cross_env.get_json()["jobs"] if j["job_id"] == job_id)
        assert moved["active_run"] is None
        assert moved["last_run"] is None
        with engine.begin() as conn:
            conn.execute(
                job.update().where(job.c.id == job_id).values(deployment_id="dep_meta_prod")
            )

        # 9. 释放 job_slot 后，active_run 变为 None，last_run 仍保留最近终态摘要
        with engine.begin() as conn:
            conn.execute(
                resource_claim.update()
                .where(resource_claim.c.resource_key == job_slot(job_id))
                .values(crawl_run_id=None, reason=None)
            )
            conn.execute(
                execution.update()
                .where(execution.c.id == exec_id)
                .values(control_status="succeeded", exit_status="VERIFIED", exit_code=0)
            )
            conn.execute(
                crawl_run.update()
                .where(crawl_run.c.id == run_id)
                .values(acceptance_status="PASSED")
            )
        after_resp = client.get(
            "/api/v1/projects/proj_meta/jobs?environment=prod",
            headers=_hdr(toks["op"]),
        )
        after_item = after_resp.get_json()["jobs"][0]
        assert after_item["active_run"] is None
        assert after_item["last_run"]["acceptance_status"] == "PASSED"

        # 9. developer 在 test 环境可以创建作业并编辑业务元数据
        dev_create = client.post(
            "/api/v1/jobs",
            json={
                "project_id": "proj_meta",
                "environment": "test",
                "entry": "books",
                "expected_default_revision": 1,
                "display_name": "测试环境图书爬虫",
            },
            headers=_hdr(toks["dev"]),
        )
        assert dev_create.status_code == 201
        test_job_id = dev_create.get_json()["job_id"]
        assert (
            client.patch(
                f"/api/v1/jobs/{test_job_id}/metadata",
                json={"expected_metadata_revision": 1, "tags": ["测试"]},
                headers=_hdr(toks["dev"]),
            ).status_code
            == 200
        )


def test_healthz_requires_current_schema_revision(tmp_path: Path):
    from strider_console.db import PLATFORM_SCHEMA_REVISION

    engine = make_sqlite_engine(tmp_path / "health.db")
    with engine.begin() as conn:
        conn.execute(sa.text("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL)"))
        conn.execute(sa.text("INSERT INTO alembic_version (version_num) VALUES ('0018')"))

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        old = client.get("/healthz")
        assert old.status_code == 503
        assert old.get_json() == {"database": "migration_required", "revision": "0018"}

        with engine.begin() as conn:
            conn.execute(sa.text("UPDATE alembic_version SET version_num = '0019'"))
        pre_rollup = client.get("/healthz")
        assert pre_rollup.status_code == 503
        assert pre_rollup.get_json() == {"database": "migration_required", "revision": "0019"}

        with engine.begin() as conn:
            conn.execute(sa.text("UPDATE alembic_version SET version_num = '0020'"))
        pre_clock = client.get("/healthz")
        assert pre_clock.status_code == 503
        assert pre_clock.get_json() == {"database": "migration_required", "revision": "0020"}

        with engine.begin() as conn:
            conn.execute(
                sa.text("UPDATE alembic_version SET version_num = :revision"),
                {"revision": PLATFORM_SCHEMA_REVISION},
            )
        ok = client.get("/healthz")
        assert ok.status_code == 200
        assert ok.get_json() == {"database": "ok", "revision": PLATFORM_SCHEMA_REVISION}

"""生产治理中心与批量计划运维回归测试（WP42–WP44）：
1. WP42: 项目级操作审计日志 API（RBAC 最小权限、默认过滤只读噪声、多维筛选、游标分页、防跨项目/账号枚举、端点长度 <= 32）。
2. WP43: 告警与通知投递中心 API（活跃/已恢复告警排序、三态通知投递与 24h DB 侧精确统计、作用域隔离）。
3. WP44: 受控作业批量暂停/恢复定时计划 API（RBAC、乐观锁修订冲突、跨项目隔离、无计划/过期单次计划安全跳过、审计追踪）。
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.models import (
    alert_notification,
    alert_state,
    audit_log,
    deployment,
    job,
    project,
    release,
    schedule,
)
from strider_console.services import access
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_GOV = """apiVersion: strider.console/v1
project: proj_gov
framework:
  name: strider
  version: "1.0.0a2+st402.1"
entries:
  - name: sync_script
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


def _setup_gov_env(tmp_path: Path):
    engine = make_sqlite_engine(tmp_path / "gov.db")
    now = datetime.now(UTC).replace(tzinfo=None)
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="proj_gov", repository="https://example.com/gov.git"))
        conn.execute(project.insert().values(id="proj_other", repository="https://example.com/other.git"))
        conn.execute(
            release.insert().values(
                id="rel_gov",
                project_id="proj_gov",
                git_sha="1" * 40,
                image_digest="sha256:" + "a" * 64,
                lock_digest="sha256:" + "b" * 64,
                manifest=MANIFEST_GOV,
                registry={"sync_script": "gov_pkg._entries:build_sync"},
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
                manifest=MANIFEST_GOV.replace("proj_gov", "proj_other"),
                registry={"sync_script": "other_pkg._entries:build_sync"},
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True},
            )
        )
        for dep_id, pid, rel_id, env in (
            ("dep_gov_prod", "proj_gov", "rel_gov", "prod"),
            ("dep_gov_test", "proj_gov", "rel_gov", "test"),
            ("dep_other_prod", "proj_other", "rel_other", "prod"),
        ):
            conn.execute(
                deployment.insert().values(
                    id=dep_id,
                    project_id=pid,
                    release_id=rel_id,
                    environment=env,
                    pool="default",
                    control_ref=f"ctrl-{env}",
                    namespace=f"{pid}:{env}:{rel_id}:default:{dep_id}",
                    config_revision="cfg-1",
                    binding_revision="bind-1",
                    bindings={},
                    readiness={"ready": True, "backend": "local"},
                )
            )
        for jid, pid, dep_id, name in (
            ("job_cron_1", "proj_gov", "dep_gov_prod", "定时任务一"),
            ("job_cron_2", "proj_gov", "dep_gov_prod", "定时任务二"),
            ("job_date_expired", "proj_gov", "dep_gov_prod", "过期单次任务"),
            ("job_no_sched", "proj_gov", "dep_gov_prod", "无计划任务"),
            ("job_test_1", "proj_gov", "dep_gov_test", "测试环境任务"),
            ("job_other_1", "proj_other", "dep_other_prod", "他项目任务"),
        ):
            conn.execute(
                job.insert().values(
                    id=jid,
                    project_id=pid,
                    deployment_id=dep_id,
                    revision=1,
                    entry="sync_script",
                    display_name=name,
                    parameters={},
                    mutex_rules={"overlap": "SKIP"},
                    acceptance_rules={},
                    recovery_mode="none",
                )
            )

        # 定时计划：cron_1 启用、cron_2 已暂停、date_expired 为过去时刻单次计划、test_1 启用、other_1 启用
        conn.execute(
            schedule.insert().values(
                [
                    {
                        "id": "sch_1",
                        "job_id": "job_cron_1",
                        "revision": 2,
                        "environment": "prod",
                        "kind": "cron",
                        "cron": "0 * * * *",
                        "run_at": None,
                        "timezone": "UTC",
                        "catch_up_minutes": 30,
                        "enabled": True,
                        "pause_reason": None,
                        "next_at": now + timedelta(hours=1),
                    },
                    {
                        "id": "sch_2",
                        "job_id": "job_cron_2",
                        "revision": 1,
                        "environment": "prod",
                        "kind": "cron",
                        "cron": "30 * * * *",
                        "run_at": None,
                        "timezone": "UTC",
                        "catch_up_minutes": 30,
                        "enabled": False,
                        "pause_reason": "上游维护",
                        "next_at": None,
                    },
                    {
                        "id": "sch_3",
                        "job_id": "job_date_expired",
                        "revision": 1,
                        "environment": "prod",
                        "kind": "date",
                        "cron": None,
                        "run_at": now - timedelta(hours=2),
                        "timezone": "UTC",
                        "catch_up_minutes": 0,
                        "enabled": False,
                        "pause_reason": "手动暂停",
                        "next_at": None,
                    },
                    {
                        "id": "sch_test",
                        "job_id": "job_test_1",
                        "revision": 1,
                        "environment": "test",
                        "kind": "cron",
                        "cron": "0 * * * *",
                        "run_at": None,
                        "timezone": "UTC",
                        "catch_up_minutes": 30,
                        "enabled": True,
                        "pause_reason": None,
                        "next_at": now + timedelta(hours=1),
                    },
                    {
                        "id": "sch_other",
                        "job_id": "job_other_1",
                        "revision": 1,
                        "environment": "prod",
                        "kind": "cron",
                        "cron": "0 * * * *",
                        "run_at": None,
                        "timezone": "UTC",
                        "catch_up_minutes": 30,
                        "enabled": True,
                        "pause_reason": None,
                        "next_at": now + timedelta(hours=1),
                    },
                ]
            )
        )

        adm_id = access.create_account(
            conn, "gov_adm", "AdminPass_12345678!", [("proj_gov", "prod"), ("proj_gov", "test")]
        )
        op_id = access.create_account(conn, "gov_op", "OperPass_123456789!")
        dev_id = access.create_account(conn, "gov_dev", "DevelPass_12345678!")
        vw_id = access.create_account(conn, "gov_vw", "ViewPass_123456789!")
        access.create_account(conn, "gov_out", "OutsPass_123456789!", [("proj_other", "prod")])

        adm_tok = access.login(conn, "gov_adm", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "proj_gov", "prod", op_id, "operator")
        access.set_role(conn, adm_sess, "proj_gov", "prod", dev_id, "developer")
        access.set_role(conn, adm_sess, "proj_gov", "test", dev_id, "developer")
        access.set_role(conn, adm_sess, "proj_gov", "prod", vw_id, "viewer")

        tokens = {
            "admin": adm_tok,
            "operator": access.login(conn, "gov_op", "OperPass_123456789!")["access_token"],
            "developer": access.login(conn, "gov_dev", "DevelPass_12345678!")["access_token"],
            "viewer": access.login(conn, "gov_vw", "ViewPass_123456789!")["access_token"],
            "outsider": access.login(conn, "gov_out", "OutsPass_123456789!")["access_token"],
        }
        user_ids = {"admin": adm_id, "operator": op_id, "developer": dev_id, "viewer": vw_id}
    return engine, tokens, user_ids


def test_wp42_43_44_endpoint_names_under_mysql_32_char_limit(tmp_path: Path):
    engine, tokens, _uids = _setup_gov_env(tmp_path)
    with patch("strider_console.api.platform_engine", return_value=engine):
        app = create_app()
        target_rules = [
            r.endpoint
            for r in app.url_map.iter_rules()
            if r.rule
            in (
                "/api/v1/projects/<project_id>/audits",
                "/api/v1/projects/<project_id>/alerts",
                "/api/v1/projects/<project_id>/jobs/schedules/batch",
            )
        ]
        assert set(target_rules) == {
            "access.gov.audits",
            "access.gov.alerts",
            "access.schedules.batch_toggle",
        }
        assert all(len(ep) <= 32 for ep in target_rules), target_rules

        client = app.test_client()
        assert client.get("/api/v1/projects/proj_gov/audits?environment=prod").status_code == 401
        assert client.get("/api/v1/projects/proj_gov/alerts?environment=prod").status_code == 401
        assert (
            client.get(
                "/api/v1/projects/proj_gov/audits?environment=unknown_env",
                headers={"Authorization": f"Bearer {tokens['operator']}"},
            ).status_code
            == 404
        )
        assert (
            client.post(
                "/api/v1/projects/proj_gov/jobs/schedules/batch",
                json={"environment": "unknown_env", "enabled": False, "job_ids": ["job_cron_1"]},
                headers={"Authorization": f"Bearer {tokens['operator']}"},
            ).status_code
            == 404
        )
    with engine.connect() as conn:
        actions = conn.scalars(sa.select(audit_log.c.action)).all()
        assert all(len(a) <= 32 for a in actions), actions


def test_wp42_project_audit_log_rbac_filtering_and_pagination(tmp_path: Path):
    engine, tokens, uids = _setup_gov_env(tmp_path)
    now = datetime.now(UTC).replace(tzinfo=None)

    with engine.begin() as conn:
        # 写入各类审计记录：变更动作、拒绝记录、只读噪声、跨环境与跨项目记录
        conn.execute(
            audit_log.insert().values(
                [
                    {
                        "action": "run.start",
                        "account_id": uids["operator"],
                        "project_id": "proj_gov",
                        "environment": "prod",
                        "object_id": "job_cron_1",
                        "role": "operator",
                        "decision": "ALLOW",
                        "reason": "role_permits",
                        "result": "accepted",
                        "created_at": now - timedelta(minutes=30),
                    },
                    {
                        "action": "run.stop",
                        "account_id": uids["viewer"],
                        "project_id": "proj_gov",
                        "environment": "prod",
                        "object_id": "run_x1",
                        "role": "viewer",
                        "decision": "DENY",
                        "reason": "role_forbidden",
                        "result": "denied",
                        "created_at": now - timedelta(minutes=20),
                    },
                    {
                        "action": "run.list",
                        "account_id": uids["viewer"],
                        "project_id": "proj_gov",
                        "environment": "prod",
                        "object_id": "proj_gov",
                        "role": "viewer",
                        "decision": "ALLOW",
                        "reason": "role_permits",
                        "result": "read",
                        "created_at": now - timedelta(minutes=15),
                    },
                    {
                        "action": "schedule.write",
                        "account_id": uids["operator"],
                        "project_id": "proj_gov",
                        "environment": "prod",
                        "object_id": "job_cron_1",
                        "role": "operator",
                        "decision": "ALLOW",
                        "reason": "role_permits",
                        "result": "paused",
                        "created_at": now - timedelta(minutes=10),
                    },
                    {
                        "action": "run.start",
                        "account_id": uids["operator"],
                        "project_id": "proj_gov",
                        "environment": "test",
                        "object_id": "job_test_1",
                        "role": "operator",
                        "decision": "ALLOW",
                        "reason": "role_permits",
                        "result": "accepted",
                        "created_at": now - timedelta(minutes=5),
                    },
                    {
                        "action": "run.start",
                        "account_id": uids["operator"],
                        "project_id": "proj_other",
                        "environment": "prod",
                        "object_id": "job_other_1",
                        "role": "operator",
                        "decision": "ALLOW",
                        "reason": "role_permits",
                        "result": "accepted",
                        "created_at": now - timedelta(minutes=5),
                    },
                ]
            )
        )

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        # RBAC：viewer/developer 403，非成员 404，operator/admin 200
        assert (
            client.get(
                "/api/v1/projects/proj_gov/audits?environment=prod",
                headers={"Authorization": f"Bearer {tokens['viewer']}"},
            ).status_code
            == 403
        )
        assert (
            client.get(
                "/api/v1/projects/proj_gov/audits?environment=prod",
                headers={"Authorization": f"Bearer {tokens['developer']}"},
            ).status_code
            == 403
        )
        assert (
            client.get(
                "/api/v1/projects/proj_gov/audits?environment=prod",
                headers={"Authorization": f"Bearer {tokens['outsider']}"},
            ).status_code
            == 404
        )
        res_adm = client.get(
            "/api/v1/projects/proj_gov/audits?environment=prod",
            headers={"Authorization": f"Bearer {tokens['admin']}"},
        )
        assert res_adm.status_code == 200
        assert res_adm.headers.get("Cache-Control") == "private, no-store"

        # 默认过滤 ALLOW 只读噪声（run.list / audit.read），但保留 DENY 越权探测（P2 #3），且不含 test 与 proj_other
        res_op = client.get(
            "/api/v1/projects/proj_gov/audits?environment=prod&limit=2",
            headers={"Authorization": f"Bearer {tokens['operator']}"},
        )
        assert res_op.status_code == 200
        page1 = res_op.get_json()
        assert len(page1["items"]) == 2
        assert page1["has_more"] is True
        assert all(
            not (i["decision"] == "ALLOW" and i["action"] in ("run.list", "audit.read"))
            for i in page1["items"]
        )
        assert any(i["decision"] == "DENY" and i["action"] == "audit.read" for i in page1["items"])
        assert all(i["object_id"] not in ("job_test_1", "job_other_1") for i in page1["items"])

        # 游标翻页
        res_p2 = client.get(
            f"/api/v1/projects/proj_gov/audits?environment=prod&limit=2&cursor={page1['next_cursor']}",
            headers={"Authorization": f"Bearer {tokens['operator']}"},
        )
        assert res_p2.status_code == 200
        p2_ids = {i["id"] for i in res_p2.get_json()["items"]}
        p1_ids = {i["id"] for i in page1["items"]}
        assert p1_ids.isdisjoint(p2_ids)

        # 按决策 + 操作人筛选：必须同时包含 run.stop 与此前 gov_vw 触发的 audit.read 越权 DENY 记录（P2 #3 回归）
        res_deny = client.get(
            "/api/v1/projects/proj_gov/audits?environment=prod&decision=DENY&actor=gov_vw",
            headers={"Authorization": f"Bearer {tokens['operator']}"},
        )
        assert res_deny.status_code == 200
        deny_items = res_deny.get_json()["items"]
        assert {i["action"] for i in deny_items} == {"run.stop", "audit.read"}
        assert all(i["actor_username"] == "gov_vw" for i in deny_items)

        # P2 #4 回归：超过有符号 BIGINT 上限（2**63 - 1）的游标返回 400 invalid_cursor 而非 500
        res_big_cursor = client.get(
            "/api/v1/projects/proj_gov/audits?environment=prod&cursor=9999999999999999999",
            headers={"Authorization": f"Bearer {tokens['operator']}"},
        )
        assert res_big_cursor.status_code == 400
        assert res_big_cursor.get_json() == {"error": "invalid_cursor"}

        # P1 #2 回归：operator 无法借 member.grant DENY 反查跨项目账号用户名，且非成员动作 node.drain 不得误解析 usr_*
        with engine.connect() as conn:
            out_uid = conn.scalar(sa.select(sa.table("account", sa.column("id"), sa.column("username")).c.id).where(sa.column("username") == "gov_out"))
        with engine.begin() as conn:
            conn.execute(
                audit_log.insert().values(
                    [
                        {
                            "action": "member.grant",
                            "account_id": uids["operator"],
                            "project_id": "proj_gov",
                            "environment": "prod",
                            "object_id": out_uid,
                            "role": "operator",
                            "decision": "DENY",
                            "reason": "role_forbidden",
                            "result": "denied",
                            "created_at": now - timedelta(minutes=2),
                        },
                        {
                            "action": "node.drain",
                            "account_id": uids["operator"],
                            "project_id": "proj_gov",
                            "environment": "prod",
                            "object_id": out_uid,
                            "role": "operator",
                            "decision": "ALLOW",
                            "reason": "role_permits",
                            "result": "rejected",
                            "created_at": now - timedelta(minutes=1),
                        },
                    ]
                )
            )
        res_oracle = client.get(
            "/api/v1/projects/proj_gov/audits?environment=prod&action=member.grant",
            headers={"Authorization": f"Bearer {tokens['operator']}"},
        )
        assert res_oracle.status_code == 200
        oracle_item = next(i for i in res_oracle.get_json()["items"] if i["object_id"] == out_uid)
        assert oracle_item["object_username"] is None

        res_node_adm = client.get(
            "/api/v1/projects/proj_gov/audits?environment=prod&action=node.drain",
            headers={"Authorization": f"Bearer {tokens['admin']}"},
        )
        assert res_node_adm.status_code == 200
        node_item = next(i for i in res_node_adm.get_json()["items"] if i["object_id"] == out_uid)
        assert node_item["object_username"] is None

        # 显式 include_reads=true 可检索只读记录
        res_reads = client.get(
            "/api/v1/projects/proj_gov/audits?environment=prod&include_reads=true",
            headers={"Authorization": f"Bearer {tokens['operator']}"},
        )
        assert any(i["action"] == "run.list" for i in res_reads.get_json()["items"])

        # 未知用户名返回空页不报错；非法参数返回 400
        res_no_user = client.get(
            "/api/v1/projects/proj_gov/audits?environment=prod&actor=no_such_user",
            headers={"Authorization": f"Bearer {tokens['operator']}"},
        )
        assert res_no_user.status_code == 200 and res_no_user.get_json()["items"] == []
        assert (
            client.get(
                "/api/v1/projects/proj_gov/audits?environment=prod&decision=INVALID",
                headers={"Authorization": f"Bearer {tokens['operator']}"},
            ).status_code
            == 400
        )


def test_wp43_alerts_and_notifications_center(tmp_path: Path):
    engine, tokens, _uids = _setup_gov_env(tmp_path)
    now = datetime.now(UTC).replace(tzinfo=None)

    with engine.begin() as conn:
        conn.execute(
            alert_state.insert().values(
                [
                    {
                        "job_id": "job_cron_1",
                        "environment": "prod",
                        "conditions": {
                            "session_manual_intervention_required": {
                                "schema_version": 2,
                                "generation": 3,
                                "active": True,
                                "starts_at": (now - timedelta(minutes=20)).isoformat() + "Z",
                                "resolved_at": None,
                                "payload": {
                                    "project_id": "proj_gov",
                                    "crawl_run_id": "run_al_1",
                                    "confirmed_facts": "共享会话触发风控闸门",
                                },
                            },
                            "run_failed": {
                                "schema_version": 2,
                                "generation": 2,
                                "active": False,
                                "starts_at": (now - timedelta(hours=4)).isoformat() + "Z",
                                "resolved_at": (now - timedelta(hours=3)).isoformat() + "Z",
                                "payload": {
                                    "project_id": "proj_gov",
                                    "crawl_run_id": "run_al_old",
                                    "confirmed_facts": "历史失败已恢复",
                                },
                            },
                        },
                    },
                    {
                        "job_id": "job_cron_2",
                        "environment": "prod",
                        "conditions": {
                            "node_helper_errors": {
                                "schema_version": 2,
                                "generation": 1,
                                "active": True,
                                "starts_at": (now - timedelta(minutes=10)).isoformat() + "Z",
                                "resolved_at": None,
                                "payload": {
                                    "project_id": "proj_gov",
                                    "crawl_run_id": "run_al_2",
                                    "confirmed_facts": "Node Helper 超时",
                                },
                            }
                        },
                    },
                    # 跨项目告警，绝不得泄漏
                    {
                        "job_id": "job_other_1",
                        "environment": "prod",
                        "conditions": {
                            "run_failed": {
                                "schema_version": 2,
                                "generation": 1,
                                "active": True,
                                "starts_at": (now - timedelta(minutes=5)).isoformat() + "Z",
                                "resolved_at": None,
                                "payload": {
                                    "project_id": "proj_other",
                                    "crawl_run_id": "run_other_secret",
                                },
                            }
                        },
                    },
                ]
            )
        )
        conn.execute(
            alert_notification.insert().values(
                [
                    {
                        "job_id": "job_cron_1",
                        "environment": "prod",
                        "reason": "session_manual_intervention_required",
                        "payload": {"project_id": "proj_gov", "transition": "firing", "crawl_run_id": "run_al_1"},
                        "attempts": 2,
                        "retry_at": now + timedelta(seconds=30),
                        "sent_at": None,
                    },
                    {
                        "job_id": "job_cron_2",
                        "environment": "prod",
                        "reason": "node_helper_errors",
                        "payload": {"project_id": "proj_gov", "transition": "firing", "crawl_run_id": "run_al_2"},
                        "attempts": 0,
                        "retry_at": now,
                        "sent_at": None,
                    },
                    {
                        "job_id": "job_cron_1",
                        "environment": "prod",
                        "reason": "run_failed",
                        "payload": {"project_id": "proj_gov", "transition": "resolved", "crawl_run_id": "run_al_old"},
                        "attempts": 1,
                        "retry_at": now - timedelta(hours=3),
                        "sent_at": now - timedelta(hours=3),
                    },
                    # 48 小时前的已送达记录，不计入 sent_notifications_24h
                    {
                        "job_id": "job_cron_1",
                        "environment": "prod",
                        "reason": "run_failed",
                        "payload": {"project_id": "proj_gov", "transition": "firing", "crawl_run_id": "run_al_48h"},
                        "attempts": 1,
                        "retry_at": now - timedelta(hours=48),
                        "sent_at": now - timedelta(hours=48),
                    },
                    # 跨项目通知，绝不得泄漏
                    {
                        "job_id": "job_other_1",
                        "environment": "prod",
                        "reason": "run_failed",
                        "payload": {"project_id": "proj_other", "transition": "firing", "crawl_run_id": "run_other_secret"},
                        "attempts": 0,
                        "retry_at": now,
                        "sent_at": None,
                    },
                ]
            )
        )

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        res_vw = client.get(
            "/api/v1/projects/proj_gov/alerts?environment=prod",
            headers={"Authorization": f"Bearer {tokens['viewer']}"},
        )
        res_active = client.get(
            "/api/v1/projects/proj_gov/alerts?environment=prod&state=active",
            headers={"Authorization": f"Bearer {tokens['operator']}"},
        )
        res_out = client.get(
            "/api/v1/projects/proj_gov/alerts?environment=prod",
            headers={"Authorization": f"Bearer {tokens['outsider']}"},
        )

    assert res_vw.status_code == 200
    assert res_vw.headers.get("Cache-Control") == "private, no-store"
    body = res_vw.get_json()
    assert body["can_read_audits"] is False
    assert body["summary"] == {
        "active_alerts_count": 2,
        "critical_active_count": 1,
        "pending_notifications_count": 1,
        "retrying_notifications_count": 1,
        "sent_notifications_24h": 1,
    }
    # 排序：严重活跃 -> 普通活跃 -> 已恢复
    assert [(a["reason"], a["active"]) for a in body["alerts"]] == [
        ("session_manual_intervention_required", True),
        ("node_helper_errors", True),
        ("run_failed", False),
    ]
    assert all(a["job_id"] != "job_other_1" for a in body["alerts"])
    assert all(n["job_id"] != "job_other_1" for n in body["notifications"])
    assert {n["delivery_state"] for n in body["notifications"]} == {"retrying", "pending", "sent"}

    assert res_active.status_code == 200
    assert res_active.get_json()["can_read_audits"] is True
    assert len(res_active.get_json()["alerts"]) == 2
    assert res_out.status_code == 404


def test_wp44_batch_schedule_pause_resume_concurrency_and_isolation(tmp_path: Path):
    engine, tokens, _uids = _setup_gov_env(tmp_path)

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()

        # RBAC：viewer 403，developer 在 prod 403 但在 test 200
        assert (
            client.post(
                "/api/v1/projects/proj_gov/jobs/schedules/batch",
                json={"environment": "prod", "enabled": False, "job_ids": ["job_cron_1"]},
                headers={"Authorization": f"Bearer {tokens['viewer']}"},
            ).status_code
            == 403
        )
        assert (
            client.post(
                "/api/v1/projects/proj_gov/jobs/schedules/batch",
                json={"environment": "prod", "enabled": False, "job_ids": ["job_cron_1"]},
                headers={"Authorization": f"Bearer {tokens['developer']}"},
            ).status_code
            == 403
        )
        res_dev_test = client.post(
            "/api/v1/projects/proj_gov/jobs/schedules/batch",
            json={"environment": "test", "enabled": False, "job_ids": ["job_test_1"], "pause_reason": "测试联调"},
            headers={"Authorization": f"Bearer {tokens['developer']}"},
        )
        assert res_dev_test.status_code == 200
        assert res_dev_test.get_json()["summary"]["updated"] == 1

        # 批量暂停：混合合法更新、已暂停同原因（unchanged）、无计划（skipped）、跨项目越界（not_in_scope）与修订冲突
        res_pause = client.post(
            "/api/v1/projects/proj_gov/jobs/schedules/batch",
            json={
                "environment": "prod",
                "enabled": False,
                "pause_reason": "上游维护",
                "job_ids": ["job_cron_1", "job_cron_2", "job_no_sched", "job_other_1", "job_date_expired"],
                "expected_revisions": {
                    "job_cron_1": 2,
                    "job_date_expired": 99,  # 故意冲突
                },
            },
            headers={"Authorization": f"Bearer {tokens['operator']}"},
        )
        assert res_pause.status_code == 200, res_pause.get_json()
        pbody = res_pause.get_json()
        assert pbody["summary"] == {
            "requested": 5,
            "updated": 1,
            "unchanged": 1,
            "skipped": 2,
            "conflict": 1,
        }
        by_job = {r["job_id"]: r for r in pbody["results"]}
        assert by_job["job_cron_1"]["status"] == "updated"
        assert by_job["job_cron_1"]["revision"] == 3
        assert by_job["job_cron_1"]["next_at"] is None
        assert by_job["job_cron_2"]["status"] == "unchanged"
        assert by_job["job_no_sched"] == {"job_id": "job_no_sched", "status": "skipped", "reason": "no_schedule"}
        assert by_job["job_other_1"] == {"job_id": "job_other_1", "status": "skipped", "reason": "not_in_scope"}
        assert by_job["job_date_expired"]["status"] == "conflict"
        assert by_job["job_date_expired"]["current_revision"] == 1

        # 确认跨项目作业 job_other_1 未被改动
        with engine.connect() as conn:
            assert conn.scalar(sa.select(schedule.c.enabled).where(schedule.c.job_id == "job_other_1")) is True

        # 批量恢复：cron_1 与 cron_2 恢复并重算 next_at，过期单次任务 date_expired 安全跳过 schedule_in_past
        res_resume = client.post(
            "/api/v1/projects/proj_gov/jobs/schedules/batch",
            json={
                "environment": "prod",
                "enabled": True,
                "job_ids": ["job_cron_1", "job_cron_2", "job_date_expired"],
            },
            headers={"Authorization": f"Bearer {tokens['operator']}"},
        )
        assert res_resume.status_code == 200, res_resume.get_json()
        rbody = res_resume.get_json()
        assert rbody["summary"] == {
            "requested": 3,
            "updated": 2,
            "unchanged": 0,
            "skipped": 1,
            "conflict": 0,
        }
        r_by_job = {r["job_id"]: r for r in rbody["results"]}
        assert r_by_job["job_cron_1"]["status"] == "updated" and r_by_job["job_cron_1"]["next_at"] is not None
        assert r_by_job["job_cron_2"]["status"] == "updated" and r_by_job["job_cron_2"]["pause_reason"] is None
        assert r_by_job["job_date_expired"] == {
            "job_id": "job_date_expired",
            "status": "skipped",
            "reason": "schedule_in_past",
        }

        # 参数校验：恢复时附带 pause_reason 返回 400；空列表或 >50 返回 400
        assert (
            client.post(
                "/api/v1/projects/proj_gov/jobs/schedules/batch",
                json={"environment": "prod", "enabled": True, "job_ids": ["job_cron_1"], "pause_reason": "x"},
                headers={"Authorization": f"Bearer {tokens['operator']}"},
            ).status_code
            == 400
        )
        assert (
            client.post(
                "/api/v1/projects/proj_gov/jobs/schedules/batch",
                json={"environment": "prod", "enabled": False, "job_ids": []},
                headers={"Authorization": f"Bearer {tokens['operator']}"},
            ).status_code
            == 400
        )

        # 验证批量操作已在 WP42 审计日志中可检索
        res_audits = client.get(
            "/api/v1/projects/proj_gov/audits?environment=prod&action=schedule.write",
            headers={"Authorization": f"Bearer {tokens['operator']}"},
        )
        assert res_audits.status_code == 200
        results_seen = [i["result"] for i in res_audits.get_json()["items"]]
        assert "batch_pause:1/5" in results_seen
        assert "batch_resume:2/3" in results_seen


def test_alembic_0018_widen_alert_notification_reason_roundtrip_and_guard(tmp_path: Path):
    """0018 迁移往返 + 所有声明告警原因长度 <= 64 门禁 + MySQL 8 离线 SQL 校验。"""
    import importlib.util
    import subprocess
    import sys

    from alembic.config import Config
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from alembic.script import ScriptDirectory
    from strider_console.services import alerts as alerts_svc

    repo_root = Path(__file__).resolve().parents[2]
    cfg = Config(str(repo_root / "backend" / "alembic.ini"))
    cfg.set_main_option("script_location", str(repo_root / "backend" / "migrations"))
    scripts = ScriptDirectory.from_config(cfg)
    assert scripts.get_heads() == ["0019"]
    rev = scripts.get_revision("0018")
    assert rev is not None and rev.down_revision == "0017"

    # 门禁：所有声明的告警原因码必须满足 VARCHAR(64) 上限
    all_reasons = (
        set(alerts_svc._ALERT_SEVERITY)
        | set(alerts_svc._ALERT_STAGE)
        | set(alerts_svc._ALERT_NEXT_STEPS)
        | set(alerts_svc.SCRIPT_STAGE_ALERT_REASONS)
    )
    assert "session_manual_intervention_required" in all_reasons
    assert all(len(r) <= 64 for r in all_reasons), all_reasons

    # 在真实 SQLite 表上验证 0018（含 36 字符数据）-> 0017 降级截断 -> 0018 升级往返
    mod_path = repo_root / "backend" / "migrations" / "versions" / "0018_widen_alert_notification_reason.py"
    spec = importlib.util.spec_from_file_location("mig_0018", mod_path)
    assert spec and spec.loader
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)

    engine = make_sqlite_engine(tmp_path / "mig0018.db")
    now = datetime.now(UTC).replace(tzinfo=None)
    with engine.begin() as conn:
        conn.execute(
            alert_notification.insert().values(
                job_id="job_1",
                environment="prod",
                reason="session_manual_intervention_required",
                payload={"project_id": "p1", "transition": "firing"},
                attempts=0,
                retry_at=now,
                sent_at=None,
            )
        )
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx):
            mig.downgrade()
        downgraded_reason = conn.scalar(sa.select(alert_notification.c.reason))
        assert downgraded_reason == "session_manual_intervention_requ" and len(downgraded_reason) == 32
        cols_after_down = {c["name"]: c for c in sa.inspect(conn).get_columns("alert_notification")}
        assert getattr(cols_after_down["reason"]["type"], "length", None) == 32

        with Operations.context(ctx):
            mig.upgrade()
        cols_after_up = {c["name"]: c for c in sa.inspect(conn).get_columns("alert_notification")}
        assert getattr(cols_after_up["reason"]["type"], "length", None) == 64

    proc = subprocess.run(
        [sys.executable, str(repo_root / "scripts" / "verify-mysql-migrations"), "--check-sql-offline"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr + proc.stdout
    assert "0017 -> 0018" in proc.stdout

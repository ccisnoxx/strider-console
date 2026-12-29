"""P2 / WP2 回归测试：cron/interval(fixed_rate)/date 三类定时计划的预览、保存、推进、单次自关闭与边界校验。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.models import (
    deployment,
    deployment_default,
    project,
    release,
    schedule,
    trigger_record,
)
from strider_console.scheduler import tick
from strider_console.services import access
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests.fixtures_settlement import observed_governance
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_YAML = f"""apiVersion: strider.console/v1
project: p2_sched
framework:
  name: strider
  version: {CURRENT_STRIDER_VERSION}
spiders:
  - name: books
    kind: Spider
    factory: p2_sched.workers:build_books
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


def _setup_sched_env(tmp_path: Path):
    engine = make_sqlite_engine(tmp_path / "sched.db")
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="p2_sched", repository="repo_sched"))
        conn.execute(
            release.insert().values(
                id="rel_s1",
                project_id="p2_sched",
                git_sha="a" * 40,
                image_digest="sha256:" + "b" * 64,
                lock_digest="sha256:" + "c" * 64,
                manifest=MANIFEST_YAML,
                registry={"books": "p2_sched.workers:build_books"},
                framework_version=CURRENT_STRIDER_VERSION,
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_s1",
                project_id="p2_sched",
                release_id="rel_s1",
                environment="prod",
                pool="local",
                control_ref="ctrl-local",
                namespace="p2_sched:prod:rel_s1:local:dep_s1",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={"app_redis": "r1", "app_mysql": "m1"},
                readiness={
                    "queue_governance": observed_governance("books"),
                    "ready": True,
                    "strict": True,
                    "backend": "local",
                    "sink_targets": {"books_sink": "books_tbl"},
                    "delivery": ["transactional"],
                    "resources": {
                        "app_redis": {"kind": "redis", "db": 0, "generation": 1},
                        "app_mysql": {"kind": "mysql", "db": "s_db"},
                    },
                },
            )
        )
        conn.execute(
            deployment_default.insert().values(
                project_id="p2_sched",
                environment="prod",
                deployment_id="dep_s1",
                revision=1,
            )
        )
        access.create_account(conn, "s_adm", "AdminPass_12345678!", [("p2_sched", "prod")])
        op_id = access.create_account(conn, "s_op", "OperPass_123456789!")
        adm_tok = access.login(conn, "s_adm", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "p2_sched", "prod", op_id, "operator")
        op_tok = access.login(conn, "s_op", "OperPass_123456789!")["access_token"]
    return engine, op_tok


def _hdr(tok: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {tok}"}


def test_interval_fixed_rate_preview_save_and_misfire_advance(tmp_path: Path):
    engine, op_tok = _setup_sched_env(tmp_path)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        job_id = client.post(
            "/api/v1/jobs",
            json={
                "project_id": "p2_sched",
                "environment": "prod",
                "entry": "books",
                "expected_default_revision": 1,
            },
            headers=_hdr(op_tok),
        ).get_json()["job_id"]

        # 1. 小于 60 秒或非 fixed_rate 拒绝
        assert (
            client.post(
                f"/api/v1/jobs/{job_id}/schedule/preview",
                json={"kind": "interval", "interval_seconds": 30, "timezone": "Asia/Shanghai"},
                headers=_hdr(op_tok),
            ).status_code
            == 400
        )
        assert (
            client.post(
                f"/api/v1/jobs/{job_id}/schedule/preview",
                json={
                    "kind": "interval",
                    "interval_seconds": 300,
                    "interval_mode": "fixed_delay",
                    "timezone": "Asia/Shanghai",
                },
                headers=_hdr(op_tok),
            ).status_code
            == 400
        )

        # 2. 合法 fixed_rate 预览返回 5 次等步长时刻
        prev = client.post(
            f"/api/v1/jobs/{job_id}/schedule/preview",
            json={
                "kind": "interval",
                "interval_seconds": 600,
                "interval_mode": "fixed_rate",
                "timezone": "Asia/Shanghai",
            },
            headers=_hdr(op_tok),
        )
        assert prev.status_code == 200
        pbody = prev.get_json()
        assert pbody["kind"] == "interval"
        assert len(pbody["times"]) == 5

        # 3. 保存 interval 计划
        saved = client.put(
            f"/api/v1/jobs/{job_id}/schedule",
            json={
                "expected_revision": 0,
                "kind": "interval",
                "interval_seconds": 600,
                "interval_mode": "fixed_rate",
                "timezone": "Asia/Shanghai",
                "catch_up_minutes": 15,
            },
            headers=_hdr(op_tok),
        )
        assert saved.status_code == 200
        sbody = saved.get_json()
        assert sbody["kind"] == "interval"
        assert sbody["interval_seconds"] == 600
        assert sbody["cron"] is None
        assert sbody["enabled"] is True

        # 4. 模拟停机 22 分钟：第 1 次 -22m 超过 15m（misfire_expired），第 2 次 -12m（misfire_superseded），第 3 次 -2m（ACCEPTED）
        past = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=22)
        with engine.begin() as conn:
            conn.execute(
                schedule.update().where(schedule.c.job_id == job_id).values(next_at=past)
            )
        results = tick(engine)
        assert len(results) == 3
        assert [(r["decision"], r.get("reason")) for r in results] == [
            ("SKIPPED", "misfire_expired"),
            ("SKIPPED", "misfire_superseded"),
            ("ACCEPTED", None),
        ]
        assert results[2]["schedule"]["kind"] == "interval"
        assert results[2]["schedule"]["interval_seconds"] == 600

        # 5. 作业列表投影同时返回 parameter_schema 与 interval 计划详情
        jpage = client.get(
            "/api/v1/projects/p2_sched/jobs?environment=prod",
            headers=_hdr(op_tok),
        ).get_json()
        jitem = jpage["jobs"][0]
        assert jitem["schedule"]["kind"] == "interval"
        assert jitem["parameter_schema"]["threads"]["type"] == "integer"


def test_date_schedule_preview_past_rejection_misfire_and_auto_disable(tmp_path: Path):
    engine, op_tok = _setup_sched_env(tmp_path)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        job_id = client.post(
            "/api/v1/jobs",
            json={
                "project_id": "p2_sched",
                "environment": "prod",
                "entry": "books",
                "expected_default_revision": 1,
            },
            headers=_hdr(op_tok),
        ).get_json()["job_id"]

        # 1. 过去时刻预览和保存均被拒绝 schedule_in_past
        past_iso = (datetime.now(UTC) - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
        r_past = client.post(
            f"/api/v1/jobs/{job_id}/schedule/preview",
            json={"kind": "date", "run_at": past_iso, "timezone": "Asia/Shanghai"},
            headers=_hdr(op_tok),
        )
        assert r_past.status_code == 400
        assert r_past.get_json()["error"] == "schedule_in_past"

        # 2. 未来时刻预览返回 1 条触发 + latest_start_at
        future_iso = (datetime.now(UTC) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        r_prev = client.post(
            f"/api/v1/jobs/{job_id}/schedule/preview",
            json={
                "kind": "date",
                "run_at": future_iso,
                "timezone": "Asia/Shanghai",
                "catch_up_minutes": 10,
            },
            headers=_hdr(op_tok),
        )
        assert r_prev.status_code == 200
        pb = r_prev.get_json()
        assert pb["kind"] == "date"
        assert len(pb["times"]) == 1
        assert "latest_start_at" in pb
        zero = client.post(
            f"/api/v1/jobs/{job_id}/schedule/preview",
            json={"kind": "date", "run_at": future_iso, "timezone": "Asia/Shanghai",
                  "catch_up_minutes": 0},
            headers=_hdr(op_tok),
        ).get_json()
        assert datetime.fromisoformat(zero["latest_start_at"]["utc"]) == (
            datetime.fromisoformat(future_iso) + timedelta(seconds=60)
        )
        assert zero["latest_start_at"]["local"].endswith("+08:00")

        # 3. 保存 catch_up_minutes=0（错过即跳过）单次定时
        saved = client.put(
            f"/api/v1/jobs/{job_id}/schedule",
            json={
                "expected_revision": 0,
                "kind": "date",
                "run_at": future_iso,
                "timezone": "Asia/Shanghai",
                "catch_up_minutes": 0,
            },
            headers=_hdr(op_tok),
        )
        assert saved.status_code == 200
        assert saved.get_json()["catch_up_minutes"] == 0

        # 4. 模拟已错过 3 分钟（> 60 秒轮询宽限）：跳过并自动关闭 enabled=False, next_at=None
        missed = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=3)
        with engine.begin() as conn:
            conn.execute(
                schedule.update()
                .where(schedule.c.job_id == job_id)
                .values(run_at=missed, next_at=missed)
            )
        res1 = tick(engine)
        assert len(res1) == 1
        assert res1[0]["decision"] == "SKIPPED"
        assert res1[0]["reason"] == "misfire_expired"

        with engine.connect() as conn:
            row = conn.execute(sa.select(schedule).where(schedule.c.job_id == job_id)).one()
            assert row.enabled is False
            assert row.next_at is None

        # 再次 tick 绝不重复触发；直接重新启用已过期的 date 计划也返回 schedule_in_past
        assert tick(engine) == []
        reenable = client.put(
            f"/api/v1/jobs/{job_id}/schedule",
            json={"expected_revision": 1, "enabled": True},
            headers=_hdr(op_tok),
        )
        assert reenable.status_code == 400
        assert reenable.get_json()["error"] == "schedule_in_past"

        # 5. 更新为新的未来时间并启用，模拟正常到期（偏差 2 秒，在 60 秒抖动宽限内）：成功触发一次并自动关闭
        future2 = (datetime.now(UTC) + timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
        assert (
            client.put(
                f"/api/v1/jobs/{job_id}/schedule",
                json={
                    "expected_revision": 1,
                    "kind": "date",
                    "run_at": future2,
                    "timezone": "Asia/Shanghai",
                    "catch_up_minutes": 0,
                    "enabled": True,
                },
                headers=_hdr(op_tok),
            ).status_code
            == 200
        )
        just_due = datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=2)
        with engine.begin() as conn:
            conn.execute(
                schedule.update()
                .where(schedule.c.job_id == job_id)
                .values(run_at=just_due, next_at=just_due)
            )
        res2 = tick(engine)
        assert len(res2) == 1
        assert res2[0]["decision"] == "ACCEPTED"
        assert res2[0]["schedule"]["kind"] == "date"
        with engine.connect() as conn:
            row = conn.execute(sa.select(schedule).where(schedule.c.job_id == job_id)).one()
            assert row.enabled is False
            assert row.next_at is None
            tr_count = conn.scalar(
                sa.select(sa.func.count()).select_from(trigger_record).where(
                    trigger_record.c.job_id == job_id
                )
            )
            assert tr_count == 2


def test_review_regressions_preview_overflow_and_schedule_check_three_valued_logic(tmp_path: Path):
    import pytest

    engine, op_tok = _setup_sched_env(tmp_path)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        job_id = client.post(
            "/api/v1/jobs",
            json={
                "project_id": "p2_sched",
                "environment": "prod",
                "entry": "books",
                "expected_default_revision": 1,
            },
            headers=_hdr(op_tok),
        ).get_json()["job_id"]

        # 9999 年末在正偏移时区转本地时间溢出 -> 返回 400 而非 500
        res_tz = client.post(
            f"/api/v1/jobs/{job_id}/schedule/preview",
            json={
                "kind": "date",
                "run_at": "9999-12-31T23:59:59Z",
                "timezone": "Asia/Shanghai",
            },
            headers=_hdr(op_tok),
        )
        assert res_tz.status_code == 400
        assert res_tz.get_json()["error"] == "invalid_run_at"

        # 极大 catch_up_minutes 叠加溢出 -> 返回 400 invalid_window 而非 500
        res_win = client.post(
            f"/api/v1/jobs/{job_id}/schedule/preview",
            json={
                "kind": "date",
                "run_at": "9999-01-01T00:00:00Z",
                "timezone": "UTC",
                "catch_up_minutes": 2_000_000_000,
            },
            headers=_hdr(op_tok),
        )
        assert res_win.status_code == 400
        assert res_win.get_json()["error"] == "invalid_window"

        # SQL 三值逻辑防护：直接用 models.schedule 的真实 CHECK 约束建表验证，确保 NULL 不绕过
        ck_expr = next(
            str(c.sqltext)
            for c in schedule.constraints
            if isinstance(c, sa.CheckConstraint) and c.name == "ck_schedule_kind_spec"
        )
        raw_db = sa.create_engine("sqlite:///:memory:")
        with raw_db.begin() as rconn:
            rconn.exec_driver_sql(
                f"CREATE TABLE sched_chk ("
                f"kind TEXT NOT NULL, cron TEXT, interval_seconds INT, interval_mode TEXT, "
                f"run_at TEXT, catch_up_minutes INT NOT NULL, CHECK ({ck_expr}))"
            )
            with pytest.raises(sa.exc.IntegrityError):
                rconn.exec_driver_sql(
                    "INSERT INTO sched_chk VALUES ('interval', NULL, NULL, NULL, NULL, 15)"
                )
            with pytest.raises(sa.exc.IntegrityError):
                rconn.exec_driver_sql(
                    "INSERT INTO sched_chk VALUES ('interval', NULL, 60, NULL, NULL, 15)"
                )
            rconn.exec_driver_sql(
                "INSERT INTO sched_chk VALUES ('interval', NULL, 60, 'fixed_rate', NULL, 15)"
            )

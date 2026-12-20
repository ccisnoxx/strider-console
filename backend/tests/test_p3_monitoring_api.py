"""P3 / WP3 回归测试：业务监控总览 API、单字段趋势、6 步异常下钻（版本/配置差异对比）、RBAC 隔离与低基数 Prometheus 护栏。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest
import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.metrics import FORBIDDEN_LABELS, PrometheusTextBuilder, collect_platform_metrics
from strider_console.models import (
    crawl_run,
    delivery_summary,
    deployment,
    execution,
    job,
    project,
    release,
    run_event,
    trigger_record,
)
from strider_console.services import access, logs
from strider_console.services.monitoring_rollup import rollup_runs
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_YAML = """apiVersion: strider.console/v1
project: p3_api
framework:
  name: strider
  version: 1.0.0a2+st402.1
spiders:
  - name: books
    kind: Spider
    factory: p3_api.workers:build_books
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
    monitoring:
      custom_metrics:
        - name: sku_filtered
          label: "过滤 SKU"
          kind: counter
          unit: "条"
          group: "商品清洗"
          chart: bar
      field_expectations:
        - target: books_sink
          field: price
          type: number
          min_valid_ratio: 0.95
"""


def _setup_api_env(tmp_path: Path):
    engine = make_sqlite_engine(tmp_path / "mon_api.db")
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="p3_api", repository="repo_api"))
        conn.execute(project.insert().values(id="other_proj", repository="repo_other"))
        for rid, sha in (("rel_v1", "1" * 40), ("rel_v2", "2" * 40)):
            conn.execute(
                release.insert().values(
                    id=rid,
                    project_id="p3_api",
                    git_sha=sha,
                    image_digest="sha256:" + sha + "0" * 24,
                    lock_digest="sha256:" + "c" * 64,
                    manifest=MANIFEST_YAML,
                    registry={"books": "p3_api.workers:build_books"},
                    framework_version="1.0.0a2+st402.1",
                    validation={"verified": True},
                )
            )
        conn.execute(
            deployment.insert().values(
                id="dep_v1",
                project_id="p3_api",
                release_id="rel_v1",
                environment="prod",
                pool="local",
                control_ref="ctrl-local",
                namespace="p3_api:prod:rel_v1:local:dep_v1",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={"app_redis": "r1", "app_mysql": "m1"},
                readiness={"ready": True, "backend": "local", "sink_targets": {"books_sink": "books_tbl"}},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_v2",
                project_id="p3_api",
                release_id="rel_v2",
                environment="prod",
                pool="local",
                control_ref="ctrl-local",
                namespace="p3_api:prod:rel_v2:local:dep_v2",
                config_revision="cfg-2",
                binding_revision="bind-1",
                bindings={"app_redis": "r1", "app_mysql": "m1"},
                readiness={"ready": True, "backend": "local", "sink_targets": {"books_sink": "books_tbl"}},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_books",
                project_id="p3_api",
                deployment_id="dep_v2",
                revision=2,
                entry="books",
                display_name="图书监控日更",
                parameters={"threads": 4},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="none",
            )
        )
        access.create_account(conn, "m_adm", "AdminPass_12345678!", [("p3_api", "prod")])
        op_id = access.create_account(conn, "m_op", "OperPass_123456789!")
        vw_id = access.create_account(conn, "m_vw", "ViewPass_123456789!")
        out_id = access.create_account(conn, "m_out", "OutsPass_123456789!", [("other_proj", "prod")])
        adm_tok = access.login(conn, "m_adm", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "p3_api", "prod", op_id, "operator")
        access.set_role(conn, adm_sess, "p3_api", "prod", vw_id, "viewer")
        op_tok = access.login(conn, "m_op", "OperPass_123456789!")["access_token"]
        vw_tok = access.login(conn, "m_vw", "ViewPass_123456789!")["access_token"]
        out_tok = access.login(conn, "m_out", "OutsPass_123456789!")["access_token"]
        _ = out_id
    return engine, op_tok, vw_tok, out_tok


def _seed_two_runs_with_regression(engine: sa.Engine, log_root: Path):
    now = datetime.now(UTC).replace(tzinfo=None)
    t1 = now - timedelta(hours=3)
    t2 = now - timedelta(hours=1)
    runs = []
    specs = [
        ("rel_v1", "1" * 40, "dep_v1", "cfg-1", {"threads": 2}, t1, 100, 100, 0, "PASSED", 10),
        ("rel_v2", "2" * 40, "dep_v2", "cfg-2", {"threads": 4}, t2, 100, 70, 30, "PASSED", 42),
    ]
    for rid, sha, dep_id, cfg_rev, params, ts, total, valid, missing, acc, custom_val in specs:
        run_id = f"cr_{uuid4().hex}"
        tr_id = f"tr_{uuid4().hex}"
        ex_id = f"exec_{uuid4().hex}"
        ctrl_id = f"run_{uuid4().hex}"
        snap = {
            "project_id": "p3_api",
            "job_id": "job_books",
            "job_revision": 1,
            "entry": "books",
            "spider_kind": "Spider",
            "parameters": params,
            "acceptance_rules": {},
            "recovery_mode": "none",
            "resource_keys": [],
            "trigger_id": tr_id,
            "crawl_run_id": run_id,
            "runtime_run_id": ctrl_id,
            "execution_id": ex_id,
            "control_run_id": ctrl_id,
            "release": {
                "id": rid,
                "git_sha": sha,
                "image_digest": "sha256:" + sha + "0" * 24,
                "framework_version": "1.0.0a2+st402.1",
            },
            "deployment": {
                "id": dep_id,
                "environment": "prod",
                "backend": "local",
                "config_revision": cfg_rev,
                "binding_revision": "bind-1",
                "sink_targets": {"books_sink": "books_tbl"},
            },
        }
        with engine.begin() as conn:
            conn.execute(
                trigger_record.insert().values(
                    id=tr_id,
                    job_id="job_books",
                    trigger_key=f"tk_{uuid4().hex}",
                    source="manual",
                    caller="m_op",
                    request_digest="d" * 64,
                    decision="ACCEPTED",
                    response={"crawl_run_id": run_id},
                )
            )
            conn.execute(
                crawl_run.insert().values(
                    id=run_id,
                    trigger_id=tr_id,
                    runtime_run_id=ctrl_id,
                    snapshot=snap,
                    acceptance_status=acc,
                    created_at=ts,
                )
            )
            conn.execute(
                execution.insert().values(
                    id=ex_id,
                    crawl_run_id=run_id,
                    control_run_id=ctrl_id,
                    role="worker",
                    slot=0,
                    attempt=1,
                    control_ref="ctrl-local",
                    namespace=f"p3_api:prod:{rid}:local:{dep_id}",
                    desired_state="RUN",
                    control_status="succeeded",
                    exit_status="VERIFIED",
                    owner_epoch=1,
                    observed_at=ts + timedelta(seconds=50),
                    exit_verified_at=ts + timedelta(seconds=50),
                    created_at=ts,
                )
            )
            conn.execute(
                delivery_summary.insert().values(
                    crawl_run_id=run_id,
                    sink_id="books_sink",
                    scope="run",
                    revision=1,
                    summary={
                        "sink_id": "books_sink",
                        "committed_count": total,
                        "inserted_count": valid,
                        "updated_count": total - valid,
                        "ignored_count": 0,
                        "failed_count": 0,
                        "breakdown_ambiguous": False,
                    },
                    basis={"sealed": True},
                )
            )
            conn.execute(
                run_event.insert().values(
                    id=f"ev_{uuid4().hex}",
                    crawl_run_id=run_id,
                    execution_id=ex_id,
                    source="assessment",
                    owner_epoch=1,
                    event_key="1:assessment:00000000",
                    occurred_at=ts + timedelta(seconds=50),
                    observed_at=ts + timedelta(seconds=50),
                    payload={
                        "run_result": {"succeeded": total, "dead": 0, "uncertain": 0},
                        "delivery_revisions": {"books_sink": 1},
                    },
                )
            )
        j = logs.Journal(logs.directory(log_root, ctrl_id, 1), 65536, 2)
        j.write_summary(
            {
                "schema_version": 2,
                "updated_at": ts.timestamp() + 50,
                "has_gaps": False,
                "truncated": False,
                "metric": {
                    "succeeded": total,
                    "failed": 2 if missing else 0,
                    "parse_errors": 5 if missing else 0,
                    "retries": 1,
                    "avg_latency_ms": 220.0 if missing else 90.0,
                    "p95_latency_ms": 480.0 if missing else 180.0,
                    "items_extracted": total,
                    "items_validated": valid,
                    "custom": {"sku_filtered": custom_val},
                    "parsers": {
                        "parse_detail": {
                            "succeeded": total,
                            "errors": 5 if missing else 0,
                            "items": total,
                            "avg_latency_ms": 220.0 if missing else 90.0,
                        }
                    },
                },
                "field_quality": [
                    {
                        "target_name": "books_sink",
                        "field_name": "price",
                        "field_type": "number",
                        "stage": "validate",
                        "sample_rate": 1.0,
                        "total_records": total,
                        "valid_count": valid,
                        "missing_count": missing,
                        "null_count": 0,
                        "empty_count": 0,
                        "type_error_count": 0,
                        "rule_error_count": 0,
                    }
                ],
                "samples": (
                    [
                        {
                            "target_name": "books_sink",
                            "parser_name": "parse_detail",
                            "field_name": "price",
                            "stage": "validate",
                            "error_code": "missing",
                            "expected_type": "number",
                            "record_fingerprint": "abcdef1234567890",
                            "safe_hint": "selector_empty",
                        }
                    ]
                    if missing
                    else []
                ),
            }
        )
        runs.append(run_id)
    assert rollup_runs(engine, log_root=log_root, node_proxies={}, now=now) == 2
    return runs[0], runs[1]


def test_monitoring_overview_field_trend_drilldown_and_rbac(tmp_path: Path):
    engine, op_tok, vw_tok, out_tok = _setup_api_env(tmp_path)
    log_root = tmp_path / "logs"
    run1_id, run2_id = _seed_two_runs_with_regression(engine, log_root)

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()

        # 1. 跨项目越权拒绝（非成员按防枚举策略返回 404）
        assert (
            client.get(
                "/api/v1/projects/p3_api/monitoring/overview?environment=prod",
                headers={"Authorization": f"Bearer {out_tok}"},
            ).status_code
            == 404
        )
        assert (
            client.get(
                f"/api/v1/runs/{run2_id}/quality",
                headers={"Authorization": f"Bearer {out_tok}"},
            ).status_code
            == 404
        )

        # 2. 总览 API：包含 4 视图序列、版本变更标记、字段掉底对比与自定义指标元信息
        ov_res = client.get(
            "/api/v1/projects/p3_api/monitoring/overview?environment=prod&window=24h",
            headers={"Authorization": f"Bearer {vw_tok}"},
        )
        assert ov_res.status_code == 200
        ov = ov_res.get_json()
        assert ov["kpi"]["total_runs"] == 2
        assert ov["kpi"]["anomaly_runs"] == 1
        assert ov["kpi"]["total_committed"] == 200
        assert len(ov["release_markers"]) == 1
        assert ov["release_markers"][0]["from_release_id"] == "rel_v1"
        assert ov["release_markers"][0]["to_release_id"] == "rel_v2"
        assert ov["field_quality_summary"][0]["field_name"] == "price"
        assert ov["field_quality_summary"][0]["is_anomalous"] is True
        assert ov["field_quality_summary"][0]["valid_ratio"] == 0.7
        assert ov["field_quality_summary"][0]["prev_valid_ratio"] == 1.0
        assert ov["field_quality_summary"][0]["delta"] == -0.3
        assert ov["custom_metrics"][0]["label"] == "过滤 SKU"
        assert ov["custom_metrics"][0]["unit"] == "条"
        assert ov["custom_metrics"][0]["chart"] == "bar"

        # 3. 单字段趋势 API
        ft_res = client.get(
            "/api/v1/projects/p3_api/monitoring/fields?environment=prod&target=books_sink&field=price&window=24h",
            headers={"Authorization": f"Bearer {vw_tok}"},
        )
        assert ft_res.status_code == 200
        pts = ft_res.get_json()["points"]
        assert len(pts) == 2
        assert [p["valid_ratio"] for p in pts] == [1.0, 0.7]

        # 4. 运行 6 步异常下钻 API：包含版本/配置/参数变更对比、解析器、字段与脱敏样本，以及按角色区分 can_rerun
        q_vw = client.get(
            f"/api/v1/runs/{run2_id}/quality",
            headers={"Authorization": f"Bearer {vw_tok}"},
        ).get_json()
        assert q_vw["can_rerun"] is False
        assert q_vw["previous_healthy"]["crawl_run_id"] == run1_id
        assert q_vw["diff"] == {
            "release_changed": True,
            "config_changed": True,
            "params_changed": True,
            "changed_param_keys": ["threads"],
        }
        assert q_vw["parsers"][0]["name"] == "parse_detail"
        assert len(q_vw["samples"]) == 1
        assert q_vw["samples"][0]["record_fingerprint"] == "abcdef1234567890"

        q_op = client.get(
            f"/api/v1/runs/{run2_id}/quality",
            headers={"Authorization": f"Bearer {op_tok}"},
        ).get_json()
        assert q_op["can_rerun"] is True

        # 5. Prometheus 低基数指标导出与高基数标签护栏
        builder = PrometheusTextBuilder()
        for bad_label in ("field_name", "parser_name", "target_name"):
            assert bad_label in FORBIDDEN_LABELS
            with pytest.raises(ValueError, match="禁止高基数指标标签"):
                builder.add_metric("strider_bad", "gauge", "bad", [({bad_label: "price"}, 1)])

        text = collect_platform_metrics(engine)
        assert 'strider_business_runs_current{acceptance_status="PASSED",environment="prod",project_id="p3_api"} 2' in text
        assert 'strider_business_items_committed_current{environment="prod",job_id="job_books",project_id="p3_api"} 200' in text
        assert 'strider_business_field_anomaly_jobs{environment="prod",project_id="p3_api"} 1' in text
        assert "field_name=" not in text
        assert run2_id not in text


def test_p3_api_audit_regressions_endpoint_len_validation_ratio_and_metrics(tmp_path: Path):
    from strider_console.models import audit_log, run_business_metrics, run_field_quality

    engine, _op_tok, vw_tok, _out_tok = _setup_api_env(tmp_path)
    log_root = tmp_path / "logs"
    _seed_two_runs_with_regression(engine, log_root)

    with patch("strider_console.api.platform_engine", return_value=engine):
        app = create_app()
        # 1. 监控及会话端点名长度必须 <= 32 以满足 MySQL audit_log.action VARCHAR(32)
        mon_endpoints = [r.endpoint for r in app.url_map.iter_rules() if ".monitoring." in r.endpoint]
        assert len(mon_endpoints) == 4
        assert all(len(ep) <= 32 for ep in mon_endpoints), mon_endpoints

        client = app.test_client()
        # 401/404 写入的 audit_log.action 均不超过 32 字符
        assert client.get("/api/v1/projects/p3_api/monitoring/overview?environment=prod").status_code == 401
        assert (
            client.get(
                "/api/v1/runs/cr_00000000000000000000000000000000/quality",
                headers={"Authorization": f"Bearer {vw_tok}"},
            ).status_code
            == 404
        )
        with engine.connect() as conn:
            actions = conn.scalars(sa.select(audit_log.c.action)).all()
            assert all(len(a) <= 32 for a in actions), actions

        # 2. 超长参数返回 400、非法时间窗返回专属错误码 invalid_monitoring_window、未知环境返回 404
        assert (
            client.get(
                f"/api/v1/projects/{'a' * 80}/monitoring/overview?environment=prod",
                headers={"Authorization": f"Bearer {vw_tok}"},
            ).status_code
            == 400
        )
        assert (
            client.get(
                f"/api/v1/runs/{'x' * 80}/quality",
                headers={"Authorization": f"Bearer {vw_tok}"},
            ).status_code
            == 400
        )
        bad_win = client.get(
            "/api/v1/projects/p3_api/monitoring/overview?environment=prod&window=99d",
            headers={"Authorization": f"Bearer {vw_tok}"},
        )
        assert bad_win.status_code == 400
        assert bad_win.get_json()["error"] == "invalid_monitoring_window"

        assert (
            client.get(
                "/api/v1/projects/p3_api/monitoring/overview?environment=unknown_env",
                headers={"Authorization": f"Bearer {vw_tok}"},
            ).status_code
            == 404
        )

        # 3. 存量运行 requests_failed=None 但 requests_dead=50 时按死信算 50% 而非虚报 100%，
        #    且 10 天前启动但刚回填 recorded_at 的字段记录不混入 24h 趋势窗
        now = datetime.now(UTC).replace(tzinfo=None)
        old_run_id = f"cr_{uuid4().hex}"
        legacy_run_id = f"cr_{uuid4().hex}"
        with engine.begin() as conn:
            for rid, started, rs, rf, rd, fin, acc in (
                (old_run_id, now - timedelta(days=10), 10, 0, 0, True, "PASSED"),
                (legacy_run_id, now - timedelta(minutes=10), 50, None, 50, False, "PENDING"),
            ):
                tr_id = f"tr_{uuid4().hex}"
                conn.execute(
                    trigger_record.insert().values(
                        id=tr_id,
                        job_id="job_books",
                        trigger_key=f"tk_{uuid4().hex}",
                        source="manual",
                        caller="m_op",
                        request_digest="d" * 64,
                        decision="ACCEPTED",
                        response={"crawl_run_id": rid},
                    )
                )
                conn.execute(
                    crawl_run.insert().values(
                        id=rid,
                        trigger_id=tr_id,
                        runtime_run_id=f"run_{uuid4().hex}",
                        snapshot={"project_id": "p3_api", "job_id": "job_books", "entry": "books", "deployment": {"environment": "prod"}},
                        acceptance_status=acc,
                        created_at=started,
                    )
                )
                conn.execute(
                    run_business_metrics.insert().values(
                        crawl_run_id=rid,
                        project_id="p3_api",
                        environment="prod",
                        job_id="job_books",
                        entry="books",
                        release_id="rel_v2",
                        git_sha="2" * 40,
                        spider_kind="Spider",
                        started_at=started,
                        acceptance_status=acc,
                        requests_succeeded=rs,
                        requests_failed=rf,
                        requests_dead=rd,
                        telemetry_completeness="legacy_only",
                        eta_status="total_unknown",
                        finalized=fin,
                        updated_at=now,
                    )
                )
            conn.execute(
                run_field_quality.insert().values(
                    crawl_run_id=old_run_id,
                    project_id="p3_api",
                    environment="prod",
                    job_id="job_books",
                    target_name="books_sink",
                    field_name="price",
                    field_type="number",
                    stage="validate",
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
                    recorded_at=now,
                )
            )

        ov = client.get(
            "/api/v1/projects/p3_api/monitoring/overview?environment=prod&window=24h",
            headers={"Authorization": f"Bearer {vw_tok}"},
        ).get_json()
        legacy_pt = next(p for p in ov["request_parse_series"] if p["crawl_run_id"] == legacy_run_id)
        assert legacy_pt["success_ratio"] == 0.5

        ft = client.get(
            "/api/v1/projects/p3_api/monitoring/fields?environment=prod&target=books_sink&field=price&window=24h",
            headers={"Authorization": f"Bearer {vw_tok}"},
        ).get_json()
        assert old_run_id not in {p["crawl_run_id"] for p in ft["points"]}

        # 4. Prometheus counter 仅统计已封口运行（不纳入未封口 PENDING），stalled 归零带项目/环境标签
        text = collect_platform_metrics(engine)
        assert 'acceptance_status="PENDING"' not in text
        assert 'strider_business_stalled_runs{environment="prod",project_id="p3_api"} 0' in text

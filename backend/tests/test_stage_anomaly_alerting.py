"""WP30 单元测试：普通脚本阶段异常主动告警（触发、Alertmanager 格式、自动消警与干跑隔离）。"""

from __future__ import annotations

import json
import time
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa

from strider_console.models import (
    alert_notification,
    alert_state,
    crawl_run,
    execution,
)
from strider_console.services import alerts, logs, monitoring_rollup, publications, triggers
from tests.test_script_checkpoint_recovery import _seed_docker_checkpoint_env


def _node_report_ok(dep, ident, node_id):
    return {
        "namespace": publications.node_namespace("ns_cp_e2e", node_id),
        "capacity": 4,
        "labels": [],
        "observed_at": "2026-12-17T00:00:00Z",
        "checks": {},
    }


def _write_summary(log_root: Path, control_run_id: str, node_id: str, script_metric: dict) -> None:
    d = logs.resolve_directory(log_root, control_run_id, 1, node_id=node_id)
    d.mkdir(parents=True, exist_ok=True)
    (d / "summary.json").write_text(
        json.dumps(
            {
                "version": 1,
                "updated_at": time.time(),
                "script_metric": script_metric,
            }
        ),
        encoding="utf-8",
    )


def test_stage_anomaly_alerts_fire_format_resolve_and_isolate_dry_run(console_engine, tmp_path):
    """验证会话人工介入/Node Helper 失败/静默零写主动告警、运行中不误报静默零写、恢复后自动消警与干跑零告警。"""
    with console_engine.begin() as conn:
        _, jid, op_sess = _seed_docker_checkpoint_env(conn)

    log_root = tmp_path / "logs"

    # 1. 正式运行 1：运行中出现 session_manual_intervention + node_helper_failures + processed=10, written=0
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_ok
    ), patch.object(publications, "node_checks", return_value=None):
        run1 = triggers.submit(console_engine, op_sess, jid, "wp30-r1", {})["crawl_run_id"]

    with console_engine.begin() as conn:
        w1 = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run1)).one()
        snap1 = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run1))
        node1 = snap1["deployment"]["node"]["id"]
        conn.execute(
            execution.update()
            .where(execution.c.id == w1.id)
            .values(owner_epoch=1, control_status="running", exit_status="PENDING")
        )

    _write_summary(
        log_root,
        w1.control_run_id,
        node1,
        {
            "stage": "session_prepare",
            "stage_status": "failed",
            "processed": 10,
            "written": 0,
            "errors": 1,
            "custom": {"session_manual_intervention": 1, "node_helper_failures": 2},
        },
    )
    assert monitoring_rollup.rollup_runs(console_engine, log_root=str(log_root)) >= 1

    with console_engine.connect() as conn:
        notifs1 = conn.execute(
            sa.select(alert_notification).order_by(alert_notification.c.id)
        ).all()
        reasons1 = {n.reason: n.payload["transition"] for n in notifs1}
        assert reasons1["session_manual_intervention_required"] == "firing"
        assert reasons1["node_helper_errors"] == "firing"
        # 运行中尚未终态，不得误报 silent_zero_write
        assert "silent_zero_write" not in reasons1

        # 校验 Alertmanager 低基数格式与跳转链接
        sess_payload = next(
            n.payload for n in notifs1 if n.reason == "session_manual_intervention_required"
        )
        am = alerts.format_alertmanager_payload(
            sess_payload, console_base_url="https://console.example.invalid"
        )[0]
        assert am["labels"]["alertname"] == "Strider_session_manual_intervention_required"
        assert am["labels"]["severity"] == "critical"
        assert am["annotations"]["stage"] == "session_prepare"
        assert am["generatorURL"] == f"https://console.example.invalid/runs/{run1}"

    # 2. 运行 1 进入 succeeded + VERIFIED 但依然 processed=10, written=0 -> 正式触发 silent_zero_write
    with console_engine.begin() as conn:
        conn.execute(
            execution.update()
            .where(execution.c.id == w1.id)
            .values(control_status="succeeded", exit_status="VERIFIED", exit_code=0)
        )
        conn.execute(
            crawl_run.update()
            .where(crawl_run.c.id == run1)
            .values(acceptance_status="NOT_CONFIGURED")
        )
        # 释放资源槽以便下一轮运行受理
        from strider_console.models import resource_claim

        conn.execute(
            resource_claim.update()
            .where(resource_claim.c.crawl_run_id == run1)
            .values(crawl_run_id=None, reason=None)
        )

    assert monitoring_rollup.rollup_runs(console_engine, log_root=str(log_root)) >= 1
    with console_engine.connect() as conn:
        notifs2 = conn.execute(
            sa.select(alert_notification).where(alert_notification.c.reason == "silent_zero_write")
        ).all()
        assert len(notifs2) == 1
        assert notifs2[0].payload["transition"] == "firing"

    # 3. 干跑运行出现同样异常 -> 绝不写 alert_state / alert_notification
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_ok
    ), patch.object(publications, "node_checks", return_value=None):
        dry_run = triggers.submit_dry_run(console_engine, op_sess, jid, "wp30-dry", {})[
            "crawl_run_id"
        ]
    with console_engine.begin() as conn:
        wd = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == dry_run)).one()
        snap_d = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == dry_run))
        conn.execute(
            execution.update()
            .where(execution.c.id == wd.id)
            .values(owner_epoch=1, control_status="succeeded", exit_status="VERIFIED", exit_code=0)
        )
        from strider_console.models import resource_claim

        conn.execute(
            resource_claim.update()
            .where(resource_claim.c.crawl_run_id == dry_run)
            .values(crawl_run_id=None, reason=None)
        )
        before_count = conn.scalar(sa.select(sa.func.count()).select_from(alert_notification))

    _write_summary(
        log_root,
        wd.control_run_id,
        snap_d["deployment"]["node"]["id"],
        {
            "stage": "done",
            "stage_status": "ok",
            "processed": 5,
            "written": 0,
            "custom": {"session_manual_intervention": 1},
        },
    )
    monitoring_rollup.rollup_runs(console_engine, log_root=str(log_root))
    with console_engine.connect() as conn:
        after_count = conn.scalar(sa.select(sa.func.count()).select_from(alert_notification))
        assert after_count == before_count

    # 4. 后续正式运行 2 健康完成（processed=20, written=20, 无异常）-> 三类阶段告警全部自动 resolved
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_ok
    ), patch.object(publications, "node_checks", return_value=None):
        run2 = triggers.submit(console_engine, op_sess, jid, "wp30-r2", {})["crawl_run_id"]
    with console_engine.begin() as conn:
        w2 = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run2)).one()
        snap2 = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run2))
        conn.execute(
            execution.update()
            .where(execution.c.id == w2.id)
            .values(owner_epoch=1, control_status="succeeded", exit_status="VERIFIED", exit_code=0)
        )
        conn.execute(
            crawl_run.update()
            .where(crawl_run.c.id == run2)
            .values(acceptance_status="NOT_CONFIGURED")
        )
    _write_summary(
        log_root,
        w2.control_run_id,
        snap2["deployment"]["node"]["id"],
        {"stage": "done", "stage_status": "ok", "processed": 20, "written": 20, "errors": 0},
    )
    monitoring_rollup.rollup_runs(console_engine, log_root=str(log_root))

    with console_engine.connect() as conn:
        conds = conn.scalar(
            sa.select(alert_state.c.conditions).where(
                alert_state.c.job_id == jid, alert_state.c.environment == "prod"
            )
        )
        for reason in alerts.SCRIPT_STAGE_ALERT_REASONS:
            assert conds[reason]["active"] is False
            assert conds[reason]["payload"]["transition"] == "resolved"
        resolved_rows = conn.execute(
            sa.select(alert_notification).where(
                alert_notification.c.reason.in_(alerts.SCRIPT_STAGE_ALERT_REASONS)
            )
        ).all()
        resolved_reasons = {
            r.reason for r in resolved_rows if r.payload.get("transition") == "resolved"
        }
        assert resolved_reasons == set(alerts.SCRIPT_STAGE_ALERT_REASONS)

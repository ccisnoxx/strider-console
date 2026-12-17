"""WP34 单元测试：平台数据留存安全批清理、边界保护、Dispatcher 节流集成与 Prometheus 低基数指标。"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest
import sqlalchemy as sa

from strider_console.dispatcher.__main__ import dispatch_maintenance
from strider_console.dispatcher.isolation import DispatchPolicy, RouteTracker
from strider_console.metrics import RuntimeMetrics, collect_platform_metrics
from strider_console.models import (
    account,
    alert_notification,
    auto_recovery_attempt,
    crawl_run,
    delivery_commit,
    delivery_summary,
    deployment,
    diagnostic_operation,
    execution,
    job,
    login_session,
    project,
    release,
    resource_claim,
    run_business_metrics,
    run_checkpoint,
    run_event,
    run_operation,
    run_quality_samples,
    trigger_record,
)
from strider_console.services import access, retention


def _seed_base(conn) -> tuple[str, str]:
    conn.execute(project.insert().values(id="proj_ret", repository="https://example.invalid/r.git"))
    uid = access.create_account(conn, "op_ret", "OpRetPass123456!")
    conn.execute(
        release.insert().values(
            id="rel_ret",
            project_id="proj_ret",
            git_sha="1" * 40,
            image_digest="sha256:" + "1" * 64,
            lock_digest="sha256:" + "2" * 64,
            manifest="apiVersion: strider.console/v1\n",
            registry={"e": "m:f"},
            framework_version="1.0.0a2+st402.1",
            validation={"verified": True},
        )
    )
    conn.execute(
        deployment.insert().values(
            id="dep_ret",
            project_id="proj_ret",
            release_id="rel_ret",
            environment="prod",
            pool="default",
            control_ref="redis://local",
            namespace="ns_ret",
            config_revision="c1",
            binding_revision="b1",
            bindings={},
            readiness={"ready": True},
        )
    )
    conn.execute(
        job.insert().values(
            id="job_ret",
            project_id="proj_ret",
            deployment_id="dep_ret",
            revision=1,
            entry="e",
            parameters={},
            acceptance_rules={},
            recovery_mode="none",
            mutex_rules={"overlap": "SKIP"},
        )
    )
    return uid, "job_ret"


def _insert_run_bundle(
    conn,
    *,
    run_id: str,
    created_at: datetime,
    uid: str,
    parent_run_id: str | None = None,
    control_status: str | None = "succeeded",
    exit_status: str = "VERIFIED",
    evidence_status: str = "CONFIRMED",
    acceptance_status: str = "PASSED",
    finalized: bool = True,
    with_commit: bool = True,
    with_checkpoint: bool = True,
    with_sample: bool = True,
) -> str:
    trig_id = f"tr_{run_id}"
    exec_id = f"ex_{run_id}"
    ctrl_id = "run_" + (run_id.encode("utf-8").hex().ljust(32, "0"))[:32]
    conn.execute(
        trigger_record.insert().values(
            id=trig_id,
            job_id="job_ret",
            trigger_key=f"tk_{run_id}",
            source="manual",
            caller=uid,
            request_digest=f"d_{run_id}",
            decision="ACCEPTED",
            response={"decision": "ACCEPTED"},
            created_at=created_at,
        )
    )
    conn.execute(
        crawl_run.insert().values(
            id=run_id,
            trigger_id=trig_id,
            runtime_run_id=ctrl_id,
            parent_run_id=parent_run_id,
            snapshot={
                "project_id": "proj_ret",
                "job_id": "job_ret",
                "entry": "e",
                "deployment": {"id": "dep_ret", "environment": "prod"},
            },
            acceptance_status=acceptance_status,
            created_at=created_at,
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
            superseded=False,
            control_ref="redis://local",
            namespace="ns_ret",
            desired_state="RUN",
            control_status=control_status,
            exit_status=exit_status,
            evidence_status=evidence_status,
            owner_epoch=1,
            observed_at=created_at,
            created_at=created_at,
        )
    )
    if with_commit:
        conn.execute(
            delivery_commit.insert().values(
                crawl_run_id=run_id,
                sink_id="mysql:default:items",
                commit_id="a" * 32,
                evidence={"committed": 10},
            )
        )
        conn.execute(
            delivery_summary.insert().values(
                crawl_run_id=run_id,
                sink_id="mysql:default:items",
                scope="run",
                revision=1,
                summary={"committed_count": 10},
                basis={"verified_sealed": True},
                created_at=created_at,
            )
        )
    if with_checkpoint:
        conn.execute(
            run_checkpoint.insert().values(
                id=f"cp_{run_id}",
                crawl_run_id=run_id,
                execution_id=exec_id,
                attempt=1,
                owner_epoch=1,
                mode="file_cursor",
                state="COMMITTED",
                payload_json={"page": 5},
                payload_sha256="sha256:" + "b" * 64,
                payload_bytes=12,
                verified_at=created_at,
                created_at=created_at,
            )
        )
    if with_sample:
        conn.execute(
            run_business_metrics.insert().values(
                crawl_run_id=run_id,
                project_id="proj_ret",
                environment="prod",
                job_id="job_ret",
                entry="e",
                release_id="rel_ret",
                git_sha="1" * 40,
                spider_kind="PythonScript",
                started_at=created_at,
                acceptance_status="PASSED",
                finalized=finalized,
                updated_at=created_at,
            )
        )
        conn.execute(
            run_quality_samples.insert().values(
                crawl_run_id=run_id,
                execution_id=exec_id,
                target_name="items",
                field_name="price",
                stage="validate",
                error_code="null_value",
                record_fingerprint="abcdef0123456789",
                occurred_at=created_at,
            )
        )
    return exec_id


def test_retention_prunes_only_safe_old_rows_and_preserves_active_and_pending(console_engine):
    """全面验证 5 类清理目标的安全围栏：仅删安全超期行，绝不误删活跃、未结案、待恢复、未送达或受引用数据。"""
    now = datetime(2026, 12, 17, 12, 0, 0)
    old_ts = now - timedelta(days=45)
    recent_ts = now - timedelta(days=2)

    with console_engine.begin() as conn:
        uid, _ = _seed_base(conn)

        # 1. 可安全清理的历史运行（所有前置条件满足）
        _insert_run_bundle(conn, run_id="r_safe_old", created_at=old_ts, uid=uid)

        # 2. 近期运行（未过窗口 -> 全部保留）
        _insert_run_bundle(conn, run_id="r_recent", created_at=recent_ts, uid=uid)

        # 3. 超期但仍持有 resource_claim -> commit 与 checkpoint 必须保留
        _insert_run_bundle(conn, run_id="r_claimed", created_at=old_ts, uid=uid, with_sample=False)
        conn.execute(
            resource_claim.insert().values(
                resource_key='["job","job_ret"]', crawl_run_id="r_claimed", generation=1
            )
        )

        # 4. 超期但存在未结案 manual 人工核对 -> commit 与 checkpoint 必须保留
        ex_man = _insert_run_bundle(conn, run_id="r_manual", created_at=old_ts, uid=uid, with_sample=False)
        conn.execute(
            run_event.insert().values(
                id="ev_man_1",
                crawl_run_id="r_manual",
                execution_id=ex_man,
                source="manual",
                owner_epoch=1,
                event_key="manual:1",
                occurred_at=old_ts,
                payload={"reason": "gap"},
            )
        )

        # 5. 超期但存在 SCHEDULED 自动恢复 -> commit 与 checkpoint 必须保留
        ex_ar = _insert_run_bundle(conn, run_id="r_auto_rec", created_at=old_ts, uid=uid, with_sample=False)
        conn.execute(
            auto_recovery_attempt.insert().values(
                id="ar_1",
                crawl_run_id="r_auto_rec",
                root_crawl_run_id="r_auto_rec",
                job_id="job_ret",
                project_id="proj_ret",
                environment="prod",
                policy_revision=1,
                attempt_no=1,
                strategy="recover",
                trigger_reason="runtime_failed",
                state="SCHEDULED",
                scheduled_at=now,
                source_execution_id=ex_ar,
            )
        )

        # 6. 超期父运行但子运行仍在执行（非终态） -> 父运行 commit 与 checkpoint 必须保留
        _insert_run_bundle(conn, run_id="r_parent", created_at=old_ts, uid=uid, with_sample=False)
        _insert_run_bundle(
            conn,
            run_id="r_child_live",
            created_at=recent_ts,
            uid=uid,
            parent_run_id="r_parent",
            control_status="running",
            exit_status="PENDING",
            with_commit=False,
            with_checkpoint=False,
            with_sample=False,
        )

        # 7. 超期但未封口（finalized=False）-> run_quality_samples 必须保留
        _insert_run_bundle(
            conn,
            run_id="r_unfinalized",
            created_at=old_ts,
            uid=uid,
            finalized=False,
            with_commit=False,
            with_checkpoint=False,
            with_sample=True,
        )

        # 8. 告警通知：1 条超期已送达（应删）、1 条近期已送达（保留）、1 条超期未送达（绝不可删）
        conn.execute(
            alert_notification.insert(),
            [
                {
                    "job_id": "job_ret",
                    "environment": "prod",
                    "reason": "run_failed",
                    "payload": {"transition": "firing"},
                    "retry_at": old_ts,
                    "sent_at": old_ts,
                },
                {
                    "job_id": "job_ret",
                    "environment": "prod",
                    "reason": "run_failed",
                    "payload": {"transition": "resolved"},
                    "retry_at": recent_ts,
                    "sent_at": recent_ts,
                },
                {
                    "job_id": "job_ret",
                    "environment": "prod",
                    "reason": "run_failed",
                    "payload": {"transition": "firing"},
                    "retry_at": old_ts,
                    "sent_at": None,
                },
            ],
        )

        # 9. 登录会话：1 条过期超宽限（应删）、1 条过期未超宽限（保留）、2 条过期超宽限但被 PENDING 工单引用（保留）
        conn.execute(
            login_session.insert(),
            [
                {"token_hash": "tok_old_free", "account_id": uid, "expires_at": now - timedelta(hours=48)},
                {"token_hash": "tok_old_grace", "account_id": uid, "expires_at": now - timedelta(hours=6)},
                {"token_hash": "tok_pending_op", "account_id": uid, "expires_at": now - timedelta(hours=72)},
                {"token_hash": "tok_pending_diag", "account_id": uid, "expires_at": now - timedelta(hours=72)},
            ],
        )
        ex_pend = _insert_run_bundle(
            conn, run_id="r_pend_op", created_at=old_ts, uid=uid, with_commit=False, with_checkpoint=False, with_sample=False
        )
        conn.execute(
            run_operation.insert().values(
                id="rop_1",
                crawl_run_id="r_pend_op",
                execution_id=ex_pend,
                account_id=uid,
                session_ref="tok_pending_op",
                kind="rerun",
                request_key="rk_1",
                state="PENDING",
            )
        )
        conn.execute(
            diagnostic_operation.insert().values(
                id="dop_1",
                crawl_run_id="r_pend_op",
                account_id=uid,
                session_ref="tok_pending_diag",
                kind="queue",
                state="PENDING",
            )
        )

    pol = retention.RetentionPolicy(enabled=True, batch_limit=200)

    # 先执行 dry-run：计数精确且不删任何行
    dry_report = retention.run_retention_pass(console_engine, policy=pol, now=now, dry_run=True)
    assert dry_report["dry_run"] is True
    assert dry_report["errors"] == []
    assert dry_report["targets"] == {
        "delivery_commit": 1,
        "run_checkpoint": 1,
        "run_quality_samples": 1,
        "alert_notification": 1,
        "login_session": 1,
    }
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(sa.func.count()).select_from(delivery_commit)) == 6

    # 正式执行清理
    live_report = retention.run_retention_pass(console_engine, policy=pol, now=now, dry_run=False)
    assert live_report["dry_run"] is False
    assert live_report["errors"] == []
    assert live_report["targets"] == {
        "delivery_commit": 1,
        "run_checkpoint": 1,
        "run_quality_samples": 1,
        "alert_notification": 1,
        "login_session": 1,
    }
    assert live_report["total_rows"] == 5

    # 验证保留数据完好，delivery_summary 绝对保留
    with console_engine.connect() as conn:
        rem_commits = set(conn.scalars(sa.select(delivery_commit.c.crawl_run_id)).all())
        assert rem_commits == {"r_recent", "r_claimed", "r_manual", "r_auto_rec", "r_parent"}
        # delivery_summary 仍完整保留
        assert "r_safe_old" in set(conn.scalars(sa.select(delivery_summary.c.crawl_run_id)).all())

        rem_cps = set(conn.scalars(sa.select(run_checkpoint.c.crawl_run_id)).all())
        assert rem_cps == {"r_recent", "r_claimed", "r_manual", "r_auto_rec", "r_parent"}

        rem_samples = set(conn.scalars(sa.select(run_quality_samples.c.crawl_run_id)).all())
        assert rem_samples == {"r_recent", "r_unfinalized"}

        rem_alerts = conn.execute(sa.select(alert_notification.c.sent_at)).all()
        assert len(rem_alerts) == 2
        assert any(r.sent_at is None for r in rem_alerts)

        rem_sessions = set(conn.scalars(sa.select(login_session.c.token_hash)).all())
        assert rem_sessions == {"tok_old_grace", "tok_pending_op", "tok_pending_diag"}


def test_retention_runner_throttling_dispatcher_and_metrics(console_engine):
    """验证 RetentionRunner 默认关闭、开启后按窗口节流、接入 Dispatcher 维护通道并导出低基数 Prometheus 指标。"""
    mono_box = [100.0]
    wall_box = [1700000000.0]
    rt_metrics = RuntimeMetrics()

    # 默认 enabled=False 绝不执行
    disabled_runner = retention.RetentionRunner(
        retention.RetentionPolicy(enabled=False),
        runtime_metrics=rt_metrics,
        monotonic=lambda: mono_box[0],
        wall_clock=lambda: wall_box[0],
    )
    assert disabled_runner.is_due() is False
    assert disabled_runner.run_if_due(console_engine) is None

    # 开启后首次到期执行，窗口内不重复执行，超窗后再执行
    runner = retention.RetentionRunner(
        retention.RetentionPolicy(enabled=True, interval_seconds=300.0),
        runtime_metrics=rt_metrics,
        monotonic=lambda: mono_box[0],
        wall_clock=lambda: wall_box[0],
    )
    assert runner.is_due() is True

    # 通过 dispatch_maintenance(sync=True) 驱动维护任务
    tracker = RouteTracker(DispatchPolicy(max_workers=0, stop_workers=0, maintenance_workers=0))
    try:
        res1 = dispatch_maintenance(
            console_engine,
            control=None,
            tracker=tracker,
            sync=True,
            retention_runner=runner,
        )
        assert res1["maint:retention"] == "sync_done"
        assert runner.is_due() is False

        # 窗口未到时不再挂载 maint:retention
        mono_box[0] = 250.0
        res2 = dispatch_maintenance(
            console_engine,
            control=None,
            tracker=tracker,
            sync=True,
            retention_runner=runner,
        )
        assert "maint:retention" not in res2

        # 超过 interval_seconds 后重新到期
        mono_box[0] = 450.0
        assert runner.is_due() is True
    finally:
        tracker.close(wait=True)

    # 校验 Prometheus 文本导出包含留存清理低基数指标
    prom = collect_platform_metrics(console_engine, runtime_metrics=rt_metrics, now=wall_box[0])
    assert 'strider_retention_pruned_rows_total{target="delivery_commit"} 0' in prom
    assert 'strider_retention_pruned_rows_total{target="run_checkpoint"} 0' in prom
    assert "strider_retention_errors_total 0" in prom
    assert "strider_retention_last_success_timestamp_seconds 1700000000" in prom


def test_retention_policy_validation_and_cli_json(console_engine, capsys):
    """验证非法配置参数被拒绝，以及 CLI --dry-run --json 正常输出结构化报告。"""
    with pytest.raises(ValueError):
        retention.RetentionPolicy(interval_seconds=10.0)
    with pytest.raises(ValueError):
        retention.RetentionPolicy(batch_limit=0)
    with pytest.raises(ValueError):
        retention.RetentionPolicy(delivery_commits_days=0)

    with patch("strider_console.db.platform_engine", return_value=console_engine), patch.object(
        console_engine, "dispose", return_value=None
    ):
        rc = retention.main(["--dry-run", "--json", "--batch-limit", "50"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["dry_run"] is True
    assert out["errors"] == []
    assert set(out["targets"]) == set(retention.RETENTION_TARGETS)


def test_retention_audit_regressions_atomic_checkpoints_activity_cutoff_and_row_bounded_commits(
    console_engine,
):
    """覆盖方向一安全审查 P1-1 / P1-3 / P2-5：
    - 多轮检查点严禁拆删，含近期检查点或 INVALID 墓碑整运行保留；
    - 未核验退出、证据冲突/不完整、未结案 UNKNOWN、未确认 Outbox 及近期完结的长时运行均不误删；
    - delivery_commit 严格按行数 <= batch_limit 分块删除且 SQL 携带 ev.crawl_run_id 前导索引列。
    """
    from sqlalchemy.dialects import mysql
    from strider_console.models import dispatch_outbox
    from strider_console.services import commits

    now = datetime(2026, 12, 17, 12, 0, 0)
    old_ts = now - timedelta(days=45)
    recent_ts = now - timedelta(days=1)

    with console_engine.begin() as conn:
        uid, _ = _seed_base(conn)

        # 1. P1-1: 多尝试运行（attempt 1 旧 COMMITTED + attempt 2 近 MISSING）-> 严禁只删 attempt 1
        _insert_run_bundle(
            conn, run_id="r_multi_recent", created_at=old_ts, uid=uid, with_commit=False, with_sample=False
        )
        ex2 = "ex_r_multi_recent_2"
        conn.execute(
            execution.insert().values(
                id=ex2,
                crawl_run_id="r_multi_recent",
                control_run_id="run_" + "f" * 32,
                role="worker",
                slot=0,
                attempt=2,
                superseded=False,
                control_ref="redis://local",
                namespace="ns_ret",
                desired_state="RUN",
                control_status="succeeded",
                exit_status="VERIFIED",
                evidence_status="CONFIRMED",
                owner_epoch=1,
                observed_at=old_ts,
                created_at=old_ts,
            )
        )
        conn.execute(
            run_checkpoint.insert().values(
                id="cp_r_multi_recent_2",
                crawl_run_id="r_multi_recent",
                execution_id=ex2,
                attempt=2,
                owner_epoch=1,
                mode="file_cursor",
                state="MISSING",
                verified_at=recent_ts,
                created_at=recent_ts,
            )
        )

        # 2. P1-1: 含 INVALID 墓碑检查点的旧运行 -> 整运行保留（绝不抹除 fail-closed 阻断）
        ex_inv = _insert_run_bundle(
            conn,
            run_id="r_invalid_cp",
            created_at=old_ts,
            uid=uid,
            with_commit=False,
            with_checkpoint=False,
            with_sample=False,
        )
        conn.execute(
            run_checkpoint.insert().values(
                id="cp_invalid_1",
                crawl_run_id="r_invalid_cp",
                execution_id=ex_inv,
                attempt=1,
                owner_epoch=1,
                mode="file_cursor",
                state="INVALID",
                error_code="checkpoint_contains_secret",
                verified_at=old_ts,
                created_at=old_ts,
            )
        )

        # 3. P1-3: 物理已退出无锁但 evidence_status=CONFLICT / acceptance_status=UNKNOWN(无 manual_close) -> 必须保留
        _insert_run_bundle(
            conn,
            run_id="r_conflict_ev",
            created_at=old_ts,
            uid=uid,
            evidence_status="CONFLICT",
            acceptance_status="UNKNOWN",
            with_sample=False,
        )

        # 4. P1-3: 创建于 45 天前但昨天才核验完结的长时运行 -> 刚生成的 commit 与 checkpoint 必须保留
        ex_long = _insert_run_bundle(
            conn, run_id="r_long_run", created_at=old_ts, uid=uid, with_sample=False
        )
        conn.execute(
            execution.update()
            .where(execution.c.id == ex_long)
            .values(exit_verified_at=recent_ts)
        )

        # 5. P1-3: 存在未确认 dispatch_outbox -> 必须保留
        ex_do = _insert_run_bundle(
            conn, run_id="r_pending_do", created_at=old_ts, uid=uid, with_sample=False
        )
        conn.execute(
            dispatch_outbox.insert().values(
                id="do_pend_1",
                execution_id=ex_do,
                action="STOP",
                request_digest="d_do",
                phase="PENDING",
                created_at=old_ts,
            )
        )

        # 6. P2-5: 单个可清理运行含 10 条 delivery_commit -> batch_limit=4 必须分 3 轮（4, 4, 2）行级有界删除
        _insert_run_bundle(
            conn,
            run_id="r_many_commits",
            created_at=old_ts,
            uid=uid,
            with_commit=False,
            with_checkpoint=False,
            with_sample=False,
        )
        conn.execute(
            delivery_commit.insert(),
            [
                {
                    "crawl_run_id": "r_many_commits",
                    "sink_id": "mysql:default:items",
                    "commit_id": f"{i:032x}",
                    "evidence": {"committed": 1},
                }
                for i in range(1, 11)
            ],
        )

    pol = retention.RetentionPolicy(enabled=True, batch_limit=4)
    rep1 = retention.run_retention_pass(console_engine, policy=pol, now=now, dry_run=False)
    assert rep1["errors"] == []
    assert rep1["targets"]["delivery_commit"] == 4
    assert rep1["targets"]["run_checkpoint"] == 0

    rep2 = retention.run_retention_pass(console_engine, policy=pol, now=now, dry_run=False)
    assert rep2["targets"]["delivery_commit"] == 4
    rep3 = retention.run_retention_pass(console_engine, policy=pol, now=now, dry_run=False)
    assert rep3["targets"]["delivery_commit"] == 2

    with console_engine.connect() as conn:
        rem_cps = set(conn.scalars(sa.select(run_checkpoint.c.crawl_run_id)).all())
        assert rem_cps == {"r_multi_recent", "r_invalid_cp", "r_conflict_ev", "r_long_run", "r_pending_do"}
        # 验证 r_multi_recent 的两条检查点都完好无损
        assert (
            conn.scalar(
                sa.select(sa.func.count())
                .select_from(run_checkpoint)
                .where(run_checkpoint.c.crawl_run_id == "r_multi_recent")
            )
            == 2
        )
        rem_commits = set(conn.scalars(sa.select(delivery_commit.c.crawl_run_id)).all())
        assert rem_commits == {"r_conflict_ev", "r_long_run", "r_pending_do"}

    # P2-5: 验证 MySQL 8 编译 SQL 中 has_open_manual 显式包含 run_event.crawl_run_id = execution.crawl_run_id
    stmt = sa.select(crawl_run.c.id).where(
        *commits.settled_run_prunable_predicates(crawl_run.c, cutoff=old_ts)
    )
    compiled = str(stmt.compile(dialect=mysql.dialect()))
    assert "run_event.crawl_run_id = execution.crawl_run_id" in compiled


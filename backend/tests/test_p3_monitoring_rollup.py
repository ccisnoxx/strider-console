"""P3 / WP2 回归测试：存量爬虫零改动汇总、Telemetry v2 字段质量落库、TaskSpider 速率/ETA/停滞检测、Spider 总量未知与协作组归并。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import sqlalchemy as sa

from strider_console.models import (
    crawl_run,
    delivery_summary,
    deployment,
    execution,
    job,
    project,
    release,
    run_business_metrics,
    run_event,
    run_field_quality,
    run_quality_samples,
    trigger_record,
)
from strider_console.services import logs
from strider_console.services.monitoring_rollup import read_run_business_summary, rollup_runs
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_YAML = """apiVersion: strider.console/v1
project: p3_rollup
framework:
  name: strider
  version: 1.0.0a2+st402.1
spiders:
  - name: books
    kind: Spider
    factory: p3_rollup.workers:build_books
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
      properties: {}
    monitoring:
      field_expectations:
        - target: books_sink
          field: price
          type: number
          min_valid_ratio: 0.95
      sla:
        expected_duration_seconds: 600
        stall_timeout_seconds: 300
  - name: tasks_job
    kind: TaskSpider
    factory: p3_rollup.workers:build_tasks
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
      properties: {}
    monitoring:
      sla:
        expected_duration_seconds: 300
        stall_timeout_seconds: 120
"""


def _setup_db(tmp_path: Path):
    engine = make_sqlite_engine(tmp_path / "rollup.db")
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="p3_rollup", repository="repo_r"))
        conn.execute(
            release.insert().values(
                id="rel_r1",
                project_id="p3_rollup",
                git_sha="1" * 40,
                image_digest="sha256:" + "2" * 64,
                lock_digest="sha256:" + "3" * 64,
                manifest=MANIFEST_YAML,
                registry={
                    "books": "p3_rollup.workers:build_books",
                    "tasks_job": "p3_rollup.workers:build_tasks",
                },
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_r1",
                project_id="p3_rollup",
                release_id="rel_r1",
                environment="prod",
                pool="local",
                control_ref="ctrl-local",
                namespace="p3_rollup:prod:rel_r1:local:dep_r1",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={"app_redis": "r1", "app_mysql": "m1"},
                readiness={"ready": True, "backend": "local", "sink_targets": {"books_sink": "books_tbl"}},
            )
        )
        for jid, entry in (("job_books", "books"), ("job_tasks", "tasks_job")):
            conn.execute(
                job.insert().values(
                    id=jid,
                    project_id="p3_rollup",
                    deployment_id="dep_r1",
                    revision=1,
                    entry=entry,
                    parameters={},
                    mutex_rules={"overlap": "SKIP"},
                    acceptance_rules={},
                    recovery_mode="none",
                )
            )
    return engine


def _seed_run(
    engine: sa.Engine,
    *,
    job_id: str,
    entry: str,
    spider_kind: str,
    created_at: datetime,
    control_status: str,
    exit_status: str,
    acceptance_status: str,
    assessment_payload: dict,
    sink_summary: dict | None = None,
    members: int = 1,
):
    run_id = f"cr_{uuid4().hex}"
    tr_id = f"tr_{uuid4().hex}"
    exec_ids = [f"exec_{uuid4().hex}" for _ in range(members)]
    ctrl_ids = [f"run_{uuid4().hex}" for _ in range(members)]
    snap: dict = {
        "project_id": "p3_rollup",
        "job_id": job_id,
        "job_revision": 1,
        "entry": entry,
        "spider_kind": spider_kind,
        "parameters": {},
        "acceptance_rules": {},
        "recovery_mode": "none",
        "resource_keys": [],
        "trigger_id": tr_id,
        "crawl_run_id": run_id,
        "runtime_run_id": ctrl_ids[0],
        "execution_id": exec_ids[0],
        "control_run_id": ctrl_ids[0],
        "release": {"id": "rel_r1", "git_sha": "1" * 40},
        "deployment": {
            "id": "dep_r1",
            "environment": "prod",
            "backend": "local",
            "sink_targets": {"books_sink": "books_tbl"},
        },
    }
    if members > 1:
        snap["members"] = [
            {"execution_id": eid, "control_run_id": cid, "role": "seeder" if idx == 0 else "consumer", "slot": idx}
            for idx, (eid, cid) in enumerate(zip(exec_ids, ctrl_ids))
        ]
    with engine.begin() as conn:
        conn.execute(
            trigger_record.insert().values(
                id=tr_id,
                job_id=job_id,
                trigger_key=f"tk_{uuid4().hex}",
                source="manual",
                caller="op",
                request_digest="d" * 64,
                decision="ACCEPTED",
                response={"crawl_run_id": run_id},
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id=run_id,
                trigger_id=tr_id,
                runtime_run_id=ctrl_ids[0],
                snapshot=snap,
                acceptance_status=acceptance_status,
                created_at=created_at,
            )
        )
        for idx, (eid, cid) in enumerate(zip(exec_ids, ctrl_ids)):
            conn.execute(
                execution.insert().values(
                    id=eid,
                    crawl_run_id=run_id,
                    control_run_id=cid,
                    role="seeder" if (members > 1 and idx == 0) else ("consumer" if members > 1 else "worker"),
                    slot=idx,
                    attempt=1,
                    control_ref="ctrl-local",
                    namespace="p3_rollup:prod:rel_r1:local:dep_r1",
                    desired_state="RUN",
                    control_status=control_status,
                    exit_status=exit_status,
                    owner_epoch=1,
                    observed_at=created_at + timedelta(seconds=60),
                    exit_verified_at=(created_at + timedelta(seconds=60)) if exit_status == "VERIFIED" else None,
                    created_at=created_at,
                )
            )
        if sink_summary is not None:
            conn.execute(
                delivery_summary.insert().values(
                    crawl_run_id=run_id,
                    sink_id="books_sink",
                    scope="run",
                    revision=1,
                    summary=sink_summary,
                    basis={"sealed": True},
                )
            )
            assessment_payload = {**assessment_payload, "delivery_revisions": {"books_sink": 1}}
        conn.execute(
            run_event.insert().values(
                id=f"ev_{uuid4().hex}",
                crawl_run_id=run_id,
                execution_id=exec_ids[0],
                source="assessment",
                owner_epoch=1,
                event_key="1:assessment:00000000",
                occurred_at=created_at + timedelta(seconds=30),
                observed_at=created_at + timedelta(seconds=30),
                payload=assessment_payload,
            )
        )
    return run_id, exec_ids, ctrl_ids


def test_legacy_spider_rollup_without_sdk_and_spider_total_unknown(tmp_path: Path):
    engine = _setup_db(tmp_path)
    t0 = datetime(2026, 12, 16, 8, 0, 0)
    run_id, _, _ = _seed_run(
        engine,
        job_id="job_books",
        entry="books",
        spider_kind="Spider",
        created_at=t0,
        control_status="running",
        exit_status="PENDING",
        acceptance_status="PENDING",
        assessment_payload={"run_result": {"succeeded": 50, "dead": 1, "uncertain": 0}},
        sink_summary={
            "sink_id": "books_sink",
            "committed_count": 48,
            "inserted_count": 40,
            "updated_count": 8,
            "ignored_count": 2,
            "failed_count": 0,
            "breakdown_ambiguous": False,
        },
    )
    assert rollup_runs(engine, log_root="", node_proxies={}, now=t0 + timedelta(seconds=60)) == 1
    with engine.connect() as conn:
        row = conn.execute(
            sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == run_id)
        ).one()
        assert row.telemetry_completeness == "legacy_only"
        assert row.requests_succeeded == 50
        assert row.requests_dead == 1
        assert row.items_committed == 48
        assert row.items_inserted == 40
        assert row.items_updated == 8
        assert row.items_ignored == 2
        assert row.eta_status == "total_unknown"
        assert row.eta_reason == "spider_kind_unbounded"
        assert row.eta_seconds is None
        assert row.finalized is False


def test_task_spider_velocity_eta_and_stall_detection(tmp_path: Path):
    engine = _setup_db(tmp_path)
    t0 = datetime(2026, 12, 16, 9, 0, 0)
    run_id, exec_ids, _ = _seed_run(
        engine,
        job_id="job_tasks",
        entry="tasks_job",
        spider_kind="TaskSpider",
        created_at=t0,
        control_status="running",
        exit_status="PENDING",
        acceptance_status="PENDING",
        assessment_payload={
            "task_monitor": {
                "stock": {"total": 1000, "todo": 900, "doing": 10, "succeeded": 90, "failed": 0},
                "settlement": {"done": 90, "succeeded": 90, "failed": 0},
            }
        },
    )
    # 第 1 次采样：单点样本不足 -> insufficient_samples
    assert rollup_runs(engine, log_root="", node_proxies={}, now=t0 + timedelta(seconds=30)) == 1
    with engine.connect() as conn:
        s1 = read_run_business_summary(conn, run_id)
        assert s1["eta_status"] == "insufficient_samples"
        assert s1["eta_seconds"] is None

    # 60 秒后进展推进 60 条（有效速率 60 条/分，剩余 850 条 -> ETA 850s，且超过 SLA 300s 触发 overrun_risk）
    with engine.begin() as conn:
        conn.execute(
            run_event.insert().values(
                id=f"ev_{uuid4().hex}",
                crawl_run_id=run_id,
                execution_id=exec_ids[0],
                source="assessment",
                owner_epoch=1,
                event_key="1:assessment:00000001",
                occurred_at=t0 + timedelta(seconds=90),
                observed_at=t0 + timedelta(seconds=90),
                payload={
                    "task_monitor": {
                        "stock": {"total": 1000, "todo": 840, "doing": 10, "succeeded": 150, "failed": 0},
                        "settlement": {"done": 150, "succeeded": 150, "failed": 0},
                    }
                },
            )
        )
    assert rollup_runs(engine, log_root="", node_proxies={}, now=t0 + timedelta(seconds=90)) == 1
    with engine.connect() as conn:
        s2 = read_run_business_summary(conn, run_id)
        assert s2["eta_status"] == "estimated"
        assert s2["effective_rate_per_min"] == 60.0
        assert s2["eta_seconds"] == 850
        assert s2["overrun_risk"] is True

    # 继续 150 秒无进展（超过 stall_timeout_seconds=120s） -> 准确检测 stalled
    assert rollup_runs(engine, log_root="", node_proxies={}, now=t0 + timedelta(seconds=240)) == 1
    with engine.connect() as conn:
        s3 = read_run_business_summary(conn, run_id)
        assert s3["eta_status"] == "stalled"
        assert s3["eta_reason"] == "no_progress_window"
        assert s3["eta_seconds"] is None


def test_cooperative_group_telemetry_v2_rollup_merges_fields_samples_and_finalizes(tmp_path: Path):
    engine = _setup_db(tmp_path)
    log_root = tmp_path / "logs"
    t0 = datetime(2026, 12, 16, 10, 0, 0)
    run_id, _exec_ids, ctrl_ids = _seed_run(
        engine,
        job_id="job_books",
        entry="books",
        spider_kind="Spider",
        created_at=t0,
        control_status="succeeded",
        exit_status="VERIFIED",
        acceptance_status="PASSED",
        assessment_payload={"run_result": {"succeeded": 200, "dead": 0, "uncertain": 0}},
        members=2,
    )
    # 两个成员各自写出 summary.json（price 合计 180/200 合法 = 0.90 < 0.95 触发异常）
    for idx, cid in enumerate(ctrl_ids):
        jdir = logs.directory(log_root, cid, 1)
        j = logs.Journal(jdir, 65536, 2)
        j.write_summary(
            {
                "schema_version": 2,
                "updated_at": t0.timestamp() + 60,
                "has_gaps": False,
                "truncated": False,
                "metric": {
                    "succeeded": 100,
                    "failed": 2,
                    "parse_errors": 1 + idx,
                    "retries": 3,
                    "avg_latency_ms": 100.0 + idx * 50.0,
                    "p95_latency_ms": 250.0 + idx * 100.0,
                    "items_extracted": 100,
                    "items_validated": 90,
                    "custom": {"sku_filtered": 5},
                    "parsers": {"parse_detail": {"succeeded": 100, "errors": 1, "items": 100, "avg_latency_ms": 180.0}},
                },
                "field_quality": [
                    {
                        "target_name": "books_sink",
                        "field_name": "price",
                        "field_type": "number",
                        "stage": "validate",
                        "sample_rate": 1.0,
                        "total_records": 100,
                        "valid_count": 90,
                        "missing_count": 5,
                        "null_count": 5,
                        "empty_count": 0,
                        "type_error_count": 0,
                        "rule_error_count": 0,
                    }
                ],
                "samples": [
                    {
                        "target_name": "books_sink",
                        "parser_name": "parse_detail",
                        "field_name": "price",
                        "stage": "validate",
                        "error_code": "missing",
                        "expected_type": "number",
                        "record_fingerprint": f"deadbeef0000000{idx}",
                        "safe_hint": "missing_key",
                    }
                ],
            }
        )

    assert rollup_runs(engine, log_root=log_root, node_proxies={}, now=t0 + timedelta(seconds=70)) == 1
    with engine.connect() as conn:
        rbm = conn.execute(
            sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == run_id)
        ).one()
        assert rbm.finalized is True
        assert rbm.telemetry_completeness == "complete"
        assert rbm.parse_errors == 3
        assert rbm.retries_total == 6
        assert rbm.avg_latency_ms == 125.0
        assert rbm.p95_latency_ms == 350.0
        assert rbm.custom_metrics == {"sku_filtered": 10}
        assert rbm.field_anomaly_count == 1
        assert rbm.eta_status == "completed"

        fq = conn.execute(
            sa.select(run_field_quality).where(run_field_quality.c.crawl_run_id == run_id)
        ).one()
        assert fq.total_records == 200
        assert fq.valid_count == 180
        assert fq.missing_count == 10
        assert fq.null_count == 10
        assert fq.is_anomalous is True

        samples = conn.execute(
            sa.select(run_quality_samples).where(run_quality_samples.c.crawl_run_id == run_id)
        ).all()
        assert len(samples) == 2

    # 已封口后再次调用 rollup_runs 不再重复处理
    assert rollup_runs(engine, log_root=log_root, node_proxies={}, now=t0 + timedelta(seconds=120)) == 0


def test_p3_rollup_audit_regressions_stall_finalization_recovery_proxy_and_gauge(tmp_path: Path):
    from strider_console.manifest import CustomMetricDecl, MonitoringConfig
    from strider_console.models import resource_claim
    from strider_console.services.monitoring_rollup import _merge_member_summaries

    engine = _setup_db(tmp_path)
    t0 = datetime(2026, 12, 16, 11, 0, 0)

    # 1. 存量无进度观测的 Spider 与 BatchSpider 运行超 stall_timeout 不得误报 stalled
    legacy_run_id, _, _ = _seed_run(
        engine,
        job_id="job_books",
        entry="books",
        spider_kind="Spider",
        created_at=t0,
        control_status="running",
        exit_status="PENDING",
        acceptance_status="PENDING",
        assessment_payload={},
    )
    batch_run_id, _, _ = _seed_run(
        engine,
        job_id="job_books",
        entry="books",
        spider_kind="BatchSpider",
        created_at=t0,
        control_status="running",
        exit_status="PENDING",
        acceptance_status="PENDING",
        assessment_payload={"batch_monitor": {"batch_id": "b1"}, "inventory": {"queue": {"ready": 12, "processing": 2}}},
    )
    assert rollup_runs(engine, log_root="", node_proxies={}, now=t0 + timedelta(seconds=900)) == 2
    with engine.connect() as conn:
        s_legacy = read_run_business_summary(conn, legacy_run_id)
        s_batch = read_run_business_summary(conn, batch_run_id)
        assert s_legacy["eta_status"] == "total_unknown"
        assert s_batch["eta_status"] == "total_unknown"
        assert s_batch["work_todo"] == 12
        assert s_batch["work_doing"] == 2

    # 2. 终态但仍持有 resource_claim 时不得过早封口；释放后可封口；恢复 attempt=2 读新 execution assessment
    rec_run_id, rec_execs, rec_ctrls = _seed_run(
        engine,
        job_id="job_books",
        entry="books",
        spider_kind="Spider",
        created_at=t0 + timedelta(minutes=1),
        control_status="failed",
        exit_status="VERIFIED",
        acceptance_status="FAILED",
        assessment_payload={"run_result": {"succeeded": 5, "dead": 5, "uncertain": 0}},
        sink_summary={
            "sink_id": "books_sink",
            "committed_count": None,
            "failed_count": None,
            "breakdown_ambiguous": True,
        },
    )
    with engine.begin() as conn:
        conn.execute(
            resource_claim.insert().values(
                resource_key="rk_lock_1",
                crawl_run_id=rec_run_id,
                generation=1,
            )
        )
    assert rollup_runs(engine, log_root="", node_proxies={}, now=t0 + timedelta(minutes=2)) == 1
    with engine.connect() as conn:
        r_held = conn.execute(
            sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == rec_run_id)
        ).one()
        assert r_held.finalized is False
        # committed_count=None 严禁伪造归零
        assert r_held.items_committed is None
        assert r_held.items_failed is None

    # 释放占用后封口
    with engine.begin() as conn:
        conn.execute(resource_claim.delete().where(resource_claim.c.crawl_run_id == rec_run_id))
    assert rollup_runs(engine, log_root="", node_proxies={}, now=t0 + timedelta(minutes=5)) == 1
    with engine.connect() as conn:
        assert (
            conn.scalar(
                sa.select(run_business_metrics.c.finalized).where(
                    run_business_metrics.c.crawl_run_id == rec_run_id
                )
            )
            is True
        )

    # 触发恢复 attempt=2：attempt=1 superseded，crawl_run.acceptance_status 回到 PENDING，attempt=2 写新 assessment
    ex2 = f"exec_{uuid4().hex}"
    ctrl2 = f"run_{uuid4().hex}"
    with engine.begin() as conn:
        conn.execute(execution.update().where(execution.c.id == rec_execs[0]).values(superseded=True))
        conn.execute(
            crawl_run.update().where(crawl_run.c.id == rec_run_id).values(acceptance_status="PASSED")
        )
        conn.execute(
            execution.insert().values(
                id=ex2,
                crawl_run_id=rec_run_id,
                control_run_id=ctrl2,
                role="worker",
                slot=0,
                attempt=2,
                control_ref="ctrl-local",
                namespace="p3_rollup:prod:rel_r1:local:dep_r1",
                desired_state="RUN",
                control_status="succeeded",
                exit_status="VERIFIED",
                owner_epoch=1,
                observed_at=t0 + timedelta(minutes=6),
                exit_verified_at=t0 + timedelta(minutes=6),
                created_at=t0 + timedelta(minutes=5, seconds=30),
            )
        )
        conn.execute(
            run_event.insert().values(
                id=f"ev_{uuid4().hex}",
                crawl_run_id=rec_run_id,
                execution_id=ex2,
                source="assessment",
                owner_epoch=1,
                event_key="2:assessment:00000000",
                occurred_at=t0 + timedelta(minutes=6),
                observed_at=t0 + timedelta(minutes=6),
                payload={"run_result": {"succeeded": 88, "dead": 0, "uncertain": 0}},
            )
        )
    assert rollup_runs(engine, log_root="", node_proxies={}, now=t0 + timedelta(minutes=6, seconds=10)) == 1
    with engine.connect() as conn:
        r_rec = conn.execute(
            sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == rec_run_id)
        ).one()
        assert r_rec.acceptance_status == "PASSED"
        assert r_rec.requests_succeeded == 88
        assert r_rec.finalized is True

    # 3. 协作组 kind=gauge 自定义指标按成员均值而非 N 倍累加
    cfg = MonitoringConfig(
        custom_metrics=(
            CustomMetricDecl(name="hit_rate", label="命中率", kind="gauge"),
            CustomMetricDecl(name="sku_cnt", label="SKU", kind="counter"),
        )
    )
    merged = _merge_member_summaries(
        [
            ("e1", {"metric": {"succeeded": 10, "failed": 0, "custom": {"hit_rate": 0.8, "sku_cnt": 5}}}),
            ("e2", {"metric": {"succeeded": 10, "failed": 0, "custom": {"hit_rate": 0.6, "sku_cnt": 7}}}),
        ],
        mon_cfg=cfg,
    )
    assert merged["metric"]["custom"] == {"hit_rate": 0.7, "sku_cnt": 12}

    # 4. 远端节点代理瞬时失败不得清空已落库的遥测字段质量与均值，并保持 finalized=False 等待重试
    log_root = tmp_path / "logs_proxy"
    px_run_id, _, px_ctrls = _seed_run(
        engine,
        job_id="job_books",
        entry="books",
        spider_kind="Spider",
        created_at=t0 + timedelta(minutes=10),
        control_status="running",
        exit_status="PENDING",
        acceptance_status="PENDING",
        assessment_payload={},
    )
    with engine.begin() as conn:
        snap_px = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == px_run_id))
        snap_px = {
            **snap_px,
            "deployment": {
                **snap_px["deployment"],
                "backend": "docker",
                "node": {"id": "node-px"},
            },
        }
        conn.execute(crawl_run.update().where(crawl_run.c.id == px_run_id).values(snapshot=snap_px))
    jdir = logs.directory(log_root, px_ctrls[0], 1, node_id="node-px")
    logs.Journal(jdir, 65536, 2).write_summary(
        {
            "schema_version": 2,
            "updated_at": (t0 + timedelta(minutes=10, seconds=30)).timestamp(),
            "has_gaps": False,
            "truncated": False,
            "metric": {"succeeded": 30, "failed": 0, "avg_latency_ms": 120.0, "custom": {"sku_cnt": 4}},
            "field_quality": [
                {
                    "target_name": "books_sink",
                    "field_name": "price",
                    "field_type": "number",
                    "stage": "validate",
                    "sample_rate": 1.0,
                    "total_records": 30,
                    "valid_count": 20,
                    "missing_count": 10,
                    "null_count": 0,
                    "empty_count": 0,
                    "type_error_count": 0,
                    "rule_error_count": 0,
                }
            ],
            "samples": [],
        }
    )
    assert rollup_runs(engine, log_root=log_root, node_proxies={}, now=t0 + timedelta(minutes=10, seconds=35)) == 1
    # 终态切换但本地无目录且远程代理不可达 -> 保留先前遥测指标、标 partial_gaps、不提前封口
    with engine.begin() as conn:
        conn.execute(
            execution.update()
            .where(execution.c.crawl_run_id == px_run_id)
            .values(control_status="succeeded", exit_status="VERIFIED")
        )
        conn.execute(
            crawl_run.update().where(crawl_run.c.id == px_run_id).values(acceptance_status="PASSED")
        )
    assert (
        rollup_runs(
            engine,
            log_root="",
            node_proxies={"node-px": {"base_url": "http://127.0.0.1:1", "token": "t"}},
            now=t0 + timedelta(minutes=11, seconds=30),
        )
        == 1
    )
    with engine.connect() as conn:
        r_px = conn.execute(
            sa.select(run_business_metrics).where(run_business_metrics.c.crawl_run_id == px_run_id)
        ).one()
        assert r_px.finalized is False
        assert r_px.telemetry_completeness == "partial_gaps"
        assert r_px.avg_latency_ms == 120.0
        assert r_px.field_anomaly_count == 1
        assert r_px.custom_metrics == {"sku_cnt": 4}

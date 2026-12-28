"""批次 3 架构深水区回归测试：
1. 后台证据增量化接通主结算路径（每 sink 持久化水位、单轮批量/时间/收据预算、诊断按 request_id 精确过滤）；
2. NodeAgent worker_image 与发布物不可变 image_id 强绑定及容器创建后实际镜像核验；
3. MetricsSnapshotCache 抓取成本隔离、新鲜度、失败过期标记与服务集成；
4. 多线程 Barrier 并发资源申请/释放与旧代次守卫。
"""

from __future__ import annotations

import json
import os
import threading
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
import sqlalchemy as sa

from strider_console.adapters.strider.commits import read_inputs
from strider_console.adapters.strider.output import DockerLoggingBackend
from strider_console.metrics import MetricsServer, MetricsSnapshotCache
from strider_console.models import (
    crawl_run,
    delivery_commit,
    deployment,
    dispatch_outbox,
    execution,
    job,
    project,
    release,
    resource_claim,
    run_event,
    trigger_record,
)
from strider_console.node_agent import NodeAgent, NodeConfig, NodeConfigError, verify_worker_image
from strider_console.services import commits, delivery, logs, resources
from tests.fixtures_settlement import freeze_transaction


def _make_fake_biz_mysql_engine() -> sa.Engine:
    """用内存 SQLite 模拟业务 MySQL 的 strider_sink_commits 与 strider_sink_receipts 表。"""
    eng = sa.create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=sa.pool.StaticPool,
    )
    with eng.begin() as conn:
        conn.exec_driver_sql(
            """
            CREATE TABLE strider_sink_commits (
                commit_id VARCHAR(32) PRIMARY KEY,
                run_id VARCHAR(64) NOT NULL,
                sink_id VARCHAR(128) NOT NULL,
                request_id VARCHAR(128) NOT NULL,
                target_table VARCHAR(128) NOT NULL,
                fencing_token INTEGER NOT NULL,
                write_policy VARCHAR(32) NOT NULL,
                result TEXT NOT NULL
            )
            """
        )
        conn.exec_driver_sql(
            """
            CREATE TABLE strider_sink_receipts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id VARCHAR(64) NOT NULL,
                pipeline_name VARCHAR(128) NOT NULL,
                request_id VARCHAR(128) NOT NULL,
                fencing_token INTEGER NOT NULL
            )
            """
        )
    return eng


def _insert_biz_commits(biz_engine: sa.Engine, run_id: str, sink_id: str, table: str, count: int, offset: int = 0):
    with biz_engine.begin() as conn:
        for i in range(1, count + 1):
            idx = offset + i
            cid = f"{idx:032x}"
            req_id = f"req_{sink_id}_{idx:04d}"
            metrics = {
                "ok": True,
                "status": "committed",
                "breakdown_ambiguous": False,
                "receipt_reserved_count": 1,
                "committed_count": 1,
                "duplicate_count": 0,
                "warning_count": 0,
                "failed_count": 0,
                "inserted_count": 1,
                "updated_count": 0,
                "ignored_count": 0,
                "affected_rows": 1,
            }
            conn.execute(
                sa.text(
                    "INSERT INTO strider_sink_commits "
                    "(commit_id, run_id, sink_id, request_id, target_table, fencing_token, write_policy, result) "
                    "VALUES (:cid, :run, :sink, :req, :tbl, 1, 'strict', :res)"
                ),
                {
                    "cid": cid,
                    "run": run_id,
                    "sink": sink_id,
                    "req": req_id,
                    "tbl": table,
                    "res": json.dumps(metrics),
                },
            )
            conn.execute(
                sa.text(
                    "INSERT INTO strider_sink_receipts (run_id, pipeline_name, request_id, fencing_token) "
                    "VALUES (:run, :sink, :req, 1)"
                ),
                {"run": run_id, "sink": sink_id, "req": req_id},
            )


def _seed_console_run_for_sinks(conn, run_id: str, runtime_id: str, sink_targets: dict[str, str]):
    if not conn.scalar(sa.select(project.c.id).where(project.c.id == "b3p")):
        conn.execute(project.insert().values(id="b3p", repository="https://example.com/b3p.git"))
        conn.execute(
            release.insert().values(
                id="rel_b3",
                project_id="b3p",
                git_sha="9" * 40,
                image_digest="sha256:" + "9" * 64,
                lock_digest="sha256:" + "9" * 64,
                manifest="apiVersion: strider.console/v1",
                registry={"s": "m:f"},
                framework_version="1.0.0a2",
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_b3",
                project_id="b3p",
                release_id="rel_b3",
                environment="prod",
                pool="default",
                control_ref="ctrl_b3",
                namespace="ns_b3",
                config_revision="c1",
                binding_revision="b1",
                bindings={},
                readiness={"strict": True},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_b3",
                project_id="b3p",
                deployment_id="dep_b3",
                revision=1,
                entry="s",
                parameters={},
                mutex_rules={},
                acceptance_rules={},
                recovery_mode="none",
            )
        )
    res_keys = [resources.mysql_key("srv_b3", "biz_b3", tbl) for tbl in sink_targets.values()]
    snap = {
        "project_id": "b3p",
        "job_id": "job_b3",
        "entry": "s",
        "spider_kind": "Spider",
        "trigger_id": f"tr_{run_id}",
        "crawl_run_id": run_id,
        "runtime_run_id": runtime_id,
        "control_run_id": runtime_id,
        "execution_id": f"exec_{run_id}",
        "parameters": {},
        "acceptance_rules": {},
        "recovery_mode": "none",
        "resource_keys": res_keys,
        "deployment": {
            "id": "dep_b3",
            "environment": "prod",
            "pool": "default",
            "backend": "local",
            "control_ref": "ctrl_b3",
            "namespace": "ns_b3",
            "sink_targets": sink_targets,
        },
    }
    freeze_transaction(snap, version="1")
    conn.execute(
        trigger_record.insert().values(
            id=f"tr_{run_id}",
            job_id="job_b3",
            trigger_key=f"tk_{run_id}",
            source="manual",
            caller="tester",
            request_digest="d" * 32,
            decision="ACCEPTED",
            response={"decision": "ACCEPTED"},
        )
    )
    conn.execute(
        crawl_run.insert().values(
            id=run_id, trigger_id=f"tr_{run_id}", runtime_run_id=runtime_id, snapshot=snap
        )
    )
    conn.execute(
        execution.insert().values(
            id=f"exec_{run_id}",
            crawl_run_id=run_id,
            control_run_id=runtime_id,
            role="solo",
            slot=0,
            attempt=1,
            control_ref="ctrl_b3",
            namespace="ns_b3",
            control_status="succeeded",
            exit_status="VERIFIED",
            owner_epoch=1,
            evidence_status="CONFIRMED",
        )
    )
    return snap


# ---------------------------------------------------------------------------
# 1. 后台证据增量化、单轮预算与诊断按 key 精确查询
# ---------------------------------------------------------------------------


def test_b3_incremental_settlement_watermarks_budget_and_filtered_diagnostics(console_engine):
    biz_engine = _make_fake_biz_mysql_engine()
    try:
        run_id = "cr_b3_inc_1"
        runtime_id = "run_" + "a" * 32
        sink_targets = {"sink_a": "items_a", "sink_b": "items_b"}
        _insert_biz_commits(biz_engine, runtime_id, "sink_a", "items_a", count=80, offset=0)
        _insert_biz_commits(biz_engine, runtime_id, "sink_b", "items_b", count=40, offset=1000)

        with console_engine.begin() as conn:
            snap = _seed_console_run_for_sinks(conn, run_id, runtime_id, sink_targets)

        # 第 1 轮（单轮预算 batch_limit=50）：双未完成 sink 公平分配配额，各读 25 条，互不饥饿
        with console_engine.begin() as conn:
            wm1 = commits.archived_watermarks(conn, run_id)
            assert wm1 == {}
        with biz_engine.connect() as bconn:
            inp1 = read_inputs(
                bconn, snap, "srv_b3", "biz_b3", watermarks=wm1, batch_limit=50, time_budget_sec=5.0
            )
        assert len(inp1["sink_a"]["commits"]) == 25
        assert inp1["sink_a"]["receipts"] is None  # 未封口中间批次跳过全量 receipts
        assert inp1["sink_a"]["seal"]["has_more"] is True
        assert len(inp1["sink_b"]["commits"]) == 25
        assert inp1["sink_b"]["receipts"] is None
        assert inp1["sink_b"]["seal"]["has_more"] is True

        with console_engine.begin() as conn:
            sums1 = commits.summarize(conn, snap, inp1, persist=True)
        by_sink1 = {s["sink_id"]: s for s in sums1}
        assert by_sink1["sink_a"]["watermark"]["sealed"] is False
        assert "evidence_scan_incomplete" in by_sink1["sink_a"]["coverage"]["gaps"]
        assert by_sink1["sink_b"]["watermark"]["sealed"] is False
        assert "evidence_scan_incomplete" in by_sink1["sink_b"]["coverage"]["gaps"]

        # 第 2 轮：自动跨轮轮转至 sink_b，sink_b 读完剩余 15 条并封口，余量 35 条顺延给 sink_a
        with console_engine.begin() as conn:
            wm2 = commits.archived_watermarks(conn, run_id)
            assert wm2 == {"sink_a": f"{25:032x}", "sink_b": f"{1025:032x}"}
            assert wm2.next_sink == "sink_b"
        with biz_engine.connect() as bconn:
            inp2 = read_inputs(
                bconn, snap, "srv_b3", "biz_b3", watermarks=wm2, batch_limit=50, time_budget_sec=5.0
            )
        assert len(inp2["sink_b"]["commits"]) == 15
        assert inp2["sink_b"]["receipts"] is not None  # 封口批次精确核对收据
        assert len(inp2["sink_a"]["commits"]) == 35
        assert inp2["sink_a"]["receipts"] is None

        with console_engine.begin() as conn:
            sums2 = commits.summarize(conn, snap, inp2, persist=True)
        by_sink2 = {s["sink_id"]: s for s in sums2}
        assert by_sink2["sink_b"]["watermark"]["sealed"] is True
        assert by_sink2["sink_b"]["coverage"]["complete"] is True
        assert by_sink2["sink_b"]["commit_count"] == 40
        assert by_sink2["sink_a"]["watermark"]["sealed"] is False

        # 第 3 轮：未完成 sink_a 优先读完剩余 20 条并完整封口；已封口 sink_b 走轻量复核（0 行回读）
        with console_engine.begin() as conn:
            wm3 = commits.archived_watermarks(conn, run_id)
            assert wm3 == {"sink_a": f"{60:032x}", "sink_b": f"{1040:032x}"}
        with biz_engine.connect() as bconn:
            inp3 = read_inputs(
                bconn, snap, "srv_b3", "biz_b3", watermarks=wm3, batch_limit=50, time_budget_sec=5.0
            )
        assert len(inp3["sink_a"]["commits"]) == 20
        assert inp3["sink_b"]["commits"] == []
        assert inp3["sink_b"]["recheck_unchanged"] is True
        with console_engine.begin() as conn:
            sums3 = commits.summarize(conn, snap, inp3, persist=True)
        by_sink3 = {s["sink_id"]: s for s in sums3}
        assert by_sink3["sink_a"]["coverage"]["complete"] is True
        assert by_sink3["sink_a"]["commit_count"] == 80
        assert by_sink3["sink_b"]["coverage"]["complete"] is True
        assert by_sink3["sink_b"]["commit_count"] == 40

        # 第 4 轮（长期未结算重查）：双 sink 均命中水位顶部，零重复回读 commits
        with console_engine.begin() as conn:
            wm4 = commits.archived_watermarks(conn, run_id)
        with biz_engine.connect() as bconn:
            inp4 = read_inputs(
                bconn, snap, "srv_b3", "biz_b3", watermarks=wm4, batch_limit=50, time_budget_sec=5.0
            )
            assert inp4["sink_a"]["commits"] == [] and inp4["sink_b"]["commits"] == []

            # 收据预算超限明确报错 receipt_budget_exceeded，不静默截断也不 OOM
            inp_over = read_inputs(
                bconn, snap, "srv_b3", "biz_b3", watermarks=wm4, batch_limit=50, max_receipt_rows=10
            )
            assert inp_over["sink_a"]["error"] == "receipt_budget_exceeded"

            # 诊断按目标 request_ids 精确过滤：120 条总记录中仅返回请求的 2 条
            filtered = read_inputs(
                bconn,
                snap,
                "srv_b3",
                "biz_b3",
                request_ids={"req_sink_a_0003", "req_sink_b_1005"},
            )
            assert [c["request_id"] for c in filtered["sink_a"]["commits"]] == ["req_sink_a_0003"]
            assert [c["request_id"] for c in filtered["sink_b"]["commits"]] == ["req_sink_b_1005"]
            assert sum(filtered["sink_a"]["receipts"].values()) == 1
            assert sum(filtered["sink_b"]["receipts"].values()) == 1
    finally:
        biz_engine.dispose()


# ---------------------------------------------------------------------------
# 2. NodeAgent worker_image 与发布物不可变 image_id 强绑定及容器镜像审计
# ---------------------------------------------------------------------------


def _spawn_for_audit(backend, run_id):
    # 仅替换底层 Docker 调用，保留日志后端正常的非投种启动合同。
    token = "test-activation"
    backend.spawn(
        run_id=run_id, owner_epoch=1, target="audit.workers:build", env={},
        activation_token=token, activation_timeout_seconds=10,
        bootstrap_envelope={
            "parameters": {}, "activation_token": token, "owner_epoch": 1, "heartbeat_interval": 5,
            "store_config": {"namespace": "audit", "host": "127.0.0.1", "port": 6379, "db": 0},
            "request_digest": "b" * 64, "host_id": "host", "supervisor_id": "supervisor",
        },
    )


def test_b3_node_agent_worker_image_binding_and_container_audit(redis_factory, tmp_path):
    from test_node_agent import _prepare_remote_publication

    pub_root = tmp_path / "pub"
    log_root = tmp_path / "logs"
    pub_root.mkdir()
    log_root.mkdir()
    ctrl_redis = redis_factory("b3_na_ctrl")
    biz_redis = redis_factory("b3_na_biz")
    meta = _prepare_remote_publication(
        pub_root, biz_redis, project_id="b3na", entry="img_sync", target_id="dep_b3_na"
    )
    expected_id = meta["checks"]["image_id"]

    # 1. verify_worker_image 校验：一致放行，不符立拒
    ok_runner = lambda cmd: SimpleNamespace(returncode=0, stdout=expected_id + "\n", stderr="")
    assert (
        verify_worker_image(
            "docker", "registry.example.com/b3:prod", expected_image_id=expected_id, command_runner=ok_runner
        )
        == expected_id
    )
    bad_runner = lambda cmd: SimpleNamespace(returncode=0, stdout="sha256:" + "f" * 64 + "\n", stderr="")
    with pytest.raises(NodeConfigError, match="worker_image_mismatch"):
        verify_worker_image(
            "docker", "registry.example.com/b3:prod", expected_image_id=expected_id, command_runner=bad_runner
        )

    # 2. NodeAgent 启动校验：可变 tag 被解析并锁定为不可变 image_id，拒绝漂移镜像
    def _runner_ok(cmd):
        if cmd[:2] == ["docker", "version"]:
            return SimpleNamespace(returncode=0, stdout="27.5.1\n", stderr="")
        if cmd[:3] == ["docker", "image", "inspect"]:
            return SimpleNamespace(returncode=0, stdout=expected_id + "\n", stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    cfg_ok = NodeConfig(
        node_id="node_b3_1",
        deployment_id=meta["target_id"],
        publications_root=str(pub_root),
        log_root=str(log_root),
        control_redis=ctrl_redis.endpoint,
        worker_image="registry.example.com/b3:mutable-tag",
        capacity=2,
        log_proxy_token="b3-tok-123",
        log_proxy_host="127.0.0.1",
        log_proxy_port=0,
        checks=meta["checks"],
        verify_docker=True,
        reconcile_on_start=False,
    )
    agent = NodeAgent(cfg_ok, command_runner=_runner_ok)
    agent.start(start_supervisor=False)
    try:
        assert agent.backend.image == expected_id
        st = agent.health_status()
        assert st["expected_image_id"] == expected_id
        assert st["verified_worker_image_id"] == expected_id
    finally:
        agent.stop()

    # worker_image 留空 / "auto" 时直接推导不可变 image_id
    cfg_auto = NodeConfig(
        node_id="node_b3_2",
        deployment_id=meta["target_id"],
        publications_root=str(pub_root),
        log_root=str(log_root),
        control_redis=ctrl_redis.endpoint,
        worker_image="",
        capacity=2,
        log_proxy_token="b3-tok-456",
        log_proxy_host="127.0.0.1",
        log_proxy_port=0,
        checks=meta["checks"],
        verify_docker=False,
        reconcile_on_start=False,
    )
    agent_auto = NodeAgent(cfg_auto)
    agent_auto.start(start_supervisor=False)
    try:
        assert agent_auto.backend.image == expected_id
    finally:
        agent_auto.stop()

    # 3. DockerLoggingBackend.spawn 容器创建后实际镜像 ID 审计（不符写入 worker_image_mismatch 缺口）
    out_r, out_w = os.pipe()
    err_r, err_w = os.pipe()
    with os.fdopen(out_w, "wb"), os.fdopen(err_w, "wb"):
        pass

    class _DoneProc:
        returncode = 0
        def wait(self, timeout=None): return 0
        def poll(self): return 0
        def terminate(self): pass

    mismatch_img = "sha256:" + "0" * 64
    backend = DockerLoggingBackend(
        expected_id,
        log_root,
        node_id="node_b3_audit",
        log_stream_factory=lambda _ref: (_DoneProc(), os.fdopen(out_r, "rb"), os.fdopen(err_r, "rb")),
        command_runner=lambda cmd: SimpleNamespace(returncode=0, stdout=mismatch_img + "\n", stderr=""),
        expected_image_id=expected_id,
        verify_container_image=True,
    )
    run_id = "run_" + "c" * 32
    with patch(
        "strider_console.adapters.strider.output.DockerExecutionBackend.spawn",
        return_value=SimpleNamespace(execution_ref="docker:cid_audit_1"),
    ):
        _spawn_for_audit(backend, run_id)
    assert backend.flush(timeout=3.0) is True
    page = logs.Reader(logs.directory(log_root, run_id, 1, node_id="node_b3_audit"), "exec_1", 1).page(None, 20)
    mismatch_ev = next(
        e for e in page["events"] if e["type"] == "gap" and e.get("reason") == "worker_image_mismatch"
    )
    assert mismatch_ev["fields"]["actual_image_id"] == mismatch_img
    assert mismatch_ev["fields"]["expected_image_id"] == expected_id


# ---------------------------------------------------------------------------
# 3. MetricsSnapshotCache 成本隔离、新鲜度与采集失败过期告警
# ---------------------------------------------------------------------------


def test_b3_metrics_snapshot_cache_bounds_scrape_cost_and_exposes_staleness():
    wall = [1700000000.0]
    mono = [100.0]
    calls = [0]
    fail_next = [False]

    def _collect() -> str:
        calls[0] += 1
        if fail_next[0]:
            raise RuntimeError("mysql_temporarily_down")
        return f"# TYPE demo_val gauge\ndemo_val {calls[0]}\n"

    cache = MetricsSnapshotCache(
        _collect,
        scope="platform",
        refresh_interval_sec=10.0,
        stale_after_sec=25.0,
        clock=lambda: wall[0],
        monotonic=lambda: mono[0],
    )

    # 窗口内连续 5 次抓取只执行 1 次真实采集
    out1 = cache.render()
    for _ in range(4):
        mono[0] += 1.0
        wall[0] += 1.0
        assert "demo_val 1" in cache.render()
    assert calls[0] == 1
    assert 'strider_metrics_snapshot_stale{scope="platform"} 0' in out1
    assert 'strider_metrics_collection_errors_total{scope="platform"} 0' in out1

    # 刷新周期到期且采集失败：保留上次快照，但显式暴露 stale=1 与 errors_total=1
    mono[0] += 12.0
    wall[0] += 12.0
    fail_next[0] = True
    out_failed = cache.render()
    assert calls[0] == 2
    assert "demo_val 1" in out_failed
    assert 'strider_metrics_snapshot_stale{scope="platform"} 1' in out_failed
    assert 'strider_metrics_collection_errors_total{scope="platform"} 1' in out_failed

    # 恢复后重新采集成功，stale 恢复 0 且 demo_val 刷新
    fail_next[0] = False
    mono[0] += 12.0
    wall[0] += 12.0
    out_ok = cache.render()
    assert calls[0] == 3
    assert "demo_val 3" in out_ok
    assert 'strider_metrics_snapshot_stale{scope="platform"} 0' in out_ok
    assert 'strider_metrics_collection_errors_total{scope="platform"} 1' in out_ok

    # 验证 MetricsServer 启用后台刷新缓存模式可正常提供 /metrics 并优雅停机
    srv_calls = [0]

    def _srv_collect():
        srv_calls[0] += 1
        return f"srv_gauge {srv_calls[0]}\n"

    srv = MetricsServer(host="127.0.0.1", port=0, collector=_srv_collect, refresh_interval_sec=30.0)
    srv.start()
    try:
        for _ in range(3):
            with urllib.request.urlopen(f"{srv.base_url}/metrics", timeout=3) as resp:
                text = resp.read().decode("utf-8")
                assert "srv_gauge 1" in text
                assert 'strider_metrics_snapshot_stale{scope="platform"} 0' in text
        assert srv_calls[0] == 1
    finally:
        srv.stop()


# ---------------------------------------------------------------------------
# 4. 多连接并发 Barrier 抢占/释放/旧代次守卫（文件型 SQLite 并发压测映射 MySQL 门禁逻辑）
# ---------------------------------------------------------------------------


def test_b3_multithread_barrier_reserve_release_and_stale_generation_guard(tmp_path):
    from tests._sqlite_compat import make_sqlite_engine

    engine = make_sqlite_engine(tmp_path / "b3_race.sqlite")
    try:
        k1 = resources.mysql_key("srv_race", "db_race", "t_alpha")
        k2 = resources.mysql_key("srv_race", "db_race", "t_beta")
        n = 6
        barrier = threading.Barrier(n)
        winners: list[tuple[str, dict[str, int]]] = []
        busies: list[str] = []
        guard = threading.Lock()

        def _worker(idx: int):
            r_id = f"run_local_race_{idx}"
            j_id = f"job_local_race_{idx}"
            keys = [k1, k2] if idx % 2 == 0 else [k2, k1]
            barrier.wait(timeout=5.0)
            try:
                with engine.begin() as conn:
                    gens = resources.reserve(conn, j_id, keys)
                    conn.execute(
                        resource_claim.update()
                        .where(resource_claim.c.resource_key.in_(gens))
                        .values(crawl_run_id=r_id, reason="race")
                    )
                with guard:
                    winners.append((r_id, gens))
            except resources.Busy:
                with guard:
                    busies.append(r_id)

        ts = [threading.Thread(target=_worker, args=(i,)) for i in range(n)]
        for t in ts:
            t.start()
        for t in ts:
            t.join(timeout=10.0)
            assert not t.is_alive()

        assert len(winners) == 1
        assert len(busies) == n - 1
        win_run, win_gens = winners[0]

        # 释放后新运行抢占使代次 +1，随后迟到的旧代次释放绝不能释放新占用
        with engine.begin() as conn:
            assert set(resources.release_claims(conn, win_run, win_gens)) == set(win_gens)
        with engine.begin() as conn:
            gens2 = resources.reserve(conn, "job_successor", [k1, k2])
            conn.execute(
                resource_claim.update()
                .where(resource_claim.c.resource_key.in_(gens2))
                .values(crawl_run_id="run_successor", reason="next")
            )
        assert gens2[k1] == win_gens[k1] + 1
        with engine.begin() as conn:
            assert resources.release_claims(conn, win_run, win_gens) == {}
            owners = dict(
                conn.execute(
                    sa.select(resource_claim.c.resource_key, resource_claim.c.crawl_run_id)
                    .where(resource_claim.c.resource_key.in_([k1, k2]))
                ).all()
            )
        assert owners == {k1: "run_successor", k2: "run_successor"}
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 5. 批次 3 复核回归：乱序 UUID 提交补扫防活锁、BatchSpider not_due 预算、**kwargs、
#    MetricsSnapshotCache 真单飞与故障冷却、3-arg CommandRunner & 非阻塞镜像审计、inherit 竞态
# ---------------------------------------------------------------------------


def _insert_custom_biz_commits(biz_engine: sa.Engine, run_id: str, sink_id: str, table: str, items: list[tuple[str, str]]):
    with biz_engine.begin() as conn:
        for cid, req_id in items:
            metrics = {
                "ok": True,
                "status": "committed",
                "breakdown_ambiguous": False,
                "receipt_reserved_count": 1,
                "committed_count": 1,
                "duplicate_count": 0,
                "warning_count": 0,
                "failed_count": 0,
                "inserted_count": 1,
                "updated_count": 0,
                "ignored_count": 0,
                "affected_rows": 1,
            }
            conn.execute(
                sa.text(
                    "INSERT INTO strider_sink_commits "
                    "(commit_id, run_id, sink_id, request_id, target_table, fencing_token, write_policy, result) "
                    "VALUES (:cid, :run, :sink, :req, :tbl, 1, 'strict', :res)"
                ),
                {
                    "cid": cid,
                    "run": run_id,
                    "sink": sink_id,
                    "req": req_id,
                    "tbl": table,
                    "res": json.dumps(metrics),
                },
            )
            conn.execute(
                sa.text(
                    "INSERT INTO strider_sink_receipts (run_id, pipeline_name, request_id, fencing_token) "
                    "VALUES (:run, :sink, :req, 1)"
                ),
                {"run": run_id, "sink": sink_id, "req": req_id},
            )


def test_b3_incremental_out_of_order_uuid_commits_rescan_without_livelock(console_engine):
    """回归 P1：MysqlReceiptStore 使用随机 uuid4().hex，恢复或乱序批次产生 < archived_max 的新提交时不得永久活锁。"""
    biz_engine = _make_fake_biz_mysql_engine()
    try:
        run_id = "cr_b3_ooo_1"
        runtime_id = "run_" + "e" * 32
        sink_targets = {"sink_a": "items_ooo"}
        # Attempt 1：写入 30 条偶数高区间提交并完成首次封口（0x2000, 0x2002, ..., 0x203a）
        initial_items = [(f"{0x2000 + i * 2:032x}", f"req_init_{i:03d}") for i in range(30)]
        _insert_custom_biz_commits(biz_engine, runtime_id, "sink_a", "items_ooo", initial_items)

        with console_engine.begin() as conn:
            snap = _seed_console_run_for_sinks(conn, run_id, runtime_id, sink_targets)

        # 首轮直接封口 30 条（archived_max = 0x203a）
        with biz_engine.connect() as bconn:
            inp0 = read_inputs(bconn, snap, "srv_b3", "biz_b3", watermarks={}, batch_limit=50, time_budget_sec=5.0)
        with console_engine.begin() as conn:
            s0 = commits.summarize(conn, snap, inp0, persist=True)[0]
        assert s0["watermark"]["sealed"] is True
        assert s0["commit_count"] == 30

        # Attempt 2（恢复/乱序）：插入 12 条 commit_id < archived_max 的新提交（含区间前部与交错中段）
        late_items = [
            *[(f"{0x0100 + i:032x}", f"req_early_{i:03d}") for i in range(7)],
            *[(f"{0x2001 + i * 2:032x}", f"req_mid_{i:03d}") for i in range(5)],
        ]
        # 确保全部小于先前 archived_max
        prev_max = f"{0x2000 + 29 * 2:032x}"
        assert all(cid < prev_max for cid, _ in late_items)
        _insert_custom_biz_commits(biz_engine, runtime_id, "sink_a", "items_ooo", late_items)

        # 周期 1：沿用旧水位 archived_max -> 源表无 > archived_max 新行但 source_count(42) > archived_count(30)，触发补扫标记
        with console_engine.begin() as conn:
            wm1 = commits.archived_watermarks(conn, run_id)
            assert wm1 == {"sink_a": prev_max}
        with biz_engine.connect() as bconn:
            inp1 = read_inputs(bconn, snap, "srv_b3", "biz_b3", watermarks=wm1, batch_limit=15, time_budget_sec=5.0)
        assert inp1["sink_a"]["commits"] == []
        with console_engine.begin() as conn:
            s1 = commits.summarize(conn, snap, inp1, persist=True)[0]
        assert s1["watermark"]["sealed"] is False
        assert s1["watermark"].get("rescan_required") is True
        assert s1["watermark"]["cursor"] is None
        assert "evidence_scan_incomplete" in s1["coverage"]["gaps"]

        # 周期 2：archived_watermarks 应清空 sink_a 游标以从头有界补扫（batch_limit=15）
        with console_engine.begin() as conn:
            wm2 = commits.archived_watermarks(conn, run_id)
            assert "sink_a" not in wm2
        with biz_engine.connect() as bconn:
            inp2 = read_inputs(bconn, snap, "srv_b3", "biz_b3", watermarks=wm2, batch_limit=15, time_budget_sec=5.0)
        assert len(inp2["sink_a"]["commits"]) == 15
        with console_engine.begin() as conn:
            s2 = commits.summarize(conn, snap, inp2, persist=True)[0]
        assert s2["watermark"]["sealed"] is False
        assert s2["watermark"].get("rescan_required") is True
        mid_cursor = s2["watermark"]["cursor"]
        assert mid_cursor is not None and mid_cursor < prev_max

        # 模拟补扫中途遇到预算耗尽（time_budget_sec=0 路径）—— 补扫游标必须保留，不能回退成 archived_max
        budget_inp = {
            "sink_a": {
                "receipts": None,
                "commits": [],
                "incremental": True,
                "after_commit_id": mid_cursor,
                "seal": {
                    "source_count": None,
                    "min_commit_id": None,
                    "max_commit_id": None,
                    "has_more": True,
                    "budget_exhausted": True,
                    "page_last_commit_id": mid_cursor,
                },
            }
        }
        with console_engine.begin() as conn:
            s_budget = commits.summarize(conn, snap, budget_inp, persist=True)[0]
            assert s_budget["watermark"].get("rescan_required") is True
            assert s_budget["watermark"]["cursor"] == mid_cursor
            assert commits.archived_watermarks(conn, run_id) == {"sink_a": mid_cursor}

        # 后续有限轮次内必须彻底收敛封口（42 条全部归档、无重复、无冲突、coverage.complete=True）
        sealed = False
        for _ in range(5):
            with console_engine.begin() as conn:
                wm = commits.archived_watermarks(conn, run_id)
            with biz_engine.connect() as bconn:
                inp = read_inputs(bconn, snap, "srv_b3", "biz_b3", watermarks=wm, batch_limit=15, time_budget_sec=5.0)
            assert len(inp["sink_a"]["commits"]) <= 15
            with console_engine.begin() as conn:
                summary = commits.summarize(conn, snap, inp, persist=True)[0]
            if summary["watermark"]["sealed"]:
                sealed = True
                assert summary["commit_count"] == 42
                assert summary["coverage"]["complete"] is True
                assert summary["coverage"]["gaps"] == []
                assert "rescan_required" not in summary["watermark"]
                break
        assert sealed, "乱序随机 UUID 提交应在有限批次补扫后成功封口，绝不活锁"
    finally:
        biz_engine.dispose()


def test_b3_batch_spider_not_due_budget_exhausted_avoids_false_output_conflict(console_engine):
    """回归 P1：BatchSpider origin=not_due 在增量预算耗尽时只报 evidence_scan_incomplete，不误报 batch.output_conflict。"""
    biz_engine = _make_fake_biz_mysql_engine()
    try:
        run_id = "cr_b3_batch_nd"
        runtime_id = "run_" + "f" * 32
        sink_targets = {"sink_a": "items_nd"}
        with console_engine.begin() as conn:
            snap = _seed_console_run_for_sinks(conn, run_id, runtime_id, sink_targets)
        snap["spider_kind"] = "BatchSpider"
        snap["deployment"]["batch"] = {
            "source": "tasks", "table": "batches", "name": "daily", "runs_table": "batch_runs",
        }
        freeze_transaction(snap, version="1")

        class _FakeConn:
            def __init__(self, inner):
                self._inner = inner
                self.dialect = inner.dialect

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def exec_driver_sql(self, sql, *args, **kwargs):
                if "SELECT DATABASE()" in sql:
                    return SimpleNamespace(one=lambda: ("biz_b3", "srv_b3"))
                return self._inner.exec_driver_sql(sql, *args, **kwargs)

            def execute(self, *args, **kwargs):
                return self._inner.execute(*args, **kwargs)

            @property
            def connection(self):
                return self._inner.connection

        class _FakeStorage:
            def connect(self):
                return _FakeConn(biz_engine.connect())

        fake_not_due_batch = {"origin": "not_due", "dispatch": {"counts": {}}}

        # 1. 预算耗尽（time_budget_sec=0.0）-> evidence_scan_incomplete，而非 batch.output_conflict
        with patch("strider_console.adapters.strider.batches.read_batch", return_value=fake_not_due_batch):
            check_budget = delivery.storage_observation(
                _FakeStorage(), snap, watermarks={}, batch_limit=50, time_budget_sec=0.0
            )
        assert "evidence_scan_incomplete" in check_budget["gaps"]
        assert "batch.output_conflict" not in check_budget["gaps"]
        with console_engine.begin() as conn:
            assert delivery.delivery_summaries(conn, snap, check_budget, persist=False) == []

        # 2. 预算充足且确实空表 -> 零缺口，正常 NOT_APPLICABLE
        with patch("strider_console.adapters.strider.batches.read_batch", return_value=fake_not_due_batch):
            check_ok = delivery.storage_observation(
                _FakeStorage(), snap, watermarks={}, batch_limit=50, time_budget_sec=5.0
            )
        assert check_ok["gaps"] == []

        # 3. 确实存在意外提交 -> 必须准确报 batch.output_conflict
        _insert_biz_commits(biz_engine, runtime_id, "sink_a", "items_nd", count=1)
        with patch("strider_console.adapters.strider.batches.read_batch", return_value=fake_not_due_batch):
            check_conflict = delivery.storage_observation(
                _FakeStorage(), snap, watermarks={}, batch_limit=50, time_budget_sec=5.0
            )
        assert "batch.output_conflict" in check_conflict["gaps"]
    finally:
        biz_engine.dispose()


def test_b3_inspect_settlement_passes_watermarks_to_var_keyword_wrapper():
    """回归 P2：call_inspect_settlement 必须向 **kwargs 包装器 / MagicMock 透传 watermarks，并兼容旧 2 参数替身。"""
    from strider_console.dispatcher import call_inspect_settlement

    captured = {}

    class _KwargsControl:
        def inspect_settlement(self, snapshot, result, **kwargs):
            captured["kwargs"] = kwargs
            return {"ok": "kwargs"}

    class _LegacyControl:
        def inspect_settlement(self, snapshot, result):
            captured["legacy"] = True
            return {"ok": "legacy"}

    mock_ctrl = MagicMock()
    mock_ctrl.inspect_settlement.return_value = {"ok": "mock"}

    wm = {"sink_a": "0" * 31 + "1"}
    assert call_inspect_settlement(_KwargsControl(), {}, {}, watermarks=wm) == {"ok": "kwargs"}
    assert captured["kwargs"] == {"watermarks": wm}

    assert call_inspect_settlement(mock_ctrl, {}, {}, watermarks=wm) == {"ok": "mock"}
    mock_ctrl.inspect_settlement.assert_called_once_with({}, {}, watermarks=wm)

    assert call_inspect_settlement(_LegacyControl(), {}, {}, watermarks=wm) == {"ok": "legacy"}
    assert captured["legacy"] is True


def test_b3_metrics_snapshot_cache_singleflight_and_outage_cooldown():
    """回归 P1：并发 /metrics 抓取真单飞（仅采集 1 次），且采集失败后在冷却窗口内不引发数据库重试风暴。"""
    wall = [1700000100.0]
    mono = [500.0]
    calls = [0]
    fail = [False]
    lock = threading.Lock()

    def _slow_collect() -> str:
        time.sleep(0.05)
        with lock:
            calls[0] += 1
            c = calls[0]
        if fail[0]:
            raise RuntimeError("db_down")
        return f"sf_val {c}\n"

    cache = MetricsSnapshotCache(
        _slow_collect,
        scope="platform",
        refresh_interval_sec=10.0,
        stale_after_sec=25.0,
        clock=lambda: wall[0],
        monotonic=lambda: mono[0],
    )

    # 1. 10 线程冷启动同时抓取 -> 真单飞，_slow_collect 仅执行 1 次
    n = 10
    barrier = threading.Barrier(n)
    results: list[str] = []
    res_lock = threading.Lock()

    def _scrape():
        barrier.wait(timeout=5.0)
        body = cache.render()
        with res_lock:
            results.append(body)

    threads = [threading.Thread(target=_scrape) for _ in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10.0)
        assert not t.is_alive()

    assert len(results) == n
    assert calls[0] == 1, f"expected singleflight calls=1, got {calls[0]}"
    assert all("sf_val 1" in r for r in results)

    # 2. 周期到期且后端故障 -> 失败一次后进入冷却窗口，窗口内连续抓取绝不重击故障库
    mono[0] += 12.0
    wall[0] += 12.0
    fail[0] = True
    out_err = cache.render()
    assert calls[0] == 2
    assert 'strider_metrics_snapshot_stale{scope="platform"} 1' in out_err
    assert 'strider_metrics_collection_errors_total{scope="platform"} 1' in out_err

    for _ in range(5):
        mono[0] += 1.0
        wall[0] += 1.0
        out_cd = cache.render()
        assert "sf_val 1" in out_cd
        assert 'strider_metrics_snapshot_stale{scope="platform"} 1' in out_cd
    assert calls[0] == 2, f"cooldown should suppress outage retry storm, got calls={calls[0]}"


def test_b3_node_agent_3arg_command_runner_nonblocking_spawn_and_error_report(redis_factory, tmp_path):
    """回归 P1/P2：
    1. 完整兼容 Strider 3 参数 CommandRunner(argv, input_bytes, timeout)；
    2. NodeConfig.from_dict 拒绝非字符串 worker_image；
    3. verify_worker_image 失败时向 status.json 上报 worker_image_mismatch 错误状态；
    4. DockerLoggingBackend.spawn 不被慢 docker inspect 阻塞，后台线程仍完整落盘镜像审计事件。
    """
    from test_node_agent import _prepare_remote_publication

    pub_root = tmp_path / "pub"
    log_root = tmp_path / "logs"
    pub_root.mkdir()
    log_root.mkdir()
    ctrl_redis = redis_factory("b3_na3_ctrl")
    biz_redis = redis_factory("b3_na3_biz")
    meta = _prepare_remote_publication(
        pub_root, biz_redis, project_id="b3na3", entry="img_3arg", target_id="dep_b3_na3"
    )
    expected_id = meta["checks"]["image_id"]

    # 1. 非字符串 worker_image 必须报 NodeConfigError
    with pytest.raises(NodeConfigError, match="worker_image"):
        NodeConfig.from_dict(
            {
                "node_id": "node_bad_img",
                "deployment_id": meta["target_id"],
                "publications_root": str(pub_root),
                "log_root": str(log_root),
                "control_redis": ctrl_redis.endpoint,
                "worker_image": 12345,
                "capacity": 1,
                "log_proxy_token": "tok-abc",
                "checks": meta["checks"],
            }
        )

    # 2. Strider 标准 3 参数 CommandRunner 校验通过与不符上报 status.json
    runner_calls: list[tuple[list[str], bytes | None, float]] = []

    def _runner_3arg_mismatch(argv, input_bytes, timeout):
        runner_calls.append((list(argv), input_bytes, timeout))
        if argv[:2] == ["docker", "version"]:
            return SimpleNamespace(returncode=0, stdout="27.5.1\n", stderr="")
        if argv[:3] == ["docker", "image", "inspect"]:
            return SimpleNamespace(returncode=0, stdout="sha256:" + "d" * 64 + "\n", stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    cfg_mismatch = NodeConfig(
        node_id="node_b3_err",
        deployment_id=meta["target_id"],
        publications_root=str(pub_root),
        log_root=str(log_root),
        control_redis=ctrl_redis.endpoint,
        worker_image="registry.example.com/b3:drifted",
        capacity=2,
        log_proxy_token="tok-err",
        log_proxy_host="127.0.0.1",
        log_proxy_port=0,
        checks=meta["checks"],
        verify_docker=True,
        reconcile_on_start=False,
    )
    agent_err = NodeAgent(cfg_mismatch, command_runner=_runner_3arg_mismatch)
    with pytest.raises(NodeConfigError, match="worker_image_mismatch"):
        agent_err.start(start_supervisor=False)

    assert len(runner_calls) == 2
    status_path = pub_root / "live" / meta["target_id"] / "nodes" / "node_b3_err" / "status.json"
    assert status_path.is_file()
    status_doc = json.loads(status_path.read_text(encoding="utf-8"))
    assert status_doc["error"] == "worker_image_mismatch"

    # 3. 3 参数 CommandRunner + 慢 docker inspect（0.35s）绝不阻塞 DockerLoggingBackend.spawn()
    out_r, out_w = os.pipe()
    err_r, err_w = os.pipe()
    with os.fdopen(out_w, "wb"), os.fdopen(err_w, "wb"):
        pass

    class _DoneProc:
        returncode = 0
        def wait(self, timeout=None): return 0
        def poll(self): return 0
        def terminate(self): pass

    def _slow_3arg_inspect(argv, input_bytes, timeout):
        time.sleep(0.35)
        return SimpleNamespace(returncode=0, stdout=expected_id + "\n", stderr="")

    backend = DockerLoggingBackend(
        expected_id,
        log_root,
        node_id="node_b3_nonblock",
        log_stream_factory=lambda _ref: (_DoneProc(), os.fdopen(out_r, "rb"), os.fdopen(err_r, "rb")),
        command_runner=_slow_3arg_inspect,
        expected_image_id=expected_id,
        verify_container_image=True,
    )
    run_id = "run_" + "b" * 32
    t0 = time.monotonic()
    with patch(
        "strider_console.adapters.strider.output.DockerExecutionBackend.spawn",
        return_value=SimpleNamespace(execution_ref="docker:cid_nonblock_1"),
    ):
        _spawn_for_audit(backend, run_id)
    spawn_elapsed = time.monotonic() - t0
    assert spawn_elapsed < 0.2, f"spawn() blocked on container image inspect ({spawn_elapsed:.3f}s)"
    assert backend.flush(timeout=3.0) is True
    page = logs.Reader(logs.directory(log_root, run_id, 1, node_id="node_b3_nonblock"), "exec_nb", 1).page(None, 20)
    assert any(e.get("event") == "container.image_verified" for e in page["events"])


def test_b3_multithread_barrier_inherit_vs_reserve_race(tmp_path):
    """回归 P1：多线程 Barrier 下 resources.inherit() 与并发 resources.reserve() 严格互斥，绝不破坏归属。"""
    from tests._sqlite_compat import make_sqlite_engine

    engine = make_sqlite_engine(tmp_path / "b3_inherit_race.sqlite")
    try:
        job_id = "job_inh_race"
        k_job = resources.job_slot(job_id)
        k_tbl = resources.mysql_key("srv_inh", "db_inh", "tbl_inh")
        run_id = "cr_inh_1"
        rival_run = "cr_inh_rival"

        with engine.begin() as conn:
            gens = resources.reserve(conn, job_id, [k_job, k_tbl])
            snap = _seed_console_run_for_sinks(conn, run_id, "run_" + "1" * 32, {"s": "tbl_inh"})
            conn.execute(
                run_event.insert().values(
                    id=f"ev_{uuid4().hex}",
                    crawl_run_id=run_id,
                    execution_id=f"exec_{run_id}",
                    source="console",
                    owner_epoch=0,
                    event_key="0:intent:START",
                    occurred_at=datetime.now(UTC).replace(tzinfo=None),
                    payload={"claims": gens},
                )
            )
            conn.execute(
                resource_claim.update()
                .where(resource_claim.c.resource_key.in_(gens))
                .values(crawl_run_id=run_id, reason="seed")
            )
            resources.release_claims(conn, run_id, {k_job: gens[k_job]})
            worker = conn.execute(sa.select(execution).where(execution.c.id == f"exec_{run_id}")).one()

        inh_snap = {"job_id": job_id, "resource_keys": sorted([k_job, k_tbl])}
        barrier = threading.Barrier(2)
        outcomes: list[str] = []
        guard = threading.Lock()

        def _do_inherit():
            barrier.wait(timeout=5.0)
            try:
                with engine.begin() as conn:
                    new_gens = resources.inherit(conn, worker, inh_snap)
                    conn.execute(
                        resource_claim.update()
                        .where(resource_claim.c.resource_key == k_job)
                        .values(crawl_run_id=run_id, reason="inherited")
                    )
                with guard:
                    outcomes.append(f"inherited:{new_gens[k_tbl]}")
            except resources.NotReady:
                with guard:
                    outcomes.append("inherit_blocked")

        def _do_rival():
            barrier.wait(timeout=5.0)
            try:
                with engine.begin() as conn:
                    claimed = resources.reserve(conn, job_id, [k_job])
                    conn.execute(
                        resource_claim.update()
                        .where(resource_claim.c.resource_key == k_job)
                        .values(crawl_run_id=rival_run, reason="rival")
                    )
                with guard:
                    outcomes.append(f"rival:{claimed[k_job]}")
            except resources.Busy:
                with guard:
                    outcomes.append("rival_busy")

        t1 = threading.Thread(target=_do_inherit)
        t2 = threading.Thread(target=_do_rival)
        t1.start()
        t2.start()
        t1.join(timeout=10.0)
        t2.join(timeout=10.0)
        assert not t1.is_alive() and not t2.is_alive()
        assert len(outcomes) == 2

        with engine.connect() as conn:
            final_owners = dict(
                conn.execute(
                    sa.select(resource_claim.c.resource_key, resource_claim.c.crawl_run_id)
                    .where(resource_claim.c.resource_key.in_([k_job, k_tbl]))
                ).all()
            )
        if any(o.startswith("inherited:") for o in outcomes):
            assert "rival_busy" in outcomes
            assert final_owners == {k_job: run_id, k_tbl: run_id}
            # 继承成功后旧代次释放单必须立即失效
            with engine.begin() as conn:
                assert resources.release_claims(conn, run_id, {k_tbl: gens[k_tbl]}) == {}
        else:
            assert "inherit_blocked" in outcomes
            assert any(o.startswith("rival:") for o in outcomes)
            assert final_owners == {k_job: rival_run, k_tbl: run_id}
    finally:
        engine.dispose()

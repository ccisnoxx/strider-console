"""Track A WP14：产物隔离目录保留 GC、并发读写锁互斥、NodeAgent 集成与低基数指标测试。"""

from __future__ import annotations

import fcntl
import os
import time
from types import SimpleNamespace

import pytest
from strider.control import RunStatus

from strider_console.metrics import collect_node_metrics, collect_platform_metrics
from strider_console.models import crawl_run, deployment, job, project, release, resource_claim, trigger_record
from strider_console.node_agent import NodeAgent, NodeConfig, NodeConfigError
from strider_console.services import artifact_verifier, resources


def _make_run_dir(root, run_hex: str, epoch: int, payload: bytes, *, node_id: str | None = None, mtime: float):
    run_id = "run_" + run_hex * 32
    d = artifact_verifier.prepare_artifact_run_directory(root, run_id, epoch, node_id=node_id)
    f = d / "out.jsonl"
    f.write_bytes(payload)
    os.utime(f, (mtime, mtime))
    os.utime(d, (mtime, mtime))
    return run_id, d


def test_artifact_gc_respects_grace_age_capacity_and_fail_closed_protection(tmp_path):
    now = 1_800_000_000.0
    root = tmp_path / "artifacts"
    node_id = "node-gc"

    # 1. 老目录（超过 max_age=3600s）-> 应被阶段 1 删除
    r_old, d_old = _make_run_dir(root, "1", 1, b"a" * 2000, node_id=node_id, mtime=now - 7200)
    # 2. 中等年龄（超过 grace=300s，未超 max_age），超配额时应被阶段 2 最老优先删除
    r_mid1, d_mid1 = _make_run_dir(root, "2", 1, b"b" * 2000, node_id=node_id, mtime=now - 1800)
    r_mid2, d_mid2 = _make_run_dir(root, "3", 1, b"c" * 2000, node_id=node_id, mtime=now - 900)
    # 3. 刚写入（处于 min_grace_seconds=300s 内）-> 即便超配额也绝不可删
    r_fresh, d_fresh = _make_run_dir(root, "4", 1, b"d" * 2000, node_id=node_id, mtime=now - 60)
    # 4. 受保护运行（活跃 / UNKNOWN 持锁）-> 即使很老也绝不可删
    r_prot, d_prot = _make_run_dir(root, "5", 1, b"e" * 2000, node_id=node_id, mtime=now - 9000)
    # 5. 残留墓碑目录 -> 应自动清理
    tomb = d_mid2.parent / ".gc-deleting-9-deadbeef"
    tomb.mkdir()
    (tomb / "leftover.txt").write_bytes(b"zzz")
    # 6. 指向外部大文件的 symlink -> artifact_storage_usage 不跟随统计
    outside = tmp_path / "outside_huge.bin"
    outside.write_bytes(b"x" * 50_000)
    os.symlink(outside, d_fresh / "escape.link")

    dirs_before, bytes_before = artifact_verifier.artifact_storage_usage(root, node_id=node_id)
    assert dirs_before == 5
    assert bytes_before == 10_000  # 不包含 outside_huge.bin 也不包含墓碑目录

    res = artifact_verifier.prune_artifact_directories(
        root,
        node_id=node_id,
        max_total_bytes=6000,
        max_age_seconds=3600.0,
        min_grace_seconds=300.0,
        protected_runs={(r_prot, 1)},
        now=now,
    )
    assert not tomb.exists()
    assert not d_old.exists()
    assert not d_mid1.exists()  # 阶段 2 清理最老的 mid1 后，剩余 prot+mid2+fresh = 6000 <= 6000
    assert d_mid2.exists()
    assert d_fresh.exists()
    assert d_prot.exists()
    assert res["removed_dirs"] == 2
    assert res["freed_bytes"] == 4000
    assert res["remaining_dirs"] == 3
    assert res["remaining_bytes"] == 6000
    assert res["skipped_protected"] == 2  # fresh + prot

    # active_checker 抛出异常时 fail-closed 全部保护不删
    def broken_checker(_run_id: str, _epoch: int) -> bool:
        raise RuntimeError("redis_down")

    res_fail_closed = artifact_verifier.prune_artifact_directories(
        root,
        node_id=node_id,
        max_total_bytes=1,
        max_age_seconds=1.0,
        min_grace_seconds=0.0,
        active_checker=broken_checker,
        now=now + 100_000,
    )
    assert res_fail_closed["removed_dirs"] == 0
    assert d_mid2.exists()


def test_artifact_gc_skips_directory_locked_by_concurrent_verifier(tmp_path):
    now = 1_800_000_000.0
    root = tmp_path / "artifacts"
    run_id, d = _make_run_dir(root, "a", 1, b'{"k":1}\n', mtime=now - 10_000)

    # 模拟 verify_run_artifacts 持有的目录共享锁（LOCK_SH）
    fd = os.open(str(d), os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH)
        res = artifact_verifier.prune_artifact_directories(
            root,
            max_age_seconds=10.0,
            min_grace_seconds=0.0,
            now=now,
        )
        assert res["removed_dirs"] == 0
        assert res["skipped_protected"] == 1
        assert d.exists()
    finally:
        os.close(fd)

    # 释放共享锁后再次 GC 即可正常清理
    res2 = artifact_verifier.prune_artifact_directories(
        root,
        max_age_seconds=10.0,
        min_grace_seconds=0.0,
        now=now,
    )
    assert res2["removed_dirs"] == 1
    assert not d.exists()


def test_node_config_artifacts_and_metrics_exposure(tmp_path, console_engine):
    # 1. NodeConfig.from_dict 解析 artifacts 策略并拒绝非法下限
    base_cfg = {
        "node_id": "node-art",
        "deployment_id": "dep_art",
        "publications_root": str(tmp_path / "pubs"),
        "log_root": str(tmp_path / "logs"),
        "artifact_root": str(tmp_path / "arts"),
        "control_redis": {"host": "127.0.0.1", "port": 6379, "db": 0},
        "worker_image": "worker:test",
        "capacity": 2,
        "log_proxy": {"host": "127.0.0.1", "port": 0, "token": "StrongProxyToken_123456"},
        "checks": {"image_id": "sha256:" + "1" * 64, "strict": True, "strider": "1.0.0a2+st402.1"},
        "artifacts": {
            "max_total_bytes": 10_485_760,
            "max_age_seconds": 86400,
            "gc_interval_sec": 120,
            "min_grace_seconds": 60,
        },
    }
    cfg = NodeConfig.from_dict(base_cfg)
    assert cfg.artifact_max_total_bytes == 10_485_760
    assert cfg.artifact_max_age_seconds == 86400.0
    assert cfg.artifact_gc_interval_sec == 120.0
    assert cfg.artifact_min_grace_seconds == 60.0

    with pytest.raises(NodeConfigError):
        NodeConfig.from_dict({**base_cfg, "artifacts": {"max_total_bytes": 512}})

    # 2. 模拟 NodeAgent 产物保护与低基数指标输出
    now = 1_800_000_000.0
    r_running, d_running = _make_run_dir(
        tmp_path / "arts", "b", 1, b"1" * 1024, node_id="node-art", mtime=now - 200_000
    )
    r_done, d_done = _make_run_dir(
        tmp_path / "arts", "c", 1, b"2" * 2048, node_id="node-art", mtime=now - 200_000
    )
    (tmp_path / "logs").mkdir(exist_ok=True)

    fake_agent = object.__new__(NodeAgent)
    fake_agent.config = cfg
    fake_agent.context = SimpleNamespace(
        node_namespace="p:test:dep_art:node:node-art",
        build={"validation": {"image_id": "sha256:" + "1" * 64}},
    )
    fake_agent.backend = SimpleNamespace(
        active_collectors=1,
        active_run_keys=lambda: {(r_running, 1)},
        telemetry_snapshot=lambda: {},
    )
    fake_agent.store = SimpleNamespace(
        get_run=lambda rid: SimpleNamespace(
            status=RunStatus.RUNNING if rid == r_running else RunStatus.SUCCEEDED
        )
    )
    fake_agent._reattached_runs = 0
    fake_agent._verified_worker_image_id = None
    fake_agent._last_artifact_gc_at = 0.0
    fake_agent._artifact_pruned_dirs_total = 0
    fake_agent._artifact_pruned_bytes_total = 0
    fake_agent._artifact_gc_skipped_last = 0

    gc_res = fake_agent.prune_artifacts(now=now)
    assert gc_res["removed_dirs"] == 1
    assert gc_res["freed_bytes"] == 2048
    assert d_running.exists()
    assert not d_done.exists()

    node_text = collect_node_metrics(fake_agent)
    assert 'strider_artifact_storage_bytes{node="node-art"} 1024' in node_text
    assert 'strider_artifact_storage_dirs{node="node-art"} 1' in node_text
    assert 'strider_artifact_pruned_dirs_total{node="node-art"} 1' in node_text
    assert 'strider_artifact_pruned_bytes_total{node="node-art"} 2048' in node_text
    # 严禁高基数 run_id 泄露进 Prometheus 标签
    assert r_running not in node_text
    assert r_done not in node_text

    # 3. 平台指标暴露 strider_session_claims_held（低基数，无 session_ref / run_id 标签）
    sess_key = resources.session_slot("proj_s", "prod", "sess_shared_1")
    with console_engine.begin() as conn:
        conn.execute(project.insert().values(id="proj_s", repository="https://example.com/s.git"))
        conn.execute(
            release.insert().values(
                id="rel_s",
                project_id="proj_s",
                git_sha="1" * 40,
                image_digest="sha256:" + "1" * 64,
                lock_digest="sha256:" + "2" * 64,
                framework_version="1.0.0a2+st402.1",
                manifest="",
                registry={},
                validation={},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_s",
                project_id="proj_s",
                environment="prod",
                release_id="rel_s",
                pool="default",
                control_ref="ctrl_s",
                namespace="proj_s:prod:dep_s",
                config_revision="c1",
                binding_revision="b1",
                bindings={},
                readiness={},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_s",
                project_id="proj_s",
                deployment_id="dep_s",
                revision=1,
                entry="e1",
                parameters={},
                mutex_rules={"overlap": "SKIP"},
                recovery_mode="none",
                acceptance_rules={},
                metadata_revision=1,
            )
        )
        conn.execute(
            trigger_record.insert().values(
                id="trg_s",
                job_id="job_s",
                trigger_key="manual:s1",
                source="manual",
                caller="u1",
                request_digest="0" * 64,
                decision="ACCEPTED",
                response={},
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id="cr_sess_1",
                trigger_id="trg_s",
                runtime_run_id="run_" + "f" * 32,
                snapshot={"project_id": "proj_s", "deployment": {"environment": "prod"}},
                acceptance_status="PENDING",
            )
        )
        conn.execute(
            resource_claim.insert().values(
                resource_key=sess_key,
                crawl_run_id="cr_sess_1",
                generation=1,
                reason="START",
            )
        )
    plat_text = collect_platform_metrics(console_engine)
    assert "strider_session_claims_held 1" in plat_text
    assert "strider_session_claims_oldest_age_seconds " in plat_text
    assert "sess_shared_1" not in plat_text

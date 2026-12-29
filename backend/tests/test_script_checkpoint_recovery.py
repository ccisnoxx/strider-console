"""RFC-002 Phase 3 Track C：Opt-in 脚本检查点（file_cursor）安全边界、代理鉴权、跨节点恢复与自动恢复测试。"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import sqlalchemy as sa
import yaml
from strider.core.exceptions import SpiderRuntimeError

from strider_console.adapters.strider.evidence import settlement as read_settlement
from strider_console.adapters.strider.output import DockerLoggingBackend
from strider_console.dispatcher import auto_recovery, recovery as recovery_dispatcher, send as dispatch_send
from strider_console.manifest import ManifestError, parse_manifest
from strider_console.release_manifest import load_release_manifest
from strider_console.models import (
    account,
    auto_recovery_attempt,
    crawl_run,
    deployment,
    deployment_default,
    dispatch_outbox,
    execution,
    execution_node,
    login_session,
    member,
    project,
    release,
    run_checkpoint,
    run_operation,
)
from strider_console.node_agent import NodeLogProxyServer
from strider_console.runners.python_script import make_script_factory
from strider_console.services import (
    access,
    checkpoints,
    details,
    evidence,
    logs,
    publications,
    schedules,
    triggers,
)
from strider_console.services.run_directives import (
    build_run_directives,
    canonical_json_bytes,
    canonical_json_sha256,
    run_directive_redis_key,
)
from strider_console.services.settlement import expected_script_contract
from strider_console.services.snapshots import effective, request_digest, supports_operation

REPO_ROOT = Path(__file__).resolve().parents[2]
CHECKPOINT_EXAMPLE_DIR = REPO_ROOT / "examples" / "python-checkpoint-script"


FRAMEWORK_VERSION = load_release_manifest()["strider"]["version"]


def test_manifest_bundler_and_docker_policy_for_file_cursor(console_engine, tmp_path: Path):
    manifest_text = (CHECKPOINT_EXAMPLE_DIR / "manifest.yaml").read_text(encoding="utf-8")
    parsed = parse_manifest(manifest_text, framework_version=FRAMEWORK_VERSION)
    entry = parsed.entries["resumable_sync"]
    assert entry.capabilities.checkpoint_mode == "file_cursor"
    assert entry.capabilities.checkpoint_max_bytes == 65536
    assert entry.recovery_modes == ("file_cursor",)

    # 非法 checkpoint 配置被拒绝
    bad_size = manifest_text.replace("max_bytes: 65536", "max_bytes: 9999999")
    with pytest.raises(ManifestError, match="max_bytes"):
        parse_manifest(bad_size, framework_version=FRAMEWORK_VERSION)

    bad_fmt = manifest_text.replace("format: json", "format: pickle")
    with pytest.raises(ManifestError, match="format"):
        parse_manifest(bad_fmt, framework_version=FRAMEWORK_VERSION)

    # CI 打包脚手架成功生成包含 checkpoint_mode='file_cursor' 的只读绑定模块
    art_out = tmp_path / "artifacts.json"
    baked_out = tmp_path / "baked.json"
    bundle_out = tmp_path / "_strider_script_entries.py"
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "build-script-release"),
            "--project-dir",
            str(CHECKPOINT_EXAMPLE_DIR),
            "--bundle-out",
            str(bundle_out),
            "--release-id",
            "rel_cp_tpl_1",
            "--repository",
            "https://example.com/demo_checkpoint_script.git",
            "--git-ref",
            "refs/heads/main",
            "--git-sha",
            "1" * 40,
            "--image-digest",
            "sha256:" + "a" * 64,
            "--image-id",
            "sha256:" + "a" * 64,
            "--artifact-out",
            str(art_out),
            "--baked-out",
            str(baked_out),
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr + proc.stdout
    bundled_src = bundle_out.read_text(encoding="utf-8")
    assert "checkpoint_mode='file_cursor'" in bundled_src
    assert "checkpoint_max_bytes=65536" in bundled_src

    # Docker 节点池部署允许 PythonScript 启用 recovery_mode='file_cursor' 和 recover_only 自动恢复策略
    with console_engine.begin() as conn:
        conn.execute(project.insert().values(id="demo_checkpoint_script", repository="https://example.com/cp.git"))
        conn.execute(account.insert().values(id="acc_cp_1", username="cp_op", password_hash="x"))
        conn.execute(
            login_session.insert().values(
                token_hash="tok_cp_1",
                account_id="acc_cp_1",
                expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=2),
            )
        )
        conn.execute(
            member.insert().values(
                project_id="demo_checkpoint_script", environment="prod", account_id="acc_cp_1", role="operator"
            )
        )
        conn.execute(
            release.insert().values(
                id="rel_cp_d1",
                project_id="demo_checkpoint_script",
                git_sha="1" * 40,
                image_digest="sha256:" + "a" * 64,
                lock_digest="sha256:" + "b" * 64,
                manifest=manifest_text,
                registry={"resumable_sync": "_strider_script_entries:resumable_sync"},
                framework_version=FRAMEWORK_VERSION,
                validation={"kind": "local", "verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_cp_d1",
                project_id="demo_checkpoint_script",
                release_id="rel_cp_d1",
                environment="prod",
                pool="default",
                control_ref="redis://local",
                namespace="ns_cp_d1",
                config_revision="cfg_1",
                binding_revision="bind_1",
                bindings={},
                readiness={
                    "ready": True,
                    "strict": True,
                    "resources": {},
                    "backend": "docker",
                    "strider": FRAMEWORK_VERSION,
                    "entries": {"resumable_sync": "PythonScript"},
                    "entry_contracts": {"resumable_sync": expected_script_contract(entry)},
                    "identity": "ident_cp_d1",
                },
            )
        )
        conn.execute(
            deployment_default.insert().values(
                project_id="demo_checkpoint_script", environment="prod", deployment_id="dep_cp_d1", revision=1
            )
        )
        op_sess = access.Session("acc_cp_1", "tok_cp_1")
        with patch.object(publications, "live", return_value=True), patch.object(
            triggers, "live", return_value=True
        ):
            created, st = schedules.create_job(
                conn,
                op_sess,
                {
                    "project_id": "demo_checkpoint_script",
                    "environment": "prod",
                    "entry": "resumable_sync",
                    "expected_default_revision": 1,
                    "recovery_mode": "file_cursor",
                    "auto_recovery_policy": {
                        "enabled": True,
                        "strategy": "recover_only",
                        "retry_on": ["runtime_failed"],
                        "max_retries": 2,
                    },
                },
            )
        assert st == 201, created
        # 若尝试将 recovery_mode 切回 none 却保留 recover_only，须联动拒绝 400
        bad_upd, bad_st = schedules.update_job_policy(
            conn,
            op_sess,
            created["job_id"],
            {"expected_revision": 1, "recovery_mode": "none"},
        )
        assert bad_st == 400
        assert bad_upd["error"] == "invalid_auto_recovery_policy"


def test_checkpoint_security_boundaries_secret_symlink_fifo_depth_and_size(tmp_path: Path):
    cp_root = tmp_path / "_checkpoints"
    rid = "run_" + "a" * 32

    # 1. 合法游标
    _, out_dir = checkpoints.prepare_checkpoint_directories(cp_root, rid, 1)
    (out_dir / "cursor.json").write_text(
        json.dumps({"page": 5, "last_id": "sku_99", "written": 100}), encoding="utf-8"
    )
    ok = checkpoints.read_and_validate_checkpoint(out_dir.parent, max_bytes=4096)
    assert ok["state"] == "COMMITTED"
    assert ok["payload_json"] == {"page": 5, "last_id": "sku_99", "written": 100}
    assert ok["cursor_summary"]["key_count"] == 3
    assert ok["cursor_summary"]["preview"]["page"] == 5

    # 2. 敏感键名（cookie/token/password）与敏感值（Bearer/DSN）一律拒收
    for payload in (
        {"page": 1, "session_cookie": "sid=abc"},
        {"page": 1, "nested": {"api_token": "xyz"}},
        {"page": 1, "note": "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.aaa.bbb"},
        {"page": 1, "url": "mysql://root:s3cr3t@127.0.0.1/db"},
    ):
        (out_dir / "cursor.json").write_text(json.dumps(payload), encoding="utf-8")
        res = checkpoints.read_and_validate_checkpoint(out_dir.parent, max_bytes=4096)
        assert res["state"] == "INVALID"
        assert res["error_code"] == "checkpoint_contains_secret"
        assert res["payload_json"] is None

    # 3. 超大体积拒收
    (out_dir / "cursor.json").write_text(json.dumps({"pad": "x" * 2000}), encoding="utf-8")
    too_big = checkpoints.read_and_validate_checkpoint(out_dir.parent, max_bytes=1024)
    assert too_big["state"] == "INVALID"
    assert too_big["error_code"] == "checkpoint_too_large"

    # 4. 超深度拒收
    deep: dict = {"leaf": 1}
    for _ in range(10):
        deep = {"nest": deep}
    (out_dir / "cursor.json").write_text(json.dumps(deep), encoding="utf-8")
    too_deep = checkpoints.read_and_validate_checkpoint(out_dir.parent, max_bytes=4096)
    assert too_deep["state"] == "INVALID"
    assert too_deep["error_code"] == "checkpoint_too_complex"

    # 5. 符号链接拒收
    secret_outside = tmp_path / "outside.json"
    secret_outside.write_text('{"page": 1}', encoding="utf-8")
    (out_dir / "cursor.json").unlink()
    (out_dir / "cursor.json").symlink_to(secret_outside)
    sym_res = checkpoints.read_and_validate_checkpoint(out_dir.parent, max_bytes=4096)
    assert sym_res["state"] == "INVALID"
    assert sym_res["error_code"] == "checkpoint_unsafe_path"

    # 6. FIFO 管道不阻塞且拒收
    (out_dir / "cursor.json").unlink()
    os.mkfifo(out_dir / "cursor.json")
    fifo_res = checkpoints.read_and_validate_checkpoint(out_dir.parent, max_bytes=4096)
    assert fifo_res["state"] == "INVALID"
    assert fifo_res["error_code"] == "checkpoint_unsafe_path"


def test_node_proxy_checkpoint_read_auth_and_validation(tmp_path: Path):
    log_root = tmp_path / "logs"
    art_root = tmp_path / "artifacts"
    log_root.mkdir()
    art_root.mkdir()
    token = "proxy_secret_token_1234567890"
    server = NodeLogProxyServer(
        host="127.0.0.1",
        port=0,
        token=token,
        log_root=log_root,
        node_id="node-a",
        artifact_root=art_root,
    )
    server.start()
    try:
        rid = "run_" + "b" * 32
        cp_root = checkpoints.resolve_checkpoint_root(None, artifact_root=art_root)
        assert cp_root is not None
        _, out_dir = checkpoints.prepare_checkpoint_directories(cp_root, rid, 1, node_id="node-a")
        (out_dir / "cursor.json").write_text(json.dumps({"cursor": 42}), encoding="utf-8")

        # 错 Token 返回 None（401）
        bad = logs.read_proxy_checkpoint(
            {"base_url": server.base_url, "token": "wrong_token_1234567890"}, rid, 1
        )
        assert bad is None

        # 正确 Token 返回 COMMITTED 游标
        ok = logs.read_proxy_checkpoint(
            {"base_url": server.base_url, "token": token}, rid, 1, max_bytes=65536
        )
        assert ok is not None
        assert ok["state"] == "COMMITTED"
        assert ok["payload_json"] == {"cursor": 42}
        assert ok["payload_sha256"] == canonical_json_sha256({"cursor": 42})
    finally:
        server.stop()


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, bytes] = {}

    def set(self, key: str, value, ex: int | None = None):
        self.kv[key] = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        return True

    def get(self, key: str):
        return self.kv.get(key)

    def close(self) -> None:
        pass


class _FakeControl:
    def __init__(self, dep_id: str, route: dict, redis_client: _FakeRedis) -> None:
        self.routes = {dep_id: route}
        self._redis = redis_client
        self.observed_calls: list[dict] = []

    def bind(self, snapshot: dict, *, sending: bool):
        return SimpleNamespace(store=SimpleNamespace(redis_client=self._redis))

    def observe(self, service, snapshot: dict, digest: str, *, sending: bool, checkpoint_in=None):
        from strider_console.services.run_directives import (
            DIRECTIVE_TTL_SECONDS,
            build_run_directives,
            canonical_json_bytes,
            run_directive_redis_key,
        )

        if sending:
            directives = build_run_directives(snapshot, digest=digest, checkpoint_in=checkpoint_in)
            if directives is not None:
                self._redis.set(
                    run_directive_redis_key(snapshot["deployment"]["namespace"], snapshot["control_run_id"]),
                    canonical_json_bytes(directives),
                    ex=DIRECTIVE_TTL_SECONDS,
                )
        self.observed_calls.append(
            {
                "control_run_id": snapshot["control_run_id"],
                "namespace": snapshot["deployment"]["namespace"],
                "sending": sending,
                "checkpoint_in": checkpoint_in,
                "digest": digest,
            }
        )
        return {
            "source": "created" if sending else "lookup",
            "control_run_id": snapshot["control_run_id"],
            "request_digest": digest,
            "status": "running",
            "owner_epoch": 1,
            "observation": {
                "activation_stage": "running",
                "identity": {"pid": 999, "started_at": "2026-12-17T00:00:00Z"},
                "launch_pending": False,
                "termination_unverified": False,
                "exit_code": None,
                "finished_at": None,
                "exit_proof": None,
                "receipt": None,
                "receipt_at": None,
            },
        }

    def inspect_settlement(self, snapshot, result, **kwargs):
        return None


def _seed_docker_checkpoint_env(conn, *, auto_policy: dict | None = None):
    manifest_text = (CHECKPOINT_EXAMPLE_DIR / "manifest.yaml").read_text(encoding="utf-8")
    parsed = parse_manifest(manifest_text, framework_version=FRAMEWORK_VERSION)
    entry = parsed.entries["resumable_sync"]

    conn.execute(project.insert().values(id="demo_checkpoint_script", repository="https://example.com/cp.git"))
    conn.execute(account.insert().values(id="acc_cp_e2e", username="cp_e2e", password_hash="x"))
    conn.execute(
        login_session.insert().values(
            token_hash="tok_cp_e2e",
            account_id="acc_cp_e2e",
            expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=2),
        )
    )
    conn.execute(
        member.insert().values(
            project_id="demo_checkpoint_script", environment="prod", account_id="acc_cp_e2e", role="operator"
        )
    )
    conn.execute(
        release.insert().values(
            id="rel_cp_e2e",
            project_id="demo_checkpoint_script",
            git_sha="2" * 40,
            image_digest="sha256:" + "d" * 64,
            lock_digest="sha256:" + "e" * 64,
            manifest=manifest_text,
            registry={"resumable_sync": "_strider_script_entries:resumable_sync"},
            framework_version=FRAMEWORK_VERSION,
            validation={"kind": "local", "verified": True},
        )
    )
    conn.execute(
        deployment.insert().values(
            id="dep_cp_e2e",
            project_id="demo_checkpoint_script",
            release_id="rel_cp_e2e",
            environment="prod",
            pool="default",
            control_ref="redis://local",
            namespace="ns_cp_e2e",
            config_revision="cfg_1",
            binding_revision="bind_1",
            bindings={},
            readiness={
                "ready": True,
                "strict": True,
                "resources": {},
                "backend": "docker",
                "strider": FRAMEWORK_VERSION,
                "entries": {"resumable_sync": "PythonScript"},
                "entry_contracts": {"resumable_sync": expected_script_contract(entry)},
                "identity": "ident_cp_e2e",
            },
        )
    )
    conn.execute(
        deployment_default.insert().values(
            project_id="demo_checkpoint_script", environment="prod", deployment_id="dep_cp_e2e", revision=1
        )
    )
    for nid in ("node-a", "node-b"):
        conn.execute(
            execution_node.insert().values(
                project_id="demo_checkpoint_script",
                environment="prod",
                pool="default",
                node_id=nid,
                capacity=4,
                accepting=True,
                labels=[],
            )
        )
    op_sess = access.Session("acc_cp_e2e", "tok_cp_e2e")
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ):
        created, st = schedules.create_job(
            conn,
            op_sess,
            {
                "project_id": "demo_checkpoint_script",
                "environment": "prod",
                "entry": "resumable_sync",
                "expected_default_revision": 1,
                "parameters": {"biz_date": "2026-12-17", "total_pages": 5, "fail_at_page": 3},
                "recovery_mode": "file_cursor",
                **({"auto_recovery_policy": auto_policy} if auto_policy else {}),
            },
        )
    assert st == 201, created
    return "dep_cp_e2e", created["job_id"], op_sess


@pytest.fixture
def checkpoint_engine(console_engine, drift):
    if not (drift or "").startswith("wait_"):
        yield console_engine
        return
    from tests.test_c06_mysql import SOCKET, private_database

    with private_database() as name:
        engine = sa.create_engine(sa.URL.create("mysql+pymysql", username="root", database=name,
                                                query={"unix_socket": SOCKET}),
                                  connect_args={"init_command": "SET SESSION time_zone = '+00:00'"})
        try:
            execution.metadata.create_all(engine)
            yield engine
        finally:
            engine.dispose()


def _during_claim_wait(engine, after_prepare, dispatch, change):
    import time
    from concurrent.futures import ThreadPoolExecutor
    from strider_console import dispatcher
    from strider_console.models import resource_claim

    report = dict(identity="ident_cp_e2e", node_id="node-b", backend="docker", capacity=4,
                  namespace=publications.node_namespace("ns_cp_e2e", "node-b"),
                  checks={"strider": FRAMEWORK_VERSION}, observed_at=int(time.time()))
    peer = dict(report, node_id="node-a", namespace=publications.node_namespace("ns_cp_e2e", "node-a"))
    reads = []

    def read(path):
        selected = peer if "/node-a/" in path else report
        if change == "wait_group_ttl" and selected is report and peer.get("aging"):
            time.sleep(max(0, peer["observed_at"] + publications.TTL - time.time()) + .02)
        reads.append((selected["node_id"], time.time(), selected.get("error")))
        return dict(selected)

    with engine.connect() as blocker, ThreadPoolExecutor(1) as pool:
        acquired = threading.Event()

        def intercept(*args):
            assert after_prepare(*args)
            if change in ("wait_peer", "wait_group_ttl"):
                # 仅在节点复核处提供两成员布局，派发主体仍用原检查点任务。
                args[1].snapshot["members"] = [
                    {"execution_id": eid, "node": {"id": nid, "capacity": 4}, "role": role}
                    for eid, nid, role in ((args[1].execution_id, "node-b", "seeder"),
                                           ("peer", "node-a", "consumer"))
                ]
            blocker.execute(sa.select(resource_claim).with_for_update()).all()
            report["observed_at"] = int(time.time()) - (13 if change == "wait_ttl" else 0)
            acquired.set()
            return True

        with patch.object(dispatcher, "_prepare_start_permit", intercept), patch.object(
            publications, "read_file", side_effect=read
        ):
            future = pool.submit(dispatch)
            try:
                assert acquired.wait(5)
                limit = time.monotonic() + 5
                while not blocker.scalar(sa.text(
                    "SELECT COUNT(*) FROM performance_schema.data_lock_waits w "
                    "JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID "
                    "WHERE t.PROCESSLIST_ID=CONNECTION_ID()"
                )):
                    if future.done():
                        future.result()
                        pytest.fail("未进入资源锁等待")
                    assert time.monotonic() < limit
                    time.sleep(.01)
                if change == "wait_ttl":
                    time.sleep(max(0, report["observed_at"] + publications.TTL - time.time()) + .02)
                elif change == "wait_group_ttl":
                    peer.update(aging=True, observed_at=int(time.time()) - 13)
                elif change == "wait_peer":
                    assert any(node == "node-a" for node, *_ in reads)
                    peer["error"] = "node_error"
                elif change == "wait_identity":
                    report["identity"] = "different"
                else:
                    report["error"] = "node_error"
            finally:
                blocker.rollback()
            future.result(timeout=5)
            if change == "wait_peer":
                assert reads[-1][0::2] == ("node-a", "node_error")
            if change == "wait_group_ttl":
                assert [node for node, *_ in reads[-2:]] == ["node-a", "node-b"]
                assert reads[-2][1] < peer["observed_at"] + publications.TTL <= reads[-1][1]
            print("A06", change, reads)


@pytest.mark.parametrize("drift", [None, "node", "checkpoint", "late_node",
                                   *(["wait_ttl", "wait_identity", "wait_error", "wait_peer", "wait_first", "wait_group_ttl"]
                                     if os.getenv("CONSOLE_C06_MYSQL_SOCKET") else [])])
def test_end_to_end_script_checkpoint_manual_recovery_cross_node_drift_and_fail_closed(
    checkpoint_engine, tmp_path: Path, drift
):
    console_engine = checkpoint_engine
    real_report = publications.node_report
    with console_engine.begin() as conn:
        dep_id, jid, op_sess = _seed_docker_checkpoint_env(conn)

    # 1. 仅 node-a 健康时受理 Attempt 1
    def _node_report_factory(healthy_nodes: set[str]):
        def _fake_report(dep, ident, node_id):
            if node_id not in healthy_nodes:
                raise publications.Rejected("node_stale")
            return {
                "namespace": publications.node_namespace("ns_cp_e2e", node_id),
                "capacity": 4,
                "labels": [],
                "observed_at": "2026-12-17T00:00:00Z",
                "checks": {},
            }

        return _fake_report

    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_factory({"node-a"})
    ), patch.object(publications, "node_checks", return_value=None):
        resp = triggers.submit(console_engine, op_sess, jid, "cp-e2e-1", {})
    assert resp["decision"] == "ACCEPTED"
    run_id = resp["crawl_run_id"]

    with console_engine.connect() as conn:
        w1 = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run_id)).one()
        snap1 = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
        assert snap1["deployment"]["node"]["id"] == "node-a"
        assert supports_operation(snap1, "recover") is True

    # 2. 在本地运行真实示例脚本（fail_at_page=3 -> 第 1、2 页落盘检查点，第 3 页返回 exit 2）
    cp_root = tmp_path / "_checkpoints"
    _, out_dir1 = checkpoints.prepare_checkpoint_directories(
        cp_root, w1.control_run_id, 1, node_id="node-a"
    )
    factory = make_script_factory(
        entry_name="resumable_sync",
        script_path="scripts/resumable_sync.py",
        arg_mode="cli_flags",
        log_mode="redacted_lines",
        timeout_seconds=120,
        grace_period_seconds=3,
        project_root=CHECKPOINT_EXAMPLE_DIR,
        checkpoint_mode="file_cursor",
        checkpoint_max_bytes=65536,
    )
    env_a1 = {
        "STRIDER_CHECKPOINT_OUT": str(out_dir1 / "cursor.json"),
        "PYTHONPATH": str(REPO_ROOT / "backend" / "src"),
    }
    with patch.dict(os.environ, env_a1, clear=False):
        r1 = factory(
            run_id=w1.control_run_id,
            parameters={"biz_date": "2026-12-17", "total_pages": 5, "fail_at_page": 3},
            stop_event=threading.Event(),
        )
        with pytest.raises(SpiderRuntimeError) as exc1:
            r1.run_blocking()
        assert exc1.value.exit_code == 2

    # 3. 经真实 NodeLogProxyServer（node-a）回收检查点并落库 MySQL run_checkpoint
    proxy_a = NodeLogProxyServer(
        host="127.0.0.1",
        port=0,
        token="node_a_secret_token_123456",
        log_root=tmp_path / "logs_a",
        node_id="node-a",
        checkpoint_root=cp_root,
    )
    (tmp_path / "logs_a").mkdir()
    proxy_a.start()
    try:
        route = {
            "node_proxies": {
                "node-a": {"base_url": proxy_a.base_url, "token": "node_a_secret_token_123456"}
            }
        }
        settled = read_settlement(
            route,
            snap1,
            owner_epoch=1,
            exit_code=2,
            control_status="failed",
        )
        assert settled["checkpoint"]["state"] == "COMMITTED"
        assert settled["checkpoint"]["payload_json"]["last_completed_page"] == 2
        assert settled["checkpoint"]["payload_json"]["written_total"] == 40
    finally:
        proxy_a.stop()

    with console_engine.begin() as conn:
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.execution_id == w1.id, dispatch_outbox.c.action == "START")
            .values(phase="CONFIRMED")
        )
        w1_fresh = conn.execute(sa.select(execution).where(execution.c.id == w1.id)).one()
        evidence.apply_observation(
            conn,
            w1_fresh,
            snap1,
            {
                "owner_epoch": 1,
                "status": "failed",
                "observation": {
                    "activation_stage": "finished",
                    "identity": {"pid": 1111, "started_at": "2026-12-17T00:00:00Z"},
                    "launch_pending": False,
                    "termination_unverified": False,
                    "exit_code": 2,
                    "finished_at": "2026-12-17T00:01:00Z",
                    "exit_proof": {"exit_code": 2, "source": "docker", "verified": True, "observed_at": "2026-12-17T00:01:00Z"},
                    "receipt": {
                        "run_id": w1.control_run_id,
                        "owner_epoch": 1,
                        "status": "failed",
                        "exit_code": 2,
                        "run_result": None,
                    },
                    "receipt_at": "2026-12-17T00:01:00Z",
                },
            },
            settled,
            {"observed_at": sa.text("UTC_TIMESTAMP(6)"), "observation_failed_at": None},
        )
        det1 = details.detail(conn, op_sess, run_id)
        assert det1["checkpoint"]["recoverable"] is True
        assert det1["checkpoint"]["source_attempt"] == 1
        assert det1["checkpoint"]["cursor_summary"]["preview"]["last_completed_page"] == 2

        # 4. 模拟 node-a 故障、仅 node-b 健康，提交手动 recover 工单
        conn.execute(
            run_operation.insert().values(
                id="op_recover_cp_1",
                crawl_run_id=run_id,
                execution_id=w1.id,
                account_id="acc_cp_e2e",
                session_ref="tok_cp_e2e",
                kind="recover",
                request_key="rk_recover_cp_1",
                state="PENDING",
            )
        )

    fake_redis = _FakeRedis()
    fake_ctrl = _FakeControl(dep_id, route, fake_redis)

    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_factory({"node-b"})
    ), patch.object(publications, "node_checks", return_value=None):
        recovery_dispatcher.process_recovery(console_engine, fake_ctrl)

    with console_engine.connect() as conn:
        op_row = conn.execute(
            sa.select(run_operation).where(run_operation.c.id == "op_recover_cp_1")
        ).one()
        assert op_row.state == "ACCEPTED", op_row.reason
        w2 = conn.execute(
            sa.select(execution).where(
                execution.c.crawl_run_id == run_id, execution.c.attempt == 2
            )
        ).one()
        assert w2.recovery["kind"] == "script_checkpoint"
        assert w2.recovery["node"]["id"] == "node-b"
        assert w2.namespace == publications.node_namespace("ns_cp_e2e", "node-b")
        start2 = conn.execute(
            sa.select(dispatch_outbox).where(
                dispatch_outbox.c.execution_id == w2.id, dispatch_outbox.c.action == "START"
            )
        ).one()

    # 5. 派发 Attempt 2 START，核验控制 Redis 写入了绑定 digest 的 checkpoint_in 指令
    from strider_console.dispatcher import claim as dispatch_claim

    ticket = dispatch_claim(console_engine)
    assert ticket is not None and ticket.intent_id == start2.id
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_factory({"node-b"})
    ), patch.object(publications, "node_checks", return_value=None):
        if drift:
            from strider_console import dispatcher

            prepare = dispatcher._prepare_start_permit

            def interrupt(*args):
                assert prepare(*args)
                raise InterruptedError

            if drift != "wait_first":
                with patch.object(dispatcher, "_prepare_start_permit", side_effect=interrupt), pytest.raises(InterruptedError):
                    dispatch_send(console_engine, fake_ctrl, ticket)
            if drift == "checkpoint":
                with console_engine.begin() as conn:
                    conn.execute(run_checkpoint.update().where(
                        run_checkpoint.c.id == w2.recovery["checkpoint_id"]
                    ).values(payload_sha256="0" * 64))
            nodes = set() if drift == "node" else {"node-b"}
            from strider_console.services import resources
            owns = resources.owns_claims
            checks = []

            def after_lock(*args):
                result = owns(*args)
                checks.append(result)
                if drift == "late_node" and len(checks) == 2:
                    nodes.clear()
                return result

            with patch.object(resources, "owns_claims", after_lock), patch.object(
                dispatcher.Control, "has_creation", return_value=False
            ), patch.object(
                publications, "node_report", side_effect=_node_report_factory(nodes)
            ):
                def resume():
                    if drift == "wait_first":
                        return dispatch_send(console_engine, fake_ctrl, ticket)
                    return dispatcher._observe_ticket(console_engine, fake_ctrl, (ticket.intent_id, ticket.epoch))

                if drift.startswith("wait_"):
                    with patch.object(publications, "node_report", real_report):
                        _during_claim_wait(console_engine, prepare, resume, drift)
                else:
                    resume()
            with console_engine.connect() as conn:
                latest = conn.execute(sa.select(dispatch_outbox).where(dispatch_outbox.c.id == start2.id)).one()
            assert latest.phase == ("REJECTED" if drift == "checkpoint" else "PENDING")
            assert latest.confirmation["reason"] == ("checkpoint_invalid" if drift == "checkpoint" else "node_not_ready")
            assert not fake_ctrl.observed_calls and not fake_redis.kv
            if drift.startswith("wait_"):
                assert latest.claim_epoch == ticket.epoch + (drift != "wait_first")
                print("A06 result", ticket.epoch, latest.claim_epoch, latest.phase, latest.confirmation)
            return
        dispatch_send(console_engine, fake_ctrl, ticket)
    assert len(fake_ctrl.observed_calls) == 1
    sent = fake_ctrl.observed_calls[0]
    assert sent["checkpoint_in"]["payload_json"]["last_completed_page"] == 2
    dir_key = run_directive_redis_key(w2.namespace, w2.control_run_id)
    assert dir_key in fake_redis.kv

    # 6. 验证 DockerLoggingBackend 为 Attempt 2 渲染 :ro 输入与 :rw 输出挂载，并实际执行续跑至第 5 页完成
    captured_cmd: list[str] = []

    def _fake_docker_cmd(cmd, **kwargs):
        captured_cmd.extend(cmd)
        return SimpleNamespace(returncode=0, stdout="a" * 64 + "\n", stderr="")

    docker_backend = DockerLoggingBackend(
        "strider-worker:test",
        tmp_path / "logs_b",
        node_id="node-b",
        checkpoint_root=cp_root,
        checkpoint_targets={"_strider_script_entries:resumable_sync"},
        directive_resolver=lambda rid, tgt: {
            "checkpoint_in": sent["checkpoint_in"],
        },
        command_runner=_fake_docker_cmd,
    )
    docker_backend.spawn(
        run_id=w2.control_run_id,
        owner_epoch=1,
        target="_strider_script_entries:resumable_sync",
        bootstrap_envelope={"run_id": w2.control_run_id},
        activation_token="act_tok_1",
        activation_timeout_seconds=10.0,
        env={},
    )
    docker_backend.flush(timeout=1.0)
    cmd_str = " ".join(captured_cmd)
    assert ":/var/strider/checkpoint/in:ro" in cmd_str
    assert "STRIDER_CHECKPOINT_IN=/var/strider/checkpoint/in/cursor.json" in cmd_str
    assert ":/var/strider/checkpoint/out:rw" in cmd_str
    assert "STRIDER_CHECKPOINT_OUT=/var/strider/checkpoint/out/cursor.json" in cmd_str

    # 真实运行 Attempt 2 从已物化的只读 in/cursor.json 续跑
    w2_dir = checkpoints.checkpoint_run_directory(cp_root, w2.control_run_id, 1, node_id="node-b")
    in_file = w2_dir / "in" / "cursor.json"
    out_file = w2_dir / "out" / "cursor.json"
    assert in_file.is_file()
    # Docker 模式（node_id 非空）采用 0444 + :ro 挂载以兼容非 root Worker 容器 UID
    assert (in_file.stat().st_mode & 0o777) == 0o444
    with patch.dict(
        os.environ,
        {
            "STRIDER_CHECKPOINT_IN": str(in_file),
            "STRIDER_CHECKPOINT_OUT": str(out_file),
            "PYTHONPATH": str(REPO_ROOT / "backend" / "src"),
        },
        clear=False,
    ):
        r2 = factory(
            run_id=w2.control_run_id,
            parameters={"biz_date": "2026-12-17", "total_pages": 5, "fail_at_page": 3},
            stop_event=threading.Event(),
        )
        r2.run_blocking()
        assert r2.returncode == 0
    final_cp = json.loads(out_file.read_text(encoding="utf-8"))
    assert final_cp["last_completed_page"] == 5
    assert final_cp["written_total"] == 100

    # 7. 回溯与 fail-closed 规则验证：Attempt 2 MISSING 时可回溯 Attempt 1；INVALID 时 fail-closed 阻断
    with console_engine.begin() as conn:
        checkpoints.record_execution_checkpoint(
            conn,
            crawl_run_id=run_id,
            execution_id=w2.id,
            attempt=2,
            owner_epoch=1,
            mode="file_cursor",
            report={"state": "MISSING", "error_code": "checkpoint_missing"},
        )
        rec_cp, rec_err = checkpoints.resolve_recoverable_checkpoint(conn, run_id, up_to_attempt=2)
        assert rec_err is None and rec_cp is not None
        assert rec_cp["attempt"] == 1

        checkpoints.record_execution_checkpoint(
            conn,
            crawl_run_id=run_id,
            execution_id=w2.id,
            attempt=2,
            owner_epoch=1,
            mode="file_cursor",
            report={"state": "INVALID", "error_code": "checkpoint_contains_secret"},
        )
        bad_cp, bad_err = checkpoints.resolve_recoverable_checkpoint(conn, run_id, up_to_attempt=2)
        assert bad_cp is None
        assert bad_err == "checkpoint_contains_secret"


def test_auto_recovery_script_checkpoint_recover_fallback_and_secret_block(console_engine):
    with console_engine.begin() as conn:
        dep_id, jid, op_sess = _seed_docker_checkpoint_env(
            conn,
            auto_policy={
                "enabled": True,
                "strategy": "recover_then_rerun",
                "retry_on": ["runtime_failed", "oom_killed"],
                "max_retries": 2,
                "initial_delay_seconds": 10,
                "backoff_multiplier": 2.0,
                "max_delay_seconds": 60,
                "window_seconds": 3600,
                "window_max_restarts": 5,
            },
        )

    def _node_report_both(dep, ident, node_id):
        return {
            "namespace": publications.node_namespace("ns_cp_e2e", node_id),
            "capacity": 4,
            "labels": [],
            "observed_at": "2026-12-17T00:00:00Z",
            "checks": {},
        }

    def _fail_script_run(key: str, cp_report: dict | None) -> str:
        with patch.object(publications, "live", return_value=True), patch.object(
            triggers, "live", return_value=True
        ), patch.object(
            publications, "node_report", side_effect=_node_report_both
        ), patch.object(publications, "node_checks", return_value=None):
            rid = triggers.submit(console_engine, op_sess, jid, key, {})["crawl_run_id"]
        with console_engine.begin() as conn:
            w = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == rid)).one()
            snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == rid))
            conn.execute(
                dispatch_outbox.update()
                .where(dispatch_outbox.c.execution_id == w.id, dispatch_outbox.c.action == "START")
                .values(phase="CONFIRMED")
            )
            settled = {
                "inventory": None,
                "check": {"tasks": None, "inputs": {}, "failures": [], "gaps": []},
                "gaps": [],
                **({"checkpoint": cp_report} if cp_report is not None else {}),
            }
            evidence.apply_observation(
                conn,
                w,
                snap,
                {
                    "owner_epoch": 1,
                    "status": "failed",
                    "observation": {
                        "activation_stage": "finished",
                        "identity": {"pid": 2222, "started_at": "2026-12-17T00:00:00Z"},
                        "launch_pending": False,
                        "termination_unverified": False,
                        "exit_code": 2,
                        "finished_at": "2026-12-17T00:01:00Z",
                        "exit_proof": {"exit_code": 2, "source": "docker", "verified": True, "observed_at": "2026-12-17T00:01:00Z"},
                        "receipt": {
                            "run_id": w.control_run_id,
                            "owner_epoch": 1,
                            "status": "failed",
                            "exit_code": 2,
                            "run_result": None,
                        },
                        "receipt_at": "2026-12-17T00:01:00Z",
                    },
                },
                settled,
                {"observed_at": sa.text("UTC_TIMESTAMP(6)"), "observation_failed_at": None},
            )
        return rid

    # 场景 A：有 COMMITTED 检查点 -> 自动恢复选择 recover
    payload_a = {"last_completed_page": 2}
    run_a = _fail_script_run(
        "ar-cp-ok",
        {
            "state": "COMMITTED",
            "payload_json": payload_a,
            "payload_sha256": canonical_json_sha256(payload_a),
            "payload_bytes": len(canonical_json_bytes(payload_a)),
            "cursor_summary": checkpoints.build_cursor_summary(payload_a),
            "error_code": None,
        },
    )
    # 场景 B：MISSING 检查点 -> recover_then_rerun 降级为 rerun
    run_b = _fail_script_run("ar-cp-missing", {"state": "MISSING", "error_code": "checkpoint_missing"})
    # 场景 C：INVALID（含凭据）-> fail-closed 阻断，不降级 rerun
    run_c = _fail_script_run(
        "ar-cp-secret", {"state": "INVALID", "error_code": "checkpoint_contains_secret"}
    )

    auto_recovery.schedule_auto_recoveries(console_engine, limit=16)

    with console_engine.connect() as conn:
        rows = {
            r.crawl_run_id: r
            for r in conn.execute(sa.select(auto_recovery_attempt)).all()
        }
        assert rows[run_a].state == "SCHEDULED" and rows[run_a].strategy == "recover"
        assert rows[run_b].state == "SCHEDULED" and rows[run_b].strategy == "rerun"
        assert rows[run_c].state == "BLOCKED" and rows[run_c].detail == "checkpoint_contains_secret"

    # 将 run_b 排期延后 1 小时，确保同作业单槽下优先执行 run_a 的 checkpoint recover
    with console_engine.begin() as conn:
        conn.execute(
            auto_recovery_attempt.update()
            .where(auto_recovery_attempt.c.crawl_run_id == run_b)
            .values(scheduled_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1))
        )

    # 执行到期的 run_a recover 自动恢复
    fake_ctrl = _FakeControl(dep_id, {}, _FakeRedis())
    future = datetime.now(UTC).replace(tzinfo=None) + timedelta(minutes=5)
    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_both
    ), patch.object(publications, "node_checks", return_value=None):
        executed = auto_recovery.execute_due_auto_recoveries(
            console_engine, fake_ctrl, limit=1, now=future
        )
    assert executed >= 1
    with console_engine.connect() as conn:
        ar_a = conn.execute(
            sa.select(auto_recovery_attempt).where(auto_recovery_attempt.c.crawl_run_id == run_a)
        ).one()
        assert ar_a.state == "ACCEPTED", ar_a.detail
        assert ar_a.target_crawl_run_id == run_a
        execs = conn.execute(
            sa.select(execution).where(execution.c.crawl_run_id == run_a).order_by(execution.c.attempt)
        ).all()
        assert len(execs) == 2
        assert execs[1].recovery["kind"] == "script_checkpoint"

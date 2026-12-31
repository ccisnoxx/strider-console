"""Track B WP18 & WP19：NodeHelperClient（真实 Node.js 子进程）与 SessionCoordinator CAS 并发安全测试。"""

from __future__ import annotations

import io
import os
import shutil
import stat
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from strider_console.runners.node_helper import (
    NodeHelperCallError,
    NodeHelperClient,
    NodeHelperProtocolError,
    NodeHelperTimeoutError,
)
from strider_console.runners.python_script import PythonScriptRunner, ScriptRuntimeConfig
from strider_console.runners.session_client import (
    FileCasSessionStore,
    SessionStoreAdapter,
    SessionCoordinator,
    SessionError,
    SessionManualInterventionRequired,
    SessionRecord,
)
from strider_console.manifest import ScriptSpec
from strider_console.telemetry import TelemetryEmitter, TelemetryIdentity


def _write_test_handler(tmp_path: Path) -> Path:
    handler = tmp_path / "test_handlers.mjs"
    handler.write_text(
        """
export const handlers = {
  async echo(params) {
    return { pid: process.pid, value: params.value ?? null };
  },
  async fail_with_secret() {
    process.stderr.write("Authorization: Bearer SuperSecretToken_999999999999\\n");
    const err = new Error("upstream failed with token=MySecretVal_888888888888888888");
    err.code = "sign_failed";
    throw err;
  },
  async slow(params) {
    const ms = Number(params.ms || 2000);
    await new Promise((resolve) => setTimeout(resolve, ms));
    return { done: true };
  },
  async huge() {
    return { blob: "x".repeat(4000) };
  },
};
""",
        encoding="utf-8",
    )
    return handler


@pytest.mark.skipif(shutil.which("node") is None, reason="node binary unavailable")
def test_node_helper_reuse_redaction_timeout_restart_and_limits(tmp_path):
    handler = _write_test_handler(tmp_path)
    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(), stream=buf)
    stderr_lines: list[str] = []
    stderr_received = threading.Event()

    def record_stderr(line):
        stderr_lines.append(line)
        stderr_received.set()

    with NodeHelperClient(
        handler_module=handler,
        max_frame_bytes=2048,
        max_restarts=2,
        emitter=emitter,
        on_stderr=record_stderr,
    ) as client:
        # 1. 长驻进程复用：连续调用复用同一 Node PID
        r1 = client.call("echo", {"value": 1})
        r2 = client.call("echo", {"value": 2})
        assert r1["value"] == 1
        assert r2["value"] == 2
        pid1 = r1["pid"]
        assert r2["pid"] == pid1

        # 2. 业务处理异常：返回 NodeHelperCallError、脱敏敏感文本且不杀健康进程
        with pytest.raises(NodeHelperCallError) as exc:
            client.call("fail_with_secret")
        assert exc.value.error_code == "sign_failed"
        assert "MySecretVal_888888888888888888" not in str(exc.value)
        r3 = client.call("echo", {"value": 3})
        assert r3["pid"] == pid1  # 进程仍然健康复用

        # 等待 stderr 守护线程排空并验证凭据脱敏
        assert stderr_received.wait(5), "未收到 Node 助手的 stderr"
        joined_err = "\n".join(stderr_lines)
        assert "SuperSecretToken_999999999999" not in joined_err
        assert "[redacted]" in joined_err
        assert "SuperSecretToken_999999999999" not in buf.getvalue()

        # 3. 单次超时强杀进程并自动拉起新进程（绝不错帧）
        with pytest.raises(NodeHelperTimeoutError):
            client.call("slow", {"ms": 3000}, timeout=0.25)
        r4 = client.call("echo", {"value": 4})
        assert r4["value"] == 4
        assert r4["pid"] != pid1
        pid2 = r4["pid"]

        # 4. 超大请求被拒绝且不崩溃
        with pytest.raises(NodeHelperProtocolError) as exc_req:
            client.call("echo", {"blob": "z" * 3000})
        assert exc_req.value.error_code == "request_too_large"

        # 5. 超大响应（宿主侧返回 response_too_large）或协议异常
        with pytest.raises(NodeHelperCallError) as exc_resp:
            client.call("huge")
        assert exc_resp.value.error_code == "response_too_large"
        assert client.call("echo", {"value": 5})["pid"] == pid2

        # 6. 耗尽重启预算后 fail-closed
        with pytest.raises(NodeHelperTimeoutError):
            client.call("slow", {"ms": 3000}, timeout=0.2)
        assert client.call("echo", {"value": 6})["value"] == 6  # 第 2 次重启（达到 max_restarts=2）
        with pytest.raises(NodeHelperTimeoutError):
            client.call("slow", {"ms": 3000}, timeout=0.2)
        with pytest.raises(NodeHelperProtocolError) as exc_budget:
            client.call("echo", {"value": 7})
        assert exc_budget.value.error_code == "node_helper_restart_budget_exhausted"

        metrics = client.metrics_dict()
        assert metrics["node_helper_calls"] >= 9
        assert metrics["node_helper_failures"] >= 6
        assert metrics["node_helper_restarts"] == 2


@pytest.mark.skipif(shutil.which("node") is None, reason="node binary unavailable")
def test_node_helper_protocol_desync_and_oversized_raw_stdout_protection(tmp_path):
    # 1. 伪造错位 id 响应 -> 立即判定 protocol_desync 并强杀子进程
    bad_script = tmp_path / "bad_desync.mjs"
    bad_script.write_text(
        """
import readline from "node:readline";
const rl = readline.createInterface({ input: process.stdin });
rl.on("line", () => {
  process.stdout.write(JSON.stringify({ id: 999, ok: true, result: 1 }) + "\\n");
});
""",
        encoding="utf-8",
    )
    with NodeHelperClient(script_path=bad_script, max_restarts=0) as client:
        with pytest.raises(NodeHelperProtocolError) as exc:
            client.call("ping")
        assert exc.value.error_code == "protocol_desync"
        assert client.pid is None

    # 2. 无换行超大裸 stdout 洪泛 -> 触发 oversized 防 OOM 并强杀子进程
    flood_script = tmp_path / "flood_stdout.mjs"
    flood_script.write_text(
        """
import readline from "node:readline";
const rl = readline.createInterface({ input: process.stdin });
rl.on("line", () => {
  process.stdout.write("A".repeat(4096));
});
""",
        encoding="utf-8",
    )
    with NodeHelperClient(script_path=flood_script, max_frame_bytes=1024, max_restarts=0) as client:
        with pytest.raises(NodeHelperProtocolError) as exc2:
            client.call("ping")
        assert exc2.value.error_code == "response_too_large"
        assert client.pid is None


@pytest.mark.skipif(shutil.which("node") is None, reason="node binary unavailable")
def test_python_script_runner_stop_reaps_inherited_node_helper_process(tmp_path, monkeypatch):
    """验证 NodeHelperClient 继承进程组，PythonScriptRunner.stop() 时整棵 Python+Node 树一并回收。"""
    src_abs = str((Path(__file__).resolve().parent.parent / "src").resolve())
    monkeypatch.setenv("PYTHONPATH", src_abs)
    handler = _write_test_handler(tmp_path)
    pid_file = tmp_path / "node_pid.txt"
    script_file = tmp_path / "scripts" / "hold_node.py"
    script_file.parent.mkdir(parents=True)
    script_file.write_text(
        f"""
import time
from pathlib import Path
from strider_console.runners.node_helper import NodeHelperClient

with NodeHelperClient(handler_module={str(handler)!r}, call_timeout_sec=10.0) as helper:
    res = helper.call("echo", {{"value": "alive"}})
    Path({str(pid_file)!r}).write_text(str(res["pid"]), encoding="utf-8")
    while True:
        time.sleep(0.5)
""",
        encoding="utf-8",
    )

    spec = ScriptSpec(
        path="scripts/hold_node.py",
        module=None,
        workdir=".",
        arg_mode="env_only",
        timeout_seconds=60,
        grace_period_seconds=2,
        log_mode="structured_only",
    )
    stop_event = threading.Event()
    runner = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="hold_node",
            spec=spec,
            project_root=tmp_path,
            runtime_stack="python-node",
        ),
        run_id="run_" + "9" * 32,
        parameters={},
        stop_event=stop_event,
    )
    thread_exc: list[BaseException] = []

    def _run_target():
        try:
            runner.run_blocking()
        except BaseException as exc:
            thread_exc.append(exc)

    t = threading.Thread(target=_run_target)
    t.start()
    try:
        deadline = time.monotonic() + 8.0
        while not pid_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert pid_file.exists(), "Node helper PID 未在预期时间内写出"
        node_pid = int(pid_file.read_text(encoding="utf-8").strip())

        stop_event.set()
        runner.stop()
        t.join(timeout=8.0)
        assert not t.is_alive()

        # 确认 Node helper 孙进程已被整棵进程组彻底清理
        gone = False
        for _ in range(30):
            try:
                os.kill(node_pid, 0)
            except ProcessLookupError:
                gone = True
                break
            time.sleep(0.05)
        assert gone, f"Node helper 进程 {node_pid} 在 runner.stop() 后仍存活"
    finally:
        stop_event.set()
        runner.close()
        t.join(timeout=3.0)


def test_session_record_redacts_state_and_file_cas_store_security(tmp_path):
    rec = SessionRecord(
        ref="mall_sess",
        version=2,
        expires_at=9999999999.0,
        state={"cookie": "sid=TOP_SECRET_COOKIE_12345", "token": "Bearer_SECRET"},
    )
    text = repr(rec)
    assert "TOP_SECRET_COOKIE_12345" not in text
    assert "Bearer_SECRET" not in text
    assert "state=<redacted>" in text

    store = FileCasSessionStore(tmp_path / "sess")
    with pytest.raises(ValueError):
        store.fetch("../escape")

    # 校验文件落盘权限 0600
    assert store.try_acquire_refresh_lease("mall_sess", "owner1", 0, 30.0) is True
    committed = store.commit_refresh("mall_sess", "owner1", 0, {"cookie": "c=1"}, time.time() + 600)
    assert committed is not None and committed.version == 1
    store.fetch = lambda _ref: (_ for _ in ()).throw(
        AssertionError("metadata-only preflight must not call fetch")
    )
    probe = SessionCoordinator(store, owner_id="probe").preflight("mall_sess")
    assert probe["provider"] == "file_cas"
    assert probe["session_ref_exists"] is True
    assert "cookie" not in probe
    mode = stat.S_IMODE((tmp_path / "sess" / "mall_sess.json").stat().st_mode)
    assert mode == 0o600


def test_file_session_store_rejects_expired_owner_commit_and_manual_flag(tmp_path):
    now_box = [1_800_000_000.0]
    store = FileCasSessionStore(tmp_path / "expired", clock=lambda: now_box[0])
    assert store.try_acquire_refresh_lease("expired_sess", "owner1", 0, 2.0) is True
    now_box[0] += 3.0
    assert store.commit_refresh("expired_sess", "owner1", 0, {"cookie": "late"}, now_box[0] + 60) is None
    assert store.flag_manual_intervention(
        "expired_sess", "captcha_required", expected_version=0, owner_id="owner1"
    ) is False
    assert store.try_acquire_refresh_lease("expired_sess", "owner2", 0, 2.0) is True


def test_external_session_provider_preflight_contract_hides_state():
    class ExternalProvider(SessionStoreAdapter):
        provider_name = "vault"

        def fetch(self, ref):
            raise AssertionError("metadata-only preflight must not call fetch")

        def fetch_metadata(self, ref):
            if ref != "external_sess":
                return None
            return {
                "version": 7,
                "expires_at": 1_900_000_000.0,
                "requires_manual_intervention": True,
                "capabilities": ["refresh_lease", "cas_refresh", "manual_intervention"],
            }

        def try_acquire_refresh_lease(self, ref, owner_id, expected_version, lease_seconds):
            raise NotImplementedError

        def commit_refresh(self, ref, owner_id, expected_version, new_state, expires_at):
            raise NotImplementedError

        def release_refresh_lease(self, ref, owner_id):
            raise NotImplementedError

        def flag_manual_intervention(self, ref, reason_code, *, expected_version=None, owner_id=None):
            raise NotImplementedError

        def clear_manual_intervention(self, ref, new_state, expires_at):
            raise NotImplementedError

    probe = SessionCoordinator(ExternalProvider(), owner_id="probe").preflight("external_sess")
    assert probe == {
        "provider": "vault",
        "reachable": True,
        "session_ref_exists": True,
        "version": 7,
        "expires_at": 1_900_000_000.0,
        "requires_manual_intervention": True,
        "capabilities": ["refresh_lease", "cas_refresh", "manual_intervention"],
    }
    assert "EXTERNAL_COOKIE_SECRET" not in repr(probe)
    assert "EXTERNAL_TOKEN_SECRET" not in repr(probe)


def test_session_coordinator_single_refresher_concurrent_and_cas_conflict(tmp_path):
    now_box = [1_800_000_000.0]
    store = FileCasSessionStore(tmp_path / "sess_conc", clock=lambda: now_box[0])
    refresh_calls = 0
    refresh_lock = threading.Lock()
    barrier = threading.Barrier(6)

    def refresher(_prev):
        nonlocal refresh_calls
        with refresh_lock:
            refresh_calls += 1
        time.sleep(0.15)
        return {"cookie": "fresh=v1"}, now_box[0] + 3600.0

    def worker(idx: int) -> SessionRecord:
        coord = SessionCoordinator(store, owner_id=f"w_{idx}", clock=lambda: now_box[0])
        barrier.wait()
        return coord.get_valid_session(
            "shared_api_sess",
            refresher=refresher,
            min_ttl_seconds=60.0,
            lease_seconds=10.0,
            wait_timeout_seconds=5.0,
            poll_interval_seconds=0.02,
        )

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(worker, range(6)))

    assert refresh_calls == 1
    assert all(r.version == 1 and r.state == {"cookie": "fresh=v1"} for r in results)

    # CAS 防覆盖：模拟旧 owner 租约过期后被新刷新者推进至 v2，旧 owner 延迟提交必须返回 None
    assert store.try_acquire_refresh_lease("shared_api_sess", "slow_owner", 1, 2.0) is True
    now_box[0] += 5.0
    assert store.try_acquire_refresh_lease("shared_api_sess", "fast_owner", 1, 30.0) is True
    v2 = store.commit_refresh("shared_api_sess", "fast_owner", 1, {"cookie": "v2"}, now_box[0] + 3600)
    assert v2 is not None and v2.version == 2
    assert (
        store.commit_refresh("shared_api_sess", "slow_owner", 1, {"cookie": "stale_v1"}, now_box[0] + 3600)
        is None
    )
    assert store.fetch("shared_api_sess").state == {"cookie": "v2"}


def test_session_coordinator_manual_intervention_and_error_redaction(tmp_path):
    store = FileCasSessionStore(tmp_path / "sess_manual")
    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(), stream=buf)
    coord = SessionCoordinator(store, owner_id="w_m1", emitter=emitter)

    # 1. 普通刷新异常绝不把异常正文里的凭据透传进遥测事件
    def secret_failing_refresher(_prev):
        raise RuntimeError("login failed for cookie=RAW_SECRET_999999999")

    with pytest.raises(SessionError) as exc1:
        coord.get_valid_session("sess_err", refresher=secret_failing_refresher)
    assert exc1.value.error_code == "session_refresh_failed"
    assert "RAW_SECRET_999999999" not in buf.getvalue()
    assert coord.metrics_dict()["session_refresh_failures"] == 1

    # 2. 需人工介入时置位持久标志、发射脱敏结构化事件与脚本指标，后续并发不再重复调刷新器
    calls = 0

    def captcha_refresher(_prev):
        nonlocal calls
        calls += 1
        raise SessionManualInterventionRequired("sess_cap", "captcha_required")

    with pytest.raises(SessionManualInterventionRequired) as exc2:
        coord.get_valid_session("sess_cap", refresher=captcha_refresher)
    assert exc2.value.reason_code == "captcha_required"
    assert calls == 1

    with pytest.raises(SessionManualInterventionRequired):
        coord.get_valid_session("sess_cap", refresher=captcha_refresher)
    assert calls == 1  # 已标记人工介入，直接短路不重调刷新器

    out_text = buf.getvalue()
    assert "session.manual_intervention_required" in out_text
    assert '"session_manual_intervention":1' in out_text

    # 3. 人工处理完成后解除标志并恢复正常读取
    restored = store.clear_manual_intervention("sess_cap", {"cookie": "manual_ok"}, time.time() + 1800)
    assert restored.requires_manual_intervention is False
    got = coord.get_valid_session("sess_cap", refresher=captcha_refresher)
    assert got.version == restored.version
    assert got.state == {"cookie": "manual_ok"}


def test_audit_p1_force_refresh_shared_coordinator_and_cas_retry_bound(tmp_path):
    """回归 P1 #1/#2/#3 与 P2 #6/#8：force_refresh 不返旧版、同实例多线程互斥、CAS 冲突有界退出、迟到人工标记不锁新版本、异常链截断。"""
    now_box = [1_800_000_000.0]
    store = FileCasSessionStore(tmp_path / "sess_p1", clock=lambda: now_box[0])
    # 预先写入本地尚未过期但上游已吊销的 v1
    assert store.try_acquire_refresh_lease("s_force", "init", 0, 30.0) is True
    v1 = store.commit_refresh("s_force", "init", 0, {"cookie": "revoked_v1"}, now_box[0] + 3600.0)
    assert v1 is not None and v1.version == 1

    # 1. 同一个 SessionCoordinator 实例被 6 个线程共享并同时 force_refresh=True：
    #    必须严格只刷新 1 次，且等待线程绝不在第 2 轮提前拿到旧版 v1！
    shared_coord = SessionCoordinator(store, owner_id="shared_worker", clock=lambda: now_box[0])
    calls = 0
    call_lock = threading.Lock()
    barrier = threading.Barrier(6)

    def force_refresher(_prev):
        nonlocal calls
        with call_lock:
            calls += 1
        time.sleep(0.18)
        return {"cookie": "fresh_v2"}, now_box[0] + 3600.0

    def run_force(_i):
        barrier.wait()
        return shared_coord.get_valid_session(
            "s_force",
            refresher=force_refresher,
            force_refresh=True,
            min_ttl_seconds=30.0,
            lease_seconds=10.0,
            wait_timeout_seconds=5.0,
            poll_interval_seconds=0.02,
        )

    with ThreadPoolExecutor(max_workers=6) as pool:
        got = list(pool.map(run_force, range(6)))

    assert calls == 1
    assert all(r.version == 2 and r.state == {"cookie": "fresh_v2"} for r in got)

    # 2. P2 #6: 迟到刷新器带旧版本 v1 / 旧 owner 调 flag_manual_intervention 不得锁死已恢复的 v2
    assert (
        store.flag_manual_intervention(
            "s_force", "captcha_required", expected_version=1, owner_id="stale_owner"
        )
        is False
    )
    assert store.fetch("s_force").requires_manual_intervention is False

    # 3. P1 #2: 持续 CAS 冲突必须在 max_cas_retries 内有界中止，绝不死循环
    class _AlwaysConflictStore(FileCasSessionStore):
        def commit_refresh(self, ref, owner_id, expected_version, new_state, expires_at):
            return None

    c_store = _AlwaysConflictStore(tmp_path / "sess_cas_loop", clock=lambda: now_box[0])
    c_coord = SessionCoordinator(
        c_store,
        owner_id="cas_w",
        clock=lambda: now_box[0],
        sleeper=lambda _s: None,
        max_cas_retries=2,
    )
    with pytest.raises(SessionError) as exc_cas:
        c_coord.get_valid_session(
            "s_loop",
            refresher=lambda _p: ({"cookie": "x"}, now_box[0] + 600.0),
            wait_timeout_seconds=10.0,
        )
    assert exc_cas.value.error_code == "session_cas_conflict"
    assert c_coord.metrics_dict()["session_cas_conflicts"] == 2
    assert c_coord.metrics_dict()["session_refresh_failures"] == 1

    # 4. P2 #8: 外部返回污染的 manual_reason 必须被归一化；刷新异常链必须截断 (__cause__ is None)
    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(), stream=buf)
    coord_red = SessionCoordinator(store, owner_id="red_w", emitter=emitter, clock=lambda: now_box[0])
    with pytest.raises(SessionError) as exc_chain:
        coord_red.get_valid_session(
            "s_chain",
            refresher=lambda _p: (_ for _ in ()).throw(RuntimeError("Cookie: SECRET_CHAIN_999")),
        )
    assert exc_chain.value.__cause__ is None
    assert "SECRET_CHAIN_999" not in buf.getvalue()

    class _DirtyReasonStore(FileCasSessionStore):
        def fetch(self, ref):
            return SessionRecord(
                ref=ref,
                version=3,
                expires_at=0.0,
                state={},
                requires_manual_intervention=True,
                manual_reason="Bearer LEAKED_TOKEN_777777",
            )

    dirty_coord = SessionCoordinator(_DirtyReasonStore(tmp_path / "sess_dirty"), emitter=emitter)
    with pytest.raises(SessionManualInterventionRequired) as exc_dirty:
        dirty_coord.get_valid_session("s_dirty")
    assert exc_dirty.value.reason_code == "manual_verification_required"
    assert "LEAKED_TOKEN_777777" not in buf.getvalue()


def test_audit_p2_file_cas_store_rejects_symlinks_fifo_and_sets_0700(tmp_path):
    """回归 P2 #7: FileCasSessionStore 目录权限 0700，且拒绝 symlink/FIFO 防止越界与挂死。"""
    base = tmp_path / "private_sess"
    store = FileCasSessionStore(base)
    assert stat.S_IMODE(base.stat().st_mode) == 0o700

    outside = tmp_path / "outside.json"
    outside.write_text('{"version":1,"expires_at":9999999999,"state":{}}', encoding="utf-8")
    os.symlink(outside, base / "sym_ref.json")
    with pytest.raises(SessionError) as exc_sym:
        store.fetch("sym_ref")
    assert exc_sym.value.error_code == "session_store_invalid_file"

    os.mkfifo(base / "fifo_ref.json")
    t0 = time.monotonic()
    with pytest.raises(SessionError) as exc_fifo:
        store.fetch("fifo_ref")
    assert time.monotonic() - t0 < 1.0
    assert exc_fifo.value.error_code == "session_store_invalid_file"


@pytest.mark.skipif(shutil.which("node") is None, reason="node binary unavailable")
def test_audit_p1_p2_p3_node_helper_env_allowlist_stdin_timeout_and_strict_protocol(tmp_path, monkeypatch):
    """回归 P1 #4/#5、P2 #9 与 P3 #10：Node 最小环境变量白名单、大帧写 stdin 严守超时、NaN/bool-id/无原型错误防护。"""
    monkeypatch.setenv("MYSQL_PASSWORD", "DbPass_Secret_111")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "AwsSecret_222")
    monkeypatch.setenv("API_TOKEN", "ApiTok_333")
    monkeypatch.setenv("SESSION_COOKIE", "Cookie_444")

    inspect_handler = tmp_path / "env_and_edge.mjs"
    inspect_handler.write_text(
        """
export const handlers = {
  env_keys() {
    return {
      has_mysql: "MYSQL_PASSWORD" in process.env,
      has_aws: "AWS_SECRET_ACCESS_KEY" in process.env,
      has_api_token: "API_TOKEN" in process.env,
      has_cookie: "SESSION_COOKIE" in process.env,
      has_path: "PATH" in process.env,
    };
  },
  throw_null_proto() {
    const e = Object.create(null);
    e.message = "failed Bearer SecretToken_123456789012345678901234567890";
    throw e;
  },
};
""",
        encoding="utf-8",
    )

    with NodeHelperClient(handler_module=inspect_handler, max_restarts=1) as client:
        # 1. P1 #5: 宿主敏感环境变量绝不透传到 Node 子进程
        env_res = client.call("env_keys")
        assert env_res == {
            "has_mysql": False,
            "has_aws": False,
            "has_api_token": False,
            "has_cookie": False,
            "has_path": True,
        }

        # 2. P3 #10: NaN 参数在发送前即被拒绝，不破坏健康子进程
        with pytest.raises(ValueError):
            client.call("env_keys", {"bad": float("nan")})

        # 3. P2 #9: Object.create(null) 异常不崩溃且先脱敏后截断
        with pytest.raises(NodeHelperCallError) as exc_null:
            client.call("throw_null_proto")
        assert "SecretToken_123456789012345678901234567890" not in str(exc_null.value)
        assert client.call("env_keys")["has_path"] is True

    # 4. P1 #4: >128 KiB 大帧发送到阻塞不读 stdin 的子进程必须严守 call_timeout_sec
    hung_script = tmp_path / "hung_before_stdin.mjs"
    hung_script.write_text("setInterval(() => {}, 10000);\n", encoding="utf-8")
    with NodeHelperClient(
        script_path=hung_script, call_timeout_sec=0.3, max_frame_bytes=512 * 1024, max_restarts=0
    ) as client:
        t0 = time.monotonic()
        with pytest.raises(NodeHelperTimeoutError):
            client.call("big", {"blob": "x" * (200 * 1024)}, timeout=0.3)
        assert time.monotonic() - t0 < 1.5
        assert client.pid is None

    # 5. P3 #10: 响应中 boolean id: true 不得等于 req_id == 1
    bool_id_script = tmp_path / "bool_id.mjs"
    bool_id_script.write_text(
        """
import readline from "node:readline";
const rl = readline.createInterface({ input: process.stdin });
rl.on("line", () => {
  process.stdout.write(JSON.stringify({ id: true, ok: true, result: 1 }) + "\\n");
});
""",
        encoding="utf-8",
    )
    with NodeHelperClient(script_path=bool_id_script, max_restarts=0) as client:
        with pytest.raises(NodeHelperProtocolError) as exc_bool:
            client.call("ping")
        assert exc_bool.value.error_code == "protocol_desync"

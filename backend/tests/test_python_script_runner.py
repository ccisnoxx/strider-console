"""WP2 单测：PythonScriptRunner 退出码映射、参数模式、进程组清理、脱敏日志与 worker_entry 联调。"""

from __future__ import annotations

import io
import base64
import json
import os
import stat
import sys
import threading
import time
import types
from pathlib import Path

import pytest
from strider.control.models import RunStatus
from strider.control.worker_entry import _execute_worker_detailed
from strider.core.exceptions import SpiderRuntimeError

from strider_console.manifest import ScriptSpec
from strider_console.runners.python_script import (
    PythonScriptRunner,
    ScriptRuntimeConfig,
    make_script_factory,
    resolve_script_paths,
)
from strider_console.runners.secret_provider import ExternalSecretProviderAdapter


def _write_script(root: Path, rel: str, code: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(code, encoding="utf-8")
    return path


def _parse_events(text: str) -> list[dict]:
    events = []
    for line in text.splitlines():
        if line.startswith("strider.event "):
            events.append(json.loads(line.removeprefix("strider.event ")))
    return events


def test_runner_cli_flags_json_file_env_only_and_env_filtering(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("CONSOLE_NODE_CONTROL_REDIS_PASSWORD", "super-secret-redis-pw")
    monkeypatch.setenv("STRIDER_CONTROL_TOKEN", "ctrl-secret")
    monkeypatch.setenv("MYSQL_PASSWORD", "db-secret-pw")
    monkeypatch.setenv("REDIS_PASSWORD", "redis-secret-pw")
    monkeypatch.setenv("DATABASE_URL", "mysql://root:pw@host/db")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "aws-secret")
    monkeypatch.setenv("BIZ_SAFE_VAR", "ok-value")

    _write_script(
        tmp_path,
        "scripts/check.py",
        """
import json, os, sys
out = {
    "argv": sys.argv[1:],
    "params_file": os.environ.get("STRIDER_PARAMS_FILE"),
    "params_file_mode": oct(os.stat(os.environ["STRIDER_PARAMS_FILE"]).st_mode & 0o777)
        if os.environ.get("STRIDER_PARAMS_FILE") else None,
    "params_file_data": json.loads(open(os.environ["STRIDER_PARAMS_FILE"]).read())
        if os.environ.get("STRIDER_PARAMS_FILE") else None,
    "env_date": os.environ.get("STRIDER_PARAM_BIZ_DATE"),
    "env_flag": os.environ.get("STRIDER_PARAM_DRY_RUN"),
    "leaked_keys": [
        k for k in (
            "CONSOLE_NODE_CONTROL_REDIS_PASSWORD",
            "STRIDER_CONTROL_TOKEN",
            "MYSQL_PASSWORD",
            "REDIS_PASSWORD",
            "DATABASE_URL",
            "AWS_SECRET_ACCESS_KEY",
        )
        if k in os.environ
    ],
    "biz_var": os.environ.get("BIZ_SAFE_VAR"),
    "entry": os.environ.get("STRIDER_ENTRY_NAME"),
}
open(os.environ["OUT_JSON"], "w").write(json.dumps(out))
""",
    )

    # 1. cli_flags
    out1 = tmp_path / "out1.json"
    monkeypatch.setenv("OUT_JSON", str(out1))
    buf = io.StringIO()
    runner = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="sync",
            spec=ScriptSpec(path="scripts/check.py", arg_mode="cli_flags"),
            project_root=tmp_path,
            env_allowlist_extra=("OUT_JSON", "BIZ_SAFE_VAR", "MYSQL_PASSWORD"),
        ),
        run_id="run_1",
        parameters={"biz_date": "2026-12-17", "dry_run": True},
        stream=buf,
    )
    assert runner.state == "created"
    runner.run_blocking()
    runner.close()
    assert runner.state == "exited"
    data1 = json.loads(out1.read_text())
    assert data1["argv"] == ["--biz_date", "2026-12-17", "--dry_run", "true"]
    assert data1["leaked_keys"] == []
    assert data1["biz_var"] == "ok-value"
    assert data1["entry"] == "sync"

    # 2. json_file (0400 read-only + cleaned up immediately after run_blocking)
    out2 = tmp_path / "out2.json"
    monkeypatch.setenv("OUT_JSON", str(out2))
    runner2 = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="sync",
            spec=ScriptSpec(path="scripts/check.py", arg_mode="json_file"),
            project_root=tmp_path,
            env_allowlist_extra=("OUT_JSON",),
        ),
        run_id="run_2",
        parameters={"biz_date": "2026-12-17", "dry_run": False},
        stream=io.StringIO(),
    )
    runner2.run_blocking()
    data2 = json.loads(out2.read_text())
    assert data2["params_file_mode"] == "0o400"
    assert data2["params_file_data"] == {"biz_date": "2026-12-17", "dry_run": False}
    params_path = Path(data2["params_file"])
    assert not params_path.exists()
    runner2.close()

    # 3. env_only
    out3 = tmp_path / "out3.json"
    monkeypatch.setenv("OUT_JSON", str(out3))
    runner3 = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="sync",
            spec=ScriptSpec(path="scripts/check.py", arg_mode="env_only"),
            project_root=tmp_path,
            env_allowlist_extra=("OUT_JSON",),
        ),
        run_id="run_3",
        parameters={"biz_date": "2026-12-17", "dry_run": True},
        stream=io.StringIO(),
    )
    runner3.run_blocking()
    runner3.close()
    data3 = json.loads(out3.read_text())
    assert data3["argv"] == []
    assert data3["env_date"] == "2026-12-17"
    assert data3["env_flag"] == "true"


def test_nonzero_exit_and_timeout_raise_spider_runtime_error_with_exact_exit_code(tmp_path: Path):
    _write_script(tmp_path, "scripts/fail.py", "import sys; sys.exit(42)\n")
    runner = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="fail_job",
            spec=ScriptSpec(path="scripts/fail.py"),
            project_root=tmp_path,
        ),
        run_id="run_fail",
        parameters={},
        stream=io.StringIO(),
    )
    with pytest.raises(SpiderRuntimeError) as exc_info:
        runner.run_blocking()
    assert exc_info.value.exit_code == 42
    runner.close()

    _write_script(tmp_path, "scripts/hang.py", "import time; time.sleep(60)\n")
    # 直接构造较短超时规格以快速验证超时清理（跳过 10s 清单下限）
    timeout_runner = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="hang_job",
            spec=ScriptSpec(path="scripts/hang.py", timeout_seconds=1, grace_period_seconds=1),
            project_root=tmp_path,
        ),
        run_id="run_timeout",
        parameters={},
        stream=io.StringIO(),
    )
    with pytest.raises(SpiderRuntimeError) as exc_to:
        timeout_runner.run_blocking()
    assert exc_to.value.exit_code == 124
    assert timeout_runner.termination_reason == "timeout"
    timeout_runner.close()


def test_stop_kills_entire_process_group_including_grandchild(tmp_path: Path):
    pid_file = tmp_path / "grandchild.pid"
    _write_script(
        tmp_path,
        "scripts/with_child.py",
        f"""
import signal, subprocess, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
child = subprocess.Popen([sys.executable, "-c", "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)"])
open({str(pid_file)!r}, "w").write(str(child.pid))
time.sleep(60)
""",
    )
    buf = io.StringIO()
    runner = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="tree_job",
            spec=ScriptSpec(path="scripts/with_child.py", timeout_seconds=30, grace_period_seconds=1),
            project_root=tmp_path,
        ),
        run_id="run_tree",
        parameters={},
        stream=buf,
    )
    t = threading.Thread(target=runner.run_blocking)
    t.start()

    deadline = time.monotonic() + 5.0
    while not pid_file.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert pid_file.exists()
    grandchild_pid = int(pid_file.read_text().strip())

    runner.stop()
    t.join(timeout=5.0)
    assert not t.is_alive()
    assert runner.termination_reason == "stopped"
    runner.close()

    # 确认忽略 SIGTERM 的孙进程已被 SIGKILL 回收
    time.sleep(0.1)
    with pytest.raises(ProcessLookupError):
        os.kill(grandchild_pid, 0)

    events = _parse_events(buf.getvalue())
    assert any(ev["event"] == "script.process_tree_killed" for ev in events)
    assert any(ev["event"] == "script.stopped" for ev in events)


def test_log_modes_redaction_traceback_and_high_volume_no_deadlock(tmp_path: Path):
    _write_script(
        tmp_path,
        "scripts/noisy.py",
        """
import sys
print("Authorization: Bearer super_secret_token_1234567890")
print("[node] helper ready cookie=sessionid=abcdef1234567890abcdef1234567890")
for i in range(1200):
    print("line-" + str(i) + " " + ("x" * 100))
raise ValueError("secret_dsn=mysql://user:pass@host/db")
""",
    )

    # 1. structured_only（默认）：不透出普通 print 与异常参数正文，仅保留脱敏 traceback 帧摘要
    buf_strict = io.StringIO()
    r_strict = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="noisy",
            spec=ScriptSpec(path="scripts/noisy.py", log_mode="structured_only"),
            project_root=tmp_path,
        ),
        run_id="run_strict",
        parameters={},
        stream=buf_strict,
    )
    with pytest.raises(SpiderRuntimeError) as exc1:
        r_strict.run_blocking()
    assert exc1.value.exit_code == 1
    out_strict = buf_strict.getvalue()
    assert "super_secret_token" not in out_strict
    assert "mysql://user:pass" not in out_strict
    assert "line-0" not in out_strict
    ev_strict = _parse_events(out_strict)
    tb_events = [e for e in ev_strict if e["event"] == "script.traceback"]
    assert len(tb_events) == 1
    assert "ValueError" in tb_events[0]["message"]
    assert "scripts/noisy.py" in tb_events[0]["message"]

    # 2. redacted_lines：保留脱敏日志、识别 [node] component、触发速率限制且不泄露凭据
    buf_red = io.StringIO()
    r_red = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="noisy",
            spec=ScriptSpec(path="scripts/noisy.py", log_mode="redacted_lines"),
            project_root=tmp_path,
        ),
        run_id="run_red",
        parameters={},
        stream=buf_red,
    )
    with pytest.raises(SpiderRuntimeError):
        r_red.run_blocking()
    out_red = buf_red.getvalue()
    assert "super_secret_token" not in out_red
    assert "abcdef1234567890abcdef1234567890" not in out_red
    assert "mysql://user:pass" not in out_red
    ev_red = _parse_events(out_red)
    assert any(e.get("component") == "node" and "[redacted]" in e["message"] for e in ev_red)
    assert any(e["event"] == "script.log_rate_limited" for e in ev_red)


def test_symlink_escape_rejected_in_resolve_script_paths(tmp_path: Path):
    root = tmp_path / "release"
    root.mkdir()
    outside = tmp_path / "outside.py"
    outside.write_text("print('escaped')\n", encoding="utf-8")
    (root / "scripts").mkdir()
    (root / "scripts" / "evil.py").symlink_to(outside)

    with pytest.raises(ValueError, match="script_path_escape"):
        resolve_script_paths(ScriptSpec(path="scripts/evil.py"), root)

    # P1 #1 回归：spec.module 纯文件系统解析，严禁执行 __init__.py，拒绝标准库与符号链接逃逸
    sentinel = tmp_path / "parent_imported.flag"
    _write_script(root, "pkg/__init__.py", f"open({str(sentinel)!r}, 'w').write('boom')\n")
    _write_script(root, "pkg/job.py", "print('ok')\n")
    workdir, script_file = resolve_script_paths(ScriptSpec(module="pkg.job"), root)
    assert workdir == root.resolve()
    assert script_file is None
    assert not sentinel.exists()

    with pytest.raises(ValueError, match="script_module_missing"):
        resolve_script_paths(ScriptSpec(module="http.server"), root)

    (root / "pkg" / "evil_mod.py").symlink_to(outside)
    with pytest.raises(ValueError, match="script_module_escape"):
        resolve_script_paths(ScriptSpec(module="pkg.evil_mod"), root)


def test_structured_only_rate_limits_passthrough_and_blocks_fake_traceback_leak(tmp_path: Path):
    _write_script(
        tmp_path,
        "scripts/flood.py",
        """
import sys
for i in range(600):
    print('strider.event {"level":"INFO","event":"spam","message":"m"}')
print("Traceback (most recent call last):", file=sys.stderr)
print("  File \\"scripts/flood.py\\", line 1, in <module>", file=sys.stderr)
print("TOPSECRET_TOKEN_ABCDEF1234567890", file=sys.stderr)
""",
    )
    buf = io.StringIO()
    runner = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="flood",
            spec=ScriptSpec(path="scripts/flood.py", log_mode="structured_only"),
            project_root=tmp_path,
        ),
        run_id="run_flood",
        parameters={},
        stream=buf,
    )
    runner.run_blocking()
    # 退出后迟到 stop() 必须安全幂等（不触碰已释放 PGID、不回改状态）
    runner.stop()
    assert runner.state == "exited"
    out = buf.getvalue()
    assert "TOPSECRET_TOKEN_ABCDEF1234567890" not in out
    events = _parse_events(out)
    assert any(e["event"] == "script.log_rate_limited" for e in events)
    spam_count = sum(1 for e in events if e["event"] == "spam")
    assert spam_count < 350


def test_integration_with_strider_worker_entry_detailed(tmp_path: Path, monkeypatch):
    """直接集成真实 strider.control.worker_entry._execute_worker_detailed 验证零改兼容与真实退出码。"""
    _write_script(tmp_path, "scripts/ok.py", "import sys; assert '--n' in sys.argv; print('ok')\n")
    _write_script(tmp_path, "scripts/bad.py", "import sys; sys.exit(7)\n")

    mod_name = "_test_script_bindings_wp2"
    mod = types.ModuleType(mod_name)
    mod.ok_entry = make_script_factory(
        entry_name="ok_entry",
        script_path="scripts/ok.py",
        project_root=tmp_path,
    )
    mod.bad_entry = make_script_factory(
        entry_name="bad_entry",
        script_path="scripts/bad.py",
        project_root=tmp_path,
    )
    monkeypatch.setitem(sys.modules, mod_name, mod)

    code, status, err, res = _execute_worker_detailed(
        f"{mod_name}:ok_entry", "run_ok_00000000000000000000000000", {"n": 3}
    )
    assert (code, status, err, res) == (0, RunStatus.SUCCEEDED, None, None)

    code2, status2, err2, res2 = _execute_worker_detailed(
        f"{mod_name}:bad_entry", "run_bad_0000000000000000000000000", {}
    )
    assert code2 == 7
    assert status2 == RunStatus.FAILED
    assert "script_exit:7" in (err2 or "")
    assert res2 is None


def test_secret_provider_is_resolved_only_at_runtime_and_passed_by_private_file(tmp_path: Path):
    _write_script(
        tmp_path,
        "scripts/read_secret.py",
        """
print('strider.event {"level":"INFO","event":"secret.echo","message":"TOP_SECRET_VALUE"}')
print('TOP_SECRET_VALUE')
from pathlib import Path
import os
value = Path(os.environ['STRIDER_SECRET_FILE']).read_bytes()
assert value == b'TOP_SECRET_VALUE'
""",
    )
    calls: list[str] = []
    provider = ExternalSecretProviderAdapter(
        lambda ref: {"version": 1, "capabilities": ["read_once"]},
        lambda ref: calls.append(ref) or b"TOP_SECRET_VALUE",
        provider_name="test-vault",
    )
    stream = io.StringIO()
    runner = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="read_secret",
            spec=ScriptSpec(path="scripts/read_secret.py", log_mode="redacted_lines"),
            project_root=tmp_path,
            secret_ref="api_key",
            secret_provider=provider,
        ),
        run_id="run_secret",
        parameters={},
        stream=stream,
    )

    assert runner.secret_provider_preflight() == {
        "provider": "test-vault",
        "reachable": True,
        "secret_ref_exists": True,
        "version": 1,
        "expires_at": None,
        "capabilities": ["read_once"],
    }
    runner.run_blocking()

    assert calls == ["api_key"]
    output = stream.getvalue()
    assert "TOP_SECRET_VALUE" not in output
    assert output.count("[redacted]") >= 2


def test_secret_provider_unavailable_is_preserved_as_runtime_reason(tmp_path: Path):
    _write_script(tmp_path, "scripts/read_secret.py", "raise SystemExit(0)\n")
    runner = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="read_secret",
            spec=ScriptSpec(path="scripts/read_secret.py"),
            project_root=tmp_path,
            secret_ref="api_key",
        ),
        run_id="run_secret_missing_provider",
        parameters={},
    )

    with pytest.raises(SpiderRuntimeError, match="secret_provider_unavailable"):
        runner.run_blocking()


@pytest.mark.parametrize(
    ("secret_value", "leaked_representations"),
    [
        (b"line1\nline2", ("line1", "line2")),
        ("abc\"\u4e2d".encode("utf-8"), ("abc\"\u4e2d", "abc\\\"\\u4e2d")),
        (b"Q7", ("Q7",)),
        (b"\xff\x00AB", ("ff004142", "FF004142", "/wBBQg==")),
    ],
)
def test_secret_provider_passthrough_redacts_multiline_escaped_low_entropy_and_binary_values(
    tmp_path: Path, secret_value: bytes, leaked_representations: tuple[str, ...]
):
    _write_script(
        tmp_path,
        "scripts/emit_secret.py",
        """
import base64, json, os
from pathlib import Path
raw = Path(os.environ["STRIDER_SECRET_FILE"]).read_bytes()
decoded = raw.decode("utf-8", "replace")
print(decoded)
print(raw.hex())
print(base64.b64encode(raw).decode())
print(repr(raw))
print(json.dumps({"raw_bytes": list(raw)}))
print("strider.event " + json.dumps({
    "level": "INFO",
    "event": "secret.echo",
    "message": decoded,
    "fields": {
        "password": "short-password",
        "api_token": "short-token",
        "raw_bytes": list(raw),
    },
    decoded: "dynamic-value",
}, ensure_ascii=True))
""",
    )
    provider = ExternalSecretProviderAdapter(
        lambda ref: {"version": 1, "capabilities": ["read_once"]},
        lambda ref: secret_value,
        provider_name="test-vault",
    )
    stream = io.StringIO()
    runner = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="emit_secret",
            spec=ScriptSpec(path="scripts/emit_secret.py", log_mode="redacted_lines"),
            project_root=tmp_path,
            secret_ref="api_key",
            secret_provider=provider,
        ),
        run_id="run_secret_redaction",
        parameters={},
        stream=stream,
    )

    runner.run_blocking()
    output = stream.getvalue()
    derived_representations = {
        *leaked_representations,
        repr(secret_value),
        str(secret_value),
        json.dumps(list(secret_value)),
        json.dumps(list(secret_value), separators=(",", ":")),
        "".join(f"\\x{byte:02x}" for byte in secret_value),
        "".join(f"\\x{byte:02X}" for byte in secret_value),
        base64.urlsafe_b64encode(secret_value).decode("ascii"),
    }
    for representation in derived_representations:
        assert representation not in output
    assert "short-password" not in output
    assert "short-token" not in output


def test_secret_provider_redacts_traceback_exception_type_and_frames(tmp_path: Path):
    _write_script(
        tmp_path,
        "scripts/traceback_secret.py",
        """
class Q7Error(ValueError):
    pass
def Q7():
    raise Q7Error("safe detail")
Q7()
""",
    )
    provider = ExternalSecretProviderAdapter(
        lambda ref: {"version": 1, "capabilities": ["read_once"]},
        lambda ref: b"Q7",
        provider_name="test-vault",
    )
    stream = io.StringIO()
    runner = PythonScriptRunner(
        ScriptRuntimeConfig(
            entry_name="traceback_secret",
            spec=ScriptSpec(path="scripts/traceback_secret.py", log_mode="redacted_lines"),
            project_root=tmp_path,
            secret_ref="api_key",
            secret_provider=provider,
        ),
        run_id="run_traceback_secret",
        parameters={},
        stream=stream,
    )

    with pytest.raises(SpiderRuntimeError):
        runner.run_blocking()
    assert "Q7" not in stream.getvalue()

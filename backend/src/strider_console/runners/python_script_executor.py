"""PythonScriptRunner 的进程执行协调层。

Runner 保留状态、日志和资源方法，本模块只编排一次运行的启动、等待、
超时、停止、退出结算和清理流程。
"""
from __future__ import annotations

import os
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

from strider.core.exceptions import SpiderRuntimeError
from strider_console.runners.python_script_utils import _pgid_alive, resolve_script_paths

def run_blocking(self) -> None:
    with self._state_lock:
        if self._state != "created":
            raise RuntimeError(f"PythonScriptRunner 状态无效，不能重复启动: {self._state}")
        self._state = "running"

    root = self.config.resolved_root()
    try:
        workdir, script_file = resolve_script_paths(self.spec, root)
    except ValueError as exc:
        self.termination_reason = str(exc)
        self._set_state("exited")
        raise SpiderRuntimeError(f"script_spawn_failed:{exc}", exit_code=127) from exc

    params_file: Path | None = None
    started_at = time.monotonic()
    stdout_thread: threading.Thread | None = None
    stderr_thread: threading.Thread | None = None
    timed_out = False
    stopped = False

    try:
        if self.spec.arg_mode == "json_file":
            params_file = self._create_params_file()
        self._prepare_secret_file()
        argv = self._build_argv(script_file)
        child_env = self._build_child_env(workdir, root, params_file)

        effective_timeout = self._effective_timeout_seconds()
        is_dry_run = self._is_dry_run_env()
        self._emitter.emit_event(
            "script.started",
            f"starting python script entry {self.entry_name}",
            level="INFO",
            component="runner",
            fields={
                "arg_mode": self.spec.arg_mode,
                "log_mode": self.spec.log_mode,
                "runtime_stack": self.runtime_stack,
                "timeout_seconds": effective_timeout,
                **({"dry_run": True} if is_dry_run else {}),
            },
        )

        # 在 _stop_lock 内执行停止复核与 Popen，消除启停 TOCTOU。
        with self._stop_lock:
            if self.stop_event.is_set() or self._stop_requested.is_set():
                self.termination_reason = "stopped"
                self._termination_done = True
                self._set_state("exited")
                return
            try:
                proc = subprocess.Popen(
                    argv,
                    cwd=str(workdir),
                    env=child_env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    stdin=subprocess.DEVNULL,
                    shell=False,
                    start_new_session=True,
                )
            except OSError as exc:
                self.termination_reason = "spawn_failed"
                self._termination_done = True
                self._set_state("exited")
                raise SpiderRuntimeError(
                    f"script_spawn_failed:{type(exc).__name__}", exit_code=127
                ) from exc

            self._proc = proc
            self.pid = proc.pid
            try:
                self._pgid = os.getpgid(proc.pid)
            except OSError:
                self._pgid = proc.pid

        stdout_thread = threading.Thread(
            target=self._drain_stream,
            args=("stdout", proc.stdout, root),
            name=f"script-stdout-{self.entry_name}",
            daemon=True,
        )
        stderr_thread = threading.Thread(
            target=self._drain_stream,
            args=("stderr", proc.stderr, root),
            name=f"script-stderr-{self.entry_name}",
            daemon=True,
        )
        stdout_thread.start()
        stderr_thread.start()

        deadline = started_at + float(effective_timeout)
        while True:
            rc = proc.poll()
            if rc is not None:
                break
            if self.stop_event.is_set() or self._stop_requested.is_set():
                stopped = True
                self._terminate_process_group("stopped")
                break
            if time.monotonic() >= deadline:
                timed_out = True
                self._terminate_process_group("timeout")
                break
            time.sleep(0.05)

        # 主进程已退出后，若进程组内仍有遗留孙进程（如未关闭的 Node helper/浏览器），强制回收并封口 PGID。
        if self._pgid is not None and _pgid_alive(self._pgid):
            self._terminate_process_group(self.termination_reason or "orphan_cleanup")

        rc = proc.wait()
        with self._stop_lock:
            self.returncode = rc
            self._termination_done = True
            self._pgid = None
            self._proc = None
            self._set_state("exited")
    finally:
        if stdout_thread is not None:
            stdout_thread.join(timeout=5.0)
        if stderr_thread is not None:
            stderr_thread.join(timeout=5.0)
        self._flush_rate_dropped()
        self._cleanup_temp_dir()
        with self._stop_lock:
            self._termination_done = True
            self._pgid = None
            self._proc = None
            self._set_state("exited")

    duration_ms = int((time.monotonic() - started_at) * 1000)
    rc = int(self.returncode if self.returncode is not None else 1)

    if timed_out:
        self.termination_reason = "timeout"
        self._emitter.emit_event(
            "script.timeout",
            f"script exceeded timeout {effective_timeout}s",
            level="ERROR",
            component="runner",
            fields={
                "exit_code": 124,
                "duration_ms": duration_ms,
                "timeout_seconds": effective_timeout,
            },
        )
        raise SpiderRuntimeError("script_timeout", exit_code=124)

    # 仅当确实因停止信号中止（或正常退出 0 时收到迟到停止）才归类为 STOPPED，绝不掩盖已发生的非零崩溃。
    if stopped or (rc == 0 and (self.stop_event.is_set() or self._stop_requested.is_set())):
        self.termination_reason = "stopped"
        self._emitter.emit_event(
            "script.stopped",
            "script stopped by control signal",
            level="WARNING",
            component="runner",
            fields={"exit_code": rc, "duration_ms": duration_ms},
        )
        return

    if rc == 0:
        self.termination_reason = "normal"
        fields: dict[str, Any] = {"exit_code": 0, "duration_ms": duration_ms}
        with self._counter_lock:
            suppressed = self.suppressed_lines
        if suppressed:
            fields["suppressed_lines"] = suppressed
        self._emitter.emit_event(
            "script.exited",
            "script completed with exit code 0",
            level="INFO",
            component="runner",
            fields=fields,
        )
        return

    normalized_rc = (128 + abs(rc)) if rc < 0 else rc
    reason = f"script_signal:{abs(rc)}" if rc < 0 else f"script_exit:{rc}"
    self.termination_reason = reason
    self._emitter.emit_event(
        "script.exited",
        f"script failed ({reason})",
        level="ERROR",
        component="runner",
        fields={"exit_code": normalized_rc, "duration_ms": duration_ms},
    )
    raise SpiderRuntimeError(reason, exit_code=normalized_rc)

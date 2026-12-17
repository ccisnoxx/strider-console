"""零改造普通 Python 脚本运行器（兼容 strider.control.worker_entry 协议）。

核心保障：
1. 构造期零副作用，供 preflight 静态校验而不启动业务子进程。
2. 纯文件系统解析 path / module 并校验符号链接不逃逸出发布根，绝不在父进程 import 业务包。
3. 严禁 shell=True；子进程环境基于安全白名单构造，隔离宿主机与混合部署的业务/控制凭据。
4. POSIX 独立进程组（start_new_session=True）两阶段 SIGTERM -> SIGKILL 整树清理，
   统一启停/退出锁消除启停 TOCTOU 与退出后 PGID 复用误杀。
5. 双线程有界排空 stdout/stderr 防止管道阻塞，全通道限流并复用同一输出锁避免行交错。
6. 非零退出码、信号终止与超时（124）一律显式抛出携带原始 exit_code 的 SpiderRuntimeError，
   避免 worker_entry 丢弃 run()/run_blocking() 返回值或将已崩溃退出误判为 STOPPED。
"""

from __future__ import annotations

import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, TextIO

from strider.core.exceptions import SpiderRuntimeError

from strider_console.manifest import (
    CAP_CHECKPOINT_MODES,
    CHECKPOINT_DEFAULT_MAX_BYTES,
    CHECKPOINT_MAX_BYTES_LIMIT,
    CHECKPOINT_MIN_MAX_BYTES,
    RUNTIME_STACKS,
    SCRIPT_ARG_MODES,
    SCRIPT_LOG_MODES,
    ScriptSpec,
    _script_spec,
)
from strider_console.telemetry import TelemetryEmitter, TelemetryIdentity

MAX_LINE_BYTES = 8192
MAX_PROJECTED_LINE_CHARS = 256
RATE_LIMIT_PER_SEC = 200.0
RATE_LIMIT_BURST = 200.0
MAX_TRACEBACK_FRAMES = 8

_PASSTHROUGH_PREFIXES = (
    "strider.event ",
    "strider.metric.json ",
    "strider.script_metric.json ",
    "strider.field_quality.json ",
    "strider.quality_sample.json ",
    "strider.metrics.end ",
    "strider.metrics.unavailable",
    "strider.metrics.start",
)

_SECRET_VALUE_RE = re.compile(
    r"(?:"
    r"[a-zA-Z][a-zA-Z0-9+.-]*://\S+"
    r"|(?:Proxy-)?Authorization\s*:\s*(?:(?:Bearer|Basic|Digest|Token)\s+)?\S+"
    r"|Cookie\s*:\s*[^\s;]+(?:\s*;\s*[A-Za-z0-9_.-]+=[^\s;]+)*"
    r"|(?:Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{4,}"
    r"|eyJ[A-Za-z0-9_-]{10,}(?:\.[A-Za-z0-9_-]*)*"
    r"|[A-Za-z0-9_.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|credential|cookie|dsn)[A-Za-z0-9_.-]*\s*[:=]\s*(?:\"(?:\\.|[^\"])*\"|'(?:\\.|[^'])*'|\S+)"
    r")",
    re.IGNORECASE,
)
_HIGH_ENTROPY_HEX_RE = re.compile(r"\b[0-9a-fA-F]{32,}\b")
_HIGH_ENTROPY_TOKEN_RE = re.compile(
    r"\b(?=[A-Za-z0-9_-]{32,}\b)(?=.*[A-Za-z])(?=.*\d)[A-Za-z0-9_-]{32,}\b"
)
_TB_FRAME_RE = re.compile(r'^\s*File "([^"]+)", line (\d+), in ([^\s]+)')
# 严格要求常见 Python 异常后缀，防止任意顶格敏感标识符命中异常名并在 structured_only 下泄露。
_TB_EXC_RE = re.compile(
    r"^([A-Za-z_][A-Za-z0-9_.]*(?:Error|Exception|Warning|Interrupt|Exit|Fault|Failure))(?::\s*(.*))?$"
)
_COMPONENT_PREFIX_RE = re.compile(r"^\[(node|browser)\]\s+(.*)$", re.IGNORECASE)

_ALLOWED_ENV_EXACT = frozenset(
    {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "LANG",
        "TZ",
        "TMPDIR",
        "TEMP",
        "TMP",
        "PYTHONPATH",
        "VIRTUAL_ENV",
        "PYTHONHOME",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
        "NODE_PATH",
        "NODE_OPTIONS",
        "PLAYWRIGHT_BROWSERS_PATH",
        "PLAYWRIGHT_NODEJS_PATH",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
        "XDG_CACHE_HOME",
        "XDG_CONFIG_HOME",
        "XDG_RUNTIME_DIR",
        "STRIDER_PROJECT_ID",
        "STRIDER_ENVIRONMENT",
        "STRIDER_DEPLOYMENT_ID",
        "STRIDER_NODE_ID",
        "STRIDER_CRAWL_RUN_ID",
        "STRIDER_EXECUTION_ID",
        "STRIDER_CONTROL_RUN_ID",
        "STRIDER_OWNER_EPOCH",
        "STRIDER_ENTRY_NAME",
        "STRIDER_RUN_ID",
        "STRIDER_RUNTIME_RUN_ID",
    }
)
_ALLOWED_ENV_PREFIXES = ("LC_",)
_SENSITIVE_EXTRA_ENV_RE = re.compile(
    r"(?:^CONSOLE_|^STRIDER_CONTROL_|^STRIDER_ADMIN_|^STRIDER_LOG_PROXY_"
    r"|PASS|PWD|SECRET|TOKEN|COOKIE|CRED|DSN|PRIVATE|CERT|API[_-]?KEY|ACCESS[_-]?KEY|AUTH)",
    re.IGNORECASE,
)


def redact_script_line(text: str, *, max_len: int = MAX_PROJECTED_LINE_CHARS) -> str:
    """对单行普通脚本输出执行凭据与高熵令牌脱敏并截断。"""
    normalized = " ".join(text.replace("\r", " ").replace("\n", " ").split())
    cleaned = _SECRET_VALUE_RE.sub("[redacted]", normalized)
    cleaned = _HIGH_ENTROPY_HEX_RE.sub("[redacted]", cleaned)
    cleaned = _HIGH_ENTROPY_TOKEN_RE.sub("[redacted]", cleaned)
    if len(cleaned) > max_len:
        return cleaned[: max_len - 1] + "…"
    return cleaned


def _relative_frame_file(raw_path: str, root: Path) -> str:
    try:
        resolved = Path(raw_path).resolve()
        if resolved.is_relative_to(root):
            return resolved.relative_to(root).as_posix()
    except OSError:
        pass
    return Path(raw_path).name[:64]


def _resolve_module_under_root(module_name: str, *, workdir: Path, root: Path) -> Path:
    """纯文件系统解析 Python 模块（不 import、不改 sys.path），逐级验证无符号链接逃逸。"""
    parts = module_name.split(".")
    bases = [workdir] if workdir == root else [workdir, root]
    saw_escape = False
    for base in bases:
        cur = base
        parents_ok = True
        for seg in parts[:-1]:
            pkg_dir = cur / seg
            if not pkg_dir.exists() or not pkg_dir.is_dir():
                parents_ok = False
                break
            resolved_dir = pkg_dir.resolve()
            if not resolved_dir.is_relative_to(root):
                saw_escape = True
                parents_ok = False
                break
            init_file = pkg_dir / "__init__.py"
            if init_file.exists():
                if not init_file.resolve().is_relative_to(root):
                    saw_escape = True
                    parents_ok = False
                    break
            cur = pkg_dir
        if not parents_ok:
            continue

        last = parts[-1]
        # 情况 1：<parent>/<last>.py
        mod_file = cur / f"{last}.py"
        if mod_file.exists():
            resolved_file = mod_file.resolve()
            if not resolved_file.is_relative_to(root):
                saw_escape = True
            elif resolved_file.is_file():
                return resolved_file

        # 情况 2：<parent>/<last>/__main__.py（可执行包）
        pkg_dir = cur / last
        main_file = pkg_dir / "__main__.py"
        if pkg_dir.is_dir() and main_file.exists():
            resolved_dir = pkg_dir.resolve()
            resolved_main = main_file.resolve()
            if not resolved_dir.is_relative_to(root) or not resolved_main.is_relative_to(root):
                saw_escape = True
            elif resolved_main.is_file():
                init_file = pkg_dir / "__init__.py"
                if init_file.exists() and not init_file.resolve().is_relative_to(root):
                    saw_escape = True
                else:
                    return resolved_main

    if saw_escape:
        raise ValueError("script_module_escape")
    raise ValueError("script_module_missing")


def resolve_script_paths(
    spec: ScriptSpec,
    project_root: str | Path,
) -> tuple[Path, Path | None]:
    """核验 workdir 与 script.path / script.module 严格位于发布根内且不存在符号链接逃逸。"""
    root = Path(project_root).resolve()
    if not root.is_dir():
        raise ValueError("project_root_missing")
    workdir = (root / spec.workdir).resolve()
    if workdir != root and not workdir.is_relative_to(root):
        raise ValueError("workdir_escape")
    if not workdir.is_dir():
        raise ValueError("workdir_missing")

    if spec.path is not None:
        candidate = (root / spec.path).resolve()
        if not candidate.is_relative_to(root):
            raise ValueError("script_path_escape")
        if not candidate.is_file() or candidate.suffix != ".py":
            raise ValueError("script_path_missing")
        return workdir, candidate
    if spec.module is not None:
        _resolve_module_under_root(spec.module, workdir=workdir, root=root)
        return workdir, None
    raise ValueError("script_target_missing")


def _pgid_alive(pgid: int) -> bool:
    if pgid <= 0:
        return False
    try:
        os.killpg(pgid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


class _TokenBucket:
    def __init__(self, rate: float = RATE_LIMIT_PER_SEC, burst: float = RATE_LIMIT_BURST) -> None:
        self._rate = float(rate)
        self._burst = float(burst)
        self._tokens = float(burst)
        self._last = time.monotonic()
        self._lock = threading.Lock()
        self.dropped = 0

    def allow(self) -> bool:
        now = time.monotonic()
        with self._lock:
            elapsed = max(0.0, now - self._last)
            self._last = now
            self._tokens = min(self._burst, self._tokens + elapsed * self._rate)
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return True
            self.dropped += 1
            return False

    def take_dropped(self) -> int:
        with self._lock:
            n = self.dropped
            self.dropped = 0
            return n


@dataclass(frozen=True)
class ScriptRuntimeConfig:
    entry_name: str
    spec: ScriptSpec
    runtime_stack: str = "python"
    project_root: Path | None = None
    python_executable: str | None = None
    env_allowlist_extra: tuple[str, ...] = ()
    settlement_adapter: str = "script.process_exit"
    artifact_specs: tuple[dict[str, Any], ...] = ()
    session_ref: str | None = None
    session_restore_strategy: str | None = None
    checkpoint_mode: str = "none"
    checkpoint_max_bytes: int | None = None

    def resolved_root(self) -> Path:
        if self.project_root is not None:
            return Path(self.project_root).resolve()
        env_root = os.environ.get("STRIDER_PROJECT_ROOT")
        return Path(env_root).resolve() if env_root else Path.cwd().resolve()


class PythonScriptRunner:
    """受控普通 Python 脚本运行器：构造期零副作用，执行期进程组隔离与严格退出码映射。"""

    def __init__(
        self,
        config: ScriptRuntimeConfig,
        *,
        run_id: str,
        parameters: dict[str, Any] | None = None,
        stop_event: threading.Event | None = None,
        stream: TextIO | None = None,
    ) -> None:
        if not isinstance(run_id, str) or not run_id:
            raise ValueError("run_id 不能为空")
        params = {} if parameters is None else dict(parameters)
        if not isinstance(params, dict) or any(
            not isinstance(k, str) or type(v) not in (int, bool, str) for k, v in params.items()
        ):
            raise ValueError("脚本运行参数必须为受控标量对象")
        self.config = config
        self.entry_name = config.entry_name
        self.spec = config.spec
        self.runtime_stack = config.runtime_stack
        self.settlement_adapter = config.settlement_adapter
        self.artifact_specs = config.artifact_specs
        self.session_ref = config.session_ref
        self.session_restore_strategy = config.session_restore_strategy
        self.checkpoint_mode = config.checkpoint_mode
        self.checkpoint_max_bytes = (
            config.checkpoint_max_bytes
            if config.checkpoint_mode == "file_cursor"
            else None
        )
        self.run_id = run_id
        self.parameters = params
        self.stop_event = stop_event if stop_event is not None else threading.Event()
        self._stream = stream
        self._emitter = TelemetryEmitter(TelemetryIdentity.from_env(), stream=stream)
        self._state_lock = threading.Lock()
        self._stop_lock = threading.Lock()
        self._counter_lock = threading.Lock()
        self._state = "created"
        self._stop_requested = threading.Event()
        self._proc: subprocess.Popen[bytes] | None = None
        self._pgid: int | None = None
        self._termination_done = False
        self._temp_dir: Path | None = None
        self._rate_limiter = _TokenBucket()
        self.pid: int | None = None
        self.returncode: int | None = None
        self.termination_reason: str | None = None
        self.suppressed_lines: int = 0

    @property
    def state(self) -> str:
        with self._state_lock:
            return self._state

    def _set_state(self, value: str) -> None:
        with self._state_lock:
            self._state = value

    def _effective_grace_seconds(self) -> float:
        grace = float(self.spec.grace_period_seconds)
        raw_cap = os.environ.get("STRIDER_SUPERVISOR_GRACE_SECONDS", "").strip()
        if raw_cap:
            try:
                cap = float(raw_cap)
                if cap > 1.5:
                    grace = min(grace, max(0.5, cap - 1.5))
            except ValueError:
                pass
        return grace

    def _is_dry_run_env(self) -> bool:
        return os.environ.get("STRIDER_DRY_RUN", "").strip() == "1"

    def _effective_timeout_seconds(self) -> int:
        base = int(self.spec.timeout_seconds)
        if not self._is_dry_run_env():
            return base
        raw_cap = os.environ.get("STRIDER_DRY_RUN_TIMEOUT_SECONDS", "").strip()
        if raw_cap and raw_cap.isdigit():
            cap = int(raw_cap)
            if 10 <= cap <= base:
                return cap
        return base

    def _write_passthrough(self, line: str) -> None:
        # 复用 TelemetryEmitter 的输出锁，防止直通行与 emit_event 并发交错损坏 stdout。
        self._emitter._write_line(line)

    def _build_child_env(
        self, workdir: Path, root: Path, params_file: Path | None
    ) -> dict[str, str]:
        extra_allowed = {
            k
            for k in self.config.env_allowlist_extra
            if isinstance(k, str) and k and not _SENSITIVE_EXTRA_ENV_RE.search(k)
        }
        env: dict[str, str] = {}
        for k, v in os.environ.items():
            if (
                k in _ALLOWED_ENV_EXACT
                or k in extra_allowed
                or any(k.startswith(p) for p in _ALLOWED_ENV_PREFIXES)
            ):
                env[k] = v
        env["PYTHONUNBUFFERED"] = "1"
        env["PYTHONIOENCODING"] = "utf-8"
        env["STRIDER_ENTRY_NAME"] = self.entry_name
        env["STRIDER_RUN_ID"] = self.run_id
        env["STRIDER_RUNTIME_RUN_ID"] = self.run_id
        if self._is_dry_run_env():
            env["STRIDER_DRY_RUN"] = "1"
        if self.config.settlement_adapter == "script.artifact_check":
            art_dir = os.environ.get("STRIDER_ARTIFACT_DIR", "").strip()
            if art_dir:
                env["STRIDER_ARTIFACT_DIR"] = art_dir
        if self.config.checkpoint_mode == "file_cursor":
            cp_in = os.environ.get("STRIDER_CHECKPOINT_IN", "").strip()
            if cp_in:
                env["STRIDER_CHECKPOINT_IN"] = cp_in
            cp_out = os.environ.get("STRIDER_CHECKPOINT_OUT", "").strip()
            if cp_out:
                env["STRIDER_CHECKPOINT_OUT"] = cp_out
        if self.config.session_ref:
            env["STRIDER_SESSION_REF"] = self.config.session_ref
        if self.config.session_restore_strategy:
            env["STRIDER_SESSION_RESTORE_STRATEGY"] = self.config.session_restore_strategy
        if self.spec.module is not None:
            existing_pp = env.get("PYTHONPATH", "")
            prefixes = [str(workdir)]
            if root != workdir:
                prefixes.append(str(root))
            if existing_pp:
                prefixes.append(existing_pp)
            env["PYTHONPATH"] = os.pathsep.join(prefixes)
        if params_file is not None:
            env["STRIDER_PARAMS_FILE"] = str(params_file)
        if self.spec.arg_mode == "env_only":
            for key in sorted(self.parameters):
                val = self.parameters[key]
                rendered = ("true" if val else "false") if type(val) is bool else str(val)
                env[f"STRIDER_PARAM_{key.upper()}"] = rendered
        return env

    def _build_argv(self, script_file: Path | None) -> list[str]:
        python_bin = self.config.python_executable or sys.executable
        if script_file is not None:
            argv = [python_bin, str(script_file)]
        elif self.spec.module is not None:
            argv = [python_bin, "-m", self.spec.module]
        else:
            raise ValueError("script_target_missing")
        if self.spec.arg_mode == "cli_flags":
            for key in sorted(self.parameters):
                val = self.parameters[key]
                rendered = ("true" if val else "false") if type(val) is bool else str(val)
                argv.extend([f"--{key}", rendered])
        return argv

    def _create_params_file(self) -> Path:
        tmp = Path(tempfile.mkdtemp(prefix="strider_params_"))
        os.chmod(tmp, 0o700)
        self._temp_dir = tmp
        params_path = tmp / "params.json"
        params_path.write_text(
            json.dumps(self.parameters, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
            encoding="utf-8",
        )
        os.chmod(params_path, 0o400)
        return params_path

    def _cleanup_temp_dir(self) -> None:
        if self._temp_dir is not None:
            try:
                shutil.rmtree(self._temp_dir, ignore_errors=True)
            finally:
                self._temp_dir = None

    def _flush_rate_dropped(self) -> None:
        dropped = self._rate_limiter.take_dropped()
        if dropped:
            self._emitter.emit_event(
                "script.log_rate_limited",
                f"rate limited {dropped} script log lines",
                level="WARNING",
                component="runner",
                fields={"dropped": dropped},
            )

    def _emit_traceback(self, frames: list[str], exc_type: str, exc_detail: str | None) -> None:
        if not self._rate_limiter.allow():
            return
        self._flush_rate_dropped()
        safe_exc = exc_type[:64]
        if _HIGH_ENTROPY_HEX_RE.search(safe_exc) or _HIGH_ENTROPY_TOKEN_RE.search(safe_exc):
            safe_exc = "RedactedError"
        trimmed_frames = frames[-MAX_TRACEBACK_FRAMES:]
        summary_frames = " -> ".join(trimmed_frames) if trimmed_frames else "unknown"
        if self.spec.log_mode == "redacted_lines" and exc_detail:
            safe_detail = redact_script_line(exc_detail, max_len=120)
            msg = f"{safe_exc}: {safe_detail} ({summary_frames})"
        else:
            msg = f"{safe_exc} ({summary_frames})"
        self._emitter.emit_event(
            "script.traceback",
            msg[:512],
            level="ERROR",
            component="python_stderr",
            fields={"exception_type": safe_exc, "frames": len(frames)},
        )

    def _drain_stream(self, channel: str, pipe: Any, root: Path) -> None:
        in_tb = False
        tb_frames: list[str] = []
        default_component = "python_stdout" if channel == "stdout" else "python_stderr"
        default_level = "INFO" if channel == "stdout" else "WARNING"
        try:
            with pipe:
                while raw := pipe.readline(MAX_LINE_BYTES + 1):
                    if len(raw) > MAX_LINE_BYTES:
                        while raw and not raw.endswith(b"\n"):
                            raw = pipe.readline(MAX_LINE_BYTES + 1)
                        if self._rate_limiter.allow():
                            self._flush_rate_dropped()
                            self._emitter.emit_event(
                                "script.line_too_long",
                                f"{channel} line exceeded {MAX_LINE_BYTES} bytes",
                                level="WARNING",
                                component="runner",
                                fields={"stream": channel},
                            )
                        continue
                    text = raw.rstrip(b"\r\n").decode("utf-8", "replace")
                    if channel == "stdout" and text.startswith(_PASSTHROUGH_PREFIXES):
                        if self._rate_limiter.allow():
                            self._flush_rate_dropped()
                            self._write_passthrough(text)
                        continue

                    if channel == "stderr":
                        if text.startswith("Traceback (most recent call last):"):
                            in_tb = True
                            tb_frames = []
                            continue
                        if in_tb:
                            frame_match = _TB_FRAME_RE.match(text)
                            if frame_match:
                                rel = _relative_frame_file(frame_match.group(1), root)
                                tb_frames.append(f"{rel}:{frame_match.group(2)}:{frame_match.group(3)}")
                                continue
                            if text.startswith((" ", "\t")) or not text:
                                # 跳过源码正文行与空白，避免泄露源码字面量或局部变量。
                                continue
                            exc_match = _TB_EXC_RE.match(text)
                            in_tb = False
                            if exc_match:
                                self._emit_traceback(
                                    tb_frames,
                                    exc_match.group(1),
                                    exc_match.group(2),
                                )
                                tb_frames = []
                                continue
                            if tb_frames:
                                self._emit_traceback(tb_frames, "UnknownError", None)
                                tb_frames = []

                    if self.spec.log_mode == "structured_only":
                        if text:
                            with self._counter_lock:
                                self.suppressed_lines += 1
                        continue

                    if not text.strip():
                        continue
                    if not self._rate_limiter.allow():
                        continue
                    self._flush_rate_dropped()
                    component = default_component
                    body = text
                    comp_match = _COMPONENT_PREFIX_RE.match(text)
                    if comp_match:
                        component = comp_match.group(1).lower()
                        body = comp_match.group(2)
                    self._emitter.emit_event(
                        "script.log",
                        redact_script_line(body),
                        level=default_level,
                        component=component,
                    )
            if in_tb and tb_frames:
                self._emit_traceback(tb_frames, "IncompleteTraceback", None)
        except Exception as exc:
            try:
                self._emitter.emit_event(
                    "script.drain_error",
                    f"stream drain error on {channel}: {type(exc).__name__}",
                    level="WARNING",
                    component="runner",
                    fields={"stream": channel},
                )
            except Exception:
                pass

    def _terminate_process_group(self, reason: str) -> bool:
        """向整个子进程组执行 SIGTERM -> grace_period -> SIGKILL 两阶段清理；严格防重复清理与 PGID 复用误杀。"""
        with self._stop_lock:
            if self._termination_done or self.state == "exited":
                return False
            proc = self._proc
            pgid = self._pgid
            if proc is None or pgid is None:
                return False
            self._set_state("stopping")
            if self.termination_reason is None:
                self.termination_reason = reason

            grace = self._effective_grace_seconds()
            killed_forcefully = False
            if proc.poll() is None or _pgid_alive(pgid):
                try:
                    os.killpg(pgid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                deadline = time.monotonic() + grace
                while time.monotonic() < deadline:
                    if proc.poll() is not None and not _pgid_alive(pgid):
                        break
                    time.sleep(0.05)
                if proc.poll() is None or _pgid_alive(pgid):
                    killed_forcefully = True
                    try:
                        os.killpg(pgid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    self._emitter.emit_event(
                        "script.process_tree_killed",
                        f"force-killed process group after {grace:g}s grace",
                        level="WARNING",
                        component="runner",
                        fields={"reason": reason},
                    )
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(pgid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait(timeout=2.0)
            self._termination_done = True
            self._pgid = None
            return killed_forcefully

    def stop(self) -> None:
        """线程安全可重入停止入口（供 worker_entry 信号中继线程调用）。"""
        self._stop_requested.set()
        self.stop_event.set()
        self._terminate_process_group("stopped")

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

    def close(self) -> None:
        self._terminate_process_group("closed")
        self._cleanup_temp_dir()


def make_script_factory(
    *,
    entry_name: str,
    script_path: str | None = None,
    script_module: str | None = None,
    workdir: str = ".",
    arg_mode: str = "cli_flags",
    timeout_seconds: int = 3600,
    grace_period_seconds: int = 3,
    log_mode: str = "structured_only",
    runtime_stack: str = "python",
    project_root: str | Path | None = None,
    python_executable: str | None = None,
    env_allowlist_extra: tuple[str, ...] = (),
    settlement_adapter: str = "script.process_exit",
    artifact_specs: tuple[dict[str, Any], ...] | list[dict[str, Any]] = (),
    session_ref: str | None = None,
    session_restore_strategy: str | None = None,
    checkpoint_mode: str = "none",
    checkpoint_max_bytes: int | None = None,
) -> Callable[..., PythonScriptRunner]:
    """供 CI 生成不可变入口绑定模块调用，产出兼容 worker_entry 的无副作用工厂函数。"""
    if runtime_stack not in RUNTIME_STACKS:
        raise ValueError(f"不受支持的 runtime_stack: {runtime_stack!r}")
    if arg_mode not in SCRIPT_ARG_MODES:
        raise ValueError(f"不受支持的 arg_mode: {arg_mode!r}")
    if log_mode not in SCRIPT_LOG_MODES:
        raise ValueError(f"不受支持的 log_mode: {log_mode!r}")
    if checkpoint_mode not in CAP_CHECKPOINT_MODES:
        raise ValueError(f"不受支持的 checkpoint_mode: {checkpoint_mode!r}")
    resolved_cp_max: int | None = None
    if checkpoint_mode == "file_cursor":
        resolved_cp_max = (
            CHECKPOINT_DEFAULT_MAX_BYTES
            if checkpoint_max_bytes is None
            else checkpoint_max_bytes
        )
        if (
            type(resolved_cp_max) is not int
            or not CHECKPOINT_MIN_MAX_BYTES <= resolved_cp_max <= CHECKPOINT_MAX_BYTES_LIMIT
        ):
            raise ValueError(f"不受支持的 checkpoint_max_bytes: {checkpoint_max_bytes!r}")
    elif checkpoint_max_bytes is not None:
        raise ValueError("checkpoint_mode=none 时不得设置 checkpoint_max_bytes")

    raw_spec: dict[str, Any] = {
        "workdir": workdir,
        "arg_mode": arg_mode,
        "timeout_seconds": timeout_seconds,
        "grace_period_seconds": grace_period_seconds,
        "log_mode": log_mode,
    }
    if script_path is not None:
        raw_spec["path"] = script_path
    if script_module is not None:
        raw_spec["module"] = script_module
    spec = _script_spec(raw_spec, entry_name=entry_name)
    normalized_artifacts = tuple(dict(a) for a in artifact_specs) if artifact_specs else ()
    cfg = ScriptRuntimeConfig(
        entry_name=entry_name,
        spec=spec,
        runtime_stack=runtime_stack,
        project_root=Path(project_root).resolve() if project_root is not None else None,
        python_executable=python_executable,
        env_allowlist_extra=tuple(env_allowlist_extra),
        settlement_adapter=settlement_adapter,
        artifact_specs=normalized_artifacts,
        session_ref=session_ref,
        session_restore_strategy=session_restore_strategy,
        checkpoint_mode=checkpoint_mode,
        checkpoint_max_bytes=resolved_cp_max,
    )

    def _factory(*, run_id: str, parameters: dict[str, Any], stop_event: threading.Event):
        return PythonScriptRunner(
            cfg,
            run_id=run_id,
            parameters=parameters,
            stop_event=stop_event,
        )

    _factory.__name__ = f"build_script_{entry_name}"
    _factory.__strider_script_spec__ = spec
    _factory.__strider_script_entry__ = entry_name
    _factory.__strider_runtime_stack__ = runtime_stack
    _factory.__strider_settlement_adapter__ = settlement_adapter
    _factory.__strider_artifact_specs__ = normalized_artifacts
    _factory.__strider_session_ref__ = session_ref
    _factory.__strider_checkpoint_mode__ = checkpoint_mode
    _factory.__strider_checkpoint_max_bytes__ = resolved_cp_max
    return _factory

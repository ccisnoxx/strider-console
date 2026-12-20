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

import base64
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
from strider_console.runners.secret_provider import (
    SecretProviderAdapter,
    SecretProviderError,
    secret_provider_from_environment,
)
from strider_console.runners.python_script_utils import (
    _TokenBucket,
    _pgid_alive,
    _relative_frame_file,
    redact_script_line,
    resolve_script_paths,
)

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
_SENSITIVE_LOG_KEY_RE = re.compile(
    r"(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|authorization|cookie|credential|dsn|private[_-]?key)",
    re.IGNORECASE,
)
_PASSTHROUGH_JSON_PREFIXES = tuple(prefix for prefix in _PASSTHROUGH_PREFIXES if prefix.endswith(" "))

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
    secret_ref: str | None = None
    secret_provider: SecretProviderAdapter | None = None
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
        self.secret_ref = config.secret_ref
        self.secret_provider = config.secret_provider or (
            secret_provider_from_environment() if config.secret_ref else None
        )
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
        self._secret_file: Path | None = None
        self._secret_values: tuple[str, ...] = ()
        self._secret_raw_values: tuple[bytes, ...] = ()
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

    def _replace_runtime_secrets(self, text: str) -> str:
        for secret in self._secret_values:
            if secret:
                text = text.replace(secret, "[redacted]")
        return text

    def _secret_tokens(self, raw_value: bytes) -> tuple[str, ...]:
        decoded = raw_value.decode("utf-8", "replace")
        byte_list = list(raw_value)
        candidates = {
            decoded,
            repr(raw_value),
            str(raw_value),
            raw_value.hex(),
            raw_value.hex().upper(),
            base64.b64encode(raw_value).decode("ascii"),
            base64.urlsafe_b64encode(raw_value).decode("ascii"),
            json.dumps(byte_list),
            json.dumps(byte_list, separators=(",", ":")),
            "".join(f"\\x{byte:02x}" for byte in raw_value),
            "".join(f"\\x{byte:02X}" for byte in raw_value),
        }
        try:
            candidates.add(raw_value.decode("latin-1"))
        except UnicodeDecodeError:
            pass
        candidates.update(part for part in decoded.splitlines() if part)
        for value in tuple(candidates):
            if value:
                candidates.add(json.dumps(value, ensure_ascii=True)[1:-1])
                candidates.add(json.dumps(value, ensure_ascii=False)[1:-1])
        return tuple(sorted((value for value in candidates if value), key=len, reverse=True))

    def _sanitize_passthrough_value(self, value: Any, *, depth: int = 0) -> Any:
        if depth > 8:
            return "[redacted]"
        if isinstance(value, dict):
            sanitized: dict[str, Any] = {}
            for key, item in value.items():
                if isinstance(key, str) and _SENSITIVE_LOG_KEY_RE.search(key):
                    safe_key = "[redacted]"
                    sanitized[safe_key] = "[redacted]"
                else:
                    safe_key = (
                        self._replace_runtime_secrets(key) if isinstance(key, str) else key
                    )
                    sanitized[safe_key] = self._sanitize_passthrough_value(item, depth=depth + 1)
            return sanitized
        if isinstance(value, list):
            if all(type(item) is int and 0 <= item <= 255 for item in value):
                raw_value = bytes(value)
                if any(raw_value == secret for secret in self._secret_raw_values):
                    return "[redacted]"
            return [self._sanitize_passthrough_value(item, depth=depth + 1) for item in value[:128]]
        if isinstance(value, str):
            return redact_script_line(self._replace_runtime_secrets(value))
        return value

    def _redact_passthrough(self, text: str) -> str:
        """保留结构化前缀和 JSON 形状，同时执行字段级和运行期 Secret 脱敏。"""
        for prefix in _PASSTHROUGH_JSON_PREFIXES:
            if not text.startswith(prefix):
                continue
            try:
                payload = json.loads(text[len(prefix) :])
            except (ValueError, RecursionError):
                break
            sanitized = self._sanitize_passthrough_value(payload)
            return prefix + json.dumps(
                sanitized,
                ensure_ascii=False,
            )
        safe = self._replace_runtime_secrets(text)
        safe = _HIGH_ENTROPY_HEX_RE.sub("[redacted]", safe)
        safe = _HIGH_ENTROPY_TOKEN_RE.sub("[redacted]", safe)
        return safe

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
        if self.secret_ref and self._secret_file is not None:
            env["STRIDER_SECRET_FILE"] = str(self._secret_file)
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
        tmp = self._ensure_temp_dir()
        params_path = tmp / "params.json"
        params_path.write_text(
            json.dumps(self.parameters, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
            encoding="utf-8",
        )
        os.chmod(params_path, 0o400)
        return params_path

    def _ensure_temp_dir(self) -> Path:
        if self._temp_dir is None:
            self._temp_dir = Path(tempfile.mkdtemp(prefix="strider_runtime_"))
            os.chmod(self._temp_dir, 0o700)
        return self._temp_dir

    def secret_provider_preflight(self) -> dict[str, Any] | None:
        if self.secret_ref is None:
            return None
        if self.secret_provider is None:
            raise SecretProviderError(
                "Secret Provider is not configured",
                error_code="secret_provider_unavailable",
            )
        probe = self.secret_provider.preflight(self.secret_ref)
        if probe.get("secret_ref_exists") is not True:
            raise SecretProviderError(
                "Secret Provider secret reference is missing",
                error_code="secret_ref_missing",
            )
        runtime_error = self.secret_provider.runtime_error(self.secret_ref)
        if runtime_error is not None:
            raise SecretProviderError(
                "Secret Provider runtime channel is unavailable",
                error_code=runtime_error,
            )
        return probe

    def _prepare_secret_file(self) -> Path | None:
        if self.secret_ref is None:
            return None
        if self.secret_provider is None:
            raise SpiderRuntimeError("secret_provider_unavailable", exit_code=78)
        try:
            value = self.secret_provider.resolve(self.secret_ref)
        except SecretProviderError as exc:
            raise SpiderRuntimeError(exc.error_code, exit_code=78) from exc
        except Exception:
            raise SpiderRuntimeError("secret_provider_unavailable", exit_code=78) from None
        path = self._ensure_temp_dir() / "secret.value"
        raw_value = value.encode("utf-8") if isinstance(value, str) else value
        path.write_bytes(raw_value)
        os.chmod(path, 0o400)
        self._secret_values = self._secret_tokens(raw_value)
        self._secret_raw_values = (raw_value,)
        self._secret_file = path
        return path

    def _cleanup_temp_dir(self) -> None:
        if self._temp_dir is not None:
            try:
                shutil.rmtree(self._temp_dir, ignore_errors=True)
            finally:
                self._temp_dir = None
                self._secret_values = ()
                self._secret_raw_values = ()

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
        safe_exc = self._replace_runtime_secrets(exc_type[:64])
        if _HIGH_ENTROPY_HEX_RE.search(safe_exc) or _HIGH_ENTROPY_TOKEN_RE.search(safe_exc):
            safe_exc = "RedactedError"
        trimmed_frames = [self._replace_runtime_secrets(frame) for frame in frames[-MAX_TRACEBACK_FRAMES:]]
        summary_frames = " -> ".join(trimmed_frames) if trimmed_frames else "unknown"
        if self.spec.log_mode == "redacted_lines" and exc_detail:
            safe_detail = redact_script_line(self._replace_runtime_secrets(exc_detail), max_len=120)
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
                            self._write_passthrough(self._redact_passthrough(text))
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
                        redact_script_line(self._replace_runtime_secrets(body)),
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
        from strider_console.runners.python_script_executor import run_blocking as impl
        return impl(self)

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
    secret_ref: str | None = None,
    secret_provider: SecretProviderAdapter | None = None,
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
        secret_ref=secret_ref,
        secret_provider=secret_provider,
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
    _factory.__strider_secret_ref__ = secret_ref
    _factory.__strider_checkpoint_mode__ = checkpoint_mode
    _factory.__strider_checkpoint_max_bytes__ = resolved_cp_max
    return _factory

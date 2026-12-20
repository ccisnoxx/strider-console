"""标准 Python ↔ Node.js Helper 长驻轻协议客户端（纯标准库、零第三方依赖）。

协议与安全护栏：
1. 行定界 NDJSON：协议帧独占 stdin/stdout，诊断日志独占 stderr 并由独立线程实时排空脱敏。
2. 强上界防 DoS：请求与响应单帧大小严格限制在 max_frame_bytes（默认 1 MiB，上限 4 MiB），
   stdout 队列有界（防无请求洪泛 OOM），JSON 解析捕获 (ValueError, RecursionError)。
3. 读写统一 deadline 与防短写：stdin 采用非阻塞 selectors 循环写满，与读响应共享同一 deadline，
   超时、错帧或非法帧立即强杀回收子进程，并在 max_restarts 预算内按需重启。
4. 最小权限环境变量：严格白名单 + 凭据正则过滤，绝不向第三方 JS 子进程泄露宿主业务/云凭据。
5. 进程组回收：NodeHelperClient 自己创建独立 POSIX 进程组，关闭或超时会整树清理。
"""

from __future__ import annotations

import errno
import json
import os
import queue
import re
import selectors
import signal
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Callable

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows fallback
    fcntl = None  # type: ignore[assignment]

from strider_console.runners.python_script import (
    _ALLOWED_ENV_EXACT,
    _ALLOWED_ENV_PREFIXES,
    _SENSITIVE_EXTRA_ENV_RE,
    _TokenBucket,
    redact_script_line,
)

DEFAULT_MAX_FRAME_BYTES = 1 * 1024 * 1024
HARD_MAX_FRAME_BYTES = 4 * 1024 * 1024
DEFAULT_CALL_TIMEOUT_SEC = 10.0
MAX_STDERR_LINE_BYTES = 8192
MAX_STDOUT_QUEUE_ITEMS = 8

_METHOD_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]{0,63}")
_ERROR_CODE_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_BUNDLED_HOST_PATH = Path(__file__).resolve().with_name("node_helper_host.mjs")

_NODE_ALLOWED_ENV_EXACT = _ALLOWED_ENV_EXACT | frozenset({"NODE_EXTRA_CA_CERTS", "NODE_ENV"})
_NODE_FORBIDDEN_DYNAMIC_ENV = frozenset(
    {"NODE_OPTIONS", "NODE_PATH", "LD_PRELOAD", "LD_LIBRARY_PATH", "PYTHONPATH", "PYTHONHOME"}
)


class NodeHelperError(Exception):
    def __init__(self, message: str, *, error_code: str = "node_helper_error") -> None:
        self.error_code = error_code
        super().__init__(message)


class NodeHelperTimeoutError(NodeHelperError):
    def __init__(self, method: str, timeout_sec: float) -> None:
        super().__init__(
            f"Node helper 调用超时: method={method} timeout={timeout_sec}s",
            error_code="node_helper_timeout",
        )


class NodeHelperProtocolError(NodeHelperError):
    def __init__(self, reason: str) -> None:
        super().__init__(f"Node helper 协议异常: {reason}", error_code=reason)


class NodeHelperCallError(NodeHelperError):
    def __init__(self, error_code: str, message: str) -> None:
        safe_code = error_code if _ERROR_CODE_RE.fullmatch(error_code) else "handler_error"
        super().__init__(message, error_code=safe_code)


def _filtered_node_env(extra: dict[str, str] | None, *, max_frame_bytes: int) -> dict[str, str]:
    """按最小权限白名单构造 Node 子进程环境，拒绝透传宿主数据库/云/API 凭据变量。"""
    env: dict[str, str] = {}
    for k, v in os.environ.items():
        if _SENSITIVE_EXTRA_ENV_RE.search(k):
            continue
        if k in _NODE_ALLOWED_ENV_EXACT or k.startswith(_ALLOWED_ENV_PREFIXES):
            env[k] = v
    if extra:
        for k, v in extra.items():
            key_str = str(k)
            if key_str in _NODE_FORBIDDEN_DYNAMIC_ENV or _SENSITIVE_EXTRA_ENV_RE.search(key_str):
                continue
            env[key_str] = str(v)
    env["STRIDER_NODE_HELPER_MAX_FRAME_BYTES"] = str(max_frame_bytes)
    return env


class NodeHelperClient:
    """线程安全、有界帧、统一读写超时、支持自动回收与遥测统计的长驻 Node.js Helper 客户端。"""

    def __init__(
        self,
        *,
        handler_module: str | Path | None = None,
        script_path: str | Path | None = None,
        node_bin: str = "node",
        cwd: str | Path | None = None,
        env: dict[str, str] | None = None,
        call_timeout_sec: float = DEFAULT_CALL_TIMEOUT_SEC,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        max_restarts: int = 3,
        emitter: Any | None = None,
        on_stderr: Callable[[str], None] | None = None,
    ) -> None:
        if (handler_module is None) == (script_path is None):
            raise ValueError("handler_module 与 script_path 必须二选一")
        if not 1024 <= int(max_frame_bytes) <= HARD_MAX_FRAME_BYTES:
            raise ValueError(f"max_frame_bytes 必须在 1024..{HARD_MAX_FRAME_BYTES} 之间")
        if float(call_timeout_sec) <= 0:
            raise ValueError("call_timeout_sec 必须 > 0")
        if int(max_restarts) < 0:
            raise ValueError("max_restarts 不能为负数")

        if handler_module is not None:
            resolved_handler = Path(handler_module).resolve()
            self._argv = [node_bin, str(_BUNDLED_HOST_PATH), str(resolved_handler)]
        else:
            resolved_script = Path(script_path).resolve()  # type: ignore[arg-type]
            self._argv = [node_bin, str(resolved_script)]

        self._cwd = str(Path(cwd).resolve()) if cwd is not None else None
        self._env = _filtered_node_env(env, max_frame_bytes=int(max_frame_bytes))
        self._call_timeout_sec = float(call_timeout_sec)
        self._max_frame_bytes = int(max_frame_bytes)
        self._max_restarts = int(max_restarts)
        self._emitter = emitter
        self._on_stderr = on_stderr
        self._stderr_bucket = _TokenBucket(rate=100.0, burst=100.0)

        self._lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._proc: subprocess.Popen[bytes] | None = None
        self._out_queue: queue.Queue[tuple[str, bytes | None]] | None = None
        self._overflow_evt: threading.Event | None = None
        self._closed = False
        self._next_id = 0
        self._started_once = False
        self._calls_total = 0
        self._failures_total = 0
        self._restarts_total = 0
        self._last_error_code: str | None = None

    @property
    def pid(self) -> int | None:
        proc = self._proc
        return proc.pid if proc is not None and proc.poll() is None else None

    def _record_failure(self, code: str) -> None:
        safe_code = code if _ERROR_CODE_RE.fullmatch(code) else "node_helper_error"
        with self._stats_lock:
            self._failures_total += 1
            self._last_error_code = safe_code

    def stats(self) -> dict[str, Any]:
        with self._stats_lock:
            return {
                "calls": self._calls_total,
                "failures": self._failures_total,
                "restarts": self._restarts_total,
                "last_error_code": self._last_error_code,
            }

    def metrics_dict(self) -> dict[str, int]:
        """返回可直接并入 TelemetryEmitter.emit_script_metric(custom=...) 的非负指标字典。"""
        with self._stats_lock:
            return {
                "node_helper_calls": self._calls_total,
                "node_helper_failures": self._failures_total,
                "node_helper_restarts": self._restarts_total,
            }

    def _emit_event(
        self, event: str, *, level: str, message: str, fields: dict[str, Any] | None = None
    ) -> None:
        if self._emitter is None:
            return
        try:
            self._emitter.emit_event(
                event,
                level=level,
                component="node",
                message=message,
                fields=fields,
            )
        except Exception:
            pass

    def _push_out(
        self,
        out_q: queue.Queue[tuple[str, bytes | None]],
        overflow_evt: threading.Event,
        item: tuple[str, bytes | None],
    ) -> bool:
        try:
            out_q.put_nowait(item)
            return True
        except queue.Full:
            overflow_evt.set()
            return False

    def _drain_stdout(
        self,
        proc: subprocess.Popen[bytes],
        out_q: queue.Queue[tuple[str, bytes | None]],
        overflow_evt: threading.Event,
    ) -> None:
        stream = proc.stdout
        if stream is None:
            self._push_out(out_q, overflow_evt, ("eof", None))
            return
        limit = self._max_frame_bytes
        buf = bytearray()
        try:
            while True:
                chunk = stream.read(min(65536, limit + 1))
                if not chunk:
                    if buf:
                        if len(buf) > limit:
                            self._push_out(out_q, overflow_evt, ("oversized", None))
                        else:
                            self._push_out(out_q, overflow_evt, ("line", bytes(buf)))
                    self._push_out(out_q, overflow_evt, ("eof", None))
                    return
                buf.extend(chunk)
                while True:
                    nl = buf.find(b"\n")
                    if nl == -1:
                        if len(buf) > limit:
                            self._push_out(out_q, overflow_evt, ("oversized", None))
                            return
                        break
                    line = bytes(buf[:nl])
                    del buf[: nl + 1]
                    if len(line) > limit:
                        self._push_out(out_q, overflow_evt, ("oversized", None))
                        return
                    if not self._push_out(out_q, overflow_evt, ("line", line)):
                        return
        except OSError:
            self._push_out(out_q, overflow_evt, ("eof", None))
        finally:
            try:
                stream.close()
            except OSError:
                pass

    def _drain_stderr(self, proc: subprocess.Popen[bytes]) -> None:
        stream = proc.stderr
        if stream is None:
            return
        try:
            while True:
                raw = stream.readline(MAX_STDERR_LINE_BYTES + 1)
                if not raw:
                    break
                if len(raw) > MAX_STDERR_LINE_BYTES and not raw.endswith(b"\n"):
                    while True:
                        tail = stream.readline(MAX_STDERR_LINE_BYTES)
                        if not tail or tail.endswith(b"\n"):
                            break
                text = raw.decode("utf-8", "replace").strip()
                if not text:
                    continue
                redacted = redact_script_line(text)
                if self._on_stderr is not None:
                    try:
                        self._on_stderr(redacted)
                    except Exception:
                        pass
                if self._emitter is not None and self._stderr_bucket.allow():
                    self._emit_event("node.stderr", level="WARNING", message=redacted)
        except OSError:
            pass
        finally:
            try:
                stream.close()
            except OSError:
                pass

    def _kill_proc(self, proc: subprocess.Popen[bytes] | None) -> None:
        if proc is None:
            return
        try:
            if proc.stdin is not None:
                proc.stdin.close()
        except OSError:
            pass
        if proc.poll() is None:
            try:
                if os.name == "posix":
                    os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
                else:
                    proc.terminate()
                proc.wait(timeout=1.0)
            except (OSError, subprocess.TimeoutExpired):
                try:
                    if os.name == "posix":
                        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                    else:
                        proc.kill()
                except OSError:
                    pass
                try:
                    proc.wait(timeout=2.0)
                except (OSError, subprocess.TimeoutExpired):
                    pass

    def _reset_proc(self, proc: subprocess.Popen[bytes] | None) -> None:
        self._kill_proc(proc)
        self._proc = None
        self._out_queue = None
        self._overflow_evt = None

    def _write_frame_with_deadline(
        self, proc: subprocess.Popen[bytes], frame: bytes, *, deadline: float, method: str, timeout_sec: float
    ) -> None:
        """非阻塞分段写满全部帧字节并严守 deadline，避免大帧写满 OS 管道时永久卡死。"""
        assert proc.stdin is not None
        fd = proc.stdin.fileno()
        if fcntl is not None and hasattr(os, "O_NONBLOCK"):
            flags = fcntl.fcntl(fd, fcntl.F_GETFL)
            if not (flags & os.O_NONBLOCK):
                fcntl.fcntl(fd, fcntl.F_SETFL, flags | os.O_NONBLOCK)
        view = memoryview(frame)
        sent = 0
        total = len(frame)
        sel = selectors.DefaultSelector()
        try:
            sel.register(fd, selectors.EVENT_WRITE)
            while sent < total:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise NodeHelperTimeoutError(method, timeout_sec)
                ready = sel.select(timeout=remaining)
                if not ready:
                    raise NodeHelperTimeoutError(method, timeout_sec)
                try:
                    n = os.write(fd, view[sent:])
                except InterruptedError:
                    continue
                except BlockingIOError:
                    continue
                except OSError as exc:
                    if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                        continue
                    raise
                if n <= 0:
                    raise OSError("short zero write to node helper stdin")
                sent += n
        finally:
            sel.close()

    def _ensure_started(
        self,
    ) -> tuple[subprocess.Popen[bytes], queue.Queue[tuple[str, bytes | None]], threading.Event]:
        if self._closed:
            self._record_failure("node_helper_closed")
            raise NodeHelperError("NodeHelperClient 已关闭", error_code="node_helper_closed")
        if (
            self._proc is not None
            and self._proc.poll() is None
            and self._out_queue is not None
            and self._overflow_evt is not None
        ):
            if self._overflow_evt.is_set() or not self._out_queue.empty():
                # 发现上轮间隙存在未预期 stdout 输出，立即回收进程防错帧
                self._reset_proc(self._proc)
            else:
                return self._proc, self._out_queue, self._overflow_evt

        is_restart = self._started_once
        if is_restart and self._restarts_total >= self._max_restarts:
            self._record_failure("node_helper_restart_budget_exhausted")
            raise NodeHelperProtocolError("node_helper_restart_budget_exhausted")

        if self._proc is not None:
            self._reset_proc(self._proc)

        try:
            proc = subprocess.Popen(
                self._argv,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                bufsize=0,
                cwd=self._cwd,
                env=self._env,
                start_new_session=(os.name == "posix"),
            )
        except OSError as exc:
            self._record_failure("node_helper_spawn_failed")
            raise NodeHelperError(
                f"启动 Node helper 失败: {type(exc).__name__}",
                error_code="node_helper_spawn_failed",
            ) from None

        if is_restart:
            with self._stats_lock:
                self._restarts_total += 1
                restart_count = self._restarts_total
            self._emit_event(
                "node.helper_restarted",
                level="WARNING",
                message="Node helper process restarted after failure",
                fields={"restart_count": restart_count},
            )

        out_q: queue.Queue[tuple[str, bytes | None]] = queue.Queue(maxsize=MAX_STDOUT_QUEUE_ITEMS)
        overflow_evt = threading.Event()
        threading.Thread(target=self._drain_stdout, args=(proc, out_q, overflow_evt), daemon=True).start()
        threading.Thread(target=self._drain_stderr, args=(proc,), daemon=True).start()
        self._proc = proc
        self._out_queue = out_q
        self._overflow_evt = overflow_evt
        self._started_once = True
        return proc, out_q, overflow_evt

    def call(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> Any:
        if not isinstance(method, str) or not _METHOD_RE.fullmatch(method):
            raise ValueError(f"非法的 Node helper method: {method!r}")
        payload_params = {} if params is None else params
        if not isinstance(payload_params, dict):
            raise ValueError("Node helper params 必须为 dict")
        eff_timeout = self._call_timeout_sec if timeout is None else float(timeout)
        if eff_timeout <= 0:
            raise ValueError("timeout 必须 > 0")

        with self._lock:
            with self._stats_lock:
                self._calls_total += 1
            self._next_id += 1
            req_id = self._next_id
            try:
                frame = (
                    json.dumps(
                        {"id": req_id, "method": method, "params": payload_params},
                        ensure_ascii=False,
                        separators=(",", ":"),
                        allow_nan=False,
                    )
                    + "\n"
                ).encode("utf-8")
            except (TypeError, ValueError) as exc:
                self._record_failure("invalid_request_params")
                raise ValueError(f"Node helper params 无法序列化为标准 JSON: {type(exc).__name__}") from None

            if len(frame) > self._max_frame_bytes:
                self._record_failure("request_too_large")
                raise NodeHelperProtocolError("request_too_large")

            proc, out_q, overflow_evt = self._ensure_started()
            deadline = time.monotonic() + eff_timeout
            try:
                self._write_frame_with_deadline(
                    proc, frame, deadline=deadline, method=method, timeout_sec=eff_timeout
                )
            except NodeHelperTimeoutError:
                self._reset_proc(proc)
                self._record_failure("node_helper_timeout")
                self._emit_event(
                    "node.helper_timeout",
                    level="ERROR",
                    message=f"Node helper stdin write timed out on {method}",
                    fields={"method": method},
                )
                raise
            except OSError:
                self._reset_proc(proc)
                self._record_failure("node_helper_write_failed")
                raise NodeHelperProtocolError("node_helper_write_failed") from None

            if overflow_evt.is_set():
                self._reset_proc(proc)
                self._record_failure("protocol_desync")
                raise NodeHelperProtocolError("protocol_desync")

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self._reset_proc(proc)
                self._record_failure("node_helper_timeout")
                self._emit_event(
                    "node.helper_timeout",
                    level="ERROR",
                    message=f"Node helper timed out on {method}",
                    fields={"method": method},
                )
                raise NodeHelperTimeoutError(method, eff_timeout)

            try:
                kind, raw_line = out_q.get(timeout=remaining)
            except queue.Empty as exc:
                self._reset_proc(proc)
                self._record_failure("node_helper_timeout")
                self._emit_event(
                    "node.helper_timeout",
                    level="ERROR",
                    message=f"Node helper timed out on {method}",
                    fields={"method": method},
                )
                raise NodeHelperTimeoutError(method, eff_timeout) from exc

            if overflow_evt.is_set():
                self._reset_proc(proc)
                self._record_failure("protocol_desync")
                raise NodeHelperProtocolError("protocol_desync")

            if kind == "oversized":
                self._reset_proc(proc)
                self._record_failure("response_too_large")
                raise NodeHelperProtocolError("response_too_large")
            if kind == "eof" or raw_line is None:
                self._reset_proc(proc)
                self._record_failure("node_helper_exited")
                raise NodeHelperProtocolError("node_helper_exited")

            try:
                resp = json.loads(raw_line.decode("utf-8"))
            except (UnicodeDecodeError, ValueError, RecursionError):
                self._reset_proc(proc)
                self._record_failure("invalid_response_json")
                raise NodeHelperProtocolError("invalid_response_json") from None

            if (
                not isinstance(resp, dict)
                or type(resp.get("id")) is not int
                or resp["id"] != req_id
                or type(resp.get("ok")) is not bool
            ):
                self._reset_proc(proc)
                self._record_failure("protocol_desync")
                raise NodeHelperProtocolError("protocol_desync")

            if resp["ok"] is False:
                code = str(resp.get("error_code") or "handler_error")
                msg = redact_script_line(str(resp.get("message") or code), max_len=200)
                self._record_failure(code)
                raise NodeHelperCallError(code, msg)

            return resp.get("result")

    def close(self) -> None:
        with self._lock:
            self._closed = True
            proc = self._proc
            self._proc = None
            self._out_queue = None
            self._overflow_evt = None
        if proc is not None:
            try:
                if proc.stdin is not None:
                    proc.stdin.close()
            except OSError:
                pass
            try:
                proc.wait(timeout=1.0)
            except (OSError, subprocess.TimeoutExpired):
                self._kill_proc(proc)

    def __enter__(self) -> "NodeHelperClient":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

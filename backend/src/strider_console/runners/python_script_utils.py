"""PythonScriptRunner 的纯函数和进程组辅助工具。"""
from __future__ import annotations

import os
import re
import threading
import time
from pathlib import Path

from strider_console.manifest import ScriptSpec

MAX_PROJECTED_LINE_CHARS = 256
RATE_LIMIT_PER_SEC = 200.0
RATE_LIMIT_BURST = 200.0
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
_HIGH_ENTROPY_TOKEN_RE = re.compile(r"\b(?=[A-Za-z0-9_-]{32,}\b)(?=.*[A-Za-z])(?=.*\d)[A-Za-z0-9_-]{32,}\b")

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

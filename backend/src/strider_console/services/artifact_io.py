"""Artifact verifier 的底层安全 IO 原语。

本模块不依赖 verifier、API 或业务层，只负责受限文件读取、路径隔离、
流式哈希、超限/超时异常和有界文本行读取。
"""
from __future__ import annotations

import errno
import hashlib
import io
import os
import stat
import time
from pathlib import Path

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows fallback
    fcntl = None  # type: ignore[assignment]

CHUNK_SIZE = 65536


class _SizeLimitExceeded(Exception):
    pass


class _JsonTooLarge(Exception):
    pass


class _VerifyTimeout(Exception):
    pass


class _ArtifactError(Exception):
    def __init__(self, code: str, *, is_gap: bool = False) -> None:
        self.code = code
        self.is_gap = is_gap
        super().__init__(code)


class _HashingLimitedReader(io.RawIOBase):
    """封装底层只读文件描述符：流式计算 SHA-256、强制字节上限与截止时间预算。"""

    def __init__(
        self,
        fd: int,
        *,
        max_bytes: int,
        deadline: float,
        parse_limit: int | None = None,
    ) -> None:
        self._fd = fd
        self._max_bytes = int(max_bytes)
        self._parse_limit = int(parse_limit) if parse_limit is not None else None
        self._deadline = float(deadline)
        self._hasher = hashlib.sha256()
        self.size_bytes = 0
        self._closed = False

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        if self._closed:
            return 0
        if time.monotonic() > self._deadline:
            raise _VerifyTimeout()
        view = memoryview(b).cast("B")
        want = min(len(view), CHUNK_SIZE)
        chunk = os.read(self._fd, want)
        if not chunk:
            return 0
        self.size_bytes += len(chunk)
        if self.size_bytes > self._max_bytes:
            raise _SizeLimitExceeded()
        if self._parse_limit is not None and self.size_bytes > self._parse_limit:
            raise _JsonTooLarge()
        self._hasher.update(chunk)
        view[: len(chunk)] = chunk
        return len(chunk)

    def hexdigest(self) -> str:
        return "sha256:" + self._hasher.hexdigest()

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            try:
                os.close(self._fd)
            finally:
                super().close()


def _safe_open_regular_file(run_dir: Path, relative_path: str) -> int:
    """使用 dir_fd + O_NOFOLLOW + O_NONBLOCK 逐级防符号链接 TOCTOU 与 FIFO 阻塞，返回普通文件 fd。"""
    try:
        resolved_root = run_dir.resolve(strict=True)
    except OSError as exc:
        raise _ArtifactError("artifact_root_unavailable", is_gap=True) from exc
    if not resolved_root.is_dir():
        raise _ArtifactError("artifact_root_unavailable", is_gap=True)

    parts = relative_path.split("/")
    for seg in parts:
        if not seg or seg in (".", "..") or "\\" in seg:
            raise _ArtifactError("path_escape")

    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        dfd = os.open(str(resolved_root), dir_flags)
    except OSError as exc:
        raise _ArtifactError("artifact_root_unavailable", is_gap=True) from exc

    try:
        root_st = os.fstat(dfd)
        if not stat.S_ISDIR(root_st.st_mode):
            raise _ArtifactError("artifact_root_unavailable", is_gap=True)

        for seg in parts[:-1]:
            try:
                next_dfd = os.open(seg, dir_flags, dir_fd=dfd)
            except FileNotFoundError as exc:
                raise _ArtifactError("artifact_missing") from exc
            except OSError as exc:
                if exc.errno in (errno.ELOOP, getattr(errno, "EMLINK", -1)):
                    raise _ArtifactError("path_escape") from exc
                if exc.errno == errno.ENOTDIR:
                    try:
                        seg_st = os.lstat(seg, dir_fd=dfd)
                    except OSError:
                        raise _ArtifactError("artifact_missing") from exc
                    if stat.S_ISLNK(seg_st.st_mode):
                        raise _ArtifactError("path_escape") from exc
                    raise _ArtifactError("artifact_missing") from exc
                raise _ArtifactError("artifact_read_error", is_gap=True) from exc
            try:
                if not stat.S_ISDIR(os.fstat(next_dfd).st_mode):
                    raise _ArtifactError("artifact_missing")
            except Exception:
                os.close(next_dfd)
                raise
            os.close(dfd)
            dfd = next_dfd

        leaf = parts[-1]
        leaf_flags = (
            os.O_RDONLY
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0)
        )
        try:
            fd = os.open(leaf, leaf_flags, dir_fd=dfd)
        except FileNotFoundError as exc:
            raise _ArtifactError("artifact_missing") from exc
        except OSError as exc:
            if exc.errno in (errno.ELOOP, getattr(errno, "EMLINK", -1)):
                raise _ArtifactError("path_escape") from exc
            raise _ArtifactError("artifact_read_error", is_gap=True) from exc

        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise _ArtifactError("not_regular_file")
            if fcntl is not None and hasattr(os, "O_NONBLOCK"):
                cur_flags = fcntl.fcntl(fd, fcntl.F_GETFL)
                if cur_flags & os.O_NONBLOCK:
                    fcntl.fcntl(fd, fcntl.F_SETFL, cur_flags & ~os.O_NONBLOCK)
        except Exception:
            os.close(fd)
            raise
        return fd
    finally:
        try:
            os.close(dfd)
        except OSError:
            pass


def _bounded_line_iter(
    text_stream: io.TextIOWrapper, *, max_chars: int, deadline: float, error_code: str
):
    while True:
        if time.monotonic() > deadline:
            raise _VerifyTimeout()
        raw_line = text_stream.readline(max_chars + 1)
        if not raw_line:
            break
        if len(raw_line) > max_chars and not raw_line.endswith(("\n", "\r")):
            raise _ArtifactError(error_code)
        yield raw_line

"""P2 生产故障注入边界。

这些测试使用受控替身注入真实边界故障，验证故障不会被伪装成成功，也不会
遗留浏览器上下文或把 Loki 暂时不可达当成永久日志缺口。
其余 MySQL/Redis/NodeAgent 重启、START/STOP、Artifact、Session lease 和告警
故障链由对应的集成测试文件覆盖，见文档中的矩阵。
"""

from __future__ import annotations

import pytest

from strider_console.runners.browser_session import open_restored_browser_context
from strider_console.services.logs import LokiReader


class _ClosableContext:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


class _Browser:
    def __init__(self) -> None:
        self.context = _ClosableContext()

    def new_context(self, **_kwargs):
        return self.context


def test_browser_context_crash_during_restore_is_closed_and_propagated():
    """恢复钩子崩溃时必须关闭已创建的 context，并把故障交给上层结算。"""
    browser = _Browser()

    def crash(_context, _record):
        raise RuntimeError("simulated_browser_crash")

    with pytest.raises(RuntimeError, match="simulated_browser_crash"):
        open_restored_browser_context(
            browser,
            None,
            restore_strategy="custom",
            custom_restorer=crash,
        )
    assert browser.context.closed is True


def test_loki_unavailable_is_a_transient_gap_with_resume_cursor():
    """Loki 网络不可达时保留当前 cursor，允许 SSE/HTTP 调用方退避后重试。"""
    reader = LokiReader(
        {"base_url": "http://127.0.0.1:1"},
        "run_0123456789abcdef0123456789abcdef",
        "exec_fault",
        1,
    )
    page = reader.page(None, 20)
    assert page["gap"] == "loki_unavailable"
    assert page["ingestion_complete"] is False
    assert page["history_complete"] is False
    assert page["next_cursor"] is None

#!/usr/bin/env python3
"""Python + Browser + 受控外部会话引用（shared_ref）示例脚本。

安全说明：
- 仅通过 STRIDER_SESSION_REF / STRIDER_SESSION_RESTORE_STRATEGY 接收不可变引用标识；
- 通过 SessionCoordinator + RedisCasSessionStore/FileCasSessionStore 管理外部共享会话（单刷新者 + CAS），
  并用 runners/browser_session 按 restore_strategy 恢复 Playwright storage_state 与同源 sessionStorage；
- 绝不在参数、日志或产物中打印 Cookie / Token 正文。
"""

from __future__ import annotations

import argparse
import csv
import os
import tempfile
import time
from pathlib import Path

from strider_console.runners.browser_session import summarize_browser_session
from strider_console.runners.session_client import FileCasSessionStore, SessionCoordinator
from strider_console.telemetry import TelemetryEmitter, TelemetryIdentity


def _ensure_session_record(
    session_ref: str, *, restore_strategy: str, emitter: TelemetryEmitter
):
    store_dir = os.environ.get("SESSION_STORE_DIR")
    if not store_dir:
        store_dir = str(Path(tempfile.gettempdir()) / "strider_demo_sessions")
    store = FileCasSessionStore(store_dir)
    coord = SessionCoordinator(store, emitter=emitter)

    def _refresh(_prior):
        # 生产环境应通过受控浏览器/登录服务刷新会话并按 capture_browser_session_state() 返回；
        # 遇到二次验证/风控确认时应抛出 SessionManualInterventionRequired(session_ref, reason_code)。
        state = {
            "storage_state": {
                "cookies": [
                    {
                        "name": "demo_sid",
                        "value": "ephemeral-local-demo",
                        "domain": "example.invalid",
                        "path": "/",
                    }
                ],
                "origins": [],
            },
            **(
                {"session_storage": {"https://example.invalid": {"tab_ctx": "ready"}}}
                if restore_strategy == "cookie_and_storage"
                else {}
            ),
        }
        return state, time.time() + 1800.0

    return coord.get_valid_session(session_ref, refresher=_refresh, min_ttl_seconds=60.0)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Browser + shared session export demo")
    parser.add_argument("--biz_date", required=True)
    parser.add_argument("--category", required=True, choices=("electronics", "books"))
    args = parser.parse_args(argv)

    art_dir = os.environ.get("STRIDER_ARTIFACT_DIR")
    session_ref = os.environ.get("STRIDER_SESSION_REF")
    restore_strategy = os.environ.get("STRIDER_SESSION_RESTORE_STRATEGY", "cookies_only")
    if restore_strategy == "cookie_only":
        restore_strategy = "cookies_only"
    if not art_dir:
        raise RuntimeError("缺少 STRIDER_ARTIFACT_DIR")
    if not session_ref:
        raise RuntimeError("缺少 STRIDER_SESSION_REF")

    emitter = TelemetryEmitter(TelemetryIdentity.from_env())
    emitter.emit_script_metric(stage="session_prepare", stage_status="running")

    record = _ensure_session_record(
        session_ref, restore_strategy=restore_strategy, emitter=emitter
    )
    summary = summarize_browser_session(record, restore_strategy=restore_strategy)

    # 若环境已安装 Playwright，可按如下方式建立受控上下文并经 context.request 共用 Cookie：
    #   context, _ = open_restored_browser_context(browser, record, restore_strategy=restore_strategy)
    #   resp = context.request.get("https://example.invalid/api/items")
    rows = [
        {"sku_id": f"{args.category}-001", "price": "99.00", "biz_date": args.biz_date},
        {"sku_id": f"{args.category}-002", "price": "149.50", "biz_date": args.biz_date},
    ]

    out_file = Path(art_dir) / "out" / f"{args.biz_date}.csv"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    with out_file.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=["sku_id", "price", "biz_date"])
        writer.writeheader()
        writer.writerows(rows)

    emitter.emit_script_metric(
        stage="finalize",
        stage_status="ok",
        processed=len(rows),
        written=len(rows),
        errors=0,
        last_progress_at=time.time(),
        custom={
            **summary.as_custom_metrics(),
            "session_restore_steps": 2 if restore_strategy == "cookie_and_storage" else 1,
        },
        artifact_reports=[{"id": "detail_csv", "reported_records": len(rows)}],
    )
    emitter.end_metrics()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

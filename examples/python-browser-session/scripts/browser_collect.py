#!/usr/bin/env python3
"""Python + Browser + 受控外部会话引用（shared_ref）示例脚本。

安全说明：
- 仅通过 STRIDER_SESSION_REF / STRIDER_SESSION_RESTORE_STRATEGY 接收不可变引用标识；
- 绝不在参数、日志或产物中打印 Cookie / Token 正文；
- 生产环境应通过外部受控会话存储按 restore_strategy 恢复 Playwright storage_state 与 sessionStorage。
"""

from __future__ import annotations

import argparse
import csv
import os
import time
from pathlib import Path

from strider_console.telemetry import TelemetryEmitter, TelemetryIdentity


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Browser + shared session export demo")
    parser.add_argument("--biz_date", required=True)
    parser.add_argument("--category", required=True, choices=("electronics", "books"))
    args = parser.parse_args(argv)

    art_dir = os.environ.get("STRIDER_ARTIFACT_DIR")
    session_ref = os.environ.get("STRIDER_SESSION_REF")
    restore_strategy = os.environ.get("STRIDER_SESSION_RESTORE_STRATEGY", "cookie_only")
    if not art_dir:
        raise RuntimeError("缺少 STRIDER_ARTIFACT_DIR")
    if not session_ref:
        raise RuntimeError("缺少 STRIDER_SESSION_REF")

    emitter = TelemetryEmitter(TelemetryIdentity.from_env())
    emitter.emit_script_metric(stage="session_prepare", stage_status="running")

    # 业务侧应在此根据 session_ref 向外部 Vault/Session Store 获取会话状态并创建 browser_context；
    # 本模板用确定性只读样例行展示产物写出与遥测上报契约。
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
        custom={"session_restore_steps": 2 if restore_strategy == "cookie_and_storage" else 1},
        artifact_reports=[{"id": "detail_csv", "reported_records": len(rows)}],
    )
    emitter.end_metrics()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

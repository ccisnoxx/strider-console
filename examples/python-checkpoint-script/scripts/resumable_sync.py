#!/usr/bin/env python3
"""Opt-in 脚本检查点（file_cursor）与受控样本试运行示例脚本。

示范规范：
1. 若存在 STRIDER_CHECKPOINT_IN，只读加载上次权威游标并从下一页接续；
2. 每完成一页，通过同目录临时文件 + os.replace() 原子更新 STRIDER_CHECKPOINT_OUT（零凭据纯 JSON 对象）；
3. 若处于受控样本试运行（STRIDER_DRY_RUN=1），自动限制为最多 2 页样本验证。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from strider_console.telemetry import TelemetryEmitter, TelemetryIdentity


def _load_checkpoint_in() -> dict:
    raw_path = os.environ.get("STRIDER_CHECKPOINT_IN", "").strip()
    if not raw_path:
        return {}
    path = Path(raw_path)
    if not path.is_file():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    return data if isinstance(data, dict) else {}


def _save_checkpoint_out(cursor: dict) -> None:
    raw_path = os.environ.get("STRIDER_CHECKPOINT_OUT", "").strip()
    if not raw_path:
        return
    target = Path(raw_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / f".{target.name}.tmp"
    tmp.write_text(
        json.dumps(cursor, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    # 显式赋予 0644 权限，确保非 root node-agent 可读取由不同 UID Worker 容器写出的检查点文件。
    os.chmod(tmp, 0o644)
    os.replace(tmp, target)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--biz_date", required=True)
    parser.add_argument("--total_pages", type=int, default=10)
    parser.add_argument("--fail_at_page", type=int, default=0)
    args = parser.parse_args()

    emitter = TelemetryEmitter(TelemetryIdentity.from_env())
    is_dry_run = os.environ.get("STRIDER_DRY_RUN", "").strip() == "1"
    prior = _load_checkpoint_in()
    start_page = int(prior.get("last_completed_page", 0)) + 1
    written_total = int(prior.get("written_total", 0))
    effective_total = min(args.total_pages, 2) if is_dry_run else args.total_pages

    emitter.emit_script_metric(
        stage="resume" if prior else "start",
        stage_status="running",
        processed=written_total,
        written=written_total,
        custom={"resumed_from_page": start_page - 1, "dry_run_mode": 1 if is_dry_run else 0},
    )

    for page in range(start_page, effective_total + 1):
        if args.fail_at_page > 0 and page == args.fail_at_page and not prior:
            emitter.emit_script_metric(
                stage="fetch",
                stage_status="failed",
                processed=written_total,
                written=written_total,
                errors=1,
            )
            print(f"simulated failure at page {page}", file=sys.stderr)
            return 2

        written_total += 20
        _save_checkpoint_out(
            {
                "biz_date": args.biz_date,
                "last_completed_page": page,
                "written_total": written_total,
                "dry_run": is_dry_run,
            }
        )
        emitter.emit_script_metric(
            stage="sync",
            stage_status="running",
            processed=written_total,
            written=written_total,
            custom={"current_page": page},
        )

    emitter.emit_script_metric(
        stage="done",
        stage_status="ok",
        processed=written_total,
        written=written_total,
    )
    print(f"resumable_sync ok biz_date={args.biz_date} pages={effective_total} written={written_total}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

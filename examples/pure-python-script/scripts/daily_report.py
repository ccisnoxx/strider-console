#!/usr/bin/env python3
"""零改造普通 Python 脚本示例：不继承任何框架，仅按标准 CLI 参数运行。"""

from __future__ import annotations

import argparse
import os
import sys


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Daily regional summary script")
    parser.add_argument("--biz_date", required=True)
    parser.add_argument("--region", required=True, choices=("east", "north", "south"))
    parser.add_argument("--dry_check", default="false")
    args = parser.parse_args(argv)

    run_id = os.environ.get("STRIDER_CRAWL_RUN_ID", "local")
    dry_flag = args.dry_check.lower() == "true"
    print(
        f"[daily_report] run={run_id} biz_date={args.biz_date} "
        f"region={args.region} dry_check={dry_flag}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

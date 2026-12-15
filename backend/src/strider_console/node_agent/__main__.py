"""远程 Docker 执行节点独立后台进程入口：支持 SIGTERM/SIGINT 优雅停机。"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import threading

from strider_console.node_agent import NodeAgent, NodeConfig

LOG = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Strider Console 远程 Docker 执行节点代理")
    parser.add_argument(
        "--config",
        default=os.environ.get("CONSOLE_NODE_CONFIG"),
        help="节点 JSON 配置文件路径（也可通过环境变量 CONSOLE_NODE_CONFIG 指定）",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="执行一次心跳上报、重启续采与 Supervisor 单轮处理后退出",
    )
    args = parser.parse_args(argv)
    if not args.config:
        raise SystemExit("缺少节点配置路径：请传 --config 或设置 CONSOLE_NODE_CONFIG")

    config = NodeConfig.from_file(args.config)
    agent = NodeAgent(config)
    if args.once:
        result = agent.run_once()
        print(json.dumps(result, ensure_ascii=False))
        return 0

    stop_event = threading.Event()

    def _request_stop(_signum, _frame) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)

    try:
        agent.start()
        while not stop_event.wait(0.5):
            pass
    finally:
        agent.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

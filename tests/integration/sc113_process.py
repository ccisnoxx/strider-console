"""派发验收子进程：仅在测试侧记录真实调用、设置屏障或让 Redis 跳过一次回复。"""

import json
import os
import sys
from pathlib import Path


def api():
    from concurrent.futures import ThreadPoolExecutor

    from sc112 import get, http, post, serve
    from strider_console.api import create_app

    with serve(create_app()) as port:
        print(json.dumps({"port": port}), flush=True)
        for line in sys.stdin:
            op, value = json.loads(line)
            if op == "post":
                reply = post(port, value)
            elif op == "submit":
                reply = post(port, **value)
            elif op == "pair":
                with ThreadPoolExecutor(2) as clients:
                    reply = [
                        f.result() for f in [clients.submit(http, port, **value) for _ in range(2)]
                    ]
            elif op in ("stop", "detail"):
                reply = http(port, **value)
            else:
                reply = get(port, value)
            print(json.dumps(reply), flush=True)


def dispatch():
    from redis.connection import Connection
    from strider.control import RunService
    from strider_console.adapters.strider.dispatch import Control
    from strider_console.db import platform_engine
    from strider_console.dispatcher import Claim, _observe, send
    from strider_console.dispatcher.__main__ import main

    fault = os.environ["FAULT"]
    trace = Path("/evidence") / f"{os.environ['STEP']}.jsonl"

    def emit(event, **fields):
        with trace.open("a") as stream:
            stream.write(json.dumps({"event": event, "pid": os.getpid(), **fields}) + "\n")

    def pause():
        emit("paused")
        if sys.stdin.readline() != "continue\n":
            raise RuntimeError("屏障被中断")

    skip_lookup = False

    def watch(frame, event, arg):
        nonlocal skip_lookup
        code = frame.f_code
        if event == "call" and code is send.__code__:
            ticket = frame.f_locals["ticket"]
            emit("claim", intent=ticket.intent_id, epoch=ticket.epoch)
            if fault == "claim":
                pause()
        elif event == "call" and code is _observe.__code__:
            if fault == "before" and frame.f_locals["sending"]:
                pause()
        elif code in (
            RunService.create_run_once.__code__,
            RunService.get_run.__code__,
            RunService.stop_run.__code__,
        ):
            if event == "call":
                service = frame.f_locals["self"]
                emit(
                    code.co_name, namespace=service.store.namespace, run_id=frame.f_locals["run_id"]
                )
                if code is RunService.stop_run.__code__ and fault == "before_stop":
                    pause()
            elif event == "return" and code is RunService.stop_run.__code__ and arg:
                emit("stop_returned", status=arg.status.value, run_id=arg.run_id)
                if fault == "after_stop":
                    pause()
            elif event == "return" and code is RunService.create_run_once.__code__ and arg:
                emit("returned", created=arg.created, run_id=arg.record.run_id)
                if fault == "after":
                    pause()
        elif event == "return" and code is Control.observe.__code__ and fault == "old_read" and arg:
            if arg["control_run_id"] == os.environ["BARRIER_RUN"]:
                emit("observed", epoch=arg["owner_epoch"], status=arg["status"])
                pause()
        elif event == "return" and code is Control.inspect_settlement.__code__ and fault == "settlement_read" and arg:
            if frame.f_locals["result"]["control_run_id"] == os.environ["BARRIER_RUN"]:
                pause()
        elif event == "call" and code is Control.inspect_settlement.__code__ and fault == "failed_read":
            if frame.f_locals["result"].get("reason") == "control_unavailable":
                emit("control_unavailable")
                pause()
        elif event == "call" and code is Control.stop.__code__ and fault == "lost_lookup":
            skip_lookup = True
        elif event == "call" and code is Connection.send_command.__code__:
            if skip_lookup and frame.f_locals["args"][0] == "GET":
                skip_lookup = False
                emit("skip_stop_lookup")
                frame.f_locals["self"].send_command("CLIENT", "REPLY", "SKIP")
            if frame.f_locals["args"][0] == "SCRIPT LOAD":
                emit("script_load")
            if frame.f_locals["args"][0] == "EVALSHA":
                emit("evalsha")
                if fault == "lost":
                    frame.f_locals["self"].send_command("CLIENT", "REPLY", "SKIP")

    sys.setprofile(watch)
    try:
        if fault == "stale":
            ticket = Claim(**json.loads(os.environ["STALE_CLAIM"]))
            send(
                platform_engine(), Control(json.loads(os.environ["CONSOLE_CONTROL_ROUTES"])), ticket
            )
        else:
            main()
    finally:
        sys.setprofile(None)


if __name__ == "__main__":
    if sys.argv[1:] == ["api"]:
        api()
    else:
        dispatch()

"""托管 Linux 业务验收。只在建立连接和启动线程之前派生控制器与一次性派发进程。"""

import gc
import json
import multiprocessing
import os
import runpy
import subprocess
import sys
import time

import g1_acceptance as g1
import strider_console.dispatcher  # 在单线程父进程中装入，后续进程共享只读页。


def _once(environ):
    os.environ.clear()
    os.environ.update(environ)
    sys.argv = ["strider_console.dispatcher", "--once"]
    runpy.run_module("strider_console.dispatcher", run_name="__main__", alter_sys=True)


def dispatch_once(ctx, environ):
    command = [sys.executable, "-m", "strider_console.dispatcher", "--once"]
    child = ctx.Process(target=_once, args=(environ,))
    deadline = time.monotonic() + 30
    child.start()
    try:
        child.join(max(0, deadline - time.monotonic()))
        if child.exitcode is None:
            raise subprocess.TimeoutExpired(command, 30)
        if child.exitcode:
            raise subprocess.CalledProcessError(child.exitcode, command)
    finally:
        if child.is_alive():
            child.kill()
            child.join()
        child.close()


def _scenario(client, server):
    server.close()
    with client:
        g1.dispatch_channel = client
        sys.argv.pop(0)
        if os.path.samefile(sys.argv[0], g1.__file__):
            # G1 自身持有派发通道，不能以 __main__ 再初始化一份模块状态。
            g1.main(sys.argv[1])
        else:
            runpy.run_path(sys.argv[0], run_name="__main__")


def main():
    if not __debug__ or len(os.listdir("/proc/self/task")) != 1:
        raise RuntimeError("重放驱动要求开启断言的单线程 Linux 进程")
    ctx = multiprocessing.get_context("fork")
    # 导入对象留在永久代，避免每个子进程的循环回收器写入共享页。新建对象仍正常回收。
    gc.freeze()
    server, client = ctx.Pipe()
    scenario = ctx.Process(target=_scenario, args=(client, server))
    scenario.start()
    client.close()
    try:
        with server:
            while True:
                try:
                    request = server.recv_bytes()
                except EOFError:
                    break
                # 每次派发从未运行过场景的父进程派生，按调用时的路由重建连接和状态。
                dispatch_once(ctx, json.loads(request))
                server.send_bytes(b"done")
    finally:
        scenario.join()
    if scenario.exitcode:
        raise RuntimeError(f"业务场景退出码 {scenario.exitcode}")


if __name__ == "__main__":
    main()

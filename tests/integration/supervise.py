"""独立 Supervisor 进程。测试观察点只镜像本地后端返回的真实退出结果。"""

import json
import os
import sys
import time
from pathlib import Path

from redis import Redis
from strider.control import (
    LocalProcessExecutionBackend,
    RedisCommandQueue,
    RedisRunStore,
    RunService,
    WorkerSupervisor,
)

REGISTRY = {"catalog_list": "catalog.workers:build_list"}
BASE_ENV = {
    "PATH",
    "PYTHONPATH",
    "PYTHONDONTWRITEBYTECODE",
    "LOG_LEVEL",
    "CATALOG_MYSQL_HOST",
    "CATALOG_MYSQL_PASSWORD",
    "CATALOG_REDIS_HOST",
}
WORKER_ENV = BASE_ENV | {
    "CATALOG_TRACE",
    "CATALOG_SITE",
    "CATALOG_MYSQL_DATABASE",
    "C1_EXIT_BEFORE_RECEIPT",
}


def service(client, namespace):
    return RunService(
        RedisRunStore(client, namespace),
        RedisCommandQueue(client, namespace),
        allowed_spiders=REGISTRY,
    )


class ObservedLocalBackend(LocalProcessExecutionBackend):
    def poll_status(self, execution):
        status = super().poll_status(execution)
        if status is not None:
            event = {
                "at": time.time(),
                "pid": execution.pid,
                "birth": execution.process_birth_time,
                "supervisor_pid": os.getpid(),
                "verified": status.verified,
                "reason": status.reason,
                "exit_code": status.exit_code,
                "returncode": execution.proc.returncode,
            }
            with open(Path(os.environ["CATALOG_TRACE"]).with_name("exit.jsonl"), "a") as stream:
                stream.write(json.dumps(event) + "\n")
        return status


class StopObserver(ObservedLocalBackend):
    """SC-114：记录真实握手、回收和超时，不改变后端执行或退出结果。"""

    def __init__(self):
        super().__init__()
        self.directory = Path(os.environ["CATALOG_TRACE"]).parent

    def record(self, event, execution, **fields):
        with (self.directory / "backend.jsonl").open("a") as stream:
            stream.write(
                json.dumps(dict(at=time.time(), event=event, pid=execution.pid, **fields)) + "\n"
            )

    def spawn(self, **kwargs):
        execution = super().spawn(**kwargs)
        self.record("ready", execution, owner_epoch=kwargs["owner_epoch"])
        if os.environ["SC114_SCENARIO"] == "handshake":
            # 子进程已经完成 READY，尚未返回 Supervisor 登记并发送 ACTIVATE。
            deadline = time.monotonic() + kwargs["activation_timeout_seconds"]
            while not (self.directory / "proceed").exists():
                if time.monotonic() >= deadline:
                    self.abort_spawn(execution, run_id=kwargs["run_id"], grace_period_seconds=2)
                    raise TimeoutError("激活前屏障超时")
                time.sleep(0.01)
        return execution

    def activate(self, execution, **kwargs):
        self.record("activate", execution)
        return super().activate(execution, **kwargs)

    def terminate_execution(self, execution, **kwargs):
        self.record("terminate", execution, grace=kwargs["grace_period_seconds"])
        result = super().terminate_execution(execution, **kwargs)
        self.record("returned", execution, reason=result.reason, verified=result.verified)
        return result


def main(namespace):
    with Redis(host="control", decode_responses=True) as client:
        runs = service(client, namespace)
        scenario = os.environ.get("SC114_SCENARIO")
        supervisor = WorkerSupervisor(
            runs.store,
            runs.command_queue,
            REGISTRY,
            execution_backend=StopObserver() if scenario else ObservedLocalBackend(),
            grace_period_seconds=2 if scenario == "timeout" else 25,
            env_allowlist=WORKER_ENV,
        )
        supervisor.start()
        try:
            Path(os.environ["CATALOG_TRACE"]).with_name("ready").touch()
            sys.stdin.read()  # 测试侧关管道才结束本轮 Supervisor。
        finally:
            supervisor.stop(timeout=30)


if __name__ == "__main__":
    main(sys.argv[1])

"""真实本地 redis-server 进程与控制台 SQLite 测试夹具。"""

import shutil
import socket
import subprocess
import time
from pathlib import Path

import pytest
from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import ConnectionError as RedisConnectionError, TimeoutError as RedisTimeoutError
from redis.retry import Retry

from tests._sqlite_compat import make_sqlite_engine


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class LocalRedisInstance:
    """可真实启停、触发 RDB 持久化、备份与回档的本地 redis-server 实例。"""

    def __init__(self, data_dir: Path, port: int | None = None):
        self.data_dir = data_dir
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.port = port or _free_port()
        self.proc: subprocess.Popen | None = None
        self.endpoint = {"host": "127.0.0.1", "port": self.port, "db": 0}

    def start(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            return
        binary = shutil.which("redis-server")
        if not binary:
            pytest.skip("redis-server 未安装，跳过真实 Redis 重启测试")
        self.proc = subprocess.Popen(
            [
                binary,
                "--bind",
                "127.0.0.1",
                "--port",
                str(self.port),
                "--dir",
                str(self.data_dir),
                "--dbfilename",
                "dump.rdb",
                "--save",
                "",
                "--appendonly",
                "no",
                "--loglevel",
                "warning",
            ],
        )
        try:
            # 端口从探测到绑定有窗口，必须确认响应来自本次子进程。启动只用外层截止控制重试。
            deadline = time.monotonic() + 5.0
            with Redis(**self.endpoint, socket_connect_timeout=0.2, socket_timeout=0.2,
                       retry=Retry(NoBackoff(), 0)) as probe:
                while self.proc.poll() is None and time.monotonic() < deadline:
                    try:
                        info = probe.info("server")
                    except (RedisConnectionError, RedisTimeoutError):
                        time.sleep(0.02)
                        continue
                    if info.get("process_id") != self.proc.pid:
                        raise RuntimeError("redis-server 测试端口已被其他进程占用")
                    return
            raise RuntimeError(f"redis-server 未就绪，退出码 {self.proc.poll()}")
        except BaseException:
            self.stop(save=False)
            raise

    def client(self, *, decode_responses: bool = True) -> Redis:
        return Redis(
            **self.endpoint,
            decode_responses=decode_responses,
            socket_connect_timeout=2,
            socket_timeout=2,
        )

    def save_rdb(self) -> Path:
        with self.client() as client:
            client.save()
        return self.data_dir / "dump.rdb"

    def stop(self, *, save: bool = True) -> None:
        if self.proc is None:
            return
        proc = self.proc
        try:
            if save and proc.poll() is None:
                self.save_rdb()
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            self.proc = None

    def restart(self, *, save: bool = True) -> str:
        self.stop(save=save)
        self.start()
        with self.client() as client:
            return client.info("server")["run_id"]

    def backup_rdb(self, backup_path: Path) -> Path:
        rdb = self.save_rdb()
        shutil.copy2(rdb, backup_path)
        return backup_path

    def restore_rdb_and_restart(self, backup_path: Path) -> str:
        self.stop(save=False)
        shutil.copy2(backup_path, self.data_dir / "dump.rdb")
        self.start()
        with self.client() as client:
            return client.info("server")["run_id"]


@pytest.fixture
def console_engine():
    engine = make_sqlite_engine()
    try:
        yield engine
    finally:
        engine.dispose()


@pytest.fixture
def redis_factory(tmp_path):
    instances: list[LocalRedisInstance] = []

    def _create(name: str = "redis") -> LocalRedisInstance:
        inst = LocalRedisInstance(tmp_path / name)
        inst.start()
        instances.append(inst)
        return inst

    try:
        yield _create
    finally:
        for inst in instances:
            inst.stop(save=False)


# 仅用于托管实测分解，记录进程时间，不记录运行参数或业务数据。
_cpu_by_group = {}


@pytest.hookimpl(wrapper=True)
def pytest_runtest_protocol(item, nextitem):
    import os

    start = os.times()
    result = yield
    end = os.times()
    group = item.path.name
    if item.name.startswith(("test_real_worker_large_settlement", "test_receipt_rounds_through_release")):
        group = item.name
    totals = _cpu_by_group.setdefault(group, [0, 0, 0])
    totals[0] += end.user + end.system - start.user - start.system
    totals[1] += end.children_user + end.children_system - start.children_user - start.children_system
    totals[2] += end.elapsed - start.elapsed
    return result


def pytest_terminal_summary(terminalreporter):
    import json

    for group, values in sorted(_cpu_by_group.items()):
        terminalreporter.write_line("CPU_CASE " + json.dumps([group, *map(lambda x: round(x, 2), values)]))

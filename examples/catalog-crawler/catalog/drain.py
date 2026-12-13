"""单机目录样本的排空屏障。仅为支持人工回放的 G3 Redis 入口装配。"""

import fcntl
import os
from contextlib import contextmanager
from pathlib import Path

from strider.queue import RedisLeaseQueue


class ReplayQueue(RedisLeaseQueue):
    gate = None

    @contextmanager
    def accepting(self, run_id):
        gate = Path("/lane") / f"{run_id}.{os.getpid()}.drain"
        gate.touch(exist_ok=False)
        self.gate = gate
        try:
            yield
        finally:
            with gate.open("rb") as fd:
                fcntl.flock(fd, fcntl.LOCK_SH)
                gate.unlink()
            self.gate = None

    def stats(self):
        # d19bced 的 oneshot 必须以 queue.stats().active == 0 最终确认排空。
        # 与后台的“尚有活动请求 → 重投”互斥，避免最后一个请求退出后再投递。
        if self.gate is None:
            return super().stats()
        with self.gate.open("rb") as fd:
            fcntl.flock(fd, fcntl.LOCK_SH)
            return super().stats()


def replay_queue(config, run_id):
    return ReplayQueue(
        config.resolve_queue_namespace(run_id),
        url=config.redis.url,
        host=config.redis.host,
        port=config.redis.port,
        db=config.redis.db,
        password=config.redis.password,
        governance=config.queue_governance,
    )

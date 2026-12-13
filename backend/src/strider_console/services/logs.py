"""G1 本地日志。单个 (控制 ID, Owner 代次) 只有一个写者，读者只跟随已完成的行。"""

import fcntl
import json
import os
import re
import time
from contextlib import contextmanager
from pathlib import Path

import sqlalchemy as sa

from strider_console.models import crawl_run, execution
from strider_console.services.access import Denied, NotFound, Session
from strider_console.services.triggers import authorize_run


class InvalidCursor(ValueError):
    pass


def instance(conn, operator, run_id, execution_id, *, subscribe=False, metrics=False):
    row = conn.execute(
        sa.select(
            crawl_run.c.id,
            crawl_run.c.trigger_id,
            crawl_run.c.snapshot,
            execution.c.id.label("execution_id"),
            execution.c.control_run_id,
            execution.c.owner_epoch,
        )
        .select_from(
            crawl_run.outerjoin(
                execution,
                sa.and_(
                    execution.c.crawl_run_id == crawl_run.c.id,
                    execution.c.id == execution_id,
                ),
            )
        )
        .where(crawl_run.c.id == run_id)
    ).one_or_none()
    if not row:
        raise NotFound
    action = "logs.subscribe" if subscribe else "logs.read"
    grant = authorize_run(conn, operator, row, "metrics.read" if metrics else action)
    if row.execution_id is None:
        # 只记确属本范围的运行 ID，不把外来实例号或任意参数写进审计。
        if isinstance(operator, Session):
            raise Denied(
                404,
                reason="execution_mismatch",
                action=grant.action,
                role=grant.role,
                account_id=operator.caller,
                project_id=grant.project_id,
                environment=grant.environment,
                object_id=row.id,
            )
        raise NotFound
    grant.record(conn, "access_granted")
    return row


def directory(root, control_id, epoch):
    # 目录仅接受平台分配的控制 ID；执行 ID、游标和业务参数都不能选路径。
    if not re.fullmatch(r"run_[0-9a-f]{32}", control_id) or epoch < 1:
        raise ValueError("无效的日志实例")
    return Path(root) / control_id / str(epoch)


@contextmanager
def _lease(path, *, write=False):
    # 读者不等写者。Supervisor 意外退出释放锁，读者可据此识别未封口的末段。
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX if write else fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True
    finally:
        os.close(fd)


class Journal:
    """只接收已脱敏的单行事件。失败后换代，不能在半行后面续写。"""

    def __init__(self, path, segment_bytes, keep):
        self.path = path
        self.segment_bytes = segment_bytes
        self.keep = keep
        self.generation = 0
        self.file = None
        self.failed = 0

    def close(self):
        if self.file is not None:
            stream, self.file = self.file, None
            stream.close()

    def _append(self, event):
        line = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"
        rotate = self.file is None or self.file.tell() + len(line) > self.segment_bytes
        if rotate:
            self.close()
            # 首行写成才淘汰旧段。磁盘满或无法删除旧段时只重试同一个暂存文件。
            pending = self.path / ".next"
            self.file = pending.open("wb", buffering=0)
        if self.file.write(line) != len(line):
            raise OSError("日志短写")
        if rotate:
            number = self.generation + 1
            if number > self.keep:
                (self.path / f"{number - self.keep}.jsonl").unlink(missing_ok=True)
            pending.rename(self.path / f"{number}.jsonl")
            self.generation = number

    def emit(self, event):
        try:
            if self.failed:
                self._append({"type": "gap", "reason": "write_failed", "count": self.failed})
                self.failed = 0
            self._append(event)
        except OSError:
            self.failed += 1
            self.close()

    @contextmanager
    def writing(self):
        self.path.mkdir(mode=0o700, parents=True)
        with _lease(self.path, write=True):
            try:
                yield
            finally:
                self.close()


class Reader:
    def __init__(self, path, execution_id, epoch):
        self.path = path
        self.execution_id = execution_id
        self.epoch = epoch
        self.prefix = f"{execution_id}:{epoch}:"

    def _parse(self, cursor):
        if cursor is None:
            return 1, 0
        if not cursor.startswith(self.prefix):
            raise InvalidCursor
        match = re.fullmatch(r"([1-9][0-9]{0,17}):(0|[1-9][0-9]{0,17})", cursor[len(self.prefix) :])
        if not match:
            raise InvalidCursor
        return int(match[1]), int(match[2])

    def page(self, cursor, limit):
        generation, offset = self._parse(cursor)
        result = {
            "execution_id": self.execution_id,
            "owner_epoch": self.epoch,
            "events": [],
            "next_cursor": cursor,
            "closed": False,
        }

        def add(event, number, position):
            value = f"{self.prefix}{number}:{position}"
            result["events"].append({**event, "cursor": value})
            result["next_cursor"] = value

        try:
            with _lease(self.path) as inactive:
                files = sorted(int(p.stem) for p in self.path.glob("*.jsonl") if p.stem.isdecimal())
                if not files:
                    return {**result, "gap": "collector_interrupted"} if inactive else result
                if generation > files[-1]:
                    raise InvalidCursor
                for number in files:
                    if number < generation:
                        continue
                    if number > generation:
                        add({"type": "gap", "reason": "expired"}, number, 0)
                        offset = 0
                        if len(result["events"]) >= limit:
                            return result
                    with (self.path / f"{number}.jsonl").open("rb") as stream:
                        if offset:
                            stream.seek(offset - 1)
                            if stream.read(1) != b"\n":
                                raise InvalidCursor
                        while line := stream.readline():
                            if not line.endswith(b"\n"):
                                break
                            event = json.loads(line)
                            add(event, number, stream.tell())
                            if event["type"] == "end":
                                result["closed"] = True
                                return result
                            if len(result["events"]) >= limit:
                                return result
                    generation, offset = number + 1, 0
                if inactive:
                    # 已读完最后一条后的重连，或未能写出结束标记的异常退出。
                    with (self.path / f"{files[-1]}.jsonl").open("rb") as last:
                        marker = b'{"type":"end"}\n'
                        last.seek(max(0, last.seek(0, os.SEEK_END) - len(marker)))
                        if last.read() == marker:
                            result["closed"] = True
                        else:
                            result["gap"] = "collector_interrupted"
        except (OSError, json.JSONDecodeError, UnicodeDecodeError):
            result["gap"] = "unavailable"
        return result

    def stream(self, page, limit, *, authorized=None):
        # 不跨 yield 持有 SQL 连接、文件或锁。重连时以每条事件的结束偏移继续。
        heartbeat = time.monotonic()
        yield ": connected\n\n"
        while True:
            if authorized and not authorized():
                return
            for event in page["events"]:
                data = json.dumps(event, ensure_ascii=False)
                yield f"id: {event['cursor']}\nevent: {event['type']}\ndata: {data}\n\n"
            if page.get("gap"):
                data = json.dumps({"type": "gap", "reason": page["gap"]})
                yield f"event: gap\ndata: {data}\n\n"
                return
            if page["closed"]:
                return
            if not page["events"]:
                if time.monotonic() - heartbeat >= 10:
                    yield ": heartbeat\n\n"
                    heartbeat = time.monotonic()
                time.sleep(0.2)
            page = self.page(page["next_cursor"], limit)

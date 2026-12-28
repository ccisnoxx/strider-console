"""单对象核对与补偿适配器。原文仅在适配器内用于身份校验，不复制到平台。"""

import errno
import fcntl
import json
import os
import re
import time
from collections import Counter
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path

import sqlalchemy as sa
from redis import Redis
from redis.backoff import NoBackoff
from redis.retry import Retry
from strider import RedisEventOutboxStore
from strider.control.models import RunCommand
from strider.core.serialization import deserialize_request_v2
from strider_console.diagnostics_compat import command_inventory, event_inventory, queue_inventory
from strider.queue import RedisLeaseQueue

from strider_console.adapters.strider.commits import read_inputs
from strider_console.adapters.strider.dispatch import Conflict
from strider_console.adapters.strider.redis_identity import (
    RedisIdentityError,
    matches_redis_binding,
    read_redis_identity,
)
from strider_console.io_deadline import IoDeadlineExceeded, remaining_io_timeout
from strider_console.manifest import valid_targets
from strider_console.services.commits import valid_commit
from strider_console.services.snapshots import request_digest

SAFE_NATIVE_ID = re.compile(r"[A-Za-z0-9_.:-]{1,128}")


@dataclass
class Candidate:
    item: dict
    original_id: str


def _candidate(context, key, label, attempts, body, blocked, **info):
    # 处置票绑定原文版本、失败时刻、归属和资源代次。同 ID 再次失败不能套用旧授权。
    ticket = request_digest({"context": context, "key": key, "body": body, "attempts": attempts})
    native = key if isinstance(key, str) and SAFE_NATIVE_ID.fullmatch(key) else None
    return Candidate(
        dict(
            ticket=ticket,
            label=label,
            native_id=native,
            attempts=attempts,
            blocked=blocked,
            **info,
        ),
        key,
    )


def _commands(queue, context, record, worker):
    run = record.run_id
    for row in queue.get_dead_commands(limit=101):
        if row.run_id != run:
            continue
        cmd = RunCommand.from_dict(json.loads(row.payload))
        legal = (
            cmd.command_id == row.command_id == f"cmd_{cmd.action}_{run}"
            and cmd.expected_owner_epoch in (None, record.owner_epoch)
            and (
                (
                    cmd.action == "start"
                    and record.status.value == "queued"
                    and worker.desired_state == "RUN"
                    and record.owner_epoch == 0
                )
                or (
                    cmd.action == "stop"
                    and record.status.value == "stopping"
                    and worker.desired_state == "STOP"
                )
            )
        )
        label = {"start": "START", "stop": "STOP"}.get(cmd.action, "—")
        yield _candidate(
            context,
            row.command_id,
            label,
            row.attempts,
            [row.failed_at, row.payload],
            None if legal else "command_obsolete",
        )


def _events(box, context, snapshot):
    for row in box.get_dead_events(limit=101):
        event = row.event
        if event.run_id != snapshot["runtime_run_id"]:
            continue
        # 仅允许回放带幂等键的业务通知事件，不开放任务结算或派发内部事件。
        legal = (
            snapshot.get("spider_kind", "Spider") == "Spider"
            and event.event_type == "notification"
            and bool(event.handler_name)
            and bool(event.idempotency_key)
            and isinstance(event.event_id, str)
            and bool(SAFE_NATIVE_ID.fullmatch(event.event_id))
            and row.status.value == "dead"
        )
        raw_label = event.request_id or event.event_id
        label = raw_label if isinstance(raw_label, str) and SAFE_NATIVE_ID.fullmatch(raw_label) else "—"
        yield _candidate(
            context,
            event.event_id,
            label,
            row.attempts,
            [row.updated_at, event.to_dict()],
            None if legal else "event_not_replayable",
        )


def _targets(config, snapshot, keys):
    sink_targets = snapshot["deployment"].get("sink_targets")
    if not valid_targets(sink_targets):
        raise Conflict
    connect_timeout = remaining_io_timeout(2.0)
    read_timeout = remaining_io_timeout(3.0)
    engine = sa.create_engine(
        sa.URL.create("mysql+pymysql", **config),
        isolation_level="REPEATABLE READ",
        hide_parameters=True,
        connect_args={
            "init_command": "SET SESSION TRANSACTION READ ONLY",
            "connect_timeout": connect_timeout,
            "read_timeout": read_timeout,
        },
    )
    try:
        run = snapshot["runtime_run_id"]
        result = {key: {} for key in keys}
        with engine.connect() as conn:
            database, server = conn.exec_driver_sql("SELECT DATABASE(), @@server_uuid").one()
            for sink, data in read_inputs(
                conn, snapshot, server, database, request_ids=keys
            ).items():
                if data.get("error"):
                    raise Conflict
                table = sink_targets[sink]
                for key in keys:
                    receipts = Counter(
                        {f: n for (k, f), n in data["receipts"].items() if k == key}
                    )
                    commits = [c for c in data["commits"] if c["request_id"] == key]
                    if not receipts and not commits:
                        status = "absent"
                    elif commits and all(
                        valid_commit(c, run, sink, table, version=snapshot["settlement"]["version"])
                        for c in commits
                    ):
                        reserved = Counter()
                        for commit in commits:
                            reserved[commit["fencing_token"]] += commit["receipt_reserved_count"]
                        status = "matched" if reserved == receipts else "conflict"
                    else:
                        status = "conflict"
                    result[key][table] = status
        return result
    finally:
        engine.dispose()


def plain_request(body, run, key):
    try:
        request = json.loads(body)
        if not isinstance(request, dict):
            return False
        deserialize_request_v2(body)
        return (
            request["run_id"] == run
            and request["request_id"] == key
            and isinstance(request.get("url"), str)
            and bool(request["url"])
        )
    except (KeyError, TypeError, ValueError):
        return False


def _requests(queue, context, snapshot, config):
    uncertain = context["kind"] == "uncertain"
    rows = queue.get_uncertainties(101) if uncertain else queue.get_dead_letters(101)
    sink_targets = snapshot["deployment"].get("sink_targets") or {}
    keys = {row.request_id for row in rows if isinstance(row.request_id, str) and row.request_id}
    targets = _targets(config, snapshot, keys) if keys and sink_targets and config else {}
    run = snapshot["runtime_run_id"]
    spider_kind = snapshot.get("spider_kind", "Spider")
    for row in rows:
        key = row.request_id
        proof = targets.get(key, {})
        blocked = None
        if spider_kind != "Spider" or not isinstance(key, str) or not key:
            blocked = "task_or_unknown"
        elif uncertain:
            if (
                row.run_id != run
                or sink_targets.get(row.pipeline_id) != row.table
                or not row.chunk_digest
                or not row.progress_key
                or row.in_flight_timeout
                or not proof
                or set(proof.values()) != {"matched"}
            ):
                blocked = "write_unverified"
        elif not row.payload or not plain_request(row.payload, run, key):
            blocked = "payload_invalid"
        elif sink_targets and set(proof.values()) != {"absent"}:
            blocked = "write_detected"
        stamp = row.to_dict() if uncertain else row.failed_at
        label = key if isinstance(key, str) and SAFE_NATIVE_ID.fullmatch(key) else "—"
        yield _candidate(
            context,
            key,
            label,
            row.attempts,
            [stamp, row.payload],
            blocked,
            targets=proof,
        )


def _acquire_drain_lock(fd, *, timeout: float = 2.0) -> bool:
    """非阻塞有界获取排空独占锁，受当前线程 operation_deadline 约束，杜绝无限阻塞。"""
    local_deadline = time.monotonic() + max(0.05, float(timeout))
    while True:
        budget = remaining_io_timeout(timeout)
        rem = min(budget, local_deadline - time.monotonic())
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError as exc:
            if exc.errno not in (errno.EAGAIN, errno.EACCES):
                raise
            if rem <= 0.0:
                return False
            time.sleep(min(0.02, rem))


def _can_publish(stack, service, snapshot, worker, record, queue, *, sending):
    if snapshot["deployment"].get("backend") == "docker":
        # 远程 Docker 容器无同宿主机排空文件锁，严禁向运行中容器盲目热重投请求/事件。
        return False
    if worker.desired_state != "RUN" or record.status.value != "running" or not record.pid:
        return False
    # 本地部署实例通过排空锁文件协同，后台只读挂载同一目录。
    publications_root = os.environ.get("CONSOLE_PUBLICATIONS")
    if not publications_root:
        return False
    gate = (
        Path(publications_root)
        / "live"
        / snapshot["deployment"]["id"]
        / f"{snapshot['runtime_run_id']}.{record.pid}.drain"
    )
    if sending:
        try:
            fd = stack.enter_context(gate.open("rb"))
            if not _acquire_drain_lock(fd, timeout=2.0):
                return False
        except OSError:
            return False
        current = service.get_run(worker.control_run_id)
        if not current or (current.owner_epoch, current.pid, current.request_digest) != (
            record.owner_epoch,
            record.pid,
            record.request_digest,
        ):
            return False
        record = current
    if (
        not gate.is_file()
        or record.status.value != "running"
        or record.activation_stage != "activated"
        or record.terminal_receipt
        or record.termination_unverified
    ):
        return False
    # 若排空判定先于我们，禁止在无消费者时追加。若我们先取得独占锁，
    # Worker 的最终空队列读必须等到原生投递结束。
    counts = queue_inventory(queue)
    return any(counts[k] for k in ("ready", "processing", "delayed"))


def _generations(claims):
    result = []
    for key, generation in sorted(claims.items()):
        kind, *parts = json.loads(key)
        resource = kind
        if kind == "redis":
            resource = parts[-2]
        elif kind == "mysql":
            resource = parts[-1]
        result.append({"resource": resource, "generation": generation})
    return result


def _apply(kind, backend, key):
    if kind == "command":
        return backend.replay_dead_command(key, reset_attempts=False)
    if kind == "event":
        return backend.replay_dead_event(key, reset_attempts=False)
    if kind == "request":
        return backend.replay_dead_letter(key, reset_attempts=False)
    if kind == "uncertain":
        return backend.resolve_uncertainty(key, action="mark_completed", reset_attempts=False)
    raise ValueError("不支持的诊断类型")


def inspect_object(
    control,
    snapshot,
    worker,
    kind,
    generations,
    held,
    ticket,
    *,
    pre_apply_check=None,
):
    """同一条核对路径用于预览和执行。执行仅在命中原票、依据仍成立时调用一次原生接口。"""
    with ExitStack() as stack:
        service = control.bind(snapshot, sending=bool(ticket))
        stack.callback(service.store.redis_client.close)
        record = service.get_run(worker.control_run_id)
        digest = request_digest(snapshot)
        control._checked(record, snapshot, digest, "lookup")
        context = {
            "kind": kind,
            "execution": worker.id,
            "epoch": record.owner_epoch,
            "claims": generations,
        }
        if kind == "command":
            backend = service.command_queue
            candidates = list(_commands(backend, context, record, worker))
            truncated = command_inventory(backend)["dead"] > 100
        else:
            config = control.routes[snapshot["deployment"]["id"]]["business"]
            endpoint = config["redis"]
            io_timeout = remaining_io_timeout(2.0)
            client = stack.enter_context(
                Redis(
                    **endpoint,
                    decode_responses=True,
                    retry=Retry(NoBackoff(), 0),
                    socket_connect_timeout=io_timeout,
                    socket_timeout=io_timeout,
                )
            )
            namespace = snapshot["entry"] + ":" + snapshot["runtime_run_id"]
            try:
                ident = read_redis_identity(client)
            except RedisIdentityError as exc:
                raise Conflict from exc
            space = "outbox" if kind == "event" else "queue"
            if not matches_redis_binding(
                generations, ident, endpoint.get("db", 0), namespace, kinds=(space,)
            ):
                raise Conflict
            queue = RedisLeaseQueue(namespace, redis_client=client)
            if kind == "event":
                backend = RedisEventOutboxStore(namespace, redis_client=client)
                candidates = list(_events(backend, context, snapshot))
                truncated = event_inventory(backend)["dead"] > 100
            else:
                backend = queue
                candidates = list(_requests(backend, context, snapshot, config.get("mysql")))
                truncated = len(candidates) > 100

        is_docker = snapshot["deployment"].get("backend") == "docker"
        publishing = kind in ("request", "event") and any(not c.item["blocked"] for c in candidates)
        active = not publishing or _can_publish(
            stack, service, snapshot, worker, record, queue, sending=bool(ticket)
        )
        for candidate in candidates:
            item = candidate.item
            if not held or worker.owner_epoch != record.owner_epoch:
                item["blocked"] = "ownership_changed"
            elif not active and not item["blocked"]:
                item["blocked"] = "remote_drain_unsupported" if is_docker else "run_inactive"
        report = {
            "epoch": record.owner_epoch,
            "generations": _generations(generations),
            "truncated": truncated,
            "items": [c.item for c in candidates[:100]],
        }
        if not ticket:
            return "DONE", None, report
        found = next((c for c in candidates if c.item["ticket"] == ticket), None)
        report["items"] = [found.item] if found else []
        if not found or found.item["blocked"]:
            return "REJECTED", found.item["blocked"] if found else "missing_or_changed", report
        if pre_apply_check is not None:
            deny_reason = pre_apply_check(record.owner_epoch)
            if deny_reason:
                return "REJECTED", deny_reason, report
        if not _apply(kind, backend, found.original_id):
            return "REJECTED", "missing_or_changed", report
        return "DONE", None, report

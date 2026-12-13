"""固定 ST-301 的单对象核对。原文仅在适配器内用于身份校验，不复制到平台。"""

import fcntl
import json
import os
import re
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
from strider.diagnostics import command_inventory, event_inventory, queue_inventory
from strider.queue import RedisLeaseQueue

from strider_console.adapters.strider.commits import read_inputs
from strider_console.adapters.strider.dispatch import Conflict
from strider_console.manifest import CATALOG_TARGETS
from strider_console.services.commits import valid_commit
from strider_console.services.delivery import CATALOG_V1
from strider_console.services.publications import Rejected, heartbeat
from strider_console.services.resources import redis_key
from strider_console.services.snapshots import request_digest


@dataclass
class Candidate:
    item: dict
    original_id: str


def _candidate(context, key, label, attempts, body, blocked, **info):
    # 处置票绑定原文版本、失败时刻、归属和资源代次。同 ID 再次失败不能套用旧授权。
    ticket = request_digest({"context": context, "key": key, "body": body, "attempts": attempts})
    # 仅归档样本的规范标识，不能透传第三方任意提供的事件 ID。
    native = (
        key
        if key in CATALOG_V1
        or re.fullmatch(r"evt_[0-9a-f]{32}|cmd_(?:start|stop)_run_[0-9a-f]{32}", key)
        else None
    )
    return Candidate(
        dict(
            ticket=ticket, label=label, native_id=native, attempts=attempts, blocked=blocked, **info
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
        # 仅允许样本中注册的、使用原事件 ID 的商品通知，不开放任务结算/派发事件。
        key = event.request_id
        legal = (
            snapshot["entry"] == "catalog_list"
            and key in CATALOG_V1
            and event.event_type == "notification"
            and event.handler_name == "notify:catalog"
            and event.payload == {"channel": "catalog", "key": key}
            and event.idempotency_key
            and re.fullmatch(r"evt_[0-9a-f]{32}", event.event_id)
            and row.status.value == "dead"
        )
        yield _candidate(
            context,
            event.event_id,
            key if key in CATALOG_V1 else "—",
            row.attempts,
            [row.updated_at, event.to_dict()],
            None if legal else "event_not_replayable",
        )


def _targets(config, snapshot, keys):
    if snapshot["deployment"].get("sink_targets") != CATALOG_TARGETS:
        raise Conflict
    engine = sa.create_engine(
        sa.URL.create("mysql+pymysql", **config),
        hide_parameters=True,
        connect_args={
            "init_command": "SET SESSION TRANSACTION READ ONLY",
            "connect_timeout": 2,
            "read_timeout": 3,
        },
    )
    try:
        run = snapshot["runtime_run_id"]
        result = {key: {} for key in keys}
        with engine.connect() as conn:
            database, server = conn.exec_driver_sql("SELECT DATABASE(), @@server_uuid").one()
            for sink, data in read_inputs(conn, snapshot, server, database).items():
                if data.get("error"):
                    raise Conflict
                table = CATALOG_TARGETS[sink]
                # table 只能来自固定目录。主表和镜像值、收据及提交共用一个只读事务。
                rows = conn.execute(
                    sa.text(
                        f"SELECT product_key, price_cents FROM {table} WHERE runtime_run_id=:run"
                    ),
                    {"run": run},
                ).all()
                for key in keys:
                    prices = [price for k, price in rows if k == key]
                    receipts = {f: n for (k, f), n in data["receipts"].items() if k == key}
                    commits = [c for c in data["commits"] if c["request_id"] == key]
                    if not prices and not receipts and not commits:
                        status = "absent"
                    elif (
                        prices == [CATALOG_V1[key]]
                        and len(commits) == 1
                        and valid_commit(commits[0], run, sink, table)
                        and commits[0]["committed_count"]
                        == commits[0]["receipt_reserved_count"]
                        == 1
                        and receipts == {commits[0]["fencing_token"]: 1}
                    ):
                        status = "matched"
                    else:
                        status = "conflict"
                    result[key][table] = status
        return result
    finally:
        engine.dispose()


def plain_request(body, run, key, port):
    try:
        request = json.loads(body)
        if not isinstance(request, dict):
            return False
        deserialize_request_v2(body)
        return (
            request["run_id"] == run
            and request["request_id"] == key
            and request["method"] == "GET"
            and not request.get("meta")
            and not request.get("body")
            and not request.get("json")
            and request["url"] == f"http://127.0.0.1:{port}/{run}/{key}"
        )
    except (KeyError, TypeError, ValueError):
        return False


def _requests(queue, context, snapshot, config):
    uncertain = context["kind"] == "uncertain"
    rows = queue.get_uncertainties(101) if uncertain else queue.get_dead_letters(101)
    keys = {row.request_id for row in rows if row.request_id in CATALOG_V1}
    port = None
    if keys and not uncertain:
        dep = snapshot["deployment"]
        try:
            port = heartbeat(dep["id"], dep["identity"])["checks"].get("catalog_port")
        except Rejected as exc:
            raise Conflict from exc
    targets = _targets(config, snapshot, keys) if keys else {}
    run = snapshot["runtime_run_id"]
    if not uncertain and snapshot["entry"] == "catalog_list":
        # 正文可能已过期，但 ST-301 的最小失败凭据仍须用于结算，不能据它重建请求。
        for key in sorted(CATALOG_V1.keys() - keys):
            receipt = queue.get_delivery_receipt(key)
            if receipt and receipt.state.value == "dead":
                yield _candidate(context, key, key, None, receipt.failed_at, "body_expired")
    for row in rows:
        key = row.request_id
        proof = targets.get(key, {})
        blocked = None
        if snapshot["entry"] != "catalog_list" or key not in CATALOG_V1:
            blocked = "task_or_unknown"
        elif uncertain:
            if (
                row.run_id != run
                or CATALOG_TARGETS.get(row.pipeline_id) != row.table
                or not row.chunk_digest
                or not row.progress_key
                or row.in_flight_timeout
                or set(proof.values()) != {"matched"}
            ):
                blocked = "write_unverified"
        elif not row.payload or not plain_request(row.payload, run, key, port):
            blocked = "payload_invalid"
        elif set(proof.values()) != {"absent"}:
            blocked = "write_detected"
        stamp = row.to_dict() if uncertain else row.failed_at
        yield _candidate(
            context,
            key,
            key if key in CATALOG_V1 else "—",
            row.attempts,
            [stamp, row.payload],
            blocked,
            targets=proof,
        )


def _can_publish(stack, service, snapshot, worker, record, queue, *, sending):
    if worker.desired_state != "RUN" or record.status.value != "running" or not record.pid:
        return False
    # 仅此本地部署的 catalog_list 注册了共用门闩。后台只读挂载同一目录。
    gate = (
        Path(os.environ["CONSOLE_PUBLICATIONS"])
        / "live"
        / snapshot["deployment"]["id"]
        / f"{snapshot['runtime_run_id']}.{record.pid}.drain"
    )
    if sending:
        try:
            fd = stack.enter_context(gate.open("rb"))
            fcntl.flock(fd, fcntl.LOCK_EX)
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


def inspect_object(control, snapshot, worker, kind, generations, held, ticket):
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
            config = control.routes[snapshot["deployment"]["id"]]["catalog"]
            endpoint = config["redis"]
            client = stack.enter_context(
                Redis(
                    **endpoint,
                    decode_responses=True,
                    retry=Retry(NoBackoff(), 0),
                    socket_connect_timeout=2,
                    socket_timeout=2,
                )
            )
            namespace = snapshot["entry"] + ":" + snapshot["runtime_run_id"]
            key = redis_key(
                client.info("server")["run_id"],
                endpoint.get("db", 0),
                "outbox" if kind == "event" else "queue",
                namespace,
            )
            if key not in generations:
                raise Conflict
            queue = RedisLeaseQueue(namespace, redis_client=client)
            if kind == "event":
                backend = RedisEventOutboxStore(namespace, redis_client=client)
                candidates = list(_events(backend, context, snapshot))
                truncated = event_inventory(backend)["dead"] > 100
            else:
                backend = queue
                candidates = list(_requests(backend, context, snapshot, config["mysql"]))
                truncated = len(candidates) > 100

        publishing = kind in ("request", "event") and any(not c.item["blocked"] for c in candidates)
        active = not publishing or _can_publish(
            stack, service, snapshot, worker, record, queue, sending=bool(ticket)
        )
        for candidate in candidates:
            item = candidate.item
            if not held or worker.owner_epoch != record.owner_epoch:
                item["blocked"] = "ownership_changed"
            elif not active and not item["blocked"]:
                item["blocked"] = "run_inactive"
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
        if not _apply(kind, backend, found.original_id):
            return "REJECTED", "missing_or_changed", report
        return "DONE", None, report

"""控制层可信视图与运行结算的只读观察。连接配置不进入观察结果。"""

import sqlalchemy as sa
from redis import Redis, RedisError
from strider import RedisEventOutboxStore
from strider.control import AdminRunView
from strider.diagnostics import event_inventory, queue_inventory
from strider.queue import QueueConnectionError, RedisLeaseQueue

from strider_console.adapters.strider.commits import (
    default_evidence_batch_limit,
    default_evidence_time_budget_sec,
)
from strider_console.adapters.strider.redis_identity import (
    RedisIdentityInvalid,
    RedisIdentityMissing,
    matches_redis_binding,
    read_redis_identity,
)
from strider_console.io_deadline import IoDeadlineExceeded, remaining_io_timeout
from strider_console.services.delivery import DELIVERY, storage_observation
from strider_console.services.settlement import verify_snapshot_settlement

IDENTITY = ("host_id", "supervisor_id", "pid", "process_birth_time", "execution_ref")
TERMINAL = ("succeeded", "failed", "stopped")


def _result(raw):
    # 不能将任意用户字段、错误正文、连接或自定义事件落到平台事件或 API。
    if not isinstance(raw, dict):
        return None
    result = {}
    for key in (
        "succeeded",
        "dead",
        "uncertain",
        "pending_events",
        "failed_events",
        "source_failed",
        "source_succeeded",
    ):
        if key in raw:
            result[key] = raw[key] if type(raw[key]) is int and raw[key] >= 0 else None
    if raw.get("execution_status") in TERMINAL:
        result["execution_status"] = raw["execution_status"]
    delivery = raw.get("delivery_status")
    if isinstance(delivery, str) and delivery in DELIVERY:
        result["delivery_status"] = delivery
    if type(raw.get("shutdown_incomplete")) is bool:
        result["shutdown_incomplete"] = raw["shutdown_incomplete"]
    missing = raw.get("missing_evidence", [])
    if isinstance(missing, list):
        tags = ("queue_stats", "event_outbox_stats", "source_settlement", "batch_settlement")
        result["missing_evidence"] = sorted({v if v in tags else "other" for v in missing})
    else:
        result["missing_evidence"] = None
    return result


def execution_observation(record):
    view = AdminRunView(record)
    observation = {
        key: view[key]
        for key in (
            "activation_stage",
            "launch_pending",
            "termination_unverified",
            "exit_proof",
            "exit_code",
            "finished_at",
        )
    }
    observation["identity"] = {key: view[key] for key in IDENTITY if view[key] is not None}
    if getattr(record, "execution_backend", None) == "docker":
        if view["launch_pending"]:
            # 创建前落库的是计划名，只有实际容器 ID 才能用于对照退出证明。
            observation["planned_ref"] = observation["identity"].pop("execution_ref", None)
        elif (
            # cancel_unsent 原子终态：已登记计划、撤销引用并撤回租约。
            # Docker 查空和创建超时保留计划引用和未核实标记，不能走此路径。
            record.status.value == "stopped"
            and view["activation_stage"] == "spawned"
            and view["owner_epoch"] > 0
            and view["supervisor_id"]
            and view["finished_at"] is not None
            and not view["termination_unverified"]
            and all(
                view[k] is None
                for k in (
                    "owner_lease_expires_at",
                    "execution_ref",
                    "pid",
                    "process_birth_time",
                    "process_started_at",
                    "worker_activated_at",
                    "worker_heartbeat_at",
                    "terminal_receipt",
                    "exit_code",
                    "exit_proof",
                )
            )
        ):
            observation["creation_cancelled"] = True
    if getattr(record, "run_context", None):
        observation["seeds"] = {"cursor": record.seed_cursor, "complete": record.seed_complete}
    raw = view["terminal_receipt"]
    if raw:
        # Redis 原生回执按 Run 存放，无内嵌 ID；文件回执若有 ID 必须一致。
        epoch = raw.get("owner_epoch")
        if (
            raw.get("run_id", record.run_id) != record.run_id
            or type(epoch) is not int
            or not 0 < epoch <= record.owner_epoch
        ):
            observation["invalid_receipt"] = True
        else:
            observation["receipt"] = {
                "run_id": record.run_id,
                "owner_epoch": epoch,
                "status": raw.get("status") if raw.get("status") in TERMINAL else None,
                "exit_code": raw.get("exit_code") if type(raw.get("exit_code")) is int else None,
                "run_result": _result(raw.get("run_result")),
            }
            observation["receipt_at"] = raw.get("finished_at")
    return observation


def _queue_keys(client, queue, snapshot):
    # 只读物理索引。get_request_state 可能顺带清理过期死信，不适合准入检查。
    from strider_console.adapters.strider.diagnostics import plain_request

    pipe = client.pipeline(transaction=False)
    pipe.zrange(queue.key_ready, 0, -1)
    pipe.zrange(queue.key_delayed, 0, -1)
    pipe.zrange(queue.key_completed, 0, -1)
    ready, delayed, completed = pipe.execute()
    pending = sorted(set(ready) | set(delayed))
    if pending:
        payloads = client.hmget(queue.key_payload, pending)
        for key, body in zip(pending, payloads):
            if not body or not plain_request(body, snapshot["runtime_run_id"], key):
                raise ValueError("待消费请求与冻结运行身份不符")
    return pending, sorted(set(completed))


def _inventory(endpoint, snapshot, *, admission=False):
    if not endpoint:
        return None, ["queue_unconfigured"]
    namespace = snapshot["entry"] + ":" + snapshot["runtime_run_id"]
    db = endpoint.get("db", 0)
    try:
        timeout = remaining_io_timeout(2.0)
        with Redis(
            **endpoint,
            decode_responses=True,
            socket_connect_timeout=timeout,
            socket_timeout=timeout,
        ) as client:
            ident = read_redis_identity(client)
            if not matches_redis_binding(snapshot["resource_keys"], ident, db, namespace):
                return None, ["queue_binding_mismatch"]
            queue = RedisLeaseQueue(namespace, redis_client=client)
            box = RedisEventOutboxStore(namespace, redis_client=client)
            stats = queue_inventory(queue)
            outbox = event_inventory(box)
            pipe = client.pipeline(transaction=False)
            pipe.zcard(queue.key_completed)
            pipe.get(queue.key_tombstone_evictions)
            cooperative = "cooperation" in snapshot
            if cooperative:
                pipe.scard(queue.key_cooperative_acks)
            extra = pipe.execute()
            stats["completed"] = int(extra[0] or 0)
            stats["tombstone_evictions"] = int(extra[1] or 0)
            if cooperative:
                stats["cooperative_acks"] = int(extra[2] or 0)
            if admission:
                stats["pending_keys"], stats["completed_keys"] = _queue_keys(client, queue, snapshot)
    except RedisIdentityMissing:
        return None, ["queue_identity_missing"]
    except RedisIdentityInvalid:
        return None, ["queue_binding_mismatch"]
    except (QueueConnectionError, RedisError, IoDeadlineExceeded, ValueError, KeyError):
        return None, ["queue_unavailable"]
    pending = [
        f"queue.{k}"
        for k in ("ready", "processing", "delayed", "dead", "uncertain", "staged")
        if stats[k]
    ]
    pending.extend(f"queue.{key}" for key in ("pending_acks", "failure_receipts") if stats.get(key))
    pending.extend(f"outbox.{k}" for k in ("pending", "leased", "dead") if outbox[k])
    frozen_proc = (snapshot.get("deployment", {}).get("redis_identity") or {}).get("process_run_id")
    identity = {
        "dataset_id": ident.dataset_id,
        "generation": ident.generation,
        "process_run_id": ident.process_run_id,
        "restarted": bool(frozen_proc and ident.process_run_id != frozen_proc),
    }
    return {
        "queue": stats,
        "outbox": outbox,
        "task_dispatch": "NOT_APPLICABLE",
        "identity": identity,
    }, pending


def settlement(
    route,
    snapshot,
    *,
    tasks_only=False,
    admission=False,
    watermarks=None,
    batch_limit: int | None = None,
    time_budget_sec: float | None = None,
):
    """按冻结部署只读观察队列、事件与业务存储结算；后台非准入路径默认启用每轮有界增量扫描。"""
    config = route.get("business") or {}
    adapter = verify_snapshot_settlement(snapshot)
    if adapter is None:
        return {"inventory": None, "check": None, "gaps": ["unsupported_settlement"]}
    if not adapter.requires_redis and not adapter.requires_mysql:
        return {
            "inventory": None,
            "check": {"tasks": None, "inputs": {}, "failures": [], "gaps": []},
            "gaps": [],
        }
    kind = snapshot.get("spider_kind", "Spider")
    if not adapter.requires_redis:
        # 退出后内存队列已不存在。只采信同代回执中的末次统计，不借用 Redis 或补零。
        inventory, gaps = None, []
    else:
        inventory, gaps = _inventory(config.get("redis"), snapshot, admission=admission)
    check = None
    if config.get("mysql"):
        try:
            connect_timeout = remaining_io_timeout(2.0)
            read_timeout = remaining_io_timeout(3.0)
        except IoDeadlineExceeded:
            return {"inventory": inventory, "check": None, "gaps": gaps}
        engine = sa.create_engine(
            sa.URL.create("mysql+pymysql", **config["mysql"]),
            hide_parameters=True,
            connect_args={
                "init_command": "SET SESSION TRANSACTION READ ONLY",
                "connect_timeout": connect_timeout,
                "read_timeout": read_timeout,
            },
        )
        try:
            eff_batch_limit = batch_limit
            eff_time_budget = time_budget_sec
            if not admission and not tasks_only:
                if eff_batch_limit is None:
                    eff_batch_limit = default_evidence_batch_limit()
                if eff_time_budget is None:
                    eff_time_budget = default_evidence_time_budget_sec()
            if eff_batch_limit is not None or watermarks is not None or eff_time_budget is not None:
                check = storage_observation(
                    engine,
                    snapshot,
                    tasks_only=tasks_only,
                    watermarks=watermarks,
                    batch_limit=eff_batch_limit,
                    time_budget_sec=eff_time_budget,
                )
            else:
                check = storage_observation(engine, snapshot, tasks_only=tasks_only)
            if kind in ("TaskSpider", "BatchSpider") and inventory is not None:
                inventory["task_dispatch"] = (
                    (check.get("tasks") or {}).get("dispatch", {}).get("counts")
                )
        finally:
            engine.dispose()
    return {"inventory": inventory, "check": check, "gaps": gaps}

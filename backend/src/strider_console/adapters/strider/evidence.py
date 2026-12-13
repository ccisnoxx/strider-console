"""ST-102 可信视图及 G1 商品目录的只读结算。连接配置不进入观察结果。"""

from dataclasses import asdict

import sqlalchemy as sa
from redis import Redis, RedisError
from strider import RedisEventOutboxStore
from strider.control import AdminRunView
from strider.queue import QueueConnectionError, RedisLeaseQueue

from strider_console.manifest import BATCH_ENTRIES, RECOVERY_VERSION, REMOTE_VERSIONS
from strider_console.services.delivery import CATALOG_V1, DELIVERY, catalog_observation
from strider_console.services.resources import redis_key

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
            # 固定 ST-401 cancel_unsent 的原子终态：已登记计划、撤销引用并撤回租约。
            # Docker 查空和创建超时保留计划引用和未核实标记，不能走此路径。
            record.status.value == "stopped"
            and view["activation_stage"] == "spawned"
            and view["owner_epoch"] > 0
            and view["supervisor_id"]
            and view["finished_at"] is not None
            and not view["termination_unverified"]
            and all(view[k] is None for k in (
                "owner_lease_expires_at", "execution_ref", "pid", "process_birth_time",
                "process_started_at", "worker_activated_at", "worker_heartbeat_at",
                "terminal_receipt", "exit_code", "exit_proof",
            ))
        ):
            observation["creation_cancelled"] = True
    if getattr(record, "run_context", None):
        observation["seeds"] = {"cursor": record.seed_cursor, "complete": record.seed_complete}
    raw = view["terminal_receipt"]
    if raw:
        # ST-102 的 Redis 原生回执按 Run 存放，无内嵌 ID；文件回执若有 ID 必须一致。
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
    from strider_console.services.publications import Rejected, heartbeat

    keys = list(CATALOG_V1)
    pipe = client.pipeline(transaction=False)
    pipe.zmscore(queue.key_ready, keys)
    pipe.zmscore(queue.key_delayed, keys)
    pipe.zmscore(queue.key_completed, keys)
    pipe.hmget(queue.key_payload, keys)
    ready, delayed, completed, payloads = pipe.execute()
    pending = {k for k, r, d in zip(keys, ready, delayed) if r is not None or d is not None}
    if pending:
        dep = snapshot["deployment"]
        try:
            port = heartbeat(dep["id"], dep["identity"])["checks"]["catalog_port"]
        except Rejected as exc:
            raise ValueError("部署不可用") from exc
        for key, body in zip(keys, payloads):
            if key in pending and not plain_request(body, snapshot["runtime_run_id"], key, port):
                raise ValueError("待消费请求与冻结输入不符")
    return sorted(pending), [k for k, s in zip(keys, completed) if s is not None]


def _inventory(endpoint, snapshot, *, admission=False):
    if not endpoint:
        return None, ["queue_unconfigured"]
    namespace = snapshot["entry"] + ":" + snapshot["runtime_run_id"]
    try:
        with Redis(
            **endpoint, decode_responses=True, socket_connect_timeout=2, socket_timeout=2
        ) as client:
            server = client.info("server")["run_id"]
            if not all(
                redis_key(server, endpoint.get("db", 0), kind, namespace)
                in snapshot["resource_keys"]
                for kind in ("queue", "outbox")
            ):
                return None, ["queue_binding_mismatch"]
            queue = RedisLeaseQueue(namespace, redis_client=client)
            box = RedisEventOutboxStore(namespace, redis_client=client)
            recovery = snapshot["release"]["framework_version"] in (RECOVERY_VERSION, *REMOTE_VERSIONS)
            if recovery or snapshot.get("spider_kind") in ("TaskSpider", "BatchSpider"):
                from strider.diagnostics import event_inventory, queue_inventory

                stats = queue_inventory(queue)
                outbox = event_inventory(box)
                if admission:
                    stats["pending_keys"], stats["completed_keys"] = _queue_keys(client, queue, snapshot)
            else:
                stats = asdict(queue.stats())
                stats["staged"] = client.hlen(queue.key_staged)
                outbox = box.stats()
    except (QueueConnectionError, RedisError, ValueError, KeyError):
        return None, ["queue_unavailable"]
    pending = [
        f"queue.{k}"
        for k in ("ready", "processing", "delayed", "dead", "uncertain", "staged")
        if stats[k]
    ]
    pending.extend(f"queue.{key}" for key in ("pending_acks", "failure_receipts") if stats.get(key))
    pending.extend(f"outbox.{k}" for k in ("pending", "leased", "dead") if outbox[k])
    return {"queue": stats, "outbox": outbox, "task_dispatch": "NOT_APPLICABLE"}, pending


def settlement(route, snapshot, *, tasks_only=False, admission=False):
    """仅对预检通过的单实例样本观察结算；无业务连接仍可单独核实退出。"""
    config = route.get("catalog") or {}
    kind = snapshot.get("spider_kind", "Spider")
    if snapshot["project_id"] != "catalog" or BATCH_ENTRIES.get(snapshot["entry"]) != kind:
        return {"inventory": None, "check": None, "gaps": ["unsupported_settlement"]}
    if kind == "AirSpider":
        # 退出后内存队列已不存在。只采信同代回执中的末次统计，不借用 Redis 或补零。
        inventory, gaps = None, []
    else:
        inventory, gaps = _inventory(config.get("redis"), snapshot, admission=admission)
    check = None
    if config.get("mysql"):
        engine = sa.create_engine(
            sa.URL.create("mysql+pymysql", **config["mysql"]),
            hide_parameters=True,
            connect_args={
                "init_command": "SET SESSION TRANSACTION READ ONLY",
                "connect_timeout": 2,
                "read_timeout": 3,
            },
        )
        try:
            check = catalog_observation(engine, snapshot, tasks_only=tasks_only)
            if kind in ("TaskSpider", "BatchSpider") and inventory is not None:
                inventory["task_dispatch"] = (check.get("tasks") or {}).get("dispatch", {}).get("counts")
        finally:
            engine.dispose()
    return {"inventory": inventory, "check": check, "gaps": gaps}

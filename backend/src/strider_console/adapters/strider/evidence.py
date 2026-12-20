"""控制层可信视图与运行结算的只读观察。连接配置不进入观察结果。"""

import os

import sqlalchemy as sa
from redis import Redis, RedisError
from strider import RedisEventOutboxStore
from strider.control import AdminRunView
from strider_console.diagnostics_compat import event_inventory, queue_inventory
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
from strider_console.services import artifact_verifier, checkpoints, logs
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
        key: view.get(key)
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
    # 1.0.0a2 AdminRunView omits compatibility fields retained by Console's
    # RunRecord shim. Read them from the record when the view has no value.
    for key in ("exit_proof", "exit_code", "finished_at", "termination_unverified", "launch_pending"):
        if observation.get(key) is None and hasattr(record, key):
            observation[key] = getattr(record, key)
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


def _observe_script_artifacts(
    route: dict,
    snapshot: dict,
    *,
    owner_epoch: int | None,
    exit_code: int | None,
    control_status: str | None,
    time_budget_sec: float | None,
    node_proxies: dict | None,
    artifact_root: str | None,
) -> dict:
    # 进程非正常退出或未成功时不把缺文件误报为核验缺口，交由 delivery.py 直接按进程失败裁决。
    if control_status in ("failed", "stopped") or (exit_code is not None and exit_code != 0):
        return {
            "inventory": None,
            "check": {"tasks": None, "inputs": {}, "artifacts": None, "failures": [], "gaps": []},
            "gaps": [],
        }
    contract = snapshot.get("artifact_contract")
    try:
        expected_specs = artifact_verifier.validate_frozen_artifact_contract(contract)
    except ValueError:
        return {"inventory": None, "check": None, "gaps": ["invalid_artifact_contract"]}

    if type(owner_epoch) is not int or owner_epoch < 1:
        return {"inventory": None, "check": None, "gaps": ["artifact_verifier_unavailable"]}

    dep = snapshot.get("deployment") or {}
    backend = dep.get("backend", "docker" if dep.get("node") else "local")
    control_run_id = snapshot["control_run_id"]
    try:
        budget = remaining_io_timeout(
            float(time_budget_sec) if time_budget_sec is not None else 8.0
        )
    except IoDeadlineExceeded:
        return {"inventory": None, "check": None, "gaps": ["artifact_verifier_unavailable"]}

    if backend == "docker":
        node_info = dep.get("node") or {}
        node_id = node_info.get("id")
        proxies = (
            node_proxies
            if node_proxies is not None
            else (
                route.get("node_proxies")
                if isinstance(route.get("node_proxies"), dict)
                else logs.parse_node_proxies(os.environ.get("CONSOLE_NODE_LOG_PROXIES"))
            )
        )
        proxy_cfg = proxies.get(node_id) if isinstance(proxies, dict) and node_id else None
        if not proxy_cfg:
            return {"inventory": None, "check": None, "gaps": ["artifact_verifier_unavailable"]}
        report = logs.verify_proxy_artifacts(
            proxy_cfg,
            control_run_id,
            owner_epoch,
            contract,
            timeout=budget,
        )
        if report is None:
            return {"inventory": None, "check": None, "gaps": ["artifact_verifier_unavailable"]}
    else:
        art_root = (
            artifact_root
            or route.get("artifact_root")
            or os.environ.get("CONSOLE_ARTIFACT_ROOT")
        )
        if not art_root:
            return {"inventory": None, "check": None, "gaps": ["artifact_root_unconfigured"]}
        try:
            run_dir = artifact_verifier.artifact_run_directory(art_root, control_run_id, owner_epoch)
        except ValueError:
            return {"inventory": None, "check": None, "gaps": ["invalid_artifact_contract"]}
        report = artifact_verifier.verify_run_artifacts(
            run_dir, contract, time_budget_sec=budget
        )

    # 防御性校验：除根目录整体不可达 gap 外，必须覆盖全部声明产物 ID
    expected_ids = {s["id"] for s in expected_specs}
    reported_items = report.get("artifacts") if isinstance(report.get("artifacts"), list) else []
    reported_ids = {
        item.get("id")
        for item in reported_items
        if isinstance(item, dict) and isinstance(item.get("id"), str)
    }
    gaps = [g for g in (report.get("gaps") or []) if isinstance(g, str)]
    failures = [f for f in (report.get("failures") or []) if isinstance(f, str)]
    if not gaps and reported_ids != expected_ids:
        gaps.append("artifact_verifier_unavailable")

    return {
        "inventory": None,
        "check": {
            "tasks": None,
            "inputs": {},
            "artifacts": reported_items,
            "failures": sorted(set(failures)),
            "gaps": sorted(set(gaps)),
        },
        "gaps": [],
    }


def _observe_script_checkpoint(
    route: dict,
    snapshot: dict,
    *,
    owner_epoch: int | None,
    time_budget_sec: float | None,
    node_proxies: dict | None,
    artifact_root: str | None,
    checkpoint_root: str | None = None,
) -> dict | None:
    """在脚本进入 VERIFIED 终态后只读采集并核验其写出的 file_cursor 检查点。"""
    caps = snapshot.get("capabilities") or {}
    if snapshot.get("spider_kind") != "PythonScript" or caps.get("checkpoint_mode") != "file_cursor":
        return None
    if type(owner_epoch) is not int or owner_epoch < 1:
        return {"state": "UNAVAILABLE", "error_code": "checkpoint_reader_unavailable"}
    max_bytes = int(caps.get("checkpoint_max_bytes") or 65536)
    dep = snapshot.get("deployment") or {}
    backend = dep.get("backend", "docker" if dep.get("node") else "local")
    control_run_id = snapshot["control_run_id"]
    try:
        budget = remaining_io_timeout(
            float(time_budget_sec) if time_budget_sec is not None else 4.0
        )
    except IoDeadlineExceeded:
        return {"state": "UNAVAILABLE", "error_code": "checkpoint_reader_unavailable"}

    if backend == "docker":
        node_info = dep.get("node") or {}
        node_id = node_info.get("id")
        proxies = (
            node_proxies
            if node_proxies is not None
            else (
                route.get("node_proxies")
                if isinstance(route.get("node_proxies"), dict)
                else logs.parse_node_proxies(os.environ.get("CONSOLE_NODE_LOG_PROXIES"))
            )
        )
        proxy_cfg = proxies.get(node_id) if isinstance(proxies, dict) and node_id else None
        if not proxy_cfg:
            return {"state": "UNAVAILABLE", "error_code": "checkpoint_reader_unavailable"}
        report = logs.read_proxy_checkpoint(
            proxy_cfg,
            control_run_id,
            owner_epoch,
            max_bytes=max_bytes,
            timeout=budget,
        )
        if report is None:
            return {"state": "UNAVAILABLE", "error_code": "checkpoint_reader_unavailable"}
        return report

    art_root = (
        artifact_root
        or route.get("artifact_root")
        or os.environ.get("CONSOLE_ARTIFACT_ROOT")
    )
    cp_root = checkpoints.resolve_checkpoint_root(
        checkpoint_root or route.get("checkpoint_root"),
        artifact_root=art_root,
    )
    if cp_root is None:
        return {"state": "UNAVAILABLE", "error_code": "checkpoint_root_unconfigured"}
    try:
        run_dir = checkpoints.checkpoint_run_directory(cp_root, control_run_id, owner_epoch)
    except ValueError:
        return {"state": "INVALID", "error_code": "checkpoint_unsafe_path"}
    return checkpoints.read_and_validate_checkpoint(run_dir, max_bytes=max_bytes)


def settlement(
    route,
    snapshot,
    *,
    tasks_only=False,
    admission=False,
    watermarks=None,
    batch_limit: int | None = None,
    time_budget_sec: float | None = None,
    owner_epoch: int | None = None,
    exit_code: int | None = None,
    control_status: str | None = None,
    node_proxies: dict | None = None,
    artifact_root: str | None = None,
    checkpoint_root: str | None = None,
):
    """按冻结部署只读观察队列、事件与业务存储结算；后台非准入路径默认启用每轮有界增量扫描。"""
    config = route.get("business") or {}
    adapter = verify_snapshot_settlement(snapshot)
    if adapter is None:
        return {"inventory": None, "check": None, "gaps": ["unsupported_settlement"]}
    if not adapter.requires_redis and not adapter.requires_mysql:
        cp_report = None
        if not admission:
            cp_report = _observe_script_checkpoint(
                route,
                snapshot,
                owner_epoch=owner_epoch,
                time_budget_sec=time_budget_sec,
                node_proxies=node_proxies,
                artifact_root=artifact_root,
                checkpoint_root=checkpoint_root,
            )
        if adapter.requires_artifact_check and not admission:
            res = _observe_script_artifacts(
                route,
                snapshot,
                owner_epoch=owner_epoch,
                exit_code=exit_code,
                control_status=control_status,
                time_budget_sec=time_budget_sec,
                node_proxies=node_proxies,
                artifact_root=artifact_root,
            )
            if cp_report is not None:
                res["checkpoint"] = cp_report
            return res
        out: dict = {
            "inventory": None,
            "check": {"tasks": None, "inputs": {}, "failures": [], "gaps": []},
            "gaps": [],
        }
        if cp_report is not None:
            out["checkpoint"] = cp_report
        return out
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

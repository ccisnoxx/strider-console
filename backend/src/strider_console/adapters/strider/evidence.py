"""控制层可信视图与运行结算的只读观察。连接配置不进入观察结果。"""

import os
import re
from dataclasses import asdict

import sqlalchemy as sa
from redis import Redis, RedisError
from strider import RedisEventOutboxStore, control
from strider.control import AdminRunView
from strider.queue import QueueConnectionError, RedisLeaseQueue

from strider_console.adapters.strider.commits import (
    default_evidence_batch_limit,
    default_evidence_time_budget_sec,
)
from strider_console.adapters.strider.redis_identity import (
    REDIS_IDENTITY_KEY,
    RedisIdentityInvalid,
    RedisIdentityMissing,
    matches_redis_binding,
    read_redis_identity,
)
from strider_console.io_deadline import IoDeadlineExceeded, remaining_io_timeout
from strider_console.services import artifact_verifier, checkpoints, logs
from strider_console.services.delivery import DELIVERY, storage_observation
from strider_console.services.settlement import (
    same_redis_process,
    uses_native_spider_inventory,
    uses_native_task_inventory,
    verify_snapshot_settlement,
)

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
    seal = raw.get("cooperation_seal")
    if isinstance(seal, str) and re.fullmatch(r"[0-9a-f]{40}", seal):
        result["cooperation_seal"] = seal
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


def _same_execution(record, view):
    # AdminRunView 会规范化部分字段。不能让 True 与代次 1、PID 1 相等。
    for field in (
        *IDENTITY, "run_id", "owner_epoch", "execution_backend", "owner_lease_expires_at",
        "activation_stage", "launch_pending", "termination_unverified",
    ):
        value = getattr(record, field)
        if field not in view or type(view[field]) is not type(value) or view[field] != value:
            return False
    return view.get("status") == record.status.value and type(record.owner_epoch) is int


def _exit_observation(record, view, observation):
    """用 a3 原生模型核对执行对象，再与独立的管理视图逐项对照。"""
    raw = observation["exit_proof"]
    observation["exit_proof"] = None
    if not _same_execution(record, view):
        observation["exit_issue"] = "exit_identity_mismatch"
        return
    if raw is None and record.exit_proof is None:
        return
    if not isinstance(raw, dict) or raw.get("run_id") != record.run_id:
        observation["exit_issue"] = "exit_identity_mismatch"
        return
    epoch = raw.get("owner_epoch")
    if type(epoch) is int and 0 < epoch < record.owner_epoch:
        observation["stale_exit_epoch"] = epoch
        return
    backend = record.execution_backend
    model = control.DockerExitProof if backend == "docker" else control.LocalExitProof
    try:
        proof = model(**raw)
    except (TypeError, ValueError):
        observation["exit_issue"] = "invalid_exit_proof"
        return
    if (
        proof != record.exit_proof or not proof.matches(record)
        or record.termination_unverified
        or (record.status.is_terminal and record.owner_lease_expires_at is not None)
    ):
        observation["exit_issue"] = "exit_identity_mismatch"
        return
    if (
        type(record.exit_code) is not int or type(observation["exit_code"]) is not int
        or observation["exit_code"] != proof.exit_code
        or (record.status == control.RunStatus.SUCCEEDED and proof.exit_code != 0)
    ):
        observation["exit_issue"] = "control_exit_mismatch"
        return
    observation["exit_proof"] = asdict(proof)
    # record_exit_proof 可以早于 release_owner。此时可归档作对照，不能核销占用。
    if record.status.is_terminal:
        observation["exit_identity_verified"] = True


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
    observation["identity"] = {key: view[key] for key in IDENTITY if view.get(key) is not None}
    _exit_observation(record, view, observation)
    if record.execution_backend == "docker":
        if record.launch_pending:
            # 创建前落库的是计划名，只有实际容器 ID 才能用于对照退出证明。
            observation["planned_ref"] = observation["identity"].pop("execution_ref", None)
        elif (
            # a3 cancel_unsent 在 spawn 前原子撤回计划和租约。激活会写入
            # process_started_at 并推进到 activated，创建不明仍保留计划引用。
            not observation.get("exit_issue") and not observation.get("stale_exit_epoch")
            and record.status == control.RunStatus.STOPPED
            and view["activation_stage"] == "spawned"
            and view["owner_epoch"] > 0
            and view["supervisor_id"]
            and view["host_id"]
            and view["finished_at"] == record.finished_at and record.finished_at is not None
            and not view["termination_unverified"]
            and all(
                k in view and view[k] is None and getattr(record, k) is None
                for k in (
                    "owner_lease_expires_at",
                    "execution_ref",
                    "pid",
                    "process_birth_time",
                    "process_started_at",
                    "worker_heartbeat_at",
                    "terminal_receipt",
                    "exit_code",
                )
            )
            and record.exit_proof is None
        ):
            observation["creation_cancelled"] = True
    if getattr(record, "run_context", None):
        observation["seeds"] = {"cursor": record.seed_cursor, "complete": record.seed_complete}
    raw = view["terminal_receipt"]
    if raw is not None:
        # Redis 原生回执按 Run 存放，无内嵌 ID；文件回执若有 ID 必须一致。
        epoch = raw.get("owner_epoch") if isinstance(raw, dict) else None
        if (
            not isinstance(raw, dict)
            or raw.get("run_id", record.run_id) != record.run_id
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


def _group_inventory(queue, box, snapshot, ident, db, expected_seal, *, aborted_group, group_records=None):
    from strider.diagnostics import RedisSource, queue_inventory_guard
    from strider_console.adapters.strider.dispatch import frozen_cooperation

    if not aborted_group and not expected_seal:
        return None
    source = RedisSource(queue.queue_id, db, ident.process_run_id)
    client = queue.get_shared_redis_client()
    with client.pipeline() as guard:
        guard.watch(REDIS_IDENTITY_KEY, box.key_ready, box.key_leased, box.key_dead,
                    box.key_succeeded, box.key_data, box.key_meta)
        if group_records is None or aborted_group:
            with queue_inventory_guard(queue):
                result = _group_counts(queue, box, snapshot, source, expected_seal, aborted_group=aborted_group)
        else:
            group = control.RedisCooperation(
                client, snapshot["entry"], frozen_cooperation(snapshot), snapshot["parameters"]
            )
            with group.settlement_view(group_records, expected_cooperation_seal=expected_seal) as decision:
                if (decision is None or decision.cooperation_seal != expected_seal or not decision.dataset
                        or decision.inventory is None
                        or decision.inventory.counts["cooperative_acks"] != decision.succeeded):
                    return None
                result = _group_counts(queue, box, snapshot, source, expected_seal,
                                       aborted_group=False, verified=decision.inventory)
        guard.multi()
        guard.info("server")
        info, = guard.execute()
        return result if info["run_id"] == ident.process_run_id else None


def _group_counts(queue, box, snapshot, source, expected_seal, *, aborted_group, verified=None):
    # ACK 与普通墓碑独立。只接受框架同次核实过的全组读数，不用第二次 SCARD 补值。
    from strider.diagnostics import event_inventory as native_events
    from strider.diagnostics import queue_inventory as native_queue

    inventory = verified if verified is not None else native_queue(queue, expected_cooperation_seal=expected_seal)
    stats = dict(inventory.counts if verified is not None else inventory)
    scope = inventory.scope
    if scope.namespace != queue.queue_id or scope.sources != (source,):
        return None
    if aborted_group:
        # 仅用于人工核销的在途检查，不产生组成功事实。
        stats.pop("cooperative_acks", None)
    elif (
        "cooperative_acks" in inventory.missing or "cooperative_acks" not in stats
        or scope.runtime_run_id != snapshot["runtime_run_id"]
        or not scope.index_generation or scope.cooperation_seal != expected_seal
    ):
        return None
    # 该队列及事件共享按运行隔离的命名空间。保留整个命名空间内尚未排空的事实。
    outbox = native_events(box)
    if outbox.scope.sources != scope.sources:
        return None
    return stats, dict(outbox)


def _check_prepared_group(client, snapshot, plan, source):
    if (plan.runtime_run_id != snapshot["runtime_run_id"] or plan.seeder_id != snapshot["control_run_id"]
            or plan.to_dict() != snapshot["cooperation"]):
        raise ValueError("协作准备身份不匹配")
    group = control.RedisCooperation(client, snapshot["entry"], plan, snapshot["parameters"])
    group.verify_prepared(source=source)


def _native_inventory(queue, box, ident, db, *, preparing_group=False):
    from strider.diagnostics import RedisSource, event_inventory, queue_inventory

    stats = queue_inventory(queue)
    # 运行独占整个命名空间。全新协作组可能已 prepare，此时只核空闲，不据此确认组 ACK。
    events = event_inventory(box)
    sources = (RedisSource(queue.queue_id, db, ident.process_run_id),)
    if (
        stats.scope.sources != sources or events.scope.sources != sources
        or stats.scope.runtime_run_id is not None or events.scope.runtime_run_id is not None
        or stats.missing.get("cooperative_acks") != (
            "ack_evidence_incomplete" if preparing_group else "F02_unavailable"
        )
    ):
        raise ValueError("运行库存来源不匹配")
    for field in ("ready", "processing", "delayed", "completed", "dead", "uncertain",
                  "staged", "pending_acks", "pending_root_acks", "failure_receipts", "prior_failures"):
        stats.require(field)
    for field in ("pending", "leased", "succeeded", "dead"):
        events.require(field)
    return dict(stats), dict(events)


def _inventory(endpoint, snapshot, *, admission=False, expected_cooperation_seal=None, aborted_group=False,
               prepared_plan=None, group_records=None):
    if not endpoint:
        return None, ["queue_unconfigured"]
    namespace = snapshot["entry"] + ":" + snapshot["runtime_run_id"]
    ordinary = uses_native_spider_inventory(snapshot)
    task = uses_native_task_inventory(snapshot)
    native = ordinary or task or (admission and (snapshot.get("settlement") or {}).get("version") == "2")
    before_claim = False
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
            if "cooperation" in snapshot and not admission:
                group = _group_inventory(
                    queue, box, snapshot, ident, db, expected_cooperation_seal, aborted_group=aborted_group,
                    group_records=group_records,
                )
                if group is None:
                    return None, ["cooperative_acks_unavailable"]
                stats, outbox = group
                if read_redis_identity(client) != ident:
                    return None, ["queue_binding_mismatch"]
            elif native:
                if prepared_plan is not None:
                    _check_prepared_group(client, snapshot, prepared_plan, ident.process_run_id)
                stats, outbox = _native_inventory(queue, box, ident, db, preparing_group=prepared_plan is not None)
                # 首次领取才创建基线。此处只记录没看见领取痕迹，结算仍默认缺证。
                if "tombstone_evictions" not in stats:
                    before_claim = not any(stats.values()) and not client.exists(
                        queue.key_fence, queue.key_tombstone_evictions, queue.key_eviction_baseline
                    )
            else:
                from strider_console.diagnostics_compat import event_inventory, queue_inventory

                stats = queue_inventory(queue)
                outbox = event_inventory(box)
                raw = client.get(queue.key_tombstone_evictions)
                if raw is not None and not (isinstance(raw, str) and raw.isdecimal()):
                    return None, ["queue_unavailable"]
                stats["tombstone_evictions"] = int(raw) if raw is not None else 0
            if native and read_redis_identity(client) != ident:
                return None, ["queue_binding_mismatch"]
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
    if not admission and (ordinary or (task and not before_claim)) and "tombstone_evictions" not in stats:
        pending.append("queue_evidence_lost")
    if native and stats["prior_failures"]:
        pending.append("queue.prior_failures")
    if stats.get("pending_root_acks"):
        pending.append("queue.pending_root_acks")
    pending.extend(f"outbox.{k}" for k in ("pending", "leased", "dead") if outbox[k])
    frozen_proc = (snapshot.get("deployment", {}).get("redis_identity") or {}).get("process_run_id")
    identity = {
        "dataset_id": ident.dataset_id,
        "generation": ident.generation,
        "process_run_id": ident.process_run_id,
        "restarted": bool(frozen_proc and ident.process_run_id != frozen_proc),
    }
    # 新任务既可能投请求也可能直接提交 Item，发送前就得能核验无领取的情况。
    if task and admission and (not before_claim or not same_redis_process(snapshot, identity)):
        pending.append("queue_unverified")
    return {
        "queue": stats,
        **({"before_first_claim": True} if before_claim else {}),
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
    send_stack=None,
    seed_prefix=None,
    seed_intent=None,
    prepared_plan=None,
    expected_cooperation_seal=None,
    group_records=None,
    aborted_group=False,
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
    if admission and adapter.version == "2":
        from strider_console.adapters.strider.admission import read_admission

        return read_admission(config, snapshot, adapter, batch_limit=batch_limit,
                              time_budget_sec=time_budget_sec, seed_prefix=seed_prefix,
                              seed_intent=seed_intent, prepared_plan=prepared_plan, send_stack=send_stack)
    kind = snapshot.get("spider_kind", "Spider")
    if not adapter.requires_redis:
        # 退出后内存队列已不存在。只采信同代回执中的末次统计，不借用 Redis 或补零。
        inventory, gaps = None, []
    else:
        inventory, gaps = _inventory(
            config.get("redis"), snapshot, admission=admission,
            expected_cooperation_seal=expected_cooperation_seal, aborted_group=aborted_group,
            group_records=group_records,
        )
    check = None
    if config.get("mysql"):
        try:
            connect_timeout = remaining_io_timeout(2.0)
            read_timeout = remaining_io_timeout(3.0)
        except IoDeadlineExceeded:
            if admission:
                raise
            return {"inventory": inventory, "check": None, "gaps": gaps}
        engine = sa.create_engine(
            sa.URL.create("mysql+pymysql", **config["mysql"]),
            hide_parameters=True,
            isolation_level="REPEATABLE READ",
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

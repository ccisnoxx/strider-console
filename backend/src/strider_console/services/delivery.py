"""运行交付与提交证据核算：按不可变运行快照只读核对框架证据，不推进执行状态或释放资源。"""

import json
from dataclasses import dataclass, field

import sqlalchemy as sa

from strider_console.services.commits import summarize
from strider_console.services.run_directives import expected_directive_kind
from strider_console.services.settlement import (
    same_redis_process,
    allows_empty_spider,
    uses_native_task_inventory,
    valid_acceptance_rules,
    verify_snapshot_settlement,
)
from strider_console.services.snapshots import request_digest
from strider_console.services.task_facts import dispatch_gap, valid_outcome

DELIVERY = {
    "complete",
    "partial_failure",
    "failed",
    "uncertain",
    "incomplete",
    "unknown",
    "not_applicable",
}


@dataclass
class _Risks:
    failures: set[str] = field(default_factory=set)
    gaps: set[str] = field(default_factory=set)

    def verdict(self, worker):
        if worker.exit_status == "NOT_STARTED":
            return "UNKNOWN" if getattr(worker, "recovery", None) else "NOT_APPLICABLE"
        if worker.evidence_status == "PENDING" or (
            worker.control_status in (None, "queued", "running", "stopping")
            and worker.exit_status == "PENDING"
        ):
            return "PENDING"
        if self.failures:
            return "FAILED"
        if self.gaps:
            return "UNKNOWN"
        return "PASSED"


def _matches_mysql_binding(snapshot, server, database):
    from strider_console.services.resources import matches_mysql_binding

    return matches_mysql_binding(snapshot.get("resource_keys"), server, database)


def _read_storage(
    storage,
    snapshot,
    risks,
    inputs,
    *,
    tasks_only,
    watermarks=None,
    batch_limit: int | None = None,
    time_budget_sec: float | None = None,
    max_receipt_rows: int | None = None,
):
    """一次一致性只读；未知的库、查不到表和已确认的空集是不同的结果。"""
    rules = snapshot.get("acceptance_rules")
    if not valid_acceptance_rules(rules, snapshot["deployment"].get("sink_targets") or {}):
        risks.gaps.add("unsupported_rule")
        return
    tasks = None
    try:
        with storage.connect() as conn:
            database, server = conn.exec_driver_sql("SELECT DATABASE(), @@server_uuid").one()
            if not _matches_mysql_binding(snapshot, server, database):
                risks.gaps.add("storage_binding_mismatch")
                return
            if snapshot.get("spider_kind") == "TaskSpider":
                from strider_console.adapters.strider.tasks import read_tasks

                tasks = read_tasks(conn, snapshot, server, database)
            elif snapshot.get("spider_kind") == "BatchSpider":
                from strider_console.adapters.strider.batches import read_batch

                tasks = read_batch(conn, snapshot, server, database)
            if tasks_only:
                return tasks
            if "sink_targets" in snapshot["deployment"]:
                from strider_console.adapters.strider.commits import read_inputs

                inputs.update(
                    read_inputs(
                        conn,
                        snapshot,
                        server,
                        database,
                        watermarks=watermarks,
                        batch_limit=batch_limit,
                        time_budget_sec=time_budget_sec,
                        max_receipt_rows=max_receipt_rows,
                        final_settlement=True,
                    )
                )
                # 来源歧义与 Redis 是否重启无关。重启后的额外数量下限仍由连续性检查负责。
                if uses_native_task_inventory(snapshot) and tasks and not tasks.get("missing"):
                    from strider_console.adapters.strider.tasks import queue_receipt_counts

                    if not queue_receipt_counts(conn, snapshot, tasks, inputs):
                        risks.gaps.add("queue_evidence_lost")
    except sa.exc.SQLAlchemyError:
        risks.gaps.add("storage_unavailable")
        return

    if snapshot.get("spider_kind") == "BatchSpider" and (tasks or {}).get("origin") == "not_due":
        risks.gaps.update(_batch_output_gaps(snapshot, inputs))
    return tasks


def _batch_output_gaps(snapshot, inputs):
    """未到期需要每个目标都查实为空。即使预算耗尽，已有写入也要放行归档推进水位。"""
    gaps = set()
    for sink in snapshot["deployment"].get("sink_targets", {}):
        data = inputs.get(sink)
        if not isinstance(data, dict):
            gaps.add("storage_unavailable")
            continue
        seal = data.get("seal") or {}
        receipts, rows = data.get("receipts"), data.get("commits")
        if receipts or rows or seal.get("source_count"):
            gaps.add("batch.output_conflict")
        if seal.get("budget_exhausted") or seal.get("has_more") or seal.get("receipts_pending"):
            gaps.add("evidence_scan_incomplete")
        elif data.get("error"):
            gaps.add("storage_unavailable" if data["error"] == "unavailable" else f"batch.{data['error']}")
        elif receipts is None or rows is None:
            gaps.add("batch.output_unverified")
    return gaps


def _runtime(worker, receipt, risks):
    """只采信本控制 ID 与当前 Owner 代次；不从退出码或外层状态构造 RunResult。"""
    if not isinstance(receipt, dict) or not isinstance(receipt.get("run_result"), dict):
        risks.gaps.add("missing_run_result")
        return None
    if (
        receipt.get("run_id") != worker.control_run_id
        or type(receipt.get("owner_epoch")) is not int
        or receipt["owner_epoch"] <= 0
        or receipt["owner_epoch"] != worker.owner_epoch
    ):
        risks.gaps.add("receipt_identity_mismatch")
        return None
    if (
        (
            worker.control_status in ("succeeded", "failed", "stopped")
            and receipt.get("status") != worker.control_status
        )
        or type(receipt.get("exit_code")) is not int
        or (worker.exit_code is not None and receipt["exit_code"] != worker.exit_code)
    ):
        risks.gaps.add("receipt_conflict")

    raw = receipt["run_result"]
    execution_status = raw.get("execution_status")
    delivery_status = raw.get("delivery_status")
    if execution_status not in ("succeeded", "failed", "stopped"):
        risks.gaps.add("missing_execution_status")
        execution_status = None
    elif execution_status != "succeeded":
        risks.failures.add(f"execution.{execution_status}")
    if not isinstance(delivery_status, str) or delivery_status not in DELIVERY:
        risks.gaps.add("missing_delivery_status")
        delivery_status = "unknown"
    if delivery_status in ("unknown", "uncertain"):
        risks.gaps.add(f"delivery.{delivery_status}")
    elif delivery_status != "complete":
        risks.failures.add(f"delivery.{delivery_status}")

    # RunResult.to_dict 在无缺口时省略 missing_evidence；统计读取失败时仍可能给出 0。
    missing = raw.get("missing_evidence", [])
    if not isinstance(missing, list) or not all(isinstance(k, str) for k in missing):
        risks.gaps.add("invalid_missing_evidence")
        missing = None
    else:
        risks.gaps.update(f"missing.{name}" for name in missing)
    result = {
        "execution_status": execution_status,
        "delivery_status": delivery_status,
        "missing_evidence": missing,
    }
    for name in (
        "succeeded",
        "dead",
        "uncertain",
        "pending_events",
        "failed_events",
        "source_failed",
        "source_succeeded",
    ):
        value = raw.get(name)
        # 普通 Spider 不提供任务源计数；有明确失败时仍需显示。
        if name.startswith("source_") and name not in raw:
            continue
        if type(value) is not int or value < 0:
            risks.gaps.add(f"missing.{name}")
            value = None
        elif (
            value == 0
            and missing
            and (
                (name in ("dead", "uncertain") and "queue_stats" in missing)
                or (name in ("pending_events", "failed_events") and "event_outbox_stats" in missing)
                or (name.startswith("source_") and "source_settlement" in missing)
            )
        ):
            value = None
        elif value and name == "uncertain":
            risks.gaps.add(name)
        elif value and name not in ("succeeded", "source_succeeded"):
            risks.failures.add(name)
        result[name] = value
    shutdown = raw.get("shutdown_incomplete")
    if type(shutdown) is not bool:
        risks.gaps.add("missing.shutdown_incomplete")
        shutdown = None
    elif shutdown:
        risks.failures.add("shutdown_incomplete")
    result["shutdown_incomplete"] = shutdown
    return result


def _group_delivery(members: _Risks):
    """只投影成员交付事实，独立于平台的插入量门槛和资源释放。"""
    if members.failures & {"failed_events", "dead", "source_failed", "delivery.failed"}:
        return "failed"
    if "delivery.partial_failure" in members.failures:
        return "partial_failure"
    if members.failures:
        return "incomplete"
    if members.gaps & {"uncertain", "delivery.uncertain"}:
        return "uncertain"
    return "unknown" if members.gaps else "complete"


def aborted_group(members):
    """全组已退出但没有成功结算；保留每一项已知失败和证据缺口。"""
    risks = _Risks(gaps={"cooperation_aborted"})
    for worker, receipt in members:
        if worker.exit_status == "NOT_STARTED":
            risks.gaps.add("member_not_started")
            continue
        if worker.control_status in ("failed", "stopped"):
            risks.failures.add(f"control.{worker.control_status}")
        if worker.exit_code:
            risks.failures.add("nonzero_exit")
        _runtime(worker, receipt, risks)
    return {
        "acceptance_status": "FAILED" if risks.failures else "UNKNOWN",
        "settled": False,
        "risks": sorted(risks.failures | risks.gaps),
    }


def storage_observation(
    storage,
    snapshot,
    *,
    tasks_only=False,
    watermarks=None,
    batch_limit: int | None = None,
    time_budget_sec: float | None = None,
    max_receipt_rows: int | None = None,
):
    """在平台写事务外读取业务存储证据；只将核对结果带入归档事务。"""
    risks = _Risks()
    inputs = {}
    tasks = _read_storage(
        storage,
        snapshot,
        risks,
        inputs,
        tasks_only=tasks_only,
        watermarks=watermarks,
        batch_limit=batch_limit,
        time_budget_sec=time_budget_sec,
        max_receipt_rows=max_receipt_rows,
    )
    return {
        "tasks": tasks,
        "inputs": inputs,
        "failures": sorted(risks.failures),
        "gaps": sorted(risks.gaps),
    }


def spider_activity(inventory, check):
    """归档明确见过的活动。没有观察到活动仍需另行证明零执行。"""
    if inventory and (not inventory.get("before_first_claim") or any(inventory["outbox"].values())):
        return "observed"
    for data in ((check or {}).get("inputs") or {}).values():
        seal = data.get("seal") or {}
        if (
            data.get("commits") or data.get("receipts") or seal.get("source_count")
            or seal.get("receipt_count") or data.get("run_fence") or data.get("error") in (
                "unexpected_sink", "invalid_evidence", "receipt_mismatch", "receipt_budget_exceeded",
            )
        ):
            return "observed"
    return "not_observed"


def empty_spider_evidence(worker, snapshot, receipt, inventory, check):
    """只有受控普通 Spider 可用同代零执行回执佐证首次领取前的空库。"""
    if (
        not allows_empty_spider(snapshot)
        or expected_directive_kind(worker.control_run_id) != "sinks"
        or worker.control_run_id != snapshot.get("runtime_run_id")
        or worker.control_run_id != snapshot.get("control_run_id")
        or worker.control_status != "succeeded" or worker.exit_status != "VERIFIED"
        or worker.evidence_status != "CONFIRMED" or worker.exit_code != 0
        or not inventory or inventory.get("before_first_claim") is not True
        or not check or check.get("gaps") != [] or check.get("failures") != []
    ):
        return False

    if not same_redis_process(snapshot, inventory["identity"]) or any(inventory["outbox"].values()):
        return False

    risks = _Risks()
    result = _runtime(worker, receipt, risks)
    if not result or risks.gaps or risks.failures or result["succeeded"] or result.get("source_succeeded"):
        return False

    # 所有目标必须在本次只读快照中逐一查空。末页为空、收据未读完或只看到旧摘要均不足。
    inputs = check["inputs"]
    targets = snapshot["deployment"]["sink_targets"]
    if not targets or inputs.keys() != targets.keys() or _batch_output_gaps(snapshot, inputs):
        return False
    for data in inputs.values():
        seal = data.get("seal") or {}
        if (
            type(seal.get("source_count")) is not int or seal["source_count"] != 0
            or seal.get("has_more") is not False or data.get("after_commit_id") is not None
            or data.get("commits") != [] or data.get("receipts") != {} or data.get("run_fence") is not False
        ):
            return False
    return True


def delivery_summaries(conn, snapshot, check, *, persist, empty_spider=False):
    facts = (check or {}).get("tasks") or {}
    kind = snapshot.get("spider_kind")
    inputs = (check or {}).get("inputs", {})
    if (
        kind == "BatchSpider"
        and facts.get("origin") == "not_due"
        and "batch.output_conflict" not in (check or {}).get("gaps", ())
    ):
        return []
    if "sink_targets" not in snapshot["deployment"]:
        return []
    empty_source = empty_spider
    if kind in ("TaskSpider", "BatchSpider") and not facts.get("missing"):
        ledger = facts.get("settlement") or {}
        batch = kind == "BatchSpider"
        counts = ledger if batch else ledger.get("counts")
        empty_source = (
            not ledger.get("missing") and valid_outcome(counts, batch=batch) and counts["done"] == 0
            and not dispatch_gap(facts.get("dispatch")) and not _batch_output_gaps(snapshot, inputs)
        )
    return summarize(conn, snapshot, inputs, persist=persist, empty_source=empty_source)


def _dispatch_gaps(facts, risks):
    reason = dispatch_gap(facts.get("dispatch"))
    if reason:
        risks.gaps.add("task." + reason)
    return reason


def _source_count_gap(counts: dict, result: dict, *, missing_code: str) -> str | None:
    """对齐 Strider RunResult.to_dict() 契约：双零计数可能被省略，非零或单边缺失绝不放行。"""
    source_fields = ("source_succeeded", "source_failed")
    if counts["succeeded"] == 0 and counts["failed"] == 0:
        if result.get("succeeded") != 0:
            return "receipt_mismatch"
        if not any(key in result for key in source_fields):
            return None
    if any(result.get(k) is None for k in source_fields):
        return missing_code
    if (result["source_succeeded"], result["source_failed"]) != (
        counts["succeeded"],
        counts["failed"],
    ):
        return "receipt_mismatch"
    return None


def _monitor(facts, result, worker, risks, *, legacy):
    """库存是整张源表；本轮只数持久凭据，退出后还要对照同代 Runner。"""
    facts = facts or {"missing": "unavailable"}
    stock = facts.get("stock") or {}
    ledger = facts.get("settlement") or {}
    counts = ledger.get("counts")
    reason = facts.get("missing") or ledger.get("missing")
    stock_missing = facts.get("missing") or stock.get("missing")
    if not stock_missing and not valid_outcome(stock.get("counts"), stock=True, legacy=legacy):
        stock_missing = "invalid_outcome"
    if not reason and not valid_outcome(counts):
        reason = "invalid_outcome"
    verified = worker.exit_status == "VERIFIED"
    if verified:
        if stock_missing:
            risks.gaps.add("task.stock_missing")
        dispatch = _dispatch_gaps(facts, risks)
        if not reason:
            if (
                worker.evidence_status != "CONFIRMED"
                or not result
                or result["missing_evidence"] is None
                or "source_settlement" in result["missing_evidence"]
            ):
                reason = "runner_missing"
            else:
                reason = _source_count_gap(counts, result, missing_code="runner_missing")
        if reason:
            risks.gaps.add("task." + reason)
        reason = reason or dispatch or ("stock_missing" if stock_missing else None)
    confirmed = verified and not reason
    return {
        "stock": None if stock_missing else stock.get("counts"),
        "stock_missing": stock_missing,
        "settlement": counts if confirmed else None,
        "retained": None if confirmed else counts,
        "missing": reason,
        "confirmed": confirmed,
    }


def _batch_gap(facts, result, worker):
    if facts.get("missing"):
        return facts["missing"]
    if (
        worker.evidence_status != "CONFIRMED"
        or not result
        or result["missing_evidence"] is None
        or {"batch_settlement", "source_settlement"}.intersection(result["missing_evidence"])
    ):
        return "runner_missing"
    source_fields = ("source_succeeded", "source_failed")
    if facts.get("origin") == "not_due":
        if any(facts.get(k) is not None for k in ("batch_id", "batch_epoch", "closed_by", "settlement")):
            return "invalid_opening"
        if result["succeeded"] != 0 or any(key in result for key in source_fields):
            return "receipt_mismatch"
        return None
    if (
        facts.get("origin") not in ("new", "takeover")
        or not isinstance(facts.get("batch_id"), str) or not facts["batch_id"]
        or type(facts.get("batch_epoch")) is not int or facts["batch_epoch"] <= 0
    ):
        return "invalid_opening"
    counts = facts.get("settlement")
    if facts.get("closed_by") not in ("local", "peer"):
        return "closer_missing"
    if not valid_outcome(counts, batch=True):
        return "invalid_outcome"
    return _source_count_gap(counts, result, missing_code="receipt_mismatch")


def _task_queue_confirmed(snapshot, inventory, result):
    if not inventory or not result:
        return False
    # 可直接产生 Item 而无请求领取。墓碑过期后容量淘汰仍可能是 0，
    # 因此回执零请求还必须由同进程无领取痕迹证明。
    if inventory.get("before_first_claim") is True:
        return same_redis_process(snapshot, inventory["identity"]) and all(
            result.get(k) == 0 for k in ("succeeded", "dead", "uncertain")
        )
    queue = inventory.get("queue") or {}
    count = result.get("succeeded")
    completed, evicted = queue.get("completed"), queue.get("tombstone_evictions")
    return (
        all(type(n) is int and n >= 0 for n in (count, completed, evicted))
        and any(result.get(k) for k in ("succeeded", "dead", "uncertain"))
        and completed + evicted >= count
    )


def _no_execution(inventory, snapshot):
    queue = (inventory or {}).get("queue") or {}
    outbox = (inventory or {}).get("outbox") or {}
    counts = [queue.get("completed"), outbox.get("succeeded")]
    if uses_native_task_inventory(snapshot):
        if (inventory or {}).get("before_first_claim") is not True or "tombstone_evictions" in queue:
            return False
    else:
        counts.append(queue.get("tombstone_evictions"))
    return all(type(n) is int and n == 0 for n in counts)


def _batch_monitor(snapshot, check, result, worker, risks, inventory):
    """只展示一份同批同代结算；RunResult 是交叉核对，不是第二份产量。"""
    verified = worker.exit_status == "VERIFIED"
    facts = check.get("tasks") or ({"missing": "unavailable"} if verified else {})
    origin = facts.get("origin")
    counts = facts.get("settlement")
    reason = facts.get("missing")
    batch = snapshot["deployment"].get("batch") or {}
    if verified:
        dispatch = _dispatch_gaps(facts, risks)
        reason = _batch_gap(facts, result, worker)
        if not reason and origin == "not_due":
            gaps = _batch_output_gaps(snapshot, check.get("inputs") or {})
            if gaps:
                reason = "output_conflict" if "batch.output_conflict" in gaps else "output_unverified"
            elif (
                not isinstance(snapshot.get("parameters"), dict)
                or batch.get("not_due_parameters_digest") != request_digest(snapshot["parameters"])
            ):
                reason = "hooks_unverified"
            elif not _no_execution(inventory, snapshot) or risks.failures or risks.gaps:
                reason = "execution_unverified"
        if reason:
            risks.gaps.add("batch." + reason)
        reason = reason or dispatch
    return {
        "coordinator": batch.get("table"),
        "batch_name": batch.get("name"),
        "origin": origin,
        "batch_id": facts.get("batch_id"),
        "batch_epoch": facts.get("batch_epoch"),
        "closed_by": facts.get("closed_by"),
        "settlement": counts if verified and not reason else None,
        "retained": counts if not verified or reason else None,
        "missing": reason if verified or reason not in ("no_opening", "no_matching_close") else None,
        "confirmed": verified and not reason,
    }


def _check_queue_continuity(inventory, result, check, risks, *, group_succeeded=None):
    """协作结算每次核对唯一 ACK。普通队列在重启后额外核验持久化痕迹。"""
    inventory = inventory if isinstance(inventory, dict) else {}
    queue = inventory.get("queue")
    if not isinstance(queue, dict):
        queue = {}
    if group_succeeded is not None:
        observed = queue.get("cooperative_acks")
        if type(observed) is not int or observed != group_succeeded:
            risks.gaps.add("queue_evidence_lost")
            return
    else:
        identity = inventory.get("identity")
        if not isinstance(identity, dict) or not identity.get("restarted"):
            return
    expected = 0
    if isinstance(result, dict) and type(result.get("succeeded")) is int and result["succeeded"] > 0:
        expected = result["succeeded"]
    for data in ((check or {}).get("inputs") or {}).values():
        receipts = data.get("receipts") if isinstance(data, dict) else None
        if isinstance(receipts, dict) and receipts:
            count = data.get("queue_receipt_requests")
            if count is None:
                count = len({req_id for req_id, _ in receipts})
            expected = max(expected, count)
        elif isinstance(data, dict) and type(data.get("receipt_distinct_requests")) is int:
            expected = max(expected, data["receipt_distinct_requests"])
    if expected <= 0:
        return
    if group_succeeded is not None:
        if group_succeeded < expected:
            risks.gaps.add("queue_evidence_lost")
        return
    completed = queue.get("completed")
    evicted = queue.get("tombstone_evictions", 0)
    if type(completed) is not int or type(evicted) is not int or completed + evicted < expected:
        risks.gaps.add("queue_evidence_lost")


def _verify_script_receipt(worker, receipt, risks):
    """核验普通脚本的同代退出回执一致性；不要求 Strider 队列/交付 RunResult。"""
    if not isinstance(receipt, dict):
        risks.gaps.add("missing_receipt")
        return
    if (
        receipt.get("run_id") != worker.control_run_id
        or type(receipt.get("owner_epoch")) is not int
        or receipt["owner_epoch"] <= 0
        or receipt["owner_epoch"] != worker.owner_epoch
    ):
        risks.gaps.add("receipt_identity_mismatch")
        return
    if (
        (
            worker.control_status in ("succeeded", "failed", "stopped")
            and receipt.get("status") != worker.control_status
        )
        or type(receipt.get("exit_code")) is not int
        or (worker.exit_code is not None and receipt["exit_code"] != worker.exit_code)
    ):
        risks.gaps.add("receipt_conflict")


def _sanitize_artifact_verdicts(raw_items) -> list[dict] | None:
    if not isinstance(raw_items, list):
        return None
    allowed = (
        "id",
        "resolved_relative_path",
        "format",
        "status",
        "sha256",
        "size_bytes",
        "record_count",
        "min_records",
        "missing_fields_count",
        "error_code",
    )
    out = []
    for item in raw_items:
        if isinstance(item, dict) and isinstance(item.get("id"), str):
            out.append({k: item.get(k) for k in allowed})
    return out


def assess_observation(
    worker,
    snapshot,
    terminal_receipt,
    check,
    gaps=(),
    *,
    summaries,
    group_succeeded=None,
    peer_receipts=(),
    inventory=None,
):
    """同一套冻结规则用于实时检查和已核实实例的结算。"""
    risks = _Risks(gaps=set(gaps))
    adapter = verify_snapshot_settlement(snapshot)
    if adapter is None:
        risks.gaps.add("unsupported_settlement")
    elif not adapter.requires_run_result:
        artifact_verdicts = None
        if worker.exit_status != "NOT_STARTED":
            if worker.exit_status != "VERIFIED":
                risks.gaps.add("exit_unverified")
            if worker.exit_code is None:
                risks.gaps.add("missing_exit_code")
            elif worker.exit_code != 0:
                risks.failures.add("nonzero_exit")
            if worker.evidence_status != "CONFIRMED":
                risks.gaps.add("evidence_not_confirmed")
            if worker.control_status in ("failed", "stopped"):
                risks.failures.add(f"control.{worker.control_status}")
            elif worker.control_status != "succeeded":
                risks.gaps.add("control_not_finished")
            _verify_script_receipt(worker, terminal_receipt, risks)
            if check is not None:
                risks.failures.update(check["failures"])
                risks.gaps.update(check["gaps"])
                artifact_verdicts = _sanitize_artifact_verdicts(check.get("artifacts"))
            if adapter.requires_artifact_check and not risks.failures:
                if check is None:
                    risks.gaps.add("artifact_unobserved")
                elif not risks.gaps:
                    expected_ids = {
                        a["id"]
                        for a in (snapshot.get("artifact_contract") or {}).get("artifacts") or ()
                        if isinstance(a, dict) and isinstance(a.get("id"), str)
                    }
                    observed_ids = {a["id"] for a in (artifact_verdicts or ())}
                    if not expected_ids or observed_ids != expected_ids:
                        risks.gaps.add("artifact_unobserved")
                    else:
                        for item in artifact_verdicts or ():
                            if item.get("status") == "failed":
                                risks.failures.add(
                                    f"artifact.{item['id']}.{item.get('error_code') or 'failed'}"
                                )
                            elif item.get("status") != "passed":
                                risks.gaps.add(
                                    f"artifact.{item['id']}.{item.get('error_code') or 'unverified'}"
                                )
        verdict = risks.verdict(worker)
        if not adapter.requires_artifact_check:
            if verdict == "PASSED":
                verdict = "NOT_CONFIGURED"
            delivery_status = "not_applicable"
        else:
            if verdict == "PASSED":
                delivery_status = "complete"
            elif verdict == "FAILED":
                delivery_status = "failed"
            elif verdict == "NOT_APPLICABLE":
                delivery_status = "not_applicable"
            else:
                delivery_status = "unknown"
        unsettled = sorted(risks.gaps)
        return {
            "trigger_id": snapshot["trigger_id"],
            "deployment_id": snapshot["deployment"]["id"],
            "crawl_run_id": snapshot["crawl_run_id"],
            "runtime_run_id": snapshot["runtime_run_id"],
            "execution_id": worker.id,
            "control_run_id": worker.control_run_id,
            "owner_epoch": worker.owner_epoch,
            "control_status": worker.control_status,
            "exit_status": worker.exit_status,
            "exit_code": worker.exit_code,
            "evidence_status": worker.evidence_status,
            "run_result": None,
            "delivery_status": delivery_status,
            **(
                {"artifact_verdicts": artifact_verdicts}
                if artifact_verdicts is not None
                else {}
            ),
            "risks": sorted(risks.failures | risks.gaps),
            "acceptance_status": verdict,
        }, unsettled

    result = None
    if worker.exit_status != "NOT_STARTED":
        if worker.exit_status != "VERIFIED":
            risks.gaps.add("exit_unverified")
        if worker.exit_code is None:
            risks.gaps.add("missing_exit_code")
        elif worker.exit_code != 0:
            risks.failures.add("nonzero_exit")
        if worker.evidence_status != "CONFIRMED":
            risks.gaps.add("evidence_not_confirmed")
        if worker.control_status in ("failed", "stopped"):
            risks.failures.add(f"control.{worker.control_status}")
        elif worker.control_status != "succeeded":
            risks.gaps.add("control_not_finished")
        if group_succeeded is None:
            result = _runtime(worker, terminal_receipt, risks)
        else:
            # 唯一 ACK 只替代产量。任一消费者的交付缺口和失败仍参与整组裁决。
            members = _Risks()
            result = _runtime(worker, terminal_receipt, members)
            for peer, receipt in peer_receipts:
                _runtime(peer, receipt, members)
                if peer.exit_code is None:
                    risks.gaps.add("missing_exit_code")
                elif peer.exit_code != 0:
                    risks.failures.add("nonzero_exit")
            risks.gaps.update(members.gaps)
            risks.failures.update(members.failures)
            if result:
                result["succeeded"] = group_succeeded
                result["delivery_status"] = _group_delivery(members)
        if check is None:
            risks.gaps.add("storage_unobserved")
        else:
            risks.failures.update(check["failures"])
            risks.gaps.update(check["gaps"])
        for target in summaries:
            sink = target["sink_id"]
            if not target["coverage"]["complete"]:
                risks.gaps.add(f"sink.{sink}.coverage")
            gate = target["min_inserted"]
            if gate and gate["verdict"] == "UNKNOWN":
                risks.gaps.add(f"sink.{sink}.inserted_unknown")
            if gate and gate["verdict"] == "FAILED":
                risks.failures.add(f"sink.{sink}.min_inserted")
        if snapshot.get("spider_kind", "Spider") != "AirSpider":
            _check_queue_continuity(
                inventory, result, check, risks, group_succeeded=group_succeeded
            )

    if uses_native_task_inventory(snapshot) and worker.exit_status == "VERIFIED":
        if not _task_queue_confirmed(snapshot, inventory, result):
            risks.gaps.add("queue_evidence_lost")

    task = {}
    if snapshot.get("spider_kind") == "TaskSpider" and worker.exit_status != "NOT_STARTED":
        task["task_monitor"] = _monitor(
            (check or {}).get("tasks"), result, worker, risks, legacy=bool(adapter and adapter.version == "1"),
        )

    if snapshot.get("spider_kind") == "BatchSpider" and worker.exit_status != "NOT_STARTED":
        task["batch_monitor"] = _batch_monitor(
            snapshot, check or {}, result, worker, risks, inventory
        )

    for monitor in task.values():
        if summaries and (monitor.get("settlement") or {}).get("done") == 0:
            if not _no_execution(inventory, snapshot) or any(t["commit_count"] for t in summaries):
                risks.gaps.add("task.empty_run_conflict")

    verdict = risks.verdict(worker)
    if verdict == "PASSED" and task.get("batch_monitor", {}).get("origin") == "not_due":
        verdict = "NOT_APPLICABLE"

    # 执行失败不等于仍有写入在途。缺证据、死信、未排空则保留占用。
    unsettled = risks.gaps | risks.failures.intersection(
        {
            "dead",
            "pending_events",
            "failed_events",
            "shutdown_incomplete",
            "source_failed",
            "delivery.incomplete",
        }
    )
    return {
        **task,
        "trigger_id": snapshot["trigger_id"],
        "deployment_id": snapshot["deployment"]["id"],
        "crawl_run_id": snapshot["crawl_run_id"],
        "runtime_run_id": snapshot["runtime_run_id"],
        "execution_id": worker.id,
        "control_run_id": worker.control_run_id,
        "owner_epoch": worker.owner_epoch,
        "control_status": worker.control_status,
        "exit_status": worker.exit_status,
        "exit_code": worker.exit_code,
        "evidence_status": worker.evidence_status,
        "run_result": result,
        "delivery_status": result["delivery_status"] if result else "unknown",
        **({"delivery_summaries": summaries} if summaries else {}),
        "risks": sorted(risks.failures | risks.gaps),
        "acceptance_status": verdict,
    }, sorted(unsettled)

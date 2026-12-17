"""运行交付与提交证据核算：按不可变运行快照只读核对框架证据，不推进执行状态或释放资源。"""

import json
from dataclasses import dataclass, field

import sqlalchemy as sa

from strider_console.services.commits import summarize
from strider_console.services.settlement import valid_acceptance_rules, verify_snapshot_settlement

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
    try:
        with storage.connect() as conn:
            database, server = conn.exec_driver_sql("SELECT DATABASE(), @@server_uuid").one()
            if not _matches_mysql_binding(snapshot, server, database):
                risks.gaps.add("storage_binding_mismatch")
                return
            if snapshot.get("spider_kind") == "TaskSpider":
                from strider_console.adapters.strider.tasks import read_tasks

                inputs["tasks"] = read_tasks(conn, snapshot, server, database)
            elif snapshot.get("spider_kind") == "BatchSpider":
                from strider_console.adapters.strider.batches import read_batch

                inputs["tasks"] = read_batch(conn, snapshot, server, database)
            if tasks_only:
                return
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
                    )
                )
    except sa.exc.SQLAlchemyError:
        risks.gaps.add("storage_unavailable")
        return

    if snapshot.get("spider_kind") == "BatchSpider":
        origin = (inputs.get("tasks") or {}).get("origin")
        if origin == "not_due" and "sink_targets" in snapshot["deployment"]:
            # 未开批时核实各目标端均无提交或收据，避免掩盖实际写入；区分预算未扫完、读取异常与真实写入冲突。
            for sink in snapshot["deployment"]["sink_targets"]:
                data = inputs.get(sink)
                if not isinstance(data, dict):
                    risks.gaps.add("storage_unavailable")
                    continue
                seal = data.get("seal") if isinstance(data.get("seal"), dict) else None
                receipts = data.get("receipts")
                commits_list = data.get("commits")
                source_count = seal.get("source_count") if seal else None
                if (
                    bool(receipts)
                    or bool(commits_list)
                    or (source_count is not None and source_count > 0)
                ):
                    # 一旦已观测到明确写入事实，必须立即上报 batch.output_conflict，放行提交归档与水位推进，避免超批活锁。
                    risks.gaps.add("batch.output_conflict")
                if seal and (
                    seal.get("budget_exhausted") or seal.get("has_more") or seal.get("receipts_pending")
                ):
                    risks.gaps.add("evidence_scan_incomplete")
                    continue
                if data.get("error"):
                    risks.gaps.add(
                        "storage_unavailable"
                        if data["error"] == "unavailable"
                        else f"batch.{data['error']}"
                    )
                    continue
                if receipts is None or commits_list is None:
                    risks.gaps.add("batch.output_conflict")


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
    _read_storage(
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
        "tasks": inputs.pop("tasks", None),
        "inputs": inputs,
        "failures": sorted(risks.failures),
        "gaps": sorted(risks.gaps),
    }


def delivery_summaries(conn, snapshot, check, *, persist):
    if (
        snapshot.get("spider_kind") == "BatchSpider"
        and ((check or {}).get("tasks") or {}).get("origin") == "not_due"
        and "batch.output_conflict" not in (check or {}).get("gaps", ())
    ):
        return []
    if "sink_targets" not in snapshot["deployment"]:
        return []
    return summarize(conn, snapshot, (check or {}).get("inputs", {}), persist=persist)


def _dispatch_gaps(facts, risks):
    counts = facts.get("dispatch", {}).get("counts")
    if not counts:
        risks.gaps.add("task.dispatch_missing")
    elif any(counts.values()):
        risks.gaps.add("task.dispatch_pending")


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


def _monitor(facts, result, worker, risks):
    """库存是整张源表；本轮只数持久凭据，退出后还要对照同代 Runner。"""
    facts = facts or {"missing": "unavailable"}
    stock = facts.get("stock", {})
    ledger = facts.get("settlement", {})
    counts = ledger.get("counts")
    reason = facts.get("missing") or ledger.get("missing")
    verified = worker.exit_status == "VERIFIED"
    if verified:
        if not stock.get("counts"):
            risks.gaps.add("task.stock_missing")
        _dispatch_gaps(facts, risks)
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
    return {
        "stock": stock.get("counts"),
        "stock_missing": facts.get("missing") or stock.get("missing"),
        "settlement": None if reason else counts,
        "retained": counts if reason else None,
        "missing": reason,
        "confirmed": verified and not reason,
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
    if facts["origin"] == "not_due":
        if result["succeeded"] != 0 or any(key in result for key in source_fields):
            return "receipt_mismatch"
        return None
    counts = facts["settlement"]
    if not facts.get("closed_by"):
        return "closer_missing"
    if counts["done"] != counts["total"]:
        return "invalid_outcome"
    return _source_count_gap(counts, result, missing_code="receipt_mismatch")


def _batch_monitor(snapshot, facts, result, worker, risks):
    """只展示一份同批同代结算；RunResult 是交叉核对，不是第二份产量。"""
    verified = worker.exit_status == "VERIFIED"
    facts = facts or ({"missing": "unavailable"} if verified else {})
    origin = facts.get("origin")
    counts = facts.get("settlement")
    reason = facts.get("missing")
    if verified:
        _dispatch_gaps(facts, risks)
        reason = _batch_gap(facts, result, worker)
        if reason:
            risks.gaps.add("batch." + reason)
    batch = snapshot["deployment"].get("batch") or {}
    return {
        "coordinator": batch.get("table"),
        "batch_name": batch.get("name"),
        "origin": origin,
        "batch_id": facts.get("batch_id"),
        "batch_epoch": facts.get("batch_epoch"),
        "closed_by": facts.get("closed_by"),
        "settlement": counts if verified and not reason else None,
        "missing": reason if verified or reason not in ("no_opening", "no_matching_close") else None,
        "confirmed": verified and not reason,
    }


def _check_queue_continuity(inventory, result, check, risks, *, group_succeeded=None):
    """Redis 进程重启或切换后，核验已确认请求在持久队列中仍有完整痕迹，防止旧备份伪装成已排空。"""
    if not isinstance(inventory, dict):
        return
    ident = inventory.get("identity")
    if not isinstance(ident, dict) or not ident.get("restarted"):
        return
    queue = inventory.get("queue")
    if not isinstance(queue, dict):
        return
    expected = 0
    if isinstance(result, dict) and type(result.get("succeeded")) is int and result["succeeded"] > 0:
        expected = result["succeeded"]
    for data in ((check or {}).get("inputs") or {}).values():
        receipts = data.get("receipts") if isinstance(data, dict) else None
        if isinstance(receipts, dict) and receipts:
            expected = max(expected, len({req_id for req_id, _ in receipts}))
        elif isinstance(data, dict) and type(data.get("receipt_distinct_requests")) is int:
            expected = max(expected, data["receipt_distinct_requests"])
    if expected <= 0:
        return
    if group_succeeded is not None:
        if "cooperative_acks" in queue and queue["cooperative_acks"] < expected:
            risks.gaps.add("queue_evidence_lost")
        return
    if "completed" in queue:
        observed = queue["completed"] + queue.get("tombstone_evictions", 0)
        if observed < expected:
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
    inventory=None,
):
    """同一套冻结规则用于实时检查和已核实实例的结算。"""
    risks = _Risks(gaps=set(gaps))
    adapter = verify_snapshot_settlement(snapshot)
    if adapter is not None and not adapter.requires_run_result:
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
        result = _runtime(worker, terminal_receipt, risks)
        if result and group_succeeded is not None:
            # 仅组验收使用框架结算的唯一 ACK 总数，成员原始回执保持不变。
            result["succeeded"] = group_succeeded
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

    task = {}
    if snapshot.get("spider_kind") == "TaskSpider" and worker.exit_status != "NOT_STARTED":
        task["task_monitor"] = _monitor((check or {}).get("tasks"), result, worker, risks)

    if snapshot.get("spider_kind") == "BatchSpider" and worker.exit_status != "NOT_STARTED":
        task["batch_monitor"] = _batch_monitor(
            snapshot, (check or {}).get("tasks"), result, worker, risks
        )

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

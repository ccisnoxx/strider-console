"""商品目录验收与提交证据核算：按不可变运行快照读目标库，不推进执行状态或释放资源。"""

from collections import Counter
from dataclasses import dataclass, field

import sqlalchemy as sa

from strider_console.manifest import BATCH, BATCH_ENTRIES
from strider_console.models import execution
from strider_console.services.commits import summarize
from strider_console.services.resources import NotReady, mysql_key
from strider_console.services.snapshots import effective, read_snapshot

# 已冻结的规则版本不能随站点商品或当前作业更新。新规则须另增版本。
CATALOG_V1 = {f"P{i:02d}": i * 100 for i in range(1, 11)}
DELIVERY = {"complete", "partial_failure", "failed", "uncertain", "incomplete", "unknown"}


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


def _read_catalog(catalog, snapshot, risks, inputs, *, tasks_only):
    """一次一致性读；未知的库、查不到表和已确认的空集是不同的结果。"""
    params = {"run_id": snapshot["runtime_run_id"]}
    rows = receipts = None
    try:
        with catalog.connect() as conn:
            database, server = conn.exec_driver_sql("SELECT DATABASE(), @@server_uuid").one()
            # 同一商品目录可部署到不同业务库。以冻结的实例、库和表三者为准。
            try:
                target = mysql_key(server, database, "products")
            except NotReady:
                target = None
            if not target or target not in snapshot["resource_keys"]:
                risks.gaps.add("catalog_binding_mismatch")
                return None, None
            if snapshot.get("spider_kind") == "TaskSpider":
                from strider_console.adapters.strider.tasks import read_tasks

                inputs["tasks"] = read_tasks(conn, snapshot, server, database)
            elif snapshot.get("spider_kind") == "BatchSpider":
                from strider_console.adapters.strider.batches import read_batch

                inputs["tasks"] = read_batch(conn, snapshot, server, database)
            if tasks_only:
                return None, None
            rows = conn.execute(
                sa.text(
                    "SELECT product_key, price_cents FROM products "
                    "WHERE runtime_run_id=:run_id ORDER BY product_key"
                ),
                params,
            ).all()
            # Strider 按路由限定显式 pipeline_id，收据键带 default: 前缀。
            receipts = conn.scalars(
                sa.text(
                    "SELECT request_id FROM strider_sink_receipts "
                    "WHERE run_id=:run_id AND pipeline_name=:pipeline ORDER BY request_id"
                ),
                {**params, "pipeline": "default:catalog.products"},
            ).all()
            if "sink_targets" in snapshot["deployment"]:
                from strider_console.adapters.strider.commits import read_inputs

                inputs.update(read_inputs(conn, snapshot, server, database))
    except sa.exc.SQLAlchemyError:
        risks.gaps.add("catalog_unavailable" if rows is None else "receipts_unavailable")
    return rows, receipts


def _business(catalog, snapshot, risks, inputs, *, tasks_only):
    rules = snapshot["acceptance_rules"]
    if (
        snapshot["project_id"] != "catalog"
        or snapshot["entry"] not in BATCH_ENTRIES
        or not isinstance(rules, dict)
        or type(rules.get("catalog_revision")) is not int
        or rules["catalog_revision"] != 1
        or rules.keys() - {"catalog_revision", "min_inserted"}
        or not isinstance(rules.get("min_inserted", {}), dict)
        or not rules.get("min_inserted", {}).keys()
        <= snapshot["deployment"].get("sink_targets", {}).keys()
    ):
        risks.gaps.add("unsupported_rule")
        return None
    rows, receipts = _read_catalog(catalog, snapshot, risks, inputs, tasks_only=tasks_only)
    if rows is None:
        return None
    if snapshot.get("spider_kind") == "BatchSpider":
        origin = inputs["tasks"].get("origin")
        if origin == "not_due":
            # 未开批不适用目录规则；必须实查目标端，不能隐藏已发生的写入。
            if rows or receipts != [] or any(
                sink not in inputs or inputs[sink].get("receipts") != {} or inputs[sink].get("commits") != []
                for sink in snapshot["deployment"]["sink_targets"]
            ):
                risks.gaps.add("batch.output_conflict")
            return None
        if not origin and not rows:
            # 不知道是否开批，不能把没有业务行判为违反已开批的目录规则。
            return None
    counts = Counter(k for k, _ in rows)
    diff = {
        "missing": sorted(CATALOG_V1.keys() - counts.keys()),
        "extra": sorted(counts.keys() - CATALOG_V1.keys()),
        "duplicates": sorted(k for k, count in counts.items() if count > 1),
        "mismatch": [
            {"key": k, "expected_cents": CATALOG_V1[k], "actual_cents": value}
            for k, value in rows
            if k in CATALOG_V1 and value != CATALOG_V1[k]
        ],
    }
    risks.failures.update(f"products.{key}" for key, values in diff.items() if values)
    receipt_diff = None
    if receipts is not None:
        recorded = Counter(receipts)
        receipt_diff = {
            "missing": sorted((counts - recorded).elements()),
            "extra": sorted((recorded - counts).elements()),
        }
        if recorded != counts:
            risks.gaps.add("receipt_keys_mismatch")
    return {
        "catalog_revision": 1,
        "committed_count": len(rows),
        "rows": [list(row) for row in rows],
        "receipt_keys": receipts,
        "receipt_diff": receipt_diff,
        "diff": diff,
    }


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


def assess_catalog(
    platform: sa.Connection, crawl_run_id: str, *, catalog: sa.Engine, terminal_receipt: dict | None
) -> dict:
    """只读服务接口。执行观察来自平台库，回执由可信观察者传入，业务连接必须匹配冻结部署。"""
    snapshot = read_snapshot(platform, crawl_run_id)
    if "cooperation" in snapshot:
        raise ValueError("协作运行不能用单个成员回执验收")
    worker = platform.execute(
        sa.select(execution).where(
            execution.c.crawl_run_id == crawl_run_id,
            ~execution.c.superseded,
        )
    ).one()
    snapshot = effective(snapshot, worker.id, worker.control_run_id, worker.recovery)
    check = None if worker.exit_status == "NOT_STARTED" else catalog_observation(catalog, snapshot)
    summaries = delivery_summaries(platform, snapshot, check, persist=False)
    assessment, _ = assess_observation(
        worker, snapshot, terminal_receipt, check, summaries=summaries
    )
    return assessment


def catalog_observation(catalog, snapshot, *, tasks_only=False):
    """在平台写事务外读取业务库；只将核对结果带入归档事务。"""
    risks = _Risks()
    inputs = {}
    business = _business(catalog, snapshot, risks, inputs, tasks_only=tasks_only)
    return {
        "business": business,
        "tasks": inputs.pop("tasks", None),
        "inputs": inputs,
        "failures": sorted(risks.failures),
        "gaps": sorted(risks.gaps),
    }


def delivery_summaries(conn, snapshot, check, *, persist):
    if (
        snapshot.get("spider_kind") == "BatchSpider"
        and ((check or {}).get("tasks") or {}).get("origin") == "not_due"
        and "batch.output_conflict" not in check["gaps"]
    ):
        return []
    if "sink_targets" not in snapshot["deployment"]:
        return []
    return summarize(
        conn, snapshot, (check or {}).get("inputs", {}), set(CATALOG_V1), persist=persist
    )


def _dispatch_gaps(facts, risks):
    counts = facts.get("dispatch", {}).get("counts")
    if not counts:
        risks.gaps.add("task.dispatch_missing")
    elif any(counts.values()):
        risks.gaps.add("task.dispatch_pending")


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
                or any(result.get(k) is None for k in ("source_succeeded", "source_failed"))
            ):
                reason = "runner_missing"
            elif (counts["succeeded"], counts["failed"]) != (
                result["source_succeeded"], result["source_failed"]
            ):
                reason = "receipt_mismatch"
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
    # d19bced 的 RunResult 在两个源计数都为零时省略这两个字段。
    if counts["total"] == 0:
        if result["succeeded"] != 0:
            return "receipt_mismatch"
        if not any(key in result for key in source_fields):
            return None
    if (result.get("source_succeeded"), result.get("source_failed")) != (
        counts["succeeded"], counts["failed"]
    ):
        return "receipt_mismatch"
    return None


def _batch_monitor(facts, result, worker, risks):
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
    return {
        "coordinator": BATCH["table"],
        "batch_name": BATCH["name"],
        "origin": origin,
        "batch_id": facts.get("batch_id"),
        "batch_epoch": facts.get("batch_epoch"),
        "closed_by": facts.get("closed_by"),
        "settlement": counts if verified and not reason else None,
        "missing": reason if verified or reason not in ("no_opening", "no_matching_close") else None,
        "confirmed": verified and not reason,
    }


def _explained_count(snapshot, succeeded, business):
    committed = business["committed_count"]
    if not snapshot.get("recovery"):
        return succeeded == committed
    # RunResult 只统计本次；确定性重投还可能再次消费有事务收据的旧键。
    prior = set(snapshot["recovery"]["prior_keys"])
    new = committed - len(prior)
    return new <= succeeded <= new + len(snapshot["recovery"]["repeatable_keys"])


def assess_observation(worker, snapshot, terminal_receipt, check, gaps=(), *, summaries,
                       group_succeeded=None):
    """同一套冻结规则用于实时检查和已核实实例的结算。"""
    risks = _Risks(gaps=set(gaps))
    business = result = None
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
            risks.gaps.add("catalog_unobserved")
        else:
            business = check["business"]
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
        # 此样本每个成功请求只对应一件商品；计数一致仍须通过逐键检查。
        if (
            result
            and business
            and result["succeeded"] is not None
            and not _explained_count(snapshot, result["succeeded"], business)
        ):
            risks.gaps.add("succeeded_count_conflict")

    task = {}
    if snapshot.get("spider_kind") == "TaskSpider" and worker.exit_status != "NOT_STARTED":
        task["task_monitor"] = _monitor((check or {}).get("tasks"), result, worker, risks)

    if snapshot.get("spider_kind") == "BatchSpider" and worker.exit_status != "NOT_STARTED":
        task["batch_monitor"] = _batch_monitor((check or {}).get("tasks"), result, worker, risks)

    verdict = risks.verdict(worker)
    if verdict == "PASSED" and task.get("batch_monitor", {}).get("origin") == "not_due":
        verdict = "NOT_APPLICABLE"

    # 业务键值不合格、执行失败不等于仍有写入在途。缺证据、死信、未排空则保留占用。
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
        "business": business,
        **({"delivery_summaries": summaries} if summaries else {}),
        "risks": sorted(risks.failures | risks.gaps),
        "acceptance_status": verdict,
    }, sorted(unsettled)

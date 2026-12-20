"""在同一个只读 MySQL 快照内读取目标端事务收据与提交证据，支持每 sink 游标增量与单轮预算控制。"""

import json
import os
import time
from collections import Counter

import pymysql
import sqlalchemy as sa

from strider_console.io_deadline import IoDeadlineExceeded, remaining_io_timeout
from strider_console.services.resources import matches_mysql_binding

DEFAULT_COMMIT_BATCH_LIMIT = 500
DEFAULT_RECEIPT_ROW_LIMIT = 50000
DEFAULT_EVIDENCE_TIME_BUDGET_SEC = 2.5
_REQ_ID_CHUNK = 200


def default_evidence_batch_limit() -> int:
    raw = os.environ.get("CONSOLE_EVIDENCE_BATCH_LIMIT")
    if raw is None or not raw.strip():
        return DEFAULT_COMMIT_BATCH_LIMIT
    val = int(raw.strip())
    if not 1 <= val <= 5000:
        raise ValueError("CONSOLE_EVIDENCE_BATCH_LIMIT 必须在 [1, 5000] 范围内")
    return val


def default_evidence_time_budget_sec() -> float:
    raw = os.environ.get("CONSOLE_EVIDENCE_TIME_BUDGET_SEC")
    if raw is None or not raw.strip():
        return DEFAULT_EVIDENCE_TIME_BUDGET_SEC
    val = float(raw.strip())
    if not 0.1 <= val <= 30.0:
        raise ValueError("CONSOLE_EVIDENCE_TIME_BUDGET_SEC 必须在 [0.1, 30.0] 范围内")
    return val


def default_receipt_row_limit() -> int:
    raw = os.environ.get("CONSOLE_EVIDENCE_MAX_RECEIPTS")
    if raw is None or not raw.strip():
        return DEFAULT_RECEIPT_ROW_LIMIT
    val = int(raw.strip())
    if not 100 <= val <= 500000:
        raise ValueError("CONSOLE_EVIDENCE_MAX_RECEIPTS 必须在 [100, 500000] 范围内")
    return val


class ReadConnection:
    """向框架只读查询借出当前事务的游标，连接和事务仍由 SQLAlchemy 管理。"""

    def __init__(self, conn):
        self.raw = conn.connection

    def get_connection(self):
        return self.raw, self.raw.cursor()

    def close_connection(self, conn, cursor):
        cursor.close()


def _decode_commit_rows(run_id: str, sink_id: str, page_rows) -> list[dict]:
    commits = []
    for cid, request_id, table, token, policy, raw_metrics in page_rows:
        metrics = json.loads(raw_metrics) if isinstance(raw_metrics, (str, bytes)) else raw_metrics
        if not isinstance(metrics, dict):
            raise ValueError("invalid commit metrics payload")
        commits.append(
            {
                **metrics,
                "evidence_source": "sink_commit",
                "commit_id": cid,
                "run_id": run_id,
                "sink_id": sink_id,
                "request_id": request_id,
                "target_table": table,
                "fencing_token": token,
                "write_policy": policy,
            }
        )
    return commits


def _read_commit_page(conn, run_id: str, sink_id: str, *, after_commit_id: str | None, batch_limit: int):
    """按 commit_id 稳定游标分批读取提交证据，并在同一只读快照中读取完整封口水位。"""
    params = {"run": run_id, "sink": sink_id, "limit": batch_limit + 1}
    where = "WHERE run_id=:run AND sink_id=:sink"
    if after_commit_id:
        where += " AND commit_id > :after"
        params["after"] = after_commit_id
    rows = conn.execute(
        sa.text(
            "SELECT commit_id, request_id, target_table, fencing_token, write_policy, result "
            f"FROM strider_sink_commits {where} ORDER BY commit_id LIMIT :limit"
        ),
        params,
    ).all()
    has_more = len(rows) > batch_limit
    commits = _decode_commit_rows(run_id, sink_id, rows[:batch_limit])
    total_count, min_id, max_id = conn.execute(
        sa.text(
            "SELECT COUNT(*), MIN(commit_id), MAX(commit_id) "
            "FROM strider_sink_commits WHERE run_id=:run AND sink_id=:sink"
        ),
        {"run": run_id, "sink": sink_id},
    ).one()
    seal = {
        "source_count": int(total_count or 0),
        "min_commit_id": min_id,
        "max_commit_id": max_id,
        "has_more": has_more,
        "page_last_commit_id": commits[-1]["commit_id"] if commits else after_commit_id,
    }
    return commits, seal


def _read_filtered_inputs(conn, run_id: str, sink_id: str, request_ids: set[str]):
    """仅按目标 request_id 集合查询收据与提交证据，供诊断路径避免扫描大运行全表。"""
    req_list = sorted(request_ids)
    receipts: Counter = Counter()
    commits: list[dict] = []
    if not req_list:
        return receipts, commits
    receipt_stmt = sa.text(
        "SELECT request_id, fencing_token FROM strider_sink_receipts "
        "WHERE run_id=:run AND pipeline_name=:sink AND request_id IN :req_ids"
    ).bindparams(sa.bindparam("req_ids", expanding=True))
    commit_stmt = sa.text(
        "SELECT commit_id, request_id, target_table, fencing_token, write_policy, result "
        "FROM strider_sink_commits "
        "WHERE run_id=:run AND sink_id=:sink AND request_id IN :req_ids ORDER BY commit_id"
    ).bindparams(sa.bindparam("req_ids", expanding=True))
    for idx in range(0, len(req_list), _REQ_ID_CHUNK):
        chunk = req_list[idx : idx + _REQ_ID_CHUNK]
        receipts.update(
            conn.execute(receipt_stmt, {"run": run_id, "sink": sink_id, "req_ids": chunk}).tuples()
        )
        rows = conn.execute(commit_stmt, {"run": run_id, "sink": sink_id, "req_ids": chunk}).all()
        commits.extend(_decode_commit_rows(run_id, sink_id, rows))
    return receipts, commits


class ReadInputsResult(dict):
    """兼容 dict[str, dict] 的 read_inputs 返回值，附带跨轮公平调度的 next_sink 起点。"""

    def __init__(self, *args, next_sink: str | None = None, **kwargs):
        super().__init__(*args, **kwargs)
        self.next_sink = next_sink


def _rotate_sinks(sinks: list[str], start_sink: str | None) -> list[str]:
    if not sinks or not start_sink:
        return list(sinks)
    if start_sink in sinks:
        idx = sinks.index(start_sink)
        return sinks[idx:] + sinks[:idx]
    for idx, name in enumerate(sinks):
        if name >= start_sink:
            return sinks[idx:] + sinks[:idx]
    return list(sinks)


def _read_commit_seal_stats(conn, run_id: str, sink_id: str) -> tuple[int, str | None, str | None]:
    total_count, min_id, max_id = conn.execute(
        sa.text(
            "SELECT COUNT(*), MIN(commit_id), MAX(commit_id) "
            "FROM strider_sink_commits WHERE run_id=:run AND sink_id=:sink"
        ),
        {"run": run_id, "sink": sink_id},
    ).one()
    return int(total_count or 0), min_id, max_id


def _read_receipt_count(conn, run_id: str, sink_id: str) -> int:
    return int(
        conn.execute(
            sa.text(
                "SELECT COUNT(*) FROM strider_sink_receipts "
                "WHERE run_id=:run AND pipeline_name=:sink"
            ),
            {"run": run_id, "sink": sink_id},
        ).scalar()
        or 0
    )


def _read_bounded_receipts(
    conn,
    run_id: str,
    sink_id: str,
    *,
    max_receipt_rows: int | None,
    known_total: int | None = None,
):
    if max_receipt_rows is not None:
        total = _read_receipt_count(conn, run_id, sink_id) if known_total is None else known_total
        if total > max_receipt_rows:
            return None, "receipt_budget_exceeded"
        if total == 0:
            return Counter(), None
    receipts = Counter(
        conn.execute(
            sa.text(
                "SELECT request_id, fencing_token FROM strider_sink_receipts "
                "WHERE run_id=:run AND pipeline_name=:sink"
            ),
            {"run": run_id, "sink": sink_id},
        ).tuples()
    )
    return receipts, None


def read_inputs(
    conn,
    snapshot,
    server,
    database,
    *,
    watermarks=None,
    batch_limit: int | None = None,
    time_budget_sec: float | None = None,
    max_receipt_rows: int | None = None,
    request_ids: set[str] | None = None,
    sink_states: dict[str, dict] | None = None,
    start_sink: str | None = None,
):
    from strider.pipelines.receipt import MysqlReceiptStore

    try:
        store = MysqlReceiptStore(ReadConnection(conn), receipt_table="strider_sink_receipts")
    except TypeError:
        store = MysqlReceiptStore(ReadConnection(conn), commit_table="strider_sink_commits")
    run = snapshot["runtime_run_id"]
    inputs = ReadInputsResult()

    deadline: float | None = None
    if time_budget_sec is not None:
        try:
            eff_budget = remaining_io_timeout(float(time_budget_sec))
        except IoDeadlineExceeded:
            eff_budget = 0.0
        deadline = time.monotonic() + eff_budget

    commits_remaining = int(batch_limit) if batch_limit is not None else None
    receipt_cap = (
        max_receipt_rows
        if max_receipt_rows is not None
        else (default_receipt_row_limit() if batch_limit is not None else None)
    )

    eff_sink_states: dict[str, dict] = {}
    if sink_states is not None:
        eff_sink_states = dict(sink_states)
    elif hasattr(watermarks, "sink_states") and isinstance(watermarks.sink_states, dict):
        eff_sink_states = dict(watermarks.sink_states)

    eff_start_sink = start_sink
    if eff_start_sink is None and hasattr(watermarks, "next_sink"):
        raw_next = getattr(watermarks, "next_sink", None)
        if isinstance(raw_next, str) and raw_next:
            eff_start_sink = raw_next

    sink_targets = snapshot["deployment"]["sink_targets"]
    all_sinks = sorted(sink_targets.keys())

    if batch_limit is not None and request_ids is None:
        unfinished_sinks = [
            s
            for s in all_sinks
            if (eff_sink_states.get(s) or {}).get("stage") != "sealed_recheck"
        ]
        sealed_sinks = [
            s
            for s in all_sinks
            if (eff_sink_states.get(s) or {}).get("stage") == "sealed_recheck"
        ]
        ordered_unfinished = _rotate_sinks(unfinished_sinks, eff_start_sink)
        ordered_sealed = _rotate_sinks(sealed_sinks, eff_start_sink)
        ordered_sinks = ordered_unfinished + ordered_sealed
    else:
        ordered_unfinished = []
        ordered_sealed = []
        ordered_sinks = all_sinks

    remaining_unfinished = len(ordered_unfinished)
    unvisited_starved: list[str] = []
    partial_unfinished: list[str] = []

    for sink in ordered_sinks:
        table = sink_targets[sink]
        target = inputs[sink] = {"receipts": None, "commits": None}
        if not matches_mysql_binding(snapshot["resource_keys"], server, database, table=table):
            target["error"] = "binding_mismatch"
            if sink in ordered_unfinished:
                remaining_unfinished = max(0, remaining_unfinished - 1)
            continue
        try:
            if request_ids is not None:
                receipts, commits = _read_filtered_inputs(conn, run, sink, set(request_ids))
                target["receipts"] = receipts
                target["commits"] = commits
                continue

            if batch_limit is not None:
                after = (watermarks or {}).get(sink)
                prior = eff_sink_states.get(sink) or {}
                prior_stage = prior.get("stage") or "scan_commits"
                is_sealed_recheck = prior_stage == "sealed_recheck"

                if is_sealed_recheck:
                    # 阶段 3（已封口复核）：绝不抢占未完成 sink 预算；有余量时仅以轻量聚合核对未变化。
                    if deadline is not None and time.monotonic() >= deadline:
                        target["commits"] = []
                        target["incremental"] = True
                        target["after_commit_id"] = after
                        target["stage"] = "sealed_recheck"
                        target["recheck_deferred"] = True
                        target["seal"] = {
                            "source_count": prior.get("commit_count"),
                            "min_commit_id": prior.get("min_commit_id"),
                            "max_commit_id": prior.get("max_commit_id"),
                            "has_more": True,
                            "budget_exhausted": True,
                            "page_last_commit_id": after,
                        }
                        continue

                    source_count, min_id, max_id = _read_commit_seal_stats(conn, run, sink)
                    receipt_total = _read_receipt_count(conn, run, sink)
                    if receipt_cap is not None and receipt_total > receipt_cap:
                        target["error"] = "receipt_budget_exceeded"
                        target["stage"] = "verify_receipts"
                        continue

                    prior_count = prior.get("commit_count")
                    prior_min = prior.get("min_commit_id")
                    prior_max = prior.get("max_commit_id")
                    prior_receipts = prior.get("receipt_count")
                    unchanged = (
                        prior.get("sealed") is True
                        and prior.get("complete") is True
                        and prior_count is not None
                        and source_count == prior_count
                        and min_id == prior_min
                        and max_id == prior_max
                        and prior_receipts is not None
                        and receipt_total == prior_receipts
                    )
                    if unchanged:
                        target["commits"] = []
                        target["incremental"] = True
                        target["after_commit_id"] = after
                        target["stage"] = "sealed_recheck"
                        target["recheck_unchanged"] = True
                        if receipt_total == 0:
                            target["receipts"] = Counter()
                        if prior.get("receipt_distinct_requests") is not None:
                            target["receipt_distinct_requests"] = prior["receipt_distinct_requests"]
                        target["seal"] = {
                            "source_count": source_count,
                            "min_commit_id": min_id,
                            "max_commit_id": max_id,
                            "has_more": False,
                            "page_last_commit_id": after,
                            "receipt_count": receipt_total,
                        }
                        continue

                    # 源端统计发生变化（新增提交/丢失提交/收据变动）：降级回完整扫描+收据核验。
                    page_cap = commits_remaining if commits_remaining is not None else int(batch_limit)
                    if page_cap <= 0 or (deadline is not None and time.monotonic() >= deadline):
                        target["commits"] = []
                        target["incremental"] = True
                        target["after_commit_id"] = after
                        target["stage"] = "scan_commits"
                        target["seal"] = {
                            "source_count": source_count,
                            "min_commit_id": min_id,
                            "max_commit_id": max_id,
                            "has_more": True,
                            "budget_exhausted": True,
                            "page_last_commit_id": after,
                        }
                        unvisited_starved.append(sink)
                        continue
                    commits, seal = _read_commit_page(
                        conn, run, sink, after_commit_id=after, batch_limit=page_cap
                    )
                    if commits_remaining is not None:
                        commits_remaining = max(0, commits_remaining - len(commits))
                    target["commits"] = commits
                    target["incremental"] = True
                    target["after_commit_id"] = after
                    target["seal"] = seal
                    if seal["has_more"]:
                        target["stage"] = "scan_commits"
                        partial_unfinished.append(sink)
                        continue
                    if deadline is not None and time.monotonic() >= deadline:
                        seal["receipts_pending"] = True
                        seal["budget_exhausted"] = True
                        target["stage"] = "verify_receipts"
                        partial_unfinished.append(sink)
                        continue
                    receipts, rec_err = _read_bounded_receipts(
                        conn, run, sink, max_receipt_rows=receipt_cap, known_total=receipt_total
                    )
                    target["stage"] = "verify_receipts"
                    if rec_err:
                        target["error"] = rec_err
                    else:
                        target["receipts"] = receipts
                    continue

                # 未完成 sink（阶段 1：scan_commits 或 阶段 2：verify_receipts）
                slots_left = max(1, remaining_unfinished)
                remaining_unfinished = max(0, remaining_unfinished - 1)

                if deadline is not None and time.monotonic() >= deadline:
                    target["commits"] = []
                    target["incremental"] = True
                    target["after_commit_id"] = after
                    target["stage"] = prior_stage
                    target["seal"] = {
                        "source_count": None,
                        "min_commit_id": None,
                        "max_commit_id": None,
                        "has_more": True,
                        "budget_exhausted": True,
                        "page_last_commit_id": after,
                    }
                    unvisited_starved.append(sink)
                    continue

                # 阶段 2（收据核验）：若提交已封口且源端统计未变，直接跳过重复提交分页进入收据核验。
                if prior_stage == "verify_receipts" and (
                    prior.get("commits_sealed") is True or prior.get("sealed") is True
                ):
                    source_count, min_id, max_id = _read_commit_seal_stats(conn, run, sink)
                    if (
                        prior.get("commit_count") is not None
                        and source_count == prior.get("commit_count")
                        and min_id == prior.get("min_commit_id")
                        and max_id == prior.get("max_commit_id")
                    ):
                        target["commits"] = []
                        target["incremental"] = True
                        target["after_commit_id"] = after
                        target["stage"] = "verify_receipts"
                        target["seal"] = {
                            "source_count": source_count,
                            "min_commit_id": min_id,
                            "max_commit_id": max_id,
                            "has_more": False,
                            "page_last_commit_id": after,
                        }
                        if deadline is not None and time.monotonic() >= deadline:
                            target["seal"]["receipts_pending"] = True
                            target["seal"]["budget_exhausted"] = True
                            partial_unfinished.append(sink)
                            continue
                        receipts, rec_err = _read_bounded_receipts(
                            conn, run, sink, max_receipt_rows=receipt_cap
                        )
                        if rec_err:
                            target["error"] = rec_err
                        else:
                            target["receipts"] = receipts
                        continue

                if commits_remaining is not None and commits_remaining <= 0:
                    target["commits"] = []
                    target["incremental"] = True
                    target["after_commit_id"] = after
                    target["stage"] = "scan_commits"
                    target["seal"] = {
                        "source_count": None,
                        "min_commit_id": None,
                        "max_commit_id": None,
                        "has_more": True,
                        "budget_exhausted": True,
                        "page_last_commit_id": after,
                    }
                    unvisited_starved.append(sink)
                    continue

                # 为每个未完成 sink 分配本轮最低公平配额，未用完的配额顺延给同轮后续未完成 sink。
                page_cap = (
                    max(1, commits_remaining // slots_left)
                    if commits_remaining is not None
                    else int(batch_limit)
                )
                commits, seal = _read_commit_page(
                    conn, run, sink, after_commit_id=after, batch_limit=page_cap
                )
                if commits_remaining is not None:
                    commits_remaining = max(0, commits_remaining - len(commits))
                target["commits"] = commits
                target["incremental"] = True
                target["after_commit_id"] = after
                target["seal"] = seal
                if seal["has_more"]:
                    # 未封口中间批次跳过全量 receipts 拉取，避免大运行每轮重复构造收据 Counter。
                    target["stage"] = "scan_commits"
                    partial_unfinished.append(sink)
                    continue
                if deadline is not None and time.monotonic() >= deadline:
                    seal["receipts_pending"] = True
                    seal["budget_exhausted"] = True
                    target["stage"] = "verify_receipts"
                    partial_unfinished.append(sink)
                    continue
                receipts, rec_err = _read_bounded_receipts(
                    conn, run, sink, max_receipt_rows=receipt_cap
                )
                target["stage"] = "verify_receipts"
                if rec_err:
                    target["error"] = rec_err
                else:
                    target["receipts"] = receipts
            else:
                receipts, rec_err = _read_bounded_receipts(
                    conn, run, sink, max_receipt_rows=receipt_cap
                )
                if rec_err:
                    target["error"] = rec_err
                    continue
                target["receipts"] = receipts
                target["commits"] = store.read_commits(run, sink)
        except (sa.exc.SQLAlchemyError, pymysql.MySQLError):
            target["error"] = "unavailable"
        except (TypeError, ValueError):
            # 证据表的 JSON 不是约定的提交结果对象。不能将解析失败解释为空提交。
            target["error"] = "invalid_evidence"

    # 计算并写入下一轮跨轮轮转起点：优先从本轮零机会被跳过的未完成 sink 开始，其次严格轮转跳过队首。
    next_sink: str | None = None
    if batch_limit is not None and request_ids is None and all_sinks:
        if unvisited_starved:
            next_sink = unvisited_starved[0]
        elif partial_unfinished:
            if len(partial_unfinished) > 1 and ordered_sinks and partial_unfinished[0] == ordered_sinks[0]:
                next_sink = partial_unfinished[1]
            else:
                next_sink = partial_unfinished[0]
        elif ordered_sinks:
            first_idx = all_sinks.index(ordered_sinks[0])
            next_sink = all_sinks[(first_idx + 1) % len(all_sinks)]
        inputs.next_sink = next_sink
        for sink in all_sinks:
            if sink in inputs:
                inputs[sink]["next_sink"] = next_sink

    return inputs

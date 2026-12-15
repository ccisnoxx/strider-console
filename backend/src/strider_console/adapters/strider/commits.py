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


def _read_bounded_receipts(conn, run_id: str, sink_id: str, *, max_receipt_rows: int | None):
    if max_receipt_rows is not None:
        total = int(
            conn.execute(
                sa.text(
                    "SELECT COUNT(*) FROM strider_sink_receipts "
                    "WHERE run_id=:run AND pipeline_name=:sink"
                ),
                {"run": run_id, "sink": sink_id},
            ).scalar()
            or 0
        )
        if total > max_receipt_rows:
            return None, "receipt_budget_exceeded"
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
):
    from strider.pipelines.receipt import MysqlReceiptStore

    store = MysqlReceiptStore(ReadConnection(conn), commit_table="strider_sink_commits")
    run = snapshot["runtime_run_id"]
    inputs = {}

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

    for sink, table in sorted(snapshot["deployment"]["sink_targets"].items()):
        target = inputs[sink] = {"receipts": None, "commits": None}
        if not matches_mysql_binding(snapshot["resource_keys"], server, database, table=table):
            target["error"] = "binding_mismatch"
            continue
        try:
            if request_ids is not None:
                receipts, commits = _read_filtered_inputs(conn, run, sink, set(request_ids))
                target["receipts"] = receipts
                target["commits"] = commits
                continue

            if batch_limit is not None:
                after = (watermarks or {}).get(sink)
                if (commits_remaining is not None and commits_remaining <= 0) or (
                    deadline is not None and time.monotonic() >= deadline
                ):
                    target["commits"] = []
                    target["incremental"] = True
                    target["after_commit_id"] = after
                    target["seal"] = {
                        "source_count": None,
                        "min_commit_id": None,
                        "max_commit_id": None,
                        "has_more": True,
                        "budget_exhausted": True,
                        "page_last_commit_id": after,
                    }
                    continue

                page_cap = commits_remaining if commits_remaining is not None else int(batch_limit)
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
                    continue
                if deadline is not None and time.monotonic() >= deadline:
                    seal["has_more"] = True
                    seal["budget_exhausted"] = True
                    continue
                receipts, rec_err = _read_bounded_receipts(
                    conn, run, sink, max_receipt_rows=receipt_cap
                )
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
    return inputs

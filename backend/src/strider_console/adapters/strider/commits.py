"""在同一个只读 MySQL 快照内读取目标端事务收据与提交证据。"""

import json
from collections import Counter

import pymysql
import sqlalchemy as sa

from strider_console.services.resources import matches_mysql_binding


class ReadConnection:
    """向框架只读查询借出当前事务的游标，连接和事务仍由 SQLAlchemy 管理。"""

    def __init__(self, conn):
        self.raw = conn.connection

    def get_connection(self):
        return self.raw, self.raw.cursor()

    def close_connection(self, conn, cursor):
        cursor.close()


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
    page_rows = rows[:batch_limit]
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
    }
    return commits, seal


def read_inputs(conn, snapshot, server, database, *, watermarks=None, batch_limit: int | None = None):
    from strider.pipelines.receipt import MysqlReceiptStore

    store = MysqlReceiptStore(ReadConnection(conn), commit_table="strider_sink_commits")
    run = snapshot["runtime_run_id"]
    inputs = {}
    for sink, table in snapshot["deployment"]["sink_targets"].items():
        target = inputs[sink] = {"receipts": None, "commits": None}
        if not matches_mysql_binding(snapshot["resource_keys"], server, database, table=table):
            target["error"] = "binding_mismatch"
            continue
        try:
            target["receipts"] = Counter(
                conn.execute(
                    sa.text(
                        "SELECT request_id, fencing_token FROM strider_sink_receipts "
                        "WHERE run_id=:run AND pipeline_name=:sink"
                    ),
                    {"run": run, "sink": sink},
                ).tuples()
            )
            if batch_limit is not None:
                after = (watermarks or {}).get(sink)
                commits, seal = _read_commit_page(
                    conn, run, sink, after_commit_id=after, batch_limit=batch_limit
                )
                target["commits"] = commits
                target["incremental"] = True
                target["after_commit_id"] = after
                target["seal"] = seal
            else:
                target["commits"] = store.read_commits(run, sink)
        except (sa.exc.SQLAlchemyError, pymysql.MySQLError):
            target["error"] = "unavailable"
        except (TypeError, ValueError):
            # 证据表的 JSON 不是约定的提交结果对象。不能将解析失败解释为空提交。
            target["error"] = "invalid_evidence"
    return inputs

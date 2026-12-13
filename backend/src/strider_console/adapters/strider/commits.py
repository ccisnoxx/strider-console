"""ST-201 的收据和提交证据必须与商品检查共享同一只读 MySQL 快照。"""

from collections import Counter

import pymysql
import sqlalchemy as sa

from strider_console.manifest import CATALOG_TARGETS, RECOVERY_VERSIONS
from strider_console.services.resources import mysql_key


class ReadConnection:
    """向框架只读查询借出当前事务的游标，连接和事务仍由 SQLAlchemy 管理。"""

    def __init__(self, conn):
        self.raw = conn.connection

    def get_connection(self):
        return self.raw, self.raw.cursor()

    def close_connection(self, conn, cursor):
        cursor.close()


def read_inputs(conn, snapshot, server, database):
    from strider.pipelines.receipt import MysqlReceiptStore

    store = MysqlReceiptStore(ReadConnection(conn), commit_table="strider_sink_commits")
    run = snapshot["runtime_run_id"]
    inputs = {}
    for sink, table in snapshot["deployment"]["sink_targets"].items():
        target = inputs[sink] = {"receipts": None, "commits": None}
        if mysql_key(server, database, table) not in snapshot["resource_keys"]:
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
            target["commits"] = store.read_commits(run, sink)
            if snapshot["release"]["framework_version"] in RECOVERY_VERSIONS:
                if CATALOG_TARGETS.get(sink) != table:
                    target["error"] = "binding_mismatch"
                    continue
                target["rows"] = conn.execute(
                    sa.text(f"SELECT product_key, price_cents FROM {table} WHERE runtime_run_id=:run"),
                    {"run": run},
                ).all()
        except (sa.exc.SQLAlchemyError, pymysql.MySQLError):
            target["error"] = "unavailable"
        except (TypeError, ValueError):
            # 证据表的 JSON 不是候选约定的结果对象。不能将解析失败解释为空提交。
            target["error"] = "invalid_evidence"
    return inputs

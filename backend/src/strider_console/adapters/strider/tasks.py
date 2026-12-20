"""在原业务库的只读事务内取三份独立证据。不调用任务源的准备、修复或认领路径。"""

from dataclasses import asdict

import pymysql
from strider.core.task_dispatch import MysqlTaskDispatchStore
from strider.core.task_runtime import MysqlTaskSource
from strider_console.diagnostics_compat import dispatch_inventory, run_settlement, task_inventory

from strider_console.adapters.strider.commits import ReadConnection
from strider_console.manifest import valid_identifier
from strider_console.services.resources import mysql_key


def read_tasks(conn, snapshot, server, database):
    task_table = snapshot["deployment"].get("task_table")
    if (
        not valid_identifier(task_table)
        or mysql_key(server, database, task_table) not in snapshot["resource_keys"]
    ):
        return {"missing": "binding_mismatch"}
    db = ReadConnection(conn)
    source = MysqlTaskSource(task_table, ["id"], mysqldb=db)
    run_id = snapshot["runtime_run_id"]
    try:
        return {
            "stock": asdict(task_inventory(source)),
            "settlement": asdict(run_settlement(source, run_id)),
            "dispatch": asdict(dispatch_inventory(MysqlTaskDispatchStore(db), run_id)),
        }
    except pymysql.MySQLError:
        # 账户权限和连接失败不是空表。仍让同代退出证明独立归档。
        return {"missing": "unavailable"}

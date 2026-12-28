"""在原业务库的只读事务内取三份独立证据。不调用任务源的准备、修复或认领路径。"""

import pymysql
from strider import diagnostics
from strider.core.task_dispatch import MysqlTaskDispatchStore
from strider.core.task_runtime import MysqlTaskSource

from strider_console.adapters.strider.commits import ReadConnection
from strider_console.manifest import BATCH_RUNS_TABLE, valid_identifier
from strider_console.services.resources import mysql_key


def native_facts(name, *args, **kwargs):
    reader = getattr(diagnostics, name, None)
    if not callable(reader):
        return {"counts": None, "missing": "unsupported_upstream_diagnostics"}
    raw = reader(*args, **kwargs)
    counts, missing = raw.counts, raw.missing
    if counts is None and isinstance(missing, str) and missing:
        return {"counts": None, "missing": missing}
    if not isinstance(counts, dict) or missing is not None:
        return {"counts": None, "missing": "invalid_outcome"}
    return {"counts": counts, "missing": None}


def check_task_source(source, store, db):
    """未绑定源表的 a3 派发写端会将 task_table 写成空字符串。"""
    if (
        not isinstance(source, MysqlTaskSource)
        or source.db is not db or not valid_identifier(source.task_table)
        or source._legacy_unleased_mode or source.task_state != "state" or source._task_condition
        or not isinstance(store, MysqlTaskDispatchStore)
        or store._db is not db or store._task_table != source.task_table
        or store._task_state != source.task_state
        or store._dispatch_table != "strider_task_dispatches"
        or store._tree_table != "strider_task_tree_nodes"
    ):
        raise TypeError("任务源或派发表与部署不匹配")


def storage_gap(db, table, *, coordinator=None):
    """原生聚合依赖二进制运行键和唯一封账。旧表即使能 SELECT，也未必能隔离 Run 与 run。"""
    primary = {
        "strider_task_dispatches": ["dispatch_id"],
        "strider_task_tree_nodes": ["run_id", "request_id"],
    }
    if coordinator:
        primary[BATCH_RUNS_TABLE] = ["runtime_run_id", "coordinator", "batch_name"]
    else:
        primary["strider_task_run_results"] = ["source_table", "claim_owner", "task_id"]
        primary["strider_task_run_settlements"] = ["source_table", "claim_owner"]
    # 三值逻辑会让 NULL 同时躲过计数和异常判定，例如已完成但 source_settled 为 NULL。
    required = {
        "strider_task_dispatches": {"run_id", "task_table", "batch_id", "task_id", "claim_token",
                                    "status", "source_settled"},
        "strider_task_tree_nodes": {"dispatch_id", "task_id", "claim_token", "status"},
    }
    tables = {table, *primary}
    if coordinator:
        tables.add(coordinator)
        required[BATCH_RUNS_TABLE] = {"source_table", "origin"}
    else:
        required["strider_task_run_results"] = {"outcome"}
    with db.raw.cursor() as cursor:
        cursor.execute(
            "SELECT c.TABLE_NAME,t.ENGINE,c.COLUMN_NAME,c.IS_NULLABLE,c.DATA_TYPE,c.COLLATION_NAME,"
            "s.SEQ_IN_INDEX,s.SUB_PART FROM information_schema.COLUMNS c "
            "JOIN information_schema.TABLES t USING (TABLE_SCHEMA,TABLE_NAME) "
            "LEFT JOIN information_schema.STATISTICS s ON s.TABLE_SCHEMA=c.TABLE_SCHEMA "
            "AND s.TABLE_NAME=c.TABLE_NAME AND s.COLUMN_NAME=c.COLUMN_NAME AND s.INDEX_NAME='PRIMARY' "
            "WHERE c.TABLE_SCHEMA=DATABASE() AND c.TABLE_NAME IN %s ORDER BY s.SEQ_IN_INDEX", (tuple(tables),),
        )
        rows = cursor.fetchall()
    if {row[0] for row in rows} != tables:
        return "missing_schema"
    actual = {name: [] for name in primary}
    for name, engine, field, nullable, dtype, collation, seq, prefix in rows:
        if engine != "InnoDB":
            return "incompatible_schema"
        if field in required.get(name, ()):
            if nullable != "NO":
                return "incompatible_schema"
            required[name].remove(field)
        if seq is not None and name in primary:
            if name in ("strider_task_run_results", "strider_task_run_settlements"):
                exact = dtype == "varbinary"
            else:
                exact = collation == "utf8mb4_0900_bin"
            if prefix is not None or not exact:
                return "incompatible_schema"
            actual[name].append(field)
    if any(required.values()):
        return "missing_schema"
    return None if actual == primary else "incompatible_schema"


def dispatch_facts(db, table, run_id, *, batch=False):
    store = MysqlTaskDispatchStore(db, task_table=table)
    facts = native_facts("dispatch_inventory", store, run_id)
    if facts["missing"]:
        return facts
    # 原生三项均零也可能有已结清的派发。核对种类，且不能用历史派发证明未执行。
    with db.raw.cursor() as cursor:
        cursor.execute(
            "SELECT batch_id FROM strider_task_dispatches WHERE BINARY run_id=%s LIMIT 1", (run_id,),
        )
        rows = cursor.fetchall()
    if rows and bool(rows[0][0]) != batch:
        return {"counts": None, "missing": "dispatch_identity_mismatch"}
    return {**facts, "recorded": bool(rows)}


def task_facts(db, table, run_id):
    gap = storage_gap(db, table)
    if gap:
        return {"missing": gap}
    source = MysqlTaskSource(table, ["id"], mysqldb=db)
    return {
        "stock": native_facts("task_inventory", source),
        "settlement": native_facts("run_settlement", source, run_id),
        "dispatch": dispatch_facts(db, table, run_id),
    }


def read_tasks(conn, snapshot, server, database):
    table = snapshot["deployment"].get("task_table")
    if (
        not valid_identifier(table)
        or mysql_key(server, database, table) not in snapshot["resource_keys"]
    ):
        return {"missing": "binding_mismatch"}
    try:
        return task_facts(ReadConnection(conn.connection), table, snapshot["runtime_run_id"])
    except pymysql.MySQLError as exc:
        reason = "missing_schema" if exc.args and exc.args[0] in (1054, 1146) else "unavailable"
        return {"missing": reason}

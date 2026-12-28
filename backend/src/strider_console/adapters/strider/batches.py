"""在同一只读快照里定位 a3 单批决定，再查同名、同批、同代的封批。"""

import pymysql
from strider.core.task_runtime import MysqlBatchCoordinator, MysqlTaskSource

from strider_console.adapters.strider.commits import ReadConnection
from strider_console.adapters.strider.tasks import dispatch_facts, native_facts, storage_gap
from strider_console.manifest import BATCH_RUNS_TABLE, valid_batch_config
from strider_console.services.resources import batch_key, mysql_key
from strider_console.services.task_facts import valid_outcome


def batch_facts(db, batch, run_id):
    table, name, source = batch["table"], batch["name"], batch["source"]
    gap = storage_gap(db, source, coordinator=table)
    if gap:
        return {"missing": gap}
    dispatch = dispatch_facts(db, source, run_id, batch=True)
    facts = {"dispatch": dispatch}
    with db.raw.cursor() as cursor:
        # 不先按协调器和批名筛掉冲突行，否则会把错绑的决定当成全新运行。
        cursor.execute(
            f"SELECT coordinator,batch_name,source_table,origin,batch_id,batch_epoch,closed_by "
            f"FROM `{batch['runs_table']}` WHERE BINARY runtime_run_id=%s LIMIT 2", (run_id,),
        )
        rows = cursor.fetchall()
        if not rows or rows[0][3] == "not_due":
            # 已领取但尚未派发的任务也属于执行痕迹。只看本运行，忽略同源其他运行。
            cursor.execute(
                f"SELECT 1 FROM `{source}` WHERE BINARY claim_owner=%s LIMIT 1", (run_id + ":runner",),
            )
            if cursor.fetchall() or dispatch.get("recorded"):
                return {**facts, "missing": "execution_conflict"}
            cursor.execute(
                "SELECT id,batch_name,batch_date,batch_epoch,opening_stage,is_done,total_count,done_count,"
                "fail_count,create_time,finished_at,`interval`,interval_unit "
                f"FROM `{table}` LIMIT 0"
            )
            cursor.fetchall()
        cursor.execute(f"SELECT id,state,batch_epoch FROM `{source}` LIMIT 0")
        cursor.fetchall()
    if not rows:
        stock = native_facts("task_inventory", MysqlTaskSource(source, ["id"], mysqldb=db))
        if not valid_outcome(stock["counts"], stock=True):
            return {**facts, "missing": stock["missing"] or "invalid_outcome"}
        return {**facts, "missing": "no_opening"}
    if len(rows) != 1 or rows[0][:3] != (table, name, source):
        return {**facts, "missing": "invalid_opening"}
    origin, bid, epoch, closer = rows[0][3:]
    if origin == "not_due" and bid is None and epoch is None and closer is None:
        return {**facts, "origin": origin}
    if (
        origin not in ("new", "takeover")
        or type(bid) is not int or bid < 1
        or type(epoch) is not int or epoch < 1
        or closer not in (None, "local", "peer")
    ):
        return {**facts, "missing": "invalid_opening"}
    coordinator = MysqlBatchCoordinator(table, name, mysqldb=db)
    close = native_facts("batch_settlement", coordinator, batch_id=str(bid), batch_epoch=epoch)
    return {
        **facts, "origin": origin, "batch_id": str(bid), "batch_epoch": epoch, "closed_by": closer,
        "settlement": close["counts"], "missing": close["missing"],
    }


def read_batch(conn, snapshot, server, database):
    batch = snapshot["deployment"].get("batch")
    keys = snapshot["resource_keys"]
    if (
        not valid_batch_config(batch, require_runs_table=True) or batch["runs_table"] != BATCH_RUNS_TABLE
        or batch_key(server, database, batch["table"], batch["name"]) not in keys
        or mysql_key(server, database, batch["source"]) not in keys
    ):
        return {"missing": "binding_mismatch"}
    try:
        return batch_facts(ReadConnection(conn.connection), batch, snapshot["runtime_run_id"])
    except pymysql.MySQLError as exc:
        reason = "missing_schema" if exc.args and exc.args[0] in (1054, 1146) else "unavailable"
        return {"missing": reason}

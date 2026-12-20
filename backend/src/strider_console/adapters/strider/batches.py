"""在原部署的一致性只读事务里，先定位本次开批决定，再查同名、同批、同代关批。"""

from dataclasses import asdict

import pymysql
from strider.core.task_dispatch import MysqlTaskDispatchStore
from strider.core.task_runtime import MysqlBatchCoordinator
from strider_console.diagnostics_compat import batch_settlement, dispatch_inventory

from strider_console.adapters.strider.commits import ReadConnection
from strider_console.manifest import valid_batch_config
from strider_console.services.resources import batch_key, mysql_key


def read_batch(conn, snapshot, server, database):
    batch = snapshot["deployment"].get("batch")
    keys = snapshot["resource_keys"]
    if (
        not valid_batch_config(batch)
        or batch_key(server, database, batch["table"], batch["name"]) not in keys
        or mysql_key(server, database, batch["source"]) not in keys
    ):
        return {"missing": "binding_mismatch"}

    db = ReadConnection(conn)
    run_id = snapshot["runtime_run_id"]
    facts = {}
    try:
        facts["dispatch"] = asdict(dispatch_inventory(MysqlTaskDispatchStore(db), run_id))
        runs_table = batch.get("runs_table")
        if not runs_table:
            return {**facts, "missing": "no_opening"}
        with db.raw.cursor() as cursor:
            cursor.execute(
                f"SELECT origin,batch_id,batch_epoch,closed_by FROM {runs_table} "
                "WHERE runtime_run_id=%s AND BINARY coordinator=%s AND BINARY batch_name=%s",
                (run_id, batch["table"], batch["name"]),
            )
            row = cursor.fetchone()
        if row is None:
            return {**facts, "missing": "no_opening"}
        origin, bid, epoch, closer = row
        if row == ("not_due", None, None, None):
            return {**facts, "origin": origin}
        if (
            origin not in ("new", "takeover")
            or type(bid) is not int
            or bid < 1
            or type(epoch) is not int
            or epoch < 1
            or closer not in (None, "local", "peer")
        ):
            return {**facts, "missing": "invalid_opening"}
        facts.update(origin=origin, batch_id=str(bid), batch_epoch=epoch, closed_by=closer)
        coordinator = MysqlBatchCoordinator(batch["table"], batch["name"], mysqldb=db)
        close = batch_settlement(coordinator, batch_id=str(bid), batch_epoch=epoch)
        return {**facts, "settlement": close.counts, "missing": close.missing}
    except pymysql.MySQLError as exc:
        reason = "missing_schema" if exc.args[0] in (1054, 1146) else "unavailable"
        return {**facts, "missing": reason}

"""目录批次副本的停写检查。仅用只读查询；排空、迁移和首次启动是分开的操作。"""

from dataclasses import asdict

import pymysql
import sqlalchemy as sa
from redis import RedisError
from strider.control import RedisCommandQueue, RedisRunStore
from strider.core.events import RedisEventOutboxStore
from strider.core.task_dispatch import MysqlTaskDispatchStore
from strider.core.task_runtime import MysqlBatchCoordinator, MysqlTaskSource
from strider.diagnostics import (
    command_inventory,
    dispatch_inventory,
    event_inventory,
    partition_inventory,
    queue_inventory,
    task_inventory,
)
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue import (
    PartitionedQueueBackend,
    QueueGovernanceConfig,
    RedisLeaseQueue,
)

from strider_console.adapters.strider.commits import ReadConnection
from strider_console.services.delivery import CATALOG_V1


def partitions(client):
    return PartitionedQueueBackend.redis(
        "catalog_partitions",
        redis_client=client,
        num_partitions=2,
        enable_priority_fairness=False,
        governance=QueueGovernanceConfig(max_queue_size=200),
    )


def _platform(conn):
    return dict(
        conn.exec_driver_sql("""
        SELECT
        (SELECT COUNT(*) FROM schedule WHERE enabled=1) AS schedules,
        (SELECT COUNT(*) FROM dispatch_outbox WHERE phase NOT IN ('CONFIRMED','CANCELLED')) AS commands,
        (SELECT COUNT(*) FROM diagnostic_operation WHERE state='PENDING') AS replay,
        (SELECT COUNT(*) FROM run_operation WHERE state='PENDING') AS recovery,
        (SELECT COUNT(*) FROM execution WHERE exit_status NOT IN ('VERIFIED','NOT_STARTED')) AS writers,
        (SELECT COUNT(*) FROM resource_claim WHERE crawl_run_id IS NOT NULL) AS claims
    """)
        .mappings()
        .one()
    )


def _catalog(conn, runs, counts, blocked):
    db = ReadConnection(conn)
    stock = task_inventory(MysqlTaskSource("catalog_batch_tasks", ["id"], mysqldb=db))
    counts["source"] = stock.counts
    size = len(CATALOG_V1)
    if not stock.counts or stock.counts["succeeded"] != size or stock.counts["total"] != size:
        blocked.append("source." + (stock.missing or "unsettled"))
    totals = dict(
        conn.exec_driver_sql("""
        SELECT
        (SELECT COUNT(*) FROM catalog_batches) AS batches,
        (SELECT COUNT(*) FROM catalog_batches WHERE is_done<>1 OR opening_stage<>'ready'
          OR done_count<>total_count OR fail_count<>0) AS open_batches,
        (SELECT COUNT(*) FROM strider_task_dispatches
          WHERE source_settled<>1 OR status<>'COMPLETED') AS unsettled,
        (SELECT COUNT(*) FROM strider_task_tree_nodes WHERE status<>'SUCCEEDED') AS unfinished_nodes
    """)
        .mappings()
        .one()
    )
    counts["all_batches"] = totals
    if totals != {"batches": len(runs), "open_batches": 0, "unsettled": 0, "unfinished_nodes": 0}:
        blocked.append("dispatch.unsettled")
    known = {rid.encode(): size for rid in runs.values()}
    for table in (
        "strider_task_dispatches",
        "strider_task_tree_nodes",
        "strider_sink_receipts",
        "strider_task_fences",
    ):
        actual = dict(
            conn.exec_driver_sql(
                f"SELECT BINARY run_id, COUNT(*) FROM {table} GROUP BY BINARY run_id"
            ).all()
        )
        if actual != known:
            blocked.append(table + ".coverage")
    store = MysqlTaskDispatchStore(db)
    for stage, rid in runs.items():
        dispatch = dispatch_inventory(store, rid)
        counts[stage + ".dispatch"] = dispatch.counts
        if not dispatch.counts or any(dispatch.counts.values()):
            blocked.append(stage + ".dispatch." + (dispatch.missing or "pending"))
        params = (rid,)
        rows = conn.exec_driver_sql(
            "SELECT product_key,price_cents FROM products WHERE runtime_run_id=%s",
            params,
        ).all()
        receipts = (
            conn.exec_driver_sql(
                "SELECT request_id FROM strider_sink_receipts WHERE run_id=%s ORDER BY request_id",
                params,
            )
            .scalars()
            .all()
        )
        counts[stage + ".receipts"] = len(receipts)
        if len(rows) != size or dict(rows) != CATALOG_V1 or receipts != sorted(CATALOG_V1):
            blocked.append(stage + ".delivery")
        # 每次只开一批；即便所有行已被下一批复用也按派发归属核对原关批。
        closed = conn.exec_driver_sql(
            """
            SELECT b.id,b.batch_epoch,COUNT(*),COUNT(DISTINCT d.task_id)
            FROM strider_task_dispatches d JOIN catalog_batches b
            ON d.batch_id=CAST(b.id AS CHAR) AND d.batch_epoch=b.batch_epoch
            WHERE d.run_id=%s AND d.task_table='catalog_batch_tasks' AND b.total_count=%s
            AND b.batch_name='catalog_daily' GROUP BY b.id,b.batch_epoch
        """,
            (rid, size),
        ).all()
        counts[stage + ".batch"] = [list(row) for row in closed]
        if len(closed) != 1 or closed[0][2:] != (size, size):
            blocked.append(stage + ".batch")


def _control(client, runs, counts, blocked):
    prefixes = tuple(f"sc:{{{stage}}}:" for stage in runs)
    if any(not key.startswith(prefixes) for key in client.scan_iter()):
        blocked.append("control.unregistered_namespace")
    for stage, rid in runs.items():
        store = RedisRunStore(client, stage)
        commands = command_inventory(RedisCommandQueue(client, stage))
        counts[stage + ".commands"] = commands
        if any(commands.values()):
            blocked.append(stage + ".commands")
        record = store.get(rid)
        if (
            not record
            or record.status.value != "succeeded"
            or record.launch_pending
            or record.termination_unverified
            or record.exit_code != 0
            or not record.terminal_receipt
            or record.terminal_receipt.get("owner_epoch") != record.owner_epoch
            or store.count_active_runs()
            or set(client.scan_iter(match=f"sc:{{{stage}}}:run:*")) != {f"sc:{{{stage}}}:run:{rid}"}
        ):
            blocked.append(stage + ".exit")


def _queues(client, runs, counts, blocked):
    def check(label, inventory):
        counts[label] = inventory
        for name, value in inventory.items():
            if value != 0:
                blocked.append(label + "." + name)

    shards = partitions(client)
    split = asdict(partition_inventory(shards))
    parts = split.pop("partitions")
    check("coordinator", split)
    prefixes = ["sq_coord:{catalog_partitions}:"]
    for idx, bands in enumerate(parts):
        check(f"partition.{idx}", bands["all"])
        prefixes.append(f"sq:{{catalog_partitions:p{idx}}}:")
    for stage, rid in runs.items():
        ns = "catalog_batch:" + rid
        queue = RedisLeaseQueue(ns, redis_client=client)
        outbox = RedisEventOutboxStore(ns, redis_client=client)
        prefixes.extend([f"sq:{{{ns}}}:", f"strider:evoutbox:{{{ns}}}:"])
        check(stage + ".queue", queue_inventory(queue))
        events = event_inventory(outbox)
        succeeded = events.pop("succeeded")
        check(stage + ".events", events)
        counts[stage + ".delivered"] = succeeded
        if succeeded != len(CATALOG_V1):
            blocked.append(stage + ".events.coverage")
        if set(client.zrange(queue.key_completed, 0, -1)) != set(CATALOG_V1):
            blocked.append(stage + ".queue.coverage")
    if any(not key.startswith(tuple(prefixes)) for key in client.scan_iter()):
        blocked.append("queue.unregistered_namespace")


def inspect_drain(platform, business, control, queue, runs):
    """仅适用于专用的单批目录存储。runs 是所有控制命名空间到运行 ID 的冻结清单。"""
    counts, blocked = {}, []
    if not runs or len(set(runs.values())) != len(runs):
        return {"counts": counts, "blocked": ["scope.unknown"]}
    for label, engine in (("platform", platform), ("catalog", business)):
        try:
            with engine.connect() as conn:
                conn.exec_driver_sql("START TRANSACTION READ ONLY")
                if label == "platform":
                    counts[label] = _platform(conn)
                    blocked.extend("platform." + k for k, v in counts[label].items() if v != 0)
                else:
                    _catalog(conn, runs, counts, blocked)
        except (sa.exc.DBAPIError, pymysql.MySQLError):
            blocked.append(label + ".unknown")
    for label, probe, client in (
        ("control", _control, control),
        ("queue", _queues, queue),
    ):
        try:
            probe(client, runs, counts, blocked)
        except RedisError:
            blocked.append(label + ".unknown")
    return {"counts": counts, "blocked": blocked}


def upgrade_catalog(db):
    """仅在停写副本已完成恢复核对后由运维入口显式调用，不在 Worker 启动时迁移。"""
    for store in (MysqlTaskDispatchStore(db), MysqlReceiptStore(db)):
        store.migrate_identity_schema()
        store.ensure_schema()
    MysqlTaskSource("catalog_batch_tasks", ["id"], mysqldb=db).ensure_schema()
    MysqlBatchCoordinator("catalog_batches", "catalog_daily", mysqldb=db).ensure_schema()

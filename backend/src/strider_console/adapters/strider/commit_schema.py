"""只读核对 a3 写端的标准三表。建表和升级归写端的停写步骤。"""

RECEIPTS = "strider_sink_receipts"
FENCES = "strider_task_fences"
COMMITS = "strider_sink_commits"

_COLUMNS = {
    RECEIPTS: {
        "id": "bigint", "run_id": "varchar", "request_id": "varchar", "item_key": "varchar",
        "pipeline_name": "varchar", "fencing_token": "bigint", "created_at": "double",
    },
    FENCES: {
        "run_id": "varchar", "request_id": "varchar", "fencing_token": "bigint",
        "updated_at": "double", "seed_batch_size": "int",
    },
    COMMITS: {
        "commit_id": "char", "run_id": "varchar", "sink_id": "varchar", "request_id": "varchar",
        "target_table": "varchar", "fencing_token": "bigint", "write_policy": "varchar", "result": "json",
    },
}
_PRIMARY = {FENCES: ["run_id", "request_id"], RECEIPTS: ["id"], COMMITS: ["commit_id"]}
_IDENTITY_WIDTHS = {"run_id": 64, "request_id": 128, "sink_id": 255, "item_key": 64, "pipeline_name": 255}
_RECEIPT_KEY = ["run_id", "request_id", "item_key", "pipeline_name"]


def check_commit_schema(cursor):
    tables = (RECEIPTS, FENCES, COMMITS)
    cursor.execute(
        "SELECT c.TABLE_NAME,c.COLUMN_NAME,c.DATA_TYPE,c.IS_NULLABLE,c.COLLATION_NAME,"
        "c.CHARACTER_MAXIMUM_LENGTH,c.EXTRA,t.ENGINE FROM information_schema.COLUMNS c "
        "JOIN information_schema.TABLES t USING (TABLE_SCHEMA,TABLE_NAME) "
        "WHERE c.TABLE_SCHEMA=DATABASE() AND c.TABLE_NAME IN (%s,%s,%s)", tables,
    )
    columns = {table: {} for table in tables}
    for table, name, kind, nullable, collation, length, extra, engine in cursor.fetchall():
        if table not in columns or name not in _COLUMNS[table]:
            continue
        if (engine != "InnoDB" or (nullable == "YES") != (name == "seed_batch_size")
                or (name in _IDENTITY_WIDTHS and (
                    collation != "utf8mb4_0900_bin" or not length or length < _IDENTITY_WIDTHS[name]
                ))
                or (name == "id" and "auto_increment" not in extra)
                or (name == "commit_id" and length != 32)):
            raise ValueError("事务证据表引擎或身份列不匹配")
        columns[table][name] = kind
    if columns != _COLUMNS:
        raise ValueError("事务证据表列不完整")
    cursor.execute(
        "SELECT TABLE_NAME,INDEX_NAME,NON_UNIQUE,COLUMN_NAME,SUB_PART FROM information_schema.STATISTICS "
        "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN (%s,%s,%s) ORDER BY SEQ_IN_INDEX", tables,
    )
    indexes = {}
    for table, name, non_unique, column, prefix in cursor.fetchall():
        indexes.setdefault((table, name, non_unique), []).append(column if prefix is None else None)
    # INSERT IGNORE 在额外的短唯一键冲突时也返回 0，会将合法拆批误报成重复。
    for (table, _, non_unique), key in indexes.items():
        if non_unique or table not in (FENCES, RECEIPTS) or set(_PRIMARY[table]) <= set(key):
            continue
        if table != RECEIPTS or not set(_RECEIPT_KEY) <= set(key):
            raise ValueError("额外的唯一约束改变了收据或围栏身份")
    if (
        any(indexes.get((table, "PRIMARY", 0)) != key for table, key in _PRIMARY.items())
        or indexes.get((COMMITS, "by_sink", 1)) != ["run_id", "sink_id", "commit_id"]
        or not any(table == RECEIPTS and not non_unique
                   and key == _RECEIPT_KEY
                   for (table, _, non_unique), key in indexes.items())
    ):
        raise ValueError("事务证据表索引不匹配")

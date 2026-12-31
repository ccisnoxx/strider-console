"""测试专用 SQLite 兼容层：让依赖 MySQL 方言特性的平台核心事务可在本地无 MySQL 环境下真实运行。"""

import json
import re
import sqlite3
from functools import cache, lru_cache
from pathlib import Path
from datetime import UTC, datetime, timedelta

import sqlalchemy as sa
from sqlalchemy.dialects.mysql import DATETIME as MySQLDateTime
from sqlalchemy.dialects.mysql.dml import OnDuplicateClause
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.functions import GenericFunction

from strider_console.models import metadata


class _SqliteUtcTimestamp(GenericFunction):
    """让 SQLite 下 sa.func.utc_timestamp(6) 返回 Python datetime 而非裸字符串。"""

    name = "utc_timestamp"
    type = sa.DateTime()
    inherit_cache = True


@compiles(MySQLDateTime, "sqlite")
def _compile_mysql_datetime(type_, compiler, **kw):
    return "DATETIME"


@compiles(OnDuplicateClause, "sqlite")
def _compile_on_duplicate(clause, compiler, **kw):
    table = next(iter(clause.update.keys())).table if not isinstance(next(iter(clause.update.keys())), str) else None
    # OnDuplicateClause.update maps column name/Column to SQL expression; inspect compiler.stack for target table.
    if table is None:
        selectable = compiler.stack[-1]["selectable"]
        table = selectable.table if hasattr(selectable, "table") else selectable
    pk_cols = [col.name for col in table.primary_key.columns]
    conflict_target = ", ".join(compiler.preparer.quote(c) for c in pk_cols)
    assignments = []
    for key, val in clause.update.items():
        col_name = compiler.preparer.quote(key.name if hasattr(key, "name") else str(key))
        val_expr = val if hasattr(val, "_compiler_dispatch") else sa.literal(val)
        val_sql = compiler.process(val_expr, **kw)
        assignments.append(f"{col_name} = {val_sql}")
    return f"ON CONFLICT ({conflict_target}) DO UPDATE SET {', '.join(assignments)}"


def _json_unquote(value):
    if value is None:
        return None
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
            if isinstance(decoded, str):
                return decoded
        except ValueError:
            pass
    return value


def _utc_timestamp(*args):
    return datetime.now(UTC).replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S.%f")


def _timestampadd_second(seconds, ts):
    if seconds is None or ts is None:
        return None
    dt = datetime.fromisoformat(str(ts))
    return (dt + timedelta(seconds=int(seconds))).strftime("%Y-%m-%d %H:%M:%S.%f")


def _timestampdiff_second(start_ts, end_ts):
    if start_ts is None or end_ts is None:
        return None
    start_dt = datetime.fromisoformat(str(start_ts))
    end_dt = datetime.fromisoformat(str(end_ts))
    return int((end_dt - start_dt).total_seconds())


def _json_extract_star(doc, path):
    if doc is None or path is None:
        return None
    try:
        obj = json.loads(doc) if isinstance(doc, str) else doc
    except (TypeError, ValueError):
        return None
    if path == "$.*":
        if isinstance(obj, dict):
            return json.dumps(list(obj.values())) if obj else None
        if isinstance(obj, list):
            return json.dumps(obj) if obj else None
    return None


def _json_overlaps(left, right):
    if not left or not right:
        return 0
    try:
        a = json.loads(left)
        b = json.loads(right)
    except (TypeError, ValueError):
        return 0
    a_list = a if isinstance(a, list) else [a]
    b_list = b if isinstance(b, list) else [b]
    return int(bool(set(map(json.dumps, a_list)) & set(map(json.dumps, b_list))))


def _json_array(*args):
    return json.dumps(list(args))


_SQLITE_NOW_6 = "(strftime('%Y-%m-%d %H:%M:%f', 'now') || '000')"


# 仅缓存有限条 SQL 模板，参数仍由每次调用独立绑定。
@lru_cache(maxsize=256)
def _rewrite_sql(sql: str) -> str:
    # 将 MySQL 特有时间间隔与 timestampadd/timestampdiff 语法转换为保序 SQLite UDF，严禁对调 ? 占位符顺序。
    sql = re.sub(
        r"utc_timestamp\(([^)]+)\)\s*\+\s*INTERVAL\s+(\d+)\s+SECOND",
        r"TIMESTAMPADD_SECOND(\2, utc_timestamp(\1))",
        sql,
        flags=re.IGNORECASE,
    )
    sql = re.sub(
        r"timestampadd\(\s*SECOND\s*,",
        "TIMESTAMPADD_SECOND(",
        sql,
        flags=re.IGNORECASE,
    )
    sql = re.sub(
        r"timestampdiff\(\s*SECOND\s*,",
        "TIMESTAMPDIFF_SECOND(",
        sql,
        flags=re.IGNORECASE,
    )
    sql = re.sub(
        r"\bjson_overlaps\(\s*json_extract\(",
        "json_overlaps(json_extract_star(",
        sql,
        flags=re.IGNORECASE,
    )
    # 执行沿革先按 JSON_TYPE 确认是数组，再读取其长度。
    sql = re.sub(r"\bjson_length\(", "json_array_length(", sql, flags=re.IGNORECASE)
    sql = sql.replace("CURRENT_TIMESTAMP(6)", _SQLITE_NOW_6)
    return sql


def make_sqlite_engine(db_path: Path | None = None) -> sa.Engine:
    engine = _new_engine(db_path)
    if db_path is None and hasattr(sqlite3.Connection, "deserialize"):
        with engine.connect() as conn:
            conn.connection.driver_connection.deserialize(_empty_database())
    else:
        _sqlite_metadata().create_all(engine, checkfirst=db_path is not None)
    return engine


@cache
def _empty_database() -> bytes:
    """只缓存建表后的空库字节。每个内存库仍持有自己的连接和数据页。"""
    template = _new_engine(None)
    try:
        _sqlite_metadata().create_all(template, checkfirst=False)
        with template.connect() as conn:
            return conn.connection.driver_connection.serialize()
    finally:
        template.dispose()


def _new_engine(db_path: Path | None) -> sa.Engine:
    if db_path is None:
        engine = sa.create_engine(
            "sqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=sa.pool.StaticPool,
        )
    else:
        db_path = Path(db_path)
        db_path.parent.mkdir(parents=True, exist_ok=True)
        engine = sa.create_engine(
            f"sqlite:///{db_path}",
            connect_args={"check_same_thread": False, "timeout": 15.0, "isolation_level": None},
            poolclass=sa.pool.NullPool,
        )

    @sa.event.listens_for(engine, "connect")
    def _on_connect(dbapi_conn, _record):
        dbapi_conn.create_function("UTC_TIMESTAMP", 1, _utc_timestamp)
        dbapi_conn.create_function("TIMESTAMPADD_SECOND", 2, _timestampadd_second)
        dbapi_conn.create_function("TIMESTAMPDIFF_SECOND", 2, _timestampdiff_second)
        dbapi_conn.create_function("JSON_UNQUOTE", 1, _json_unquote, deterministic=True)
        dbapi_conn.create_function("JSON_EXTRACT_STAR", 2, _json_extract_star, deterministic=True)
        dbapi_conn.create_function("JSON_OVERLAPS", 2, _json_overlaps)
        dbapi_conn.create_function("JSON_ARRAY", -1, _json_array)
        cursor = dbapi_conn.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        if db_path is not None:
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA busy_timeout=15000")
        cursor.close()

    if db_path is not None:

        @sa.event.listens_for(engine, "begin")
        def _on_begin(conn):
            conn.exec_driver_sql("BEGIN IMMEDIATE")

    @sa.event.listens_for(engine, "before_cursor_execute", retval=True)
    def _before_exec(conn, cursor, statement, parameters, context, executemany):
        return _rewrite_sql(statement), parameters

    # SQLite 不支持 READ COMMITTED 隔离级别参数，在测试连接层透传忽略。
    orig_exec_options = engine.execution_options

    def _safe_exec_options(**opt):
        opt.pop("isolation_level", None)
        return orig_exec_options(**opt)

    engine.execution_options = _safe_exec_options
    return engine


@cache
def _sqlite_metadata() -> sa.MetaData:
    """只复用当前进程固定的模型定义，连接、表和数据仍按测试独立创建。"""
    # 仅在测试副本上移除 MySQL 特有表选项与虚拟列语法差异，原 models.metadata 不被修改。
    test_meta = sa.MetaData()
    for tbl in metadata.sorted_tables:
        cols = []
        for col in tbl.columns:
            if col.computed is not None:
                expr = str(col.computed.sqltext)
                cols.append(
                    sa.Column(
                        col.name,
                        sa.String(64),
                        sa.Computed(expr, persisted=False),
                    )
                )
            else:
                if isinstance(col.type, MySQLDateTime):
                    col_type = sa.DateTime()
                elif col.primary_key and isinstance(col.type, sa.BigInteger):
                    col_type = sa.Integer()
                else:
                    col_type = col.type
                server_default = col.server_default
                if server_default is not None and "CURRENT_TIMESTAMP(6)" in str(
                    getattr(server_default, "arg", "")
                ):
                    server_default = sa.text(_SQLITE_NOW_6)
                cols.append(
                    sa.Column(
                        col.name,
                        col_type,
                        primary_key=col.primary_key,
                        nullable=col.nullable,
                        unique=col.unique,
                        server_default=server_default,
                    )
                )
        constraints = []
        for cons in tbl.constraints:
            if isinstance(cons, sa.UniqueConstraint):
                constraints.append(
                    sa.UniqueConstraint(*[c.name for c in cons.columns], name=cons.name)
                )
        sa.Table(tbl.name, test_meta, *cols, *constraints)
    return test_meta

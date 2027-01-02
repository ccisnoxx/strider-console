"""在同一个只读 MySQL 快照内读取目标端事务收据与提交证据，支持每 sink 游标增量与单轮预算控制。"""

import hashlib
import json
import os
import time
from collections import Counter
from contextlib import contextmanager

import pymysql
import sqlalchemy as sa
from strider import exact_view
from strider.diagnostics import InventoryUnavailable

from strider_console.adapters.strider.commit_schema import check_commit_schema
from strider_console.io_deadline import IoDeadlineExceeded, remaining_io_timeout
from strider_console.services.commits import commit_evidence, update_evidence_digest, valid_commit
from strider_console.services.resources import matches_mysql_binding
from strider_console.services.settlement import allows_empty_spider, verify_snapshot_settlement

DEFAULT_COMMIT_BATCH_LIMIT = 500
DEFAULT_RECEIPT_ROW_LIMIT = 50000
DEFAULT_EVIDENCE_TIME_BUDGET_SEC = 2.5
_REQ_ID_CHUNK = 200
COMMIT_COLUMNS = "commit_id, request_id, target_table, fencing_token, write_policy, result"
RECEIPT_COLUMNS = "request_id, fencing_token"


class InvalidEvidence(ValueError):
    """证据行不满足读取合同，与存储暂不可用分开处理。"""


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
    """只借出当前 DBAPI 连接的游标，事务仍归预检或 SQLAlchemy 管理。"""

    def __init__(self, raw):
        self.raw = raw

    def get_connection(self):
        return self.raw, self.raw.cursor()

    def close_connection(self, conn, cursor):
        cursor.close()


def _decode_commit_rows(run_id: str, sink_id: str, page_rows) -> list[dict]:
    commits = []
    for cid, request_id, table, token, policy, raw_metrics in page_rows:
        try:
            metrics = json.loads(raw_metrics) if isinstance(raw_metrics, (str, bytes)) else raw_metrics
        except ValueError as exc:
            raise InvalidEvidence("提交指标无法解析") from exc
        if not isinstance(metrics, dict):
            raise InvalidEvidence("提交指标缺少结果对象")
        commits.append(
            {
                **metrics,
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


def _scope(conn, *, receipts=False, filtered=False):
    """冻结标识区分大小写。数据页、收据、封口及诊断不能继承业务表的宽松排序规则。"""
    column = "pipeline_name" if receipts else "sink_id"
    if conn.dialect.name == "sqlite":
        scope = f"WHERE run_id=:run COLLATE BINARY AND {column}=:sink COLLATE BINARY"
        return scope + (" AND request_id COLLATE BINARY IN :req_ids" if filtered else "")
    scope = f"WHERE run_id=CAST(:run AS BINARY) AND {column}=CAST(:sink AS BINARY)"
    return scope + (" AND CAST(request_id AS BINARY) IN :req_ids" if filtered else "")


def _read_commit_page(conn, run_id: str, sink_id: str, *, after_commit_id: str | None,
                      batch_limit: int, bounds=None):
    """按 commit_id 稳定游标分批读取提交证据，并在同一只读快照中读取完整封口水位。"""
    params = {"run": run_id, "sink": sink_id, "limit": batch_limit + 1}
    where = _scope(conn)
    if after_commit_id:
        where += " AND commit_id > :after"
        params["after"] = after_commit_id
    rows = conn.execute(
        sa.text(
            f"SELECT {COMMIT_COLUMNS} "
            f"FROM strider_sink_commits {where} ORDER BY commit_id LIMIT :limit"
        ),
        params,
    ).all()
    has_more = len(rows) > batch_limit
    commits = _decode_commit_rows(run_id, sink_id, rows[:batch_limit])
    total_count, min_id, max_id = bounds or _read_commit_seal_stats(conn, run_id, sink_id)
    seal = {
        "source_count": int(total_count or 0),
        "min_commit_id": min_id,
        "max_commit_id": max_id,
        "has_more": has_more,
        "page_last_commit_id": commits[-1]["commit_id"] if commits else after_commit_id,
    }
    return commits, seal


def _read_all_commits(conn, run, sink):
    """准入不能沿用旧水位。在同一事务读到末页，再与源端范围逐项对照。"""
    bounds = _read_commit_seal_stats(conn, run, sink)
    rows = []
    for page, seal in _commit_pages(conn, run, sink, bounds, default_evidence_batch_limit()):
        rows.extend(page)
    return rows, seal


def _commit_pages(conn, run, sink, bounds, limit, deadline=None):
    after, count = None, 0
    while True:
        remaining_io_timeout(3.0)
        if deadline is not None and time.monotonic() >= deadline:
            raise _ReadDeferred
        page, seal = _read_commit_page(
            conn, run, sink, after_commit_id=after, batch_limit=limit, bounds=bounds,
        )
        for row in page:
            cid = row["commit_id"]
            if (not isinstance(cid, str) or (after is not None and cid <= after)
                    or (not count and cid != bounds[1])):
                raise InvalidEvidence("提交游标或首项不一致")
            count += 1
            after = cid
        if not seal["has_more"]:
            if count != bounds[0] or after != bounds[2]:
                raise InvalidEvidence("提交范围不完整")
            yield page, seal
            return
        if not page or count >= bounds[0]:
            raise InvalidEvidence("提交游标未推进或水位不一致")
        yield page, seal


class _ReadDeferred(Exception):
    """本轮剩余预算不足以证明封口。"""


def _receipt_columns(identities):
    return RECEIPT_COLUMNS if identities is None else RECEIPT_COLUMNS + ", id, item_key"


def _count_receipts(rows, identities):
    for request, token, *identity in rows:
        if identities is not None:
            receipt_id, item_key = identity
            if (not request or not item_key or type(token) is not int or token < 0
                    or type(receipt_id) is not int or receipt_id < 1 or receipt_id in identities):
                raise InvalidEvidence("收据身份不完整")
            identities[receipt_id] = (request, token, item_key)
        yield request, token


def _read_filtered_inputs(conn, run_id: str, sink_id: str, request_ids: set[str], identities):
    """仅按目标 request_id 集合查询收据与提交证据，供诊断路径避免扫描大运行全表。"""
    req_list = sorted(request_ids)
    receipts: Counter = Counter()
    commits: list[dict] = []
    if not req_list:
        return receipts, commits
    receipt_stmt = sa.text(
        f"SELECT {_receipt_columns(identities)} FROM strider_sink_receipts "
        + _scope(conn, receipts=True, filtered=True)
    ).bindparams(sa.bindparam("req_ids", expanding=True))
    commit_stmt = sa.text(
        f"SELECT {COMMIT_COLUMNS} "
        "FROM strider_sink_commits "
        f"{_scope(conn, filtered=True)} ORDER BY commit_id"
    ).bindparams(sa.bindparam("req_ids", expanding=True))
    for idx in range(0, len(req_list), _REQ_ID_CHUNK):
        chunk = req_list[idx : idx + _REQ_ID_CHUNK]
        receipt_rows = conn.execute(receipt_stmt, {"run": run_id, "sink": sink_id, "req_ids": chunk})
        receipts.update(_count_receipts(receipt_rows, identities))
        rows = conn.execute(commit_stmt, {"run": run_id, "sink": sink_id, "req_ids": chunk}).all()
        commits.extend(_decode_commit_rows(run_id, sink_id, rows))
    return receipts, commits


class ReadInputsResult(dict):
    """兼容 dict[str, dict] 的 read_inputs 返回值，附带跨轮公平调度的 next_sink 起点。"""

    def __init__(self, *args, next_sink: str | None = None, **kwargs):
        super().__init__(*args, **kwargs)
        self.next_sink = next_sink


def _rotate_sinks(sinks: list[str], start_sink: str | None) -> list[str]:
    if not sinks or not start_sink:
        return list(sinks)
    if start_sink in sinks:
        idx = sinks.index(start_sink)
        return sinks[idx:] + sinks[:idx]
    for idx, name in enumerate(sinks):
        if name >= start_sink:
            return sinks[idx:] + sinks[:idx]
    return list(sinks)


def _read_commit_seal_stats(conn, run_id: str, sink_id: str) -> tuple[int, str | None, str | None]:
    total_count, min_id, max_id = conn.execute(
        sa.text(
            "SELECT COUNT(*), MIN(commit_id), MAX(commit_id) "
            f"FROM strider_sink_commits {_scope(conn)}"
        ),
        {"run": run_id, "sink": sink_id},
    ).one()
    return int(total_count or 0), min_id, max_id


def _read_receipt_count(conn, run_id: str, sink_id: str) -> int:
    return int(
        conn.execute(
            sa.text(
                "SELECT COUNT(*) FROM strider_sink_receipts "
                + _scope(conn, receipts=True)
            ),
            {"run": run_id, "sink": sink_id},
        ).scalar()
        or 0
    )


def _read_bounded_receipts(
    conn,
    run_id: str,
    sink_id: str,
    *,
    max_receipt_rows: int | None,
    known_total: int | None = None,
    identities=None,
):
    if max_receipt_rows is not None:
        total = _read_receipt_count(conn, run_id, sink_id) if known_total is None else known_total
        if total > max_receipt_rows:
            return None, "receipt_budget_exceeded"
        if total == 0:
            return Counter(), None
    if identities is not None:
        # v2 先把提交送入校验器，再在同一事务中按主键流式核账。
        return Counter(), None
    rows = conn.execute(
        sa.text(
            f"SELECT {_receipt_columns(identities)} FROM strider_sink_receipts "
            + _scope(conn, receipts=True)
        ),
        {"run": run_id, "sink": sink_id},
    )
    return Counter(_count_receipts(rows, identities)), None


def _ordered_receipts(conn, run, sink, deadline):
    after = None
    size = min(default_receipt_row_limit(), 5000)
    query = "SELECT id, request_id, fencing_token, item_key FROM strider_sink_receipts " + _scope(conn, receipts=True)
    while True:
        if deadline is not None and time.monotonic() >= deadline:
            raise _ReadDeferred
        # 首批不得跳过异常的非正主键。
        sql = query + (" AND id>:after" if after is not None else "") + " ORDER BY id LIMIT :size"
        page = conn.execute(sa.text(sql), {"run": run, "sink": sink, "after": after, "size": size}).all()
        for receipt_id, request, token, item in page:
            yield receipt_id, (request, token, item)
            after = receipt_id
        if len(page) < size:
            return


def _resume_receipts(conn, target, run, sink, commits, deadline, continuity):
    from strider.pipelines.receipt_progress import ReceiptProgress

    scope, prior, total = continuity
    progress = ReceiptProgress(commits, scope=[*scope, run, sink], total=total, prior=prior)
    remaining = default_receipt_row_limit()
    while progress.seen < total:
        if remaining <= 0 or (deadline is not None and time.monotonic() >= deadline):
            if progress.seen:
                target["receipt_progress"] = progress.checkpoint()
            raise _ReadDeferred
        size = min(5000, remaining, total - progress.seen)
        query = ("SELECT id,request_id,fencing_token,item_key FROM strider_sink_receipts "
                 + _scope(conn, receipts=True))
        if progress.after is not None:
            query += " AND id>:after"
        page = conn.execute(sa.text(query + " ORDER BY id LIMIT :size"),
                            dict(run=run, sink=sink, after=progress.after, size=size)).all()
        if len(page) != size:
            raise InvalidEvidence("收据范围不完整")
        progress.consume(page)
        remaining -= size
    if total:
        target["receipt_progress"] = progress.checkpoint()
    target["receipts"] = progress.counts


def _verify_v2(conn, target, run, sink, table, identities, limit, deadline, continuity):
    """每轮重核提交全集。只有版本和范围可重验的标准表才能沿用收据前缀。"""
    receipts = target["receipts"]
    rows = target["commits"]
    if receipts is None:
        if not all(valid_commit(row, run, sink, table, version="2") for row in rows):
            raise InvalidEvidence("分页提交明细不完整")
        return

    seal = target.get("seal")
    if target.get("incremental") and seal["source_count"] != len(rows):
        bounds = (seal["source_count"], seal["min_commit_id"], seal["max_commit_id"])
        pages = _commit_pages(conn, run, sink, bounds, limit, deadline)
    else:
        pages = [(rows, seal)]

    digest = hashlib.sha256()

    def commits():
        for page, _ in pages:
            for row in page:
                if not valid_commit(row, run, sink, table, version="2"):
                    raise InvalidEvidence("提交明细不完整")
                update_evidence_digest(digest, row["commit_id"], commit_evidence(row, "2"))
                yield row

    def ordered():
        # 过滤诊断可能分多个 IN 段，不能把各段拼接顺序当成主键顺序。
        if seal is None:
            source = sorted(identities.items())
        else:
            source = _ordered_receipts(conn, run, sink, deadline)
        for rid, (request, token, item) in source:
            if seal is not None:
                receipts[request, token] += 1
            yield dict(run_id=run, sink_id=sink, receipt_id=rid, request_id=request,
                       fencing_token=token, item_key=item)

    try:
        if continuity is not None:
            _resume_receipts(conn, target, run, sink, commits(), deadline, continuity)
        else:
            exact_view.verify_receipt_batches(run, sink, commits(), ordered())
    except InventoryUnavailable as exc:
        if exc.reason == "storage_unavailable":
            target["error"] = "unavailable"
        elif exc.reason in ("orphan_receipt", "receipt_mismatch"):
            target["error"] = "receipt_mismatch"
        else:
            target["error"] = "invalid_evidence"
        return
    if deadline is not None and time.monotonic() >= deadline:
        raise _ReadDeferred
    target["evidence_digest"] = digest.hexdigest()


@contextmanager
def _sink_read(conn, target, run, sink, table, version, limit, deadline, continuity):
    identities = {} if version == "2" else None
    try:
        yield identities
        if "error" in target or target.get("recheck_deferred"):
            return
        if version == "2":
            _verify_v2(conn, target, run, sink, table, identities, limit, deadline, continuity)
        else:
            # v1 仅在历史快照显式冻结该版本时按原始表来源解码。
            for row in target["commits"]:
                row.setdefault("evidence_source", "sink_commit")
    except (sa.exc.DBAPIError, pymysql.MySQLError) as exc:
        db_error = getattr(exc, "orig", exc)
        target["error"] = (
            "missing_schema" if db_error.args and db_error.args[0] in (1054, 1146) else "unavailable"
        )
    except InvalidEvidence:
        target["error"] = "invalid_evidence"
    except _ReadDeferred:
        if not target.get("incremental"):
            target["error"] = "evidence_scan_incomplete"
            return
        target.update(receipts=None, stage="verify_receipts")
        target["seal"].update(receipts_pending=True, budget_exhausted=True)
        target.pop("recheck_unchanged", None)
    finally:
        if version == "2" and "error" in target:
            # 校验可以在任一页提前终止，不能把已见前缀归档为完整统计。
            target["receipts"] = None
            target.pop("receipt_progress", None)
            target.pop("recheck_unchanged", None)
            target.pop("receipt_distinct_requests", None)


def _outside_frozen_commits(cursor, run, sinks):
    cursor.execute(
        "SELECT 1 FROM strider_sink_commits WHERE run_id=CAST(%s AS BINARY) "
        "AND CAST(sink_id AS BINARY) NOT IN %s LIMIT 1",
        (run, tuple(sinks)),
    )
    return cursor.fetchone() is not None


def _outside_frozen_sinks(cursor, run, sinks):
    if _outside_frozen_commits(cursor, run, sinks):
        return True
    cursor.execute(
        "SELECT 1 FROM strider_sink_receipts WHERE run_id=CAST(%s AS BINARY) "
        "AND CAST(pipeline_name AS BINARY) NOT IN %s LIMIT 1",
        (run, tuple(sinks)),
    )
    return cursor.fetchone() is not None


def _snapshot_receipt_counts(cursor, run, sinks):
    """在同一只读快照中检查冻结范围并统计收据。None 表示越界，缺少的目标按零计。"""
    if _outside_frozen_commits(cursor, run, sinks):
        return None
    if len(sinks) in (1, 2):
        # 冻结目标是互异的字典键，每条收据最多匹配一个。总数不符即有越界行。
        # 单、双目标续读避免每轮按名称分组。更多目标仍用下方有界分组，避免列数随配置增长。
        match = "COUNT(CASE WHEN pipeline_name=CAST(%s AS BINARY) THEN 1 END)"
        cursor.execute(
            "SELECT COUNT(*), " + ", ".join([match] * len(sinks))
            + " FROM strider_sink_receipts WHERE run_id=CAST(%s AS BINARY)",
            (*sinks, run),
        )
        total, *counts = cursor.fetchone()
        return dict(zip(sinks, counts, strict=True)) if sum(counts) == total else None

    # 未声明的目标统一归入 NULL 组，返回的分组数最多为声明数加一。
    cursor.execute(
        "SELECT frozen_sink, COUNT(*) FROM ("
        "SELECT CASE WHEN CAST(pipeline_name AS BINARY) IN %s THEN pipeline_name END AS frozen_sink "
        "FROM strider_sink_receipts WHERE run_id=CAST(%s AS BINARY)) AS scoped GROUP BY frozen_sink",
        (tuple(sinks), run),
    )
    counts = dict(cursor.fetchall())
    return counts if counts.keys() <= set(sinks) else None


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
    sink_states: dict[str, dict] | None = None,
    start_sink: str | None = None,
    final_settlement: bool = False,
):
    run = snapshot["runtime_run_id"]
    inputs = ReadInputsResult()

    deadline: float | None = None
    if time_budget_sec is not None:
        try:
            eff_budget = remaining_io_timeout(float(time_budget_sec), minimum=0)
        except IoDeadlineExceeded:
            eff_budget = 0.0
        deadline = time.monotonic() + eff_budget

    commits_remaining = int(batch_limit) if batch_limit is not None else None
    receipt_cap = (
        max_receipt_rows
        if max_receipt_rows is not None
        else (default_receipt_row_limit() if batch_limit is not None else None)
    )

    eff_sink_states: dict[str, dict] = {}
    if sink_states is not None:
        eff_sink_states = dict(sink_states)
    elif hasattr(watermarks, "sink_states") and isinstance(watermarks.sink_states, dict):
        eff_sink_states = dict(watermarks.sink_states)

    eff_start_sink = start_sink
    if eff_start_sink is None and hasattr(watermarks, "next_sink"):
        raw_next = getattr(watermarks, "next_sink", None)
        if isinstance(raw_next, str) and raw_next:
            eff_start_sink = raw_next

    sink_targets = snapshot["deployment"]["sink_targets"]
    all_sinks = sorted(sink_targets.keys())
    adapter = verify_snapshot_settlement(snapshot)
    if adapter is None or not adapter.requires_mysql or adapter.version not in ("1", "2"):
        return ReadInputsResult({sink: {"error": "unsupported_settlement"} for sink in all_sinks})
    version = adapter.version
    epoch = None
    receipt_counts = None
    if version == "2":
        from strider.pipelines.receipt_progress import receipt_epoch

        if final_settlement and request_ids is None and max_receipt_rows is None:
            receipt_cap = None
        if conn.dialect.name != "mysql":
            return ReadInputsResult({sink: {"error": "missing_schema"} for sink in all_sinks})
        try:
            with conn.connection.cursor() as cursor:
                check_commit_schema(cursor)
                if final_settlement and batch_limit and request_ids is None and max_receipt_rows is None:
                    epoch = receipt_epoch(cursor)
                # 即使没有续读版本，分页的 sealed_recheck 仍需要当前快照的收据总数。
                if request_ids is None and (batch_limit is not None or receipt_cap is not None):
                    receipt_counts = _snapshot_receipt_counts(cursor, run, all_sinks)
                    outside = receipt_counts is None
                else:
                    outside = _outside_frozen_sinks(cursor, run, all_sinks)
                if outside:
                    return ReadInputsResult({sink: {"error": "unexpected_sink"} for sink in all_sinks})
        except ValueError:
            return ReadInputsResult({sink: {"error": "missing_schema"} for sink in all_sinks})
        except (pymysql.MySQLError, sa.exc.DBAPIError):
            return ReadInputsResult({sink: {"error": "unavailable"} for sink in all_sinks})

    if batch_limit is not None and request_ids is None:
        unfinished_sinks = [
            s
            for s in all_sinks
            if (eff_sink_states.get(s) or {}).get("stage") != "sealed_recheck"
        ]
        sealed_sinks = [
            s
            for s in all_sinks
            if (eff_sink_states.get(s) or {}).get("stage") == "sealed_recheck"
        ]
        ordered_unfinished = _rotate_sinks(unfinished_sinks, eff_start_sink)
        ordered_sealed = _rotate_sinks(sealed_sinks, eff_start_sink)
        ordered_sinks = ordered_unfinished + ordered_sealed
    else:
        ordered_unfinished = []
        ordered_sealed = []
        ordered_sinks = all_sinks

    remaining_unfinished = len(ordered_unfinished)
    unvisited_starved: list[str] = []
    partial_unfinished: list[str] = []

    for sink in ordered_sinks:
        table = sink_targets[sink]
        target = inputs[sink] = {"receipts": None, "commits": None}
        if not matches_mysql_binding(snapshot["resource_keys"], server, database, table=table):
            target["error"] = "binding_mismatch"
            if sink in ordered_unfinished:
                remaining_unfinished = max(0, remaining_unfinished - 1)
            continue
        if final_settlement and version == "2" and batch_limit and deadline is not None:
            target["seal_deadline"] = deadline
        receipt_total = receipt_counts.get(sink, 0) if receipt_counts is not None else None
        continuity = None
        if epoch is not None:
            continuity = (
                [server, database, table, epoch],
                (eff_sink_states.get(sink) or {}).get("receipt_progress"),
                receipt_total,
            )
        with _sink_read(conn, target, run, sink, table, version, batch_limit, deadline, continuity) as identities:
            # 历史调用保留 v1 的只读列和开销，v2 在相同查询中取真实收据身份。
            identity_args = {"identities": identities} if identities is not None else {}
            if request_ids is not None:
                receipts, commits = _read_filtered_inputs(conn, run, sink, set(request_ids), identities)
                target["receipts"] = receipts
                target["commits"] = commits
                continue

            if batch_limit is not None:
                after = (watermarks or {}).get(sink)
                prior = eff_sink_states.get(sink) or {}
                prior_stage = prior.get("stage") or "scan_commits"
                is_sealed_recheck = prior_stage == "sealed_recheck"

                if is_sealed_recheck:
                    # 阶段 3（已封口复核）：绝不抢占未完成 sink 预算；v2 需精确复核来源。
                    if deadline is not None and time.monotonic() >= deadline:
                        target["commits"] = []
                        target["incremental"] = True
                        target["after_commit_id"] = after
                        target["stage"] = "sealed_recheck"
                        target["recheck_deferred"] = True
                        target["seal"] = {
                            "source_count": prior.get("commit_count"),
                            "min_commit_id": prior.get("min_commit_id"),
                            "max_commit_id": prior.get("max_commit_id"),
                            "has_more": True,
                            "budget_exhausted": True,
                            "page_last_commit_id": after,
                        }
                        continue

                    source_count, min_id, max_id = _read_commit_seal_stats(conn, run, sink)
                    if receipt_total is None:
                        receipt_total = _read_receipt_count(conn, run, sink)
                    if receipt_cap is not None and receipt_total > receipt_cap:
                        target["error"] = "receipt_budget_exceeded"
                        target["stage"] = "verify_receipts"
                        continue

                    prior_count = prior.get("commit_count")
                    prior_min = prior.get("min_commit_id")
                    prior_max = prior.get("max_commit_id")
                    prior_receipts = prior.get("receipt_count")
                    unchanged = (
                        prior.get("sealed") is True
                        and prior.get("complete") is True
                        and prior_count is not None
                        and source_count == prior_count
                        and min_id == prior_min
                        and max_id == prior_max
                        and prior_receipts is not None
                        and receipt_total == prior_receipts
                    )
                    if unchanged:
                        target["commits"] = []
                        target["incremental"] = True
                        target["after_commit_id"] = after
                        target["stage"] = "sealed_recheck"
                        target["recheck_unchanged"] = True
                        if version == "2":
                            target["receipts"], _ = _read_bounded_receipts(
                                conn, run, sink, max_receipt_rows=receipt_cap,
                                known_total=receipt_total, identities=identities,
                            )
                        elif receipt_total == 0:
                            target["receipts"] = Counter()
                        if prior.get("receipt_distinct_requests") is not None:
                            target["receipt_distinct_requests"] = prior["receipt_distinct_requests"]
                        target["seal"] = {
                            "source_count": source_count,
                            "min_commit_id": min_id,
                            "max_commit_id": max_id,
                            "has_more": False,
                            "page_last_commit_id": after,
                            "receipt_count": receipt_total,
                        }
                        continue

                    # 源端统计发生变化（新增提交/丢失提交/收据变动）：降级回完整扫描+收据核验。
                    page_cap = commits_remaining if commits_remaining is not None else int(batch_limit)
                    if page_cap <= 0 or (deadline is not None and time.monotonic() >= deadline):
                        target["commits"] = []
                        target["incremental"] = True
                        target["after_commit_id"] = after
                        target["stage"] = "scan_commits"
                        target["seal"] = {
                            "source_count": source_count,
                            "min_commit_id": min_id,
                            "max_commit_id": max_id,
                            "has_more": True,
                            "budget_exhausted": True,
                            "page_last_commit_id": after,
                        }
                        unvisited_starved.append(sink)
                        continue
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
                        target["stage"] = "scan_commits"
                        partial_unfinished.append(sink)
                        continue
                    if deadline is not None and time.monotonic() >= deadline:
                        seal["receipts_pending"] = True
                        seal["budget_exhausted"] = True
                        target["stage"] = "verify_receipts"
                        partial_unfinished.append(sink)
                        continue
                    receipts, rec_err = _read_bounded_receipts(
                        conn, run, sink, max_receipt_rows=receipt_cap, known_total=receipt_total, **identity_args
                    )
                    target["stage"] = "verify_receipts"
                    if rec_err:
                        target["error"] = rec_err
                    else:
                        target["receipts"] = receipts
                    continue

                # 未完成 sink（阶段 1：scan_commits 或 阶段 2：verify_receipts）
                slots_left = max(1, remaining_unfinished)
                remaining_unfinished = max(0, remaining_unfinished - 1)

                if deadline is not None and time.monotonic() >= deadline:
                    target["commits"] = []
                    target["incremental"] = True
                    target["after_commit_id"] = after
                    target["stage"] = prior_stage
                    target["seal"] = {
                        "source_count": None,
                        "min_commit_id": None,
                        "max_commit_id": None,
                        "has_more": True,
                        "budget_exhausted": True,
                        "page_last_commit_id": after,
                    }
                    unvisited_starved.append(sink)
                    continue

                # 阶段 2（收据核验）：若提交已封口且源端统计未变，直接跳过重复提交分页进入收据核验。
                if prior_stage == "verify_receipts" and (
                    prior.get("commits_sealed") is True or prior.get("sealed") is True
                ):
                    source_count, min_id, max_id = _read_commit_seal_stats(conn, run, sink)
                    if (
                        prior.get("commit_count") is not None
                        and source_count == prior.get("commit_count")
                        and min_id == prior.get("min_commit_id")
                        and max_id == prior.get("max_commit_id")
                    ):
                        target["commits"] = []
                        target["incremental"] = True
                        target["after_commit_id"] = after
                        target["stage"] = "verify_receipts"
                        target["seal"] = {
                            "source_count": source_count,
                            "min_commit_id": min_id,
                            "max_commit_id": max_id,
                            "has_more": False,
                            "page_last_commit_id": after,
                        }
                        if deadline is not None and time.monotonic() >= deadline:
                            target["seal"]["receipts_pending"] = True
                            target["seal"]["budget_exhausted"] = True
                            partial_unfinished.append(sink)
                            continue
                        receipts, rec_err = _read_bounded_receipts(
                            conn, run, sink, max_receipt_rows=receipt_cap, known_total=receipt_total, **identity_args
                        )
                        if rec_err:
                            target["error"] = rec_err
                        else:
                            target["receipts"] = receipts
                        continue

                if commits_remaining is not None and commits_remaining <= 0:
                    target["commits"] = []
                    target["incremental"] = True
                    target["after_commit_id"] = after
                    target["stage"] = "scan_commits"
                    target["seal"] = {
                        "source_count": None,
                        "min_commit_id": None,
                        "max_commit_id": None,
                        "has_more": True,
                        "budget_exhausted": True,
                        "page_last_commit_id": after,
                    }
                    unvisited_starved.append(sink)
                    continue

                # 为每个未完成 sink 分配本轮最低公平配额，未用完的配额顺延给同轮后续未完成 sink。
                page_cap = (
                    max(1, commits_remaining // slots_left)
                    if commits_remaining is not None
                    else int(batch_limit)
                )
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
                    target["stage"] = "scan_commits"
                    partial_unfinished.append(sink)
                    continue
                if deadline is not None and time.monotonic() >= deadline:
                    seal["receipts_pending"] = True
                    seal["budget_exhausted"] = True
                    target["stage"] = "verify_receipts"
                    partial_unfinished.append(sink)
                    continue
                receipts, rec_err = _read_bounded_receipts(
                    conn, run, sink, max_receipt_rows=receipt_cap, known_total=receipt_total, **identity_args
                )
                target["stage"] = "verify_receipts"
                if rec_err:
                    target["error"] = rec_err
                else:
                    target["receipts"] = receipts
            else:
                receipts, rec_err = _read_bounded_receipts(
                    conn, run, sink, max_receipt_rows=receipt_cap, known_total=receipt_total, **identity_args
                )
                if rec_err:
                    target["error"] = rec_err
                    continue
                target["receipts"] = receipts
                target["commits"], target["seal"] = _read_all_commits(conn, run, sink)

    # 事务范围全空时再查本运行的 fence。单独残留的请求痕迹也不能当作从未执行。
    if (
        request_ids is None and allows_empty_spider(snapshot) and inputs
        and all(not d.get("error") and d.get("commits") == [] and d.get("receipts") == {}
                and (d.get("seal") or {}).get("source_count") == 0 for d in inputs.values())
    ):
        has_fence = conn.execute(sa.text(
            "SELECT 1 FROM strider_task_fences WHERE run_id=CAST(:run AS BINARY) LIMIT 1"
        ), {"run": run}).first() is not None
        for data in inputs.values():
            data["run_fence"] = has_fence

    # 计算并写入下一轮跨轮轮转起点：优先从本轮零机会被跳过的未完成 sink 开始，其次严格轮转跳过队首。
    next_sink: str | None = None
    if batch_limit is not None and request_ids is None and all_sinks:
        if unvisited_starved:
            next_sink = unvisited_starved[0]
        elif partial_unfinished:
            if len(partial_unfinished) > 1 and ordered_sinks and partial_unfinished[0] == ordered_sinks[0]:
                next_sink = partial_unfinished[1]
            else:
                next_sink = partial_unfinished[0]
        elif ordered_sinks:
            first_idx = all_sinks.index(ordered_sinks[0])
            next_sink = all_sinks[(first_idx + 1) % len(all_sinks)]
        inputs.next_sink = next_sink
        for sink in all_sinks:
            if sink in inputs:
                inputs[sink]["next_sink"] = next_sink

    return inputs

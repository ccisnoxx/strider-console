"""按运行、目标端和提交身份核算：支持增量游标摄取、完整性封口校验、紧凑摘要与安全清理。"""

import hashlib
import json
import re
from collections import Counter
from datetime import UTC, datetime, timedelta

import sqlalchemy as sa

from strider_console.models import (
    crawl_run,
    delivery_commit,
    delivery_summary,
    execution,
    resource_claim,
    run_event,
    run_operation,
)

COUNTS = (
    "receipt_reserved_count",
    "committed_count",
    "duplicate_count",
    "warning_count",
    "failed_count",
)
BREAKDOWN = ("inserted_count", "updated_count", "ignored_count")
MAX_INLINE_COMMIT_IDS = 50
MAX_INLINE_CONFLICTS = 50
LOOKUP_CHUNK = 500


def valid_commit(row, run, sink, table):
    if not isinstance(row, dict) or (
        row.get("run_id") != run
        or row.get("sink_id") != sink
        or row.get("target_table") != table
        or row.get("evidence_source") != "sink_commit"
        or row.get("ok") is not True
        or row.get("status") not in ("committed", "ignored", "partial_ignored")
        or row.get("write_policy") not in ("strict", "upsert", "ignore_duplicate")
        or not isinstance(row.get("commit_id"), str)
        or not re.fullmatch("[0-9a-f]{32}", row["commit_id"])
        or not isinstance(row.get("request_id"), str)
        or not row["request_id"]
        or type(row.get("fencing_token")) is not int
        or type(row.get("breakdown_ambiguous")) is not bool
        or any(type(row.get(k)) is not int or row[k] < 0 for k in COUNTS)
        or not row["receipt_reserved_count"]
        or row["failed_count"] != 0
        or row["committed_count"] > row["receipt_reserved_count"]
    ):
        return False
    for field in (*BREAKDOWN, "affected_rows"):
        value = row.get(field)
        if value is not None and (type(value) is not int or value < 0):
            return False
    if row["breakdown_ambiguous"]:
        return all(row.get(k) is None for k in BREAKDOWN)
    if any(
        row.get(k) is not None and row[k] > row["committed_count"]
        for k in ("inserted_count", "updated_count")
    ):
        return False
    if all(row.get(k) is not None for k in BREAKDOWN):
        return (
            row["inserted_count"] + row["updated_count"] == row["committed_count"]
            and row["committed_count"] + row["ignored_count"] == row["receipt_reserved_count"]
        )
    return True


def _digest_ids(ids: list[str]) -> str | None:
    if not ids:
        return None
    h = hashlib.sha256()
    for cid in ids:
        h.update(cid.encode("ascii"))
        h.update(b"\n")
    return "sha256:" + h.hexdigest()


def _receipt_digest(receipts: Counter | None) -> str | None:
    if receipts is None:
        return None
    h = hashlib.sha256()
    for (req_id, token), count in sorted(receipts.items()):
        h.update(
            json.dumps([req_id, token, count], ensure_ascii=False, separators=(",", ":")).encode(
                "utf-8"
            )
        )
        h.update(b"\n")
    return "sha256:" + h.hexdigest()


def _fetch_existing_by_ids(conn, key: dict, ids: list[str]) -> dict[str, dict]:
    """仅按本次 incoming commit_id 分块查询冲突校验，不整表全量拉回历史 payload。"""
    existing = {}
    if not ids:
        return existing
    dc = delivery_commit.c
    for i in range(0, len(ids), LOOKUP_CHUNK):
        chunk = ids[i : i + LOOKUP_CHUNK]
        rows = conn.execute(
            sa.select(dc.commit_id, dc.evidence)
            .filter_by(**key)
            .where(dc.commit_id.in_(chunk))
        ).all()
        for cid, evidence in rows:
            existing[cid] = evidence
    return existing


def _extract_evidence(row: dict) -> dict:
    # 不归档任意扩展字段、SQL 或业务正文。
    return {
        k: row.get(k)
        for k in (
            "request_id",
            "fencing_token",
            "target_table",
            "write_policy",
            "status",
            *COUNTS,
            *BREAKDOWN,
            "affected_rows",
            "breakdown_ambiguous",
        )
    }


def archived_watermarks(conn, run_id: str) -> dict[str, str]:
    """读取平台库每 sink 下轮增量扫描游标；若最新摘要标记需补扫乱序提交，则返回补扫游标（或从头开始）。"""
    dc = delivery_commit.c
    rows = conn.execute(
        sa.select(dc.sink_id, sa.func.max(dc.commit_id))
        .where(dc.crawl_run_id == run_id)
        .group_by(dc.sink_id)
    ).all()
    watermarks = {sink_id: max_cid for sink_id, max_cid in rows if max_cid}

    ds = delivery_summary.c
    latest_rev = (
        sa.select(ds.sink_id, sa.func.max(ds.revision).label("max_rev"))
        .where(ds.crawl_run_id == run_id, ds.scope == "run")
        .group_by(ds.sink_id)
        .subquery()
    )
    summary_rows = conn.execute(
        sa.select(ds.sink_id, ds.summary)
        .join(
            latest_rev,
            sa.and_(
                ds.sink_id == latest_rev.c.sink_id,
                ds.revision == latest_rev.c.max_rev,
            ),
        )
        .where(ds.crawl_run_id == run_id, ds.scope == "run")
    ).all()
    for sink_id, summary in summary_rows:
        wm = summary.get("watermark") if isinstance(summary, dict) else None
        if isinstance(wm, dict) and wm.get("rescan_required"):
            cursor = wm.get("cursor")
            if isinstance(cursor, str) and cursor:
                watermarks[sink_id] = cursor
            else:
                watermarks.pop(sink_id, None)
    return watermarks


def _collect(
    conn,
    key,
    run,
    table,
    rows,
    issues,
    persist,
    *,
    incremental=False,
    seal=None,
    after_commit_id=None,
):
    dc = delivery_commit.c
    incoming_ids = [
        row["commit_id"]
        for row in rows
        if isinstance(row, dict) and isinstance(row.get("commit_id"), str)
    ]
    existing_subset = _fetch_existing_by_ids(conn, key, sorted(set(incoming_ids)))

    batch_current = {}
    conflicts = {}
    for row in rows:
        if not valid_commit(row, run, key["sink_id"], table):
            issues.add("invalid_evidence")
            continue
        cid = row["commit_id"]
        evidence = _extract_evidence(row)
        original = existing_subset.get(cid, batch_current.get(cid))
        if original is not None and evidence != original:
            conflicts[cid] = evidence
            issues.add("commit_conflict")
            continue
        batch_current[cid] = evidence

    if persist:
        fresh = [
            {**key, "commit_id": cid, "evidence": value}
            for cid, value in batch_current.items()
            if cid not in existing_subset
        ]
        if fresh:
            for i in range(0, len(fresh), LOOKUP_CHUNK):
                conn.execute(delivery_commit.insert(), fresh[i : i + LOOKUP_CHUNK])

    if incremental:
        # 增量模式：通过封口证明核对总数与首尾范围，绝不把部分读取误判为全部读完。
        archived_count, archived_min, archived_max = conn.execute(
            sa.select(sa.func.count(), sa.func.min(dc.commit_id), sa.func.max(dc.commit_id))
            .select_from(delivery_commit)
            .filter_by(**key)
        ).one()
        archived_count = int(archived_count or 0)
        if not persist:
            # 非持久化预演时合并内存中新批计数
            all_known_ids = set(
                conn.scalars(sa.select(dc.commit_id).filter_by(**key)).all()
            ) | set(batch_current)
            archived_count = len(all_known_ids)
            archived_min = min(all_known_ids) if all_known_ids else None
            archived_max = max(all_known_ids) if all_known_ids else None

        sealed = False
        rescan_required = False
        source_total = None
        next_cursor = archived_max
        if isinstance(seal, dict):
            page_last = seal.get("page_last_commit_id")
            if seal.get("budget_exhausted") or seal.get("source_count") is None:
                issues.add("evidence_scan_incomplete")
                # 预算耗尽或本轮未取得封口统计时，保留当前推进到的游标；若处于补扫中途则保持补扫标记。
                next_cursor = page_last if page_last is not None else after_commit_id
                if archived_max is not None and (next_cursor is None or next_cursor < archived_max):
                    rescan_required = True
            else:
                source_total = int(seal["source_count"])
                s_min = seal.get("min_commit_id")
                s_max = seal.get("max_commit_id")
                has_more = bool(seal.get("has_more"))
                if (
                    source_total < archived_count
                    or (archived_min is not None and s_min is not None and s_min > archived_min)
                    or (archived_max is not None and s_max is not None and s_max < archived_max)
                ):
                    issues.add("commit_missing")
                elif (
                    not has_more
                    and archived_count == source_total
                    and (source_total == 0 or (archived_min == s_min and archived_max == s_max))
                ):
                    sealed = True
                    next_cursor = archived_max
                else:
                    issues.add("evidence_scan_incomplete")
                    if has_more:
                        next_cursor = page_last if page_last is not None else archived_max
                        if archived_max is not None and (
                            next_cursor is None or next_cursor < archived_max
                        ):
                            rescan_required = True
                    elif not issues.intersection({"invalid_evidence", "commit_conflict"}):
                        # commit_id 为随机 uuid4().hex，恢复或乱序批次可能出现 <= after_commit_id 的新提交；
                        # 已扫至尾部但归档数/边界落后时重置游标从头有界补扫，消除永久活锁。
                        next_cursor = None
                        rescan_required = True
        else:
            issues.add("evidence_scan_incomplete")

        # 汇总统计从已归档集合聚合（persist=False 时并入本批内存记录）
        archived_rows = dict(
            conn.execute(sa.select(dc.commit_id, dc.evidence).filter_by(**key)).all()
        )
        if not persist:
            for cid, ev in batch_current.items():
                archived_rows.setdefault(cid, ev)
        watermark = {
            "cursor": next_cursor,
            "sealed": sealed,
            "source_total": source_total,
            **({"rescan_required": True} if rescan_required else {}),
        }
        return archived_rows, conflicts, watermark

    # 全量快照模式：仅查轻量的 commit_id 列核对是否有历史记录消失（commit_missing）
    known_ids = set(conn.scalars(sa.select(dc.commit_id).filter_by(**key)).all())
    if known_ids - batch_current.keys() - conflicts.keys():
        issues.add("commit_missing")
    max_cid = max(batch_current) if batch_current else None
    watermark = {
        "cursor": max_cid,
        "sealed": "unavailable" not in issues,
        "source_total": len(batch_current),
    }
    return batch_current, conflicts, watermark


def _summary(key, table, current, receipts, minimum, issues, *, watermark=None):
    reserved = Counter()
    for item in current.values():
        reserved[item["request_id"], item["fencing_token"]] += item["receipt_reserved_count"]
    covered = count = None
    if receipts is not None:
        count = sum(receipts.values())
        if not issues.intersection(
            {"unavailable", "invalid_evidence", "evidence_scan_incomplete", "receipt_budget_exceeded"}
        ):
            covered = sum((reserved & receipts).values())
            if reserved != receipts:
                issues.add("receipt_mismatch")
    if not current:
        issues.add("no_evidence")

    def total(field):
        values = [item[field] for item in current.values()]
        return sum(values) if values and None not in values else None

    totals = {name: total(name) for name in (*COUNTS, *BREAKDOWN, "affected_rows")}
    ambiguous = any(item["breakdown_ambiguous"] for item in current.values())
    gate = None
    if minimum is not None:
        inserted = totals["inserted_count"]
        if issues or ambiguous or inserted is None:
            verdict = "UNKNOWN"
        else:
            verdict = "PASSED" if inserted >= minimum else "FAILED"
        gate = {"minimum": minimum, "verdict": verdict}
    sorted_ids = sorted(current)
    inline_ids = sorted_ids[:MAX_INLINE_COMMIT_IDS]
    return {
        "sink_id": key["sink_id"],
        "scope": "run",
        "target_table": table,
        "evidence_source": "sink_commit",
        "commit_count": len(sorted_ids),
        "commit_range": {"first": sorted_ids[0], "last": sorted_ids[-1]} if sorted_ids else None,
        "commit_digest": _digest_ids(sorted_ids),
        "commit_ids": inline_ids,
        "commit_ids_truncated": len(sorted_ids) > MAX_INLINE_COMMIT_IDS,
        **({"watermark": watermark} if watermark is not None else {}),
        **totals,
        "breakdown_ambiguous": ambiguous if current else None,
        "coverage": {
            "receipts": count,
            "covered": covered,
            "ratio": covered / count if count and covered is not None else None,
            "complete": not issues,
            "gaps": sorted(issues),
        },
        "min_inserted": gate,
    }


def _revision(conn, key, summary, basis):
    table = delivery_summary.c
    last = conn.execute(
        sa.select(table.revision, table.summary, table.basis)
        .filter_by(**key, scope=summary["scope"])
        .order_by(table.revision.desc())
        .limit(1)
    ).one_or_none()
    if last and last.summary == summary and last.basis == basis:
        return last.revision
    revision = last.revision + 1 if last else 1
    conn.execute(
        delivery_summary.insert().values(
            **key, scope=summary["scope"], revision=revision, summary=summary, basis=basis
        )
    )
    return revision


def summarize(conn, snapshot, inputs, *, persist):
    """归档调用方已锁定本次执行。原始证据、紧凑摘要修订、验收和占用在一个平台事务内更新。"""
    limits = snapshot["acceptance_rules"].get("min_inserted", {})
    res_policy = snapshot.get("resource_policy") or {}
    expected_write_policy = (
        res_policy.get("write_policy")
        if res_policy.get("sink_lock") == "concurrent_write"
        else None
    )
    summaries = []
    for sink, table in sorted(snapshot["deployment"]["sink_targets"].items()):
        key = {"crawl_run_id": snapshot["crawl_run_id"], "sink_id": sink}
        source = inputs.get(sink, {"error": "unavailable"})
        issues = {source["error"]} if "error" in source else set()
        rows = source.get("commits")
        if rows is None:
            current, conflicts, watermark = {}, {}, None
        else:
            current, conflicts, watermark = _collect(
                conn,
                key,
                snapshot["runtime_run_id"],
                table,
                rows,
                issues,
                persist,
                incremental=bool(source.get("incremental")),
                seal=source.get("seal"),
                after_commit_id=source.get("after_commit_id"),
            )
            if expected_write_policy and any(
                ev.get("write_policy") != expected_write_policy for ev in current.values()
            ):
                issues.add("write_policy_mismatch")
        summary = _summary(
            key, table, current, source.get("receipts"), limits.get(sink), issues, watermark=watermark
        )
        if conflicts:
            sorted_conflicts = sorted(conflicts)
            summary["coverage"]["conflicting_ids"] = sorted_conflicts[:MAX_INLINE_CONFLICTS]
            summary["coverage"]["conflict_count"] = len(sorted_conflicts)
        if persist:
            # 核算依据仅存紧凑计数、摘要和有限冲突索引，避免大运行将整批明细打入 JSON。
            receipts = source.get("receipts")
            basis = {
                "receipt_count": None if receipts is None else sum(receipts.values()),
                "receipt_distinct": None if receipts is None else len(receipts),
                "receipt_digest": _receipt_digest(receipts),
                "watermark": watermark,
                "conflict_count": len(conflicts),
                "conflicts": dict(sorted(conflicts.items())[:MAX_INLINE_CONFLICTS]),
            }
            summary["revision"] = _revision(conn, key, summary, basis)
        summaries.append(summary)
    return summaries


def read_revisions(conn, run_id, revisions):
    if not revisions:
        return []
    table = delivery_summary.c
    rows = conn.execute(
        sa.select(table.revision, table.summary)
        .where(
            table.crawl_run_id == run_id,
            table.scope == "run",
            sa.tuple_(table.sink_id, table.revision).in_(list(revisions.items())),
        )
        .order_by(table.sink_id)
    )
    return [{**r.summary, "revision": r.revision} for r in rows]


def commits_page(conn, run_id: str, *, sink_id: str | None = None, cursor: str | None = None, limit: int = 50) -> dict:
    """按 (sink_id, commit_id) 稳定游标分页读取已归档的原始提交明细。"""
    dc = delivery_commit.c
    conds = [dc.crawl_run_id == run_id]
    if sink_id is not None:
        conds.append(dc.sink_id == sink_id)
    total_count = int(
        conn.scalar(sa.select(sa.func.count()).select_from(delivery_commit).where(*conds)) or 0
    )
    query_conds = list(conds)
    if cursor is not None:
        if ":" not in cursor:
            raise ValueError("invalid_cursor")
        c_sink, c_cid = cursor.rsplit(":", 1)
        if not c_sink or not re.fullmatch(r"[0-9a-f]{32}", c_cid):
            raise ValueError("invalid_cursor")
        if sink_id is not None and c_sink != sink_id:
            raise ValueError("invalid_cursor")
        query_conds.append(
            sa.or_(
                dc.sink_id > c_sink,
                sa.and_(dc.sink_id == c_sink, dc.commit_id > c_cid),
            )
        )
    rows = conn.execute(
        sa.select(dc.sink_id, dc.commit_id, dc.evidence)
        .where(*query_conds)
        .order_by(dc.sink_id, dc.commit_id)
        .limit(limit + 1)
    ).all()
    has_more = len(rows) > limit
    page_rows = rows[:limit]
    items = [
        {"sink_id": r.sink_id, "commit_id": r.commit_id, **r.evidence}
        for r in page_rows
    ]
    next_cursor = f"{page_rows[-1].sink_id}:{page_rows[-1].commit_id}" if has_more and page_rows else None
    return {
        "items": items,
        "next_cursor": next_cursor,
        "has_more": has_more,
        "total_count": total_count,
    }


def prune_settled_evidence(conn, *, older_than_days: int = 30, batch_limit: int = 200) -> dict:
    """受控证据清理：严格关联资源占用、人工核对、待处理运维操作与恢复依赖，只清理已安全完结运行的原始明细。"""
    if older_than_days < 1 or batch_limit < 1:
        raise ValueError("清理窗口与批次上限必须为正整数")
    cutoff = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=older_than_days)
    r = crawl_run.c
    ex = execution.c
    ev = run_event.c
    op = run_operation.c
    child = crawl_run.alias("child_run").c

    has_claims = sa.exists(sa.select(1).where(resource_claim.c.crawl_run_id == r.id))
    has_non_terminal = sa.exists(
        sa.select(1).where(
            ex.crawl_run_id == r.id,
            ~ex.superseded,
            ex.exit_status != "NOT_STARTED",
            sa.or_(ex.control_status.is_(None), ex.control_status.not_in(("succeeded", "failed", "stopped"))),
        )
    )
    has_open_manual = sa.exists(
        sa.select(1).where(
            ex.crawl_run_id == r.id,
            sa.exists(
                sa.select(1).where(
                    ev.execution_id == ex.id,
                    ev.owner_epoch == ex.owner_epoch,
                    ev.source == "manual",
                )
            ),
            ~sa.exists(
                sa.select(1).where(
                    ev.execution_id == ex.id,
                    ev.owner_epoch == ex.owner_epoch,
                    ev.source == "manual_close",
                )
            ),
        )
    )
    has_pending_ops = sa.exists(
        sa.select(1).where(op.crawl_run_id == r.id, op.state == "PENDING")
    )
    has_active_child = sa.exists(
        sa.select(1).where(
            child.parent_run_id == r.id,
            sa.exists(sa.select(1).where(resource_claim.c.crawl_run_id == child.id)),
        )
    )

    eligible_runs = conn.scalars(
        sa.select(r.id)
        .where(
            r.created_at < cutoff,
            ~has_claims,
            ~has_non_terminal,
            ~has_open_manual,
            ~has_pending_ops,
            ~has_active_child,
            sa.exists(sa.select(1).where(delivery_commit.c.crawl_run_id == r.id)),
        )
        .order_by(r.created_at, r.id)
        .limit(batch_limit)
    ).all()
    if not eligible_runs:
        return {"pruned_runs": 0, "pruned_commits": 0}
    deleted = conn.execute(
        delivery_commit.delete().where(delivery_commit.c.crawl_run_id.in_(eligible_runs))
    ).rowcount
    return {"pruned_runs": len(eligible_runs), "pruned_commits": int(deleted or 0)}

"""按运行、目标端和提交身份核算：支持增量游标摄取、完整性封口校验、紧凑摘要与安全清理。"""

import hashlib
import json
import re
import time
from collections import Counter
from datetime import UTC, datetime, timedelta

import sqlalchemy as sa

from strider_console.io_deadline import IoDeadlineExceeded, remaining_io_timeout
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


def valid_commit(row, run, sink, table, *, version):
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
    if version == "2":
        reserved, committed = row["receipt_reserved_count"], row["committed_count"]
        status = "ignored" if not committed else "committed" if committed == reserved else "partial_ignored"
        sizes = row.get("statement_sizes")
        if (
            row["fencing_token"] < 0 or row["status"] != status
            or type(row.get("first_receipt_id")) is not int or row["first_receipt_id"] <= 0
            or not isinstance(sizes, list) or type(row.get("statement_count")) is not int
            or row["statement_count"] != len(sizes)
            or any(type(size) is not int or size <= 0 for size in sizes) or sum(sizes) != reserved
            or "affected_rows" not in row or any(k not in row for k in BREAKDOWN)
            or (not row["breakdown_ambiguous"] and any(row[k] is None for k in BREAKDOWN))
        ):
            return False
    elif version != "1":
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


def commit_evidence(row: dict, version: str) -> dict:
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
            *(("evidence_source", "ok", "first_receipt_id", "statement_count", "statement_sizes")
              if version == "2" else ()),
        )
    }


def update_evidence_digest(digest, commit_id, evidence):
    """按提交 ID 有序核对完整事实。避免同量替换或原地修改沿用旧封口。"""
    digest.update(json.dumps([commit_id, evidence], sort_keys=True, separators=(",", ":")).encode())
    digest.update(b"\n")


class ArchivedWatermarks(dict):
    """每 sink 增量扫描游标（向后兼容 dict[str, str]），附带跨轮 sink 调度与阶段状态。"""

    def __init__(
        self,
        cursors: dict[str, str] | None = None,
        *,
        sink_states: dict[str, dict] | None = None,
        next_sink: str | None = None,
    ):
        super().__init__(cursors or {})
        self.sink_states: dict[str, dict] = dict(sink_states or {})
        self.next_sink: str | None = next_sink


def _latest_run_summaries(conn, run_id: str) -> dict[str, tuple[int, dict, dict]]:
    ds = delivery_summary.c
    latest_rev = (
        sa.select(ds.sink_id, sa.func.max(ds.revision).label("max_rev"))
        .where(ds.crawl_run_id == run_id, ds.scope == "run")
        .group_by(ds.sink_id)
        .subquery()
    )
    rows = conn.execute(
        sa.select(ds.sink_id, ds.revision, ds.summary, ds.basis)
        .join(
            latest_rev,
            sa.and_(
                ds.sink_id == latest_rev.c.sink_id,
                ds.revision == latest_rev.c.max_rev,
            ),
        )
        .where(ds.crawl_run_id == run_id, ds.scope == "run")
    ).all()
    return {
        sink_id: (int(rev), summary if isinstance(summary, dict) else {}, basis if isinstance(basis, dict) else {})
        for sink_id, rev, summary, basis in rows
    }


def archived_watermarks(conn, run_id: str) -> ArchivedWatermarks:
    """读取平台库每 sink 下轮增量扫描游标及跨轮公平调度状态；需补扫乱序提交时返回补扫游标。"""
    dc = delivery_commit.c
    rows = conn.execute(
        sa.select(dc.sink_id, sa.func.max(dc.commit_id))
        .where(dc.crawl_run_id == run_id)
        .group_by(dc.sink_id)
    ).all()
    watermarks = {sink_id: max_cid for sink_id, max_cid in rows if max_cid}

    latest = _latest_run_summaries(conn, run_id)
    sink_states: dict[str, dict] = {}
    best_next: tuple[int, str] | None = None

    for sink_id, (rev, summary, basis) in latest.items():
        wm = summary.get("watermark") if isinstance(summary, dict) else None
        sealed = bool(wm.get("sealed")) if isinstance(wm, dict) else False
        rescan_required = bool(wm.get("rescan_required")) if isinstance(wm, dict) else False
        if rescan_required and isinstance(wm, dict):
            cursor = wm.get("cursor")
            if isinstance(cursor, str) and cursor:
                watermarks[sink_id] = cursor
            else:
                watermarks.pop(sink_id, None)

        coverage = summary.get("coverage") if isinstance(summary.get("coverage"), dict) else {}
        complete = bool(coverage.get("complete"))
        commit_range = summary.get("commit_range") if isinstance(summary.get("commit_range"), dict) else {}
        verified_sealed = bool(basis.get("verified_sealed") or (sealed and complete))
        stage = basis.get("scan_stage")
        if stage not in ("scan_commits", "verify_receipts", "sealed_recheck"):
            if verified_sealed:
                stage = "sealed_recheck"
            elif sealed:
                stage = "verify_receipts"
            else:
                stage = "scan_commits"

        sink_states[sink_id] = {
            "stage": stage,
            "sealed": True if (stage == "sealed_recheck" and verified_sealed) else sealed,
            "commits_sealed": bool(basis.get("commits_sealed") or verified_sealed or sealed),
            "complete": True if (stage == "sealed_recheck" and verified_sealed) else complete,
            "rescan_required": rescan_required,
            "budget_exhausted": bool(basis.get("budget_exhausted")),
            "commit_count": basis.get("verified_commit_count", summary.get("commit_count")),
            "min_commit_id": basis.get(
                "verified_min_commit_id", commit_range.get("first") if commit_range else None
            ),
            "max_commit_id": basis.get(
                "verified_max_commit_id", commit_range.get("last") if commit_range else None
            ),
            "receipt_progress": basis.get("receipt_progress"),
            "receipt_count": basis.get("receipt_count"),
            "receipt_distinct_requests": basis.get("receipt_distinct_requests"),
        }
        cand_next = basis.get("next_sink")
        if isinstance(cand_next, str) and cand_next:
            if best_next is None or rev >= best_next[0]:
                best_next = (rev, cand_next)

    return ArchivedWatermarks(
        watermarks,
        sink_states=sink_states,
        next_sink=best_next[1] if best_next is not None else None,
    )


PROJECTION_VERSION = 1
_AGG_FIELDS = (*COUNTS, *BREAKDOWN, "affected_rows")


def _empty_projection() -> dict:
    return {
        "version": PROJECTION_VERSION,
        "commit_count": 0,
        "min_commit_id": None,
        "max_commit_id": None,
        "inline_commit_ids": [],
        "totals": {field: 0 for field in _AGG_FIELDS},
        "null_fields": [],
        "breakdown_ambiguous": False,
        "write_policies": [],
    }


def _copy_projection(proj: dict) -> dict:
    return {
        "version": PROJECTION_VERSION,
        "commit_count": int(proj["commit_count"]),
        "min_commit_id": proj.get("min_commit_id"),
        "max_commit_id": proj.get("max_commit_id"),
        "inline_commit_ids": list(proj.get("inline_commit_ids") or ()),
        "totals": dict(proj.get("totals") or {}),
        "null_fields": list(proj.get("null_fields") or ()),
        "breakdown_ambiguous": bool(proj.get("breakdown_ambiguous", False)),
        "write_policies": list(proj.get("write_policies") or ()),
    }


def _is_valid_projection(proj) -> bool:
    return (
        isinstance(proj, dict)
        and proj.get("version") == PROJECTION_VERSION
        and type(proj.get("commit_count")) is int
        and proj["commit_count"] >= 0
        and isinstance(proj.get("totals"), dict)
        and isinstance(proj.get("inline_commit_ids"), list)
        and isinstance(proj.get("null_fields"), list)
        and isinstance(proj.get("write_policies"), list)
    )


def _apply_projection_items(proj: dict, items: list[tuple[str, dict]]) -> dict:
    """将新归档的一批 (commit_id, evidence) 增量折叠进紧凑投影，不触碰历史已归档行。"""
    if not items:
        return proj
    null_set = set(proj["null_fields"])
    policy_set = set(proj["write_policies"])
    totals = proj["totals"]
    min_id = proj["min_commit_id"]
    max_id = proj["max_commit_id"]
    ambiguous = bool(proj["breakdown_ambiguous"])
    new_ids: list[str] = []

    for cid, ev in items:
        proj["commit_count"] += 1
        new_ids.append(cid)
        if min_id is None or cid < min_id:
            min_id = cid
        if max_id is None or cid > max_id:
            max_id = cid
        if ev.get("breakdown_ambiguous"):
            ambiguous = True
        wp = ev.get("write_policy")
        if isinstance(wp, str) and wp:
            policy_set.add(wp)
        for field in _AGG_FIELDS:
            if field in null_set:
                totals[field] = None
                continue
            val = ev.get(field)
            if val is None:
                null_set.add(field)
                totals[field] = None
            else:
                totals[field] = int(totals.get(field) or 0) + val

    merged_inline = sorted(set(proj["inline_commit_ids"]).union(new_ids))[:MAX_INLINE_COMMIT_IDS]
    proj["min_commit_id"] = min_id
    proj["max_commit_id"] = max_id
    proj["inline_commit_ids"] = merged_inline
    proj["null_fields"] = sorted(null_set)
    proj["breakdown_ambiguous"] = ambiguous
    proj["write_policies"] = sorted(policy_set)
    return proj


def _rebuild_projection_streaming(conn, key: dict, extra_items: list[tuple[str, dict]] = ()) -> dict:
    """按 commit_id 游标分块流式重建增量投影（仅在旧数据首次升级或计数失配时执行，峰值内存受控）。"""
    dc = delivery_commit.c
    proj = _empty_projection()
    last_cid: str | None = None
    seen_extra = {cid for cid, _ in extra_items}
    while True:
        stmt = sa.select(dc.commit_id, dc.evidence).filter_by(**key)
        if last_cid is not None:
            stmt = stmt.where(dc.commit_id > last_cid)
        chunk = conn.execute(stmt.order_by(dc.commit_id).limit(LOOKUP_CHUNK)).all()
        if not chunk:
            break
        _apply_projection_items(proj, [(cid, ev) for cid, ev in chunk])
        for cid, _ in chunk:
            seen_extra.discard(cid)
        last_cid = chunk[-1][0]
        if len(chunk) < LOOKUP_CHUNK:
            break
    if extra_items and seen_extra:
        _apply_projection_items(proj, [(cid, ev) for cid, ev in extra_items if cid in seen_extra])
    return proj


def seal_expired(source):
    deadline = source.get("seal_deadline")
    if deadline is None:
        return False
    try:
        return remaining_io_timeout(deadline - time.monotonic(), minimum=0) <= 0
    except IoDeadlineExceeded:
        return True


def _stream_seal_digest_and_reserved(
    conn,
    key: dict,
    *,
    need_reserved: bool,
    evidence_digest=None,
    source,
    extra_items: dict[str, dict] | None = None,
) -> tuple[str | None, Counter | None]:
    """封口阶段按 commit_id 游标流式分块计算完整 digest 及（必要时）收据覆盖 Counter，避免全量驻留内存。"""
    dc = delivery_commit.c
    extra = dict(extra_items or {})
    # 按序归并数据库块及尚未持久化的预演增量。
    extra_sorted = sorted(extra.items())
    extra_idx = 0
    h = hashlib.sha256()
    reserved = Counter() if need_reserved else None
    count = 0
    last_cid = None

    def _emit_one(cid: str, ev: dict | None) -> None:
        nonlocal count
        count += 1
        h.update(cid.encode("ascii"))
        h.update(b"\n")
        if need_reserved and reserved is not None and ev is not None:
            reserved[ev["request_id"], ev["fencing_token"]] += ev["receipt_reserved_count"]
            if evidence_digest is not None:
                update_evidence_digest(evidence_digest, cid, ev)

    while True:
        if seal_expired(source):
            return None, None
        stmt = (
            sa.select(dc.commit_id, dc.evidence).filter_by(**key)
            if need_reserved
            else sa.select(dc.commit_id).filter_by(**key)
        )
        if last_cid is not None:
            stmt = stmt.where(dc.commit_id > last_cid)
        chunk = conn.execute(stmt.order_by(dc.commit_id).limit(LOOKUP_CHUNK)).all()
        if not chunk:
            break
        for row in chunk:
            db_cid = row[0]
            db_ev = row[1] if need_reserved else None
            while extra_idx < len(extra_sorted) and extra_sorted[extra_idx][0] < db_cid:
                _emit_one(extra_sorted[extra_idx][0], extra_sorted[extra_idx][1])
                extra_idx += 1
            if extra_idx < len(extra_sorted) and extra_sorted[extra_idx][0] == db_cid:
                extra_idx += 1
            _emit_one(db_cid, db_ev)
        last_cid = chunk[-1][0]
        if len(chunk) < LOOKUP_CHUNK:
            break
    while extra_idx < len(extra_sorted):
        _emit_one(extra_sorted[extra_idx][0], extra_sorted[extra_idx][1])
        extra_idx += 1
    return ("sha256:" + h.hexdigest() if count else None), reserved


def _summary_from_projection(
    key: dict,
    table: str,
    proj: dict,
    receipts: Counter | None,
    minimum: int | None,
    issues: set[str],
    *,
    watermark: dict | None = None,
    commit_digest: str | None = None,
    reserved: Counter | None = None,
) -> dict:
    commit_count = int(proj["commit_count"])
    covered = count = None
    blocking_issues = {
        "unavailable",
        "invalid_evidence",
        "evidence_scan_incomplete",
        "receipt_budget_exceeded",
        "binding_mismatch",
    }
    if receipts is not None:
        count = sum(receipts.values())
        if not issues.intersection(blocking_issues) and reserved is not None:
            covered = sum((reserved & receipts).values())
            if reserved != receipts:
                issues.add("receipt_mismatch")
    elif not issues.intersection(blocking_issues):
        # 绝不允许 receipts=None 在无阻断错误时静默跳过收据核验并声明 complete=True。
        issues.add("evidence_scan_incomplete")
    if commit_count == 0:
        issues.add("no_evidence")

    null_set = set(proj["null_fields"])
    totals = {
        name: (None if (commit_count == 0 or name in null_set) else proj["totals"].get(name))
        for name in _AGG_FIELDS
    }
    ambiguous = bool(proj["breakdown_ambiguous"])
    gate = None
    if minimum is not None:
        inserted = totals["inserted_count"]
        if issues or ambiguous or inserted is None:
            verdict = "UNKNOWN"
        else:
            verdict = "PASSED" if inserted >= minimum else "FAILED"
        gate = {"minimum": minimum, "verdict": verdict}

    min_id = proj.get("min_commit_id")
    max_id = proj.get("max_commit_id")
    inline_ids = list(proj.get("inline_commit_ids") or ())[:MAX_INLINE_COMMIT_IDS]
    return {
        "sink_id": key["sink_id"],
        "scope": "run",
        "target_table": table,
        "evidence_source": "sink_commit",
        "commit_count": commit_count,
        "commit_range": {"first": min_id, "last": max_id} if commit_count else None,
        "commit_digest": commit_digest,
        "commit_ids": inline_ids,
        "commit_ids_truncated": commit_count > MAX_INLINE_COMMIT_IDS,
        **({"watermark": watermark} if watermark is not None else {}),
        **totals,
        "breakdown_ambiguous": ambiguous if commit_count else None,
        "coverage": {
            "receipts": count,
            "covered": covered,
            "ratio": covered / count if count and covered is not None else None,
            "complete": not issues,
            "gaps": sorted(issues),
        },
        "min_inserted": gate,
    }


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
    prior_projection=None,
    version,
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
    first_commits = {}
    for row in rows:
        if not valid_commit(row, run, key["sink_id"], table, version=version):
            issues.add("invalid_evidence")
            continue
        cid = row["commit_id"]
        if version == "2" and first_commits.setdefault(row["first_receipt_id"], cid) != cid:
            issues.add("invalid_evidence")
            continue
        evidence = commit_evidence(row, version)
        original = existing_subset.get(cid, batch_current.get(cid))
        if original is not None and evidence != original:
            conflicts[cid] = evidence
            issues.add("commit_conflict")
            continue
        batch_current[cid] = evidence

    fresh_pairs = [
        (cid, value)
        for cid, value in batch_current.items()
        if cid not in existing_subset
    ]
    if persist and fresh_pairs:
        fresh = [{**key, "commit_id": cid, "evidence": value} for cid, value in fresh_pairs]
        for i in range(0, len(fresh), LOOKUP_CHUNK):
            conn.execute(delivery_commit.insert(), fresh[i : i + LOOKUP_CHUNK])

    if incremental:
        # 增量模式：仅通过 O(1) 索引聚合核对总数与首尾范围，绝不全量加载历史 delivery_commit.evidence。
        archived_count, archived_min, archived_max = conn.execute(
            sa.select(sa.func.count(), sa.func.min(dc.commit_id), sa.func.max(dc.commit_id))
            .select_from(delivery_commit)
            .filter_by(**key)
        ).one()
        archived_count = int(archived_count or 0)
        unpersisted_extra: dict[str, dict] = {}
        if not persist and fresh_pairs:
            unpersisted_extra = dict(fresh_pairs)
            archived_count += len(fresh_pairs)
            fresh_min = min(cid for cid, _ in fresh_pairs)
            fresh_max = max(cid for cid, _ in fresh_pairs)
            archived_min = fresh_min if archived_min is None else min(archived_min, fresh_min)
            archived_max = fresh_max if archived_max is None else max(archived_max, fresh_max)

        sealed = False
        rescan_required = False
        source_total = None
        next_cursor = archived_max
        if isinstance(seal, dict):
            page_last = seal.get("page_last_commit_id")
            if seal.get("source_count") is None or (
                seal.get("budget_exhausted") and not seal.get("receipts_pending")
            ):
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
                receipts_pending = bool(seal.get("receipts_pending"))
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
                    if issues.intersection({"commit_conflict", "invalid_evidence"}):
                        # 扫描或跨页补扫命中不可变证据冲突/非法提交时，严禁封口或跳过重检，强制下轮从头复核。
                        next_cursor = None
                        rescan_required = True
                    elif receipts_pending:
                        # 提交集合已完整归档，仅收据核验阶段顺延到下一轮；绝不放行完整态。
                        issues.add("evidence_scan_incomplete")
                        next_cursor = archived_max
                    else:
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

        # 增量投影更新：仅折叠本批新增 fresh_pairs，并与索引 COUNT/MIN/MAX 交叉核对一致性。
        if _is_valid_projection(prior_projection):
            projection = _apply_projection_items(_copy_projection(prior_projection), fresh_pairs)
        elif archived_count == len(fresh_pairs):
            projection = _apply_projection_items(_empty_projection(), fresh_pairs)
        else:
            projection = None

        if (
            projection is None
            or projection["commit_count"] != archived_count
            or projection["min_commit_id"] != archived_min
            or projection["max_commit_id"] != archived_max
        ):
            projection = _rebuild_projection_streaming(
                conn, key, extra_items=list(unpersisted_extra.items())
            )

        watermark = {
            "cursor": next_cursor,
            "sealed": sealed,
            "source_total": source_total,
            **({"rescan_required": True} if rescan_required else {}),
        }
        return projection, conflicts, watermark, unpersisted_extra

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
    return batch_current, conflicts, watermark, {}


def _summary(key, table, current, receipts, minimum, issues, *, watermark=None):
    reserved = Counter()
    for item in current.values():
        reserved[item["request_id"], item["fencing_token"]] += item["receipt_reserved_count"]
    covered = count = None
    blocking_issues = {
        "unavailable",
        "invalid_evidence",
        "evidence_scan_incomplete",
        "receipt_budget_exceeded",
        "binding_mismatch",
    }
    if receipts is not None:
        count = sum(receipts.values())
        if not issues.intersection(blocking_issues):
            covered = sum((reserved & receipts).values())
            if reserved != receipts:
                issues.add("receipt_mismatch")
    elif not issues.intersection(blocking_issues):
        issues.add("evidence_scan_incomplete")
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


def summarize(conn, snapshot, inputs, *, persist, empty_source=False):
    """归档调用方已锁定本次执行。原始证据、紧凑摘要修订、验收和占用在一个平台事务内更新。"""
    from strider_console.services.settlement import verify_snapshot_settlement

    adapter = verify_snapshot_settlement(snapshot)
    version = adapter.version if adapter else None
    limits = snapshot["acceptance_rules"].get("min_inserted", {})
    res_policy = snapshot.get("resource_policy") or {}
    expected_write_policy = (
        res_policy.get("write_policy")
        if res_policy.get("sink_lock") == "concurrent_write"
        else None
    )
    summaries = []
    latest_prior = _latest_run_summaries(conn, snapshot["crawl_run_id"])
    for sink, table in sorted(snapshot["deployment"]["sink_targets"].items()):
        key = {"crawl_run_id": snapshot["crawl_run_id"], "sink_id": sink}
        source = inputs.get(sink, {"error": "unavailable"})
        issues = {source["error"]} if "error" in source else set()
        if version not in ("1", "2"):
            issues.add("unsupported_settlement")
        rows = source.get("commits")
        recheck_unchanged = bool(source.get("recheck_unchanged"))
        recheck_deferred = bool(source.get("recheck_deferred"))
        prior_entry = latest_prior.get(sink)

        # 已封口复核未变化：按精确 verified_sealed_revision 核对平台归档统计一致后直接复用，避免全量回读与收据重算。
        recheck_fallback = False
        if recheck_unchanged and seal_expired(source):
            recheck_deferred = True
            recheck_unchanged = False
            issues.add("evidence_scan_incomplete")
            source = dict(source, receipts=None, seal=dict(source["seal"], receipts_pending=True, budget_exhausted=True))
        if recheck_unchanged and not issues:
            reusable_summary = None
            reusable_rev = None
            prior_basis = prior_entry[2] if prior_entry is not None else {}
            if prior_entry is not None:
                prior_rev, prior_summary, prior_basis = prior_entry
                if (
                    isinstance(prior_summary.get("watermark"), dict)
                    and prior_summary["watermark"].get("sealed") is True
                    and isinstance(prior_summary.get("coverage"), dict)
                    and prior_summary["coverage"].get("complete") is True
                ):
                    reusable_summary = prior_summary
                    reusable_rev = prior_rev
                elif prior_basis.get("verified_sealed"):
                    ds = delivery_summary.c
                    exact_rev = prior_basis.get("verified_sealed_revision")
                    if type(exact_rev) is int and exact_rev >= 1:
                        found = conn.execute(
                            sa.select(ds.revision, ds.summary).where(
                                ds.crawl_run_id == key["crawl_run_id"],
                                ds.sink_id == key["sink_id"],
                                ds.scope == "run",
                                ds.revision == exact_rev,
                            )
                        ).one_or_none()
                        if found is not None and isinstance(found.summary, dict):
                            reusable_summary = found.summary
                            reusable_rev = int(found.revision)
                    if reusable_summary is None:
                        hist_rows = conn.execute(
                            sa.select(ds.revision, ds.summary)
                            .where(
                                ds.crawl_run_id == key["crawl_run_id"],
                                ds.sink_id == key["sink_id"],
                                ds.scope == "run",
                            )
                            .order_by(ds.revision.desc())
                        ).all()
                        for hist_rev, hist_sum in hist_rows:
                            if (
                                isinstance(hist_sum, dict)
                                and isinstance(hist_sum.get("watermark"), dict)
                                and hist_sum["watermark"].get("sealed") is True
                                and isinstance(hist_sum.get("coverage"), dict)
                                and hist_sum["coverage"].get("complete") is True
                            ):
                                reusable_summary = hist_sum
                                reusable_rev = int(hist_rev)
                                break

            prior_wm = reusable_summary.get("watermark") if isinstance(reusable_summary, dict) else None
            prior_cov = reusable_summary.get("coverage") if isinstance(reusable_summary, dict) else None
            seal = source.get("seal") if isinstance(source.get("seal"), dict) else None
            dc = delivery_commit.c
            arch_cnt, arch_min, arch_max = conn.execute(
                sa.select(sa.func.count(), sa.func.min(dc.commit_id), sa.func.max(dc.commit_id))
                .select_from(delivery_commit)
                .filter_by(**key)
            ).one()
            arch_cnt = int(arch_cnt or 0)
            if (
                reusable_summary is not None and not seal_expired(source)
                and isinstance(prior_wm, dict)
                and prior_wm.get("sealed") is True
                and isinstance(prior_cov, dict)
                and prior_cov.get("complete") is True
                and isinstance(seal, dict)
                # 空提交的完备性还取决于本轮任务账本，不能仅凭提交表未变化复用。
                and (arch_cnt > 0 or empty_source)
                and arch_cnt == reusable_summary.get("commit_count")
                and seal.get("source_count") == arch_cnt
                and (arch_cnt == 0 or (seal.get("min_commit_id") == arch_min and seal.get("max_commit_id") == arch_max))
                and seal.get("receipt_count") == prior_basis.get("receipt_count")
                and (version == "1" or (arch_cnt == 0 and seal.get("receipt_count") == 0) or (
                    source.get("evidence_digest")
                    and source["evidence_digest"] == prior_basis.get("evidence_digest")
                    and _receipt_digest(source.get("receipts")) == prior_basis.get("receipt_digest")
                ))
            ):
                reused = dict(reusable_summary)
                if persist:
                    updated_basis = dict(prior_basis)
                    if "receipt_progress" in source:
                        updated_basis["receipt_progress"] = source["receipt_progress"]
                    else:
                        updated_basis.pop("receipt_progress", None)
                    updated_basis["scan_stage"] = "sealed_recheck"
                    updated_basis["commits_sealed"] = True
                    updated_basis["watermark"] = reused["watermark"]
                    updated_basis["verified_sealed"] = True
                    updated_basis["verified_sealed_revision"] = reusable_rev
                    updated_basis["budget_exhausted"] = False
                    if isinstance(source.get("next_sink"), str) and source["next_sink"]:
                        updated_basis["next_sink"] = source["next_sink"]
                    reused["revision"] = _revision(conn, key, reused, updated_basis)
                else:
                    reused["revision"] = reusable_rev
                summaries.append(reused)
                continue
            # 复核失配或缺少可复用封口修订：显式降级为未完整核验，下一轮重新核验收据，绝不以 receipts=None 放行。
            recheck_fallback = True
            issues.add("evidence_scan_incomplete")

        is_incremental = bool(source.get("incremental"))
        prior_proj = prior_entry[2].get("projection") if prior_entry is not None else None
        projection_to_persist: dict | None = (
            prior_proj if _is_valid_projection(prior_proj) else None
        )
        # 跨页增量扫描/补扫时延续前序页检出的冲突与非法证据，仅在从头（after_commit_id=None）启动完整复扫时清零。
        explicit_scan_reset = "after_commit_id" in source and source.get("after_commit_id") is None
        prior_wm = (
            prior_entry[2].get("watermark")
            if prior_entry is not None and isinstance(prior_entry[2].get("watermark"), dict)
            else None
        )
        prior_in_progress = bool(
            prior_wm is not None
            and prior_wm.get("cursor") is not None
            and not prior_wm.get("sealed")
        )
        carry_scan_issues = (
            is_incremental
            and not explicit_scan_reset
            and (source.get("after_commit_id") is not None or prior_in_progress)
            and prior_entry is not None
        )
        carried_conflicts: dict = {}
        if carry_scan_issues:
            raw_carried = prior_entry[2].get("scan_conflicts")
            if isinstance(raw_carried, dict) and raw_carried:
                carried_conflicts = dict(raw_carried)
                issues.add("commit_conflict")
            if prior_entry[2].get("scan_invalid_evidence"):
                issues.add("invalid_evidence")
        if rows is None:
            current, conflicts, watermark, unpersisted_extra = {}, dict(carried_conflicts), None, {}
            summary = _summary(
                key, table, current, source.get("receipts"), limits.get(sink), issues, watermark=watermark
            )
        elif is_incremental:
            projection, conflicts, watermark, unpersisted_extra = _collect(
                conn,
                key,
                snapshot["runtime_run_id"],
                table,
                rows,
                issues,
                persist,
                incremental=True,
                version=version,
                seal=source.get("seal"),
                after_commit_id=source.get("after_commit_id"),
                prior_projection=prior_proj,
            )
            if carried_conflicts:
                merged_conflicts = dict(carried_conflicts)
                merged_conflicts.update(conflicts)
                conflicts = merged_conflicts
            projection_to_persist = projection
            if expected_write_policy and any(
                wp != expected_write_policy for wp in projection["write_policies"]
            ):
                issues.add("write_policy_mismatch")
            receipts_obj = source.get("receipts")
            sealed_now = bool(isinstance(watermark, dict) and watermark.get("sealed"))
            need_reserved = (
                receipts_obj is not None
                and not issues.intersection(
                    {
                        "unavailable",
                        "invalid_evidence",
                        "evidence_scan_incomplete",
                        "receipt_budget_exceeded",
                        "binding_mismatch",
                    }
                )
            )
            # 封口或存在非扫描阻断收据校验（如 commit_missing）时流式分块计算 digest/reserved；中间分页零全量回读。
            if (sealed_now or need_reserved) and projection["commit_count"] > 0:
                evidence_digest = hashlib.sha256() if version == "2" and need_reserved else None
                streamed_digest, reserved = _stream_seal_digest_and_reserved(
                    conn,
                    key,
                    need_reserved=need_reserved,
                    evidence_digest=evidence_digest,
                    source=source,
                    extra_items=unpersisted_extra if not persist else None,
                )
                if seal_expired(source):
                    issues.add("evidence_scan_incomplete")
                    watermark["sealed"] = sealed_now = False
                    source = dict(source, receipts=None, seal=dict(source["seal"], receipts_pending=True,
                                                                 budget_exhausted=True))
                    receipts_obj = reserved = None
                elif evidence_digest is not None and evidence_digest.hexdigest() != source.get("evidence_digest"):
                    issues.add("commit_conflict")
                    watermark["sealed"] = False
                    watermark.update(cursor=None, rescan_required=True)
                    sealed_now = False
                commit_digest = streamed_digest if sealed_now else None
            else:
                commit_digest, reserved = None, (Counter() if need_reserved else None)
            summary = _summary_from_projection(
                key,
                table,
                projection,
                receipts_obj,
                limits.get(sink),
                issues,
                watermark=watermark,
                commit_digest=commit_digest,
                reserved=reserved,
            )
        else:
            current, conflicts, watermark, _ = _collect(
                conn,
                key,
                snapshot["runtime_run_id"],
                table,
                rows,
                issues,
                persist,
                incremental=False,
                version=version,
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
            projection_to_persist = _apply_projection_items(
                _empty_projection(), list(current.items())
            )
        # 显式零结算可以证明没有待覆盖的写入。缺页、历史冲突和插入门槛仍按原规则处理。
        coverage = summary["coverage"]
        if (
            empty_source and rows == [] and summary["commit_count"] == 0
            and (summary["min_inserted"] is None or snapshot["spider_kind"] == "Spider")
            and coverage["gaps"] == ["no_evidence"]
            and coverage["receipts"] == coverage["covered"] == 0
        ):
            coverage.update(complete=True, gaps=[])
            if snapshot["spider_kind"] == "Spider":
                # 已证明零执行且整个事务范围为空。保留真实提交数和空明细，不生成合成提交。
                coverage["empty_execution"] = True
                summary.update(dict.fromkeys(_AGG_FIELDS, 0))
                gate = summary["min_inserted"]
                if gate:
                    gate["verdict"] = "FAILED" if gate["minimum"] else "PASSED"
        if conflicts:
            sorted_conflicts = sorted(conflicts)
            summary["coverage"]["conflicting_ids"] = sorted_conflicts[:MAX_INLINE_CONFLICTS]
            summary["coverage"]["conflict_count"] = len(sorted_conflicts)
        if persist:
            # 核算依据仅存紧凑计数、摘要、增量投影和有限冲突索引，避免大运行将整批明细打入 JSON。
            receipts = source.get("receipts")
            sealed_now = bool(isinstance(watermark, dict) and watermark.get("sealed"))
            complete_now = bool(summary["coverage"]["complete"])
            seal_meta = source.get("seal") if isinstance(source.get("seal"), dict) else {}
            budget_exhausted = bool(seal_meta.get("budget_exhausted"))
            prior_commits_sealed = bool(
                budget_exhausted
                and seal_meta.get("source_count") is None
                and not rows
                and prior_entry is not None
                and prior_entry[2].get("commits_sealed") is True
                and prior_entry[2].get("scan_stage") == "verify_receipts"
            )
            has_integrity_fault = bool(
                issues.intersection({"commit_conflict", "invalid_evidence", "commit_missing"})
            )
            commits_sealed_now = bool(
                not has_integrity_fault
                and (
                    sealed_now
                    or prior_commits_sealed
                    or (
                        seal_meta.get("receipts_pending")
                        and seal_meta.get("source_count") is not None
                        and summary.get("commit_count") == int(seal_meta["source_count"])
                        and (
                            summary.get("commit_count") == 0
                            or (
                                (summary.get("commit_range") or {}).get("first")
                                == seal_meta.get("min_commit_id")
                                and (summary.get("commit_range") or {}).get("last")
                                == seal_meta.get("max_commit_id")
                            )
                        )
                    )
                )
            )
            rescan_now = bool(isinstance(watermark, dict) and watermark.get("rescan_required"))
            if sealed_now and complete_now:
                scan_stage = "sealed_recheck"
            elif recheck_deferred and prior_entry is not None and prior_entry[2].get("scan_stage") == "sealed_recheck":
                # 因本轮未完成 sink 占满预算而顺延的已封口复核，保留其已封口阶段，防止下一轮重新抢占未完成 sink。
                scan_stage = "sealed_recheck"
            elif recheck_fallback:
                scan_stage = "verify_receipts" if commits_sealed_now else "scan_commits"
            elif commits_sealed_now and not rescan_now and not has_integrity_fault:
                scan_stage = "verify_receipts"
            else:
                scan_stage = "scan_commits"
            compact_conflicts = dict(sorted(conflicts.items())[:MAX_INLINE_CONFLICTS])
            # 只要当前扫描/补扫游标尚未归零（还有后续分页），就必须把已检出的冲突与非法证据跨页延续下去。
            scan_has_next_page = bool(isinstance(watermark, dict) and watermark.get("cursor") is not None)
            basis = {
                "receipt_count": None if receipts is None else sum(receipts.values()),
                "receipt_distinct": None if receipts is None else len(receipts),
                "receipt_distinct_requests": (
                    None if receipts is None else len({req_id for req_id, _ in receipts})
                ),
                "receipt_digest": _receipt_digest(receipts),
                **({"receipt_progress": source["receipt_progress"]}
                   if "receipt_progress" in source and commits_sealed_now else {}),
                **({"evidence_digest": source["evidence_digest"]} if "evidence_digest" in source else {}),
                "watermark": watermark,
                "conflict_count": len(conflicts),
                "conflicts": compact_conflicts,
                **(
                    {"scan_conflicts": compact_conflicts}
                    if (is_incremental and compact_conflicts and scan_has_next_page)
                    else {}
                ),
                **(
                    {"scan_invalid_evidence": True}
                    if (is_incremental and "invalid_evidence" in issues and scan_has_next_page)
                    else {}
                ),
                "scan_stage": scan_stage,
                "commits_sealed": commits_sealed_now,
                "budget_exhausted": budget_exhausted,
                **({"projection": projection_to_persist} if projection_to_persist is not None else {}),
                **(
                    {
                        "verified_sealed": True,
                        "verified_commit_count": summary.get("commit_count"),
                        "verified_min_commit_id": (summary.get("commit_range") or {}).get("first"),
                        "verified_max_commit_id": (summary.get("commit_range") or {}).get("last"),
                    }
                    if (sealed_now and complete_now)
                    else (
                        {
                            "verified_commit_count": summary.get("commit_count"),
                            "verified_min_commit_id": (summary.get("commit_range") or {}).get("first"),
                            "verified_max_commit_id": (summary.get("commit_range") or {}).get("last"),
                        }
                        if commits_sealed_now
                        else {}
                    )
                ),
                **(
                    {"next_sink": source["next_sink"]}
                    if isinstance(source.get("next_sink"), str) and source["next_sink"]
                    else {}
                ),
            }
            # 统计后或重核提交中途也可能超时。只携带待验证位置，下一轮必须重算 scope。
            if (budget_exhausted and commits_sealed_now and prior_entry is not None
                    and "receipt_progress" not in basis and "receipt_progress" in prior_entry[2]):
                basis["receipt_progress"] = prior_entry[2]["receipt_progress"]
            if recheck_deferred and prior_entry is not None:
                # 延后复核时保留上一次已验证封口修订号与收据摘要，避免超过固定历史窗口后无法精确找回。
                prior_sealed_rev = prior_entry[2].get("verified_sealed_revision")
                if prior_sealed_rev is None and (
                    isinstance(prior_entry[1].get("watermark"), dict)
                    and prior_entry[1]["watermark"].get("sealed") is True
                    and isinstance(prior_entry[1].get("coverage"), dict)
                    and prior_entry[1]["coverage"].get("complete") is True
                ):
                    prior_sealed_rev = prior_entry[0]
                if prior_sealed_rev is not None:
                    basis["verified_sealed_revision"] = prior_sealed_rev
                for field in (
                    "evidence_digest",
                    "receipt_progress",
                    "receipt_count",
                    "receipt_distinct",
                    "receipt_distinct_requests",
                    "receipt_digest",
                    "verified_sealed",
                    "verified_commit_count",
                    "verified_min_commit_id",
                    "verified_max_commit_id",
                    "projection",
                ):
                    if basis.get(field) is None and prior_entry[2].get(field) is not None:
                        basis[field] = prior_entry[2][field]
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


def settled_run_prunable_predicates(r, *, cutoff: datetime) -> tuple:
    """统一的可安全清理运行前置谓词（单源定义，供 delivery_commit 与 run_checkpoint 共用）。

    安全守卫：
    1. 创建时间、全部执行最后活跃时间及全部 delivery_summary 创建时间均早于 cutoff；
    2. 无存活 resource_claim、无未确认 dispatch_outbox；
    3. 所有非替代执行均已核实退出/未启动、为终态且证据状态非 PENDING/INCOMPLETE/CONFLICT；
    4. acceptance_status 非 PENDING，且为 UNKNOWN 时必须已存在 manual_close 结案事件；
    5. 无未结案人工核对（显式带 ev.crawl_run_id 前导索引列避免全表扫描）、无 PENDING 运维单、无活跃自动恢复；
    6. 不存在持锁、未终态、待验收或有未确认派发的子运行（parent_run_id）。
    """
    from strider_console.models import auto_recovery_attempt, dispatch_outbox

    ex = execution.c
    ev = run_event.c
    op = run_operation.c
    ar = auto_recovery_attempt.c
    ds = delivery_summary.c
    do = dispatch_outbox.c
    child = crawl_run.alias("prune_child_run").c
    child_ex = execution.alias("prune_child_exec").c
    child_do_tbl = dispatch_outbox.alias("prune_child_outbox")
    child_ex_do_tbl = execution.alias("prune_child_exec_do")

    def _unsafe_exec_clause(exec_col):
        return sa.or_(
            exec_col.exit_status.not_in(("VERIFIED", "NOT_STARTED")),
            sa.and_(
                exec_col.exit_status != "NOT_STARTED",
                sa.or_(
                    exec_col.control_status.is_(None),
                    exec_col.control_status.not_in(("succeeded", "failed", "stopped")),
                    exec_col.evidence_status.in_(("PENDING", "INCOMPLETE", "CONFLICT")),
                ),
            ),
        )

    has_recent_exec_activity = sa.exists(
        sa.select(1).where(
            ex.crawl_run_id == r.id,
            sa.func.coalesce(ex.exit_verified_at, ex.observed_at, ex.created_at) >= cutoff,
        )
    )
    has_recent_summary = sa.exists(
        sa.select(1).where(ds.crawl_run_id == r.id, ds.created_at >= cutoff)
    )
    has_claims = sa.exists(sa.select(1).where(resource_claim.c.crawl_run_id == r.id))
    has_unsafe_exec = sa.exists(
        sa.select(1).where(ex.crawl_run_id == r.id, ~ex.superseded, _unsafe_exec_clause(ex))
    )
    has_unconfirmed_dispatch = sa.exists(
        sa.select(1)
        .select_from(dispatch_outbox.join(execution, do.execution_id == ex.id))
        .where(ex.crawl_run_id == r.id, do.phase != "CONFIRMED")
    )
    acceptance_settled = sa.and_(
        r.acceptance_status.in_(("PASSED", "FAILED", "NOT_CONFIGURED", "NOT_APPLICABLE", "UNKNOWN")),
        sa.or_(
            r.acceptance_status != "UNKNOWN",
            sa.exists(sa.select(1).where(ev.crawl_run_id == r.id, ev.source == "manual_close")),
        ),
    )
    has_open_manual = sa.exists(
        sa.select(1).where(
            ex.crawl_run_id == r.id,
            sa.exists(
                sa.select(1).where(
                    ev.crawl_run_id == ex.crawl_run_id,
                    ev.execution_id == ex.id,
                    ev.owner_epoch == ex.owner_epoch,
                    ev.source == "manual",
                )
            ),
            ~sa.exists(
                sa.select(1).where(
                    ev.crawl_run_id == ex.crawl_run_id,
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
    has_active_auto_recovery = sa.exists(
        sa.select(1).where(
            ar.crawl_run_id == r.id,
            ar.state.in_(("SCHEDULED", "EXECUTING")),
        )
    )
    has_active_child = sa.exists(
        sa.select(1).where(
            child.parent_run_id == r.id,
            sa.or_(
                child.acceptance_status == "PENDING",
                sa.exists(sa.select(1).where(resource_claim.c.crawl_run_id == child.id)),
                sa.exists(
                    sa.select(1).where(
                        child_ex.crawl_run_id == child.id,
                        ~child_ex.superseded,
                        _unsafe_exec_clause(child_ex),
                    )
                ),
                sa.exists(
                    sa.select(1)
                    .select_from(
                        child_do_tbl.join(
                            child_ex_do_tbl,
                            child_do_tbl.c.execution_id == child_ex_do_tbl.c.id,
                        )
                    )
                    .where(
                        child_ex_do_tbl.c.crawl_run_id == child.id,
                        child_do_tbl.c.phase != "CONFIRMED",
                    )
                ),
            ),
        )
    )
    return (
        r.created_at < cutoff,
        ~has_recent_exec_activity,
        ~has_recent_summary,
        acceptance_settled,
        ~has_claims,
        ~has_unsafe_exec,
        ~has_unconfirmed_dispatch,
        ~has_open_manual,
        ~has_pending_ops,
        ~has_active_auto_recovery,
        ~has_active_child,
    )


def prune_settled_evidence(
    conn,
    *,
    older_than_days: int = 30,
    batch_limit: int = 200,
    now: datetime | None = None,
    dry_run: bool = False,
) -> dict:
    """受控证据清理：锁 crawl_run(FOR UPDATE SKIP LOCKED) 后复核安全前提，并按行数有界（<= batch_limit）删除原始明细。"""
    if older_than_days < 1 or batch_limit < 1:
        raise ValueError("清理窗口与批次上限必须为正整数")

    now_dt = (
        now.astimezone(UTC).replace(tzinfo=None)
        if now is not None and now.tzinfo is not None
        else (now if now is not None else datetime.now(UTC).replace(tzinfo=None))
    )
    cutoff = now_dt - timedelta(days=older_than_days)
    r = crawl_run.c
    dc = delivery_commit.c
    predicates = settled_run_prunable_predicates(r, cutoff=cutoff)

    cand_runs = conn.scalars(
        sa.select(r.id)
        .where(
            *predicates,
            sa.exists(sa.select(1).where(dc.crawl_run_id == r.id)),
        )
        .order_by(r.created_at, r.id)
        .limit(batch_limit)
    ).all()
    if not cand_runs:
        return {"pruned_runs": 0, "pruned_commits": 0}

    if dry_run:
        verified_runs = list(cand_runs)
    else:
        locked_runs = conn.scalars(
            sa.select(r.id)
            .where(r.id.in_(cand_runs))
            .order_by(r.id)
            .with_for_update(skip_locked=True)
        ).all()
        if not locked_runs:
            return {"pruned_runs": 0, "pruned_commits": 0}
        verified_runs = conn.scalars(
            sa.select(r.id)
            .where(r.id.in_(locked_runs), *predicates)
            .order_by(r.id)
        ).all()
        if not verified_runs:
            return {"pruned_runs": 0, "pruned_commits": 0}

    # 按主键 (crawl_run_id, sink_id, commit_id) 严格按行数上限分块，防止单大运行引发百万行单语句删锁
    pk_rows = conn.execute(
        sa.select(dc.crawl_run_id, dc.sink_id, dc.commit_id)
        .where(dc.crawl_run_id.in_(verified_runs))
        .order_by(dc.crawl_run_id, dc.sink_id, dc.commit_id)
        .limit(batch_limit)
    ).all()
    if not pk_rows:
        return {"pruned_runs": 0, "pruned_commits": 0}
    touched_runs = len({row.crawl_run_id for row in pk_rows})
    if dry_run:
        return {"pruned_runs": touched_runs, "pruned_commits": len(pk_rows)}
    deleted = conn.execute(
        delivery_commit.delete().where(
            sa.tuple_(dc.crawl_run_id, dc.sink_id, dc.commit_id).in_(
                [(row.crawl_run_id, row.sink_id, row.commit_id) for row in pk_rows]
            )
        )
    ).rowcount
    return {"pruned_runs": touched_runs, "pruned_commits": int(deleted or 0)}

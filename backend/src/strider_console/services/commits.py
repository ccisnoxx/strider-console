"""按运行、目标端和提交身份核算。输入是本次完整读取的集合，不是上次以来的增量。"""

import re
from collections import Counter

import sqlalchemy as sa

from strider_console.models import delivery_commit, delivery_summary

COUNTS = (
    "receipt_reserved_count",
    "committed_count",
    "duplicate_count",
    "warning_count",
    "failed_count",
)
BREAKDOWN = ("inserted_count", "updated_count", "ignored_count")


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


def _collect(conn, key, run, table, rows, issues, persist):
    known = dict(
        conn.execute(
            sa.select(delivery_commit.c.commit_id, delivery_commit.c.evidence).filter_by(**key)
        ).all()
    )
    current = {}
    conflicts = {}
    for row in rows:
        if not valid_commit(row, run, key["sink_id"], table):
            issues.add("invalid_evidence")
            continue
        cid = row["commit_id"]
        # 不归档任意扩展字段、SQL 或业务正文。
        evidence = {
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
        original = known.get(cid, current.get(cid))
        if original is not None and evidence != original:
            conflicts[cid] = evidence
            issues.add("commit_conflict")
            continue
        current[cid] = evidence
    if known.keys() - current.keys() - conflicts.keys():
        issues.add("commit_missing")
    if persist:
        fresh = [
            {**key, "commit_id": cid, "evidence": value}
            for cid, value in current.items()
            if cid not in known
        ]
        if fresh:
            conn.execute(delivery_commit.insert(), fresh)
    return current, conflicts


def _summary(key, table, current, receipts, expected, minimum, issues):
    reserved = Counter()
    for item in current.values():
        reserved[item["request_id"], item["fencing_token"]] += item["receipt_reserved_count"]
    covered = count = None
    if receipts is not None:
        count = sum(receipts.values())
        if not issues.intersection({"unavailable", "invalid_evidence"}):
            covered = sum((reserved & receipts).values())
            if reserved != receipts:
                issues.add("receipt_mismatch")
        if {request for request, _ in receipts} != expected:
            issues.add("request_mismatch")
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
    return {
        "sink_id": key["sink_id"],
        "scope": "run",
        "target_table": table,
        "evidence_source": "sink_commit",
        "commit_ids": sorted(current),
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


def summarize(conn, snapshot, inputs, expected, *, persist):
    """归档调用方已锁定本次执行。原始证据、摘要修订、验收和占用在一个平台事务内更新。"""
    limits = snapshot["acceptance_rules"].get("min_inserted", {})
    summaries = []
    for sink, table in sorted(snapshot["deployment"]["sink_targets"].items()):
        key = {"crawl_run_id": snapshot["crawl_run_id"], "sink_id": sink}
        source = inputs.get(sink, {"error": "unavailable"})
        issues = {source["error"]} if "error" in source else set()
        rows = source.get("commits")
        current, conflicts = (
            ({}, {})
            if rows is None
            else _collect(conn, key, snapshot["runtime_run_id"], table, rows, issues, persist)
        )
        summary = _summary(
            key, table, current, source.get("receipts"), expected, limits.get(sink), issues
        )
        if conflicts:
            summary["coverage"]["conflicting_ids"] = sorted(conflicts)
        if persist:
            # 核算依据保留在平台，不向 Web 暴露请求键和围栏。
            receipts = source.get("receipts")
            basis = {
                "receipts": None
                if receipts is None
                else [
                    [request, token, count] for (request, token), count in sorted(receipts.items())
                ],
                "conflicts": conflicts,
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

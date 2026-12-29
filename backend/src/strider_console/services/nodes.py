"""节点归属池而不是版本。心跳只决定能否派发，占用以平台持久账为准。"""

import json
import os

import sqlalchemy as sa
from sqlalchemy.dialects.mysql import insert

from strider_console.manifest import uses_nodes
from strider_console.models import deployment, execution_node, resource_claim
from strider_console.profiles import (
    BUILTIN_PROFILES,
    ResourceProfile,
    get_profile,
    node_matches_profile,
    normalize_node_labels,
)
from strider_console.services import access, publications
from strider_console.services.resources import node_slot

c = execution_node.c


class NoCapacity(Exception):
    def __init__(self, reason: str, detail: dict | None = None):
        self.reason = reason
        self.detail = detail
        super().__init__(reason)


def _scope(target):
    return sa.and_(
        c.project_id == target.project_id,
        c.environment == target.environment,
        c.pool == target.pool,
    )


def _report(target, node_id):
    proof = target.readiness
    try:
        report = publications.node_report(target.id, proof["identity"], node_id)
        namespace = publications.node_namespace(target.namespace, node_id)
    except publications.Rejected:
        return None
    if report.get("namespace") != namespace or publications.node_checks(
        report["checks"]
    ) != proof.get("node_checks"):
        return None
    return report


def _safe_labels(raw) -> list[str]:
    try:
        return list(normalize_node_labels(raw))
    except ValueError:
        return []


def _inventory(conn, target, *, lock=False):
    query = sa.select(execution_node).where(_scope(target)).order_by(c.node_id)
    # 受理与停收在同一行上排序。等到锁后再读已提交的资源账，不看聚合心跳空闲数。
    rows = conn.execute(query.with_for_update() if lock else query).all()
    slots = {
        row.node_id: [
            node_slot(row.project_id, row.environment, row.pool, row.node_id, i)
            for i in range(row.capacity)
        ]
        for row in rows
    }
    claim = resource_claim.c
    all_keys = [key for keys in slots.values() for key in keys]
    owners = (
        {
            key: {"crawl_run_id": owner, "generation": generation}
            for key, owner, generation in conn.execute(
                sa.select(claim.resource_key, claim.crawl_run_id, claim.generation).where(
                    claim.resource_key.in_(all_keys),
                    claim.crawl_run_id.is_not(None),
                )
            )
        }
        if all_keys
        else {}
    )
    for row in rows:
        report = _report(target, row.node_id)
        healthy = bool(report and report["capacity"] == row.capacity)
        labels = _safe_labels(report.get("labels")) if report else _safe_labels(row.labels)
        occupied = [
            {"slot": slot, **owners[key]}
            for slot, key in enumerate(slots[row.node_id])
            if key in owners
        ]
        if row.accepting:
            state = "ACCEPTING" if healthy else "STALE"
        else:
            state = "DRAINING" if occupied else "OFFLINE"
        supported_profiles = [
            p.name
            for p in BUILTIN_PROFILES.values()
            if node_matches_profile(labels, p) and row.capacity >= p.slots
        ]
        yield {
            "node_id": row.node_id,
            "state": state,
            "heartbeat_valid": healthy,
            "observed_at": report["observed_at"] if report else None,
            "capacity": row.capacity,
            "used": len(occupied),
            "available": row.capacity - len(occupied) if state == "ACCEPTING" else 0,
            "labels": labels,
            "supported_profiles": supported_profiles,
            "occupied": occupied,
        }


def _project_slot_quota(explicit: int | None) -> int | None:
    if explicit is not None:
        return explicit if explicit > 0 else None
    raw = os.environ.get("CONSOLE_PROJECT_SLOT_QUOTA", "").strip()
    if raw.isdecimal() and int(raw) > 0:
        return int(raw)
    return None


def _lock_project_nodes(conn, target) -> None:
    """启用项目/环境并发槽位配额时，按主键 (pool, node_id) 升序锁定同范围全部节点行，消除跨池 TOCTOU 突破。"""
    conn.execute(
        sa.select(c.node_id)
        .where(
            c.project_id == target.project_id,
            c.environment == target.environment,
        )
        .order_by(c.pool, c.node_id)
        .with_for_update()
    ).all()


def _check_project_quota(conn, target, total_needed: int, quota: int | None, detail_base: dict) -> None:
    if quota is None:
        return
    prefix = (
        json.dumps(["node", target.project_id, target.environment], ensure_ascii=False, separators=(",", ":"))[:-1]
        + ","
    )
    used_scope = (
        conn.scalar(
            sa.select(sa.func.count())
            .select_from(resource_claim)
            .where(
                resource_claim.c.crawl_run_id.is_not(None),
                resource_claim.c.resource_key.startswith(prefix, autoescape=True),
            )
        )
        or 0
    )
    if int(used_scope) + total_needed > quota:
        raise NoCapacity(
            "project_quota_exceeded",
            {
                **detail_base,
                "project_slot_quota": quota,
                "project_slots_used": int(used_scope),
                "required_total_slots": total_needed,
            },
        )


def allocate(
    conn,
    target,
    count: int,
    *,
    profile: ResourceProfile | None = None,
    seeder_slots: int = 1,
    project_slot_quota: int | None = None,
):
    prof = profile or get_profile(None)
    quota = _project_slot_quota(project_slot_quota)
    if quota is not None:
        _lock_project_nodes(conn, target)
    all_nodes = list(_inventory(conn, target, lock=True))
    demands: list[tuple[int, tuple[str, ...]]] = (
        [(prof.slots, prof.required_labels)]
        if count == 1
        else [(max(1, int(seeder_slots)), ()), *[(prof.slots, prof.required_labels) for _ in range(count - 1)]]
    )
    total_needed = sum(need for need, _ in demands)
    detail_base = {
        "pool": target.pool,
        "profile": prof.name,
        "required_labels": list(prof.required_labels),
        "required_slots_per_worker": prof.slots,
        "members": count,
        "required_total_slots": total_needed,
        "registered_nodes": len(all_nodes),
    }

    if not all_nodes:
        raise NoCapacity("no_registered_nodes", detail_base)

    accepting_or_stale = [n for n in all_nodes if n["state"] in ("ACCEPTING", "STALE")]
    if not accepting_or_stale:
        raise NoCapacity(
            "all_nodes_draining",
            {**detail_base, "draining_nodes": sum(1 for n in all_nodes if n["state"] == "DRAINING")},
        )

    live = [n for n in accepting_or_stale if n["state"] == "ACCEPTING"]
    if not live:
        raise NoCapacity(
            "all_nodes_stale",
            {**detail_base, "stale_nodes": len(accepting_or_stale)},
        )

    _check_project_quota(conn, target, total_needed, quota, detail_base)

    # 优先为带标签与多槽需求成员分配节点，避免无标签 seeder 误占专有节点槽位导致 consumer 无处落脚；返回仍保持原成员序。
    ordered_demands = sorted(
        enumerate(demands),
        key=lambda item: (-len(item[1][1]), -item[1][0], item[0]),
    )
    placements: list[dict | None] = [None] * len(demands)
    slots_by_member: list[list[str]] = [[] for _ in demands]
    for idx, (need_slots, req_labels) in ordered_demands:
        matching = [n for n in live if set(req_labels) <= set(n["labels"])]
        if not matching:
            raise NoCapacity(
                "no_matching_node_label",
                {
                    **detail_base,
                    "accepting_nodes": len(live),
                    "matching_nodes": 0,
                },
            )
        fitting = [n for n in matching if (n["capacity"] - n["used"]) >= need_slots]
        if not fitting:
            free_total = sum(max(0, n["capacity"] - n["used"]) for n in matching)
            max_single = max((max(0, n["capacity"] - n["used"]) for n in matching), default=0)
            raise NoCapacity(
                "insufficient_slots",
                {
                    **detail_base,
                    "matching_nodes": len(matching),
                    "free_slots": free_total,
                    "max_free_on_single_node": max_single,
                },
            )
        best = min(
            fitting,
            key=lambda n: (
                len(n["labels"]) if not req_labels else 0,
                n["used"] / n["capacity"],
                n["node_id"],
            ),
        )
        taken = {item["slot"] for item in best["occupied"]}
        picked = [i for i in range(best["capacity"]) if i not in taken][:need_slots]
        for s_idx in picked:
            best["occupied"].append({"slot": s_idx})
        best["used"] += need_slots
        node_id = best["node_id"]
        placements[idx] = {
            "id": node_id,
            "capacity": best["capacity"],
            "slot": picked[0],
            "slots": picked,
        }
        slots_by_member[idx] = [
            node_slot(target.project_id, target.environment, target.pool, node_id, s_idx)
            for s_idx in picked
        ]
    slots = [key for group in slots_by_member for key in group]
    return placements, slots


def allocate_on_node(
    conn,
    target,
    node_id: str,
    slots_needed: int = 1,
    *,
    required_labels: tuple[str, ...] = (),
    project_slot_quota: int | None = None,
):
    """在指定原节点上重新申请 k 个空闲槽位，供 Docker 原地 recover（attempt >= 2）使用。"""
    quota = _project_slot_quota(project_slot_quota)
    if quota is not None:
        _lock_project_nodes(conn, target)
    all_nodes = list(_inventory(conn, target, lock=True))
    node = next((n for n in all_nodes if n["node_id"] == node_id), None)
    detail_base = {
        "pool": target.pool,
        "node_id": node_id,
        "required_labels": list(required_labels),
        "required_slots_per_worker": slots_needed,
    }
    if node is None:
        raise NoCapacity("no_registered_nodes", detail_base)
    if node["state"] in ("DRAINING", "OFFLINE"):
        raise NoCapacity("all_nodes_draining", detail_base)
    if node["state"] != "ACCEPTING":
        raise NoCapacity("all_nodes_stale", detail_base)
    if not set(required_labels) <= set(node["labels"]):
        raise NoCapacity("no_matching_node_label", detail_base)
    _check_project_quota(conn, target, slots_needed, quota, detail_base)
    free = node["capacity"] - node["used"]
    if free < slots_needed:
        raise NoCapacity(
            "insufficient_slots",
            {**detail_base, "free_slots": max(0, free), "max_free_on_single_node": max(0, free)},
        )
    taken = {item["slot"] for item in node["occupied"]}
    picked = [i for i in range(node["capacity"]) if i not in taken][:slots_needed]
    placement = {
        "id": node_id,
        "capacity": node["capacity"],
        "slot": picked[0],
        "slots": picked,
    }
    slot_keys = [
        node_slot(target.project_id, target.environment, target.pool, node_id, s_idx)
        for s_idx in picked
    ]
    return placement, slot_keys


def may_send(conn, snapshot):
    """首发和进入 SENDING 前均锁定整组节点。各成员按相同顺序锁，单节点只读一次报告。"""
    return lock_send_nodes(conn, snapshot)()


def lock_send_nodes(conn, snapshot):
    """按原锁序固定成员和容量，返回只重读外部报告的检查函数。"""
    dep = snapshot["deployment"]
    target = conn.execute(sa.select(deployment).where(deployment.c.id == dep["id"])).one()
    if "node_checks" in dep and (
        dep["node_checks"] != target.readiness.get("node_checks")
        or dep.get("identity") != target.readiness.get("identity")
    ):
        return lambda: False
    members = snapshot.get("members") or [{"node": dep["node"], "role": "worker"}]
    placements = {m["node"]["id"] for m in members}
    rows = conn.execute(
        sa.select(execution_node).where(_scope(target), c.node_id.in_(placements))
        .order_by(c.node_id).with_for_update()
    ).all()
    if len(rows) != len(placements) or any(not row.accepting for row in rows):
        return lambda: False
    return lambda: _reports_ready(target, rows, members, snapshot)


def _reports_ready(target, rows, members, snapshot):
    reports = {}
    for row in rows:
        report = _report(target, row.node_id)
        if not report or report["capacity"] != row.capacity:
            return False
        reports[row.node_id] = report
    required = set((snapshot.get("resource_profile") or {}).get("required_labels", ()))
    for member in members:
        node = member["node"]
        report = reports[node["id"]]
        if report["capacity"] != node["capacity"]:
            return False
        if member["role"] != "seeder" and required and not required.issubset(_safe_labels(report.get("labels"))):
            return False
    # 读取最后一个节点时，首个节点的报告可能已过期。整组按同一时刻裁决。
    return len(reports) == 1 or publications.reports_current(reports.values())


def manage(conn, actor, deployment_id, operation, node_id=None):
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == deployment_id)
    ).one_or_none()
    if target is None:
        raise access.NotFound
    grant = access.authorize(
        conn,
        actor,
        f"node.{operation}",
        target.project_id,
        target.environment,
        node_id or target.id,
        pool=target.pool,
    )

    def reject(reason):
        grant.record(conn, "rejected", reason=reason, pool=target.pool)
        return {"error": reason}, 409

    if not uses_nodes(target.readiness):
        return reject("not_remote_deployment")
    if operation != "list":
        where = sa.and_(_scope(target), c.node_id == node_id)
        report = None
        if operation == "register":
            report = _report(target, node_id)
            if not report:
                return reject("node_not_ready")
            live_labels = _safe_labels(report.get("labels"))
            stmt = insert(execution_node).values(
                project_id=target.project_id,
                environment=target.environment,
                pool=target.pool,
                node_id=node_id,
                capacity=report["capacity"],
                accepting=True,
                labels=live_labels,
            )
            # 重复登记或另一个版本登记同一节点，均不能覆盖停收或扩配额。
            conn.execute(stmt.on_duplicate_key_update(node_id=c.node_id))
        row = conn.execute(sa.select(execution_node).where(where).with_for_update()).one_or_none()
        if not row:
            return reject("node_not_registered")
        if operation == "resume":
            report = _report(target, node_id)
        if operation != "drain" and (not report or report["capacity"] != row.capacity):
            return reject("node_not_ready")
        if operation == "register":
            conn.execute(
                execution_node.update().where(where).values(labels=_safe_labels(report.get("labels")))
            )
        elif operation == "drain":
            conn.execute(execution_node.update().where(where).values(accepting=False))
        elif operation == "resume":
            conn.execute(
                execution_node.update()
                .where(where)
                .values(accepting=True, labels=_safe_labels(report.get("labels")))
            )
    nodes = list(_inventory(conn, target))
    if operation == "list":
        grant.record(conn, "read", pool=target.pool)
        return {"deployment_id": target.id, "pool": target.pool, "nodes": nodes}
    item = next(n for n in nodes if n["node_id"] == node_id)
    grant.record(conn, item["state"], pool=target.pool)
    return item

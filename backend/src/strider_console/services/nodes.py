"""节点归属池而不是版本。心跳只决定能否派发，占用以平台持久账为准。"""

import sqlalchemy as sa
from sqlalchemy.dialects.mysql import insert

from strider_console.manifest import uses_nodes
from strider_console.models import deployment, execution_node, resource_claim
from strider_console.services import access, publications
from strider_console.services.resources import node_slot

c = execution_node.c


class NoCapacity(Exception):
    pass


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
    owners = {
        key: {"crawl_run_id": owner, "generation": generation}
        for key, owner, generation in conn.execute(
            sa.select(claim.resource_key, claim.crawl_run_id, claim.generation).where(
                claim.resource_key.in_([key for keys in slots.values() for key in keys]),
                claim.crawl_run_id.is_not(None),
            )
        )
    }
    for row in rows:
        report = _report(target, row.node_id)
        healthy = bool(report and report["capacity"] == row.capacity)
        occupied = [
            {"slot": slot, **owners[key]}
            for slot, key in enumerate(slots[row.node_id])
            if key in owners
        ]
        if row.accepting:
            state = "ACCEPTING" if healthy else "STALE"
        else:
            state = "DRAINING" if occupied else "OFFLINE"
        yield {
            "node_id": row.node_id,
            "state": state,
            "heartbeat_valid": healthy,
            "observed_at": report["observed_at"] if report else None,
            "capacity": row.capacity,
            "used": len(occupied),
            "available": row.capacity - len(occupied) if state == "ACCEPTING" else 0,
            "occupied": occupied,
        }


def allocate(conn, target, count):
    live = [n for n in _inventory(conn, target, lock=True) if n["state"] == "ACCEPTING"]
    if not live:
        raise NoCapacity("node_unavailable")
    # 一次锁定池内登记，整组有位置才允许预占。新选槽位立即计入本次分配。
    placements, slots = [], []
    for _ in range(count):
        best = min(live, key=lambda n: (n["used"] / n["capacity"], n["node_id"]))
        if best["used"] >= best["capacity"]:
            raise NoCapacity("node_quota")
        taken = {item["slot"] for item in best["occupied"]}
        slot = next(i for i in range(best["capacity"]) if i not in taken)
        best["occupied"].append({"slot": slot})
        best["used"] += 1
        node_id = best["node_id"]
        placements.append({"id": node_id, "capacity": best["capacity"], "slot": slot})
        slots.append(node_slot(target.project_id, target.environment, target.pool, node_id, slot))
    return placements, slots


def may_send(conn, snapshot):
    dep = snapshot["deployment"]
    node = dep["node"]
    target = conn.execute(sa.select(deployment).where(deployment.c.id == dep["id"])).one()
    row = conn.execute(
        sa.select(execution_node).where(_scope(target), c.node_id == node["id"]).with_for_update()
    ).one_or_none()
    if not row or not row.accepting or row.capacity != node["capacity"]:
        return False
    report = _report(target, row.node_id)
    return bool(report and report["capacity"] == row.capacity)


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

    if not uses_nodes(target.readiness.get("strider"), target.readiness):
        return reject("not_remote_deployment")
    if operation != "list":
        where = sa.and_(_scope(target), c.node_id == node_id)
        if operation == "register":
            report = _report(target, node_id)
            if not report:
                return reject("node_not_ready")
            stmt = insert(execution_node).values(
                project_id=target.project_id,
                environment=target.environment,
                pool=target.pool,
                node_id=node_id,
                capacity=report["capacity"],
                accepting=True,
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
        if operation in ("drain", "resume"):
            conn.execute(
                execution_node.update().where(where).values(accepting=operation == "resume")
            )
    nodes = list(_inventory(conn, target))
    if operation == "list":
        grant.record(conn, "read", pool=target.pool)
        return {"deployment_id": target.id, "pool": target.pool, "nodes": nodes}
    item = next(n for n in nodes if n["node_id"] == node_id)
    grant.record(conn, item["state"], pool=target.pool)
    return item

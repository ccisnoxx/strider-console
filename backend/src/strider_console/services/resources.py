"""把部署预检结果解析为业务资源；控制路由和连接别名不参与互斥。"""

import json
import re

import sqlalchemy as sa
from sqlalchemy.dialects.mysql import insert

from strider_console.manifest import BATCH, TASK_TABLE
from strider_console.models import resource_claim, run_event


class NotReady(Exception):
    pass


class Busy(Exception):
    def __init__(self, holder: str, overlap: bool):
        self.holder = holder
        self.overlap = overlap


def _name(value) -> str:
    # 只接受登记过的非敏感标识，不把连接串或任意 JSON 写入快照。
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_.:-]+", value):
        raise NotReady
    return value


def _space(value, runtime_id: str) -> str:
    if not isinstance(value, str):
        raise NotReady
    return _name(value.replace("{runtime_run_id}", runtime_id))


def _key(*parts) -> str:
    key = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
    if len(key) > 512:
        raise NotReady
    return key


def mysql_key(instance: str, database: str, table: str) -> str:
    return _key("mysql", instance, _name(database), _name(table))


def batch_key(instance: str, database: str) -> str:
    return _key("batch", instance, _name(database), BATCH["table"], BATCH["name"])


def redis_key(instance: str, db: int, space: str, name: str) -> str:
    return _key("redis", instance, db, space, name)


def node_slot(project, environment, pool, node_id, slot):
    return _key("node", project, environment, pool, node_id, slot)


def job_slot(job_id: str) -> str:
    # G1b 每作业限一个执行；此键与队列、Outbox、目标表的占用分别结算。
    return _key("job", job_id)


def resource_keys(job_id, aliases, bindings, readiness, runtime_id, *, kind="Spider") -> list[str]:
    if not isinstance(readiness, dict) or readiness.get("ready") is not True:
        raise NotReady
    resources = readiness.get("resources")
    if not isinstance(bindings, dict) or not isinstance(resources, dict):
        raise NotReady
    if resources.keys() != bindings.keys():
        raise NotReady
    if kind == "AirSpider":
        # 内存队列与事件不会跨 Worker 共享。只预占实际使用的业务表。
        if set(aliases) != {"catalog_mysql"} or "catalog_mysql" not in resources:
            raise NotReady
    elif bindings.keys() != set(aliases):
        raise NotReady

    keys = {job_slot(job_id)}
    kinds = set()
    for alias in aliases:
        value = resources[alias]
        instance = _name(bindings[alias])
        if not isinstance(value, dict):
            raise NotReady
        resource, db = value.get("kind"), value.get("db")
        if resource == "redis" and type(db) is int and db >= 0:
            for space in ("queue", "outbox"):
                if kind in ("TaskSpider", "BatchSpider"):
                    entry = "catalog_batch" if kind == "BatchSpider" else "catalog_task"
                    pattern = entry + ":{runtime_run_id}"
                else:
                    pattern = value.get(space)
                name = _space(pattern, runtime_id)
                keys.add(redis_key(instance, db, space, name))
        elif resource == "mysql":
            keys.add(mysql_key(instance, db, value.get("table")))
            if kind == "TaskSpider":
                if readiness.get("task_table") != TASK_TABLE:
                    raise NotReady
                keys.add(mysql_key(instance, db, TASK_TABLE))
            if kind == "BatchSpider":
                if readiness.get("batch") != BATCH:
                    raise NotReady
                keys.add(mysql_key(instance, db, BATCH["source"]))
                keys.add(batch_key(instance, db))
            for table in readiness.get("sink_targets", {}).values():
                keys.add(mysql_key(instance, db, table))
        else:
            raise NotReady
        kinds.add(resource)
    if kinds != ({"mysql"} if kind == "AirSpider" else {"redis", "mysql"}):
        raise NotReady
    return sorted(keys)


def reserve(conn: sa.Connection, job_id: str, keys: list[str]) -> dict[str, int]:
    """按固定顺序锁行。冲突时撤销本次全部新键和代次，外层仍能记录决定。"""
    claim = resource_claim.c
    generations = {}
    with conn.begin_nested():
        for key in keys:
            # 主键争用由 InnoDB 串行化；只对已释放的行递增代次。
            stmt = insert(resource_claim).values(resource_key=key, generation=1)
            conn.execute(
                stmt.on_duplicate_key_update(
                    generation=sa.case(
                        (claim.crawl_run_id.is_(None), claim.generation + 1),
                        else_=claim.generation,
                    )
                )
            )
            holder, generation = conn.execute(
                sa.select(claim.crawl_run_id, claim.generation)
                .where(claim.resource_key == key)
                .with_for_update()
            ).one()
            if holder is not None:
                raise Busy(holder, key == job_slot(job_id))
            generations[key] = generation
    return generations


def original_claims(conn, execution_id):
    return conn.execute(
        sa.select(run_event.c.payload).where(
            run_event.c.execution_id == execution_id,
            run_event.c.source == "console",
            run_event.c.event_key.endswith("intent:START"),
        )
    ).scalar_one()["claims"]


def unstarted_claims(conn, worker):
    if worker.role in ("seeder", "consumer"):
        # 仅确认一个成员未启动不能撤销其他成员的占用。
        return {}
    claims = original_claims(conn, worker.id)
    # 本次没有启动不等于前序留下的业务已结算。
    if worker.recovery:
        return {key: gen for key, gen in claims.items() if json.loads(key)[0] == "job"}
    return claims


def release_claims(conn, run_id, claims):
    """只接受首次预占留下的代次。不能拿当前持有者的代次补一张过期释放单。"""
    released = {}
    for key, generation in sorted(claims.items()):
        changed = conn.execute(
            resource_claim.update()
            .where(
                resource_claim.c.resource_key == key,
                resource_claim.c.crawl_run_id == run_id,
                resource_claim.c.generation == generation,
            )
            .values(crawl_run_id=None, reason=None)
        )
        if changed.rowcount:
            released[key] = generation
    return released


def locked_claims(conn, keys):
    c = resource_claim.c
    return {
        key: (owner, generation)
        for key, owner, generation in conn.execute(
            sa.select(c.resource_key, c.crawl_run_id, c.generation)
            .where(c.resource_key.in_(keys)).order_by(c.resource_key).with_for_update()
        )
    }


def owns_claims(conn, worker, snapshot):
    claims = original_claims(conn, worker.id)
    return set(claims) == set(snapshot["resource_keys"]) and locked_claims(conn, claims) == {
        key: (worker.crawl_run_id, generation) for key, generation in claims.items()
    }


def inherit(conn, worker, snapshot):
    """业务占用连续保留；已释放的计算槽也不得被别人借用过。换代使旧释放单失效。"""
    claims = original_claims(conn, worker.id)
    slot = job_slot(snapshot["job_id"])
    expected = {
        key: (None if key == slot else worker.crawl_run_id, generation)
        for key, generation in claims.items()
    }
    if set(claims) != set(snapshot["resource_keys"]) or locked_claims(conn, claims) != expected:
        raise NotReady
    c = resource_claim.c
    conn.execute(resource_claim.update().where(c.resource_key.in_(claims))
                 .values(generation=c.generation + 1))
    return {key: generation + 1 for key, generation in claims.items()}

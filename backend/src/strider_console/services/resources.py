"""按部署预检结果解析业务资源和计算槽。连接别名不参与互斥。"""

import json
import re

import sqlalchemy as sa
from sqlalchemy.dialects.mysql import insert

from strider_console.manifest import valid_batch_config, valid_identifier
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


def _space(value, entry_name: str, runtime_id: str) -> str:
    if not isinstance(value, str):
        raise NotReady
    rendered = value.replace("{entry}", entry_name).replace("{runtime_run_id}", runtime_id)
    return _name(rendered)


def _key(*parts) -> str:
    key = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
    if len(key) > 512:
        raise NotReady
    return key


def mysql_key(instance: str, database: str, table: str) -> str:
    return _key("mysql", instance, _name(database), _name(table))


def mysql_partition_key(
    instance: str, database: str, table: str, column: str, value
) -> str:
    if not valid_identifier(column) or type(value) not in (int, str):
        raise NotReady
    token = str(value)
    if not re.fullmatch(r"[a-zA-Z0-9_.:-]{1,64}", token):
        raise NotReady
    return _key("mysql_partition", instance, _name(database), _name(table), column, token)


def mysql_concurrent_key(instance: str, database: str, table: str, writer_id: str) -> str:
    return _key("mysql_concurrent", instance, _name(database), _name(table), _name(writer_id))


def matches_mysql_binding(
    resource_keys_list, server: str, database: str, *, table: str | None = None
) -> bool:
    """支持整表锁、分区锁与并发写入锁的统一 MySQL 绑定校验。"""
    for raw in resource_keys_list or ():
        parts = json.loads(raw)
        if parts[0] in ("mysql", "mysql_partition", "mysql_concurrent"):
            if parts[1] == server and parts[2] == database:
                if table is None or parts[3] == table:
                    return True
    return False


def _table_prefix(kind: str, instance: str, database: str, table: str) -> str:
    # 构造精确 JSON 前缀用于同一张表的跨模式互斥检查（带尾逗号防止表名前缀碰撞）。
    return json.dumps([kind, instance, database, table], ensure_ascii=False, separators=(",", ":"))[:-1] + ","


def batch_key(instance: str, database: str, coordinator_table: str, batch_name: str) -> str:
    return _key("batch", instance, _name(database), _name(coordinator_table), _name(batch_name))


def redis_instance_token(instance: str, generation: int | None = None) -> str:
    token = _name(instance)
    if generation is None:
        return token
    if type(generation) is not int or generation < 1:
        raise NotReady
    return _name(f"{token}:g{generation}")


def redis_key(
    instance: str, db: int, space: str, name: str, *, generation: int | None = None
) -> str:
    return _key("redis", redis_instance_token(instance, generation), db, space, name)


def node_slot(project, environment, pool, node_id, slot):
    return _key("node", project, environment, pool, node_id, slot)


def cooperation_slot(deployment_id: str) -> str:
    # 同一部署共享控制配额。两个未到齐的组不能分别占满部分名额。
    return _key("cooperation", _name(deployment_id))


def job_slot(job_id: str) -> str:
    # 每作业限一个执行；此键与队列、Outbox、目标表的占用分别结算。
    return _key("job", job_id)


def session_slot(
    project_id: str,
    environment: str,
    session_ref: str,
    *,
    scope: str = "project_env",
    deployment_id: str | None = None,
    job_id: str | None = None,
) -> str:
    """外部受控会话（allow_concurrent=false）互斥锁键，按声明 scope 精确隔离。"""
    if scope == "project_env":
        return _key("session", _name(project_id), _name(environment), _name(session_ref))
    if scope == "deployment":
        if not deployment_id:
            raise NotReady
        return _key(
            "session",
            "deployment",
            _name(project_id),
            _name(environment),
            _name(deployment_id),
            _name(session_ref),
        )
    if scope == "job":
        if not job_id:
            raise NotReady
        return _key(
            "session",
            "job",
            _name(project_id),
            _name(environment),
            _name(job_id),
            _name(session_ref),
        )
    raise NotReady


def resource_keys(
    job_id,
    entry_name,
    aliases,
    bindings,
    readiness,
    runtime_id,
    *,
    kind="Spider",
    resource_policy=None,
    parameters=None,
    project_id: str | None = None,
    environment: str | None = None,
    deployment_id: str | None = None,
    capabilities=None,
) -> list[str]:
    if not isinstance(readiness, dict) or readiness.get("ready") is not True:
        raise NotReady
    resources = readiness.get("resources")
    if not isinstance(bindings, dict) or not isinstance(resources, dict):
        raise NotReady
    if resources.keys() != bindings.keys() or not set(aliases) <= bindings.keys():
        raise NotReady
    if kind != "PythonScript" and not aliases:
        raise NotReady

    lock_mode = getattr(resource_policy, "sink_lock", "exclusive_table") if resource_policy else "exclusive_table"
    isolation = readiness.get("sink_isolation") or {}

    keys = {job_slot(job_id)}
    coop = readiness.get("cooperation")
    if (
        readiness.get("backend", "local") == "local" and lock_mode != "exclusive_table"
        and isinstance(coop, dict) and coop.get("entry") == entry_name
    ):
        # 整表独占已使同一入口串行。仅分区或并发写入需要额外的本地协作槽。
        keys.add(cooperation_slot(deployment_id))
    if (
        capabilities is not None
        and getattr(capabilities, "session_mode", None) == "shared_ref"
        and getattr(capabilities, "session_ref", None)
    ):
        sref = capabilities.session_ref
        sb_map = readiness.get("session_bindings")
        if not isinstance(sb_map, dict) or not isinstance(sb_map.get(sref), dict):
            raise NotReady
        if sb_map[sref].get("allow_concurrent") is False:
            if not project_id or not environment:
                raise NotReady
            scope = sb_map[sref].get("scope") or "project_env"
            keys.add(
                session_slot(
                    project_id,
                    environment,
                    sref,
                    scope=scope,
                    deployment_id=deployment_id,
                    job_id=job_id,
                )
            )
    if kind == "PythonScript":
        for alias in aliases:
            value = resources[alias]
            _name(bindings[alias])
            if not isinstance(value, dict) or value.get("kind") not in ("mysql", "redis"):
                raise NotReady
        return sorted(keys)
    kinds = set()
    for alias in aliases:
        value = resources[alias]
        instance = _name(bindings[alias])
        if not isinstance(value, dict):
            raise NotReady
        resource, db = value.get("kind"), value.get("db")
        if resource == "redis" and type(db) is int and db >= 0:
            generation = value.get("generation", 1)
            if type(generation) is not int or generation < 1:
                raise NotReady
            for space in ("queue", "outbox"):
                pattern = value.get(space) or "{entry}:{runtime_run_id}"
                name = _space(pattern, entry_name, runtime_id)
                keys.add(redis_key(instance, db, space, name, generation=generation))
        elif resource == "mysql":
            from strider_console.services.settlement import entry_sink_targets

            if value.get("table"):
                keys.add(mysql_key(instance, db, value["table"]))
            # 任务源与批次协调器始终保持独占锁，不随目标输出表策略降级。
            if kind == "TaskSpider":
                task_table = (readiness.get("task_tables") or {}).get(entry_name) or readiness.get(
                    "task_table"
                )
                if not valid_identifier(task_table):
                    raise NotReady
                keys.add(mysql_key(instance, db, task_table))
            if kind == "BatchSpider":
                batch = (readiness.get("batches") or {}).get(entry_name) or readiness.get("batch")
                if not valid_batch_config(batch, require_runs_table=True):
                    raise NotReady
                keys.add(mysql_key(instance, db, batch["source"]))
                keys.add(batch_key(instance, db, batch["table"], batch["name"]))
            targets = entry_sink_targets(readiness, entry_name)
            if not targets:
                raise NotReady
            for sink_id, table in targets.items():
                if lock_mode == "exclusive_table":
                    keys.add(mysql_key(instance, db, table))
                elif lock_mode == "partition_mutex":
                    spec = isolation.get(sink_id)
                    param_name = resource_policy.partition_param
                    col_name = resource_policy.partition_column
                    if (
                        not isinstance(spec, dict)
                        or spec.get("mode") != "partition_mutex"
                        or spec.get("partition_column") != col_name
                        or spec.get("unique_constraint") is not True
                        or not isinstance(parameters, dict)
                        or param_name not in parameters
                    ):
                        raise NotReady
                    keys.add(
                        mysql_partition_key(instance, db, table, col_name, parameters[param_name])
                    )
                elif lock_mode == "concurrent_write":
                    spec = isolation.get(sink_id)
                    if (
                        not isinstance(spec, dict)
                        or spec.get("mode") != "concurrent_write"
                        or spec.get("write_policy") != resource_policy.write_policy
                        or spec.get("idempotent") is not True
                    ):
                        raise NotReady
                    # 并发写入锁按作业维度隔离，绝不靠拼接 runtime_run_id 绕过锁约束。
                    keys.add(mysql_concurrent_key(instance, db, table, job_id))
                else:
                    raise NotReady
        else:
            raise NotReady
        kinds.add(resource)
    if kinds != ({"mysql"} if kind == "AirSpider" else {"redis", "mysql"}):
        raise NotReady
    return sorted(keys)


def _check_table_lock_compatibility(conn: sa.Connection, key: str) -> None:
    """强制同一张业务表的跨模式锁互斥：整表独占与分区/并发互斥，分区与并发互斥，不同分区列互斥。"""
    parts = json.loads(key)
    kind = parts[0]
    if kind not in ("mysql", "mysql_partition", "mysql_concurrent"):
        return
    claim = resource_claim.c
    inst, db, table = parts[1], parts[2], parts[3]
    excl_key = mysql_key(inst, db, table)
    part_prefix = _table_prefix("mysql_partition", inst, db, table)
    conc_prefix = _table_prefix("mysql_concurrent", inst, db, table)

    if kind == "mysql":
        # 整表独占：不得与任何活跃分区锁或并发写入锁并存。
        conflict = conn.execute(
            sa.select(claim.crawl_run_id)
            .where(
                claim.crawl_run_id.is_not(None),
                sa.or_(
                    claim.resource_key.startswith(part_prefix, autoescape=True),
                    claim.resource_key.startswith(conc_prefix, autoescape=True),
                ),
            )
            .order_by(claim.resource_key)
            .limit(1)
            .with_for_update()
        ).scalar_one_or_none()
        if conflict is not None:
            raise Busy(conflict, False)
        return

    # 分区锁/并发锁均先核对整表独占锁未被持有
    excl_holder = conn.execute(
        sa.select(claim.crawl_run_id)
        .where(claim.resource_key == excl_key, claim.crawl_run_id.is_not(None))
        .with_for_update()
    ).scalar_one_or_none()
    if excl_holder is not None:
        raise Busy(excl_holder, False)

    if kind == "mysql_partition":
        # 分区锁不得与并发写入锁混跑，也不得与同表不同分区列的活跃分区锁混跑。
        col = parts[4]
        same_col_prefix = (
            json.dumps(["mysql_partition", inst, db, table, col], ensure_ascii=False, separators=(",", ":"))[:-1]
            + ","
        )
        conflict = conn.execute(
            sa.select(claim.crawl_run_id)
            .where(
                claim.crawl_run_id.is_not(None),
                sa.or_(
                    claim.resource_key.startswith(conc_prefix, autoescape=True),
                    sa.and_(
                        claim.resource_key.startswith(part_prefix, autoescape=True),
                        ~claim.resource_key.startswith(same_col_prefix, autoescape=True),
                    ),
                ),
            )
            .order_by(claim.resource_key)
            .limit(1)
            .with_for_update()
        ).scalar_one_or_none()
        if conflict is not None:
            raise Busy(conflict, False)
    else:
        # 并发写入锁不得与任何活跃分区锁混跑。
        conflict = conn.execute(
            sa.select(claim.crawl_run_id)
            .where(
                claim.crawl_run_id.is_not(None),
                claim.resource_key.startswith(part_prefix, autoescape=True),
            )
            .order_by(claim.resource_key)
            .limit(1)
            .with_for_update()
        ).scalar_one_or_none()
        if conflict is not None:
            raise Busy(conflict, False)


def reserve(conn: sa.Connection, job_id: str, keys: list[str]) -> dict[str, int]:
    """按固定顺序锁行并核验跨模式表锁兼容性。冲突时撤销本次全部新键和代次，外层仍能记录决定。"""
    claim = resource_claim.c
    generations = {}
    key_set = set(keys)
    slot = job_slot(job_id)

    def _acquire_exclusive(key: str, *, overlap: bool = False) -> int:
        # 优先 SELECT ... FOR UPDATE 直接加 X 锁，避免稳态下 ON DUPLICATE KEY UPDATE 的 S->X 锁升级死锁。
        row = conn.execute(
            sa.select(claim.crawl_run_id, claim.generation)
            .where(claim.resource_key == key)
            .with_for_update()
        ).one_or_none()
        if row is not None:
            holder, generation = row
            if holder is not None:
                raise Busy(holder, overlap)
            next_gen = generation + 1
            conn.execute(
                resource_claim.update()
                .where(claim.resource_key == key)
                .values(generation=next_gen)
            )
            return next_gen
        # 首次见到该资源键：通过主键幂等插入，随后锁行校验。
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
            raise Busy(holder, overlap)
        return generation

    with conn.begin_nested():
        # 1. 先锁当前作业槽，保持与外层 job 行锁一致并优先识别同作业重叠（job_overlap）。
        if slot in key_set:
            generations[slot] = _acquire_exclusive(slot, overlap=True)

        # 2. 对全部涉表按规范排序先锁表锚点行（mysql_key），使整表/分区/并发锁对同表严格串行化且无死锁。
        table_anchors = sorted(
            {
                mysql_key(parts[1], parts[2], parts[3])
                for key in keys
                for parts in (json.loads(key),)
                if parts[0] in ("mysql", "mysql_partition", "mysql_concurrent")
            }
        )
        for anchor in table_anchors:
            if anchor in key_set:
                generations[anchor] = _acquire_exclusive(anchor, overlap=False)
            else:
                row = conn.execute(
                    sa.select(claim.crawl_run_id)
                    .where(claim.resource_key == anchor)
                    .with_for_update()
                ).one_or_none()
                if row is None:
                    stmt = insert(resource_claim).values(resource_key=anchor, generation=1)
                    conn.execute(stmt.on_duplicate_key_update(generation=claim.generation))
                    holder = conn.execute(
                        sa.select(claim.crawl_run_id)
                        .where(claim.resource_key == anchor)
                        .with_for_update()
                    ).scalar_one()
                else:
                    holder = row[0]
                if holder is not None:
                    raise Busy(holder, False)

        # 3. 在持有全部涉表锚点锁的前提下按规范顺序核对跨模式兼容性并预占剩余资源键。
        for key in sorted(keys, key=claim_lock_order):
            _check_table_lock_compatibility(conn, key)
            if key in generations:
                continue
            generations[key] = _acquire_exclusive(key, overlap=(key == slot))
    return generations


def claim_lock_order(key: str) -> tuple[int, str]:
    """全平台统一资源行加锁顺序：job -> mysql 整表锚点 -> 分区/并发键 -> 其余资源（batch/task/redis/node）。"""
    try:
        kind = json.loads(key)[0]
    except (ValueError, TypeError, IndexError):
        kind = ""
    if kind == "job":
        rank = 0
    elif kind == "mysql":
        rank = 1
    elif kind in ("mysql_partition", "mysql_concurrent"):
        rank = 2
    else:
        rank = 3
    return (rank, key)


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
    # 传统 Strider 恢复继承了前序未结算的业务占用，本次未启动仅能释放计算槽（job 与 node 槽位）；
    # script_checkpoint 恢复是在前序已结算释放后通过 reserve() 重新预占的全部资源（含非并发 session_slot），
    # 若本次未启动必须整组释放，避免 session_slot 永久泄漏并导致死锁。
    if worker.recovery and not (
        isinstance(worker.recovery, dict) and worker.recovery.get("kind") == "script_checkpoint"
    ):
        return {key: gen for key, gen in claims.items() if json.loads(key)[0] in ("job", "node")}
    return claims


def release_claims(conn, run_id, claims):
    """只接受首次预占留下的代次，并按与 reserve() 一致的规范顺序加锁释放，消除相反锁序死锁。"""
    released = {}
    for key, generation in sorted(claims.items(), key=lambda item: claim_lock_order(item[0])):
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
    """按统一规范顺序逐键主键加 X 锁，避免 InnoDB IN(...) 索引扫描顺序与 reserve() 相反引发死锁。"""
    c = resource_claim.c
    result = {}
    for key in sorted(set(keys), key=claim_lock_order):
        row = conn.execute(
            sa.select(c.crawl_run_id, c.generation)
            .where(c.resource_key == key)
            .with_for_update()
        ).one_or_none()
        if row is not None:
            result[key] = (row[0], row[1])
    return result


def owns_claims(conn, worker, snapshot):
    owner_id = (
        snapshot["members"][0]["execution_id"]
        if "members" in snapshot and snapshot["members"]
        else worker.id
    )
    claims = original_claims(conn, owner_id)
    return set(claims) == set(snapshot["resource_keys"]) and locked_claims(conn, claims) == {
        key: (worker.crawl_run_id, generation) for key, generation in claims.items()
    }


def inherit(conn, worker, snapshot, *, new_node_keys: list[str] | None = None):
    """业务占用连续保留；已释放的计算槽（job_slot）不得被借用过；Docker 恢复按规范锁序重新预占节点槽位。"""
    claims = original_claims(conn, worker.id)
    slot = job_slot(snapshot["job_id"])
    non_node_claims = {k: g for k, g in claims.items() if json.loads(k)[0] != "node"}
    snap_non_node = {k for k in snapshot["resource_keys"] if json.loads(k)[0] != "node"}
    if set(non_node_claims) != snap_non_node:
        raise NotReady
    expected_non_node = {
        key: (None if key == slot else worker.crawl_run_id, generation)
        for key, generation in non_node_claims.items()
    }
    fresh_node_keys = list(new_node_keys or ())
    all_keys = sorted(set(non_node_claims) | set(fresh_node_keys), key=claim_lock_order)
    c = resource_claim.c
    generations: dict[str, int] = {}

    for key in all_keys:
        if key in non_node_claims:
            row = conn.execute(
                sa.select(c.crawl_run_id, c.generation)
                .where(c.resource_key == key)
                .with_for_update()
            ).one_or_none()
            if row is None or (row[0], row[1]) != expected_non_node[key]:
                raise NotReady
            next_gen = row[1] + 1
            conn.execute(
                resource_claim.update().where(c.resource_key == key).values(generation=next_gen)
            )
            generations[key] = next_gen
        else:
            row = conn.execute(
                sa.select(c.crawl_run_id, c.generation)
                .where(c.resource_key == key)
                .with_for_update()
            ).one_or_none()
            if row is not None:
                holder, gen = row
                if holder is not None:
                    raise Busy(holder, False)
                next_gen = gen + 1
                conn.execute(
                    resource_claim.update().where(c.resource_key == key).values(generation=next_gen)
                )
                generations[key] = next_gen
            else:
                stmt = insert(resource_claim).values(resource_key=key, generation=1)
                conn.execute(
                    stmt.on_duplicate_key_update(
                        generation=sa.case(
                            (c.crawl_run_id.is_(None), c.generation + 1),
                            else_=c.generation,
                        )
                    )
                )
                holder, gen = conn.execute(
                    sa.select(c.crawl_run_id, c.generation)
                    .where(c.resource_key == key)
                    .with_for_update()
                ).one()
                if holder is not None:
                    raise Busy(holder, False)
                generations[key] = gen
    return generations

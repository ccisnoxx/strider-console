"""手动与计划触发的共同受理事务；提交事务前不向外发布任何启动请求。"""

import time
from uuid import uuid4

import sqlalchemy as sa

from strider_console.manifest import (
    ManifestError,
    parse_manifest,
    uses_nodes,
    valid_recovery_plan,
    valid_targets,
)
from strider_console.models import (
    deployment,
    job,
    release,
    resource_claim,
    run_event,
    trigger_record,
)
from strider_console.services.access import NotFound, Session, authorize
from strider_console.services.nodes import NoCapacity, allocate
from strider_console.services.publications import live
from strider_console.services.resources import (
    Busy,
    NotReady,
    job_slot,
    reserve,
    resource_keys,
)
from strider_console.services.settlement import UnsupportedSettlement, resolve_settlement
from strider_console.services.snapshots import (
    read_snapshot,
    record_initial_run,
    request_digest,
)


class Conflict(Exception):
    pass


def lookup(conn, operator: Session, trigger_id: str) -> dict:
    row = conn.execute(
        sa.select(trigger_record.c.response).where(trigger_record.c.id == trigger_id)
    ).one_or_none()
    if row is None:
        raise NotFound
    response = row.response
    grant = authorize(
        conn,
        operator,
        "trigger.read",
        response["project_id"],
        response["environment"],
        response["trigger_id"],
    )
    grant.record(conn, "read")
    return response


def authorize_run(conn, operator: Session, run, action):
    # 归属取自不可变快照，不依赖今天的作业或默认部署。
    return authorize(
        conn,
        operator,
        action,
        run.snapshot["project_id"],
        run.snapshot["deployment"]["environment"],
        run.id,
    )


def _digest(body):
    try:
        return request_digest(body)
    except (ValueError, RecursionError) as exc:
        raise ManifestError("请求无法规范化") from exc


def _replay(conn, operator, original, body):
    response = original.response
    grant = authorize(
        conn,
        operator,
        "run.start",
        response["project_id"],
        response["environment"],
        response["job_id"],
    )
    if original.request_digest != _digest(body):
        raise Conflict
    grant.record(conn, "replayed", trigger_id=response["trigger_id"])
    return response


def verified_entries(conn, target):
    if not isinstance(target.readiness, dict) or target.readiness.get("ready") is not True:
        raise NotReady
    proof = target.readiness.get("identity")
    if proof and not live(target.id, proof):
        raise NotReady
    version = conn.execute(sa.select(release).where(release.c.id == target.release_id)).one()
    try:
        manifest = parse_manifest(version.manifest, framework_version=version.framework_version)
    except ManifestError as exc:
        raise NotReady from exc
    if uses_nodes(target.readiness) and (
        not proof or target.readiness.get("strider") != version.framework_version
    ):
        raise NotReady
    if "sink_targets" in target.readiness and not valid_targets(target.readiness["sink_targets"]):
        raise NotReady
    if (
        manifest.project != target.project_id
        or not isinstance(version.registry, dict)
        or not isinstance(version.validation, dict)
        or version.validation.get("verified") is not True
    ):
        raise NotReady
    recovery = target.readiness.get("recovery") or {}
    return {
        name: entry
        for name, entry in manifest.spiders.items()
        if version.registry.get(name) == entry.factory
        and (
            not entry.recovery_modes
            or (
                proof
                and (recovery.get(name) or {}).get("modes") == list(entry.recovery_modes)
                and isinstance((recovery.get(name) or {}).get("plan"), dict)
                and valid_recovery_plan(
                    {"mode": entry.recovery_modes[0], **recovery[name]["plan"]}
                )
            )
        )
        and (
            entry.kind == "Spider"
            or target.readiness.get("entries", {}).get(name) == entry.kind
        )
    }


def verified_entry(conn, target, name):
    entry = verified_entries(conn, target).get(name)
    if entry is None:
        raise NotReady
    return entry


def _prepare(conn, current, target, supplied, runtime_id):
    if not isinstance(current.parameters, dict):
        raise NotReady
    entry = verified_entry(conn, target, current.entry)
    if current.recovery_mode not in ("none", *entry.recovery_modes):
        raise NotReady
    resolve_settlement(entry, target.bindings, target.readiness, current.acceptance_rules)
    parameters = entry.resolve(current.parameters | supplied)
    keys = resource_keys(
        current.id,
        entry.name,
        entry.connections,
        target.bindings,
        target.readiness,
        runtime_id,
        kind=entry.kind,
        resource_policy=entry.resource_policy,
        parameters=parameters,
    )
    return parameters, keys


def _record_start(conn, response, runtime_id, parameters, generations, node):
    run_id = response["crawl_run_id"]
    execution_id = f"exec_{uuid4().hex}"
    record_initial_run(
        conn,
        trigger_id=response["trigger_id"],
        crawl_run_id=run_id,
        runtime_run_id=runtime_id,
        execution_id=execution_id,
        control_run_id=runtime_id,
        intent_id=f"start_{uuid4().hex}",
        parameters=parameters,
        resource_keys=list(generations),
        node=node,
    )
    attach_claims(conn, run_id, execution_id, generations, 1)


def attach_claims(conn, run_id, execution_id, generations, attempt):
    conn.execute(
        resource_claim.update()
        .where(resource_claim.c.resource_key.in_(list(generations)))
        .values(crawl_run_id=run_id, reason="START")
    )
    conn.execute(
        run_event.insert().values(
            id=f"ev_{uuid4().hex}",
            crawl_run_id=run_id,
            execution_id=execution_id,
            source="console",
            event_key="intent:START" if attempt == 1 else f"{attempt}:intent:START",
            occurred_at=sa.text("UTC_TIMESTAMP(6)"),
            payload={"claims": generations},
        )
    )


def is_mysql_deadlock(exc: BaseException) -> bool:
    """识别 InnoDB 死锁（1213）及其在 SAVEPOINT 回滚时触发的级联 1305。"""
    seen = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        orig = getattr(cur, "orig", None)
        args = getattr(orig, "args", ())
        if args and args[0] == 1213:
            return True
        cur = cur.__cause__ or cur.__context__
    return False


_is_mysql_deadlock = is_mysql_deadlock


def submit(
    engine: sa.Engine, operator: Session, job_id: str, key: str, body: dict
) -> dict:
    trigger_key = "manual:" + request_digest({"caller": operator.caller, "key": key})
    prior = sa.select(trigger_record.c.request_digest, trigger_record.c.response).where(
        trigger_record.c.job_id == job_id, trigger_record.c.trigger_key == trigger_key
    )
    # 持有者可能在本事务等待业务资源期间刚提交。读取其冻结范围必须可见该提交。
    # 首次冷启动创建新表锚点行时，若并发 INSERT 触发 InnoDB 1213 死锁，有界重试并依赖幂等键保持精确一次。
    for attempt in range(4):
        try:
            with engine.execution_options(isolation_level="READ COMMITTED").begin() as conn:
                current = conn.execute(
                    sa.select(job).where(job.c.id == job_id).with_for_update()
                ).one_or_none()
                if current is None:
                    raise NotFound
                target = conn.execute(
                    sa.select(deployment).where(deployment.c.id == current.deployment_id)
                ).one()
                original = conn.execute(prior).one_or_none()
                if original:
                    return _replay(conn, operator, original, body)
                grant = authorize(
                    conn, operator, "run.start", current.project_id, target.environment, current.id
                )
                digest = _digest(body)
                if body.keys() - {"parameters"} or not isinstance(body.get("parameters", {}), dict):
                    raise ManifestError("只能传入参数对象")

                try:
                    response = decide(
                        conn,
                        current,
                        target,
                        trigger_key=trigger_key,
                        digest=digest,
                        caller=operator.caller,
                        supplied=body.get("parameters", {}),
                    )
                except sa.exc.IntegrityError as exc:
                    if exc.orig.args[0] != 1062 or "uq_trigger_key" not in str(exc.orig):
                        raise
                    # 正常调用已由作业锁串行化；若另一个写入口先提交，先撤销本次预占。
                    conn.rollback()
                    with engine.begin() as reader:
                        return _replay(reader, operator, reader.execute(prior).one(), body)
                grant.record(
                    conn,
                    response["decision"],
                    reason=response.get("reason", "role_permits"),
                    trigger_id=response["trigger_id"],
                )
                return response
        except sa.exc.OperationalError as exc:
            if attempt < 3 and _is_mysql_deadlock(exc):
                time.sleep(0.01 * (attempt + 1))
                continue
            raise


def decide(
    conn,
    current,
    target,
    *,
    trigger_key,
    digest,
    caller,
    supplied,
    scheduled_at=None,
    schedule_info=None,
    skip_reason=None,
):
    """调用方持有作业锁，负责原键重放、授权和事务提交。跳过不占资源。"""
    response = {
        "project_id": current.project_id,
        "environment": target.environment,
        "job_id": current.id,
        "trigger_id": f"tr_{uuid4().hex}",
        "crawl_run_id": None,
    }
    if schedule_info:
        response.update(
            source="schedule", schedule=schedule_info, environment=schedule_info["environment"]
        )
    holder = None
    if skip_reason:
        response.update(decision="SKIPPED", reason=skip_reason)
    elif response["environment"] != target.environment:
        response.update(decision="BLOCKED", reason="schedule_scope_changed")
    else:
        runtime_id = f"run_{uuid4().hex}"
        try:
            parameters, keys = _prepare(conn, current, target, supplied, runtime_id)
            node = None
            if uses_nodes(target.readiness):
                owner = conn.scalar(
                    sa.select(resource_claim.c.crawl_run_id).where(
                        resource_claim.c.resource_key == job_slot(current.id)
                    )
                )
                if owner:
                    raise Busy(owner, True)
                coop = target.readiness.get("cooperation")
                size = (
                    1 + coop["consumers"]
                    if isinstance(coop, dict) and coop.get("entry") == current.entry
                    else 1
                )
                node, slots = allocate(conn, target, size)
                keys = sorted([*keys, *slots])
            generations = reserve(conn, current.id, keys)
        except NoCapacity as exc:
            response.update(decision="BLOCKED", reason=str(exc))
        except UnsupportedSettlement as exc:
            response.update(decision="BLOCKED", reason=exc.reason)
        except ManifestError:
            if not schedule_info:
                raise
            response.update(decision="BLOCKED", reason="invalid_job_parameters")
        except NotReady:
            response.update(decision="BLOCKED", reason="deployment_not_ready")
        except Busy as busy:
            holder = busy.holder
            if busy.overlap:
                response.update(decision="SKIPPED", reason="job_overlap")
            else:
                response.update(decision="BLOCKED", reason="resource_busy")
            snapshot = read_snapshot(conn, holder)
            if (
                snapshot["project_id"] == current.project_id
                and snapshot["deployment"]["environment"] == target.environment
            ):
                response["blocked_by"] = holder
        else:
            response.update(decision="ACCEPTED", crawl_run_id=f"cr_{uuid4().hex}")

    conn.execute(
        trigger_record.insert().values(
            id=response["trigger_id"],
            job_id=current.id,
            trigger_key=trigger_key,
            source="schedule" if schedule_info else "manual",
            caller=caller,
            request_digest=digest,
            scheduled_at=scheduled_at,
            decision=response["decision"],
            reason=response.get("reason"),
            blocked_by=holder,
            response=response,
        )
    )
    if response["decision"] == "ACCEPTED":
        _record_start(conn, response, runtime_id, parameters, generations, node)
    return response

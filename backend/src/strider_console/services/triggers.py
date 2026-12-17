"""手动与计划触发的共同受理事务；提交事务前不向外发布任何启动请求。"""

import time
from datetime import UTC, timedelta
from uuid import uuid4

import sqlalchemy as sa

from strider_console.manifest import (
    ManifestError,
    parse_manifest,
    uses_nodes,
    valid_recovery_plan,
    valid_targets,
)
from strider_console.profiles import get_profile
from strider_console.models import (
    deployment,
    job,
    pending_trigger,
    release,
    resource_claim,
    run_event,
    trigger_record,
)
from strider_console.services import access as access_svc
from strider_console.services.access import NotFound, Session, authorize
from strider_console.services.nodes import NoCapacity, allocate
from strider_console.services.publications import live
from strider_console.services.run_directives import new_control_run_id
from strider_console.services.resources import (
    Busy,
    NotReady,
    job_slot,
    reserve,
    resource_keys,
)
from strider_console.services.settlement import (
    UnsupportedSettlement,
    entry_script_contract,
    expected_script_contract,
    resolve_settlement,
)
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


def _replay(conn, operator, original, body, *, action: str = "run.start"):
    response = original.response
    grant = authorize(
        conn,
        operator,
        action,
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
    from strider_console.services.publications import FACTORY_SPEC

    result = {}
    for name, entry in manifest.entries.items():
        reg_target = version.registry.get(name)
        if entry.is_script:
            if (
                not isinstance(reg_target, str)
                or not FACTORY_SPEC.fullmatch(reg_target)
                or target.readiness.get("entries", {}).get(name) != entry.kind
                or expected_script_contract(entry) != entry_script_contract(target.readiness, name)
            ):
                continue
            result[name] = entry
            continue
        if (
            reg_target == entry.factory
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
        ):
            result[name] = entry
    return result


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
    try:
        profile = get_profile(getattr(current, "resource_profile", None) or entry.resource_profile)
    except ValueError as exc:
        raise NotReady from exc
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
        project_id=current.project_id,
        environment=target.environment,
        deployment_id=target.id,
        capabilities=entry.capabilities,
    )
    return parameters, keys, profile


def _record_start(
    conn,
    response,
    runtime_id,
    parameters,
    generations,
    node,
    resource_profile=None,
    *,
    dry_run: bool = False,
    dry_run_options: dict | None = None,
):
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
        resource_profile=resource_profile,
        dry_run=dry_run,
        dry_run_options=dry_run_options,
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
                    can_stop = access_svc.permits(grant.role, target.environment, "run.stop")
                    response = decide(
                        conn,
                        current,
                        target,
                        trigger_key=trigger_key,
                        digest=digest,
                        caller=operator.caller,
                        supplied=body.get("parameters", {}),
                        allow_replace=can_stop,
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


DEFAULT_DRY_RUN_SCRIPT_TIMEOUT_SECONDS = 300


def submit_dry_run(
    engine: sa.Engine, operator: Session, job_id: str, key: str, body: dict
) -> dict:
    """发起受控样本试运行：不入等待槽、绝不 REPLACE 正式运行、隔离告警/自动恢复/SLA 基线。"""
    trigger_key = "dry_run:" + request_digest({"caller": operator.caller, "key": key})
    prior = sa.select(trigger_record.c.request_digest, trigger_record.c.response).where(
        trigger_record.c.job_id == job_id, trigger_record.c.trigger_key == trigger_key
    )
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
                    return _replay(conn, operator, original, body, action="run.dry_run")
                grant = authorize(
                    conn,
                    operator,
                    "run.dry_run",
                    current.project_id,
                    target.environment,
                    current.id,
                )
                digest = _digest(body)
                if body.keys() - {"parameters", "timeout_seconds"} or not isinstance(
                    body.get("parameters", {}), dict
                ):
                    raise ManifestError("试运行只允许传入 parameters 和可选 timeout_seconds")
                raw_timeout = body.get("timeout_seconds")
                if raw_timeout is not None and (
                    type(raw_timeout) is not int or not 10 <= raw_timeout <= 86400
                ):
                    raise ManifestError("试运行超时须为 10..86400 之间的整数秒")

                dry_run_options: dict = {}
                try:
                    entry = verified_entry(conn, target, current.entry)
                except NotReady:
                    entry = None
                if entry is not None:
                    if entry.is_script and entry.script is not None:
                        max_allowed = int(entry.script.timeout_seconds)
                        if raw_timeout is not None:
                            if raw_timeout > max_allowed:
                                raise ManifestError("试运行超时不得超过脚本清单声明的 timeout_seconds")
                            eff_timeout = raw_timeout
                        else:
                            eff_timeout = min(max_allowed, DEFAULT_DRY_RUN_SCRIPT_TIMEOUT_SECONDS)
                        dry_run_options["timeout_seconds"] = eff_timeout
                    elif raw_timeout is not None:
                        raise ManifestError("仅 PythonScript 入口支持收紧试运行超时")
                elif raw_timeout is not None:
                    dry_run_options["timeout_seconds"] = raw_timeout

                try:
                    response = decide(
                        conn,
                        current,
                        target,
                        trigger_key=trigger_key,
                        digest=digest,
                        caller=operator.caller,
                        supplied=body.get("parameters", {}),
                        allow_queue=False,
                        allow_replace=False,
                        source_override="dry_run",
                        dry_run=True,
                        dry_run_options=dry_run_options or None,
                    )
                except sa.exc.IntegrityError as exc:
                    if exc.orig.args[0] != 1062 or "uq_trigger_key" not in str(exc.orig):
                        raise
                    conn.rollback()
                    with engine.begin() as reader:
                        return _replay(
                            reader, operator, reader.execute(prior).one(), body, action="run.dry_run"
                        )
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


def _utc_text(value) -> str:
    return value.replace(tzinfo=UTC).isoformat().replace("+00:00", "Z")


def _worker_has_open_manual_review(conn, worker) -> bool:
    if worker.owner_epoch is None:
        return False
    from strider_console.services.evidence import is_manual_closed

    ev = run_event.c
    opened = conn.scalar(
        sa.select(ev.id)
        .where(
            ev.execution_id == worker.id,
            ev.owner_epoch == worker.owner_epoch,
            ev.source == "manual",
        )
        .limit(1)
    )
    return bool(opened) and not is_manual_closed(conn, worker.id, worker.owner_epoch)


def _holder_blocks_replace(conn, workers) -> str | None:
    if any(_worker_has_open_manual_review(conn, w) for w in workers):
        return "holder_requires_manual_review"
    if any(w.evidence_status == "CONFLICT" for w in workers):
        return "holder_requires_manual_review"
    if any(w.exit_status == "UNVERIFIED" for w in workers):
        return "holder_requires_manual_review"
    return None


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
    allow_queue=True,
    allow_replace=True,
    respect_pending=True,
    source_override=None,
    dry_run: bool = False,
    dry_run_options: dict | None = None,
):
    """调用方持有作业锁，负责原键重放、授权和事务提交。跳过不占资源。"""
    source = source_override or ("dry_run" if dry_run else ("schedule" if schedule_info else "manual"))
    response = {
        "project_id": current.project_id,
        "environment": target.environment,
        "job_id": current.id,
        "trigger_id": f"tr_{uuid4().hex}",
        "crawl_run_id": None,
    }
    if dry_run:
        response.update(source="dry_run", is_dry_run=True)
    if schedule_info:
        response.update(
            source="schedule", schedule=schedule_info, environment=schedule_info["environment"]
        )
    holder = None
    pending_action: dict | None = None
    if skip_reason:
        response.update(decision="SKIPPED", reason=skip_reason)
    elif response["environment"] != target.environment:
        response.update(decision="BLOCKED", reason="schedule_scope_changed")
    else:
        runtime_id = new_control_run_id(directive_kind="dry_run" if dry_run else None)
        eff_profile = None
        try:
            parameters, keys, eff_profile = _prepare(conn, current, target, supplied, runtime_id)
            # 先以非加锁读检查当前作业槽：调用方已持 job 行锁，避免在 REPLACE 分支先锁 resource_claim 再锁 execution 形成反向锁序。
            owner = conn.scalar(
                sa.select(resource_claim.c.crawl_run_id).where(
                    resource_claim.c.resource_key == job_slot(current.id)
                )
            )
            if owner:
                raise Busy(owner, True)
            # 作业槽已释放但尚存在活跃等待/停旧槽时，严禁新触发（含干跑）绕过等待槽插队或令 STOPPING_OLD 孤儿化。
            active_pending = None
            if respect_pending:
                pt = pending_trigger.c
                active_pending = conn.execute(
                    sa.select(pending_trigger)
                    .where(pt.active_slot == current.id)
                    .with_for_update()
                ).one_or_none()
            if active_pending is not None:
                rules = current.mutex_rules if isinstance(current.mutex_rules, dict) else {}
                overlap_mode = rules.get("overlap", "SKIP")
                if not allow_queue:
                    response.update(decision="SKIPPED", reason="job_overlap")
                elif active_pending.environment != target.environment:
                    response.update(decision="BLOCKED", reason="schedule_scope_changed")
                elif overlap_mode == "SKIP":
                    response.update(decision="SKIPPED", reason="job_overlap")
                else:
                    now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
                    override_params = source == "manual" or active_pending.source != "manual"
                    response.update(
                        decision="QUEUED",
                        reason="coalesced_into_pending",
                        pending_trigger_id=active_pending.id,
                        deadline_at=_utc_text(active_pending.deadline_at),
                    )
                    pending_action = {
                        "op": "update",
                        "id": active_pending.id,
                        "values": {
                            "coalesced_count": active_pending.coalesced_count + 1,
                            "updated_at": now,
                            **(
                                {
                                    "source": source,
                                    "caller": caller,
                                    "supplied_parameters": supplied,
                                }
                                if override_params
                                else {}
                            ),
                        },
                    }
            else:
                node = None
                if uses_nodes(target.readiness):
                    coop = target.readiness.get("cooperation")
                    size = (
                        1 + coop["consumers"]
                        if isinstance(coop, dict) and coop.get("entry") == current.entry
                        else 1
                    )
                    node, slots = allocate(conn, target, size, profile=eff_profile)
                    keys = sorted([*keys, *slots])
                generations = reserve(conn, current.id, keys)
                response.update(decision="ACCEPTED", crawl_run_id=f"cr_{uuid4().hex}")
        except NoCapacity as exc:
            response.update(decision="BLOCKED", reason=str(exc))
            if exc.detail:
                response["capacity_detail"] = exc.detail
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
            snapshot = read_snapshot(conn, holder)
            same_scope = (
                snapshot["project_id"] == current.project_id
                and snapshot["deployment"]["environment"] == target.environment
            )
            if same_scope:
                response["blocked_by"] = holder
            if not busy.overlap:
                response.update(decision="BLOCKED", reason="resource_busy")
            else:
                rules = current.mutex_rules if isinstance(current.mutex_rules, dict) else {}
                overlap_mode = rules.get("overlap", "SKIP")
                if not allow_queue or not same_scope or overlap_mode == "SKIP":
                    response.update(decision="SKIPPED", reason="job_overlap")
                elif overlap_mode == "COALESCE_ONE":
                    now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
                    wait_sec = int(rules.get("wait_timeout_seconds", 3600))
                    deadline = now + timedelta(seconds=wait_sec)
                    pt = pending_trigger.c
                    existing = conn.execute(
                        sa.select(pending_trigger)
                        .where(pt.active_slot == current.id)
                        .with_for_update()
                    ).one_or_none()
                    if existing is None:
                        pid = f"pt_{uuid4().hex}"
                        response.update(
                            decision="QUEUED",
                            reason="queued_waiting",
                            pending_trigger_id=pid,
                            deadline_at=_utc_text(deadline),
                        )
                        pending_action = {
                            "op": "insert",
                            "values": {
                                "id": pid,
                                "job_id": current.id,
                                "active_slot": current.id,
                                "environment": target.environment,
                                "mode": "COALESCE_ONE",
                                "state": "WAITING",
                                "source": source,
                                "caller": caller,
                                "origin_trigger_id": response["trigger_id"],
                                "target_run_id": None,
                                "supplied_parameters": supplied,
                                "coalesced_count": 0,
                                "deadline_at": deadline,
                                "updated_at": now,
                            },
                        }
                    else:
                        override_params = source == "manual" or existing.source != "manual"
                        # 保持首次入槽的 deadline_at 不被周期性定时触发无限顺延，防止旧运行卡死时等待槽永不过期。
                        new_deadline = existing.deadline_at
                        response.update(
                            decision="QUEUED",
                            reason="coalesced_into_pending",
                            pending_trigger_id=existing.id,
                            deadline_at=_utc_text(new_deadline),
                        )
                        pending_action = {
                            "op": "update",
                            "id": existing.id,
                            "values": {
                                "coalesced_count": existing.coalesced_count + 1,
                                "updated_at": now,
                                **(
                                    {
                                        "source": source,
                                        "caller": caller,
                                        "supplied_parameters": supplied,
                                    }
                                    if override_params
                                    else {}
                                ),
                            },
                        }
                elif overlap_mode == "REPLACE":
                    if not allow_replace:
                        response.update(decision="BLOCKED", reason="forbidden")
                    else:
                        from strider_console.services.stops import (
                            lock_members,
                            request_stop,
                            still_active,
                        )

                        # 严格保持全局锁序：已持 job 锁 -> pending_trigger -> execution -> START/STOP。
                        pt = pending_trigger.c
                        existing = conn.execute(
                            sa.select(pending_trigger)
                            .where(pt.active_slot == current.id)
                            .with_for_update()
                        ).one_or_none()
                        workers = lock_members(conn, holder)
                        blocked_reason = _holder_blocks_replace(conn, workers)
                        if blocked_reason:
                            response.update(decision="BLOCKED", reason=blocked_reason)
                        else:
                            for worker in workers:
                                if still_active(worker) and worker.desired_state == "RUN":
                                    request_stop(conn, worker)
                            now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
                            replace_sec = int(rules.get("replace_timeout_seconds", 300))
                            deadline = now + timedelta(seconds=replace_sec)
                            if existing is None:
                                pid = f"pt_{uuid4().hex}"
                                response.update(
                                    decision="QUEUED",
                                    reason="replacing_active_run",
                                    pending_trigger_id=pid,
                                    replacing_run_id=holder,
                                    deadline_at=_utc_text(deadline),
                                )
                                pending_action = {
                                    "op": "insert",
                                    "values": {
                                        "id": pid,
                                        "job_id": current.id,
                                        "active_slot": current.id,
                                        "environment": target.environment,
                                        "mode": "REPLACE",
                                        "state": "STOPPING_OLD",
                                        "source": source,
                                        "caller": caller,
                                        "origin_trigger_id": response["trigger_id"],
                                        "target_run_id": holder,
                                        "supplied_parameters": supplied,
                                        "coalesced_count": 0,
                                        "deadline_at": deadline,
                                        "updated_at": now,
                                    },
                                }
                            else:
                                override_params = source == "manual" or existing.source != "manual"
                                same_target = (
                                    existing.state == "STOPPING_OLD"
                                    and existing.target_run_id == holder
                                )
                                eff_deadline = existing.deadline_at if same_target else deadline
                                response.update(
                                    decision="QUEUED",
                                    reason="replacing_active_run",
                                    pending_trigger_id=existing.id,
                                    replacing_run_id=holder,
                                    deadline_at=_utc_text(eff_deadline),
                                )
                                pending_action = {
                                    "op": "update",
                                    "id": existing.id,
                                    "values": {
                                        "mode": "REPLACE",
                                        "state": "STOPPING_OLD",
                                        "target_run_id": holder,
                                        "coalesced_count": existing.coalesced_count + 1,
                                        "deadline_at": eff_deadline,
                                        "updated_at": now,
                                        **(
                                            {
                                                "source": source,
                                                "caller": caller,
                                                "supplied_parameters": supplied,
                                            }
                                            if override_params
                                            else {}
                                        ),
                                    },
                                }
                else:
                    response.update(decision="SKIPPED", reason="job_overlap")

    conn.execute(
        trigger_record.insert().values(
            id=response["trigger_id"],
            job_id=current.id,
            trigger_key=trigger_key,
            source=source,
            caller=caller,
            request_digest=digest,
            scheduled_at=scheduled_at,
            decision=response["decision"],
            reason=response.get("reason"),
            blocked_by=holder,
            response=response,
        )
    )
    if pending_action is not None:
        if pending_action["op"] == "insert":
            conn.execute(pending_trigger.insert().values(**pending_action["values"]))
        else:
            conn.execute(
                pending_trigger.update()
                .where(pending_trigger.c.id == pending_action["id"])
                .values(**pending_action["values"])
            )
    if response["decision"] == "ACCEPTED":
        _record_start(
            conn,
            response,
            runtime_id,
            parameters,
            generations,
            node,
            resource_profile=eff_profile.as_frozen() if eff_profile is not None else None,
            dry_run=dry_run,
            dry_run_options=dry_run_options,
        )
    return response

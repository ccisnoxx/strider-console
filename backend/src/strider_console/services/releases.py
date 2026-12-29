"""发布、部署和默认指针的写事务。只消费可信制品与现场证据，不执行用户代码。"""

import sqlalchemy as sa

from strider_console.manifest import ManifestError, available_recovery_modes, parse_manifest
from strider_console.profiles import get_profile
from strider_console.models import (
    audit_log,
    crawl_run,
    deployment,
    deployment_default,
    job,
    project,
    release,
)
from strider_console.services import access, publications
from strider_console.services.publications import ID, Rejected
from strider_console.services.settlement import (
    UnsupportedSettlement,
    default_adapter_for,
    get_adapter,
    resolve_settlement,
)

_SAFE_SESSION_BINDING_KEYS = (
    "scope",
    "refresh_owner",
    "max_concurrency",
    "ttl_seconds",
    "version_cas",
)
_MAX_IMPACT_JOBS = 200


def _version(row):
    return {k: v for k, v in row._mapping.items() if k != "created_at"}


def _register(conn, table, values):
    previous = conn.execute(
        sa.select(table).where(table.c.id == values["id"]).with_for_update()
    ).one_or_none()
    if previous:
        existing = _version(previous)
        if table is deployment:
            # 已登记修订不覆盖当时的就绪证据；心跳时刻、容量与 Redis 进程 run_id 随重启变化。
            for key in ("observed_at", "capacity", "redis_process_ids"):
                existing["readiness"].pop(key, None)
                values["readiness"].pop(key, None)
        if existing != values:
            raise Rejected("immutable_revision", 409)
        return 200
    conn.execute(table.insert().values(**values))
    return 201


def _check_route(conn, target, version, *, lock: bool = True) -> dict:
    """锁的是实例而不是别名。同一实例可被不同项目或环境同时首次激活。

    返回非泄露结构 `{"blocked": bool, "causes": list[str]}`，绝不暴露跨项目/跨环境的对端部署标识。
    """
    if not target.bindings:
        return {"blocked": False, "causes": []}
    # 部署不可变。写路径按主键锁住本目标和同存储的候选；读路径不持行锁。
    instances = sa.func.json_array(*target.bindings.values())
    peers_stmt = (
        sa.select(deployment)
        .where(sa.func.json_overlaps(sa.func.json_extract(deployment.c.bindings, "$.*"), instances))
        .order_by(deployment.c.id)
    )
    if lock:
        peers_stmt = peers_stmt.with_for_update()
    peers = conn.execute(peers_stmt).all()
    protocols, sources = set(), set()
    resources = {
        instance: target.readiness.get("resources", {}).get(alias, {})
        for alias, instance in target.bindings.items()
    }
    versions = dict(
        conn.execute(
            sa.select(release.c.id, release.c.framework_version).where(
                release.c.id.in_({p.release_id for p in peers})
            )
        )
        .tuples()
        .all()
    )
    for peer in peers:
        if peer.release_id == version.id:
            continue
        protocol_change = versions[peer.release_id] != version.framework_version
        peer_has_source = bool(
            peer.readiness.get("task_tables")
            or peer.readiness.get("batches")
            or peer.readiness.get("task_table")
            or peer.readiness.get("batch")
        )
        target_has_source = bool(
            target.readiness.get("task_tables")
            or target.readiness.get("batches")
            or target.readiness.get("task_table")
            or target.readiness.get("batch")
        )
        shared_source = peer_has_source and target_has_source
        if not protocol_change and not shared_source:
            continue
        for alias, instance in peer.bindings.items():
            if instance not in resources:
                continue
            left = peer.readiness.get("resources", {}).get(alias, {})
            right = resources[instance]
            if (
                left.get("db") is not None
                and right.get("db") is not None
                and left["db"] != right["db"]
            ):
                continue
            if protocol_change:
                protocols.add(peer.id)
            elif right.get("kind") != "redis":
                sources.add(peer.id)

    causes: list[str] = []
    if protocols and conn.scalar(
        sa.select(sa.exists().where(deployment_default.c.deployment_id.in_(protocols)))
    ):
        causes.append("protocol_change")
        if lock:
            raise Rejected("cold_cutover_required", 409)
    if not protocols and not sources:
        return {"blocked": False, "causes": []}
    source_entries = {
        name
        for peer in peers
        if peer.id in sources
        for name, kind in (peer.readiness.get("entries") or {}).items()
        if kind in ("TaskSpider", "BatchSpider")
    }
    if not protocols and not source_entries:
        return {"blocked": bool(causes), "causes": causes}
    # 旧快照仍可恢复或重跑。仅将共享任务/批次源的入口纳入切换限制。
    snapshot = crawl_run.c.snapshot
    for dep, entry in (
        (job.c.deployment_id, job.c.entry),
        (snapshot["deployment"]["id"].as_string(), snapshot["entry"].as_string()),
    ):
        if protocols and "protocol_change" not in causes:
            if conn.scalar(sa.select(sa.exists().where(dep.in_(protocols)))):
                causes.append("protocol_change")
        if sources and source_entries and "shared_source" not in causes:
            if conn.scalar(
                sa.select(sa.exists().where(sa.and_(dep.in_(sources), entry.in_(source_entries))))
            ):
                causes.append("shared_source")
        if lock and causes:
            raise Rejected("cold_cutover_required", 409)
    return {"blocked": bool(causes), "causes": causes}


def _safe_session_bindings(readiness: dict | None) -> dict[str, dict]:
    if not isinstance(readiness, dict):
        return {}
    raw = readiness.get("session_bindings")
    if not isinstance(raw, dict):
        return {}
    out: dict[str, dict] = {}
    for ref, meta in raw.items():
        if isinstance(ref, str) and isinstance(meta, dict):
            out[ref] = {k: meta[k] for k in _SAFE_SESSION_BINDING_KEYS if k in meta}
    return out


def _diff_session_bindings(old_readiness: dict | None, new_readiness: dict | None) -> dict:
    old_map = _safe_session_bindings(old_readiness)
    new_map = _safe_session_bindings(new_readiness)
    added = [{"ref": ref, "after": new_map[ref]} for ref in sorted(new_map.keys() - old_map.keys())]
    removed = [
        {"ref": ref, "before": old_map[ref]} for ref in sorted(old_map.keys() - new_map.keys())
    ]
    changed = [
        {"ref": ref, "before": old_map[ref], "after": new_map[ref]}
        for ref in sorted(old_map.keys() & new_map.keys())
        if old_map[ref] != new_map[ref]
    ]
    return {"added": added, "removed": removed, "changed": changed}


def _resolved_adapter_id(entry) -> str | None:
    if entry.settlement_adapter:
        return entry.settlement_adapter
    default = default_adapter_for(entry.kind)
    return default.adapter_id if default else None


def _resolved_adapter_version(entry, manifest) -> str | None:
    if entry.settlement_version is not None:
        return entry.settlement_version
    # 旧清单未声明的版本不能用当前默认值覆盖。
    if entry.kind != "PythonScript" and manifest.framework_version == "1.0.0a2":
        return "1"
    adapter = get_adapter(_resolved_adapter_id(entry))
    return adapter.version if adapter else None


def _evaluate_job_compatibility(current, target, new_manifest, old_manifest) -> dict:
    """单作业激活兼容性与配置差异单一真相源：供预检和实际切换共用。"""
    issues: list[dict] = []
    parameter_diff: dict = {
        "added_defaults": [],
        "removed_keys": [],
        "default_changed": [],
        "constraint_changed": [],
    }
    entry_changes: list[dict] = []
    entry = new_manifest.spiders.get(current.entry)
    if entry is None:
        issues.append(
            {
                "code": "entry_missing",
                "message": f"目标版本中不存在入口 {current.entry}",
            }
        )
    else:
        try:
            entry.resolve(current.parameters)
        except ManifestError:
            issues.append(
                {
                    "code": "invalid_parameters",
                    "message": "现有作业参数不符合目标版本的参数声明",
                }
            )
        if current.recovery_mode not in ("none", *available_recovery_modes(entry, target.readiness)):
            issues.append(
                {
                    "code": "unsupported_recovery_mode",
                    "message": f"目标版本不支持当前中断恢复模式 {current.recovery_mode}",
                }
            )
        if current.resource_profile is not None:
            try:
                profile = get_profile(current.resource_profile)
            except ValueError:
                issues.append(
                    {
                        "code": "incompatible_resource_profile",
                        "message": f"当前资源规格 {current.resource_profile} 无效或已停用",
                    }
                )
            else:
                if "browser" in entry.runtime_stack and "browser" not in profile.required_labels:
                    issues.append(
                        {
                            "code": "incompatible_resource_profile",
                            "message": f"当前资源规格 {current.resource_profile} 缺少 browser 标签",
                        }
                    )
        try:
            resolve_settlement(
                entry, target.bindings, target.readiness, current.acceptance_rules
            )
        except UnsupportedSettlement:
            issues.append(
                {
                    "code": "unsupported_settlement",
                    "message": "目标版本结算能力或验收规则不匹配",
                }
            )

        old_entry = old_manifest.spiders.get(current.entry) if old_manifest else None
        if old_entry is not None:
            supplied = current.parameters if isinstance(current.parameters, dict) else {}
            old_props = old_entry.properties
            new_props = entry.properties
            for key in sorted(new_props.keys() - old_props.keys()):
                parameter_diff["added_defaults"].append(
                    {"key": key, "default": new_props[key].default}
                )
            for key in sorted(old_props.keys() - new_props.keys()):
                parameter_diff["removed_keys"].append(key)
            for key in sorted(old_props.keys() & new_props.keys()):
                old_rule, new_rule = old_props[key], new_props[key]
                if key not in supplied and old_rule.default != new_rule.default:
                    parameter_diff["default_changed"].append(
                        {"key": key, "before": old_rule.default, "after": new_rule.default}
                    )
                old_constraints = {k: v for k, v in old_rule.to_schema().items() if k != "default"}
                new_constraints = {k: v for k, v in new_rule.to_schema().items() if k != "default"}
                if old_constraints != new_constraints:
                    parameter_diff["constraint_changed"].append(
                        {"key": key, "before": old_constraints, "after": new_constraints}
                    )

            for field, before, after in (
                ("kind", old_entry.kind, entry.kind),
                ("runtime_stack", old_entry.runtime_stack, entry.runtime_stack),
                ("settlement_adapter", _resolved_adapter_id(old_entry), _resolved_adapter_id(entry)),
                ("settlement_version", _resolved_adapter_version(old_entry, old_manifest),
                 _resolved_adapter_version(entry, new_manifest)),
                ("session_ref", old_entry.capabilities.session_ref, entry.capabilities.session_ref),
                (
                    "session_restore_strategy",
                    old_entry.capabilities.session_restore_strategy,
                    entry.capabilities.session_restore_strategy,
                ),
            ):
                if before != after:
                    entry_changes.append({"field": field, "before": before, "after": after})

    has_diff = bool(
        entry_changes
        or parameter_diff["added_defaults"]
        or parameter_diff["removed_keys"]
        or parameter_diff["default_changed"]
        or parameter_diff["constraint_changed"]
    )
    return {
        "job_id": current.id,
        "display_name": current.display_name,
        "entry": current.entry,
        "compatible": len(issues) == 0,
        "has_diff": has_diff,
        "issues": issues,
        "parameter_diff": parameter_diff,
        "entry_changes": entry_changes,
    }


def evaluate_activation_impact(conn, target, version, *, lock: bool = False) -> dict:
    """激活影响与兼容性预检的单一真相源；`lock=True` 仅在写事务 `_activate` 中使用。"""
    c = deployment_default.c
    scope = sa.and_(c.project_id == target.project_id, c.environment == target.environment)
    old_stmt = sa.select(deployment_default).where(scope)
    if lock:
        old_stmt = old_stmt.with_for_update()
    old = conn.execute(old_stmt).one_or_none()
    is_already_default = bool(old and old.deployment_id == target.id)

    route_conflict = {"blocked": False, "causes": []}
    if not is_already_default:
        route_conflict = _check_route(conn, target, version, lock=lock)

    old_dep = None
    old_release = None
    old_manifest = None
    jobs = []
    job_items: list[dict] = []
    if old and not is_already_default:
        old_dep = conn.execute(
            sa.select(deployment).where(deployment.c.id == old.deployment_id)
        ).one_or_none()
        if old_dep is not None:
            old_release = conn.execute(
                sa.select(release).where(release.c.id == old_dep.release_id)
            ).one_or_none()
            if old_release is not None:
                try:
                    old_manifest = parse_manifest(
                        old_release.manifest, framework_version=old_release.framework_version
                    )
                except ManifestError:
                    old_manifest = None
        jobs_stmt = (
            sa.select(job)
            .where(
                job.c.project_id == target.project_id,
                job.c.deployment_id == old.deployment_id,
            )
            .order_by(job.c.id)
        )
        if lock:
            jobs_stmt = jobs_stmt.with_for_update()
        jobs = conn.execute(jobs_stmt).all()
        if jobs:
            try:
                new_manifest = parse_manifest(
                    version.manifest, framework_version=version.framework_version
                )
            except ManifestError as exc:
                if lock:
                    raise Rejected("incompatible_job", 409) from exc
                for current in jobs:
                    job_items.append(
                        {
                            "job_id": current.id,
                            "display_name": current.display_name,
                            "entry": current.entry,
                            "compatible": False,
                            "has_diff": False,
                            "issues": [
                                {
                                    "code": "invalid_manifest",
                                    "message": "目标版本清单不再满足当前控制台声明规范",
                                }
                            ],
                            "parameter_diff": {
                                "added_defaults": [],
                                "removed_keys": [],
                                "default_changed": [],
                                "constraint_changed": [],
                            },
                            "entry_changes": [],
                        }
                    )
            else:
                for current in jobs:
                    item = _evaluate_job_compatibility(current, target, new_manifest, old_manifest)
                    job_items.append(item)
                    if lock and not item["compatible"]:
                        raise Rejected("incompatible_job", 409)

    return {
        "old": old,
        "old_dep": old_dep,
        "old_release": old_release,
        "is_already_default": is_already_default,
        "route_conflict": route_conflict,
        "jobs": jobs,
        "job_items": job_items,
    }


def _activate(conn, target, version, expected_revision):
    c = deployment_default.c
    scope = sa.and_(c.project_id == target.project_id, c.environment == target.environment)
    # 先校验预期修订再执行冲突和作业兼容检查（保持原有锁顺序与错误优先级）。
    old = conn.execute(sa.select(deployment_default).where(scope).with_for_update()).one_or_none()
    revision = old.revision if old else 0
    if revision != expected_revision:
        raise Rejected("default_changed", 409)
    evaluated = evaluate_activation_impact(conn, target, version, lock=True)
    jobs = evaluated["jobs"]
    proof = target.readiness.get("identity")
    if not proof or not publications.current_release(version.framework_version) or not publications.live(target.id, proof):
        raise Rejected("deployment_not_ready", 409)
    if not old:
        conn.execute(
            deployment_default.insert().values(
                project_id=target.project_id,
                environment=target.environment,
                deployment_id=target.id,
                revision=1,
            )
        )
    elif old.deployment_id == target.id:
        return {"deployment_id": target.id, "revision": revision, "updated_jobs": 0}
    else:
        conn.execute(
            deployment_default.update()
            .where(scope)
            .values(deployment_id=target.id, revision=revision + 1)
        )
        if jobs:
            conn.execute(
                job.update()
                .where(job.c.id.in_([r.id for r in jobs]))
                .values(deployment_id=target.id, revision=job.c.revision + 1)
            )
    return {
        "deployment_id": target.id,
        "revision": revision + 1,
        "updated_jobs": len(jobs),
    }


def publish(conn, actor, action, body, *, project_id=None, deployment_id=None):
    subject = None
    if action == "deployment.activate":
        target = conn.execute(
            sa.select(deployment).where(deployment.c.id == deployment_id)
        ).one_or_none()
        if not target:
            raise access.NotFound
        project_id, environment, subject = (
            target.project_id,
            target.environment,
            target.id,
        )
    else:
        if not isinstance(body.get("environment"), str):
            return {"error": "invalid_request"}, 400
        if action == "deployment.create":
            if not isinstance(body.get("release_id"), str):
                return {"error": "invalid_request"}, 400
            version = conn.execute(
                sa.select(release).where(release.c.id == body["release_id"])
            ).one_or_none()
            if not version:
                raise access.NotFound
            project_id, subject = version.project_id, version.id
        environment = access.known_environment(conn, project_id, body["environment"])
    # 与成员授权相同的锁顺序；串行化同项目首次默认选择与重复登记。
    repository = conn.scalar(
        sa.select(project.c.repository).where(project.c.id == project_id).with_for_update()
    )
    grant = access.authorize(conn, actor, action, project_id, environment, subject or project_id)
    try:
        if action == "deployment.activate":
            if (
                body.keys() != {"expected_revision"}
                or type(body["expected_revision"]) is not int
                or body["expected_revision"] < 0
            ):
                raise Rejected("invalid_request", 400)
            version = conn.execute(
                sa.select(release).where(release.c.id == target.release_id)
            ).one()
            reply = _activate(conn, target, version, body["expected_revision"])
            grant.record(conn, "activated")
            return reply, 200
        if action == "release.create":
            key, fields = "artifact_id", {"environment", "artifact_id"}
        else:
            key, fields = "target_id", {"environment", "release_id", "target_id"}
        if body.keys() != fields or not isinstance(body[key], str) or not ID.fullmatch(body[key]):
            raise Rejected("invalid_request", 400)
        if action == "release.create":
            values = publications.artifact(body[key], project_id, repository)
            status = _register(conn, release, values)
            reply = {
                "release_id": values["id"],
                "git_ref": values["validation"]["git_ref"],
                **{
                    k: values[k]
                    for k in (
                        "image_digest",
                        "git_sha",
                        "framework_version",
                        "lock_digest",
                    )
                },
            }
        else:
            values = publications.checked_deployment(body[key], _version(version), environment)
            status = _register(conn, deployment, values)
            reply = {
                "deployment_id": values["id"],
                "release_id": version.id,
                "ready": True,
            }
    except Rejected as exc:
        grant.record(conn, "rejected", reason=exc.reason)
        return {"error": exc.reason}, exc.status
    access.audit(
        conn,
        action,
        actor.caller,
        role=grant.role,
        project_id=project_id,
        environment=environment,
        object_id=values["id"],
        reason="token_permits" if actor.is_service_token else "role_permits",
        result="registered" if status == 201 else "existing",
    )
    return reply, status


def describe(conn, actor, deployment_id):
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == deployment_id)
    ).one_or_none()
    if target is None:
        raise access.NotFound
    grant = access.authorize(
        conn, actor, "deployment.read", target.project_id, target.environment, target.id
    )
    current = conn.execute(
        sa.select(deployment_default).where(
            deployment_default.c.project_id == target.project_id,
            deployment_default.c.environment == target.environment,
        )
    ).one_or_none()
    version = conn.execute(sa.select(release).where(release.c.id == target.release_id)).one()
    grant.record(conn, "read")
    return {
        "deployment_id": target.id,
        "environment": target.environment,
        "release_id": version.id,
        "git_sha": version.git_sha,
        "git_ref": version.validation.get("git_ref"),
        "image_digest": version.image_digest,
        "default_deployment_id": current.deployment_id if current else None,
        "default_revision": current.revision if current else 0,
        **availability(target.id, target.readiness, version.framework_version),
        "checks": {
            k: target.readiness[k]
            for k in (
                "backend",
                "python",
                "strider",
                "pipeline",
                "delivery",
                "strict",
                "sink_targets",
                "entry_sink_targets",
                "queue_governance",
                "entry_contracts",
                "runtime_attestation",
                "session_bindings",
                "recovery",
                "entries",
                "task_tables",
                "batches",
                "cooperation",
            )
            if k in target.readiness
        },
    }


def impact(conn, actor, deployment_id):
    """只读激活影响与兼容性预检（WP45，零 DDL，与 `_activate` 共用核心检查）。"""
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == deployment_id)
    ).one_or_none()
    if target is None:
        raise access.NotFound
    grant = access.authorize(
        conn, actor, "deployment.read", target.project_id, target.environment, target.id
    )
    version = conn.execute(sa.select(release).where(release.c.id == target.release_id)).one()
    evaluated = evaluate_activation_impact(conn, target, version, lock=False)
    old = evaluated["old"]
    old_dep = evaluated["old_dep"]
    old_release = evaluated["old_release"]
    is_already_default = evaluated["is_already_default"]
    route_conflict = evaluated["route_conflict"]
    job_items = evaluated["job_items"]

    # 统计当前项目/环境下独立绑定其他部署及已指向目标部署的作业数，避免操作者误判影响范围。
    env_dep_ids = sa.select(deployment.c.id).where(
        deployment.c.project_id == target.project_id,
        deployment.c.environment == target.environment,
    )
    already_on_target_count = int(
        conn.scalar(
            sa.select(sa.func.count())
            .select_from(job)
            .where(
                job.c.project_id == target.project_id,
                job.c.deployment_id == target.id,
            )
        )
        or 0
    )
    excluded_ids = {target.id}
    if old is not None:
        excluded_ids.add(old.deployment_id)
    pinned_other_count = int(
        conn.scalar(
            sa.select(sa.func.count())
            .select_from(job)
            .where(
                job.c.project_id == target.project_id,
                job.c.deployment_id.in_(env_dep_ids),
                job.c.deployment_id.notin_(excluded_ids),
            )
        )
        or 0
    )

    is_rollback = False
    if old_dep is not None and not is_already_default:
        al = audit_log.c
        previously_activated = bool(
            conn.scalar(
                sa.select(
                    sa.exists().where(
                        al.project_id == target.project_id,
                        al.environment == target.environment,
                        al.action == "deployment.activate",
                        al.decision == "ALLOW",
                        al.result == "activated",
                        al.object_id == target.id,
                    )
                )
            )
        )
        is_rollback = previously_activated or (
            target.created_at is not None
            and old_dep.created_at is not None
            and target.created_at < old_dep.created_at
        )

    avail = availability(target.id, target.readiness, version.framework_version)
    incompatible_count = sum(1 for item in job_items if not item["compatible"])
    compatible_count = len(job_items) - incompatible_count
    jobs_with_diffs_count = sum(1 for item in job_items if item["has_diff"])
    unchanged_compatible_count = sum(
        1 for item in job_items if item["compatible"] and not item["has_diff"]
    )

    blockers: list[dict] = []
    if not avail["ready"]:
        blockers.append(
            {
                "code": "deployment_not_ready",
                "reason": avail["reason"] or "deployment_not_ready",
            }
        )
    if route_conflict["blocked"]:
        blockers.append(
            {
                "code": "cold_cutover_required",
                "causes": route_conflict["causes"],
            }
        )
    if incompatible_count > 0:
        blockers.append(
            {
                "code": "incompatible_job",
                "count": incompatible_count,
            }
        )

    # 不兼容作业优先展示，其次有参数/契约变更的作业，最后无变化作业，超过上限截断。
    ordered_jobs = sorted(
        job_items,
        key=lambda item: (item["compatible"], not item["has_diff"], item["job_id"]),
    )
    jobs_truncated = len(ordered_jobs) > _MAX_IMPACT_JOBS
    visible_jobs = ordered_jobs[:_MAX_IMPACT_JOBS]

    session_binding_diff = _diff_session_bindings(
        old_dep.readiness if old_dep is not None else None,
        target.readiness,
    )
    can_activate = (not is_already_default) and len(blockers) == 0

    grant.record(conn, "impact")
    return {
        "deployment_id": target.id,
        "release_id": version.id,
        "environment": target.environment,
        "git_sha": version.git_sha,
        "git_ref": version.validation.get("git_ref"),
        "image_digest": version.image_digest,
        "framework_version": version.framework_version,
        "default_deployment_id": old.deployment_id if old else None,
        "default_release_id": old_release.id if old_release else None,
        "default_revision": old.revision if old else 0,
        "is_already_default": is_already_default,
        "is_rollback": is_rollback,
        "can_activate": can_activate,
        "can_publish": access.permits(grant.role, target.environment, "deployment.activate"),
        "ready": avail["ready"],
        "reason": avail["reason"],
        "observed_at": avail["observed_at"],
        "capacity": avail["capacity"],
        "route_conflict": route_conflict,
        "blockers": blockers,
        "summary": {
            "following_jobs_count": len(job_items),
            "compatible_jobs_count": compatible_count,
            "incompatible_jobs_count": incompatible_count,
            "jobs_with_diffs_count": jobs_with_diffs_count,
            "unchanged_compatible_jobs_count": unchanged_compatible_count,
            "pinned_other_jobs_count": pinned_other_count,
            "already_on_target_jobs_count": already_on_target_count,
        },
        "session_binding_diff": session_binding_diff,
        "jobs": visible_jobs,
        "jobs_truncated": jobs_truncated,
    }


def availability(deployment_id, readiness, framework_version):
    proof = readiness.get("identity")
    status = {}
    if not publications.current_release(framework_version):
        reason = "framework_version_mismatch"
    elif proof:
        try:
            status = publications.heartbeat(deployment_id, proof)
        except Rejected as exc:
            reason = exc.reason
        else:
            reason = None
    else:
        reason = "unverified_deployment"
    return {
        "ready": reason is None,
        "reason": reason,
        "observed_at": status.get("observed_at"),
        "capacity": status.get("capacity"),
    }

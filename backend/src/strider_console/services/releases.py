"""发布、部署和默认指针的写事务。只消费可信制品与现场证据，不执行用户代码。"""

import sqlalchemy as sa

from strider_console.manifest import ManifestError, parse_manifest, uses_nodes
from strider_console.profiles import get_profile
from strider_console.models import (
    crawl_run,
    deployment,
    deployment_default,
    job,
    project,
    release,
)
from strider_console.services import access, publications
from strider_console.services.publications import ID, Rejected
from strider_console.services.settlement import UnsupportedSettlement, resolve_settlement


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


def _check_route(conn, target, version):
    """锁的是实例而不是别名。同一实例可被不同项目或环境同时首次激活。"""
    if not target.bindings:
        return
    # 部署不可变。按主键锁住本目标和同存储的候选；取得锁后再读默认、作业和历史。
    instances = sa.func.json_array(*target.bindings.values())
    peers = conn.execute(
        sa.select(deployment)
        .where(sa.func.json_overlaps(sa.func.json_extract(deployment.c.bindings, "$.*"), instances))
        .order_by(deployment.c.id)
        .with_for_update()
    ).all()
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
    if protocols and conn.scalar(
        sa.select(sa.exists().where(deployment_default.c.deployment_id.in_(protocols)))
    ):
        raise Rejected("cold_cutover_required", 409)
    if not protocols and not sources:
        return
    source_entries = {
        name
        for peer in peers
        if peer.id in sources
        for name, kind in (peer.readiness.get("entries") or {}).items()
        if kind in ("TaskSpider", "BatchSpider")
    }
    if not protocols and not source_entries:
        return
    # 旧快照仍可恢复或重跑。仅将共享任务/批次源的入口纳入切换限制。
    snapshot = crawl_run.c.snapshot
    for dep, entry in (
        (job.c.deployment_id, job.c.entry),
        (snapshot["deployment"]["id"].as_string(), snapshot["entry"].as_string()),
    ):
        clauses = []
        if protocols:
            clauses.append(dep.in_(protocols))
        if sources and source_entries:
            clauses.append(sa.and_(dep.in_(sources), entry.in_(source_entries)))
        conflict = sa.or_(*clauses)
        if conn.scalar(sa.select(sa.exists().where(conflict))):
            raise Rejected("cold_cutover_required", 409)


def _activate(conn, target, version, expected_revision):
    c = deployment_default.c
    scope = sa.and_(c.project_id == target.project_id, c.environment == target.environment)
    old = conn.execute(sa.select(deployment_default).where(scope).with_for_update()).one_or_none()
    revision = old.revision if old else 0
    if revision != expected_revision:
        raise Rejected("default_changed", 409)
    if not old or old.deployment_id != target.id:
        _check_route(conn, target, version)
    # 只有跟随原默认的作业参与换版，明确绑定其他部署的作业不动。
    jobs = []
    if old and old.deployment_id != target.id:
        jobs = conn.execute(
            sa.select(job)
            .where(
                job.c.project_id == target.project_id,
                job.c.deployment_id == old.deployment_id,
            )
            .order_by(job.c.id)
            .with_for_update()
        ).all()
        manifest = parse_manifest(version.manifest, framework_version=version.framework_version)
        for current in jobs:
            try:
                entry = manifest.spiders[current.entry]
                entry.resolve(current.parameters)
                if current.recovery_mode not in ("none", *entry.recovery_modes) or (
                    current.recovery_mode != "none"
                    and not entry.is_script
                    and uses_nodes(target.readiness)
                ):
                    raise Rejected("incompatible_job", 409)
                if (
                    current.resource_profile is not None
                    and "browser" in entry.runtime_stack
                    and "browser" not in get_profile(current.resource_profile).required_labels
                ):
                    raise Rejected("incompatible_job", 409)
                resolve_settlement(
                    entry, target.bindings, target.readiness, current.acceptance_rules
                )
            except (KeyError, ManifestError, UnsupportedSettlement) as exc:
                raise Rejected("incompatible_job", 409) from exc
    proof = target.readiness.get("identity")
    if not proof or not publications.live(target.id, proof):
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
        reason="role_permits",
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
        **availability(target.id, target.readiness),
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


def availability(deployment_id, readiness):
    proof = readiness.get("identity")
    status = {}
    if proof:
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

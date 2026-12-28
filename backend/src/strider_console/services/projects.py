"""项目页以成员环境为边界。历史部署来自平台库，制品选项来自发布目录。"""

import sqlalchemy as sa

from strider_console.models import audit_log, deployment, deployment_default, project, release
from strider_console.services import access, publications, releases


def _rollback_candidate(conn, project_id: str, environment: str, current_id: str | None, versions: list[dict]):
    """零 DDL 计算当前环境的受控回滚候选：优先最近曾激活且当前就绪的部署，其次最新就绪的其他部署，再次最近曾激活但未就绪的部署。"""
    if not current_id or len(versions) <= 1:
        return None
    others = [row for row in versions if row["deployment_id"] != current_id]
    if not others:
        return None
    by_id = {row["deployment_id"]: row for row in others}

    al = audit_log.c
    history_rows = conn.execute(
        sa.select(al.object_id)
        .where(
            al.project_id == project_id,
            al.environment == environment,
            al.action == "deployment.activate",
            al.decision == "ALLOW",
            al.result == "activated",
            al.object_id.is_not(None),
            al.object_id != current_id,
        )
        .order_by(al.id.desc())
        .limit(20)
    ).scalars().all()
    prior_ids: list[str] = []
    seen: set[str] = set()
    for dep_id in history_rows:
        if dep_id in by_id and dep_id not in seen:
            seen.add(dep_id)
            prior_ids.append(dep_id)

    chosen = None
    source = None
    for dep_id in prior_ids:
        if by_id[dep_id]["ready"]:
            chosen = by_id[dep_id]
            source = "previous_active"
            break
    if chosen is None:
        for row in others:
            if row["ready"]:
                chosen = row
                source = "latest_ready"
                break
    if chosen is None and prior_ids:
        chosen = by_id[prior_ids[0]]
        source = "previous_active"
    if chosen is None:
        return None
    return {
        "deployment_id": chosen["deployment_id"],
        "release_id": chosen["release_id"],
        "git_sha": chosen["git_sha"],
        "ready": chosen["ready"],
        "reason": chosen["reason"],
        "source": source,
    }


def view(conn, actor, project_id, environment, *, catalog):
    action = "artifact.list" if catalog else "project.read"
    grant = access.authorize(conn, actor, action, project_id, environment, project_id)
    repository = conn.execute(
        sa.select(project.c.repository).where(project.c.id == project_id)
    ).scalar_one()
    if catalog:
        try:
            options, diagnostics = publications.inspect_choices(project_id, repository, environment)
        except publications.Rejected as exc:
            grant.record(conn, "rejected", reason=exc.reason)
            return {"error": exc.reason}, exc.status
        grant.record(conn, "read")
        return {"artifacts": options, "diagnostics": diagnostics}

    current = conn.execute(
        sa.select(deployment_default).where(
            deployment_default.c.project_id == project_id,
            deployment_default.c.environment == environment,
        )
    ).one_or_none()
    d, r = deployment.c, release.c
    rows = conn.execute(
        sa.select(d.id, d.release_id, d.readiness, r.git_sha, r.image_digest, r.framework_version)
        .select_from(deployment.join(release))
        .where(d.project_id == project_id, d.environment == environment)
        .order_by(d.created_at.desc(), d.id)
    )
    versions = [
        {
            "deployment_id": row.id,
            "release_id": row.release_id,
            "git_sha": row.git_sha,
            "image_digest": row.image_digest,
            "framework_version": row.framework_version,
            **releases.availability(row.id, row.readiness, row.framework_version),
        }
        for row in rows
    ]
    rollback_candidate = _rollback_candidate(
        conn,
        project_id,
        environment,
        current.deployment_id if current else None,
        versions,
    )
    grant.record(conn, "read")
    return {
        "project_id": project_id,
        "environment": environment,
        "role": grant.role,
        "can_publish": access.permits(grant.role, environment, "deployment.activate"),
        # 仓库也可能是带凭据的远程地址，只返回简单别名。
        "repository": repository if publications.ID.fullmatch(repository) else None,
        "default_revision": current.revision if current else 0,
        "default_deployment_id": current.deployment_id if current else None,
        "rollback_candidate": rollback_candidate,
        "deployments": versions,
    }

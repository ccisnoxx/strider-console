"""项目页以成员环境为边界。历史部署来自平台库，制品选项来自发布目录。"""

import sqlalchemy as sa

from strider_console.models import deployment, deployment_default, project, release
from strider_console.services import access, publications, releases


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
            **releases.availability(row.id, row.readiness),
        }
        for row in rows
    ]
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
        "deployments": versions,
    }

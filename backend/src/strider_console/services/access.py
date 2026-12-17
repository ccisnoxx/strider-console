"""会话只给出调用方；每次操作都按对象的真实范围读取当前成员资格。"""

import hashlib
import re
import secrets
from dataclasses import dataclass, field
from datetime import UTC
from uuid import uuid4

import sqlalchemy as sa
from werkzeug.security import check_password_hash, generate_password_hash

from strider_console.models import (
    account,
    audit_log,
    deployment,
    login_session,
    member,
    project,
)

ROLES = ("viewer", "developer", "operator", "admin")
READ = {
    "diagnosis.read",
    "trigger.read",
    "run.list",
    "run.read",
    "logs.read",
    "metrics.read",
    "logs.subscribe",
    "artifact.read",
    "session.read",
    "alert.read",
    "deployment.read",
    "project.read",
    "job.list",
    "schedule.read",
    "schedule.preview",
    "member.list",
}
CONTROL = {"run.start", "run.dry_run", "run.stop", "artifact.download"}
COMPENSATE = {
    "command": "command.replay",
    "request": "request.requeue",
    "event": "event.replay",
    "uncertain": "write.mark_completed",
}
PUBLISH = {"release.create", "deployment.create", "deployment.activate"}
MEMBERSHIP = {"member.grant", "member.revoke", "member.audit.read", "member.account.search"}
ROLE_ORDER = {"admin": 0, "operator": 1, "developer": 2, "viewer": 3}
VALID_NAME = re.compile(r"[a-zA-Z0-9_.-]{1,64}")
SESSION_SECONDS = 8 * 3600


@dataclass(frozen=True)
class Session:
    caller: str
    token_hash: str = field(repr=False)


class NotFound(Exception):
    pass


class Denied(Exception):
    """业务事务回滚后，仅用已解析的标识单独记录拒绝。"""

    def __init__(self, status, *, reason=None, **event):
        self.status = status
        self.reason = (
            reason or {401: "unauthenticated", 403: "role_forbidden", 404: "outside_scope"}[status]
        )
        self.event = event


def audit(conn, action, account_id=None, *, decision="ALLOW", reason, result, **scope):
    row = conn.execute(
        audit_log.insert().values(
            action=action,
            account_id=account_id,
            decision=decision,
            reason=reason,
            result=result,
            **scope,
        )
    )
    return row.inserted_primary_key[0]


@dataclass(frozen=True)
class Grant:
    actor: Session
    action: str
    project_id: str
    environment: str
    object_id: str | None
    role: str

    def record(self, conn, result, *, reason="role_permits", **fields):
        audit(
            conn,
            self.action,
            self.actor.caller,
            project_id=self.project_id,
            environment=self.environment,
            object_id=self.object_id,
            role=self.role,
            reason=reason,
            result=result,
            **fields,
        )


def create_account(conn, username, password, admin_scopes=()):
    if (
        not VALID_NAME.fullmatch(username)
        or not 15 <= len(password) <= 256
        or not password.isprintable()
    ):
        raise ValueError(
            "用户名仅限 1～64 位字母、数字、点、横线和下划线；口令须为 15～256 个可打印字符"
        )
    uid = "usr_" + uuid4().hex
    conn.execute(
        account.insert().values(
            id=uid, username=username, password_hash=generate_password_hash(password)
        )
    )
    audit(conn, "account.create", object_id=uid, reason="local_provision", result="created")
    for project_id, environment in admin_scopes:
        if not VALID_NAME.fullmatch(environment):
            raise ValueError("环境标识无效")
        scope = {"project_id": project_id, "environment": environment}
        conn.execute(member.insert().values(**scope, account_id=uid, role="admin"))
        audit(
            conn,
            "member.bootstrap",
            object_id=uid,
            new_role="admin",
            reason="local_provision",
            result="granted",
            **scope,
        )
    return uid


def _digest(token):
    return hashlib.sha256(token.encode("ascii")).hexdigest()


def login(conn, username, password):
    row = conn.execute(sa.select(account).where(account.c.username == username)).one_or_none()
    if not row or not check_password_hash(row.password_hash, password):
        raise Denied(401, action="login", account_id=row.id if row else None)
    token = secrets.token_urlsafe(32)
    conn.execute(
        login_session.insert().values(
            token_hash=_digest(token),
            account_id=row.id,
            expires_at=sa.func.timestampadd(
                sa.text("SECOND"), SESSION_SECONDS, sa.func.utc_timestamp(6)
            ),
        )
    )
    audit(conn, "login", row.id, reason="authenticated", result="issued")
    return {
        "access_token": token,
        "token_type": "Bearer",
        "expires_in": SESSION_SECONDS,
        "account_id": row.id,
    }


def _active(key):
    return sa.select(login_session.c.account_id).where(
        login_session.c.token_hash == key, login_session.c.expires_at > sa.func.utc_timestamp(6)
    )


def authenticate(conn, header, action):
    match = re.fullmatch(r"(?i:Bearer) ([a-zA-Z0-9_-]{43})", header)
    if match:
        key = _digest(match[1])
        uid = conn.scalar(_active(key))
        if uid:
            return Session(uid, key)
    raise Denied(401, action=action)


def logout(conn, session):
    conn.execute(login_session.delete().where(login_session.c.token_hash == session.token_hash))
    audit(conn, "logout", session.caller, reason="signed_out", result="closed")


def permits(role, environment, action):
    if action in READ:
        return role in ROLES
    if action == "audit.read":
        return role in ("operator", "admin")
    if action in CONTROL or action in {"job.create", "job.update", "schedule.write"}:
        return role == "operator" or (role == "developer" and environment == "test")
    if (
        action in ("run.recover", "run.rerun", "run.manual_review")
        or action in COMPENSATE.values()
        or action in PUBLISH
        or action in {"artifact.list", "node.list", "node.register", "node.drain", "node.resume"}
    ):
        return role == "operator"
    return action in MEMBERSHIP and role == "admin"


def visible_projects(conn, actor):
    if conn.scalar(_active(actor.token_hash).with_for_update(read=True)) != actor.caller:
        raise Denied(401, action="project.list", account_id=actor.caller)
    scopes = conn.execute(
        sa.select(member.c.project_id, member.c.environment)
        .where(member.c.account_id == actor.caller, member.c.role.in_(ROLES))
        .order_by(member.c.project_id, member.c.environment)
        .with_for_update(read=True)
    )
    groups = {}
    for project_id, environment in scopes:
        groups.setdefault(project_id, []).append(environment)
    audit(conn, "project.list", actor.caller, reason="member_scopes", result="read")
    return [{"project_id": key, "environments": envs} for key, envs in groups.items()]


def authorize(conn, actor: Session, action, project_id, environment, object_id, *, pool=None) -> Grant:
    event = {
        "account_id": actor.caller,
        "action": action,
        "project_id": project_id,
        "environment": environment,
        "object_id": object_id,
        "pool": pool,
    }
    # 加锁读不沿用入口时刻的快照。撤权或退出先提交则拒绝，否则等本事务结束。
    if conn.scalar(_active(actor.token_hash).with_for_update(read=True)) != actor.caller:
        raise Denied(401, **event)
    role = conn.scalar(
        sa.select(member.c.role)
        .where(
            member.c.project_id == project_id,
            member.c.environment == environment,
            member.c.account_id == actor.caller,
        )
        .with_for_update(read=True)
    )
    if not permits(role, environment, action):
        raise Denied(403 if role else 404, role=role, **event)
    return Grant(actor, action, project_id, environment, object_id, role)


def known_environment(conn, project_id, environment):
    # 不把提交的任意环境文本记入审计。已绑定成员或已有部署的范围才能用作目标。
    for table in (member, deployment):
        value = conn.scalar(
            sa.select(table.c.environment)
            .where(
                table.c.project_id == project_id,
                table.c.environment == environment,
            )
            .limit(1)
        )
        if value is not None:
            return value
    raise NotFound


def _utc_text(value):
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return value.replace(tzinfo=UTC).isoformat()


def list_members(conn, actor: Session, project_id: str, environment: str) -> dict:
    environment = known_environment(conn, project_id, environment)
    grant = authorize(conn, actor, "member.list", project_id, environment, project_id)
    rows = conn.execute(
        sa.select(member.c.account_id, member.c.role, account.c.username)
        .select_from(member.join(account, member.c.account_id == account.c.id))
        .where(member.c.project_id == project_id, member.c.environment == environment)
    ).all()
    ordered = sorted(rows, key=lambda r: (ROLE_ORDER.get(r.role, 99), r.username, r.account_id))
    grant.record(conn, "read")
    return {
        "project_id": project_id,
        "environment": environment,
        "role": grant.role,
        "can_manage": permits(grant.role, environment, "member.grant"),
        "members": [
            {
                "account_id": row.account_id,
                "username": row.username,
                "role": row.role,
                "is_self": row.account_id == actor.caller,
            }
            for row in ordered
        ],
    }


def search_accounts(
    conn, actor: Session, project_id: str, environment: str, query: str, *, limit: int = 20
) -> dict:
    environment = known_environment(conn, project_id, environment)
    grant = authorize(conn, actor, "member.account.search", project_id, environment, project_id)
    if (
        not isinstance(query, str)
        or not 2 <= len(query) <= 64
        or not VALID_NAME.fullmatch(query)
        or type(limit) is not int
        or not 1 <= limit <= 20
    ):
        raise Denied(
            400,
            reason="invalid_request",
            action="member.account.search",
            account_id=actor.caller,
            project_id=project_id,
            environment=environment,
            object_id=project_id,
            role=grant.role,
        )
    escaped = query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    m = member.c
    a = account.c
    rows = conn.execute(
        sa.select(a.id, a.username, m.role)
        .select_from(
            account.outerjoin(
                member,
                sa.and_(
                    m.account_id == a.id,
                    m.project_id == project_id,
                    m.environment == environment,
                ),
            )
        )
        .where(a.username.like(f"{escaped}%", escape="\\"))
        .order_by(a.username, a.id)
        .limit(limit)
    ).all()
    grant.record(conn, "read")
    return {
        "items": [
            {
                "account_id": row.id,
                "username": row.username,
                "current_role": row.role,
            }
            for row in rows
        ]
    }


def list_member_audits(
    conn,
    actor: Session,
    project_id: str,
    environment: str,
    *,
    cursor: int | None = None,
    limit: int = 50,
) -> dict:
    environment = known_environment(conn, project_id, environment)
    grant = authorize(conn, actor, "member.audit.read", project_id, environment, project_id)
    al = audit_log.c
    conds = [
        al.project_id == project_id,
        al.environment == environment,
        al.action.in_(("member.grant", "member.revoke", "member.bootstrap")),
    ]
    if cursor is not None:
        conds.append(al.id < cursor)
    rows = conn.execute(
        sa.select(
            al.id,
            al.action,
            al.account_id,
            al.object_id,
            al.previous_role,
            al.new_role,
            al.decision,
            al.reason,
            al.result,
            al.created_at,
        )
        .where(*conds)
        .order_by(al.id.desc())
        .limit(limit + 1)
    ).all()
    has_more = len(rows) > limit
    page_rows = rows[:limit]
    account_ids = {
        aid for row in page_rows for aid in (row.account_id, row.object_id) if aid
    }
    usernames = {}
    if account_ids:
        usernames = dict(
            conn.execute(
                sa.select(account.c.id, account.c.username).where(account.c.id.in_(account_ids))
            )
            .tuples()
            .all()
        )
    grant.record(conn, "read")
    items = [
        {
            "id": row.id,
            "action": row.action,
            "actor_id": row.account_id,
            "actor_username": usernames.get(row.account_id) if row.account_id else None,
            "target_id": row.object_id,
            "target_username": usernames.get(row.object_id) if row.object_id else None,
            "previous_role": row.previous_role,
            "new_role": row.new_role,
            "decision": row.decision,
            "reason": row.reason,
            "result": row.result,
            "created_at": _utc_text(row.created_at),
        }
        for row in page_rows
    ]
    return {
        "items": items,
        "next_cursor": str(page_rows[-1].id) if has_more and page_rows else None,
        "has_more": has_more,
    }


def set_role(conn, actor, project_id, environment, account_id, role):
    action = "member.grant" if role else "member.revoke"
    environment = known_environment(conn, project_id, environment)
    target = conn.scalar(sa.select(account.c.id).where(account.c.id == account_id))
    scope = {"project_id": project_id, "environment": environment}
    # 授权维护先锁项目，避免两个管理员互改时以相反顺序锁成员。
    conn.scalar(sa.select(project.c.id).where(project.c.id == project_id).with_for_update())
    grant = authorize(conn, actor, action, project_id, environment, target)
    if target is None:
        raise NotFound
    binding = sa.and_(
        member.c.project_id == project_id,
        member.c.environment == environment,
        member.c.account_id == target,
    )
    previous = conn.scalar(sa.select(member.c.role).where(binding).with_for_update())
    # 防止撤权或降级导致项目/环境失去最后一位管理员而无法通过界面恢复授权。
    if previous == "admin" and role != "admin":
        admins = conn.scalars(
            sa.select(member.c.account_id)
            .where(
                member.c.project_id == project_id,
                member.c.environment == environment,
                member.c.role == "admin",
            )
            .order_by(member.c.account_id)
            .with_for_update()
        ).all()
        if len(admins) <= 1:
            raise Denied(
                409,
                reason="last_admin_protected",
                action=action,
                account_id=actor.caller,
                project_id=project_id,
                environment=environment,
                object_id=target,
                role=grant.role,
                previous_role=previous,
                new_role=role,
            )
    if role is None:
        conn.execute(member.delete().where(binding))
    elif previous:
        conn.execute(member.update().where(binding).values(role=role))
    else:
        conn.execute(member.insert().values(**scope, account_id=target, role=role))
    grant.record(conn, "granted" if role else "revoked", previous_role=previous, new_role=role)

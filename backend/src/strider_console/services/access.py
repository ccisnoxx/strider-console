"""会话只给出调用方；每次操作都按对象的真实范围读取当前成员资格。"""

import hashlib
import re
import secrets
from dataclasses import dataclass, field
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
    "deployment.read",
    "project.read",
    "job.list",
    "schedule.read",
    "schedule.preview",
}
CONTROL = {"run.start", "run.stop"}
COMPENSATE = {
    "command": "command.replay",
    "request": "request.requeue",
    "event": "event.replay",
    "uncertain": "write.mark_completed",
}
PUBLISH = {"release.create", "deployment.create", "deployment.activate"}
MEMBERSHIP = {"member.grant", "member.revoke"}
VALID_NAME = re.compile(r"[a-zA-Z0-9_.-]{1,64}")
SESSION_SECONDS = 8 * 3600


@dataclass(frozen=True)
class Session:
    caller: str
    token_hash: str = field(repr=False)


@dataclass(frozen=True)
class Operator:
    """G1 的服务端限定身份。只可在指定范围内操作本人的手动触发。"""

    caller: str
    project_id: str
    environment: str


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
    actor: Session | Operator
    action: str
    project_id: str
    environment: str
    object_id: str | None
    role: str

    def record(self, conn, result, *, reason="role_permits", **fields):
        if isinstance(self.actor, Session):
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
    if action in CONTROL or action in {"job.create", "schedule.write"}:
        return role == "operator" or (role == "developer" and environment == "test")
    if action in ("run.recover", "run.rerun") or action in COMPENSATE.values() or action in PUBLISH or action in {
        "artifact.list", "node.list", "node.register", "node.drain", "node.resume"
    }:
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


def authorize(conn, actor, action, project_id, environment, object_id, *, caller=None, pool=None) -> Grant:
    if isinstance(actor, Operator):
        if (
            action not in READ | CONTROL
            or (actor.project_id, actor.environment) != (project_id, environment)
            or (caller is not None and actor.caller != caller)
        ):
            raise NotFound
        return Grant(actor, action, project_id, environment, object_id, "operator")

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
    if role is None:
        conn.execute(member.delete().where(binding))
    elif previous:
        conn.execute(member.update().where(binding).values(role=role))
    else:
        conn.execute(member.insert().values(**scope, account_id=target, role=role))
    grant.record(conn, "granted" if role else "revoked", previous_role=previous, new_role=role)

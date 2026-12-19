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
    service_token,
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
MEMBERSHIP = {
    "member.grant",
    "member.revoke",
    "member.audit.read",
    "member.account.search",
    "token.list",
    "token.create",
    "token.revoke",
}
ROLE_ORDER = {"admin": 0, "operator": 1, "developer": 2, "viewer": 3}
VALID_NAME = re.compile(r"[a-zA-Z0-9_.-]{1,64}")
TOKEN_NAME_RE = re.compile(r"[a-zA-Z0-9\u4e00-\u9fff][a-zA-Z0-9\u4e00-\u9fff _.:-]{0,63}")
SERVICE_TOKEN_ROLE = "service_token"
SERVICE_TOKEN_MAX_ACTIVE = 20
SERVICE_TOKEN_MAX_DAYS = 365
SERVICE_TOKEN_TOUCH_INTERVAL_SECONDS = 60
_READONLY_CI_ACTIONS = frozenset(
    {
        "project.list",
        "project.read",
        "deployment.read",
        "job.list",
        "run.list",
        "run.read",
        "metrics.read",
        "alert.read",
        "schedule.read",
        "session.read",
    }
)
SERVICE_TOKEN_PROFILES: dict[str, frozenset[str]] = {
    "readonly_ci": _READONLY_CI_ACTIONS,
    # release_publisher 允许 CI 登记制品与部署并查看预检，严格排除 deployment.activate（须由运维者人工激活）
    "release_publisher": _READONLY_CI_ACTIONS
    | frozenset({"artifact.list", "release.create", "deployment.create"}),
}
SERVICE_TOKEN_PROFILE_META = (
    {
        "profile": "readonly_ci",
        "label": "只读观测（readonly_ci）",
        "description": "仅允许只读查询当前项目环境的版本、影响预检、作业、运行摘要、监控与告警，禁止任何写入与日志/产物下载。",
    },
    {
        "profile": "release_publisher",
        "label": "CI 制品发布（release_publisher）",
        "description": "允许登记 CI 制品（release.create）、登记部署（deployment.create）及只读预检，禁止直接激活默认版本（deployment.activate）或操作作业/成员。",
    },
)
SESSION_SECONDS = 8 * 3600


@dataclass(frozen=True)
class Session:
    caller: str
    token_hash: str = field(repr=False)
    token_kind: str = "login"
    token_project_id: str | None = None
    token_environment: str | None = None
    token_profile: str | None = None

    @property
    def is_service_token(self) -> bool:
        return self.token_kind == "service_token"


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

    def record(self, conn, result, *, reason=None, **fields):
        effective_reason = (
            reason
            if reason is not None
            else ("token_permits" if self.actor.is_service_token else "role_permits")
        )
        audit(
            conn,
            self.action,
            self.actor.caller,
            project_id=self.project_id,
            environment=self.environment,
            object_id=self.object_id,
            role=self.role,
            reason=effective_reason,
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


def _active_service_token(key):
    st = service_token.c
    return sa.select(st.id, st.project_id, st.environment, st.profile).where(
        st.token_hash == key,
        st.revoked_at.is_(None),
        st.expires_at > sa.func.utc_timestamp(6),
    )


def authenticate(conn, header, action):
    match = re.fullmatch(r"(?i:Bearer) ([a-zA-Z0-9_-]{43})", header)
    if match:
        key = _digest(match[1])
        uid = conn.scalar(_active(key))
        if uid:
            return Session(uid, key)
        raise Denied(401, action=action)
    st_match = re.fullmatch(r"(?i:Bearer) (stc_[a-zA-Z0-9_-]{43})", header)
    if st_match:
        key = _digest(st_match[1])
        row = conn.execute(_active_service_token(key)).one_or_none()
        if row is not None:
            return Session(
                caller=row.id,
                token_hash=key,
                token_kind="service_token",
                token_project_id=row.project_id,
                token_environment=row.environment,
                token_profile=row.profile,
            )
    raise Denied(401, action=action)


def touch_service_token(db, token_hash: str) -> None:
    """独立短事务按分钟节流刷新服务令牌 last_used_at，避免在业务事务内触发 S->X 锁升级死锁。"""
    st = service_token.c
    cutoff = sa.func.timestampadd(
        sa.text("SECOND"), -SERVICE_TOKEN_TOUCH_INTERVAL_SECONDS, sa.func.utc_timestamp(6)
    )
    try:
        with db.begin() as conn:
            conn.execute(
                service_token.update()
                .where(
                    st.token_hash == token_hash,
                    st.revoked_at.is_(None),
                    sa.or_(st.last_used_at.is_(None), st.last_used_at < cutoff),
                )
                .values(last_used_at=sa.func.utc_timestamp(6))
            )
    except sa.exc.SQLAlchemyError:
        # 最近使用时间属于非关键观测字段，不应因短暂锁争用阻断有效 CI 请求。
        return


def logout(conn, session):
    if session.is_service_token:
        raise Denied(
            403,
            reason="token_profile_forbidden",
            action="logout",
            account_id=session.caller,
            project_id=session.token_project_id,
            environment=session.token_environment,
            role=SERVICE_TOKEN_ROLE,
        )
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
    if actor.is_service_token:
        row = conn.execute(
            _active_service_token(actor.token_hash).with_for_update(read=True)
        ).one_or_none()
        if row is None or row.id != actor.caller:
            raise Denied(
                401,
                reason="token_revoked_or_expired",
                action="project.list",
                account_id=actor.caller,
            )
        if "project.list" not in SERVICE_TOKEN_PROFILES.get(row.profile, frozenset()):
            raise Denied(
                403,
                reason="token_profile_forbidden",
                action="project.list",
                account_id=actor.caller,
                project_id=row.project_id,
                environment=row.environment,
                role=SERVICE_TOKEN_ROLE,
            )
        audit(
            conn,
            "project.list",
            actor.caller,
            role=SERVICE_TOKEN_ROLE,
            project_id=row.project_id,
            environment=row.environment,
            reason="token_permits",
            result="read",
        )
        return [{"project_id": row.project_id, "environments": [row.environment]}]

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
    if actor.is_service_token:
        row = conn.execute(
            _active_service_token(actor.token_hash).with_for_update(read=True)
        ).one_or_none()
        if row is None or row.id != actor.caller:
            raise Denied(401, reason="token_revoked_or_expired", **event)
        if row.project_id != project_id or row.environment != environment:
            raise Denied(404, reason="outside_scope", role=SERVICE_TOKEN_ROLE, **event)
        if action not in SERVICE_TOKEN_PROFILES.get(row.profile, frozenset()):
            raise Denied(403, reason="token_profile_forbidden", role=SERVICE_TOKEN_ROLE, **event)
        return Grant(actor, action, project_id, environment, object_id, SERVICE_TOKEN_ROLE)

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


def _naive_utc(value):
    if isinstance(value, str):
        from datetime import datetime as _dt

        return _dt.fromisoformat(value.replace("Z", "")).replace(tzinfo=None)
    return value.replace(tzinfo=None) if getattr(value, "tzinfo", None) is not None else value


def _token_status(row, now_db) -> str:
    if row.revoked_at is not None:
        return "revoked"
    if _naive_utc(row.expires_at) <= now_db:
        return "expired"
    return "active"


def list_service_tokens(conn, actor: Session, project_id: str, environment: str) -> dict:
    """列出指定项目/环境的 CI 服务令牌元数据（仅 admin 可访问，绝不返回哈希或明文）。"""
    environment = known_environment(conn, project_id, environment)
    grant = authorize(conn, actor, "token.list", project_id, environment, project_id)
    st = service_token.c
    now_db = _naive_utc(conn.scalar(sa.select(sa.func.utc_timestamp(6))))
    is_active_expr = sa.and_(st.revoked_at.is_(None), st.expires_at > sa.func.utc_timestamp(6))
    # 精确统计全表活跃令牌数（与签发配额口径一致），并在 SQL 层将活跃令牌优先置顶，避免 >100 条历史截断活跃凭据
    active_count = int(
        conn.scalar(
            sa.select(sa.func.count())
            .select_from(service_token)
            .where(st.project_id == project_id, st.environment == environment, is_active_expr)
        )
        or 0
    )
    rows = conn.execute(
        sa.select(
            st.id,
            st.name,
            st.profile,
            st.token_prefix,
            st.created_by,
            st.expires_at,
            st.revoked_at,
            st.revoked_by,
            st.last_used_at,
            st.created_at,
        )
        .where(st.project_id == project_id, st.environment == environment)
        .order_by(sa.case((is_active_expr, 0), else_=1), st.created_at.desc(), st.id.desc())
        .limit(100)
    ).all()
    account_ids = {
        aid for row in rows for aid in (row.created_by, row.revoked_by) if aid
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
    items = [
        {
            "token_id": row.id,
            "name": row.name,
            "profile": row.profile,
            "token_prefix": row.token_prefix,
            "status": _token_status(row, now_db),
            "created_by": row.created_by,
            "created_by_username": usernames.get(row.created_by) if row.created_by else None,
            "created_at": _utc_text(row.created_at),
            "expires_at": _utc_text(row.expires_at),
            "last_used_at": _utc_text(row.last_used_at),
            "revoked_at": _utc_text(row.revoked_at),
            "revoked_by": row.revoked_by,
            "revoked_by_username": usernames.get(row.revoked_by) if row.revoked_by else None,
        }
        for row in rows
    ]
    grant.record(conn, "read")
    return {
        "project_id": project_id,
        "environment": environment,
        "can_manage": True,
        "active_count": active_count,
        "max_active_tokens": SERVICE_TOKEN_MAX_ACTIVE,
        "profiles": list(SERVICE_TOKEN_PROFILE_META),
        "items": items,
    }


def create_service_token(
    conn,
    actor: Session,
    project_id: str,
    environment: str,
    *,
    name: str,
    profile: str,
    expires_in_days: int,
) -> dict:
    """创建单作用域 CI 服务令牌（仅 admin，仅在 201 响应中明文展示一次，数据库仅存 SHA-256 哈希）。"""
    environment = known_environment(conn, project_id, environment)
    conn.scalar(sa.select(project.c.id).where(project.c.id == project_id).with_for_update())
    grant = authorize(conn, actor, "token.create", project_id, environment, project_id)

    clean_name = name.strip() if isinstance(name, str) else ""
    if (
        not clean_name
        or len(clean_name) > 64
        or not clean_name.isprintable()
        or "\r" in clean_name
        or "\n" in clean_name
        or clean_name.startswith("stc_")
        or not TOKEN_NAME_RE.fullmatch(clean_name)
        or profile not in SERVICE_TOKEN_PROFILES
        or type(expires_in_days) is not int
        or not 1 <= expires_in_days <= SERVICE_TOKEN_MAX_DAYS
    ):
        raise Denied(
            400,
            reason="invalid_request",
            action="token.create",
            account_id=actor.caller,
            project_id=project_id,
            environment=environment,
            object_id=project_id,
            role=grant.role,
        )

    st = service_token.c
    active_count = int(
        conn.scalar(
            sa.select(sa.func.count())
            .select_from(service_token)
            .where(
                st.project_id == project_id,
                st.environment == environment,
                st.revoked_at.is_(None),
                st.expires_at > sa.func.utc_timestamp(6),
            )
        )
        or 0
    )
    if active_count >= SERVICE_TOKEN_MAX_ACTIVE:
        raise Denied(
            409,
            reason="token_limit_reached",
            action="token.create",
            account_id=actor.caller,
            project_id=project_id,
            environment=environment,
            object_id=project_id,
            role=grant.role,
        )

    token_id = "tok_" + uuid4().hex
    raw_token = "stc_" + secrets.token_urlsafe(32)
    token_prefix = raw_token[:12]
    token_hash = _digest(raw_token)
    expires_seconds = expires_in_days * 86400

    conn.execute(
        service_token.insert().values(
            id=token_id,
            project_id=project_id,
            environment=environment,
            name=clean_name,
            profile=profile,
            token_prefix=token_prefix,
            token_hash=token_hash,
            created_by=actor.caller,
            expires_at=sa.func.timestampadd(
                sa.text("SECOND"), expires_seconds, sa.func.utc_timestamp(6)
            ),
        )
    )
    saved = conn.execute(
        sa.select(st.created_at, st.expires_at).where(st.id == token_id)
    ).one()
    audit(
        conn,
        "token.create",
        actor.caller,
        role=grant.role,
        project_id=project_id,
        environment=environment,
        object_id=token_id,
        reason="role_permits",
        result="created",
    )
    return {
        "token_id": token_id,
        "project_id": project_id,
        "environment": environment,
        "name": clean_name,
        "profile": profile,
        "token_prefix": token_prefix,
        "token": raw_token,
        "created_at": _utc_text(saved.created_at),
        "expires_at": _utc_text(saved.expires_at),
    }


def revoke_service_token(
    conn, actor: Session, project_id: str, environment: str, token_id: str
) -> None:
    """吊销指定项目/环境的服务令牌（仅 admin，立即生效且幂等）。"""
    environment = known_environment(conn, project_id, environment)
    conn.scalar(sa.select(project.c.id).where(project.c.id == project_id).with_for_update())
    grant = authorize(conn, actor, "token.revoke", project_id, environment, token_id)
    st = service_token.c
    row = conn.execute(
        sa.select(st.id, st.revoked_at)
        .where(
            st.id == token_id,
            st.project_id == project_id,
            st.environment == environment,
        )
        .with_for_update()
    ).one_or_none()
    if row is None:
        raise NotFound
    if row.revoked_at is None:
        conn.execute(
            service_token.update()
            .where(st.id == token_id)
            .values(revoked_at=sa.func.utc_timestamp(6), revoked_by=actor.caller)
        )
        result = "revoked"
    else:
        result = "already_revoked"
    audit(
        conn,
        "token.revoke",
        actor.caller,
        role=grant.role,
        project_id=project_id,
        environment=environment,
        object_id=token_id,
        reason="role_permits",
        result=result,
    )

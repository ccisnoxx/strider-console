"""生产治理中心只读聚合服务（WP42 操作审计日志 + WP43 告警与通知投递中心）。

安全不变量：
1. 严格按 `(project_id, environment)` 作用域隔离，绝不暴露跨项目、跨环境或全局认证审计记录。
2. 操作审计仅授权 `operator` 与 `admin`（`audit.read`）；告警与通知中心授权作用域内成员只读（`alert.read`）。
3. 零外部 I/O、零明文凭据/Cookie 透出，所有告警载荷字段经严格白名单提取。
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Any

import sqlalchemy as sa

from strider_console.models import (
    account,
    alert_notification,
    alert_state,
    audit_log,
    deployment,
    job,
    member,
    service_token,
)
from strider_console.services import access, alerts as alerts_svc, history
from strider_console.services.history import utc_text

_ACTION_RE = re.compile(r"[a-zA-Z0-9_.-]{1,32}")
_REASON_RE = re.compile(r"[a-z0-9_]{1,64}")
_SERVICE_TOKEN_ID_RE = re.compile(r"tok_[0-9a-f]{32}")
_ACCOUNT_OBJECT_ACTIONS = frozenset({"member.grant", "member.revoke", "member.bootstrap"})
_MAX_BIGINT_SIGNED = (2**63) - 1
_NOISY_READ_ACTIONS = frozenset(
    access.READ
    | {
        "audit.read",
        "member.audit.read",
        "member.account.search",
        "artifact.list",
        "node.list",
        "project.list",
        "token.list",
    }
)


class InvalidGovernanceQuery(ValueError):
    pass


def _parse_limit(raw: str | None, *, default: int = 50, maximum: int = 100) -> int:
    if raw is None or raw == "":
        return default
    if not re.fullmatch(r"[1-9][0-9]{0,2}", raw):
        raise InvalidGovernanceQuery("invalid_limit")
    value = int(raw)
    if not 1 <= value <= maximum:
        raise InvalidGovernanceQuery("invalid_limit")
    return value


def _parse_cursor(raw: str | None) -> int | None:
    if raw is None or raw == "":
        return None
    if not re.fullmatch(r"[1-9][0-9]{0,18}", raw):
        raise InvalidGovernanceQuery("invalid_cursor")
    value = int(raw)
    if value > _MAX_BIGINT_SIGNED:
        raise InvalidGovernanceQuery("invalid_cursor")
    return value


def _parse_bool(raw: str | None, *, default: bool = False) -> bool:
    if raw is None or raw == "":
        return default
    if raw == "true":
        return True
    if raw == "false":
        return False
    raise InvalidGovernanceQuery("invalid_request")


def list_project_audits(
    conn,
    actor: access.Session,
    project_id: str,
    environment: str,
    args: dict[str, str],
) -> dict[str, Any]:
    """按项目/环境分页查询操作审计日志（仅 operator/admin 可读）。"""
    allowed = {
        "environment",
        "action",
        "decision",
        "actor",
        "object_id",
        "since",
        "until",
        "cursor",
        "limit",
        "include_reads",
    }
    if args.keys() - allowed:
        raise InvalidGovernanceQuery("invalid_request")

    action_filter = args.get("action") or None
    if action_filter is not None and not _ACTION_RE.fullmatch(action_filter):
        raise InvalidGovernanceQuery("invalid_request")

    decision_filter = args.get("decision") or None
    if decision_filter is not None and decision_filter not in ("ALLOW", "DENY"):
        raise InvalidGovernanceQuery("invalid_request")

    actor_filter = args.get("actor") or None
    if actor_filter is not None and not access.VALID_NAME.fullmatch(actor_filter):
        raise InvalidGovernanceQuery("invalid_request")

    object_filter = args.get("object_id") or None
    if object_filter is not None and not access.VALID_NAME.fullmatch(object_filter):
        raise InvalidGovernanceQuery("invalid_request")

    since_dt = None
    until_dt = None
    try:
        if args.get("since"):
            since_dt = history._time(args["since"])
        if args.get("until"):
            until_dt = history._time(args["until"])
    except history.InvalidQuery as exc:
        raise InvalidGovernanceQuery("invalid_time") from exc
    if since_dt is not None and until_dt is not None and since_dt > until_dt:
        raise InvalidGovernanceQuery("invalid_time")

    cursor = _parse_cursor(args.get("cursor"))
    limit = _parse_limit(args.get("limit"), default=50, maximum=100)
    include_reads = _parse_bool(args.get("include_reads"), default=False)

    environment = access.known_environment(conn, project_id, environment)
    grant = access.authorize(conn, actor, "audit.read", project_id, environment, project_id)

    al = audit_log.c
    conds = [
        al.project_id == project_id,
        al.environment == environment,
    ]
    if action_filter is not None:
        conds.append(al.action == action_filter)
    elif not include_reads:
        # 仅抑制成功（ALLOW）的只读轮询噪声；对高敏只读接口的 DENY 越权探测必须始终可见
        conds.append(sa.or_(al.decision != "ALLOW", al.action.not_in(_NOISY_READ_ACTIONS)))
    if decision_filter is not None:
        conds.append(al.decision == decision_filter)
    if object_filter is not None:
        conds.append(al.object_id == object_filter)
    if since_dt is not None:
        conds.append(al.created_at >= since_dt)
    if until_dt is not None:
        conds.append(al.created_at <= until_dt)
    if cursor is not None:
        conds.append(al.id < cursor)

    # 若指定操作人用户名或精确格式服务令牌 ID（tok_<32hex>），解析为对应主体；避免误拦 tok_ 前缀合法人类用户名
    if actor_filter is not None:
        matched_uid = conn.scalar(
            sa.select(account.c.id).where(account.c.username == actor_filter)
        )
        if _SERVICE_TOKEN_ID_RE.fullmatch(actor_filter):
            if matched_uid is not None:
                conds.append(al.account_id.in_((actor_filter, matched_uid)))
            else:
                conds.append(al.account_id == actor_filter)
        else:
            if matched_uid is None:
                grant.record(conn, "read")
                return {
                    "project_id": project_id,
                    "environment": environment,
                    "role": grant.role,
                    "include_reads": include_reads,
                    "items": [],
                    "has_more": False,
                    "next_cursor": None,
                }
            conds.append(al.account_id == matched_uid)

    rows = conn.execute(
        sa.select(
            al.id,
            al.action,
            al.account_id,
            al.object_id,
            al.role,
            al.previous_role,
            al.new_role,
            al.decision,
            al.reason,
            al.result,
            al.trigger_id,
            al.created_at,
        )
        .where(*conds)
        .order_by(al.id.desc())
        .limit(limit + 1)
    ).all()

    has_more = len(rows) > limit
    page_rows = rows[:limit]
    can_search_accounts = access.permits(grant.role, environment, "member.account.search")

    # 仅对成员类动作解析 object_username；且非 admin 查看被拒绝的成员动作时，只解析当前作用域真实成员，防跨项目用户名反查预言机
    actor_ids = {row.account_id for row in page_rows if row.account_id}
    allow_member_obj_ids = {
        row.object_id
        for row in page_rows
        if row.action in _ACCOUNT_OBJECT_ACTIONS
        and row.object_id
        and (row.decision == "ALLOW" or can_search_accounts)
    }
    denied_member_obj_ids = {
        row.object_id
        for row in page_rows
        if row.action in _ACCOUNT_OBJECT_ACTIONS
        and row.object_id
        and row.decision != "ALLOW"
        and not can_search_accounts
    }
    scoped_denied_obj_ids: set[str] = set()
    if denied_member_obj_ids:
        scoped_denied_obj_ids = set(
            conn.scalars(
                sa.select(member.c.account_id).where(
                    member.c.project_id == project_id,
                    member.c.environment == environment,
                    member.c.account_id.in_(denied_member_obj_ids),
                )
            ).all()
        )
    allowed_obj_lookup_ids = allow_member_obj_ids | scoped_denied_obj_ids
    token_actor_ids = {aid for aid in actor_ids if _SERVICE_TOKEN_ID_RE.fullmatch(aid)}
    account_ids = (actor_ids - token_actor_ids) | allowed_obj_lookup_ids
    usernames: dict[str, str] = {}
    if account_ids:
        usernames = dict(
            conn.execute(
                sa.select(account.c.id, account.c.username).where(account.c.id.in_(account_ids))
            )
            .tuples()
            .all()
        )
    if token_actor_ids:
        # 严格限定只反查当前项目/环境作用域内的服务令牌名称，防止跨项目令牌名称泄露
        st = service_token.c
        for tid, tname, tprefix in conn.execute(
            sa.select(st.id, st.name, st.token_prefix).where(
                st.project_id == project_id,
                st.environment == environment,
                st.id.in_(token_actor_ids),
            )
        ).all():
            usernames[tid] = f"[令牌] {tname} ({tprefix}…)"

    grant.record(conn, "read")
    items = [
        {
            "id": int(row.id),
            "action": row.action,
            "actor_id": row.account_id,
            "actor_username": usernames.get(row.account_id) if row.account_id else None,
            "object_id": row.object_id,
            "object_username": (
                usernames.get(row.object_id)
                if row.action in _ACCOUNT_OBJECT_ACTIONS and row.object_id in allowed_obj_lookup_ids
                else None
            ),
            "role": row.role,
            "previous_role": row.previous_role,
            "new_role": row.new_role,
            "decision": row.decision,
            "reason": row.reason,
            "result": row.result,
            "trigger_id": row.trigger_id,
            "created_at": utc_text(row.created_at),
        }
        for row in page_rows
    ]
    return {
        "project_id": project_id,
        "environment": environment,
        "role": grant.role,
        "include_reads": include_reads,
        "items": items,
        "has_more": has_more,
        "next_cursor": items[-1]["id"] if has_more and items else None,
    }


def list_project_alerts(
    conn,
    actor: access.Session,
    project_id: str,
    environment: str,
    args: dict[str, str],
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """聚合当前项目/环境的活跃与已恢复告警状态及最近通知投递历史（只读、零外部 I/O）。"""
    allowed = {"environment", "state", "job_id", "reason", "limit"}
    if args.keys() - allowed:
        raise InvalidGovernanceQuery("invalid_request")

    state_filter = args.get("state") or "all"
    if state_filter not in ("all", "active", "resolved"):
        raise InvalidGovernanceQuery("invalid_request")

    job_filter = args.get("job_id") or None
    if job_filter is not None and not access.VALID_NAME.fullmatch(job_filter):
        raise InvalidGovernanceQuery("invalid_request")

    reason_filter = args.get("reason") or None
    if reason_filter is not None and not _REASON_RE.fullmatch(reason_filter):
        raise InvalidGovernanceQuery("invalid_request")

    limit = _parse_limit(args.get("limit"), default=50, maximum=100)

    environment = access.known_environment(conn, project_id, environment)
    grant = access.authorize(conn, actor, "alert.read", project_id, environment, project_id)
    now_dt = (
        datetime.now(UTC).replace(tzinfo=None)
        if now is None
        else (now.astimezone(UTC).replace(tzinfo=None) if now.tzinfo is not None else now)
    )

    j, d = job.c, deployment.c
    scoped_job_rows = conn.execute(
        sa.select(j.id, j.entry, j.display_name, j.deployment_id)
        .select_from(job.join(deployment, j.deployment_id == d.id))
        .where(j.project_id == project_id, d.environment == environment)
    ).all()
    scoped_jobs = {
        row.id: {
            "job_id": row.id,
            "entry": row.entry,
            "display_name": row.display_name,
            "deployment_id": row.deployment_id,
        }
        for row in scoped_job_rows
    }
    all_job_ids = list(scoped_jobs.keys())

    all_alert_items: list[dict[str, Any]] = []
    if all_job_ids:
        ast = alert_state.c
        for arow in conn.execute(
            sa.select(ast.job_id, ast.conditions).where(
                ast.job_id.in_(all_job_ids),
                ast.environment == environment,
            )
        ).all():
            conds = arow.conditions if isinstance(arow.conditions, dict) else {}
            jmeta = scoped_jobs[arow.job_id]
            for reason, entry in conds.items():
                if not isinstance(entry, dict):
                    continue
                payload = entry.get("payload") if isinstance(entry.get("payload"), dict) else {}
                payload_proj = payload.get("project_id")
                if payload_proj is not None and payload_proj != project_id:
                    continue
                is_active = entry.get("active") is True
                severity = alerts_svc._ALERT_SEVERITY.get(reason, "warning")
                stage = str(payload.get("stage") or alerts_svc._ALERT_STAGE.get(reason, "execution_runtime"))
                all_alert_items.append(
                    {
                        "job_id": arow.job_id,
                        "entry": jmeta["entry"],
                        "job_display_name": jmeta["display_name"] or jmeta["entry"],
                        "reason": reason,
                        "active": is_active,
                        "severity": severity,
                        "stage": stage,
                        "stage_label": alerts_svc._ALERT_STAGE_ZH.get(stage, stage),
                        "starts_at": entry.get("starts_at") or payload.get("starts_at"),
                        "resolved_at": entry.get("resolved_at") or payload.get("resolved_at"),
                        "crawl_run_id": payload.get("crawl_run_id"),
                        "confirmed_facts": payload.get("confirmed_facts"),
                        "next_step": alerts_svc._ALERT_NEXT_STEPS.get(
                            reason, "在运行详情中核对退出证明与交付证据。"
                        ),
                    }
                )

    # 同严重度内按 starts_at 降序排列，再按活跃优先、严重优先稳定排序
    all_alert_items.sort(key=lambda x: x["starts_at"] or "", reverse=True)
    all_alert_items.sort(key=lambda x: (0 if x["active"] else 1, 0 if x["severity"] == "critical" else 1))

    active_count = sum(1 for item in all_alert_items if item["active"])
    critical_active_count = sum(
        1 for item in all_alert_items if item["active"] and item["severity"] == "critical"
    )

    filtered_alerts = [
        item
        for item in all_alert_items
        if (state_filter == "all" or (state_filter == "active") == item["active"])
        and (job_filter is None or item["job_id"] == job_filter)
        and (reason_filter is None or item["reason"] == reason_filter)
    ]

    # DB 侧精确统计通知投递积压与 24 小时已投递量，无 Python 截断偏差
    pending_notif = 0
    retrying_notif = 0
    sent_24h = 0
    notifications: list[dict[str, Any]] = []
    if all_job_ids:
        an = alert_notification.c
        cutoff_24h = now_dt - timedelta(hours=24)
        stat_row = conn.execute(
            sa.select(
                sa.func.sum(
                    sa.case((sa.and_(an.sent_at.is_(None), an.attempts == 0), 1), else_=0)
                ).label("pending_cnt"),
                sa.func.sum(
                    sa.case((sa.and_(an.sent_at.is_(None), an.attempts > 0), 1), else_=0)
                ).label("retrying_cnt"),
                sa.func.sum(
                    sa.case((sa.and_(an.sent_at.is_not(None), an.sent_at >= cutoff_24h), 1), else_=0)
                ).label("sent_24h_cnt"),
            ).where(
                an.job_id.in_(all_job_ids),
                an.environment == environment,
            )
        ).one()
        pending_notif = int(stat_row.pending_cnt or 0)
        retrying_notif = int(stat_row.retrying_cnt or 0)
        sent_24h = int(stat_row.sent_24h_cnt or 0)

        notif_conds = [an.environment == environment]
        if job_filter is not None:
            if job_filter not in scoped_jobs:
                notif_rows = []
            else:
                notif_conds.append(an.job_id == job_filter)
                if reason_filter is not None:
                    notif_conds.append(an.reason == reason_filter)
                notif_rows = conn.execute(
                    sa.select(
                        an.id,
                        an.job_id,
                        an.reason,
                        an.payload,
                        an.attempts,
                        an.retry_at,
                        an.sent_at,
                    )
                    .where(*notif_conds)
                    .order_by(an.id.desc())
                    .limit(limit)
                ).all()
        else:
            notif_conds.append(an.job_id.in_(all_job_ids))
            if reason_filter is not None:
                notif_conds.append(an.reason == reason_filter)
            notif_rows = conn.execute(
                sa.select(
                    an.id,
                    an.job_id,
                    an.reason,
                    an.payload,
                    an.attempts,
                    an.retry_at,
                    an.sent_at,
                )
                .where(*notif_conds)
                .order_by(an.id.desc())
                .limit(limit)
            ).all()

        for nrow in notif_rows:
            payload = nrow.payload if isinstance(nrow.payload, dict) else {}
            payload_proj = payload.get("project_id")
            if payload_proj is not None and payload_proj != project_id:
                continue
            jmeta = scoped_jobs.get(nrow.job_id, {})
            delivery_state = (
                "sent"
                if nrow.sent_at is not None
                else ("retrying" if int(nrow.attempts or 0) > 0 else "pending")
            )
            stage = str(payload.get("stage") or alerts_svc._ALERT_STAGE.get(nrow.reason, "execution_runtime"))
            notifications.append(
                {
                    "id": int(nrow.id),
                    "job_id": nrow.job_id,
                    "job_display_name": jmeta.get("display_name") or jmeta.get("entry") or nrow.job_id,
                    "reason": nrow.reason,
                    "severity": alerts_svc._ALERT_SEVERITY.get(nrow.reason, "warning"),
                    "stage": stage,
                    "stage_label": alerts_svc._ALERT_STAGE_ZH.get(stage, stage),
                    "transition": payload.get("transition") or "firing",
                    "delivery_state": delivery_state,
                    "attempts": int(nrow.attempts or 0),
                    "retry_at": utc_text(nrow.retry_at),
                    "sent_at": utc_text(nrow.sent_at),
                    "checked_at": payload.get("checked_at"),
                    "crawl_run_id": payload.get("crawl_run_id"),
                    "confirmed_facts": payload.get("confirmed_facts"),
                }
            )

    grant.record(conn, "read")
    return {
        "project_id": project_id,
        "environment": environment,
        "role": grant.role,
        "can_read_audits": access.permits(grant.role, environment, "audit.read"),
        "summary": {
            "active_alerts_count": active_count,
            "critical_active_count": critical_active_count,
            "pending_notifications_count": pending_notif,
            "retrying_notifications_count": retrying_notif,
            "sent_notifications_24h": sent_24h,
        },
        "alerts": filtered_alerts,
        "notifications": notifications,
    }

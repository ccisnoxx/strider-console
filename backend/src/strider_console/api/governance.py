"""生产治理中心 API（WP42 操作审计日志 + WP43 告警与通知投递中心）。

端点名严格 <= 32 字符以匹配 MySQL `audit_log.action VARCHAR(32)`：
- `access.gov.audits`（17 字符）
- `access.gov.alerts`（17 字符）
"""

from __future__ import annotations

from flask import Blueprint, g, request

from strider_console.api.access import engine
from strider_console.services import access, governance
from strider_console.services.governance import InvalidGovernanceQuery

api = Blueprint("gov", __name__)


@api.get("/projects/<project_id>/audits", endpoint="audits")
def list_audits(project_id):
    args = request.args
    env = args.get("environment", "")
    if (
        "environment" not in args
        or any(len(args.getlist(k)) != 1 for k in args)
        or not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(env)
    ):
        return {"error": "invalid_request"}, 400
    try:
        with engine().begin() as conn:
            data = governance.list_project_audits(conn, g.operator, project_id, env, args.to_dict())
    except InvalidGovernanceQuery as exc:
        return {"error": str(exc)}, 400
    return data, 200, {"Cache-Control": "private, no-store"}


@api.get("/projects/<project_id>/alerts", endpoint="alerts")
def list_alerts(project_id):
    args = request.args
    env = args.get("environment", "")
    if (
        "environment" not in args
        or any(len(args.getlist(k)) != 1 for k in args)
        or not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(env)
    ):
        return {"error": "invalid_request"}, 400
    try:
        with engine().begin() as conn:
            data = governance.list_project_alerts(conn, g.operator, project_id, env, args.to_dict())
    except InvalidGovernanceQuery as exc:
        return {"error": str(exc)}, 400
    return data, 200, {"Cache-Control": "private, no-store"}

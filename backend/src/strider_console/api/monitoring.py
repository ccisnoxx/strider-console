"""业务监控与异常下钻只读 HTTP 接口（端点名严格控制在 32 字符以内以匹配 audit_log.action 约束）。"""

import re

from flask import Blueprint, g, request

from strider_console.api.access import engine
from strider_console.services import access, monitoring, sessions
from strider_console.services.monitoring import InvalidMonitoringQuery

api = Blueprint("monitoring", __name__)
_SAFE_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}")


@api.get("/projects/<project_id>/monitoring/overview")
def overview(project_id):
    args = request.args
    env = args.get("environment", "")
    job_id = args.get("job_id")
    raw_inc = args.get("include_dry_run", "0")
    if (
        args.keys() - {"environment", "job_id", "window", "include_dry_run"}
        or any(len(args.getlist(k)) != 1 for k in args)
        or raw_inc not in ("0", "1")
        or not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(env)
        or (job_id is not None and not access.VALID_NAME.fullmatch(job_id))
    ):
        return {"error": "invalid_request"}, 400
    try:
        with engine().begin() as conn:
            data = monitoring.overview(
                conn,
                g.operator,
                project_id,
                env,
                job_id=job_id,
                window=args.get("window"),
                include_dry_run=(raw_inc == "1"),
            )
    except InvalidMonitoringQuery as exc:
        return {"error": str(exc)}, 400
    return data, 200, {"Cache-Control": "private, no-store"}


@api.get("/projects/<project_id>/monitoring/fields")
def fields(project_id):
    args = request.args
    env = args.get("environment", "")
    target_name = args.get("target", "")
    field_name = args.get("field", "")
    job_id = args.get("job_id")
    if (
        args.keys() - {"environment", "job_id", "target", "field", "stage", "window"}
        or any(len(args.getlist(k)) != 1 for k in args)
        or not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(env)
        or not _SAFE_TOKEN_RE.fullmatch(target_name)
        or not _SAFE_TOKEN_RE.fullmatch(field_name)
        or (job_id is not None and not access.VALID_NAME.fullmatch(job_id))
    ):
        return {"error": "invalid_request"}, 400
    try:
        with engine().begin() as conn:
            data = monitoring.field_trend(
                conn,
                g.operator,
                project_id,
                env,
                target_name=target_name,
                field_name=field_name,
                job_id=job_id,
                stage=args.get("stage") or None,
                window=args.get("window"),
            )
    except InvalidMonitoringQuery as exc:
        return {"error": str(exc)}, 400
    return data, 200, {"Cache-Control": "private, no-store"}


@api.get("/runs/<run_id>/quality")
def quality(run_id):
    if request.args or not access.VALID_NAME.fullmatch(run_id):
        return {"error": "invalid_request"}, 400
    with engine().begin() as conn:
        data = monitoring.run_quality(conn, g.operator, run_id)
    return data, 200, {"Cache-Control": "private, no-store"}


@api.get("/projects/<project_id>/sessions", endpoint="sessions")
def list_project_sessions(project_id):
    args = request.args
    env = args.get("environment", "")
    if (
        args.keys() != {"environment"}
        or any(len(args.getlist(k)) != 1 for k in args)
        or not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(env)
    ):
        return {"error": "invalid_request"}, 400
    with engine().begin() as conn:
        data = sessions.list_sessions(conn, g.operator, project_id, env)
    return data, 200, {"Cache-Control": "private, no-store"}

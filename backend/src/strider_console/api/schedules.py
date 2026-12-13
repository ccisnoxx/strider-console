"""计划 API 不接受客户端传入当前时间、触发 ID 或执行路由。"""

from flask import Blueprint, g, request

from strider_console.api.access import body_object, engine
from strider_console.services import access, jobs, schedules

api = Blueprint("schedules", __name__)


@api.get("/projects/<project_id>/jobs")
def index(project_id):
    args = request.args
    if (
        set(args) - {"environment", "job_id"}
        or any(len(args.getlist(k)) != 1 for k in args)
        or not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(args.get("environment", ""))
        or ("job_id" in args and not access.VALID_NAME.fullmatch(args["job_id"]))
    ):
        return {"error": "invalid_query"}, 400
    with engine().begin() as conn:
        return jobs.page(conn, g.operator, project_id, args["environment"], args.get("job_id"))


@api.post("/jobs")
def create():
    body = body_object()
    if body is None:
        return {"error": "invalid_request"}, 400
    with engine().execution_options(isolation_level="READ COMMITTED").begin() as conn:
        return schedules.create_job(conn, g.operator, body)


def _manage(action, job_id):
    body = {} if action == "schedule.read" else body_object()
    if body is None:
        return {"error": "invalid_request"}, 400
    with engine().begin() as conn:
        return schedules.manage(conn, g.operator, action, job_id, body)


@api.post("/jobs/<job_id>/schedule/preview")
def preview(job_id):
    return _manage("schedule.preview", job_id)


@api.get("/jobs/<job_id>/schedule")
def read(job_id):
    return _manage("schedule.read", job_id)


@api.put("/jobs/<job_id>/schedule")
def save(job_id):
    return _manage("schedule.write", job_id)

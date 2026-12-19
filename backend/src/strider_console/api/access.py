"""Console HTTP 认证边界。业务写入的授权与审计在各自事务中完成。"""

import json
import re

import click
import sqlalchemy as sa
from flask import Blueprint, current_app, g, request
from flask.cli import with_appcontext

from strider_console.services import access

api = Blueprint("access", __name__, url_prefix="/api/v1")


def engine():
    return current_app.extensions["console_engine"]


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("重复字段")
    return fields


def body_object():
    if not request.is_json:
        return None
    try:
        body = json.loads(request.get_data(), object_pairs_hook=_unique_fields)
    except (ValueError, RecursionError):
        return None
    return body if isinstance(body, dict) else None


@api.before_request
def authenticate():
    if request.endpoint == "access.login":
        return
    with engine().connect() as conn:
        g.operator = access.authenticate(
            conn, request.headers.get("Authorization", ""), request.endpoint
        )
    if g.operator.is_service_token:
        access.touch_service_token(engine(), g.operator.token_hash)


@api.after_request
def private(response):
    response.headers["Cache-Control"] = "private, no-store"
    return response


@api.errorhandler(access.NotFound)
def not_found(exc):
    actor = g.get("operator")
    if actor is not None:
        return denied(access.Denied(404, action=request.endpoint, account_id=actor.caller))
    return {"error": "not_found"}, 404


def record_denial(db, exc):
    with db.begin() as conn:
        return access.audit(
            conn, decision="DENY", reason=exc.reason, result="rejected", **exc.event
        )


@api.errorhandler(access.Denied)
def denied(exc):
    try:
        audit_id = record_denial(engine(), exc)
    except sa.exc.SQLAlchemyError as error:
        return storage_error(error)
    if exc.status in (400, 409):
        return {"error": exc.reason}, exc.status, {"X-Audit-ID": str(audit_id)}
    return (
        {"error": {401: "unauthorized", 403: "forbidden", 404: "not_found"}[exc.status]},
        exc.status,
        {"X-Audit-ID": str(audit_id)},
    )


@api.errorhandler(sa.exc.SQLAlchemyError)
def storage_error(exc):
    current_app.logger.error("平台事务失败：%s", type(exc).__name__)
    return {"error": "storage_error"}, 500


@api.post("/auth/login")
def login():
    body = body_object()
    if (
        not body
        or body.keys() != {"username", "password"}
        or not isinstance(body["username"], str)
        or not access.VALID_NAME.fullmatch(body["username"])
        or not isinstance(body["password"], str)
        or not 1 <= len(body["password"]) <= 256
        or not body["password"].isprintable()
    ):
        return {"error": "invalid_request"}, 400
    with engine().begin() as conn:
        return access.login(conn, body["username"], body["password"])


@api.post("/auth/logout")
def logout():
    with engine().begin() as conn:
        access.logout(conn, g.operator)
    return "", 204


@api.get("/projects/<project_id>/environments/<environment>/members")
def list_members(project_id, environment):
    if (
        request.args
        or not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(environment)
    ):
        return {"error": "invalid_request"}, 400
    with engine().begin() as conn:
        return access.list_members(conn, g.operator, project_id, environment)


@api.get("/projects/<project_id>/environments/<environment>/accounts")
def search_accounts(project_id, environment):
    args = request.args
    if (
        not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(environment)
        or args.keys() - {"q", "limit"}
        or any(len(args.getlist(k)) != 1 for k in args)
        or "q" not in args
        or not re.fullmatch(r"[1-9][0-9]{0,1}", args.get("limit", "20"))
        or int(args.get("limit", "20")) > 20
    ):
        return {"error": "invalid_request"}, 400
    with engine().begin() as conn:
        return access.search_accounts(
            conn,
            g.operator,
            project_id,
            environment,
            args["q"],
            limit=int(args.get("limit", "20")),
        )


@api.get("/projects/<project_id>/environments/<environment>/member-audits")
def list_member_audits(project_id, environment):
    args = request.args
    if (
        not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(environment)
        or args.keys() - {"cursor", "limit"}
        or any(len(args.getlist(k)) != 1 for k in args)
        or (
            "cursor" in args
            and (
                not re.fullmatch(r"[1-9][0-9]{0,18}", args["cursor"])
                or int(args["cursor"]) > (2**63 - 1)
            )
        )
        or not re.fullmatch(r"[1-9][0-9]{0,2}", args.get("limit", "50"))
        or int(args.get("limit", "50")) > 100
    ):
        return {"error": "invalid_request"}, 400
    cursor = int(args["cursor"]) if "cursor" in args else None
    with engine().begin() as conn:
        return access.list_member_audits(
            conn,
            g.operator,
            project_id,
            environment,
            cursor=cursor,
            limit=int(args.get("limit", "50")),
        )


@api.route(
    "/projects/<project_id>/environments/<environment>/members/<account_id>",
    methods=["PUT", "DELETE"],
)
def membership(project_id, environment, account_id):
    role = None
    if request.method == "PUT":
        body = body_object()
        if not body or body.keys() != {"role"} or body["role"] not in access.ROLES:
            return {"error": "invalid_request"}, 400
        role = body["role"]
    elif request.get_data():
        return {"error": "invalid_request"}, 400
    with engine().begin() as conn:
        access.set_role(conn, g.operator, project_id, environment, account_id, role)
    return "", 204


@api.get(
    "/projects/<project_id>/environments/<environment>/service-tokens",
    endpoint="list_tokens",
)
def list_service_tokens(project_id, environment):
    if (
        request.args
        or not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(environment)
    ):
        return {"error": "invalid_request"}, 400
    with engine().begin() as conn:
        return access.list_service_tokens(conn, g.operator, project_id, environment)


@api.post(
    "/projects/<project_id>/environments/<environment>/service-tokens",
    endpoint="create_token",
)
def create_service_token(project_id, environment):
    body = body_object()
    if (
        request.args
        or not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(environment)
        or not body
        or body.keys() != {"name", "profile", "expires_in_days"}
        or not isinstance(body["name"], str)
        or not isinstance(body["profile"], str)
        or type(body["expires_in_days"]) is not int
    ):
        return {"error": "invalid_request"}, 400
    # 使用 READ COMMITTED 防止并发签发在等待 project FOR UPDATE 后仍读到旧 MVCC 计数快照而突破 20 个上限
    with engine().execution_options(isolation_level="READ COMMITTED").begin() as conn:
        created = access.create_service_token(
            conn,
            g.operator,
            project_id,
            environment,
            name=body["name"],
            profile=body["profile"],
            expires_in_days=body["expires_in_days"],
        )
    return created, 201


@api.delete(
    "/projects/<project_id>/environments/<environment>/service-tokens/<token_id>",
    endpoint="revoke_token",
)
def revoke_service_token(project_id, environment, token_id):
    if (
        request.args
        or request.get_data()
        or not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(environment)
        or not access.VALID_NAME.fullmatch(token_id)
    ):
        return {"error": "invalid_request"}, 400
    with engine().execution_options(isolation_level="READ COMMITTED").begin() as conn:
        access.revoke_service_token(conn, g.operator, project_id, environment, token_id)
    return "", 204


@click.command("create-account")
@click.argument("username")
@click.option("--admin", multiple=True, nargs=2, metavar="PROJECT ENVIRONMENT")
@with_appcontext
def create_account(username, admin):
    """由平台维护者在本地开户。--admin 只用于初始化指定范围的管理员。"""
    password = click.prompt("口令", hide_input=True, confirmation_prompt=True)
    try:
        with engine().begin() as conn:
            uid = access.create_account(conn, username, password, admin)
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc
    except sa.exc.IntegrityError as exc:
        raise click.ClickException("用户名或授权范围重复，或项目尚未登记") from exc
    click.echo(uid)

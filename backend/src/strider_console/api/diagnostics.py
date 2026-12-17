"""Web 只存核对和处置意图。业务对象从原运行的已完成诊断选取，不接受外部路由。"""

from uuid import uuid4

import sqlalchemy as sa
from flask import Blueprint, g, request

from strider_console.api.access import body_object, engine
from strider_console.models import crawl_run
from strider_console.models import diagnostic_operation as operations
from strider_console.services import access
from strider_console.services.snapshots import supports_operation

api = Blueprint("diagnostics", __name__)
op = operations.c


def _scope(conn, run_id):
    run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run_id)).one_or_none()
    if run is None:
        raise access.NotFound
    snapshot = run.snapshot
    grant = access.authorize(
        conn, g.operator, "diagnosis.read", run.project_id, run.environment, run.id
    )
    if snapshot.get("spider_kind") == "PythonScript":
        _deny(grant, "script_diagnostics_unsupported")
    if not supports_operation(snapshot, "diagnostics"):
        _deny(grant, "unsupported_release")
    return grant, snapshot


def _deny(grant, reason, status=409, *, action=None):
    raise access.Denied(
        status,
        action=action or grant.action,
        account_id=grant.actor.caller,
        project_id=grant.project_id,
        environment=grant.environment,
        role=grant.role,
        object_id=grant.object_id,
        reason=reason,
    )


def _find(conn, grant, operation_id):
    row = conn.execute(
        sa.select(operations).where(op.id == operation_id, op.crawl_run_id == grant.object_id)
    ).one_or_none()
    if row is None:
        _deny(grant, "outside_object", 404)
    return row


def _submit(conn, grant, kind, scan=None, ticket=None):
    oid = "diag_" + uuid4().hex
    try:
        with conn.begin_nested():
            conn.execute(
                operations.insert().values(
                    id=oid,
                    crawl_run_id=scan.crawl_run_id if scan else grant.object_id,
                    account_id=grant.actor.caller,
                    session_ref=grant.actor.token_hash,
                    kind=kind,
                    scan_id=scan.id if scan else None,
                    ticket=ticket,
                    send_fence=ticket,
                    state="PENDING",
                )
            )
    except sa.exc.IntegrityError as exc:
        if ticket and exc.orig.args[0] == 1062:
            _deny(grant, "already_submitted")
        raise
    grant.record(conn, "queued")
    return {"id": oid, "state": "PENDING"}, 202


@api.post("/runs/<run_id>/diagnostics")
def scan(run_id):
    body = body_object()
    with engine().begin() as conn:
        grant, snapshot = _scope(conn, run_id)
        if (
            not body
            or body.keys() != {"kind"}
            or not isinstance(body["kind"], str)
            or body["kind"] not in access.COMPENSATE
        ):
            _deny(grant, "invalid_request", 400)
        if body["kind"] != "command" and snapshot.get("spider_kind") == "AirSpider":
            _deny(grant, "memory_only")
        return _submit(conn, grant, body["kind"])


@api.route("/runs/<run_id>/diagnostics/<operation_id>", methods=["GET", "POST"])
def operation(run_id, operation_id):
    with engine().begin() as conn:
        scope, _ = _scope(conn, run_id)
        row = _find(conn, scope, operation_id)
        action = access.COMPENSATE[row.kind]
        if request.method == "GET":
            scope.record(conn, "read")
            return {
                "id": row.id,
                "state": row.state,
                "kind": row.kind,
                "reason": row.reason,
                "report": row.report,
                "can_apply": access.permits(scope.role, scope.environment, action),
            }
        body = body_object()
        if row.scan_id or row.state != "DONE" or not body:
            _deny(scope, "invalid_scan")
        item = next((i for i in row.report["items"] if i["ticket"] == body.get("ticket")), None)
        if not item:
            _deny(scope, "outside_object", 404)
        grant = access.authorize(
            conn, g.operator, action, scope.project_id, scope.environment, item["ticket"]
        )
        if body.keys() != {"ticket", "action"} or body["action"] != action:
            requested = body.get("action")
            _deny(
                grant,
                "action_not_allowed",
                400,
                action=(
                    requested
                    if requested in access.COMPENSATE.values()
                    else "diagnosis.invalid_action"
                ),
            )
        if item["blocked"]:
            _deny(grant, item["blocked"])
        return _submit(conn, grant, row.kind, row, item["ticket"])

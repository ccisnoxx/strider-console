"""只接收来源执行与幂等键。资源检查和创建由可信派发器执行。"""

import re
from uuid import uuid4

import sqlalchemy as sa
from flask import Blueprint, g, request

from strider_console.api.access import body_object, engine
from strider_console.models import crawl_run, execution, run_operation
from strider_console.services import access, diagnostic_summary
from strider_console.services.snapshots import request_digest, supports_operation
from strider_console.services.triggers import authorize_run

api = Blueprint("recovery", __name__)
op = run_operation.c


def _scope(conn, run_id, action, kind):
    row = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run_id)).one_or_none()
    if not row:
        raise access.NotFound
    grant = authorize_run(conn, g.operator, row, action)
    if not supports_operation(row.snapshot, kind):
        raise access.Denied(
            409,
            reason="unsupported_release",
            action=action,
            object_id=run_id,
            account_id=g.operator.caller,
            project_id=row.project_id,
            environment=row.environment,
            role=grant.role,
        )
    return grant


def _view(row):
    return {
        "id": row.id,
        "kind": row.kind,
        "state": row.state,
        "reason": row.reason,
        "result": row.response,
    }


@api.get("/runs/<run_id>/operations/<operation_id>")
def read(run_id, operation_id):
    with engine().begin() as conn:
        run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run_id)).one_or_none()
        if not run:
            raise access.NotFound
        grant = authorize_run(conn, g.operator, run, "run.read")
        row = conn.execute(
            diagnostic_summary.operations.where(op.crawl_run_id == run_id, op.id == operation_id)
        ).one_or_none()
        if row is None:
            raise access.NotFound
        if row.kind in ("recover", "rerun") and not supports_operation(run.snapshot, row.kind):
            raise access.Denied(
                409,
                reason="unsupported_release",
                action="run.read",
                object_id=run_id,
                account_id=g.operator.caller,
                project_id=run.project_id,
                environment=run.environment,
                role=grant.role,
            )
        grant.record(conn, "read")
        return _view(row)


@api.post("/runs/<run_id>/<any(recover,rerun):kind>")
def submit(run_id, kind):
    body = body_object()
    key = request.headers.get("Idempotency-Key", "")
    with engine().begin() as conn:
        grant = _scope(conn, run_id, "run." + kind, kind)
        if (
            not body
            or body.keys() != {"execution_id"}
            or not isinstance(body["execution_id"], str)
            or len(body["execution_id"]) > 64
            or not re.fullmatch(r"[!-~]{1,128}", key)
            or "," in key
        ):
            grant.record(conn, "rejected", reason="invalid_request")
            return {"error": "invalid_request"}, 400
        eid = body["execution_id"]
        if not conn.scalar(
            sa.select(execution.c.id).where(
                execution.c.crawl_run_id == run_id, execution.c.id == eid
            )
        ):
            raise access.NotFound
        request_key = request_digest({"actor": g.operator.caller, "key": key})
        oid = "op_" + uuid4().hex
        try:
            with conn.begin_nested():
                conn.execute(
                    run_operation.insert().values(
                        id=oid,
                        crawl_run_id=run_id,
                        execution_id=eid,
                        kind=kind,
                        request_key=request_key,
                        account_id=g.operator.caller,
                        session_ref=g.operator.token_hash,
                        state="PENDING",
                    )
                )
        except sa.exc.IntegrityError as exc:
            if exc.orig.args[0] != 1062:
                raise
            # 唯一键等待并发事务提交后使用当前读，不重复排入第二个意图。
            row = conn.execute(
                diagnostic_summary.operations
                .where(op.request_key == request_key)
                .with_for_update(read=True)
            ).one()
            if (row.crawl_run_id, row.execution_id, row.kind) != (run_id, eid, kind):
                grant.record(conn, "rejected", reason="idempotency_conflict")
                return {"error": "idempotency_conflict"}, 409
            grant.record(conn, "replayed")
            return _view(row), 202 if row.state == "PENDING" else 200
        grant.record(conn, "queued")
        return {"id": oid, "kind": kind, "state": "PENDING"}, 202

"""人工核对工单查看与受控补证结案提交入口。Web 只校验并入队，由可信派发器重查执行。"""

from uuid import uuid4

import sqlalchemy as sa
from flask import Blueprint, g, request

from strider_console.api.access import body_object, engine
from strider_console.models import crawl_run, execution, run_operation
from strider_console.services import access, diagnostic_summary
from strider_console.services.history import projection
from strider_console.services.manual_review import ticket_view, validate_submission
from strider_console.services.snapshots import request_digest
from strider_console.services.triggers import authorize_run

api = Blueprint("manual_review", __name__)
op = run_operation.c


def _view(row):
    return {
        "id": row.id,
        "kind": row.kind,
        "state": row.state,
        "reason": row.reason,
        "result": row.response,
    }


@api.get("/runs/<run_id>/manual-review")
def ticket(run_id):
    with engine().begin() as conn:
        run = conn.execute(projection().where(crawl_run.c.id == run_id)).one_or_none()
        if run is None:
            raise access.NotFound
        grant = authorize_run(conn, g.operator, run, "run.read")
        view = ticket_view(conn, run)
        grant.record(conn, "read")
        return view


@api.post("/runs/<run_id>/manual-review")
def submit(run_id):
    body = body_object()
    key = request.headers.get("Idempotency-Key", "")
    with engine().begin() as conn:
        row = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run_id)).one_or_none()
        if row is None:
            raise access.NotFound
        grant = authorize_run(conn, g.operator, row, "run.manual_review")
        parsed = validate_submission(body, key)
        if parsed is None:
            grant.record(conn, "rejected", reason="invalid_request")
            return {"error": "invalid_request"}, 400
        eid = parsed["execution_id"]
        if not conn.scalar(
            sa.select(execution.c.id).where(
                execution.c.crawl_run_id == run_id,
                execution.c.id == eid,
            )
        ):
            raise access.NotFound
        request_key = request_digest({"actor": g.operator.caller, "kind": "manual_review", "key": key})
        oid = "op_" + uuid4().hex
        req_payload = {
            "mode": parsed["mode"],
            "reason": parsed["reason"],
            "evidence_ref": parsed["evidence_ref"],
            "expected_owner_epoch": parsed["expected_owner_epoch"],
            "expected_generations": parsed["expected_generations"],
        }
        try:
            with conn.begin_nested():
                conn.execute(
                    run_operation.insert().values(
                        id=oid,
                        crawl_run_id=run_id,
                        execution_id=eid,
                        kind="manual_review",
                        request_key=request_key,
                        account_id=g.operator.caller,
                        session_ref=g.operator.token_hash,
                        state="PENDING",
                        response={"request": req_payload},
                    )
                )
        except sa.exc.IntegrityError as exc:
            if not exc.orig.args or exc.orig.args[0] not in (1062, "UNIQUE constraint failed: run_operation.request_key"):
                if "UNIQUE" not in str(exc.orig) and exc.orig.args[0] != 1062:
                    raise
            existing = conn.execute(
                diagnostic_summary.operations
                .where(op.request_key == request_key)
                .with_for_update(read=True)
            ).one()
            existing_req = (existing.response or {}).get("request")
            if (existing.crawl_run_id, existing.execution_id, existing.kind, existing_req) != (
                run_id,
                eid,
                "manual_review",
                req_payload,
            ):
                grant.record(conn, "rejected", reason="idempotency_conflict")
                return {"error": "idempotency_conflict"}, 409
            grant.record(conn, "replayed")
            return _view(existing), 202 if existing.state == "PENDING" else 200
        grant.record(conn, "queued")
        return {"id": oid, "kind": "manual_review", "state": "PENDING"}, 202

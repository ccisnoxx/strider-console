"""运行接口。认证、拒绝审计和缓存策略由父蓝图统一处理。"""

import hashlib
import os
import re

import sqlalchemy as sa
from flask import Blueprint, Response, current_app, g, request

from strider_console.api.access import body_object, engine, record_denial
from strider_console.manifest import ManifestError, SAFE_ID_RE
from strider_console.models import crawl_run, execution, run_event
from strider_console.services import (
    access,
    artifact_verifier,
    details,
    history,
    logs,
    stops,
    triggers,
)

api = Blueprint("triggers", __name__)


@api.post("/jobs/<job_id>/runs")
def submit(job_id):
    key = request.headers.get("Idempotency-Key", "")
    if not re.fullmatch(r"[!-~]{1,128}", key) or "," in key:
        return {"error": "invalid_idempotency_key"}, 400
    if not request.is_json:
        return {"error": "json_required"}, 415
    body = body_object()
    if body is None:
        return {"error": "invalid_request"}, 400
    try:
        response = triggers.submit(engine(), g.operator, job_id, key, body)
    except ManifestError:
        return {"error": "invalid_request"}, 400
    return response, 202 if response["decision"] in ("ACCEPTED", "QUEUED") else 200


@api.post("/jobs/<job_id>/dry-run")
def submit_dry_run(job_id):
    key = request.headers.get("Idempotency-Key", "")
    if not re.fullmatch(r"[!-~]{1,128}", key) or "," in key:
        return {"error": "invalid_idempotency_key"}, 400
    if not request.is_json:
        return {"error": "json_required"}, 415
    body = body_object()
    if body is None:
        return {"error": "invalid_request"}, 400
    try:
        response = triggers.submit_dry_run(engine(), g.operator, job_id, key, body)
    except ManifestError:
        return {"error": "invalid_request"}, 400
    return response, 202 if response["decision"] in ("ACCEPTED", "QUEUED") else 200


@api.get("/runs")
def runs():
    if any(len(request.args.getlist(key)) != 1 for key in request.args):
        return {"error": "invalid_query"}, 400
    try:
        with engine().begin() as conn:
            return history.page(conn, g.operator, request.args.to_dict())
    except history.InvalidQuery as exc:
        return {"error": str(exc)}, 400


@api.get("/runs/<run_id>")
def detail(run_id):
    with engine().begin() as conn:
        return details.detail(
            conn,
            g.operator,
            run_id,
            log_root=current_app.config.get("CONSOLE_LOG_ROOT"),
            node_proxies=logs.parse_node_proxies(
                current_app.config.get("CONSOLE_NODE_LOG_PROXIES")
            ),
            loki_url=current_app.config.get("CONSOLE_LOKI_URL"),
        )


@api.get("/runs/<run_id>/events")
def run_events(run_id):
    args = request.args
    direction = args.get("direction", "asc")
    if (
        args.keys() - {"cursor", "limit", "source", "direction", "execution_id"}
        or any(len(args.getlist(k)) != 1 for k in args)
        or direction not in ("asc", "desc")
        or ("source" in args and not args["source"])
        or ("cursor" in args and not args["cursor"])
        or (
            "execution_id" in args
            and (not args["execution_id"] or len(args["execution_id"]) > 64)
        )
        or not re.fullmatch(r"[1-9][0-9]{0,2}", args.get("limit", "50"))
        or int(args.get("limit", "50")) > 200
    ):
        return {"error": "invalid_request"}, 400
    try:
        with engine().begin() as conn:
            return details.events_page(
                conn,
                g.operator,
                run_id,
                cursor=args.get("cursor"),
                limit=int(args.get("limit", "50")),
                source=args.get("source"),
                direction=direction,
                execution_id=args.get("execution_id"),
            )
    except details.InvalidEventCursor:
        return {"error": "invalid_cursor"}, 400


@api.get("/runs/<run_id>/commits")
def run_commits(run_id):
    args = request.args
    if (
        args.keys() - {"sink_id", "cursor", "limit"}
        or any(len(args.getlist(k)) != 1 for k in args)
        or ("sink_id" in args and not args["sink_id"])
        or ("cursor" in args and not args["cursor"])
        or not re.fullmatch(r"[1-9][0-9]{0,2}", args.get("limit", "50"))
        or int(args.get("limit", "50")) > 200
    ):
        return {"error": "invalid_request"}, 400
    try:
        with engine().begin() as conn:
            return details.commits_page(
                conn,
                g.operator,
                run_id,
                sink_id=args.get("sink_id"),
                cursor=args.get("cursor"),
                limit=int(args.get("limit", "50")),
            )
    except ValueError:
        return {"error": "invalid_cursor"}, 400


@api.get("/runs/<run_id>/logs")
def read_logs(run_id):
    return _read_instance(run_id, metrics=False)


@api.get("/runs/<run_id>/metrics")
def read_metrics(run_id):
    return _read_instance(run_id, metrics=True)


def _resolve_artifact_request(run_id: str, artifact_id: str, *, action: str):
    if not SAFE_ID_RE.fullmatch(artifact_id):
        return None, ({"error": "invalid_artifact_id"}, 400)
    req_exec_id = request.args.get("execution_id")
    if req_exec_id is not None and (not req_exec_id or len(req_exec_id) > 64):
        return None, ({"error": "invalid_request"}, 400)

    with engine().begin() as conn:
        run_row = conn.execute(
            sa.select(crawl_run).where(crawl_run.c.id == run_id)
        ).one_or_none()
        if run_row is None:
            raise access.NotFound
        grant = triggers.authorize_run(conn, g.operator, run_row, action)
        exec_q = sa.select(execution).where(execution.c.crawl_run_id == run_id)
        if req_exec_id is not None:
            exec_q = exec_q.where(execution.c.id == req_exec_id)
        else:
            exec_q = exec_q.where(~execution.c.superseded).order_by(
                execution.c.attempt.desc(), execution.c.id.desc()
            )
        exec_row = conn.execute(exec_q.limit(1)).one_or_none()
        if exec_row is None:
            return None, ({"error": "execution_not_found"}, 404)

        snapshot = run_row.snapshot if isinstance(run_row.snapshot, dict) else {}
        contract = snapshot.get("artifact_contract")
        specs = contract.get("artifacts") if isinstance(contract, dict) else None
        spec = (
            next(
                (s for s in specs if isinstance(s, dict) and s.get("id") == artifact_id),
                None,
            )
            if isinstance(specs, list)
            else None
        )
        if spec is None:
            return None, ({"error": "artifact_not_declared"}, 404)
        if exec_row.exit_status != "VERIFIED" or not exec_row.owner_epoch or exec_row.owner_epoch < 1:
            return None, ({"error": "execution_not_verified"}, 409)

        expected_sha256 = None
        assess_payload = conn.scalar(
            sa.select(run_event.c.payload)
            .where(
                run_event.c.execution_id == exec_row.id,
                run_event.c.owner_epoch == exec_row.owner_epoch,
                run_event.c.source == "assessment",
            )
            .order_by(
                run_event.c.observed_at.desc(),
                run_event.c.event_key.desc(),
                run_event.c.id.desc(),
            )
            .limit(1)
        )
        if isinstance(assess_payload, dict) and isinstance(assess_payload.get("artifact_verdicts"), list):
            for v in assess_payload["artifact_verdicts"]:
                if (
                    isinstance(v, dict)
                    and v.get("id") == artifact_id
                    and v.get("status") == "passed"
                    and isinstance(v.get("sha256"), str)
                ):
                    raw_sha = v["sha256"].strip()
                    m_sha = re.fullmatch(r"(?:sha256:)?([0-9a-fA-F]{64})", raw_sha)
                    if m_sha:
                        expected_sha256 = "sha256:" + m_sha.group(1).lower()
                        break

        if action == "artifact.download" and not expected_sha256:
            return None, ({"error": "artifact_not_passed"}, 409)

        if action == "artifact.read":
            grant.record(conn, "read")
        dep = snapshot.get("deployment") or {}
        backend = dep.get("backend", "docker" if dep.get("node") else "local")
        roster = {m["execution_id"]: m for m in snapshot.get("members", []) if isinstance(m, dict)}
        node = (
            roster[exec_row.id]["node"]
            if exec_row.id in roster
            else (
                exec_row.recovery.get("node")
                if isinstance(exec_row.recovery, dict)
                and isinstance(exec_row.recovery.get("node"), dict)
                else dep.get("node")
            )
        )
        return (
            {
                "control_run_id": exec_row.control_run_id,
                "owner_epoch": int(exec_row.owner_epoch),
                "backend": backend,
                "node_id": (node or {}).get("id"),
                "spec": spec,
                "expected_sha256": expected_sha256,
                "grant": grant,
            },
            None,
        )


@api.get("/runs/<run_id>/artifacts/<artifact_id>/preview")
def preview_artifact(run_id, artifact_id):
    args = request.args
    if args.keys() - {"max_rows", "execution_id"} or any(len(args.getlist(k)) != 1 for k in args):
        return {"error": "invalid_request"}, 400
    raw_rows = args.get("max_rows", str(artifact_verifier.PREVIEW_MAX_ROWS_DEFAULT))
    if not re.fullmatch(r"[1-9][0-9]{0,1}", raw_rows) or int(raw_rows) > artifact_verifier.PREVIEW_MAX_ROWS_LIMIT:
        return {"error": "invalid_request"}, 400
    max_rows = int(raw_rows)

    ctx, err = _resolve_artifact_request(run_id, artifact_id, action="artifact.read")
    if err is not None:
        return err

    art_root = current_app.config.get("CONSOLE_ARTIFACT_ROOT") or os.environ.get("CONSOLE_ARTIFACT_ROOT")
    proxies = logs.parse_node_proxies(
        current_app.config.get("CONSOLE_NODE_LOG_PROXIES") or os.environ.get("CONSOLE_NODE_LOG_PROXIES")
    )
    if ctx["backend"] == "docker":
        node_id = ctx["node_id"]
        if node_id and node_id in proxies:
            body, status = logs.fetch_proxy_artifact_preview(
                proxies[node_id],
                ctx["control_run_id"],
                ctx["owner_epoch"],
                ctx["spec"],
                max_rows=max_rows,
            )
            if body is None or status in (401, 403):
                return {"error": "artifact_proxy_unavailable"}, 503
            return body, status, {"Cache-Control": "private, no-store"}
        if not art_root:
            return {"error": "artifact_proxy_unavailable"}, 503
        run_dir = artifact_verifier.artifact_run_directory(
            art_root, ctx["control_run_id"], ctx["owner_epoch"], node_id=node_id
        )
    else:
        if not art_root:
            return {"error": "artifact_root_unconfigured"}, 503
        run_dir = artifact_verifier.artifact_run_directory(
            art_root, ctx["control_run_id"], ctx["owner_epoch"]
        )

    res = artifact_verifier.preview_run_artifact(run_dir, ctx["spec"], max_rows=max_rows)
    if not res.get("ok"):
        return {"error": res.get("error") or "artifact_preview_failed"}, int(res.get("status_code") or 400)
    return res, 200, {"Cache-Control": "private, no-store"}


@api.get("/runs/<run_id>/artifacts/<artifact_id>/download")
def download_artifact(run_id, artifact_id):
    args = request.args
    if args.keys() - {"execution_id"} or any(len(args.getlist(k)) != 1 for k in args):
        return {"error": "invalid_request"}, 400

    ctx, err = _resolve_artifact_request(run_id, artifact_id, action="artifact.download")
    if err is not None:
        return err

    art_root = current_app.config.get("CONSOLE_ARTIFACT_ROOT") or os.environ.get("CONSOLE_ARTIFACT_ROOT")
    proxies = logs.parse_node_proxies(
        current_app.config.get("CONSOLE_NODE_LOG_PROXIES") or os.environ.get("CONSOLE_NODE_LOG_PROXIES")
    )
    if ctx["backend"] == "docker":
        node_id = ctx["node_id"]
        if node_id and node_id in proxies:
            dl = logs.fetch_proxy_artifact_download(
                proxies[node_id],
                ctx["control_run_id"],
                ctx["owner_epoch"],
                ctx["spec"],
            )
        elif art_root:
            run_dir = artifact_verifier.artifact_run_directory(
                art_root, ctx["control_run_id"], ctx["owner_epoch"], node_id=node_id
            )
            dl = artifact_verifier.read_run_artifact_bytes(run_dir, ctx["spec"])
        else:
            return {"error": "artifact_proxy_unavailable"}, 503
    else:
        if not art_root:
            return {"error": "artifact_root_unconfigured"}, 503
        run_dir = artifact_verifier.artifact_run_directory(
            art_root, ctx["control_run_id"], ctx["owner_epoch"]
        )
        dl = artifact_verifier.read_run_artifact_bytes(run_dir, ctx["spec"])

    if not dl.get("ok"):
        status_code = int(dl.get("status_code") or 400)
        if status_code in (401, 403):
            return {"error": "artifact_proxy_unavailable"}, 503
        return {"error": dl.get("error") or "artifact_download_failed"}, status_code

    content: bytes = dl["content"]
    actual_sha = "sha256:" + hashlib.sha256(content).hexdigest()
    grant = ctx["grant"]
    if not ctx["expected_sha256"] or actual_sha != ctx["expected_sha256"]:
        with engine().begin() as conn:
            access.audit(
                conn,
                grant.action,
                grant.actor.caller,
                decision="DENY",
                reason="artifact_digest_mismatch",
                result="rejected",
                project_id=grant.project_id,
                environment=grant.environment,
                object_id=grant.object_id,
                role=grant.role,
            )
        return {"error": "artifact_digest_mismatch"}, 409

    with engine().begin() as conn:
        grant.record(conn, "download")

    safe_name = artifact_verifier.safe_artifact_filename(
        ctx["spec"]["resolved_relative_path"], artifact_id
    )
    return Response(
        content,
        status=200,
        mimetype="application/octet-stream",
        headers={
            "Content-Disposition": f'attachment; filename="{safe_name}"',
            "X-Content-Type-Options": "nosniff",
            "Cache-Control": "private, no-store",
            "X-Artifact-SHA256": actual_sha,
            "X-Artifact-Size": str(len(content)),
        },
    )


def _read_instance(run_id, *, metrics):
    args = request.args
    if (
        not args.get("execution_id")
        or args.keys() - {"execution_id", "owner_epoch", "cursor", "limit"}
        or any(len(args.getlist(k)) != 1 for k in args)
        or not re.fullmatch(r"[1-9][0-9]{0,2}", args.get("limit", "100"))
        or int(args.get("limit", "100")) > 200
    ):
        return {"error": "invalid_request"}, 400
    execution_id = args["execution_id"]
    subscribe = not metrics and request.accept_mimetypes.best == "text/event-stream"
    db, actor = engine(), g.operator
    with db.begin() as conn:
        row = logs.instance(conn, actor, run_id, execution_id, subscribe=subscribe, metrics=metrics)
    if not row.owner_epoch:
        return {"error": "execution_not_observed"}, 409
    epoch_text = args.get("owner_epoch", str(row.owner_epoch))
    if not re.fullmatch(r"[1-9][0-9]{0,17}", epoch_text) or int(epoch_text) > row.owner_epoch:
        return {"error": "invalid_epoch"}, 400
    epoch = int(epoch_text)
    root = current_app.config.get("CONSOLE_LOG_ROOT")
    proxies = logs.parse_node_proxies(current_app.config.get("CONSOLE_NODE_LOG_PROXIES"))
    loki_cfg = logs.parse_loki_config(
        current_app.config.get("CONSOLE_LOKI_URL"),
        token=current_app.config.get("CONSOLE_LOKI_TOKEN"),
        tenant_id=current_app.config.get("CONSOLE_LOKI_TENANT"),
    )
    snapshot = row.snapshot
    dep = snapshot.get("deployment") or {}
    backend = dep.get("backend", "docker" if dep.get("node") else "local")
    roster = {m["execution_id"]: m for m in snapshot.get("members", [])}
    node = (
        roster[row.execution_id]["node"]
        if row.execution_id in roster
        else (
            row.recovery.get("node")
            if isinstance(row.recovery, dict) and isinstance(row.recovery.get("node"), dict)
            else dep.get("node")
        )
    )
    node_id = (node or {}).get("id")

    limit = int(args.get("limit", "100"))
    cursor = request.headers.get("Last-Event-ID", args.get("cursor"))
    loki_cursor = bool(cursor and cursor.startswith(f"{row.execution_id}:{epoch}:loki:"))

    reader = None
    fallback_loki = None
    if backend == "docker":
        if loki_cfg is not None:
            fallback_loki = logs.LokiReader(
                loki_cfg,
                row.control_run_id,
                row.execution_id,
                epoch,
                node_id=node_id,
                run_created_at=row.run_created_at,
            )
        if loki_cursor and fallback_loki is not None:
            reader = fallback_loki
        if reader is None and root:
            candidate = logs.resolve_directory(root, row.control_run_id, epoch, node_id=node_id)
            if candidate.is_dir():
                reader = logs.Reader(candidate, row.execution_id, epoch)
        if reader is None and node_id and node_id in proxies:
            reader = logs.ProxyReader(proxies[node_id], row.control_run_id, row.execution_id, epoch)
        if reader is None and fallback_loki is not None:
            reader = fallback_loki
        if reader is None:
            if not root and not (node_id and node_id in proxies):
                return {"error": "remote_logs_unconfigured"}, 503
            # 已配置中央日志目录但该远程节点未落盘时，返回明确缺口而非笼统目录不可读。
            return {
                "execution_id": row.execution_id,
                "owner_epoch": epoch,
                "events": [],
                "next_cursor": cursor,
                "closed": False,
                "gap": "remote_logs_unavailable",
            }, 200, {"Cache-Control": "private, no-store"}
    else:
        if loki_cursor and loki_cfg is not None:
            reader = logs.LokiReader(
                loki_cfg,
                row.control_run_id,
                row.execution_id,
                epoch,
                run_created_at=row.run_created_at,
            )
        if reader is None and root:
            candidate = logs.directory(root, row.control_run_id, epoch)
            if candidate.is_dir() or loki_cfg is None:
                reader = logs.Reader(candidate, row.execution_id, epoch)
        if reader is None and loki_cfg is not None:
            reader = logs.LokiReader(
                loki_cfg,
                row.control_run_id,
                row.execution_id,
                epoch,
                run_created_at=row.run_created_at,
            )
        if reader is None:
            return {"error": "logs_unconfigured"}, 503

    try:
        page = reader.page(cursor, limit)
    except logs.InvalidCursor:
        return {"error": "invalid_cursor"}, 400
    # Docker 节点本地 Journal 已被 GC 清理或代理暂时不可达时，首页自动回落到受控 LokiReader 读取历史日志。
    if (
        backend == "docker"
        and fallback_loki is not None
        and reader is not fallback_loki
        and cursor is None
        and not page["events"]
        and page.get("gap") in ("unavailable", "remote_proxy_unavailable")
    ):
        loki_page = fallback_loki.page(None, limit)
        if (
            loki_page["events"]
            or loki_page["closed"]
            or loki_page.get("source_ended")
            or loki_page.get("gap") == "loki_ingestion_incomplete"
        ):
            reader = fallback_loki
            page = loki_page
    headers = {"Cache-Control": "private, no-store"}
    if metrics:
        # 与日志共用物理游标；即使整页只有日志也要向前推进。
        page["events"] = [
            e for e in page["events"] if e["type"] in ("metric", "script_metric", "gap", "end")
        ]
    if not subscribe:
        return page, 200, headers
    if page["closed"] and not page["events"]:
        return "", 204, headers
    headers["X-Accel-Buffering"] = "no"

    def still_authorized():
        try:
            with db.begin() as conn:
                triggers.authorize_run(conn, actor, row, "logs.subscribe")
        except access.Denied as exc:
            record_denial(db, exc)
            return False
        return True

    return Response(
        reader.stream(page, limit, authorized=still_authorized),
        mimetype="text/event-stream",
        headers=headers,
    )


@api.post("/runs/<run_id>/stop")
def stop(run_id):
    if request.args or (request.get_data() and request.get_json(silent=True) != {}):
        return {"error": "invalid_request"}, 400
    return stops.submit(engine(), g.operator, run_id)


@api.get("/triggers/<trigger_id>")
def lookup(trigger_id):
    with engine().begin() as conn:
        return triggers.lookup(conn, g.operator, trigger_id)


@api.errorhandler(triggers.Conflict)
def conflict(exc):
    return {"error": "idempotency_conflict"}, 409

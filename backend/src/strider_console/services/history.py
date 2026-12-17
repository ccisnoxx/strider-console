"""运行历史只依赖平台库。排序、过滤和分页全部按受理时的范围执行。"""

import base64
import json
import re
from datetime import UTC, datetime, timedelta

import sqlalchemy as sa

from strider_console.models import crawl_run, dispatch_outbox, execution, trigger_record
from strider_console.services import access
from strider_console.services.stops import TERMINAL

STALE_AFTER = timedelta(seconds=30)
r = crawl_run.c
e = execution.c
t = trigger_record.c
out = dispatch_outbox.c


class InvalidQuery(ValueError):
    pass


def utc_text(value):
    return value.replace(tzinfo=UTC).isoformat() if value else None


def _time(text):
    if not isinstance(text, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
        text,
    ):
        raise InvalidQuery("invalid_time")
    try:
        instant = datetime.fromisoformat(text).astimezone(UTC).replace(tzinfo=None)
    except (ValueError, OverflowError) as exc:
        raise InvalidQuery("invalid_time") from exc
    if instant.year < 1000:
        raise InvalidQuery("invalid_time")
    return instant


def _cursor(scope, row):
    value = [scope, utc_text(row.created_at), row.id]
    return base64.urlsafe_b64encode(json.dumps(value, separators=(",", ":")).encode()).decode()


def _position(cursor, scope):
    # 游标只携带排序位置，不是授权依据；每页重新检查权限和实际查询范围。
    if not 0 < len(cursor) <= 1024:
        raise InvalidQuery("invalid_cursor")
    try:
        fields = json.loads(base64.b64decode(cursor, altchars=b"-_", validate=True).decode("utf-8"))
        if not isinstance(fields, list) or len(fields) != 3 or fields[0] != scope:
            raise InvalidQuery("invalid_cursor")
        _, when, run_id = fields
        if not isinstance(run_id, str) or not access.VALID_NAME.fullmatch(run_id):
            raise InvalidQuery("invalid_cursor")
        return _time(when), run_id
    except (ValueError, RecursionError) as exc:
        raise InvalidQuery("invalid_cursor") from exc


def projection():
    """同组只展示一个真实实例：优先仍可操作的成员，其次故障，成功后回到投种者。"""
    peer = execution.alias("member").c
    active = sa.and_(
        peer.exit_status != "NOT_STARTED",
        sa.or_(peer.control_status.is_(None), peer.control_status.not_in(TERMINAL)),
    )
    representative = (
        sa.select(peer.id).where(peer.crawl_run_id == r.id, ~peer.superseded)
        .order_by(sa.case(
            (sa.and_(active, peer.desired_state == "RUN"), 0),
            (active, 1),
            (peer.control_status == "failed", 2),
            (peer.exit_status == "UNVERIFIED", 3),
            else_=4,
        ), peer.role.desc(), peer.slot)
        .limit(1).correlate(crawl_run).scalar_subquery()
    )
    return (
        sa.select(
            crawl_run,
            e.id.label("execution_id"),
            e.control_run_id,
            e.role,
            e.slot,
            e.attempt,
            e.desired_state,
            e.control_status,
            e.activation_stage,
            e.owner_epoch,
            e.observed_at,
            e.observation_failed_at,
            e.exit_status,
            e.exit_code,
            e.evidence_status,
            out.phase.label("dispatch_phase"),
            t.source,
            t.decision,
            t.reason,
            t.scheduled_at,
            sa.func.utc_timestamp(6).label("read_at"),
        )
        .select_from(crawl_run)
        .join(trigger_record, t.id == r.trigger_id)
        .join(
            execution,
            sa.and_(e.crawl_run_id == r.id, ~e.superseded,
                    sa.or_(e.role == "worker", e.id == representative)),
        )
        .join(dispatch_outbox, sa.and_(out.execution_id == e.id, out.action == "START"))
    )


def _freshness(row):
    if row.control_status in TERMINAL or row.exit_status == "NOT_STARTED":
        return "terminal", None
    if row.observed_at is None:
        return "unobserved", None
    if row.observation_failed_at is not None:
        return "stale", "observation_failed"
    if row.read_at - row.observed_at >= STALE_AFTER:
        return "stale", "observation_expired"
    return "fresh", None


def summary(row, role):
    snapshot = row.snapshot
    disabled = None
    if not access.permits(role, row.environment, "run.stop"):
        disabled = "forbidden"
    elif row.control_status in TERMINAL or row.exit_status == "NOT_STARTED":
        disabled = "already_finished"
    elif row.desired_state == "STOP":
        disabled = "stop_requested"

    freshness, reason = _freshness(row)
    return {
        "project_id": row.project_id,
        "environment": row.environment,
        "created_at": utc_text(row.created_at),
        "trigger_id": row.trigger_id,
        "trigger": {
            "source": row.source,
            "decision": row.decision,
            "reason": row.reason,
            "scheduled_at": utc_text(row.scheduled_at),
        },
        "is_dry_run": bool(snapshot.get("dry_run") is True or row.source == "dry_run"),
        "crawl_run_id": row.id,
        "runtime_run_id": row.runtime_run_id,
        "parent_run_id": row.parent_run_id,
        "job_id": snapshot["job_id"],
        "job_revision": snapshot["job_revision"],
        "entry": snapshot["entry"],
        **(
            {
                "spider_kind": snapshot["spider_kind"],
                "runner_type": snapshot.get(
                    "runner_type",
                    "python_script" if snapshot["spider_kind"] == "PythonScript" else "strider",
                ),
                "queue_backend": (
                    "none"
                    if snapshot["spider_kind"] == "PythonScript"
                    else ("memory" if snapshot["spider_kind"] == "AirSpider" else "redis")
                ),
                "recovery_mode": snapshot["recovery_mode"],
            }
            if "spider_kind" in snapshot
            else {}
        ),
        **(
            {"settlement_adapter": snapshot["settlement"]["adapter_id"]}
            if isinstance(snapshot.get("settlement"), dict)
            and snapshot["settlement"].get("adapter_id")
            else {}
        ),
        "deployment_id": snapshot["deployment"]["id"],
        "release": {
            key: snapshot["release"][key]
            for key in ("id", "git_sha", "image_digest", "framework_version", "git_ref")
            if key in snapshot["release"]
        },
        "execution_id": row.execution_id,
        "control_run_id": row.control_run_id,
        "desired_state": row.desired_state,
        "dispatch_phase": row.dispatch_phase,
        "control_status": row.control_status,
        "activation_stage": row.activation_stage,
        "owner_epoch": row.owner_epoch,
        "observed_at": utc_text(row.observed_at),
        "observation_failed_at": utc_text(row.observation_failed_at),
        "freshness": freshness,
        "stale": freshness == "stale",
        "stale_reason": reason,
        "exit_status": row.exit_status,
        "exit_code": row.exit_code,
        "evidence_status": row.evidence_status,
        "acceptance_status": row.acceptance_status,
        "actions": {"stop": {"enabled": disabled is None, "disabled_reason": disabled}},
    }


def is_dry_run_clause(t_cols=t, r_cols=r):
    """统一干跑筛选谓词：兼容原生 dry_run 触发及基于 dry_run 快照的 rerun，与 summary().is_dry_run 口径一致。"""
    return sa.or_(
        t_cols.source == "dry_run",
        sa.func.coalesce(r_cols.snapshot["dry_run"].as_boolean(), sa.false()) == sa.true(),
    )


def is_formal_run_clause(t_cols=t, r_cols=r):
    """统一正式运行筛选谓词：排除 dry_run 触发以及 snapshot.dry_run=true 的衍生重跑。"""
    return sa.and_(
        t_cols.source != "dry_run",
        sa.func.coalesce(r_cols.snapshot["dry_run"].as_boolean(), sa.false()) == sa.false(),
    )


def page(conn, actor, args):
    project_id, env = args.get("project_id", ""), args.get("environment", "")
    if not access.VALID_NAME.fullmatch(project_id) or not access.VALID_NAME.fullmatch(env):
        raise InvalidQuery("invalid_scope")
    env = access.known_environment(conn, project_id, env)
    grant = access.authorize(conn, actor, "run.list", project_id, env, project_id)
    if args.keys() - {
        "project_id",
        "environment",
        "from",
        "to",
        "status",
        "acceptance_status",
        "source",
        "include_dry_run",
        "cursor",
        "limit",
    }:
        raise InvalidQuery("invalid_query")
    limit = args.get("limit", "50")
    if not re.fullmatch(r"[1-9][0-9]{0,2}", limit) or int(limit) > 100:
        raise InvalidQuery("invalid_limit")
    limit = int(limit)
    start = _time(args["from"]) if "from" in args else None
    stop = _time(args["to"]) if "to" in args else None
    if start and stop and start >= stop:
        raise InvalidQuery("invalid_time")
    status = args.get("status")
    acceptance = args.get("acceptance_status")
    source = args.get("source")
    raw_include_dry = args.get("include_dry_run")
    if (
        status not in (
            None,
            "unobserved",
            "queued",
            "running",
            "stopping",
            *TERMINAL,
        )
        or acceptance not in (
            None,
            "PENDING",
            "NOT_APPLICABLE",
            "NOT_CONFIGURED",
            "FAILED",
            "PASSED",
            "UNKNOWN",
        )
        or source not in (None, "manual", "schedule", "rerun", "dry_run")
        or raw_include_dry not in (None, "0", "1")
    ):
        raise InvalidQuery("invalid_status")
    scope = {
        "project_id": project_id,
        "environment": env,
        "from": utc_text(start),
        "to": utc_text(stop),
        "status": status,
        "acceptance_status": acceptance,
        **({"source": source} if source is not None else {}),
        **({"include_dry_run": raw_include_dry} if raw_include_dry is not None else {}),
    }

    query = projection().where(r.project_id == project_id, r.environment == env)
    if start:
        query = query.where(r.created_at >= start)
    if stop:
        query = query.where(r.created_at < stop)
    if status:
        query = query.where(
            e.control_status.is_(None) if status == "unobserved" else e.control_status == status
        )
    if acceptance:
        query = query.where(r.acceptance_status == acceptance)
    if source:
        query = query.where(t.source == source)
    if raw_include_dry == "0":
        query = query.where(is_formal_run_clause(t, r))
    if "cursor" in args:
        moment, run_id = _position(args["cursor"], scope)
        query = query.where(
            sa.or_(r.created_at < moment, sa.and_(r.created_at == moment, r.id < run_id))
        )
    rows = conn.execute(query.order_by(r.created_at.desc(), r.id.desc()).limit(limit + 1)).all()
    grant.record(conn, "read")
    return {
        "scope": scope,
        "items": [summary(row, grant.role) for row in rows[:limit]],
        "next_cursor": _cursor(scope, rows[limit - 1]) if len(rows) > limit else None,
    }

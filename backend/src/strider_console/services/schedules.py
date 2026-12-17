"""作业由当前默认部署创建；计划编辑不改变已受理运行。"""

import math
import re
from uuid import uuid4

import sqlalchemy as sa

from strider_console.manifest import ManifestError, parse_manifest, uses_nodes
from strider_console.profiles import get_profile, validate_profile_name
from strider_console.models import (
    account,
    deployment,
    deployment_default,
    job,
    member,
    pending_trigger,
    project,
    release,
    schedule,
)
from strider_console.scheduler.cron import InvalidSchedule, ScheduleSpec, utc_text
from strider_console.services import access
from strider_console.services.resources import NotReady
from strider_console.services.settlement import (
    UnsupportedSettlement,
    entry_sink_targets,
    resolve_settlement,
)
from strider_console.services.triggers import verified_entry

METADATA_FIELDS = frozenset(
    {
        "display_name",
        "description",
        "owner_account_id",
        "tags",
        "source_summary",
        "sink_summary",
        "runbook_note",
    }
)
TAG_RE = re.compile(r"^[a-zA-Z0-9_\u4e00-\u9fff.-]{1,32}$")
SINGLE_LINE_LIMITS = {
    "display_name": 128,
    "source_summary": 256,
    "sink_summary": 256,
}
MULTILINE_LIMITS = {
    "description": 512,
    "runbook_note": 2000,
}


class _InvalidMetadata(Exception):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


def _clean_single_line(value, max_len: int) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise _InvalidMetadata("invalid_metadata")
    text = value.strip()
    if not text:
        return None
    if len(text) > max_len or not text.isprintable() or "\n" in text or "\r" in text:
        raise _InvalidMetadata("invalid_metadata")
    return text


def _clean_multiline(value, max_len: int) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise _InvalidMetadata("invalid_metadata")
    text = value.strip()
    if not text:
        return None
    if len(text) > max_len:
        raise _InvalidMetadata("invalid_metadata")
    if any(ord(ch) < 32 and ch not in ("\n", "\r", "\t") for ch in text):
        raise _InvalidMetadata("invalid_metadata")
    return text


def _parse_metadata(
    conn,
    project_id: str,
    environment: str,
    body: dict,
    *,
    partial: bool,
    current_owner_id: str | None = None,
) -> dict:
    parsed: dict = {}
    for key, limit in SINGLE_LINE_LIMITS.items():
        if key in body:
            parsed[key] = _clean_single_line(body[key], limit)
        elif not partial:
            parsed[key] = None
    for key, limit in MULTILINE_LIMITS.items():
        if key in body:
            parsed[key] = _clean_multiline(body[key], limit)
        elif not partial:
            parsed[key] = None
    if "tags" in body:
        raw_tags = body["tags"]
        if raw_tags is None:
            parsed["tags"] = []
        else:
            if not isinstance(raw_tags, list) or len(raw_tags) > 10:
                raise _InvalidMetadata("invalid_metadata")
            deduped: list[str] = []
            seen: set[str] = set()
            for item in raw_tags:
                if not isinstance(item, str):
                    raise _InvalidMetadata("invalid_metadata")
                tag = item.strip()
                if not tag or not TAG_RE.fullmatch(tag):
                    raise _InvalidMetadata("invalid_metadata")
                if tag not in seen:
                    seen.add(tag)
                    deduped.append(tag)
            parsed["tags"] = deduped
    elif not partial:
        parsed["tags"] = []

    if "owner_account_id" in body:
        raw_owner = body["owner_account_id"]
        if raw_owner is None or (isinstance(raw_owner, str) and not raw_owner.strip()):
            parsed["owner_account_id"] = None
        else:
            if not isinstance(raw_owner, str) or not access.VALID_NAME.fullmatch(raw_owner):
                raise _InvalidMetadata("invalid_owner")
            if raw_owner != current_owner_id:
                exists = conn.scalar(
                    sa.select(member.c.account_id).where(
                        member.c.project_id == project_id,
                        member.c.environment == environment,
                        member.c.account_id == raw_owner,
                    )
                )
                if exists is None:
                    raise _InvalidMetadata("invalid_owner")
            parsed["owner_account_id"] = raw_owner
    elif not partial:
        parsed["owner_account_id"] = None
    return parsed


OVERLAP_MODES = ("SKIP", "COALESCE_ONE", "REPLACE")
DEFAULT_WAIT_TIMEOUT_SECONDS = 3600
DEFAULT_REPLACE_TIMEOUT_SECONDS = 300
AUTO_RECOVERY_STRATEGIES = ("recover_then_rerun", "recover_only", "rerun_only")
AUTO_RECOVERY_TRIGGERS = ("runtime_failed", "oom_killed", "delivery_incomplete")
AUTO_RECOVERY_DEFAULTS = {
    "strategy": "recover_then_rerun",
    "retry_on": ["runtime_failed", "oom_killed"],
    "max_retries": 2,
    "initial_delay_seconds": 30,
    "backoff_multiplier": 2.0,
    "max_delay_seconds": 600,
    "window_seconds": 3600,
    "window_max_restarts": 5,
}
AUTO_RECOVERY_FIELDS = frozenset({"enabled", *AUTO_RECOVERY_DEFAULTS})


def validate_auto_recovery_policy(
    raw, *, recovery_mode: str = "none", spider_kind: str = "Spider"
) -> dict | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise _InvalidMetadata("invalid_auto_recovery_policy")
    if not raw or raw.keys() - AUTO_RECOVERY_FIELDS:
        raise _InvalidMetadata("invalid_auto_recovery_policy")
    enabled = raw.get("enabled")
    if type(enabled) is not bool:
        raise _InvalidMetadata("invalid_auto_recovery_policy")
    strategy = raw.get("strategy", AUTO_RECOVERY_DEFAULTS["strategy"])
    if strategy not in AUTO_RECOVERY_STRATEGIES:
        raise _InvalidMetadata("invalid_auto_recovery_policy")
    if enabled and strategy == "recover_only" and not (
        (spider_kind in ("Spider", "AirSpider") and recovery_mode != "none")
        or (spider_kind == "PythonScript" and recovery_mode == "file_cursor")
    ):
        raise _InvalidMetadata("invalid_auto_recovery_policy")

    retry_on_raw = raw.get("retry_on", AUTO_RECOVERY_DEFAULTS["retry_on"])
    if not isinstance(retry_on_raw, list) or not retry_on_raw:
        raise _InvalidMetadata("invalid_auto_recovery_policy")
    retry_on: list[str] = []
    for item in retry_on_raw:
        if not isinstance(item, str) or item not in AUTO_RECOVERY_TRIGGERS:
            raise _InvalidMetadata("invalid_auto_recovery_policy")
        if item not in retry_on:
            retry_on.append(item)

    max_retries = raw.get("max_retries", AUTO_RECOVERY_DEFAULTS["max_retries"])
    if type(max_retries) is not int or not 1 <= max_retries <= 5:
        raise _InvalidMetadata("invalid_auto_recovery_policy")

    initial_delay = raw.get("initial_delay_seconds", AUTO_RECOVERY_DEFAULTS["initial_delay_seconds"])
    if type(initial_delay) is not int or not 10 <= initial_delay <= 3600:
        raise _InvalidMetadata("invalid_auto_recovery_policy")

    backoff_raw = raw.get("backoff_multiplier", AUTO_RECOVERY_DEFAULTS["backoff_multiplier"])
    if type(backoff_raw) not in (int, float) or not math.isfinite(backoff_raw):
        raise _InvalidMetadata("invalid_auto_recovery_policy")
    backoff_multiplier = round(float(backoff_raw), 2)
    if not 1.0 <= backoff_multiplier <= 4.0:
        raise _InvalidMetadata("invalid_auto_recovery_policy")

    max_delay = raw.get("max_delay_seconds", AUTO_RECOVERY_DEFAULTS["max_delay_seconds"])
    if type(max_delay) is not int or not 30 <= max_delay <= 14400 or max_delay < initial_delay:
        raise _InvalidMetadata("invalid_auto_recovery_policy")

    window_seconds = raw.get("window_seconds", AUTO_RECOVERY_DEFAULTS["window_seconds"])
    if type(window_seconds) is not int or not 300 <= window_seconds <= 86400:
        raise _InvalidMetadata("invalid_auto_recovery_policy")

    window_max = raw.get("window_max_restarts", AUTO_RECOVERY_DEFAULTS["window_max_restarts"])
    if type(window_max) is not int or not 1 <= window_max <= 20:
        raise _InvalidMetadata("invalid_auto_recovery_policy")

    return {
        "enabled": enabled,
        "strategy": strategy,
        "retry_on": retry_on,
        "max_retries": max_retries,
        "initial_delay_seconds": initial_delay,
        "backoff_multiplier": backoff_multiplier,
        "max_delay_seconds": max_delay,
        "window_seconds": window_seconds,
        "window_max_restarts": window_max,
    }


def validate_mutex_rules(raw) -> dict:
    if not isinstance(raw, dict):
        raise _InvalidMetadata("invalid_mutex_rules")
    overlap = raw.get("overlap")
    if overlap not in OVERLAP_MODES:
        raise _InvalidMetadata("invalid_mutex_rules")
    if overlap == "SKIP":
        if raw.keys() != {"overlap"}:
            raise _InvalidMetadata("invalid_mutex_rules")
        return {"overlap": "SKIP"}
    if overlap == "COALESCE_ONE":
        if raw.keys() - {"overlap", "wait_timeout_seconds"}:
            raise _InvalidMetadata("invalid_mutex_rules")
        timeout = raw.get("wait_timeout_seconds", DEFAULT_WAIT_TIMEOUT_SECONDS)
        if type(timeout) is not int or not 60 <= timeout <= 86400:
            raise _InvalidMetadata("invalid_mutex_rules")
        return {"overlap": "COALESCE_ONE", "wait_timeout_seconds": timeout}
    if raw.keys() - {"overlap", "replace_timeout_seconds"}:
        raise _InvalidMetadata("invalid_mutex_rules")
    timeout = raw.get("replace_timeout_seconds", DEFAULT_REPLACE_TIMEOUT_SECONDS)
    if type(timeout) is not int or not 30 <= timeout <= 3600:
        raise _InvalidMetadata("invalid_mutex_rules")
    return {"overlap": "REPLACE", "replace_timeout_seconds": timeout}


def create_job(conn, actor, body):
    fields = {"project_id", "environment", "entry", "expected_default_revision"}
    optional = {
        "parameters",
        "min_inserted",
        "min_records",
        "recovery_mode",
        "mutex_rules",
        "resource_profile",
        "auto_recovery_policy",
    } | METADATA_FIELDS
    if (
        not fields <= body.keys()
        or body.keys() - fields - optional
        or not all(isinstance(body[k], str) for k in ("project_id", "environment", "entry"))
        or type(body["expected_default_revision"]) is not int
    ):
        return {"error": "invalid_request"}, 400
    project_id = body["project_id"]
    env = access.known_environment(conn, project_id, body["environment"])
    # 与切换默认部署串行，防止切换刚扫描完作业后再插入跟随旧版的新作业。
    conn.scalar(sa.select(project.c.id).where(project.c.id == project_id).with_for_update())
    job_id = f"job_{uuid4().hex}"
    grant = access.authorize(conn, actor, "job.create", project_id, env, job_id)
    try:
        meta = _parse_metadata(conn, project_id, env, body, partial=False)
        mutex_rules = (
            validate_mutex_rules(body["mutex_rules"])
            if "mutex_rules" in body
            else {"overlap": "SKIP"}
        )
        resource_profile = None
        if "resource_profile" in body and body["resource_profile"] is not None:
            try:
                resource_profile = validate_profile_name(body["resource_profile"])
            except ValueError as exc:
                raise _InvalidMetadata("invalid_resource_profile") from exc
    except _InvalidMetadata as exc:
        grant.record(conn, "rejected", reason=exc.reason)
        return {"error": exc.reason}, 400
    default = conn.execute(
        sa.select(deployment_default)
        .where(
            deployment_default.c.project_id == project_id,
            deployment_default.c.environment == env,
        )
        .with_for_update()
    ).one_or_none()
    if default is None or default.revision != body["expected_default_revision"]:
        grant.record(conn, "rejected", reason="default_changed")
        return {"error": "default_changed"}, 409
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == default.deployment_id)
    ).one()
    parameters = body.get("parameters", {})
    try:
        if target.environment != env:
            raise NotReady
        entry = verified_entry(conn, target, body["entry"])
        entry.resolve(parameters)
    except NotReady:
        grant.record(conn, "rejected", reason="entry_not_ready")
        return {"error": "entry_not_ready"}, 409
    except ManifestError:
        grant.record(conn, "rejected", reason="invalid_parameters")
        return {"error": "invalid_parameters"}, 400
    if (
        resource_profile is not None
        and "browser" in entry.runtime_stack
        and "browser" not in get_profile(resource_profile).required_labels
    ):
        grant.record(conn, "rejected", reason="invalid_resource_profile")
        return {"error": "invalid_resource_profile"}, 400
    mode = body.get("recovery_mode", "none")
    if mode not in ("none", *entry.recovery_modes) or (
        mode != "none" and not entry.is_script and uses_nodes(target.readiness)
    ):
        grant.record(conn, "rejected", reason="unsupported_recovery")
        return {"error": "unsupported_recovery"}, 400
    auto_recovery_policy = None
    if "auto_recovery_policy" in body:
        try:
            auto_recovery_policy = validate_auto_recovery_policy(
                body["auto_recovery_policy"],
                recovery_mode=mode,
                spider_kind=entry.kind,
            )
        except _InvalidMetadata as exc:
            grant.record(conn, "rejected", reason=exc.reason)
            return {"error": exc.reason}, 400
    rules = {}
    targets = entry_sink_targets(target.readiness, entry.name) or {}
    if "min_inserted" in body:
        limits = body["min_inserted"]
        if (
            not isinstance(limits, dict)
            or not limits
            or not limits.keys() <= targets.keys()
            or any(type(v) is not int or not 0 <= v <= 2**63 - 1 for v in limits.values())
        ):
            grant.record(conn, "rejected", reason="invalid_delivery_rule")
            return {"error": "invalid_delivery_rule"}, 400
        rules["min_inserted"] = limits
    if "min_records" in body:
        art_floors = {a.id: a.min_records for a in getattr(entry, "artifacts", ()) or ()}
        limits = body["min_records"]
        if (
            entry.settlement_adapter != "script.artifact_check"
            or not isinstance(limits, dict)
            or not limits
            or not limits.keys() <= art_floors.keys()
            or any(
                type(v) is not int or not art_floors[k] <= v <= 2**63 - 1
                for k, v in limits.items()
            )
        ):
            grant.record(conn, "rejected", reason="invalid_delivery_rule")
            return {"error": "invalid_delivery_rule"}, 400
        rules["min_records"] = limits
    try:
        resolve_settlement(entry, target.bindings, target.readiness, rules)
    except UnsupportedSettlement as exc:
        grant.record(conn, "rejected", reason=exc.reason)
        return {"error": exc.reason}, 422
    conn.execute(
        job.insert().values(
            id=job_id,
            project_id=project_id,
            deployment_id=target.id,
            revision=1,
            entry=entry.name,
            parameters=parameters,
            mutex_rules=mutex_rules,
            recovery_mode=mode,
            resource_profile=resource_profile,
            auto_recovery_policy=auto_recovery_policy,
            acceptance_rules=rules,
            metadata_revision=1,
            **meta,
        )
    )
    grant.record(conn, "created")
    return {
        "job_id": job_id,
        "deployment_id": target.id,
        "revision": 1,
        "metadata_revision": 1,
    }, 201


def update_job_metadata(conn, actor, job_id: str, body: dict):
    current = conn.execute(sa.select(job).where(job.c.id == job_id).with_for_update()).one_or_none()
    if current is None:
        raise access.NotFound
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == current.deployment_id)
    ).one()
    grant = access.authorize(
        conn, actor, "job.update", current.project_id, target.environment, job_id
    )
    expected = body.get("expected_metadata_revision")
    supplied_fields = set(body) - {"expected_metadata_revision"}
    if (
        type(expected) is not int
        or expected < 1
        or not supplied_fields
        or supplied_fields - METADATA_FIELDS
    ):
        grant.record(conn, "rejected", reason="invalid_request")
        return {"error": "invalid_request"}, 400
    if expected != current.metadata_revision:
        grant.record(conn, "rejected", reason="metadata_changed")
        return {"error": "metadata_changed"}, 409
    try:
        updates = _parse_metadata(
            conn,
            current.project_id,
            target.environment,
            body,
            partial=True,
            current_owner_id=current.owner_account_id,
        )
    except _InvalidMetadata as exc:
        grant.record(conn, "rejected", reason=exc.reason)
        return {"error": exc.reason}, 400

    next_rev = current.metadata_revision + 1
    conn.execute(
        job.update()
        .where(job.c.id == job_id)
        .values(**updates, metadata_revision=next_rev)
    )
    merged = {
        "display_name": updates.get("display_name", current.display_name)
        if "display_name" in updates
        else current.display_name,
        "description": updates.get("description", current.description)
        if "description" in updates
        else current.description,
        "owner_account_id": updates.get("owner_account_id", current.owner_account_id)
        if "owner_account_id" in updates
        else current.owner_account_id,
        "tags": updates.get("tags", current.tags)
        if "tags" in updates
        else (current.tags or []),
        "source_summary": updates.get("source_summary", current.source_summary)
        if "source_summary" in updates
        else current.source_summary,
        "sink_summary": updates.get("sink_summary", current.sink_summary)
        if "sink_summary" in updates
        else current.sink_summary,
        "runbook_note": updates.get("runbook_note", current.runbook_note)
        if "runbook_note" in updates
        else current.runbook_note,
    }
    owner_obj = None
    if merged["owner_account_id"]:
        uname = conn.scalar(
            sa.select(account.c.username).where(account.c.id == merged["owner_account_id"])
        )
        active = conn.scalar(
            sa.select(member.c.account_id).where(
                member.c.project_id == current.project_id,
                member.c.environment == target.environment,
                member.c.account_id == merged["owner_account_id"],
            )
        )
        owner_obj = {
            "account_id": merged["owner_account_id"],
            "username": uname,
            "active_in_scope": active is not None,
        }
    grant.record(conn, "updated")
    return {
        "job_id": job_id,
        "metadata_revision": next_rev,
        **merged,
        "owner": owner_obj,
    }, 200


def update_job_policy(conn, actor, job_id: str, body: dict):
    current = conn.execute(sa.select(job).where(job.c.id == job_id).with_for_update()).one_or_none()
    if current is None:
        raise access.NotFound
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == current.deployment_id)
    ).one()
    grant = access.authorize(
        conn, actor, "job.update", current.project_id, target.environment, job_id
    )
    expected = body.get("expected_revision")
    supplied = set(body) - {"expected_revision"}
    allowed_policy_fields = {
        "mutex_rules",
        "resource_profile",
        "auto_recovery_policy",
        "min_records",
        "recovery_mode",
    }
    if (
        type(expected) is not int
        or expected < 1
        or not supplied
        or supplied - allowed_policy_fields
    ):
        grant.record(conn, "rejected", reason="invalid_request")
        return {"error": "invalid_request"}, 400
    if expected != current.revision:
        grant.record(conn, "rejected", reason="job_changed")
        return {"error": "job_changed"}, 409
    updates: dict = {}
    entry_obj = None
    if (
        "resource_profile" in body
        or "auto_recovery_policy" in body
        or "min_records" in body
        or "recovery_mode" in body
    ):
        rel = conn.execute(
            sa.select(release.c.manifest, release.c.framework_version).where(
                release.c.id == target.release_id
            )
        ).one_or_none()
        if rel is not None:
            try:
                parsed = parse_manifest(rel.manifest, framework_version=rel.framework_version)
                entry_obj = parsed.entries.get(current.entry)
            except ManifestError:
                entry_obj = None
    try:
        if "mutex_rules" in body:
            updates["mutex_rules"] = validate_mutex_rules(body["mutex_rules"])
        if "resource_profile" in body:
            raw_prof = body["resource_profile"]
            if raw_prof is None or raw_prof == "":
                updates["resource_profile"] = None
            else:
                try:
                    validated_prof = validate_profile_name(raw_prof)
                except ValueError as exc:
                    raise _InvalidMetadata("invalid_resource_profile") from exc
                if (
                    entry_obj is not None
                    and "browser" in entry_obj.runtime_stack
                    and "browser" not in get_profile(validated_prof).required_labels
                ):
                    raise _InvalidMetadata("invalid_resource_profile")
                updates["resource_profile"] = validated_prof
        if "recovery_mode" in body:
            raw_rm = body["recovery_mode"]
            if (
                not isinstance(raw_rm, str)
                or entry_obj is None
                or raw_rm not in ("none", *entry_obj.recovery_modes)
                or (raw_rm != "none" and not entry_obj.is_script and uses_nodes(target.readiness))
            ):
                raise _InvalidMetadata("unsupported_recovery")
            updates["recovery_mode"] = raw_rm
        eff_recovery_mode = updates.get("recovery_mode", current.recovery_mode)
        if "auto_recovery_policy" in body:
            spider_kind = entry_obj.kind if entry_obj is not None else "Spider"
            effective_rm_for_ar = (
                eff_recovery_mode
                if spider_kind == "PythonScript"
                else ("none" if uses_nodes(target.readiness) else eff_recovery_mode)
            )
            updates["auto_recovery_policy"] = validate_auto_recovery_policy(
                body["auto_recovery_policy"],
                recovery_mode=effective_rm_for_ar,
                spider_kind=spider_kind,
            )
        elif "recovery_mode" in updates and isinstance(current.auto_recovery_policy, dict):
            spider_kind = entry_obj.kind if entry_obj is not None else "Spider"
            effective_rm_for_ar = (
                eff_recovery_mode
                if spider_kind == "PythonScript"
                else ("none" if uses_nodes(target.readiness) else eff_recovery_mode)
            )
            validate_auto_recovery_policy(
                current.auto_recovery_policy,
                recovery_mode=effective_rm_for_ar,
                spider_kind=spider_kind,
            )
        if "min_records" in body:
            if entry_obj is None or entry_obj.settlement_adapter != "script.artifact_check":
                raise _InvalidMetadata("invalid_delivery_rule")
            raw_mr = body["min_records"]
            art_floors = {a.id: a.min_records for a in entry_obj.artifacts}
            next_rules = dict(current.acceptance_rules or {})
            if raw_mr is None or raw_mr == {}:
                next_rules.pop("min_records", None)
            else:
                if (
                    not isinstance(raw_mr, dict)
                    or not raw_mr.keys() <= art_floors.keys()
                    or any(
                        type(v) is not int or not art_floors[k] <= v <= 2**63 - 1
                        for k, v in raw_mr.items()
                    )
                ):
                    raise _InvalidMetadata("invalid_delivery_rule")
                next_rules["min_records"] = dict(raw_mr)
            try:
                resolve_settlement(entry_obj, target.bindings, target.readiness, next_rules)
            except UnsupportedSettlement as exc:
                raise _InvalidMetadata("invalid_delivery_rule") from exc
            updates["acceptance_rules"] = next_rules
    except _InvalidMetadata as exc:
        grant.record(conn, "rejected", reason=exc.reason)
        return {"error": exc.reason}, 400
    new_mutex = updates.get("mutex_rules", current.mutex_rules)
    new_prof = (
        updates["resource_profile"]
        if "resource_profile" in updates
        else current.resource_profile
    )
    new_auto = (
        updates["auto_recovery_policy"]
        if "auto_recovery_policy" in updates
        else current.auto_recovery_policy
    )
    new_rules = updates.get("acceptance_rules", current.acceptance_rules)
    new_recovery_mode = updates.get("recovery_mode", current.recovery_mode)
    if (
        new_mutex == current.mutex_rules
        and new_prof == current.resource_profile
        and new_auto == current.auto_recovery_policy
        and new_rules == current.acceptance_rules
        and new_recovery_mode == current.recovery_mode
    ):
        grant.record(conn, "unchanged")
        return {
            "job_id": job_id,
            "revision": current.revision,
            "mutex_rules": new_mutex,
            "resource_profile": new_prof,
            "recovery_mode": new_recovery_mode,
            "auto_recovery_policy": new_auto,
            "min_records": {
                k: str(v) for k, v in (new_rules or {}).get("min_records", {}).items()
            },
        }, 200
    next_rev = current.revision + 1
    conn.execute(
        job.update().where(job.c.id == job_id).values(**updates, revision=next_rev)
    )
    grant.record(conn, "policy_updated")
    return {
        "job_id": job_id,
        "revision": next_rev,
        "mutex_rules": new_mutex,
        "resource_profile": new_prof,
        "recovery_mode": new_recovery_mode,
        "auto_recovery_policy": new_auto,
        "min_records": {
            k: str(v) for k, v in (new_rules or {}).get("min_records", {}).items()
        },
    }, 200


def cancel_pending_trigger(conn, actor, job_id: str):
    current = conn.execute(sa.select(job).where(job.c.id == job_id).with_for_update()).one_or_none()
    if current is None:
        raise access.NotFound
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == current.deployment_id)
    ).one()
    grant = access.authorize(
        conn, actor, "run.stop", current.project_id, target.environment, job_id
    )
    pt = pending_trigger.c
    row = conn.execute(
        sa.select(pending_trigger)
        .where(pt.active_slot == job_id, pt.environment == target.environment)
        .with_for_update()
    ).one_or_none()
    if row is None:
        grant.record(conn, "no_pending")
        return {"job_id": job_id, "cancelled": False}, 200
    now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
    conn.execute(
        pending_trigger.update()
        .where(pt.id == row.id)
        .values(
            state="CANCELLED",
            active_slot=None,
            abort_reason="cancelled_by_operator",
            updated_at=now,
        )
    )
    grant.record(conn, "pending_cancelled")
    return {
        "job_id": job_id,
        "cancelled": True,
        "pending_trigger_id": row.id,
        "previous_state": row.state,
    }, 200


def _view(values):
    return {
        **values,
        "kind": values.get("kind") or "cron",
        "run_at": utc_text(values["run_at"]) if values.get("run_at") else None,
        "next_at": utc_text(values["next_at"]) if values.get("next_at") else None,
    }


def _save(conn, current, target, grant, plan, body):
    expected = body.get("expected_revision")
    if type(expected) is not int or expected < 0:
        raise InvalidSchedule("invalid_revision")
    if expected != (plan.revision if plan else 0):
        grant.record(conn, "rejected", reason="schedule_changed")
        return {"error": "schedule_changed"}, 409

    if (
        plan
        and {"expected_revision", "enabled"} <= body.keys()
        and not (body.keys() - {"expected_revision", "enabled", "pause_reason"})
    ):
        spec = ScheduleSpec.from_row(plan)
        window = plan.catch_up_minutes
    else:
        allowed_keys = {
            "expected_revision",
            "kind",
            "cron",
            "interval_seconds",
            "interval_mode",
            "run_at",
            "timezone",
            "enabled",
            "catch_up_minutes",
            "pause_reason",
        }
        if body.keys() - allowed_keys:
            raise InvalidSchedule("invalid_request")
        spec = ScheduleSpec.from_payload(body)
        default_window = 0 if spec.kind == "date" else 30
        window = body.get(
            "catch_up_minutes",
            plan.catch_up_minutes
            if (plan and (getattr(plan, "kind", "cron") == spec.kind))
            else default_window,
        )
    enabled = body.get("enabled", plan.enabled if plan else True)
    min_window = 0 if spec.kind == "date" else 1
    if type(window) is not int or not min_window <= window <= 2_147_483_647:
        raise InvalidSchedule("invalid_window")
    if type(enabled) is not bool:
        raise InvalidSchedule("invalid_request")
    if "pause_reason" in body:
        try:
            pause_reason = _clean_single_line(body["pause_reason"], 256)
        except _InvalidMetadata as exc:
            raise InvalidSchedule("invalid_request") from exc
        if enabled and pause_reason is not None:
            raise InvalidSchedule("invalid_request")
    else:
        pause_reason = None if enabled else (plan.pause_reason if plan else None)
    if enabled:
        pause_reason = None
    # 重复启用不能跳过已经到期、尚未处理的时刻。
    if plan and (
        spec.kind,
        spec.cron,
        spec.interval_seconds,
        spec.interval_mode,
        spec.run_at,
        spec.timezone,
        window,
        enabled,
        pause_reason,
    ) == (
        getattr(plan, "kind", None) or "cron",
        plan.cron,
        getattr(plan, "interval_seconds", None),
        getattr(plan, "interval_mode", None),
        getattr(plan, "run_at", None),
        plan.timezone,
        plan.catch_up_minutes,
        plan.enabled,
        plan.pause_reason,
    ):
        grant.record(conn, "unchanged")
        return _view(dict(plan._mapping)), 200
    now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
    first = spec.first_after(now) if enabled else None
    values = {
        "id": plan.id if plan else f"sch_{uuid4().hex}",
        "job_id": current.id,
        "revision": expected + 1,
        "environment": target.environment,
        "kind": spec.kind,
        "cron": spec.cron,
        "interval_seconds": spec.interval_seconds,
        "interval_mode": spec.interval_mode,
        "run_at": spec.run_at,
        "timezone": spec.timezone,
        "catch_up_minutes": window,
        "enabled": enabled,
        "pause_reason": pause_reason,
        "next_at": first,
        "last_trigger_id": plan.last_trigger_id if plan else None,
    }
    if plan:
        conn.execute(schedule.update().where(schedule.c.id == plan.id).values(**values))
    else:
        conn.execute(schedule.insert().values(**values))
    grant.record(conn, "saved" if enabled else "paused")
    return _view(values), 200


def manage(conn, actor, action, job_id, body):
    query = sa.select(job).where(job.c.id == job_id)
    if action == "schedule.write":
        query = query.with_for_update()
    current = conn.execute(query).one_or_none()
    if not current:
        raise access.NotFound
    target = conn.execute(
        sa.select(deployment).where(deployment.c.id == current.deployment_id)
    ).one()
    grant = access.authorize(conn, actor, action, current.project_id, target.environment, job_id)
    try:
        if action == "schedule.preview":
            preview_keys = {
                "kind",
                "cron",
                "interval_seconds",
                "interval_mode",
                "run_at",
                "timezone",
                "catch_up_minutes",
            }
            if not body or body.keys() - preview_keys:
                raise InvalidSchedule("invalid_request")
            spec = ScheduleSpec.from_payload(body)
            preview_window = body.get("catch_up_minutes")
            if preview_window is not None:
                min_w = 0 if spec.kind == "date" else 1
                if type(preview_window) is not int or not min_w <= preview_window <= 2_147_483_647:
                    raise InvalidSchedule("invalid_window")
            now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
            preview_data = spec.preview(now, catch_up_minutes=preview_window)
            grant.record(conn, "previewed")
            return {"as_of": utc_text(now), "kind": spec.kind, **preview_data}, 200

        query = sa.select(schedule).where(schedule.c.job_id == job_id)
        if action == "schedule.write":
            query = query.with_for_update()
        plan = conn.execute(query).one_or_none()
        if plan and plan.environment != target.environment:
            raise access.NotFound
        if action == "schedule.read":
            if not plan:
                raise access.NotFound
            grant.record(conn, "read")
            return _view(dict(plan._mapping)), 200
        return _save(conn, current, target, grant, plan, body)
    except InvalidSchedule as exc:
        grant.record(conn, "rejected", reason=str(exc))
        return {"error": str(exc)}, 400


MAX_BATCH_SCHEDULE_JOBS = 50


def batch_toggle_schedules(conn, actor, project_id: str, body: dict):
    """受控批量暂停/恢复项目环境内指定作业的定时计划。

    并发与安全不变量：
    1. 严格按 `job_id` 升序加锁（`FOR UPDATE`），防止并发批量运维产生 InnoDB 死锁。
    2. 越权或不属于 `(project_id, environment)` 的作业统一返回 `skipped (not_in_scope)`，防跨项目探测。
    3. 逐条记录 `schedule.write` 审计日志，单条冲突或过期单次计划不阻塞其余合法作业收敛。
    """
    required = {"environment", "enabled", "job_ids"}
    optional = {"pause_reason", "expected_revisions"}
    if not required <= body.keys() or body.keys() - required - optional:
        return {"error": "invalid_request"}, 400
    raw_env = body.get("environment")
    enabled = body.get("enabled")
    raw_job_ids = body.get("job_ids")
    if (
        not isinstance(raw_env, str)
        or not access.VALID_NAME.fullmatch(raw_env)
        or type(enabled) is not bool
        or not isinstance(raw_job_ids, list)
        or not 1 <= len(raw_job_ids) <= MAX_BATCH_SCHEDULE_JOBS
        or any(not isinstance(jid, str) or not access.VALID_NAME.fullmatch(jid) for jid in raw_job_ids)
    ):
        return {"error": "invalid_request"}, 400

    pause_reason = None
    if "pause_reason" in body:
        try:
            pause_reason = _clean_single_line(body["pause_reason"], 256)
        except _InvalidMetadata:
            return {"error": "invalid_request"}, 400
        if enabled and pause_reason is not None:
            return {"error": "invalid_request"}, 400

    expected_revs: dict[str, int] = {}
    if "expected_revisions" in body and body["expected_revisions"] is not None:
        raw_revs = body["expected_revisions"]
        if not isinstance(raw_revs, dict) or len(raw_revs) > MAX_BATCH_SCHEDULE_JOBS:
            return {"error": "invalid_request"}, 400
        for k, v in raw_revs.items():
            if not isinstance(k, str) or not access.VALID_NAME.fullmatch(k) or type(v) is not int or v < 0:
                return {"error": "invalid_request"}, 400
            expected_revs[k] = v

    environment = access.known_environment(conn, project_id, raw_env)
    # 作用域写权限校验（operator 或 test 环境 developer）
    scope_grant = access.authorize(conn, actor, "schedule.write", project_id, environment, project_id)

    # 去重后按 job_id 升序加锁，消除并发批处理死锁风险
    unique_ids = sorted(set(raw_job_ids))
    now = conn.scalar(sa.select(sa.func.utc_timestamp(6)))

    results: list[dict] = []
    counts = {"requested": len(unique_ids), "updated": 0, "unchanged": 0, "skipped": 0, "conflict": 0}

    for jid in unique_ids:
        # 先无锁校验不可变的 job.project_id，不属于当前项目直接跳过，杜绝跨项目行锁争用
        owner_proj = conn.scalar(sa.select(job.c.project_id).where(job.c.id == jid))
        if owner_proj != project_id:
            counts["skipped"] += 1
            results.append({"job_id": jid, "status": "skipped", "reason": "not_in_scope"})
            continue

        # 仅锁定 job 行（绝不对 deployment 加 FOR UPDATE，保持与 deployment.activate / manage 一致的锁序）
        jrow = conn.execute(
            sa.select(job.c.id, job.c.project_id, job.c.deployment_id)
            .where(job.c.id == jid, job.c.project_id == project_id)
            .with_for_update()
        ).one_or_none()
        if jrow is None:
            counts["skipped"] += 1
            results.append({"job_id": jid, "status": "skipped", "reason": "not_in_scope"})
            continue

        dep_env = conn.scalar(
            sa.select(deployment.c.environment).where(deployment.c.id == jrow.deployment_id)
        )
        if dep_env != environment:
            counts["skipped"] += 1
            results.append({"job_id": jid, "status": "skipped", "reason": "not_in_scope"})
            continue

        job_grant = access.Grant(actor, "schedule.write", project_id, environment, jid, scope_grant.role)
        plan = conn.execute(
            sa.select(schedule)
            .where(schedule.c.job_id == jid, schedule.c.environment == environment)
            .with_for_update()
        ).one_or_none()
        if plan is None:
            counts["skipped"] += 1
            results.append({"job_id": jid, "status": "skipped", "reason": "no_schedule"})
            continue

        if jid in expected_revs and plan.revision != expected_revs[jid]:
            counts["conflict"] += 1
            job_grant.record(conn, "rejected", reason="schedule_changed")
            results.append(
                {
                    "job_id": jid,
                    "status": "conflict",
                    "reason": "schedule_changed",
                    "current_revision": int(plan.revision),
                }
            )
            continue

        target_reason = None if enabled else (
            pause_reason if "pause_reason" in body else plan.pause_reason
        )
        if bool(plan.enabled) == enabled and plan.pause_reason == target_reason:
            counts["unchanged"] += 1
            job_grant.record(conn, "unchanged")
            results.append(
                {
                    "job_id": jid,
                    "status": "unchanged",
                    "revision": int(plan.revision),
                    "next_at": utc_text(plan.next_at) if plan.next_at else None,
                    "pause_reason": plan.pause_reason,
                }
            )
            continue

        try:
            spec = ScheduleSpec.from_row(plan)
            next_at = spec.first_after(now) if enabled else None
        except InvalidSchedule as exc:
            counts["skipped"] += 1
            job_grant.record(conn, "rejected", reason=str(exc))
            results.append({"job_id": jid, "status": "skipped", "reason": str(exc)})
            continue

        new_revision = int(plan.revision) + 1
        conn.execute(
            schedule.update()
            .where(schedule.c.id == plan.id)
            .values(
                revision=new_revision,
                enabled=enabled,
                pause_reason=target_reason,
                next_at=next_at,
            )
        )
        job_grant.record(conn, "saved" if enabled else "paused")
        counts["updated"] += 1
        results.append(
            {
                "job_id": jid,
                "status": "updated",
                "revision": new_revision,
                "next_at": utc_text(next_at) if next_at else None,
                "pause_reason": target_reason,
            }
        )

    scope_grant.record(
        conn,
        f"batch_{'resume' if enabled else 'pause'}:{counts['updated']}/{counts['requested']}",
    )
    return {
        "project_id": project_id,
        "environment": environment,
        "enabled": enabled,
        "summary": counts,
        "results": results,
    }, 200

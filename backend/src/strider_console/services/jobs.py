"""作业页的只读投影。作业看当前部署，历史触发看当次决定冻结的范围。"""

import sqlalchemy as sa

from strider_console.manifest import ManifestError, available_recovery_modes, parse_manifest
from strider_console.profiles import DEFAULT_PROFILE_NAME, get_profile
from strider_console.reason_codes import reason_info
from strider_console.models import (
    account,
    crawl_run,
    deployment,
    deployment_default,
    execution,
    job,
    member,
    pending_trigger,
    release,
    resource_claim,
    schedule,
    trigger_record,
)
from strider_console.scheduler.cron import utc_text
from strider_console.services import access, history
from strider_console.services.pending import latest_start, selected_id
from strider_console.services.resources import NotReady, job_slot
from strider_console.services.settlement import (
    UnsupportedSettlement,
    entry_script_contract,
    entry_sink_targets,
    expected_script_contract,
    resolve_settlement,
)
from strider_console.services.stops import TERMINAL
from strider_console.services.snapshots import request_digest
from strider_console.services.triggers import verified_entries


def _readiness_diagnostics(conn, target) -> list[dict]:
    """Return bounded, entry-level reasons for a deployment that cannot create a job."""
    readiness = target.readiness if isinstance(target.readiness, dict) else {}
    diagnostics: list[dict] = []
    try:
        version = conn.execute(sa.select(release).where(release.c.id == target.release_id)).one()
        manifest = parse_manifest(version.manifest, framework_version=version.framework_version)
    except (ManifestError, sa.exc.NoResultFound):
        info = reason_info("manifest_invalid")
        return [
            {
                "name": "<deployment>",
                "stage": info["stage"],
                "reason": "manifest_invalid",
                "next_action": info["next_action"],
            }
        ]

    base_reason = None
    if readiness.get("ready") is not True:
        base_reason = "deployment_not_ready"
    elif not readiness.get("identity"):
        base_reason = "identity_missing"
    elif not isinstance(version.validation, dict) or version.validation.get("verified") is not True:
        base_reason = "release_unverified"

    try:
        verified = verified_entries(conn, target)
    except NotReady:
        verified = {}
    registry = version.registry if isinstance(version.registry, dict) else {}
    reported_entries = readiness.get("entries") if isinstance(readiness.get("entries"), dict) else {}
    for name, entry in manifest.entries.items():
        reason = base_reason
        if reason is None and name in verified:
            continue
        if reason is None and registry.get(name) != entry.factory and not entry.is_script:
            reason = "registry_mismatch"
        if reason is None and entry.is_script:
            if reported_entries.get(name) != entry.kind:
                reason = "entry_kind_mismatch"
            elif expected_script_contract(entry) != entry_script_contract(readiness, name):
                reason = "script_contract_mismatch"
        if reason is None:
            reason = "entry_not_ready"
        info = reason_info(reason)
        diagnostics.append(
            {
                "name": name,
                "kind": entry.kind,
                "stage": info["stage"],
                "reason": reason,
                "next_action": info["next_action"],
            }
        )
    return diagnostics[:50]


def _creation(conn, project_id, environment):
    pointer = deployment_default.c
    current = conn.execute(
        sa.select(deployment_default).where(
            pointer.project_id == project_id, pointer.environment == environment
        )
    ).one_or_none()
    if not current:
        return {"reason": "no_default"}
    target = conn.execute(
        sa.select(deployment).where(
            deployment.c.id == current.deployment_id,
            deployment.c.project_id == project_id,
            deployment.c.environment == environment,
        )
    ).one_or_none()
    if not target:
        info = reason_info("deployment_missing")
        return {
            "reason": "entry_not_ready",
            "diagnostics": [
                {
                    "name": "<deployment>",
                    "stage": info["stage"],
                    "reason": "deployment_missing",
                    "next_action": info["next_action"],
                }
            ],
        }
    try:
        entries = verified_entries(conn, target)
    except NotReady:
        return {"reason": "entry_not_ready", "diagnostics": _readiness_diagnostics(conn, target)}
    settleable = []
    sink_ids = set()
    for entry in entries.values():
        try:
            settled = resolve_settlement(entry, target.bindings, target.readiness)
        except UnsupportedSettlement:
            continue
        targets = {} if entry.is_script else (entry_sink_targets(target.readiness, entry.name) or {})
        sink_ids.update(targets)
        session_meta = None
        if (
            entry.capabilities.session_mode == "shared_ref"
            and entry.capabilities.session_ref
            and isinstance(target.readiness.get("session_bindings"), dict)
            and isinstance(
                target.readiness["session_bindings"].get(entry.capabilities.session_ref), dict
            )
        ):
            session_meta = {
                "ref": entry.capabilities.session_ref,
                "restore_strategy": entry.capabilities.session_restore_strategy,
                **target.readiness["session_bindings"][entry.capabilities.session_ref],
            }
        settleable.append(
            {
                "name": entry.name,
                "kind": entry.kind,
                "runner_type": entry.runner_type,
                "runtime_stack": entry.runtime_stack,
                "settlement_adapter": settled["adapter_id"],
                "capabilities": entry.capabilities.as_dict(),
                **({"session_binding": session_meta} if session_meta is not None else {}),
                **(
                    {"artifacts": [a.as_dict() for a in entry.artifacts]}
                    if entry.artifacts
                    else {}
                ),
                **(
                    {"script_log_mode": entry.script.log_mode}
                    if entry.script is not None
                    else {}
                ),
                "recovery_modes": list(available_recovery_modes(entry, target.readiness)),
                "default_resource_profile": entry.resource_profile or DEFAULT_PROFILE_NAME,
                "sink_ids": sorted(targets),
                "parameters": {key: rule.to_schema() for key, rule in entry.properties.items()},
            }
        )
    if not settleable:
        return {"reason": "entry_not_ready", "diagnostics": _readiness_diagnostics(conn, target)}
    return {
        "deployment_id": target.id,
        "default_revision": current.revision,
        "sink_ids": sorted(sink_ids),
        **(
            {"runtime_attestation": target.readiness["runtime_attestation"]}
            if isinstance(target.readiness.get("runtime_attestation"), dict)
            else {}
        ),
        "entries": settleable,
    }


def _recent(conn, project_id, environment, job_id):
    t = trigger_record.c
    records = conn.execute(
        sa.select(t.id, t.source, t.decision, t.reason, t.created_at, t.scheduled_at, t.response)
        .where(
            t.job_id == job_id,
            t.response["project_id"].as_string() == project_id,
            t.response["environment"].as_string() == environment,
        )
        .order_by(t.created_at.desc(), t.id.desc())
        .limit(10)
    )
    return [
        {
            "trigger_id": row.id,
            "source": row.source,
            "decision": row.decision,
            "reason": row.reason,
            "created_at": utc_text(row.created_at),
            "scheduled_at": utc_text(row.scheduled_at) if row.scheduled_at else None,
            "crawl_run_id": row.response["crawl_run_id"],
            # 原始 blocked_by 可指向其他范围，只读取受理时已经脱敏的响应。
            "blocked_by": row.response.get("blocked_by"),
            **(
                {"capacity_detail": row.response["capacity_detail"]}
                if isinstance(row.response.get("capacity_detail"), dict)
                else {}
            ),
        }
        for row in records
    ]


def _run_snapshots(
    conn, project_id: str, environment: str, job_ids: list[str], role: str
) -> tuple[dict[str, dict], dict[str, dict], dict[str, dict]]:
    if not job_ids:
        return {}, {}, {}
    slot_to_job = {job_slot(jid): jid for jid in job_ids}
    active_by_job: dict[str, str] = {}
    for rkey, run_id in conn.execute(
        sa.select(resource_claim.c.resource_key, resource_claim.c.crawl_run_id).where(
            resource_claim.c.resource_key.in_(list(slot_to_job)),
            resource_claim.c.crawl_run_id.is_not(None),
        )
    ):
        active_by_job[slot_to_job[rkey]] = run_id

    t, cr = trigger_record.c, crawl_run.c
    ranked = (
        sa.select(
            t.job_id.label("job_id"),
            cr.id.label("run_id"),
            sa.func.row_number()
            .over(partition_by=t.job_id, order_by=[t.created_at.desc(), t.id.desc()])
            .label("rn"),
        )
        .select_from(trigger_record.join(crawl_run, cr.trigger_id == t.id))
        .where(
            t.job_id.in_(job_ids),
            t.decision == "ACCEPTED",
            history.is_formal_run_clause(t, cr),
            cr.project_id == project_id,
            cr.environment == environment,
        )
        .subquery()
    )
    last_by_job: dict[str, str] = dict(
        conn.execute(
            sa.select(ranked.c.job_id, ranked.c.run_id).where(ranked.c.rn == 1)
        )
        .tuples()
        .all()
    )

    ranked_dry = (
        sa.select(
            t.job_id.label("job_id"),
            cr.id.label("run_id"),
            sa.func.row_number()
            .over(partition_by=t.job_id, order_by=[t.created_at.desc(), t.id.desc()])
            .label("rn"),
        )
        .select_from(trigger_record.join(crawl_run, cr.trigger_id == t.id))
        .where(
            t.job_id.in_(job_ids),
            t.decision == "ACCEPTED",
            history.is_dry_run_clause(t, cr),
            cr.project_id == project_id,
            cr.environment == environment,
        )
        .subquery()
    )
    last_dry_by_job: dict[str, str] = dict(
        conn.execute(
            sa.select(ranked_dry.c.job_id, ranked_dry.c.run_id).where(ranked_dry.c.rn == 1)
        )
        .tuples()
        .all()
    )

    needed_ids = set(active_by_job.values()) | set(last_by_job.values()) | set(last_dry_by_job.values())
    if not needed_ids:
        return {}, {}, {}
    projected: dict[str, dict] = {}
    coop_run_ids: set[str] = set()
    for row in conn.execute(
        history.projection().where(
            crawl_run.c.id.in_(needed_ids),
            crawl_run.c.project_id == project_id,
            crawl_run.c.environment == environment,
        )
    ):
        item = history.summary(row, role)
        projected[row.id] = item
        if "members" in row.snapshot:
            coop_run_ids.add(row.id)

    coop_counts: dict[str, dict] = {}
    if coop_run_ids:
        ex = execution.c
        for row in conn.execute(
            sa.select(ex.crawl_run_id, ex.control_status, ex.exit_status).where(
                ex.crawl_run_id.in_(coop_run_ids), ~ex.superseded
            )
        ):
            stat = coop_counts.setdefault(
                row.crawl_run_id, {"total": 0, "active": 0, "failed": 0, "succeeded": 0}
            )
            stat["total"] += 1
            if row.exit_status != "NOT_STARTED" and row.control_status not in TERMINAL:
                stat["active"] += 1
            if row.control_status == "failed":
                stat["failed"] += 1
            elif row.control_status == "succeeded":
                stat["succeeded"] += 1

    active_runs: dict[str, dict] = {}
    for jid, rid in active_by_job.items():
        if rid not in projected:
            continue
        s = projected[rid]
        active_runs[jid] = {
            "crawl_run_id": rid,
            "is_dry_run": bool(s.get("is_dry_run")),
            "control_status": s["control_status"],
            "desired_state": s["desired_state"],
            "exit_status": s["exit_status"],
            "evidence_status": s["evidence_status"],
            "acceptance_status": s["acceptance_status"],
            "freshness": s["freshness"],
            "created_at": s["created_at"],
            "actions": s["actions"],
            **({"cooperation": coop_counts[rid]} if rid in coop_counts else {}),
        }

    last_runs: dict[str, dict] = {}
    for jid, rid in last_by_job.items():
        if rid not in projected:
            continue
        s = projected[rid]
        last_runs[jid] = {
            "crawl_run_id": rid,
            "control_status": s["control_status"],
            "exit_status": s["exit_status"],
            "acceptance_status": s["acceptance_status"],
            "created_at": s["created_at"],
        }
    last_dry_runs: dict[str, dict] = {}
    for jid, rid in last_dry_by_job.items():
        if rid not in projected:
            continue
        s = projected[rid]
        last_dry_runs[jid] = {
            "crawl_run_id": rid,
            "control_status": s["control_status"],
            "exit_status": s["exit_status"],
            "acceptance_status": s["acceptance_status"],
            "created_at": s["created_at"],
        }
    return active_runs, last_runs, last_dry_runs


def _recent_dry_runs(conn, project_id: str, environment: str, job_id: str, role: str, *, limit: int = 5) -> list[dict]:
    """读取当前选中作业最近 5 次受控样本试运行（含冻结参数与业务汇总），供对比与一键转正式执行。"""
    from strider_console.models import run_business_metrics

    tr = trigger_record.c
    cr = crawl_run.c
    ids = conn.scalars(
        sa.select(cr.id)
        .select_from(crawl_run.join(trigger_record, cr.trigger_id == tr.id))
        .where(
            tr.job_id == job_id,
            tr.decision == "ACCEPTED",
            history.is_dry_run_clause(tr, cr),
            cr.project_id == project_id,
            cr.environment == environment,
        )
        .order_by(cr.created_at.desc(), cr.id.desc())
        .limit(limit)
    ).all()
    if not ids:
        return []

    rbm = run_business_metrics.c
    metrics_by_run = {
        row.crawl_run_id: row
        for row in conn.execute(
            sa.select(
                rbm.crawl_run_id,
                rbm.duration_seconds,
                rbm.script_processed,
                rbm.script_written,
                rbm.script_errors,
                rbm.current_stage,
            ).where(rbm.crawl_run_id.in_(ids))
        ).all()
    }
    by_id: dict[str, dict] = {}
    for row in conn.execute(
        history.projection().where(
            cr.id.in_(ids),
            cr.project_id == project_id,
            cr.environment == environment,
        )
    ):
        s = history.summary(row, role)
        snap = row.snapshot if isinstance(row.snapshot, dict) else {}
        m = metrics_by_run.get(row.id)
        by_id[row.id] = {
            "crawl_run_id": row.id,
            "created_at": s["created_at"],
            "control_status": s["control_status"],
            "exit_status": s["exit_status"],
            "exit_code": s["exit_code"],
            "acceptance_status": s["acceptance_status"],
            "parameters": dict(snap.get("parameters") or {}),
            **(
                {"dry_run_options": snap["dry_run_options"]}
                if isinstance(snap.get("dry_run_options"), dict)
                else {}
            ),
            "duration_seconds": m.duration_seconds if m is not None else None,
            "script_processed": m.script_processed if m is not None else None,
            "script_written": m.script_written if m is not None else None,
            "script_errors": m.script_errors if m is not None else None,
            "current_stage": m.current_stage if m is not None else None,
        }
    return [by_id[rid] for rid in ids if rid in by_id]


def _jobs(conn, project_id, environment, role):
    d, j, r, s = deployment.c, job.c, release.c, schedule.c
    rows = conn.execute(
        sa.select(
            j.id,
            j.entry,
            j.recovery_mode,
            j.resource_profile,
            j.auto_recovery_policy,
            j.deployment_id,
            j.parameters,
            j.mutex_rules,
            j.revision,
            j.acceptance_rules,
            j.display_name,
            j.description,
            j.owner_account_id,
            j.tags,
            j.source_summary,
            j.sink_summary,
            j.runbook_note,
            j.metadata_revision,
            d.readiness.label("deployment_readiness"),
            r.id.label("release_id"),
            r.manifest,
            r.framework_version,
            s.revision.label("schedule_revision"),
            s.kind.label("schedule_kind"),
            s.enabled,
            s.cron,
            s.interval_seconds,
            s.interval_mode,
            s.run_at,
            s.timezone,
            s.catch_up_minutes,
            s.pause_reason,
            s.next_at,
        )
        .select_from(
            job.join(deployment).join(release).outerjoin(
                schedule, sa.and_(s.job_id == j.id, s.environment == environment)
            )
        )
        .where(j.project_id == project_id, d.environment == environment)
        .order_by(j.created_at.desc(), j.id)
    ).all()

    job_ids = [row.id for row in rows]
    owner_ids = {row.owner_account_id for row in rows if row.owner_account_id}
    owner_names: dict[str, str] = {}
    active_owners: set[str] = set()
    if owner_ids:
        owner_names = dict(
            conn.execute(
                sa.select(account.c.id, account.c.username).where(account.c.id.in_(owner_ids))
            )
            .tuples()
            .all()
        )
        active_owners = set(
            conn.scalars(
                sa.select(member.c.account_id).where(
                    member.c.project_id == project_id,
                    member.c.environment == environment,
                    member.c.account_id.in_(owner_ids),
                )
            ).all()
        )

    active_runs, last_runs, last_dry_runs = _run_snapshots(
        conn, project_id, environment, job_ids, role
    )

    pending_by_job: dict[str, dict] = {}
    if job_ids:
        pt = pending_trigger.c
        tr = trigger_record.c
        for prow in conn.execute(
            sa.select(pending_trigger, tr.scheduled_at, tr.response)
            .outerjoin(trigger_record, tr.id == sa.func.coalesce(pt.selected_trigger_id, pt.origin_trigger_id))
            .where(pt.active_slot.in_(job_ids), pt.environment == environment)
        ):
            deadline = prow.deadline_at
            plan = (prow.response or {}).get("schedule")
            if selected_id(prow) and prow.source == "schedule" and prow.scheduled_at and plan:
                deadline = min(deadline, latest_start(prow.scheduled_at, plan))
            pending_by_job[prow.job_id] = {
                "id": prow.id,
                "mode": prow.mode,
                "state": prow.state,
                "source": prow.source,
                "caller": prow.caller,
                "origin_trigger_id": prow.origin_trigger_id,
                "selected_trigger_id": selected_id(prow),
                "promoted_trigger_id": prow.promoted_trigger_id,
                "promoted_run_id": prow.promoted_run_id,
                "parameter_digest": request_digest(
                    {"pending_id": prow.id, "parameters": prow.supplied_parameters}
                ),
                "parameter_keys": sorted(prow.supplied_parameters)
                if isinstance(prow.supplied_parameters, dict)
                else [],
                "target_run_id": prow.target_run_id,
                "coalesced_count": prow.coalesced_count,
                "deadline_at": utc_text(deadline),
                "created_at": utc_text(prow.created_at),
            }

    schemas = {}
    for row in rows:
        parameter_schema = None
        manifest_profile = None
        entry_kind = None
        runner_type = None
        runtime_stack = None
        settlement_adapter = None
        artifacts = None
        session_binding = None
        capabilities = None
        modes: list[str] = []
        dep_readiness = row.deployment_readiness if isinstance(row.deployment_readiness, dict) else {}
        runtime_attestation = (
            dep_readiness["runtime_attestation"]
            if isinstance(dep_readiness.get("runtime_attestation"), dict)
            else None
        )
        try:
            if row.release_id not in schemas:
                schemas[row.release_id] = parse_manifest(
                    row.manifest, framework_version=row.framework_version
                ).spiders
            entry_obj = schemas[row.release_id][row.entry]
            parameters = entry_obj.resolve(row.parameters)
            parameter_schema = {k: rule.to_schema() for k, rule in entry_obj.properties.items()}
            manifest_profile = entry_obj.resource_profile
            entry_kind = entry_obj.kind
            runner_type = entry_obj.runner_type
            runtime_stack = entry_obj.runtime_stack
            settlement_adapter = entry_obj.settlement_adapter
            capabilities = entry_obj.capabilities.as_dict()
            modes = list(available_recovery_modes(entry_obj, dep_readiness))
            if entry_obj.artifacts:
                artifacts = [a.as_dict() for a in entry_obj.artifacts]
            if (
                entry_obj.capabilities.session_mode == "shared_ref"
                and entry_obj.capabilities.session_ref
                and isinstance(dep_readiness.get("session_bindings"), dict)
                and isinstance(
                    dep_readiness["session_bindings"].get(entry_obj.capabilities.session_ref), dict
                )
            ):
                session_binding = {
                    "ref": entry_obj.capabilities.session_ref,
                    "restore_strategy": entry_obj.capabilities.session_restore_strategy,
                    **dep_readiness["session_bindings"][entry_obj.capabilities.session_ref],
                }
        except (KeyError, ManifestError):
            # 历史部署可能已不符合当前清单；仍能查看与暂停，不退回原始参数。
            parameters = None
        effective_profile_name = row.resource_profile or manifest_profile or DEFAULT_PROFILE_NAME
        try:
            effective_profile = get_profile(effective_profile_name).to_dict()
        except ValueError:
            effective_profile = get_profile(None).to_dict()
        yield {
            "job_id": row.id,
            "revision": row.revision,
            "metadata_revision": row.metadata_revision,
            "deployment_id": row.deployment_id,
            "entry": row.entry,
            **({"entry_kind": entry_kind} if entry_kind is not None else {}),
            **({"runner_type": runner_type} if runner_type is not None else {}),
            **({"runtime_stack": runtime_stack} if runtime_stack is not None else {}),
            **({"settlement_adapter": settlement_adapter} if settlement_adapter is not None else {}),
            **({"capabilities": capabilities} if capabilities is not None else {}),
            "recovery_modes": modes,
            **({"artifacts": artifacts} if artifacts is not None else {}),
            **({"session_binding": session_binding} if session_binding is not None else {}),
            **(
                {"runtime_attestation": runtime_attestation}
                if runtime_attestation is not None
                else {}
            ),
            "display_name": row.display_name,
            "description": row.description,
            "owner_account_id": row.owner_account_id,
            "owner": (
                {
                    "account_id": row.owner_account_id,
                    "username": owner_names.get(row.owner_account_id),
                    "active_in_scope": row.owner_account_id in active_owners,
                }
                if row.owner_account_id
                else None
            ),
            "tags": list(row.tags) if isinstance(row.tags, list) else [],
            "source_summary": row.source_summary,
            "sink_summary": row.sink_summary,
            "runbook_note": row.runbook_note,
            "recovery_mode": row.recovery_mode,
            "resource_profile": row.resource_profile,
            "effective_resource_profile": effective_profile,
            "auto_recovery_policy": row.auto_recovery_policy,
            "mutex_rules": row.mutex_rules if isinstance(row.mutex_rules, dict) else {"overlap": "SKIP"},
            "parameters": parameters,
            "parameter_schema": parameter_schema,
            "min_inserted": {
                key: str(value) for key, value in row.acceptance_rules.get("min_inserted", {}).items()
            },
            "min_records": {
                key: str(value) for key, value in row.acceptance_rules.get("min_records", {}).items()
            },
            "schedule": None if row.schedule_revision is None else {
                "revision": row.schedule_revision,
                "kind": row.schedule_kind or "cron",
                "enabled": row.enabled,
                "cron": row.cron,
                "interval_seconds": row.interval_seconds,
                "interval_mode": row.interval_mode,
                "run_at": utc_text(row.run_at) if row.run_at else None,
                "timezone": row.timezone,
                "catch_up_minutes": row.catch_up_minutes,
                "pause_reason": row.pause_reason,
                "next_at": utc_text(row.next_at) if row.next_at else None,
            },
            "active_run": active_runs.get(row.id),
            "last_run": last_runs.get(row.id),
            "last_dry_run": last_dry_runs.get(row.id),
            "pending_trigger": pending_by_job.get(row.id),
        }


def page(conn, actor, project_id, environment, selected):
    grant = access.authorize(conn, actor, "job.list", project_id, environment, project_id)
    jobs = list(_jobs(conn, project_id, environment, grant.role))
    if selected is not None and not any(item["job_id"] == selected for item in jobs):
        raise access.NotFound
    if not selected and jobs:
        selected = jobs[0]["job_id"]
    result = {
        "role": grant.role,
        "can_start": access.permits(grant.role, environment, "run.start"),
        "can_stop": access.permits(grant.role, environment, "run.stop"),
        "can_schedule": access.permits(grant.role, environment, "schedule.write"),
        "can_edit_metadata": access.permits(grant.role, environment, "job.update"),
        "creation": (
            _creation(conn, project_id, environment)
            if access.permits(grant.role, environment, "job.create")
            else None
        ),
        "jobs": jobs,
        "selected_job_id": selected,
        "recent": _recent(conn, project_id, environment, selected) if selected else [],
        "recent_dry_runs": (
            _recent_dry_runs(conn, project_id, environment, selected, grant.role) if selected else []
        ),
    }
    grant.record(conn, "read")
    return result

"""受控共享会话池只读状态聚合服务（零外部 I/O、零明文凭据/Cookie、纯 MySQL 权威事实）。

安全不变量：
1. 严守控制面零明文凭据边界：本模块仅聚合部署绑定元信息、`resource_claim` 独占会话锁、`alert_state`
   人工介入告警及 `run_business_metrics` 脱敏计数，绝不读取外部 Redis/文件会话存储，也绝不接触 Cookie/Token。
2. 严格按 `(project_id, environment)` 权限范围过滤与解析 `session_slot` 锁键，杜绝跨项目或跨环境信息泄漏。
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import sqlalchemy as sa

from strider_console.manifest import ManifestError, parse_manifest
from strider_console.models import (
    alert_state,
    crawl_run,
    deployment,
    execution,
    job,
    release,
    resource_claim,
    run_business_metrics,
)
from strider_console.services import access, resources
from strider_console.services.history import utc_text

_RECENT_WINDOW_DAYS = 7
_LONG_LOCK_SECONDS = 3600


def _to_naive_utc(dt: datetime | None) -> datetime:
    if dt is None:
        return datetime.now(UTC).replace(tzinfo=None)
    if dt.tzinfo is not None:
        return dt.astimezone(UTC).replace(tzinfo=None)
    return dt


def parse_session_slot_key(raw_key: str) -> dict[str, str | None] | None:
    """解析 resources.session_slot() 生成的互斥锁键，返回结构化作用域元信息。"""
    try:
        parts = json.loads(raw_key)
    except (ValueError, TypeError):
        return None
    if not isinstance(parts, list) or not parts or parts[0] != "session":
        return None
    if len(parts) == 4 and all(isinstance(p, str) and p for p in parts[1:]):
        return {
            "scope": "project_env",
            "project_id": parts[1],
            "environment": parts[2],
            "scope_target_id": None,
            "ref": parts[3],
        }
    if (
        len(parts) == 6
        and parts[1] in ("deployment", "job")
        and all(isinstance(p, str) and p for p in parts[2:])
    ):
        return {
            "scope": parts[1],
            "project_id": parts[2],
            "environment": parts[3],
            "scope_target_id": parts[4],
            "ref": parts[5],
        }
    return None


def _build_disposal_guidance(
    *,
    ref: str,
    provider: str | None,
    manual_active: bool,
    long_locked: bool,
    config_conflict: bool,
) -> list[str]:
    steps: list[str] = []
    if manual_active:
        steps.append(
            f"在外部受控会话存储（provider={provider or 'external'}，引用 {ref}）中完成人工登录/验证码核验，"
            "调用 store.clear_manual_intervention() 写入新会话并递增版本号（控制台绝不存储明文 Cookie/Token）。"
        )
        steps.append(
            "完成外部解除围栏后，建议先对关联作业发起一次「样本试运行（Dry-Run）」核验会话恢复正常，"
            "再执行正式运行以自动清除 session_manual_intervention_required 告警。"
        )
    if long_locked:
        steps.append(
            "独占 session_slot 已持续占用超过 1 小时：请点击持锁运行 ID 检查退出证明与产物验收状态；"
            "若因节点代理不可达处于 UNKNOWN，请通过运行详情页的「人工核对」工单执行 reverify 或受控结案。"
        )
    if config_conflict:
        steps.append(
            "检测到共享同一会话池的多个部署/运行配置不一致（如并发互斥、CAS 版本锁或存储提供方冲突），"
            "请核对各部署的 session_bindings 声明并统一升级。"
        )
    return steps


def _new_pool(
    *,
    ref: str,
    scope: str,
    scope_target_id: str | None,
    lock_key: str | None,
    binding: dict[str, Any],
    restore_strategy: str | None,
    default_allow_concurrent: bool = False,
) -> dict[str, Any]:
    has_binding = bool(binding)
    return {
        "ref": ref,
        "scope": scope,
        "scope_target_id": scope_target_id,
        "lock_key": lock_key,
        "provider": binding.get("provider"),
        "allow_concurrent": bool(binding.get("allow_concurrent", default_allow_concurrent)),
        "refresh_owner": binding.get("refresh_owner"),
        "version_cas": bool(binding.get("version_cas", False)),
        "restore_strategy": restore_strategy,
        "declared_manual_intervention": bool(binding.get("requires_manual_intervention", False)),
        "config_conflict": False,
        "_has_binding": has_binding,
        "_latest_sort_key": None,
        "bound_jobs": [],
        "active_lock": None,
        "manual_alerts": [],
        "recent_runs_7d": 0,
        "manual_intervention_runs_7d": 0,
        "refresh_failed_runs_7d": 0,
        "latest_run": None,
    }


def _merge_pool_binding(
    pool: dict[str, Any],
    *,
    binding: dict[str, Any],
    restore_strategy: str | None,
) -> None:
    """跨多个作业/部署保守合并同一会话池配置，检测并暴露冲突而不静默覆盖。"""
    cand_has_binding = bool(binding)
    cand_allow = bool(binding.get("allow_concurrent", False))
    cand_cas = bool(binding.get("version_cas", False))
    cand_manual = bool(binding.get("requires_manual_intervention", False))
    cand_provider = binding.get("provider")
    cand_owner = binding.get("refresh_owner")

    if not pool["_has_binding"] and cand_has_binding:
        pool["provider"] = cand_provider
        pool["allow_concurrent"] = cand_allow
        pool["refresh_owner"] = cand_owner
        pool["version_cas"] = cand_cas
        pool["declared_manual_intervention"] = pool["declared_manual_intervention"] or cand_manual
        pool["_has_binding"] = True
        if pool["restore_strategy"] and restore_strategy and pool["restore_strategy"] != restore_strategy:
            pool["config_conflict"] = True
        elif pool["restore_strategy"] is None:
            pool["restore_strategy"] = restore_strategy
        return

    if pool["_has_binding"] and not cand_has_binding:
        pool["config_conflict"] = True
        pool["allow_concurrent"] = False
        pool["version_cas"] = False
        if pool["restore_strategy"] and restore_strategy and pool["restore_strategy"] != restore_strategy:
            pool["config_conflict"] = True
        elif pool["restore_strategy"] is None:
            pool["restore_strategy"] = restore_strategy
        return

    if pool["_has_binding"] and cand_has_binding:
        if (
            pool["allow_concurrent"] != cand_allow
            or pool["version_cas"] != cand_cas
            or (pool["provider"] and cand_provider and pool["provider"] != cand_provider)
            or (pool["refresh_owner"] and cand_owner and pool["refresh_owner"] != cand_owner)
            or (pool["restore_strategy"] and restore_strategy and pool["restore_strategy"] != restore_strategy)
        ):
            pool["config_conflict"] = True
        pool["allow_concurrent"] = pool["allow_concurrent"] and cand_allow
        pool["version_cas"] = pool["version_cas"] and cand_cas
        pool["declared_manual_intervention"] = pool["declared_manual_intervention"] or cand_manual
        if pool["provider"] is None:
            pool["provider"] = cand_provider
        if pool["refresh_owner"] is None:
            pool["refresh_owner"] = cand_owner
        if pool["restore_strategy"] is None:
            pool["restore_strategy"] = restore_strategy
        return

    # 均无 binding 声明，仅比对 restore_strategy
    if pool["restore_strategy"] and restore_strategy and pool["restore_strategy"] != restore_strategy:
        pool["config_conflict"] = True
    elif pool["restore_strategy"] is None:
        pool["restore_strategy"] = restore_strategy


def list_sessions(
    conn,
    actor: access.Session,
    project_id: str,
    environment: str,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """聚合当前项目/环境下全部受控共享会话池的绑定作业、独占锁、人工介入告警与近 7 天观测计数。"""
    environment = access.known_environment(conn, project_id, environment)
    grant = access.authorize(conn, actor, "session.read", project_id, environment, project_id)
    now_dt = _to_naive_utc(now)

    # 1. 扫描当前项目/环境下的作业与部署就绪绑定，识别所有 shared_ref 会话池
    j, d, r = job.c, deployment.c, release.c
    job_rows = conn.execute(
        sa.select(
            j.id.label("job_id"),
            j.entry,
            j.display_name,
            j.deployment_id,
            d.readiness.label("dep_readiness"),
            r.id.label("release_id"),
            r.manifest,
            r.framework_version,
        )
        .select_from(job.join(deployment).join(release))
        .where(j.project_id == project_id, d.environment == environment)
        .order_by(j.created_at.desc(), j.id)
    ).all()

    manifest_cache: dict[str, dict] = {}
    pools: dict[tuple[str, str, str | None], dict[str, Any]] = {}
    job_to_pool: dict[str, tuple[str, str, str | None]] = {}

    for row in job_rows:
        dep_readiness = row.dep_readiness if isinstance(row.dep_readiness, dict) else {}
        try:
            if row.release_id not in manifest_cache:
                manifest_cache[row.release_id] = parse_manifest(
                    row.manifest, framework_version=row.framework_version
                ).spiders
            entry_obj = manifest_cache[row.release_id][row.entry]
        except (KeyError, ManifestError):
            continue
        if entry_obj.capabilities.session_mode != "shared_ref" or not entry_obj.capabilities.session_ref:
            continue
        ref = entry_obj.capabilities.session_ref
        binding = (
            dep_readiness["session_bindings"].get(ref)
            if isinstance(dep_readiness.get("session_bindings"), dict)
            and isinstance(dep_readiness["session_bindings"].get(ref), dict)
            else {}
        )
        scope = str(binding.get("scope") or "project_env")
        if scope not in ("project_env", "deployment", "job"):
            scope = "project_env"
        scope_target_id: str | None = (
            row.deployment_id
            if scope == "deployment"
            else (row.job_id if scope == "job" else None)
        )
        pool_key = (ref, scope, scope_target_id)
        try:
            lock_key = resources.session_slot(
                project_id,
                environment,
                ref,
                scope=scope,
                deployment_id=row.deployment_id if scope == "deployment" else None,
                job_id=row.job_id if scope == "job" else None,
            )
        except resources.NotReady:
            lock_key = None

        if pool_key not in pools:
            pools[pool_key] = _new_pool(
                ref=ref,
                scope=scope,
                scope_target_id=scope_target_id,
                lock_key=lock_key,
                binding=binding,
                restore_strategy=entry_obj.capabilities.session_restore_strategy,
            )
        else:
            _merge_pool_binding(
                pools[pool_key],
                binding=binding,
                restore_strategy=entry_obj.capabilities.session_restore_strategy,
            )
        pools[pool_key]["bound_jobs"].append(
            {
                "job_id": row.job_id,
                "entry": row.entry,
                "display_name": row.display_name,
                "deployment_id": row.deployment_id,
            }
        )
        job_to_pool[row.job_id] = pool_key

    # 2. 扫描当前项目/环境内正在持有的独占 session_slot 锁（含历史未释放孤立锁，防遗漏）
    rc = resource_claim.c
    cr = crawl_run.c
    claim_rows = conn.execute(
        sa.select(
            rc.resource_key,
            rc.crawl_run_id,
            rc.generation,
            rc.reason,
            cr.snapshot,
            cr.acceptance_status,
            cr.created_at,
        )
        .select_from(resource_claim.join(crawl_run, rc.crawl_run_id == cr.id))
        .where(
            rc.crawl_run_id.is_not(None),
            rc.resource_key.startswith('["session",', autoescape=True),
            cr.project_id == project_id,
            cr.environment == environment,
        )
        .order_by(cr.created_at.asc(), rc.resource_key.asc())
    ).all()

    holder_run_ids = [row.crawl_run_id for row in claim_rows if row.crawl_run_id]
    holder_execs: dict[str, Any] = {}
    if holder_run_ids:
        ex = execution.c
        for erow in conn.execute(
            sa.select(ex.crawl_run_id, ex.control_status, ex.exit_status, ex.attempt)
            .where(ex.crawl_run_id.in_(holder_run_ids), ~ex.superseded)
            .order_by(ex.attempt.desc(), ex.id.desc())
        ).all():
            holder_execs.setdefault(erow.crawl_run_id, erow)

    orphan_job_to_pool: dict[str, tuple[str, str, str | None]] = {}
    lock_run_to_pool: dict[str, tuple[str, str, str | None]] = {}

    for crow in claim_rows:
        parsed = parse_session_slot_key(crow.resource_key)
        if parsed is None or parsed["project_id"] != project_id or parsed["environment"] != environment:
            continue
        pool_key = (str(parsed["ref"]), str(parsed["scope"]), parsed["scope_target_id"])
        snap = crow.snapshot if isinstance(crow.snapshot, dict) else {}
        sb = snap.get("session_binding") if isinstance(snap.get("session_binding"), dict) else {}
        if pool_key not in pools:
            pools[pool_key] = _new_pool(
                ref=str(parsed["ref"]),
                scope=str(parsed["scope"]),
                scope_target_id=parsed["scope_target_id"],
                lock_key=crow.resource_key,
                binding=sb,
                restore_strategy=sb.get("restore_strategy"),
                default_allow_concurrent=False,
            )
            pools[pool_key]["allow_concurrent"] = False
        else:
            pool = pools[pool_key]
            # 已存在独占锁但现存部署却声明 allow_concurrent=True，标记跨版本/配置冲突并保守降为互斥
            if pool["allow_concurrent"]:
                pool["config_conflict"] = True
                pool["allow_concurrent"] = False
            if pool["provider"] is None and sb.get("provider"):
                pool["provider"] = sb.get("provider")
            if pool["refresh_owner"] is None and sb.get("refresh_owner"):
                pool["refresh_owner"] = sb.get("refresh_owner")
            if pool["restore_strategy"] is None and sb.get("restore_strategy"):
                pool["restore_strategy"] = sb.get("restore_strategy")
        pool = pools[pool_key]
        held_at = _to_naive_utc(crow.created_at)
        held_sec = max(0, int((now_dt - held_at).total_seconds()))
        hexec = holder_execs.get(crow.crawl_run_id)
        snap_job_id = snap.get("job_id")
        pool["active_lock"] = {
            "crawl_run_id": crow.crawl_run_id,
            "job_id": snap_job_id,
            "entry": snap.get("entry"),
            "generation": int(crow.generation),
            "reason": crow.reason,
            "control_status": hexec.control_status if hexec is not None else None,
            "exit_status": hexec.exit_status if hexec is not None else "PENDING",
            "acceptance_status": crow.acceptance_status,
            "held_since": utc_text(crow.created_at),
            "held_seconds": held_sec,
        }
        lock_run_to_pool[crow.crawl_run_id] = pool_key
        if isinstance(snap_job_id, str) and snap_job_id and snap_job_id not in job_to_pool:
            orphan_job_to_pool.setdefault(snap_job_id, pool_key)

    all_tracked_job_ids = list(dict.fromkeys([*job_to_pool.keys(), *orphan_job_to_pool.keys()]))

    # 3. 关联持久化 alert_state 中活跃的 session_manual_intervention_required 告警（含孤立锁作业与升级前持锁运行精确匹配）
    if all_tracked_job_ids:
        ast = alert_state.c
        for arow in conn.execute(
            sa.select(ast.job_id, ast.conditions).where(
                ast.job_id.in_(all_tracked_job_ids),
                ast.environment == environment,
            )
        ).all():
            conds = arow.conditions if isinstance(arow.conditions, dict) else {}
            entry = conds.get("session_manual_intervention_required")
            if not isinstance(entry, dict) or entry.get("active") is not True:
                continue
            payload = entry.get("payload") if isinstance(entry.get("payload"), dict) else {}
            payload_proj = payload.get("project_id")
            if payload_proj is not None and payload_proj != project_id:
                continue
            alert_run_id = payload.get("crawl_run_id")
            pool_key = (
                lock_run_to_pool.get(alert_run_id)
                if isinstance(alert_run_id, str) and alert_run_id in lock_run_to_pool
                else (job_to_pool.get(arow.job_id) or orphan_job_to_pool.get(arow.job_id))
            )
            if pool_key is None or pool_key not in pools:
                continue
            pools[pool_key]["manual_alerts"].append(
                {
                    "job_id": arow.job_id,
                    "crawl_run_id": alert_run_id,
                    "starts_at": entry.get("starts_at") or payload.get("starts_at"),
                    "confirmed_facts": payload.get("confirmed_facts"),
                }
            )

        # 4. 数据库侧聚合近 7 天正式运行中的会话刷新失败与人工介入次数（无全局 200 行截断、排除 dry_run）
        rbm = run_business_metrics.c
        cutoff = now_dt - timedelta(days=_RECENT_WINDOW_DAYS)
        manual_val = rbm.custom_metrics["session_manual_intervention"].as_float()
        refresh_val = rbm.custom_metrics["session_refresh_failures"].as_float()
        agg_rows = conn.execute(
            sa.select(
                rbm.job_id,
                sa.func.count().label("total_runs"),
                sa.func.sum(sa.case((manual_val > 0, 1), else_=0)).label("manual_runs"),
                sa.func.sum(sa.case((refresh_val > 0, 1), else_=0)).label("refresh_failed_runs"),
            )
            .where(
                rbm.project_id == project_id,
                rbm.environment == environment,
                rbm.job_id.in_(all_tracked_job_ids),
                rbm.is_dry_run.is_(False),
                rbm.started_at >= cutoff,
            )
            .group_by(rbm.job_id)
        ).all()

        for arow in agg_rows:
            pool_key = job_to_pool.get(arow.job_id) or orphan_job_to_pool.get(arow.job_id)
            if pool_key is None or pool_key not in pools:
                continue
            pool = pools[pool_key]
            pool["recent_runs_7d"] += int(arow.total_runs or 0)
            pool["manual_intervention_runs_7d"] += int(arow.manual_runs or 0)
            pool["refresh_failed_runs_7d"] += int(arow.refresh_failed_runs or 0)

        ranked_latest = (
            sa.select(
                rbm.crawl_run_id,
                rbm.job_id,
                rbm.entry,
                rbm.control_status,
                rbm.acceptance_status,
                rbm.started_at,
                sa.func.row_number()
                .over(
                    partition_by=rbm.job_id,
                    order_by=[rbm.started_at.desc(), rbm.crawl_run_id.desc()],
                )
                .label("rn"),
            )
            .where(
                rbm.project_id == project_id,
                rbm.environment == environment,
                rbm.job_id.in_(all_tracked_job_ids),
                rbm.is_dry_run.is_(False),
                rbm.started_at >= cutoff,
            )
            .subquery()
        )
        for lrow in conn.execute(sa.select(ranked_latest).where(ranked_latest.c.rn == 1)).all():
            pool_key = job_to_pool.get(lrow.job_id) or orphan_job_to_pool.get(lrow.job_id)
            if pool_key is None or pool_key not in pools:
                continue
            pool = pools[pool_key]
            sort_key = (_to_naive_utc(lrow.started_at), lrow.crawl_run_id)
            if pool["_latest_sort_key"] is None or sort_key > pool["_latest_sort_key"]:
                pool["_latest_sort_key"] = sort_key
                pool["latest_run"] = {
                    "crawl_run_id": lrow.crawl_run_id,
                    "job_id": lrow.job_id,
                    "entry": lrow.entry,
                    "control_status": lrow.control_status,
                    "acceptance_status": lrow.acceptance_status,
                    "started_at": utc_text(lrow.started_at),
                }

    # 5. 组装状态与处置指引（按严重度优先排序）
    status_rank = {
        "manual_intervention_required": 0,
        "locked_exclusive": 1,
        "degraded": 2,
        "healthy": 3,
        "idle": 4,
    }
    items: list[dict[str, Any]] = []
    for pool in pools.values():
        manual_active = len(pool["manual_alerts"]) > 0
        active_lock = pool["active_lock"]
        long_locked = bool(active_lock and active_lock["held_seconds"] >= _LONG_LOCK_SECONDS)
        if manual_active:
            status = "manual_intervention_required"
        elif active_lock is not None:
            status = "locked_exclusive"
        elif pool["refresh_failed_runs_7d"] > 0 or pool["manual_intervention_runs_7d"] > 0:
            status = "degraded"
        elif pool["recent_runs_7d"] > 0:
            status = "healthy"
        else:
            status = "idle"

        items.append(
            {
                "ref": pool["ref"],
                "scope": pool["scope"],
                "scope_target_id": pool["scope_target_id"],
                "provider": pool["provider"],
                "allow_concurrent": pool["allow_concurrent"],
                "refresh_owner": pool["refresh_owner"],
                "version_cas": pool["version_cas"],
                "restore_strategy": pool["restore_strategy"],
                "declared_manual_intervention": pool["declared_manual_intervention"],
                "config_conflict": pool["config_conflict"],
                "status": status,
                "manual_intervention_active": manual_active,
                "manual_alerts": pool["manual_alerts"],
                "active_lock": active_lock,
                "bound_jobs": pool["bound_jobs"],
                "recent_runs_7d": pool["recent_runs_7d"],
                "manual_intervention_runs_7d": pool["manual_intervention_runs_7d"],
                "refresh_failed_runs_7d": pool["refresh_failed_runs_7d"],
                "latest_run": pool["latest_run"],
                "disposal_guidance": _build_disposal_guidance(
                    ref=pool["ref"],
                    provider=pool["provider"],
                    manual_active=manual_active,
                    long_locked=long_locked,
                    config_conflict=pool["config_conflict"],
                ),
            }
        )

    items.sort(key=lambda x: (status_rank.get(x["status"], 9), x["ref"], x["scope"], x["scope_target_id"] or ""))
    grant.record(conn, "read")
    return {
        "project_id": project_id,
        "environment": environment,
        "role": grant.role,
        "window_days": _RECENT_WINDOW_DAYS,
        "summary": {
            "total_pools": len(items),
            "manual_intervention_count": sum(1 for i in items if i["manual_intervention_active"]),
            "locked_exclusive_count": sum(1 for i in items if i["active_lock"] is not None),
            "degraded_count": sum(
                1
                for i in items
                if i["refresh_failed_runs_7d"] > 0 or i["manual_intervention_runs_7d"] > 0
            ),
            "bound_jobs_count": len(job_to_pool),
        },
        "sessions": items,
    }

"""平台业务指标的增量聚合投影。

该模块只读取 ``run_business_metrics`` 的变化范围，并把低基数聚合写入平台侧
``platform_metric_rollup``。Prometheus scrape 只读取投影表，不再对历史运行全表
执行 GROUP BY。首次运行会建立投影，之后按 ``updated_at`` 水位刷新受影响的
项目/环境作用域。
"""

from __future__ import annotations

from datetime import UTC, datetime

import sqlalchemy as sa

from strider_console.dispatcher.isolation import engine_db_lock
from strider_console.models import (
    platform_metric_rollup,
    platform_metric_rollup_state,
    run_business_metrics,
)


def _scope_key(metric: str, project_id: str, environment: str, suffix: str = "") -> str:
    return "|".join((metric, project_id, environment, suffix))


def _production_clause(rbm):
    return sa.or_(rbm.is_dry_run.is_(False), rbm.is_dry_run.is_(None))


def _insert(conn, rows: list[dict]) -> None:
    if rows:
        # SQLAlchemy executemany 使用首行推导绑定列。所有可选列都要显式补齐，
        # 否则首行的 NULL 形状会让后续 acceptance_status/job_id 被静默丢弃。
        normalized = []
        for row in rows:
            item = dict(row)
            item.setdefault("job_id", None)
            item.setdefault("acceptance_status", None)
            normalized.append(item)
        conn.execute(platform_metric_rollup.insert(), normalized)


def _rebuild_scope(conn, project_id: str, environment: str, now_dt: datetime) -> bool:
    rbm = run_business_metrics.c
    production = _production_clause(rbm)
    conn.execute(
        platform_metric_rollup.delete().where(
            platform_metric_rollup.c.project_id == project_id,
            platform_metric_rollup.c.environment == environment,
        )
    )
    common = [rbm.project_id == project_id, rbm.environment == environment, production]
    if not conn.scalar(sa.select(sa.exists().where(*common))):
        return False
    rows: list[dict] = [
        {
            "scope_key": _scope_key("scope", project_id, environment),
            "metric_name": "business_scope",
            "project_id": project_id,
            "environment": environment,
            "value": 1,
            "updated_at": now_dt,
        }
    ]
    source_count = conn.scalar(sa.select(sa.func.count()).where(*common)) or 0
    rows.append(
        {
            "scope_key": _scope_key("source_count", project_id, environment),
            "metric_name": "business_source_count",
            "project_id": project_id,
            "environment": environment,
            "value": int(source_count),
            "updated_at": now_dt,
        }
    )
    for row in conn.execute(
        sa.select(rbm.acceptance_status, sa.func.count())
        .where(*common, rbm.finalized.is_(True))
        .group_by(rbm.acceptance_status)
    ):
        status = str(row[0] or "UNKNOWN")
        rows.append(
            {
                "scope_key": _scope_key("runs", project_id, environment, status),
                "metric_name": "business_runs",
                "project_id": project_id,
                "environment": environment,
                "acceptance_status": status,
                "value": int(row[1] or 0),
                "updated_at": now_dt,
            }
        )
    for row in conn.execute(
        sa.select(rbm.job_id, sa.func.coalesce(sa.func.sum(rbm.items_committed), 0))
        .where(*common, rbm.items_committed.is_not(None))
        .group_by(rbm.job_id)
    ):
        job_id = str(row[0])
        rows.append(
            {
                "scope_key": _scope_key("committed", project_id, environment, job_id),
                "metric_name": "business_items_committed",
                "project_id": project_id,
                "environment": environment,
                "job_id": job_id,
                "value": int(row[1] or 0),
                "updated_at": now_dt,
            }
        )
    stalled = conn.scalar(
        sa.select(sa.func.count()).where(
            *common,
            rbm.finalized.is_(False),
            rbm.eta_status == "stalled",
        )
    ) or 0
    rows.append(
        {
            "scope_key": _scope_key("stalled", project_id, environment),
            "metric_name": "business_stalled_runs",
            "project_id": project_id,
            "environment": environment,
            "value": int(stalled),
            "updated_at": now_dt,
        }
    )
    latest_per_job = (
        sa.select(rbm.job_id, sa.func.max(rbm.started_at).label("max_started"))
        .where(*common)
        .group_by(rbm.job_id)
        .subquery()
    )
    anomaly = conn.scalar(
        sa.select(sa.func.count(sa.distinct(rbm.job_id)))
        .select_from(
            run_business_metrics.join(
                latest_per_job,
                sa.and_(
                    rbm.job_id == latest_per_job.c.job_id,
                    rbm.started_at == latest_per_job.c.max_started,
                ),
            )
        )
        .where(
            rbm.project_id == project_id,
            rbm.environment == environment,
            production,
            rbm.field_anomaly_count > 0,
        )
    ) or 0
    rows.append(
        {
            "scope_key": _scope_key("anomaly", project_id, environment),
            "metric_name": "business_field_anomaly_jobs",
            "project_id": project_id,
            "environment": environment,
            "value": int(anomaly),
            "updated_at": now_dt,
        }
    )
    _insert(conn, rows)
    return True


def refresh_platform_metric_rollup(
    engine: sa.Engine, *, now: datetime | None = None, limit: int = 512
) -> int:
    """刷新受影响的业务作用域并返回本次重建的作用域数量。"""
    now_dt = (now or datetime.now(UTC)).astimezone(UTC).replace(tzinfo=None)
    with engine_db_lock(engine), engine.begin() as conn:
        state = conn.execute(
            sa.select(platform_metric_rollup_state.c.watermark).where(
                platform_metric_rollup_state.c.id == 1
            )
        ).scalar_one_or_none()
        rbm = run_business_metrics.c
        production = _production_clause(rbm)
        # 先清理已经不存在生产数据的旧作用域。这也覆盖了最后一条生产记录
        # 被删除，以及最后一条生产记录切换成 dry-run 的情况。
        live_scopes = {
            (str(project), str(environment))
            for project, environment in conn.execute(
                sa.select(rbm.project_id, rbm.environment).where(production).distinct()
            ).all()
        }
        projected_scopes = {
            (str(project), str(environment))
            for project, environment in conn.execute(
                sa.select(platform_metric_rollup.c.project_id, platform_metric_rollup.c.environment)
                .where(platform_metric_rollup.c.metric_name == "business_scope")
                .distinct()
            ).all()
        }
        stale_scopes = projected_scopes - live_scopes
        if stale_scopes:
            conn.execute(
                platform_metric_rollup.delete().where(
                    sa.or_(*(
                        sa.and_(
                            platform_metric_rollup.c.project_id == project_id,
                            platform_metric_rollup.c.environment == environment,
                        )
                        for project_id, environment in stale_scopes
                    ))
                )
            )

        live_counts = {
            (str(project), str(environment)): int(count or 0)
            for project, environment, count in conn.execute(
                sa.select(rbm.project_id, rbm.environment, sa.func.count())
                .where(production)
                .group_by(rbm.project_id, rbm.environment)
            ).all()
        }
        projected_counts = {
            (str(row.project_id), str(row.environment)): int(row.value or 0)
            for row in conn.execute(
                sa.select(
                    platform_metric_rollup.c.project_id,
                    platform_metric_rollup.c.environment,
                    platform_metric_rollup.c.value,
                ).where(platform_metric_rollup.c.metric_name == "business_source_count")
            ).all()
        }
        dirty_scopes = {
            scope for scope, count in live_counts.items() if projected_counts.get(scope) != count
        }
        for project_id, environment in sorted(dirty_scopes):
            _rebuild_scope(conn, project_id, environment, now_dt)

        # 一次刷新在同一事务内消费完所有分页。只有全部页面完成后才推进水位，
        # 避免 limit=512 时把未处理作用域永久留在旧水位之后。
        scopes: set[tuple[str, str]] = set()
        scopes.update(dirty_scopes)
        last_updated = state
        last_key = ""
        page_size = max(1, int(limit))
        while True:
            scope_query = (
                sa.select(
                    rbm.project_id.label("project_id"),
                    rbm.environment.label("environment"),
                    sa.func.max(rbm.updated_at).label("scope_updated"),
                )
                .group_by(rbm.project_id, rbm.environment)
                .subquery()
            )
            conditions = []
            if last_updated is not None:
                conditions.append(
                    sa.or_(
                        scope_query.c.scope_updated > last_updated,
                        sa.and_(
                            scope_query.c.scope_updated == last_updated,
                            sa.tuple_(scope_query.c.project_id, scope_query.c.environment)
                            > sa.tuple_(*last_key.split(":", 1))
                            if last_key
                            else sa.true(),
                        ),
                    )
                )
            query = (
                sa.select(
                    scope_query.c.project_id,
                    scope_query.c.environment,
                    scope_query.c.scope_updated,
                )
                .select_from(scope_query)
                .where(*conditions)
                .order_by(
                    scope_query.c.scope_updated,
                    scope_query.c.project_id,
                    scope_query.c.environment,
                )
                .limit(page_size)
            )
            page = conn.execute(query).all()
            if not page:
                break
            for project, environment, _updated in page:
                scope = (str(project), str(environment))
                if _rebuild_scope(conn, scope[0], scope[1], now_dt):
                    scopes.add(scope)
            last_updated = page[-1][2]
            last_key = f"{page[-1][0]}:{page[-1][1]}"
            if len(page) < page_size:
                break
        # 没有任何业务作用域时不要推进水位。调度器可能会先启动指标采集，
        # 业务运行随后才写入，这时推进空水位会跳过首批运行。
        if scopes or stale_scopes:
            conn.execute(platform_metric_rollup_state.delete().where(platform_metric_rollup_state.c.id == 1))
            conn.execute(
                platform_metric_rollup_state.insert().values(
                    id=1, watermark=now_dt, updated_at=now_dt
                )
            )
        return len(scopes)


def read_platform_metric_rollup(conn) -> list:
    return conn.execute(
        sa.select(platform_metric_rollup).order_by(
            platform_metric_rollup.c.project_id,
            platform_metric_rollup.c.environment,
            platform_metric_rollup.c.metric_name,
            platform_metric_rollup.c.scope_key,
        )
    ).all()

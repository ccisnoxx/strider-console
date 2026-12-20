"""平台业务指标增量投影回归测试。"""

from datetime import UTC, datetime, timedelta

import sqlalchemy as sa

from strider_console.metrics import collect_platform_metrics
from strider_console.models import platform_metric_rollup, run_business_metrics
from strider_console.services.platform_metrics_rollup import refresh_platform_metric_rollup


def test_prometheus_reads_low_cardinality_platform_rollup(console_engine):
    base = datetime.now(UTC).replace(tzinfo=None)
    with console_engine.begin() as conn:
        for idx, committed in enumerate((5, 6, 6)):
            conn.execute(
                run_business_metrics.insert().values(
                    crawl_run_id=f"run_rollup_{idx}",
                    project_id="proj_rollup",
                    environment="prod",
                    job_id="job_rollup",
                    entry="catalog",
                    release_id="rel_rollup",
                    git_sha="d" * 40,
                    spider_kind="Spider",
                    started_at=base,
                    acceptance_status="PASSED",
                    finalized=True,
                    items_committed=committed,
                    field_anomaly_count=0,
                    eta_status="completed",
                    is_dry_run=False,
                )
            )
        conn.execute(
            platform_metric_rollup.insert(),
            [
                {
                    "scope_key": "scope|proj_rollup|prod|",
                    "metric_name": "business_scope",
                    "project_id": "proj_rollup",
                    "environment": "prod",
                    "job_id": None,
                    "acceptance_status": None,
                    "value": 1,
                },
                {
                    "scope_key": "runs|proj_rollup|prod|PASSED",
                    "metric_name": "business_runs",
                    "project_id": "proj_rollup",
                    "environment": "prod",
                    "job_id": None,
                    "acceptance_status": "PASSED",
                    "value": 3,
                },
                {
                    "scope_key": "committed|proj_rollup|prod|job_rollup",
                    "metric_name": "business_items_committed",
                    "project_id": "proj_rollup",
                    "environment": "prod",
                    "acceptance_status": None,
                    "job_id": "job_rollup",
                    "value": 17,
                },
            ],
        )

    text = collect_platform_metrics(console_engine)
    assert 'strider_business_runs_current{acceptance_status="PASSED",environment="prod",project_id="proj_rollup"} 3' in text
    assert 'strider_business_items_committed_current{environment="prod",job_id="job_rollup",project_id="proj_rollup"} 17' in text


def test_rollup_refreshes_changed_scope_and_excludes_dry_run(console_engine):
    base = datetime.now(UTC).replace(tzinfo=None)
    common = {
        "project_id": "proj_incremental",
        "environment": "prod",
        "job_id": "job_incremental",
        "entry": "catalog",
        "release_id": "rel_incremental",
        "git_sha": "a" * 40,
        "spider_kind": "Spider",
        "started_at": base,
        "acceptance_status": "PASSED",
        "finalized": True,
        "items_committed": 4,
        "field_anomaly_count": 0,
        "eta_status": "completed",
        "is_dry_run": False,
    }
    with console_engine.begin() as conn:
        conn.execute(
            run_business_metrics.insert().values(
                crawl_run_id="run_incremental_prod", **common
            )
        )
        conn.execute(
            run_business_metrics.insert().values(
                crawl_run_id="run_incremental_dry", **{**common, "is_dry_run": True, "items_committed": 99}
            )
        )

    assert refresh_platform_metric_rollup(console_engine, now=base + timedelta(seconds=1)) == 1
    with console_engine.connect() as conn:
        committed = conn.scalar(
            sa.select(platform_metric_rollup.c.value).where(
                platform_metric_rollup.c.metric_name == "business_items_committed",
                platform_metric_rollup.c.project_id == "proj_incremental",
            )
        )
        assert committed == 4
    with console_engine.begin() as conn:
        conn.execute(
            run_business_metrics.update()
            .where(run_business_metrics.c.crawl_run_id == "run_incremental_prod")
            .values(items_committed=7, updated_at=base + timedelta(seconds=2))
        )

    assert refresh_platform_metric_rollup(console_engine, now=base + timedelta(seconds=3)) == 1
    with console_engine.connect() as conn:
        committed = conn.scalar(
            sa.select(platform_metric_rollup.c.value).where(
                platform_metric_rollup.c.metric_name == "business_items_committed",
                platform_metric_rollup.c.project_id == "proj_incremental",
            )
        )
        assert committed == 7


def test_rollup_consumes_all_scopes_before_advancing_watermark(console_engine):
    base = datetime.now(UTC).replace(tzinfo=None)
    rows = []
    for idx in range(513):
        rows.append(
            {
                "crawl_run_id": f"run_scope_{idx}",
                "project_id": f"proj_scope_{idx}",
                "environment": "prod",
                "job_id": "job_scope",
                "entry": "catalog",
                "release_id": "rel_scope",
                "git_sha": "b" * 40,
                "spider_kind": "Spider",
                "started_at": base,
                "acceptance_status": "PASSED",
                "finalized": True,
                "items_committed": 1,
                "field_anomaly_count": 0,
                "eta_status": "completed",
                "is_dry_run": False,
            }
        )
    with console_engine.begin() as conn:
        conn.execute(run_business_metrics.insert(), rows)

    assert refresh_platform_metric_rollup(console_engine, now=base + timedelta(seconds=1), limit=512) == 513
    with console_engine.connect() as conn:
        assert conn.scalar(
            sa.select(sa.func.count())
            .select_from(platform_metric_rollup)
            .where(platform_metric_rollup.c.metric_name == "business_scope")
        ) == 513


def test_rollup_removes_scope_after_production_to_dry_run_or_delete(console_engine):
    base = datetime.now(UTC).replace(tzinfo=None)
    values = {
        "project_id": "proj_cleanup",
        "environment": "prod",
        "job_id": "job_cleanup",
        "entry": "catalog",
        "release_id": "rel_cleanup",
        "git_sha": "c" * 40,
        "spider_kind": "Spider",
        "started_at": base,
        "acceptance_status": "PASSED",
        "finalized": True,
        "items_committed": 1,
        "field_anomaly_count": 0,
        "eta_status": "completed",
        "is_dry_run": False,
    }
    with console_engine.begin() as conn:
        conn.execute(run_business_metrics.insert().values(crawl_run_id="run_cleanup", **values))
    assert refresh_platform_metric_rollup(console_engine, now=base + timedelta(seconds=1)) == 1

    with console_engine.begin() as conn:
        conn.execute(
            run_business_metrics.update()
            .where(run_business_metrics.c.crawl_run_id == "run_cleanup")
            .values(is_dry_run=True, updated_at=base + timedelta(seconds=2))
        )
    assert refresh_platform_metric_rollup(console_engine, now=base + timedelta(seconds=3)) == 0
    with console_engine.connect() as conn:
        assert conn.scalar(
            sa.select(sa.func.count())
            .select_from(platform_metric_rollup)
            .where(platform_metric_rollup.c.project_id == "proj_cleanup")
        ) == 0

    with console_engine.begin() as conn:
        conn.execute(
            run_business_metrics.update()
            .where(run_business_metrics.c.crawl_run_id == "run_cleanup")
            .values(is_dry_run=False, updated_at=base + timedelta(seconds=4))
        )
    assert refresh_platform_metric_rollup(console_engine, now=base + timedelta(seconds=5)) == 1
    with console_engine.begin() as conn:
        conn.execute(
            run_business_metrics.delete().where(run_business_metrics.c.crawl_run_id == "run_cleanup")
        )
    assert refresh_platform_metric_rollup(console_engine, now=base + timedelta(seconds=6)) == 0
    with console_engine.connect() as conn:
        assert conn.scalar(
            sa.select(sa.func.count())
            .select_from(platform_metric_rollup)
            .where(platform_metric_rollup.c.project_id == "proj_cleanup")
        ) == 0


def test_rollup_rebuilds_scope_after_partial_source_deletion(console_engine):
    base = datetime.now(UTC).replace(tzinfo=None)
    common = {
        "project_id": "proj_partial_delete",
        "environment": "prod",
        "job_id": "job_partial_delete",
        "entry": "catalog",
        "release_id": "rel_partial_delete",
        "git_sha": "e" * 40,
        "spider_kind": "Spider",
        "started_at": base,
        "acceptance_status": "PASSED",
        "finalized": True,
        "field_anomaly_count": 0,
        "eta_status": "completed",
        "is_dry_run": False,
    }
    with console_engine.begin() as conn:
        conn.execute(
            run_business_metrics.insert(),
            [
                {"crawl_run_id": "run_partial_a", "items_committed": 4, **common},
                {"crawl_run_id": "run_partial_b", "items_committed": 6, **common},
            ],
        )
    assert refresh_platform_metric_rollup(console_engine, now=base + timedelta(seconds=1)) == 1
    with console_engine.begin() as conn:
        conn.execute(
            run_business_metrics.delete().where(run_business_metrics.c.crawl_run_id == "run_partial_a")
        )
    assert refresh_platform_metric_rollup(console_engine, now=base + timedelta(seconds=2)) == 1
    with console_engine.connect() as conn:
        assert conn.scalar(
            sa.select(platform_metric_rollup.c.value).where(
                platform_metric_rollup.c.metric_name == "business_items_committed",
                platform_metric_rollup.c.project_id == "proj_partial_delete",
            )
        ) == 6

"""P3：新增有界业务监控汇总表 run_business_metrics、run_field_quality 与 run_quality_samples。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import DATETIME

revision = "0014"
down_revision = "0013"
branch_labels = None
depends_on = None
OPTIONS = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_0900_bin",
}


def upgrade():
    op.create_table(
        "run_business_metrics",
        sa.Column(
            "crawl_run_id",
            sa.String(64),
            sa.ForeignKey("crawl_run.id"),
            primary_key=True,
        ),
        sa.Column("project_id", sa.String(64), nullable=False),
        sa.Column("environment", sa.String(64), nullable=False),
        sa.Column("job_id", sa.String(64), sa.ForeignKey("job.id"), nullable=False),
        sa.Column("entry", sa.String(128), nullable=False),
        sa.Column("release_id", sa.String(64), nullable=False),
        sa.Column("git_sha", sa.String(40), nullable=False),
        sa.Column("spider_kind", sa.String(32), nullable=False),
        sa.Column("started_at", DATETIME(fsp=6), nullable=False),
        sa.Column("finished_at", DATETIME(fsp=6), nullable=True),
        sa.Column("duration_seconds", sa.Float(), nullable=True),
        sa.Column("control_status", sa.String(32), nullable=True),
        sa.Column("acceptance_status", sa.String(24), nullable=False, server_default="PENDING"),
        sa.Column("requests_succeeded", sa.BigInteger(), nullable=True),
        sa.Column("requests_failed", sa.BigInteger(), nullable=True),
        sa.Column("requests_dead", sa.BigInteger(), nullable=True),
        sa.Column("requests_uncertain", sa.BigInteger(), nullable=True),
        sa.Column("parse_errors", sa.BigInteger(), nullable=True),
        sa.Column("retries_total", sa.BigInteger(), nullable=True),
        sa.Column("avg_latency_ms", sa.Float(), nullable=True),
        sa.Column("p95_latency_ms", sa.Float(), nullable=True),
        sa.Column("items_extracted", sa.BigInteger(), nullable=True),
        sa.Column("items_validated", sa.BigInteger(), nullable=True),
        sa.Column("items_committed", sa.BigInteger(), nullable=True),
        sa.Column("items_inserted", sa.BigInteger(), nullable=True),
        sa.Column("items_updated", sa.BigInteger(), nullable=True),
        sa.Column("items_ignored", sa.BigInteger(), nullable=True),
        sa.Column("items_failed", sa.BigInteger(), nullable=True),
        sa.Column("sink_breakdown", sa.JSON, nullable=True),
        sa.Column("field_quality_stage", sa.String(16), nullable=True),
        sa.Column("field_sample_total", sa.BigInteger(), nullable=True),
        sa.Column("field_sample_rate", sa.Float(), nullable=True),
        sa.Column("field_anomaly_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "telemetry_completeness",
            sa.String(24),
            nullable=False,
            server_default="legacy_only",
        ),
        sa.Column("custom_metrics", sa.JSON, nullable=True),
        sa.Column("parser_breakdown", sa.JSON, nullable=True),
        sa.Column("work_total", sa.BigInteger(), nullable=True),
        sa.Column("work_done", sa.BigInteger(), nullable=True),
        sa.Column("work_todo", sa.BigInteger(), nullable=True),
        sa.Column("work_doing", sa.BigInteger(), nullable=True),
        sa.Column("work_failed", sa.BigInteger(), nullable=True),
        sa.Column("effective_rate_per_min", sa.Float(), nullable=True),
        sa.Column("last_progress_at", DATETIME(fsp=6), nullable=True),
        sa.Column("eta_seconds", sa.BigInteger(), nullable=True),
        sa.Column(
            "eta_status",
            sa.String(32),
            nullable=False,
            server_default="insufficient_samples",
        ),
        sa.Column("eta_reason", sa.String(64), nullable=True),
        sa.Column("overrun_risk", sa.Boolean(), nullable=False, server_default="0"),
        sa.Column("progress_samples", sa.JSON, nullable=True),
        sa.Column("finalized", sa.Boolean(), nullable=False, server_default="0"),
        sa.Column(
            "updated_at",
            DATETIME(fsp=6),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
        ),
        sa.CheckConstraint(
            "telemetry_completeness IN ('complete', 'partial_gaps', 'legacy_only', 'unavailable')",
            name="ck_rbm_completeness",
        ),
        sa.CheckConstraint(
            "eta_status IN ('estimated', 'completed', 'stalled', 'total_unknown', 'insufficient_samples', 'not_applicable')",
            name="ck_rbm_eta_status",
        ),
        sa.CheckConstraint("field_anomaly_count >= 0", name="ck_rbm_field_anomaly"),
        sa.CheckConstraint(
            "field_sample_rate IS NULL OR (field_sample_rate > 0 AND field_sample_rate <= 1)",
            name="ck_rbm_sample_rate",
        ),
        sa.Index("ix_rbm_scope_time", "project_id", "environment", "started_at", "crawl_run_id"),
        sa.Index("ix_rbm_job_time", "job_id", "environment", "started_at", "crawl_run_id"),
        sa.Index("ix_rbm_finalized_updated", "finalized", "updated_at"),
        **OPTIONS,
    )

    op.create_table(
        "run_field_quality",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("crawl_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), nullable=False),
        sa.Column("project_id", sa.String(64), nullable=False),
        sa.Column("environment", sa.String(64), nullable=False),
        sa.Column("job_id", sa.String(64), sa.ForeignKey("job.id"), nullable=False),
        sa.Column("target_name", sa.String(64), nullable=False),
        sa.Column("field_name", sa.String(64), nullable=False),
        sa.Column("field_type", sa.String(16), nullable=False),
        sa.Column("stage", sa.String(16), nullable=False),
        sa.Column("total_records", sa.BigInteger(), nullable=False),
        sa.Column("valid_count", sa.BigInteger(), nullable=False),
        sa.Column("missing_count", sa.BigInteger(), nullable=False),
        sa.Column("null_count", sa.BigInteger(), nullable=False),
        sa.Column("empty_count", sa.BigInteger(), nullable=False),
        sa.Column("type_error_count", sa.BigInteger(), nullable=False),
        sa.Column("rule_error_count", sa.BigInteger(), nullable=False),
        sa.Column("sample_rate", sa.Float(), nullable=False, server_default="1"),
        sa.Column("min_valid_ratio", sa.Float(), nullable=True),
        sa.Column("is_anomalous", sa.Boolean(), nullable=False, server_default="0"),
        sa.Column(
            "recorded_at",
            DATETIME(fsp=6),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
        ),
        sa.UniqueConstraint(
            "crawl_run_id", "target_name", "field_name", "stage", name="uq_rfq_run_field"
        ),
        sa.CheckConstraint(
            "field_type IN ('string', 'integer', 'number', 'boolean', 'array', 'object', 'any')",
            name="ck_rfq_type",
        ),
        sa.CheckConstraint(
            "stage IN ('extract', 'validate', 'commit')",
            name="ck_rfq_stage",
        ),
        sa.CheckConstraint(
            "total_records >= 0 AND valid_count >= 0 AND missing_count >= 0 "
            "AND null_count >= 0 AND empty_count >= 0 AND type_error_count >= 0 "
            "AND rule_error_count >= 0 "
            "AND valid_count + missing_count + null_count + empty_count "
            "+ type_error_count + rule_error_count = total_records",
            name="ck_rfq_counts",
        ),
        sa.CheckConstraint("sample_rate > 0 AND sample_rate <= 1", name="ck_rfq_sample_rate"),
        sa.Index(
            "ix_rfq_job_field_time",
            "job_id",
            "environment",
            "target_name",
            "field_name",
            "recorded_at",
        ),
        sa.Index("ix_rfq_scope_time", "project_id", "environment", "recorded_at"),
        **OPTIONS,
    )

    op.create_table(
        "run_quality_samples",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("crawl_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), nullable=False),
        sa.Column("execution_id", sa.String(64), nullable=True),
        sa.Column("target_name", sa.String(64), nullable=False),
        sa.Column("parser_name", sa.String(64), nullable=True),
        sa.Column("field_name", sa.String(64), nullable=False),
        sa.Column("stage", sa.String(16), nullable=False),
        sa.Column("error_code", sa.String(24), nullable=False),
        sa.Column("expected_type", sa.String(24), nullable=True),
        sa.Column("actual_type", sa.String(24), nullable=True),
        sa.Column("record_fingerprint", sa.String(32), nullable=False),
        sa.Column("safe_hint", sa.String(128), nullable=True),
        sa.Column(
            "occurred_at",
            DATETIME(fsp=6),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
        ),
        sa.CheckConstraint(
            "stage IN ('extract', 'validate', 'commit')",
            name="ck_rqs_stage",
        ),
        sa.CheckConstraint(
            "error_code IN ('missing', 'null_value', 'empty_value', 'type_mismatch', 'rule_failed', 'parse_exception')",
            name="ck_rqs_error",
        ),
        sa.Index("ix_rqs_run_time", "crawl_run_id", "occurred_at", "id"),
        **OPTIONS,
    )


def downgrade():
    op.drop_table("run_quality_samples")
    op.drop_table("run_field_quality")
    op.drop_table("run_business_metrics")

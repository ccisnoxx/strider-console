"""P2：支持 cron/interval/date 多类计划、QUEUED 触发决策与单槽等待/停旧替换表 pending_trigger。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import DATETIME

revision = "0013"
down_revision = "0012"
branch_labels = None
depends_on = None
OPTIONS = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_0900_bin",
}
_SCHEDULE_KIND_CHECK = (
    "(kind = 'cron' AND cron IS NOT NULL AND interval_seconds IS NULL "
    "AND interval_mode IS NULL AND run_at IS NULL AND catch_up_minutes > 0) "
    "OR (kind = 'interval' AND cron IS NULL AND interval_seconds IS NOT NULL "
    "AND interval_seconds BETWEEN 60 AND 31536000 "
    "AND interval_mode IS NOT NULL AND interval_mode = 'fixed_rate' "
    "AND run_at IS NULL AND catch_up_minutes > 0) "
    "OR (kind = 'date' AND cron IS NULL AND interval_seconds IS NULL "
    "AND interval_mode IS NULL AND run_at IS NOT NULL AND catch_up_minutes >= 0)"
)


def upgrade():
    dialect = op.get_bind().dialect.name
    op.add_column(
        "schedule",
        sa.Column("kind", sa.String(16), nullable=False, server_default="cron"),
    )
    op.add_column("schedule", sa.Column("interval_seconds", sa.Integer(), nullable=True))
    op.add_column("schedule", sa.Column("interval_mode", sa.String(16), nullable=True))
    op.add_column("schedule", sa.Column("run_at", DATETIME(fsp=6), nullable=True))

    if dialect == "sqlite":
        with op.batch_alter_table("schedule") as batch:
            batch.alter_column("cron", existing_type=sa.String(256), nullable=True)
    else:
        op.alter_column("schedule", "cron", existing_type=sa.String(256), nullable=True)
        op.drop_constraint("ck_schedule_limits", "schedule", type_="check")
        op.create_check_constraint(
            "ck_schedule_limits", "schedule", "revision > 0 AND catch_up_minutes >= 0"
        )
        op.create_check_constraint("ck_schedule_kind_spec", "schedule", _SCHEDULE_KIND_CHECK)
        op.drop_constraint("ck_trigger_decision", "trigger_record", type_="check")
        op.create_check_constraint(
            "ck_trigger_decision",
            "trigger_record",
            "decision IN ('ACCEPTED', 'SKIPPED', 'BLOCKED', 'QUEUED')",
        )

    op.create_table(
        "pending_trigger",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("job_id", sa.String(64), sa.ForeignKey("job.id"), nullable=False),
        sa.Column("active_slot", sa.String(64), unique=True, nullable=True),
        sa.Column("environment", sa.String(64), nullable=False),
        sa.Column("mode", sa.String(16), nullable=False),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("source", sa.String(32), nullable=False),
        sa.Column("caller", sa.String(128), nullable=False),
        sa.Column(
            "origin_trigger_id",
            sa.String(64),
            sa.ForeignKey("trigger_record.id"),
            nullable=False,
        ),
        sa.Column("target_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), nullable=True),
        sa.Column(
            "promoted_trigger_id",
            sa.String(64),
            sa.ForeignKey("trigger_record.id"),
            nullable=True,
        ),
        sa.Column("promoted_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), nullable=True),
        sa.Column("supplied_parameters", sa.JSON, nullable=False),
        sa.Column("coalesced_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("deadline_at", DATETIME(fsp=6), nullable=False),
        sa.Column("abort_reason", sa.String(64), nullable=True),
        sa.Column(
            "created_at",
            DATETIME(fsp=6),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
        ),
        sa.Column(
            "updated_at",
            DATETIME(fsp=6),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
        ),
        sa.CheckConstraint("mode IN ('COALESCE_ONE', 'REPLACE')", name="ck_pending_mode"),
        sa.CheckConstraint(
            "state IN ('WAITING', 'STOPPING_OLD', 'PROMOTED', 'ABORTED', 'EXPIRED', 'CANCELLED')",
            name="ck_pending_state",
        ),
        sa.CheckConstraint("coalesced_count >= 0", name="ck_pending_coalesced"),
        sa.CheckConstraint(
            "(state IN ('WAITING', 'STOPPING_OLD') AND active_slot IS NOT NULL AND active_slot = job_id) "
            "OR (state NOT IN ('WAITING', 'STOPPING_OLD') AND active_slot IS NULL)",
            name="ck_pending_active_slot",
        ),
        sa.Index("ix_pending_active", "state", "deadline_at", "id"),
        sa.Index("ix_pending_job_recent", "job_id", "created_at", "id"),
        **OPTIONS,
    )


def downgrade():
    dialect = op.get_bind().dialect.name
    op.drop_table("pending_trigger")
    if dialect == "sqlite":
        with op.batch_alter_table("schedule") as batch:
            batch.alter_column("cron", existing_type=sa.String(256), nullable=False)
    else:
        op.drop_constraint("ck_trigger_decision", "trigger_record", type_="check")
        op.create_check_constraint(
            "ck_trigger_decision",
            "trigger_record",
            "decision IN ('ACCEPTED', 'SKIPPED', 'BLOCKED')",
        )
        op.drop_constraint("ck_schedule_kind_spec", "schedule", type_="check")
        op.drop_constraint("ck_schedule_limits", "schedule", type_="check")
        op.create_check_constraint(
            "ck_schedule_limits", "schedule", "revision > 0 AND catch_up_minutes > 0"
        )
        op.alter_column("schedule", "cron", existing_type=sa.String(256), nullable=False)
    op.drop_column("schedule", "run_at")
    op.drop_column("schedule", "interval_mode")
    op.drop_column("schedule", "interval_seconds")
    op.drop_column("schedule", "kind")

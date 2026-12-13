"""SC-203：每个作业一份计划，游标和触发决定在同一事务内推进。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import DATETIME

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "schedule",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("job_id", sa.String(64), sa.ForeignKey("job.id"), nullable=False, unique=True),
        sa.Column("environment", sa.String(64), nullable=False),
        sa.Column("revision", sa.BigInteger(), nullable=False),
        sa.Column("cron", sa.String(256), nullable=False),
        sa.Column("timezone", sa.String(128), nullable=False),
        sa.Column("catch_up_minutes", sa.Integer(), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("next_at", DATETIME(fsp=6)),
        sa.Column("last_trigger_id", sa.String(64), sa.ForeignKey("trigger_record.id")),
        sa.CheckConstraint("revision > 0 AND catch_up_minutes > 0", name="ck_schedule_limits"),
        sa.CheckConstraint(
            "(enabled = 1 AND next_at IS NOT NULL) OR (enabled = 0 AND next_at IS NULL)",
            name="ck_schedule_cursor",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
    )
    op.create_index("ix_schedule_due", "schedule", ["enabled", "next_at", "job_id"])


def downgrade():
    op.drop_table("schedule")

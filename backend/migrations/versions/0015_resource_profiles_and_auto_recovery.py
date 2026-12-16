"""P4：节点能力标签、作业资源规格模板与受控自动恢复策略及追踪表。"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.mysql import DATETIME

revision = "0015"
down_revision = "0014"
branch_labels = None
depends_on = None

OPTIONS = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_0900_bin",
}


def upgrade() -> None:
    op.add_column("execution_node", sa.Column("labels", sa.JSON(), nullable=True))
    op.add_column("job", sa.Column("resource_profile", sa.String(32), nullable=True))
    op.add_column("job", sa.Column("auto_recovery_policy", sa.JSON(), nullable=True))

    op.create_table(
        "auto_recovery_attempt",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("crawl_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), nullable=False),
        sa.Column("root_crawl_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), nullable=False),
        sa.Column("job_id", sa.String(64), sa.ForeignKey("job.id"), nullable=False),
        sa.Column("project_id", sa.String(64), nullable=False),
        sa.Column("environment", sa.String(64), nullable=False),
        sa.Column("policy_revision", sa.BigInteger(), nullable=False),
        sa.Column("attempt_no", sa.Integer(), nullable=False),
        sa.Column("strategy", sa.String(16), nullable=False),
        sa.Column("trigger_reason", sa.String(32), nullable=False),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("scheduled_at", DATETIME(fsp=6), nullable=False),
        sa.Column("source_execution_id", sa.String(64), sa.ForeignKey("execution.id"), nullable=False),
        sa.Column("target_execution_id", sa.String(64), nullable=True),
        sa.Column("target_crawl_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), nullable=True),
        sa.Column("detail", sa.String(256), nullable=True),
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
        sa.UniqueConstraint("crawl_run_id", "source_execution_id", name="uq_ar_source_exec"),
        sa.CheckConstraint("attempt_no >= 1", name="ck_ar_attempt_no"),
        sa.CheckConstraint("policy_revision >= 1", name="ck_ar_policy_rev"),
        sa.CheckConstraint("strategy IN ('recover', 'rerun')", name="ck_ar_strategy"),
        sa.CheckConstraint(
            "trigger_reason IN ('runtime_failed', 'oom_killed', 'delivery_incomplete', 'unsafe_state')",
            name="ck_ar_trigger_reason",
        ),
        sa.CheckConstraint(
            "state IN ('SCHEDULED', 'EXECUTING', 'ACCEPTED', 'BLOCKED', 'EXHAUSTED', 'CANCELLED')",
            name="ck_ar_state",
        ),
        sa.Index("ix_ar_due", "state", "scheduled_at", "id"),
        sa.Index("ix_ar_job_window", "job_id", "environment", "created_at", "id"),
        sa.Index("ix_ar_root", "root_crawl_run_id", "attempt_no"),
        **OPTIONS,
    )


def downgrade() -> None:
    op.drop_table("auto_recovery_attempt")
    op.drop_column("job", "auto_recovery_policy")
    op.drop_column("job", "resource_profile")
    op.drop_column("execution_node", "labels")

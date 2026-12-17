"""RFC-002 Phase 3 Track C：为 run_business_metrics 增加样本试运行隔离列 is_dry_run，并新建权威脚本检查点表 run_checkpoint。"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.mysql import DATETIME

revision = "0017"
down_revision = "0016"
branch_labels = None
depends_on = None

OPTIONS = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_0900_bin",
}
TIME = DATETIME(fsp=6)
NOW = sa.text("CURRENT_TIMESTAMP(6)")


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        with op.batch_alter_table("run_business_metrics", recreate="always") as batch_op:
            batch_op.add_column(
                sa.Column("is_dry_run", sa.Boolean(), nullable=False, server_default="0")
            )
        op.create_index(
            "ix_rbm_scope_dry_time",
            "run_business_metrics",
            ["project_id", "environment", "is_dry_run", "started_at", "crawl_run_id"],
        )
    else:
        op.add_column(
            "run_business_metrics",
            sa.Column("is_dry_run", sa.Boolean(), nullable=False, server_default="0"),
        )
        op.create_index(
            "ix_rbm_scope_dry_time",
            "run_business_metrics",
            ["project_id", "environment", "is_dry_run", "started_at", "crawl_run_id"],
        )

    op.create_table(
        "run_checkpoint",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("crawl_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), nullable=False),
        sa.Column("execution_id", sa.String(64), sa.ForeignKey("execution.id"), nullable=False),
        sa.Column("attempt", sa.Integer(), nullable=False),
        sa.Column("owner_epoch", sa.BigInteger(), nullable=False),
        sa.Column("mode", sa.String(24), nullable=False),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("payload_json", sa.JSON(none_as_null=True), nullable=True),
        sa.Column("payload_sha256", sa.String(72), nullable=True),
        sa.Column("payload_bytes", sa.Integer(), nullable=True),
        sa.Column("cursor_summary", sa.JSON(none_as_null=True), nullable=True),
        sa.Column("error_code", sa.String(64), nullable=True),
        sa.Column("verified_at", TIME, nullable=False, server_default=NOW),
        sa.Column("created_at", TIME, nullable=False, server_default=NOW),
        sa.UniqueConstraint("execution_id", "owner_epoch", name="uq_cp_exec_epoch"),
        sa.CheckConstraint("attempt >= 1", name="ck_cp_attempt"),
        sa.CheckConstraint("owner_epoch >= 1", name="ck_cp_epoch"),
        sa.CheckConstraint("mode IN ('file_cursor')", name="ck_cp_mode"),
        sa.CheckConstraint("state IN ('COMMITTED', 'INVALID', 'MISSING')", name="ck_cp_state"),
        sa.CheckConstraint(
            "payload_bytes IS NULL OR (payload_bytes >= 0 AND payload_bytes <= 262144)",
            name="ck_cp_bytes",
        ),
        sa.Index("ix_cp_run_attempt", "crawl_run_id", "attempt", "owner_epoch", "id"),
        **OPTIONS,
    )


def downgrade() -> None:
    op.drop_table("run_checkpoint")
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        existing_idx = {
            idx["name"]
            for idx in sa.inspect(bind).get_indexes("run_business_metrics")
            if idx.get("name")
        }
        if "ix_rbm_scope_dry_time" in existing_idx:
            op.drop_index("ix_rbm_scope_dry_time", table_name="run_business_metrics")
        with op.batch_alter_table("run_business_metrics", recreate="always") as batch_op:
            batch_op.drop_column("is_dry_run")
        return

    op.drop_index("ix_rbm_scope_dry_time", table_name="run_business_metrics")
    op.drop_column("run_business_metrics", "is_dry_run")

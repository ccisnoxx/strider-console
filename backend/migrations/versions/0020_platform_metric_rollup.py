"""建立低基数平台业务指标增量投影表。"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.mysql import DATETIME

revision = "0020"
down_revision = "0019"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    is_sqlite = bind.dialect.name == "sqlite"
    time_col = sa.DateTime() if is_sqlite else DATETIME(fsp=6)
    now_default = sa.text("CURRENT_TIMESTAMP") if is_sqlite else sa.text("CURRENT_TIMESTAMP(6)")
    options = {} if is_sqlite else {
        "mysql_engine": "InnoDB",
        "mysql_charset": "utf8mb4",
        "mysql_collate": "utf8mb4_0900_bin",
    }
    op.create_table(
        "platform_metric_rollup",
        sa.Column("scope_key", sa.String(320), primary_key=True),
        sa.Column("metric_name", sa.String(64), nullable=False),
        sa.Column("project_id", sa.String(64), nullable=False),
        sa.Column("environment", sa.String(64), nullable=False),
        sa.Column("job_id", sa.String(64), nullable=True),
        sa.Column("acceptance_status", sa.String(24), nullable=True),
        sa.Column("value", sa.BigInteger(), nullable=False),
        sa.Column("updated_at", time_col, nullable=False, server_default=now_default),
        sa.Index("ix_platform_metric_rollup_scope", "project_id", "environment", "metric_name"),
        **options,
    )
    op.create_table(
        "platform_metric_rollup_state",
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("watermark", time_col, nullable=True),
        sa.Column("updated_at", time_col, nullable=False, server_default=now_default),
        **options,
    )


def downgrade() -> None:
    op.drop_table("platform_metric_rollup_state")
    op.drop_table("platform_metric_rollup")

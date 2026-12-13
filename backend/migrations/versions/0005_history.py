"""SC-204：按受理时的不可变范围索引历史；失败观察不覆盖成功观测。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import DATETIME

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade():
    for name, path in (("project_id", "$.project_id"), ("environment", "$.deployment.environment")):
        op.add_column(
            "crawl_run",
            sa.Column(
                name,
                sa.String(64),
                sa.Computed(f"JSON_UNQUOTE(JSON_EXTRACT(snapshot, '{path}'))", persisted=False),
            ),
        )
    op.create_index(
        "ix_run_history", "crawl_run", ["project_id", "environment", "created_at", "id"]
    )
    op.add_column("execution", sa.Column("observation_failed_at", DATETIME(fsp=6)))


def downgrade():
    op.drop_column("execution", "observation_failed_at")
    op.drop_index("ix_run_history", table_name="crawl_run")
    op.drop_column("crawl_run", "environment")
    op.drop_column("crawl_run", "project_id")

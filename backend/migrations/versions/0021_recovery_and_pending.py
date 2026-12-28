"""Console 观察时钟、待评估索引与排队胜出意图。旧记录没有精确时点，禁止按创建时间回填。"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.mysql import DATETIME

revision = "0021"
down_revision = "0020"
branch_labels = None
depends_on = None


def upgrade():
    stamp = sa.DateTime() if op.get_bind().dialect.name == "sqlite" else DATETIME(fsp=6)
    op.add_column("execution", sa.Column("unverified_since", stamp))
    op.add_column("crawl_run", sa.Column("recovery_failure_at", stamp))
    op.add_column("crawl_run", sa.Column("recovery_due_at", stamp))
    op.add_column("crawl_run", sa.Column("recovery_evaluation", sa.String(40)))
    op.create_index("ix_run_recovery_due", "crawl_run", ["recovery_due_at", "id"])
    op.add_column("pending_trigger", sa.Column("selected_trigger_id", sa.String(64)))


def downgrade():
    op.drop_column("pending_trigger", "selected_trigger_id")
    op.drop_index("ix_run_recovery_due", table_name="crawl_run")
    op.drop_column("crawl_run", "recovery_evaluation")
    op.drop_column("crawl_run", "recovery_due_at")
    op.drop_column("crawl_run", "recovery_failure_at")
    op.drop_column("execution", "unverified_since")

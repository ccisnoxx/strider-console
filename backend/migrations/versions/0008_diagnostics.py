"""SC-303：诊断快照与单对象处置意图。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import DATETIME

revision = "0008"
down_revision = "0007"
branch_labels = None
depends_on = None
OPTIONS = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_0900_bin",
}


def upgrade():
    op.create_table(
        "diagnostic_operation",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("crawl_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), nullable=False),
        sa.Column("account_id", sa.String(64), sa.ForeignKey("account.id"), nullable=False),
        sa.Column(
            "session_ref",
            sa.String(64),
            sa.ForeignKey("login_session.token_hash", ondelete="SET NULL"),
        ),
        sa.Column("kind", sa.String(16), nullable=False),
        sa.Column("scan_id", sa.String(64), sa.ForeignKey("diagnostic_operation.id")),
        sa.Column("ticket", sa.String(64)),
        sa.Column("send_fence", sa.String(64), unique=True),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("reason", sa.String(48)),
        sa.Column("report", sa.JSON),
        sa.Column(
            "created_at",
            DATETIME(fsp=6),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
        ),
        sa.Index("ix_diagnostic_pending", "state", "created_at"),
        **OPTIONS,
    )


def downgrade():
    op.drop_table("diagnostic_operation")

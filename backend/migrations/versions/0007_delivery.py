"""SC-205：保留提交身份与按运行、目标端修订的交付依据。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import DATETIME

revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None
OPTIONS = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_0900_bin",
}


def upgrade():
    op.create_table(
        "delivery_commit",
        sa.Column("crawl_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), primary_key=True),
        sa.Column("sink_id", sa.String(255), primary_key=True),
        sa.Column("commit_id", sa.String(32), primary_key=True),
        sa.Column("evidence", sa.JSON, nullable=False),
        **OPTIONS,
    )
    op.create_table(
        "delivery_summary",
        sa.Column("crawl_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), primary_key=True),
        sa.Column("sink_id", sa.String(255), primary_key=True),
        sa.Column("scope", sa.String(16), primary_key=True),
        sa.Column("revision", sa.Integer, primary_key=True),
        sa.Column("summary", sa.JSON, nullable=False),
        sa.Column("basis", sa.JSON, nullable=False),
        sa.Column(
            "created_at",
            DATETIME(fsp=6),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
        ),
        **OPTIONS,
    )


def downgrade():
    op.drop_table("delivery_summary")
    op.drop_table("delivery_commit")

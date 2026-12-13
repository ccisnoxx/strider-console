"""SC-206：执行检查时间、按作业环境去重的告警和待送通知。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import DATETIME

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None
OPTIONS = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_0900_bin",
}


def upgrade():
    op.add_column("execution", sa.Column("alert_due_at", DATETIME(fsp=6)))
    op.create_index("ix_alert_due", "execution", ["alert_due_at", "id"])
    # 只接管仍持有资源的旧运行，不重发历史故障。
    op.execute("""
        UPDATE execution e SET e.alert_due_at=UTC_TIMESTAMP(6)
        WHERE EXISTS (SELECT 1 FROM resource_claim c WHERE c.crawl_run_id=e.crawl_run_id)
    """)
    op.create_table(
        "alert_state",
        sa.Column("job_id", sa.String(64), primary_key=True),
        sa.Column("environment", sa.String(64), primary_key=True),
        sa.Column("conditions", sa.JSON, nullable=False),
        **OPTIONS,
    )
    op.create_table(
        "alert_notification",
        sa.Column("id", sa.BigInteger, primary_key=True),
        sa.Column("job_id", sa.String(64), nullable=False),
        sa.Column("environment", sa.String(64), nullable=False),
        sa.Column("reason", sa.String(32), nullable=False),
        sa.Column("payload", sa.JSON, nullable=False),
        sa.Column("attempts", sa.Integer, nullable=False, server_default="0"),
        sa.Column(
            "retry_at",
            DATETIME(fsp=6),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
        ),
        sa.Column("sent_at", DATETIME(fsp=6)),
        **OPTIONS,
    )
    op.create_index("ix_alert_send", "alert_notification", ["sent_at", "retry_at"])
    op.create_index(
        "ix_alert_order", "alert_notification", ["job_id", "environment", "reason", "sent_at", "id"]
    )


def downgrade():
    op.drop_table("alert_notification")
    op.drop_table("alert_state")
    op.drop_index("ix_alert_due", table_name="execution")
    op.drop_column("execution", "alert_due_at")

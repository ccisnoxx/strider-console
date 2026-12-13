"""SC-304：按执行分段的接续依据与幂等操作。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import DATETIME

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None
OPTIONS = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_0900_bin",
}


def upgrade():
    op.add_column(
        "execution", sa.Column("superseded", sa.Boolean, nullable=False, server_default="0")
    )
    op.add_column("execution", sa.Column("recovery", sa.JSON(none_as_null=True)))
    op.execute("""
        CREATE TRIGGER protect_execution_recovery BEFORE UPDATE ON execution
        FOR EACH ROW BEGIN
            IF NOT (CAST(OLD.recovery AS BINARY) <=> CAST(NEW.recovery AS BINARY))
               OR (OLD.superseded AND NOT NEW.superseded) THEN
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'immutable execution recovery';
            END IF;
        END
    """)
    op.create_table(
        "run_operation",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("crawl_run_id", sa.String(64), sa.ForeignKey("crawl_run.id"), nullable=False),
        sa.Column("execution_id", sa.String(64), sa.ForeignKey("execution.id"), nullable=False),
        sa.Column("account_id", sa.String(64), sa.ForeignKey("account.id"), nullable=False),
        sa.Column(
            "session_ref",
            sa.String(64),
            sa.ForeignKey("login_session.token_hash", ondelete="SET NULL"),
        ),
        sa.Column("kind", sa.String(16), nullable=False),
        sa.Column("request_key", sa.String(64), unique=True, nullable=False),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("reason", sa.String(48)),
        sa.Column("response", sa.JSON),
        sa.Column(
            "created_at",
            DATETIME(fsp=6),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
        ),
        sa.Index("ix_run_operation_pending", "state", "created_at"),
        **OPTIONS,
    )


def downgrade():
    op.drop_table("run_operation")
    op.execute("DROP TRIGGER protect_execution_recovery")
    op.drop_column("execution", "recovery")
    op.drop_column("execution", "superseded")

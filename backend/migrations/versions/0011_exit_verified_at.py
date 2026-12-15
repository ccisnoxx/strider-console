"""固化首次核实退出时间 exit_verified_at，与观测新鲜度 observed_at 语义解耦。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import DATETIME

revision = "0011"
down_revision = "0010"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("execution", sa.Column("exit_verified_at", DATETIME(fsp=6), nullable=True))
    op.execute(
        sa.text(
            """
            UPDATE execution e
            SET exit_verified_at = COALESCE(
                (
                    SELECT MIN(ev.observed_at)
                    FROM run_event ev
                    WHERE ev.execution_id = e.id AND ev.source = 'exit'
                ),
                e.observed_at,
                e.created_at
            )
            WHERE e.exit_status = 'VERIFIED' AND e.exit_verified_at IS NULL
            """
        )
    )


def downgrade():
    op.drop_column("execution", "exit_verified_at")

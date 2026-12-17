"""修复 MySQL 8 严格模式下 alert_notification.reason 列宽不足（32 -> 64），兼容 36 字符阶段告警码。"""

from alembic import op
import sqlalchemy as sa

revision = "0018"
down_revision = "0017"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        with op.batch_alter_table("alert_notification", recreate="always") as batch_op:
            batch_op.alter_column(
                "reason",
                existing_type=sa.String(32),
                type_=sa.String(64),
                existing_nullable=False,
            )
        return

    op.alter_column(
        "alert_notification",
        "reason",
        existing_type=sa.String(32),
        type_=sa.String(64),
        existing_nullable=False,
    )


def downgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        op.execute(
            "UPDATE alert_notification SET reason = SUBSTR(reason, 1, 32) WHERE LENGTH(reason) > 32"
        )
        with op.batch_alter_table("alert_notification", recreate="always") as batch_op:
            batch_op.alter_column(
                "reason",
                existing_type=sa.String(64),
                type_=sa.String(32),
                existing_nullable=False,
            )
        return

    op.execute(
        "UPDATE alert_notification SET reason = LEFT(reason, 32) WHERE CHAR_LENGTH(reason) > 32"
    )
    op.alter_column(
        "alert_notification",
        "reason",
        existing_type=sa.String(64),
        type_=sa.String(32),
        existing_nullable=False,
    )

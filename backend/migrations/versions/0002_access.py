"""SC-201：身份、项目环境成员、会话与只追加审计。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import DATETIME

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

OPTIONS = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_0900_bin",
}


def created_at():
    return sa.Column(
        "created_at",
        DATETIME(fsp=6),
        server_default=sa.text("CURRENT_TIMESTAMP(6)"),
        nullable=False,
    )


def upgrade():
    op.create_table(
        "account",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("username", sa.String(64), nullable=False, unique=True),
        sa.Column("password_hash", sa.String(256), nullable=False),
        created_at(),
        **OPTIONS,
    )
    op.create_table(
        "member",
        sa.Column("project_id", sa.String(64), sa.ForeignKey("project.id"), primary_key=True),
        sa.Column("environment", sa.String(64), primary_key=True),
        sa.Column("account_id", sa.String(64), sa.ForeignKey("account.id"), primary_key=True),
        sa.Column("role", sa.String(16), nullable=False),
        sa.CheckConstraint(
            "role IN ('viewer','developer','operator','admin')", name="ck_member_role"
        ),
        **OPTIONS,
    )
    op.create_table(
        "login_session",
        sa.Column("token_hash", sa.String(64), primary_key=True),
        sa.Column("account_id", sa.String(64), sa.ForeignKey("account.id"), nullable=False),
        sa.Column("expires_at", DATETIME(fsp=6), nullable=False),
        created_at(),
        **OPTIONS,
    )
    op.create_table(
        "audit_log",
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("account_id", sa.String(64)),
        sa.Column("action", sa.String(32), nullable=False),
        sa.Column("project_id", sa.String(64)),
        sa.Column("environment", sa.String(64)),
        sa.Column("object_id", sa.String(64)),
        sa.Column("role", sa.String(16)),
        sa.Column("previous_role", sa.String(16)),
        sa.Column("new_role", sa.String(16)),
        sa.Column("decision", sa.String(16), nullable=False),
        sa.Column("reason", sa.String(48), nullable=False),
        sa.Column("result", sa.String(48), nullable=False),
        sa.Column("trigger_id", sa.String(64)),
        created_at(),
        **OPTIONS,
    )
    op.create_index("ix_audit_scope", "audit_log", ["project_id", "environment", "created_at"])
    for operation in ("UPDATE", "DELETE"):
        op.execute(
            f"CREATE TRIGGER protect_audit_log_{operation} BEFORE {operation} ON audit_log "
            "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'immutable audit_log'"
        )


def downgrade():
    op.drop_table("audit_log")
    op.drop_table("login_session")
    op.drop_table("member")
    op.drop_table("account")

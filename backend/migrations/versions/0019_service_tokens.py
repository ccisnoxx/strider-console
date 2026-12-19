"""WP46：新增单作用域 CI/CD 服务令牌表 service_token（仅存储 SHA-256 哈希，绝不存明文）。"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.mysql import DATETIME

revision = "0019"
down_revision = "0018"
branch_labels = None
depends_on = None

OPTIONS = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_0900_bin",
}


def upgrade() -> None:
    bind = op.get_bind()
    is_sqlite = bind.dialect.name == "sqlite"
    time_col = sa.DateTime() if is_sqlite else DATETIME(fsp=6)
    now_default = sa.text("CURRENT_TIMESTAMP") if is_sqlite else sa.text("CURRENT_TIMESTAMP(6)")
    table_opts = {} if is_sqlite else OPTIONS

    op.create_table(
        "service_token",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("project_id", sa.String(64), sa.ForeignKey("project.id"), nullable=False),
        sa.Column("environment", sa.String(64), nullable=False),
        sa.Column("name", sa.String(64), nullable=False),
        sa.Column("profile", sa.String(32), nullable=False),
        sa.Column("token_prefix", sa.String(16), nullable=False),
        sa.Column("token_hash", sa.String(64), nullable=False, unique=True),
        sa.Column(
            "created_by",
            sa.String(64),
            sa.ForeignKey("account.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("expires_at", time_col, nullable=False),
        sa.Column("revoked_at", time_col, nullable=True),
        sa.Column(
            "revoked_by",
            sa.String(64),
            sa.ForeignKey("account.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("last_used_at", time_col, nullable=True),
        sa.Column("created_at", time_col, nullable=False, server_default=now_default),
        sa.CheckConstraint(
            "profile IN ('readonly_ci','release_publisher')",
            name="ck_service_token_profile",
        ),
        sa.Index("ix_service_token_scope", "project_id", "environment", "revoked_at", "expires_at"),
        **table_opts,
    )
    op.create_index(
        "ix_audit_scope_action",
        "audit_log",
        ["project_id", "environment", "action", "id"],
    )


def downgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        existing_idx = {idx["name"] for idx in sa.inspect(bind).get_indexes("audit_log")}
        if "ix_audit_scope_action" in existing_idx:
            op.drop_index("ix_audit_scope_action", table_name="audit_log")
    else:
        op.drop_index("ix_audit_scope_action", table_name="audit_log")
    op.drop_table("service_token")

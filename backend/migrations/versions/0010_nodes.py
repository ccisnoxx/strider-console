"""SC-401：跨部署共享的节点准入与配额。"""

import sqlalchemy as sa
from alembic import op

revision = "0010"
down_revision = "0009"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "execution_node",
        sa.Column("project_id", sa.String(64), sa.ForeignKey("project.id"), primary_key=True),
        sa.Column("environment", sa.String(64), primary_key=True),
        sa.Column("pool", sa.String(64), primary_key=True),
        sa.Column("node_id", sa.String(64), primary_key=True),
        sa.Column("capacity", sa.Integer, nullable=False),
        sa.Column("accepting", sa.Boolean, nullable=False),
        sa.CheckConstraint("capacity BETWEEN 1 AND 256", name="ck_node_capacity"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
    )
    op.add_column("audit_log", sa.Column("pool", sa.String(64)))


def downgrade():
    if op.get_bind().scalar(sa.text("SELECT 1 FROM execution_node LIMIT 1")):
        raise RuntimeError("不能丢弃已登记的节点、停收状态和资源账关联")
    op.drop_column("audit_log", "pool")
    op.drop_table("execution_node")

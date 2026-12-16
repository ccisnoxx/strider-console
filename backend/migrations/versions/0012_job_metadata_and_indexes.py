"""P1 / WP3：补充作业业务元数据、独立元数据修订号、计划暂停原因与触发索引。"""

import sqlalchemy as sa
from alembic import op

revision = "0012"
down_revision = "0011"
branch_labels = None
depends_on = None


def upgrade():
    dialect = op.get_bind().dialect.name
    op.add_column("job", sa.Column("display_name", sa.String(128), nullable=True))
    op.add_column("job", sa.Column("description", sa.String(512), nullable=True))
    op.add_column("job", sa.Column("owner_account_id", sa.String(64), nullable=True))
    op.add_column("job", sa.Column("tags", sa.JSON, nullable=True))
    op.add_column("job", sa.Column("source_summary", sa.String(256), nullable=True))
    op.add_column("job", sa.Column("sink_summary", sa.String(256), nullable=True))
    op.add_column("job", sa.Column("runbook_note", sa.Text, nullable=True))
    op.add_column(
        "job",
        sa.Column("metadata_revision", sa.BigInteger, nullable=False, server_default="1"),
    )
    if dialect != "sqlite":
        op.create_foreign_key(
            "fk_job_owner_account",
            "job",
            "account",
            ["owner_account_id"],
            ["id"],
            ondelete="SET NULL",
        )
        op.create_check_constraint(
            "ck_job_metadata_revision", "job", "metadata_revision > 0"
        )
    op.add_column("schedule", sa.Column("pause_reason", sa.String(256), nullable=True))
    op.create_index("ix_trigger_job_recent", "trigger_record", ["job_id", "created_at", "id"])


def downgrade():
    dialect = op.get_bind().dialect.name
    op.drop_index("ix_trigger_job_recent", table_name="trigger_record")
    op.drop_column("schedule", "pause_reason")
    if dialect != "sqlite":
        op.drop_constraint("ck_job_metadata_revision", "job", type_="check")
        op.drop_constraint("fk_job_owner_account", "job", type_="foreignkey")
    op.drop_column("job", "metadata_revision")
    op.drop_column("job", "runbook_note")
    op.drop_column("job", "sink_summary")
    op.drop_column("job", "source_summary")
    op.drop_column("job", "tags")
    op.drop_column("job", "owner_account_id")
    op.drop_column("job", "description")
    op.drop_column("job", "display_name")

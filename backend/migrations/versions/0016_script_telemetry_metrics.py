"""RFC-002 Phase 2：扩展 run_business_metrics 纳入 not_instrumented 完整度态与无队列脚本进度列。"""

from alembic import op
import sqlalchemy as sa

revision = "0016"
down_revision = "0015"
branch_labels = None
depends_on = None

_OLD_COMPLETENESS = "telemetry_completeness IN ('complete', 'partial_gaps', 'legacy_only', 'unavailable')"
_NEW_COMPLETENESS = (
    "telemetry_completeness IN ('complete', 'partial_gaps', 'legacy_only', 'unavailable', 'not_instrumented')"
)
_SCRIPT_COUNTS_CHECK = (
    "(script_processed IS NULL OR script_processed >= 0) "
    "AND (script_written IS NULL OR script_written >= 0) "
    "AND (script_errors IS NULL OR script_errors >= 0)"
)


def _sqlite_named_checks(bind) -> set[str]:
    return {
        c["name"]
        for c in sa.inspect(bind).get_check_constraints("run_business_metrics")
        if c.get("name")
    }


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        existing_checks = _sqlite_named_checks(bind)
        with op.batch_alter_table("run_business_metrics", recreate="always") as batch_op:
            if "ck_rbm_completeness" in existing_checks:
                batch_op.drop_constraint("ck_rbm_completeness", type_="check")
            batch_op.create_check_constraint("ck_rbm_completeness", _NEW_COMPLETENESS)
            batch_op.add_column(sa.Column("current_stage", sa.String(48), nullable=True))
            batch_op.add_column(sa.Column("script_processed", sa.BigInteger(), nullable=True))
            batch_op.add_column(sa.Column("script_written", sa.BigInteger(), nullable=True))
            batch_op.add_column(sa.Column("script_errors", sa.BigInteger(), nullable=True))
            batch_op.add_column(sa.Column("script_artifact_reports", sa.JSON(), nullable=True))
            batch_op.create_check_constraint("ck_rbm_script_counts", _SCRIPT_COUNTS_CHECK)
        return

    op.drop_constraint("ck_rbm_completeness", "run_business_metrics", type_="check")
    op.create_check_constraint("ck_rbm_completeness", "run_business_metrics", _NEW_COMPLETENESS)
    op.add_column("run_business_metrics", sa.Column("current_stage", sa.String(48), nullable=True))
    op.add_column("run_business_metrics", sa.Column("script_processed", sa.BigInteger(), nullable=True))
    op.add_column("run_business_metrics", sa.Column("script_written", sa.BigInteger(), nullable=True))
    op.add_column("run_business_metrics", sa.Column("script_errors", sa.BigInteger(), nullable=True))
    op.add_column("run_business_metrics", sa.Column("script_artifact_reports", sa.JSON(), nullable=True))
    op.create_check_constraint("ck_rbm_script_counts", "run_business_metrics", _SCRIPT_COUNTS_CHECK)


def downgrade() -> None:
    op.execute(
        sa.text(
            "UPDATE run_business_metrics "
            "SET telemetry_completeness = 'legacy_only' "
            "WHERE telemetry_completeness = 'not_instrumented'"
        )
    )
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        existing_checks = _sqlite_named_checks(bind)
        with op.batch_alter_table("run_business_metrics", recreate="always") as batch_op:
            if "ck_rbm_script_counts" in existing_checks:
                batch_op.drop_constraint("ck_rbm_script_counts", type_="check")
            batch_op.drop_column("script_artifact_reports")
            batch_op.drop_column("script_errors")
            batch_op.drop_column("script_written")
            batch_op.drop_column("script_processed")
            batch_op.drop_column("current_stage")
            if "ck_rbm_completeness" in existing_checks:
                batch_op.drop_constraint("ck_rbm_completeness", type_="check")
            batch_op.create_check_constraint("ck_rbm_completeness", _OLD_COMPLETENESS)
        return

    op.drop_constraint("ck_rbm_script_counts", "run_business_metrics", type_="check")
    op.drop_column("run_business_metrics", "script_artifact_reports")
    op.drop_column("run_business_metrics", "script_errors")
    op.drop_column("run_business_metrics", "script_written")
    op.drop_column("run_business_metrics", "script_processed")
    op.drop_column("run_business_metrics", "current_stage")
    op.drop_constraint("ck_rbm_completeness", "run_business_metrics", type_="check")
    op.create_check_constraint("ck_rbm_completeness", "run_business_metrics", _OLD_COMPLETENESS)

"""SC-111：平台持久化、执行身份与冻结修订。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "project",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("repository", sa.String(length=512), nullable=False),
        sa.Column(
            "created_at",
            mysql.DATETIME(fsp=6),
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
        mysql_engine="InnoDB",
    )
    op.create_table(
        "release",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("project_id", sa.String(length=64), nullable=False),
        sa.Column("git_sha", sa.String(length=40), nullable=False),
        sa.Column("image_digest", sa.String(length=128), nullable=False),
        sa.Column("lock_digest", sa.String(length=128), nullable=False),
        sa.Column("manifest", sa.Text(), nullable=False),
        sa.Column("registry", sa.JSON(), nullable=False),
        sa.Column("framework_version", sa.String(length=64), nullable=False),
        sa.Column("validation", sa.JSON(), nullable=False),
        sa.Column(
            "created_at",
            mysql.DATETIME(fsp=6),
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["project.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("project_id", "id", name="uq_release_project"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
        mysql_engine="InnoDB",
    )
    op.create_table(
        "deployment",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("project_id", sa.String(length=64), nullable=False),
        sa.Column("release_id", sa.String(length=64), nullable=False),
        sa.Column("environment", sa.String(length=64), nullable=False),
        sa.Column("pool", sa.String(length=64), nullable=False),
        sa.Column("control_ref", sa.String(length=128), nullable=False),
        sa.Column("namespace", sa.String(length=192), nullable=False),
        sa.Column("config_revision", sa.String(length=64), nullable=False),
        sa.Column("binding_revision", sa.String(length=64), nullable=False),
        sa.Column("bindings", sa.JSON(), nullable=False),
        sa.Column("readiness", sa.JSON(), nullable=False),
        sa.Column(
            "created_at",
            mysql.DATETIME(fsp=6),
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "release_id"],
            ["release.project_id", "release.id"],
            name="fk_deploy_release",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("project_id", "id", name="uq_deploy_project"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
        mysql_engine="InnoDB",
    )
    op.create_table(
        "job",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("project_id", sa.String(length=64), nullable=False),
        sa.Column("deployment_id", sa.String(length=64), nullable=False),
        sa.Column("revision", sa.BigInteger(), nullable=False),
        sa.Column("entry", sa.String(length=64), nullable=False),
        sa.Column("parameters", sa.JSON(), nullable=False),
        sa.Column("mutex_rules", sa.JSON(), nullable=False),
        sa.Column("acceptance_rules", sa.JSON(), nullable=False),
        sa.Column("recovery_mode", sa.String(length=32), nullable=False),
        sa.Column(
            "created_at",
            mysql.DATETIME(fsp=6),
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "deployment_id"],
            ["deployment.project_id", "deployment.id"],
            name="fk_job_deploy",
        ),
        sa.PrimaryKeyConstraint("id"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
        mysql_engine="InnoDB",
    )
    op.create_table(
        "trigger_record",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("job_id", sa.String(length=64), nullable=False),
        sa.Column("trigger_key", sa.String(length=384), nullable=False),
        sa.Column("source", sa.String(length=32), nullable=False),
        sa.Column("caller", sa.String(length=128), nullable=False),
        sa.Column("request_digest", sa.String(length=64), nullable=False),
        sa.Column("scheduled_at", mysql.DATETIME(fsp=6), nullable=True),
        sa.Column("decision", sa.String(length=16), nullable=False),
        sa.Column("blocked_by", sa.String(length=64), nullable=True),
        sa.Column("reason", sa.String(length=512), nullable=True),
        sa.Column("response", sa.JSON(), nullable=False),
        sa.Column(
            "created_at",
            mysql.DATETIME(fsp=6),
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "decision IN ('ACCEPTED', 'SKIPPED', 'BLOCKED')", name="ck_trigger_decision"
        ),
        sa.ForeignKeyConstraint(
            ["job_id"],
            ["job.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("job_id", "trigger_key", name="uq_trigger_key"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
        mysql_engine="InnoDB",
    )
    op.create_table(
        "crawl_run",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("trigger_id", sa.String(length=64), nullable=False),
        sa.Column("runtime_run_id", sa.String(length=64), nullable=False),
        sa.Column("parent_run_id", sa.String(length=64), nullable=True),
        sa.Column("snapshot", sa.JSON(), nullable=False),
        sa.Column(
            "acceptance_status", sa.String(length=24), server_default="PENDING", nullable=False
        ),
        sa.Column(
            "created_at",
            mysql.DATETIME(fsp=6),
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["parent_run_id"],
            ["crawl_run.id"],
        ),
        sa.ForeignKeyConstraint(
            ["trigger_id"],
            ["trigger_record.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("runtime_run_id", name="uq_runtime_run"),
        sa.UniqueConstraint("trigger_id", name="uq_run_trigger"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
        mysql_engine="InnoDB",
    )
    op.create_table(
        "execution",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("crawl_run_id", sa.String(length=64), nullable=False),
        sa.Column("control_run_id", sa.String(length=64), nullable=False),
        sa.Column("role", sa.String(length=32), nullable=False),
        sa.Column("slot", sa.Integer(), nullable=False),
        sa.Column("attempt", sa.Integer(), nullable=False),
        sa.Column("control_ref", sa.String(length=128), nullable=False),
        sa.Column("namespace", sa.String(length=192), nullable=False),
        sa.Column("desired_state", sa.String(length=8), server_default="RUN", nullable=False),
        sa.Column("control_status", sa.String(length=32), nullable=True),
        sa.Column("activation_stage", sa.String(length=32), nullable=True),
        sa.Column("owner_epoch", sa.BigInteger(), nullable=True),
        sa.Column("exit_status", sa.String(length=24), server_default="PENDING", nullable=False),
        sa.Column("exit_code", sa.Integer(), nullable=True),
        sa.Column(
            "evidence_status", sa.String(length=24), server_default="PENDING", nullable=False
        ),
        sa.Column("observed_at", mysql.DATETIME(fsp=6), nullable=True),
        sa.Column(
            "created_at",
            mysql.DATETIME(fsp=6),
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["crawl_run_id"],
            ["crawl_run.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("control_run_id", name="uq_control_run"),
        sa.UniqueConstraint("crawl_run_id", "id", name="uq_execution_run"),
        sa.UniqueConstraint("crawl_run_id", "role", "slot", "attempt", name="uq_execution_slot"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
        mysql_engine="InnoDB",
    )
    op.create_table(
        "resource_claim",
        sa.Column("resource_key", sa.String(length=512), nullable=False),
        sa.Column("crawl_run_id", sa.String(length=64), nullable=True),
        sa.Column("generation", sa.BigInteger(), nullable=False),
        sa.Column("reason", sa.String(length=256), nullable=True),
        sa.CheckConstraint("generation > 0", name="ck_claim_generation"),
        sa.ForeignKeyConstraint(
            ["crawl_run_id"],
            ["crawl_run.id"],
        ),
        sa.PrimaryKeyConstraint("resource_key"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
        mysql_engine="InnoDB",
    )
    op.create_table(
        "dispatch_outbox",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("execution_id", sa.String(length=64), nullable=False),
        sa.Column("action", sa.String(length=8), nullable=False),
        sa.Column("request_digest", sa.String(length=64), nullable=False),
        sa.Column("claim_epoch", sa.BigInteger(), server_default="0", nullable=False),
        sa.Column("lease_until", mysql.DATETIME(fsp=6), nullable=True),
        sa.Column("phase", sa.String(length=24), server_default="PENDING", nullable=False),
        sa.Column(
            "retry_at",
            mysql.DATETIME(fsp=6),
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
            nullable=False,
        ),
        sa.Column("confirmation", sa.JSON(), nullable=True),
        sa.Column(
            "created_at",
            mysql.DATETIME(fsp=6),
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
            nullable=False,
        ),
        sa.CheckConstraint("action IN ('START','STOP')", name="ck_dispatch_action"),
        sa.ForeignKeyConstraint(
            ["execution_id"],
            ["execution.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("execution_id", "action", name="uq_dispatch_action"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
        mysql_engine="InnoDB",
    )
    op.create_index("ix_dispatch_due", "dispatch_outbox", ["phase", "retry_at"], unique=False)
    op.create_table(
        "run_event",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("crawl_run_id", sa.String(length=64), nullable=False),
        sa.Column("execution_id", sa.String(length=64), nullable=True),
        sa.Column("source", sa.String(length=64), nullable=False),
        sa.Column("owner_epoch", sa.BigInteger(), nullable=True),
        sa.Column("event_key", sa.String(length=384), nullable=False),
        sa.Column("occurred_at", mysql.DATETIME(fsp=6), nullable=False),
        sa.Column(
            "observed_at",
            mysql.DATETIME(fsp=6),
            server_default=sa.text("CURRENT_TIMESTAMP(6)"),
            nullable=False,
        ),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.ForeignKeyConstraint(
            ["crawl_run_id", "execution_id"],
            ["execution.crawl_run_id", "execution.id"],
            name="fk_event_execution",
        ),
        sa.ForeignKeyConstraint(
            ["crawl_run_id"],
            ["crawl_run.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("crawl_run_id", "source", "event_key", name="uq_run_event"),
        mysql_charset="utf8mb4",
        mysql_collate="utf8mb4_0900_bin",
        mysql_engine="InnoDB",
    )

    # 业务状态可继续推进；快照与路由不能被后来的作业或部署覆盖。
    append_only = ("release", "deployment", "trigger_record", "run_event")
    frozen_fields = {
        "crawl_run": "id trigger_id runtime_run_id parent_run_id created_at",
        "execution": "id crawl_run_id control_run_id role slot attempt control_ref namespace created_at",
        "dispatch_outbox": "id execution_id action request_digest created_at",
    }
    # 同时拦截以 DELETE + INSERT 替换已冻结的记录。
    for operation, tables in (("UPDATE", append_only), ("DELETE", (*append_only, *frozen_fields))):
        for table in tables:
            op.execute(
                f"CREATE TRIGGER protect_{table}_{operation} BEFORE {operation} ON `{table}` "
                f"FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'immutable {table}'"
            )

    for table, fields in frozen_fields.items():
        unchanged = " AND ".join(f"(OLD.`{field}` <=> NEW.`{field}`)" for field in fields.split())
        if table == "crawl_run":
            # MySQL JSON 比较认为 4 与 4.0 相等，派发摘要却区分二者。
            unchanged += " AND (CAST(OLD.snapshot AS BINARY) <=> CAST(NEW.snapshot AS BINARY))"
        op.execute(
            f"CREATE TRIGGER protect_{table}_UPDATE BEFORE UPDATE ON `{table}` "
            f"FOR EACH ROW BEGIN IF NOT ({unchanged}) THEN "
            f"SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'immutable {table} identity'; "
            "END IF; END"
        )

    op.execute("""
        CREATE TRIGGER accepted_run BEFORE INSERT ON crawl_run FOR EACH ROW
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM trigger_record WHERE id = NEW.trigger_id AND decision = 'ACCEPTED'
            ) THEN
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'run requires accepted trigger';
            END IF;
        END
    """)


def downgrade():
    op.drop_table("run_event")
    op.drop_index("ix_dispatch_due", table_name="dispatch_outbox")
    op.drop_table("dispatch_outbox")
    op.drop_table("resource_claim")
    op.drop_table("execution")
    op.drop_table("crawl_run")
    op.drop_table("trigger_record")
    op.drop_table("job")
    op.drop_table("deployment")
    op.drop_table("release")
    op.drop_table("project")

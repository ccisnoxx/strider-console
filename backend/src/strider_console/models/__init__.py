"""平台 SQLAlchemy Core 表。修订、身份与状态分开，所有标识按原值比较。"""

import sqlalchemy as sa
from sqlalchemy.dialects.mysql import DATETIME

metadata = sa.MetaData()
OPTIONS = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_0900_bin",
}
ID = sa.String(64)
TIME = DATETIME(fsp=6)
NOW = sa.text("CURRENT_TIMESTAMP(6)")


def table(name, *columns):
    return sa.Table(name, metadata, *columns, **OPTIONS)


def created_at():
    return sa.Column("created_at", TIME, nullable=False, server_default=NOW)


project = table(
    "project",
    sa.Column("id", ID, primary_key=True),
    sa.Column("repository", sa.String(512), nullable=False),
    created_at(),
)

release = table(
    "release",
    sa.Column("id", ID, primary_key=True),
    sa.Column("project_id", ID, sa.ForeignKey(project.c.id), nullable=False),
    sa.Column("git_sha", sa.String(40), nullable=False),
    sa.Column("image_digest", sa.String(128), nullable=False),
    sa.Column("lock_digest", sa.String(128), nullable=False),
    sa.Column("manifest", sa.Text, nullable=False),
    sa.Column("registry", sa.JSON, nullable=False),
    sa.Column("framework_version", ID, nullable=False),
    sa.Column("validation", sa.JSON, nullable=False),
    created_at(),
    sa.UniqueConstraint("project_id", "id", name="uq_release_project"),
)

deployment = table(
    "deployment",
    sa.Column("id", ID, primary_key=True),
    sa.Column("project_id", ID, nullable=False),
    sa.Column("release_id", ID, nullable=False),
    sa.Column("environment", ID, nullable=False),
    sa.Column("pool", ID, nullable=False),
    sa.Column("control_ref", sa.String(128), nullable=False),
    sa.Column("namespace", sa.String(192), nullable=False),
    sa.Column("config_revision", ID, nullable=False),
    sa.Column("binding_revision", ID, nullable=False),
    sa.Column("bindings", sa.JSON, nullable=False),
    sa.Column("readiness", sa.JSON, nullable=False),
    created_at(),
    sa.ForeignKeyConstraint(
        ["project_id", "release_id"], [release.c.project_id, release.c.id], name="fk_deploy_release"
    ),
    sa.UniqueConstraint("project_id", "id", name="uq_deploy_project"),
)

execution_node = table(
    "execution_node",
    sa.Column("project_id", ID, sa.ForeignKey(project.c.id), primary_key=True),
    sa.Column("environment", ID, primary_key=True),
    sa.Column("pool", ID, primary_key=True),
    sa.Column("node_id", ID, primary_key=True),
    sa.Column("capacity", sa.Integer, nullable=False),
    sa.Column("accepting", sa.Boolean, nullable=False),
    sa.CheckConstraint("capacity BETWEEN 1 AND 256", name="ck_node_capacity"),
)

deployment_default = table(
    "deployment_default",
    sa.Column("project_id", ID, primary_key=True),
    sa.Column("environment", ID, primary_key=True),
    sa.Column("deployment_id", ID, nullable=False),
    sa.Column("revision", sa.BigInteger, nullable=False),
    sa.ForeignKeyConstraint(
        ["project_id", "deployment_id"],
        ["deployment.project_id", "deployment.id"],
        name="fk_default_deploy",
    ),
)

job = table(
    "job",
    sa.Column("id", ID, primary_key=True),
    sa.Column("project_id", ID, nullable=False),
    sa.Column("deployment_id", ID, nullable=False),
    sa.Column("revision", sa.BigInteger, nullable=False),
    sa.Column("entry", ID, nullable=False),
    sa.Column("parameters", sa.JSON, nullable=False),
    sa.Column("mutex_rules", sa.JSON, nullable=False),
    sa.Column("acceptance_rules", sa.JSON, nullable=False),
    sa.Column("recovery_mode", sa.String(32), nullable=False),
    created_at(),
    sa.ForeignKeyConstraint(
        ["project_id", "deployment_id"],
        [deployment.c.project_id, deployment.c.id],
        name="fk_job_deploy",
    ),
)

schedule = table(
    "schedule",
    sa.Column("id", ID, primary_key=True),
    sa.Column("job_id", ID, sa.ForeignKey("job.id"), nullable=False, unique=True),
    sa.Column("environment", ID, nullable=False),
    sa.Column("revision", sa.BigInteger(), nullable=False),
    sa.Column("cron", sa.String(256), nullable=False),
    sa.Column("timezone", sa.String(128), nullable=False),
    sa.Column("catch_up_minutes", sa.Integer(), nullable=False),
    sa.Column("enabled", sa.Boolean(), nullable=False),
    sa.Column("next_at", TIME),
    sa.Column("last_trigger_id", ID, sa.ForeignKey("trigger_record.id")),
    sa.CheckConstraint("revision > 0 AND catch_up_minutes > 0", name="ck_schedule_limits"),
    sa.CheckConstraint(
        "(enabled = 1 AND next_at IS NOT NULL) OR (enabled = 0 AND next_at IS NULL)",
        name="ck_schedule_cursor",
    ),
    sa.Index("ix_schedule_due", "enabled", "next_at", "job_id"),
)

trigger_record = table(
    "trigger_record",
    sa.Column("id", ID, primary_key=True),
    sa.Column("job_id", ID, sa.ForeignKey(job.c.id), nullable=False),
    sa.Column("trigger_key", sa.String(384), nullable=False),
    sa.Column("source", sa.String(32), nullable=False),
    sa.Column("caller", sa.String(128), nullable=False),
    sa.Column("request_digest", ID, nullable=False),
    sa.Column("scheduled_at", TIME),
    sa.Column("decision", sa.String(16), nullable=False),
    sa.Column("blocked_by", ID),
    sa.Column("reason", sa.String(512)),
    sa.Column("response", sa.JSON, nullable=False),
    created_at(),
    sa.UniqueConstraint("job_id", "trigger_key", name="uq_trigger_key"),
    sa.CheckConstraint(
        "decision IN ('ACCEPTED', 'SKIPPED', 'BLOCKED')", name="ck_trigger_decision"
    ),
)

crawl_run = table(
    "crawl_run",
    sa.Column("id", ID, primary_key=True),
    sa.Column("trigger_id", ID, sa.ForeignKey(trigger_record.c.id), nullable=False),
    sa.Column("runtime_run_id", ID, nullable=False),
    sa.Column("parent_run_id", ID, sa.ForeignKey("crawl_run.id")),
    sa.Column("snapshot", sa.JSON, nullable=False),
    sa.Column(
        "project_id",
        ID,
        sa.Computed("JSON_UNQUOTE(JSON_EXTRACT(snapshot, '$.project_id'))", persisted=False),
    ),
    sa.Column(
        "environment",
        ID,
        sa.Computed(
            "JSON_UNQUOTE(JSON_EXTRACT(snapshot, '$.deployment.environment'))", persisted=False
        ),
    ),
    sa.Column("acceptance_status", sa.String(24), nullable=False, server_default="PENDING"),
    created_at(),
    sa.Index("ix_run_history", "project_id", "environment", "created_at", "id"),
    sa.UniqueConstraint("trigger_id", name="uq_run_trigger"),
    sa.UniqueConstraint("runtime_run_id", name="uq_runtime_run"),
)

execution = table(
    "execution",
    sa.Column("id", ID, primary_key=True),
    sa.Column("crawl_run_id", ID, sa.ForeignKey(crawl_run.c.id), nullable=False),
    sa.Column("control_run_id", ID, nullable=False),
    sa.Column("role", sa.String(32), nullable=False),
    sa.Column("slot", sa.Integer, nullable=False),
    sa.Column("attempt", sa.Integer, nullable=False),
    sa.Column("superseded", sa.Boolean, nullable=False, server_default="0"),
    sa.Column("recovery", sa.JSON(none_as_null=True)),

    sa.Column("control_ref", sa.String(128), nullable=False),
    sa.Column("namespace", sa.String(192), nullable=False),
    sa.Column("desired_state", sa.String(8), nullable=False, server_default="RUN"),
    sa.Column("control_status", sa.String(32)),
    sa.Column("activation_stage", sa.String(32)),
    sa.Column("owner_epoch", sa.BigInteger),
    sa.Column("exit_status", sa.String(24), nullable=False, server_default="PENDING"),
    sa.Column("exit_code", sa.Integer),
    sa.Column("exit_verified_at", TIME),
    sa.Column("evidence_status", sa.String(24), nullable=False, server_default="PENDING"),
    sa.Column("observed_at", TIME),
    sa.Column("observation_failed_at", TIME),
    sa.Column("alert_due_at", TIME),
    sa.Index("ix_alert_due", "alert_due_at", "id"),
    created_at(),
    sa.UniqueConstraint("control_run_id", name="uq_control_run"),
    sa.UniqueConstraint("crawl_run_id", "role", "slot", "attempt", name="uq_execution_slot"),
    sa.UniqueConstraint("crawl_run_id", "id", name="uq_execution_run"),
)

dispatch_outbox = table(
    "dispatch_outbox",
    sa.Column("id", ID, primary_key=True),
    sa.Column("execution_id", ID, sa.ForeignKey(execution.c.id), nullable=False),
    sa.Column("action", sa.String(8), nullable=False),
    sa.Column("request_digest", ID, nullable=False),
    sa.Column("claim_epoch", sa.BigInteger, nullable=False, server_default="0"),
    sa.Column("lease_until", TIME),
    sa.Column("phase", sa.String(24), nullable=False, server_default="PENDING"),
    sa.Column("retry_at", TIME, nullable=False, server_default=NOW),
    sa.Column("confirmation", sa.JSON),
    created_at(),
    sa.UniqueConstraint("execution_id", "action", name="uq_dispatch_action"),
    sa.CheckConstraint("action IN ('START','STOP')", name="ck_dispatch_action"),
    sa.Index("ix_dispatch_due", "phase", "retry_at"),
)

resource_claim = table(
    "resource_claim",
    sa.Column("resource_key", sa.String(512), primary_key=True),
    sa.Column("crawl_run_id", ID, sa.ForeignKey(crawl_run.c.id)),
    sa.Column("generation", sa.BigInteger, nullable=False),
    sa.Column("reason", sa.String(256)),
    sa.CheckConstraint("generation > 0", name="ck_claim_generation"),
)

run_event = table(
    "run_event",
    sa.Column("id", ID, primary_key=True),
    sa.Column("crawl_run_id", ID, sa.ForeignKey(crawl_run.c.id), nullable=False),
    sa.Column("execution_id", ID),
    sa.Column("source", ID, nullable=False),
    sa.Column("owner_epoch", sa.BigInteger),
    sa.Column("event_key", sa.String(384), nullable=False),
    sa.Column("occurred_at", TIME, nullable=False),
    sa.Column("observed_at", TIME, nullable=False, server_default=NOW),
    sa.Column("payload", sa.JSON, nullable=False),
    sa.ForeignKeyConstraint(
        ["crawl_run_id", "execution_id"],
        [execution.c.crawl_run_id, execution.c.id],
        name="fk_event_execution",
    ),
    sa.UniqueConstraint("crawl_run_id", "source", "event_key", name="uq_run_event"),
)


account = table(
    "account",
    sa.Column("id", ID, primary_key=True),
    sa.Column("username", ID, nullable=False, unique=True),
    sa.Column("password_hash", sa.String(256), nullable=False),
    created_at(),
)

member = table(
    "member",
    sa.Column("project_id", ID, sa.ForeignKey(project.c.id), primary_key=True),
    sa.Column("environment", ID, primary_key=True),
    sa.Column("account_id", ID, sa.ForeignKey(account.c.id), primary_key=True),
    sa.Column("role", sa.String(16), nullable=False),
    sa.CheckConstraint("role IN ('viewer','developer','operator','admin')", name="ck_member_role"),
)

login_session = table(
    "login_session",
    sa.Column("token_hash", ID, primary_key=True),
    sa.Column("account_id", ID, sa.ForeignKey(account.c.id), nullable=False),
    sa.Column("expires_at", TIME, nullable=False),
    created_at(),
)

audit_log = table(
    "audit_log",
    sa.Column("id", sa.BigInteger, primary_key=True),
    sa.Column("account_id", ID),
    sa.Column("action", sa.String(32), nullable=False),
    sa.Column("project_id", ID),
    sa.Column("environment", ID),
    sa.Column("object_id", ID),
    sa.Column("pool", ID),
    sa.Column("role", sa.String(16)),
    sa.Column("previous_role", sa.String(16)),
    sa.Column("new_role", sa.String(16)),
    sa.Column("decision", sa.String(16), nullable=False),
    sa.Column("reason", sa.String(48), nullable=False),
    sa.Column("result", sa.String(48), nullable=False),
    sa.Column("trigger_id", sa.String(64)),
    created_at(),
    sa.Index("ix_audit_scope", "project_id", "environment", "created_at"),
)

alert_state = table(
    "alert_state",
    sa.Column("job_id", ID, primary_key=True),
    sa.Column("environment", ID, primary_key=True),
    sa.Column("conditions", sa.JSON, nullable=False),
)

alert_notification = table(
    "alert_notification",
    sa.Column("id", sa.BigInteger, primary_key=True),
    sa.Column("job_id", ID, nullable=False),
    sa.Column("environment", ID, nullable=False),
    sa.Column("reason", sa.String(32), nullable=False),
    sa.Column("payload", sa.JSON, nullable=False),
    sa.Column("attempts", sa.Integer, nullable=False, server_default="0"),
    sa.Column("retry_at", TIME, nullable=False, server_default=NOW),
    sa.Column("sent_at", TIME),
    sa.Index("ix_alert_send", "sent_at", "retry_at"),
    sa.Index("ix_alert_order", "job_id", "environment", "reason", "sent_at", "id"),
)

delivery_commit = table(
    "delivery_commit",
    sa.Column("crawl_run_id", ID, sa.ForeignKey(crawl_run.c.id), primary_key=True),
    sa.Column("sink_id", sa.String(255), primary_key=True),
    sa.Column("commit_id", sa.String(32), primary_key=True),
    sa.Column("evidence", sa.JSON, nullable=False),
)

delivery_summary = table(
    "delivery_summary",
    sa.Column("crawl_run_id", ID, sa.ForeignKey(crawl_run.c.id), primary_key=True),
    sa.Column("sink_id", sa.String(255), primary_key=True),
    sa.Column("scope", sa.String(16), primary_key=True),
    sa.Column("revision", sa.Integer, primary_key=True),
    sa.Column("summary", sa.JSON, nullable=False),
    sa.Column("basis", sa.JSON, nullable=False),
    created_at(),
)


run_operation = table(
    "run_operation",
    sa.Column("id", ID, primary_key=True),
    sa.Column("crawl_run_id", ID, sa.ForeignKey("crawl_run.id"), nullable=False),
    sa.Column("execution_id", ID, sa.ForeignKey("execution.id"), nullable=False),
    sa.Column("account_id", ID, sa.ForeignKey("account.id"), nullable=False),
    sa.Column("session_ref", ID, sa.ForeignKey("login_session.token_hash", ondelete="SET NULL")),
    sa.Column("kind", sa.String(16), nullable=False),
    sa.Column("request_key", ID, unique=True, nullable=False),
    sa.Column("state", sa.String(16), nullable=False),
    sa.Column("reason", sa.String(48)),
    sa.Column("response", sa.JSON),
    created_at(),
    sa.Index("ix_run_operation_pending", "state", "created_at"),
)

diagnostic_operation = table(
    "diagnostic_operation",
    sa.Column("id", ID, primary_key=True),
    sa.Column("crawl_run_id", ID, sa.ForeignKey("crawl_run.id"), nullable=False),
    sa.Column("account_id", ID, sa.ForeignKey("account.id"), nullable=False),
    sa.Column("session_ref", ID, sa.ForeignKey("login_session.token_hash", ondelete="SET NULL")),
    sa.Column("kind", sa.String(16), nullable=False),
    sa.Column("scan_id", ID, sa.ForeignKey("diagnostic_operation.id")),
    sa.Column("ticket", ID),
    sa.Column("send_fence", ID, unique=True),
    sa.Column("state", sa.String(16), nullable=False),
    sa.Column("reason", sa.String(48)),
    sa.Column("report", sa.JSON),
    created_at(),
    sa.Index("ix_diagnostic_pending", "state", "created_at"),
)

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
    sa.Column("labels", sa.JSON),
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
    sa.Column("resource_profile", sa.String(32)),
    sa.Column("auto_recovery_policy", sa.JSON),
    sa.Column("display_name", sa.String(128)),
    sa.Column("description", sa.String(512)),
    sa.Column("owner_account_id", ID, sa.ForeignKey("account.id", ondelete="SET NULL")),
    sa.Column("tags", sa.JSON),
    sa.Column("source_summary", sa.String(256)),
    sa.Column("sink_summary", sa.String(256)),
    sa.Column("runbook_note", sa.Text),
    sa.Column("metadata_revision", sa.BigInteger, nullable=False, server_default="1"),
    created_at(),
    sa.CheckConstraint("metadata_revision > 0", name="ck_job_metadata_revision"),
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
    sa.Column("kind", sa.String(16), nullable=False, server_default="cron"),
    sa.Column("cron", sa.String(256), nullable=True),
    sa.Column("interval_seconds", sa.Integer(), nullable=True),
    sa.Column("interval_mode", sa.String(16), nullable=True),
    sa.Column("run_at", TIME, nullable=True),
    sa.Column("timezone", sa.String(128), nullable=False),
    sa.Column("catch_up_minutes", sa.Integer(), nullable=False),
    sa.Column("enabled", sa.Boolean(), nullable=False),
    sa.Column("pause_reason", sa.String(256)),
    sa.Column("next_at", TIME),
    sa.Column("last_trigger_id", ID, sa.ForeignKey("trigger_record.id")),
    sa.CheckConstraint("revision > 0 AND catch_up_minutes >= 0", name="ck_schedule_limits"),
    sa.CheckConstraint(
        "(kind = 'cron' AND cron IS NOT NULL AND interval_seconds IS NULL "
        "AND interval_mode IS NULL AND run_at IS NULL AND catch_up_minutes > 0) "
        "OR (kind = 'interval' AND cron IS NULL AND interval_seconds IS NOT NULL "
        "AND interval_seconds BETWEEN 60 AND 31536000 "
        "AND interval_mode IS NOT NULL AND interval_mode = 'fixed_rate' "
        "AND run_at IS NULL AND catch_up_minutes > 0) "
        "OR (kind = 'date' AND cron IS NULL AND interval_seconds IS NULL "
        "AND interval_mode IS NULL AND run_at IS NOT NULL AND catch_up_minutes >= 0)",
        name="ck_schedule_kind_spec",
    ),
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
        "decision IN ('ACCEPTED', 'SKIPPED', 'BLOCKED', 'QUEUED')", name="ck_trigger_decision"
    ),
    sa.Index("ix_trigger_job_recent", "job_id", "created_at", "id"),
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
    sa.Column("recovery_failure_at", TIME),
    sa.Column("recovery_due_at", TIME),
    sa.Column("recovery_evaluation", sa.String(40)),
    sa.Index("ix_run_recovery_due", "recovery_due_at", "id"),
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
    sa.Column("unverified_since", TIME),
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

service_token = table(
    "service_token",
    sa.Column("id", ID, primary_key=True),
    sa.Column("project_id", ID, sa.ForeignKey(project.c.id), nullable=False),
    sa.Column("environment", ID, nullable=False),
    sa.Column("name", sa.String(64), nullable=False),
    sa.Column("profile", sa.String(32), nullable=False),
    sa.Column("token_prefix", sa.String(16), nullable=False),
    sa.Column("token_hash", ID, nullable=False, unique=True),
    sa.Column("created_by", ID, sa.ForeignKey(account.c.id, ondelete="SET NULL")),
    sa.Column("expires_at", TIME, nullable=False),
    sa.Column("revoked_at", TIME),
    sa.Column("revoked_by", ID, sa.ForeignKey(account.c.id, ondelete="SET NULL")),
    sa.Column("last_used_at", TIME),
    created_at(),
    sa.CheckConstraint(
        "profile IN ('readonly_ci','release_publisher')",
        name="ck_service_token_profile",
    ),
    sa.Index("ix_service_token_scope", "project_id", "environment", "revoked_at", "expires_at"),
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
    sa.Index("ix_audit_scope_action", "project_id", "environment", "action", "id"),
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
    sa.Column("reason", sa.String(64), nullable=False),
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

pending_trigger = table(
    "pending_trigger",
    sa.Column("id", ID, primary_key=True),
    sa.Column("job_id", ID, sa.ForeignKey("job.id"), nullable=False),
    sa.Column("active_slot", ID, unique=True),
    sa.Column("environment", ID, nullable=False),
    sa.Column("mode", sa.String(16), nullable=False),
    sa.Column("state", sa.String(16), nullable=False),
    sa.Column("source", sa.String(32), nullable=False),
    sa.Column("caller", sa.String(128), nullable=False),
    sa.Column("selected_trigger_id", ID),
    sa.Column("origin_trigger_id", ID, sa.ForeignKey("trigger_record.id"), nullable=False),
    sa.Column("target_run_id", ID, sa.ForeignKey("crawl_run.id")),
    sa.Column("promoted_trigger_id", ID, sa.ForeignKey("trigger_record.id")),
    sa.Column("promoted_run_id", ID, sa.ForeignKey("crawl_run.id")),
    sa.Column("supplied_parameters", sa.JSON, nullable=False),
    sa.Column("coalesced_count", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("deadline_at", TIME, nullable=False),
    sa.Column("abort_reason", sa.String(64)),
    created_at(),
    sa.Column("updated_at", TIME, nullable=False, server_default=NOW),
    sa.CheckConstraint("mode IN ('COALESCE_ONE', 'REPLACE')", name="ck_pending_mode"),
    sa.CheckConstraint(
        "state IN ('WAITING', 'STOPPING_OLD', 'PROMOTED', 'ABORTED', 'EXPIRED', 'CANCELLED')",
        name="ck_pending_state",
    ),
    sa.CheckConstraint("coalesced_count >= 0", name="ck_pending_coalesced"),
    sa.CheckConstraint(
        "(state IN ('WAITING', 'STOPPING_OLD') AND active_slot IS NOT NULL AND active_slot = job_id) "
        "OR (state NOT IN ('WAITING', 'STOPPING_OLD') AND active_slot IS NULL)",
        name="ck_pending_active_slot",
    ),
    sa.Index("ix_pending_active", "state", "deadline_at", "id"),
    sa.Index("ix_pending_job_recent", "job_id", "created_at", "id"),
)

run_business_metrics = table(
    "run_business_metrics",
    sa.Column("crawl_run_id", ID, sa.ForeignKey("crawl_run.id"), primary_key=True),
    sa.Column("project_id", ID, nullable=False),
    sa.Column("environment", ID, nullable=False),
    sa.Column("job_id", ID, sa.ForeignKey("job.id"), nullable=False),
    sa.Column("entry", sa.String(128), nullable=False),
    sa.Column("release_id", ID, nullable=False),
    sa.Column("git_sha", sa.String(40), nullable=False),
    sa.Column("spider_kind", sa.String(32), nullable=False),
    sa.Column("started_at", TIME, nullable=False),
    sa.Column("finished_at", TIME),
    sa.Column("duration_seconds", sa.Float()),
    sa.Column("control_status", sa.String(32)),
    sa.Column("acceptance_status", sa.String(24), nullable=False, server_default="PENDING"),
    sa.Column("requests_succeeded", sa.BigInteger()),
    sa.Column("requests_failed", sa.BigInteger()),
    sa.Column("requests_dead", sa.BigInteger()),
    sa.Column("requests_uncertain", sa.BigInteger()),
    sa.Column("parse_errors", sa.BigInteger()),
    sa.Column("retries_total", sa.BigInteger()),
    sa.Column("avg_latency_ms", sa.Float()),
    sa.Column("p95_latency_ms", sa.Float()),
    sa.Column("items_extracted", sa.BigInteger()),
    sa.Column("items_validated", sa.BigInteger()),
    sa.Column("items_committed", sa.BigInteger()),
    sa.Column("items_inserted", sa.BigInteger()),
    sa.Column("items_updated", sa.BigInteger()),
    sa.Column("items_ignored", sa.BigInteger()),
    sa.Column("items_failed", sa.BigInteger()),
    sa.Column("sink_breakdown", sa.JSON(none_as_null=True)),
    sa.Column("field_quality_stage", sa.String(16)),
    sa.Column("field_sample_total", sa.BigInteger()),
    sa.Column("field_sample_rate", sa.Float()),
    sa.Column("field_anomaly_count", sa.Integer(), nullable=False, server_default="0"),
    sa.Column(
        "telemetry_completeness",
        sa.String(24),
        nullable=False,
        server_default="legacy_only",
    ),
    sa.Column("custom_metrics", sa.JSON(none_as_null=True)),
    sa.Column("parser_breakdown", sa.JSON(none_as_null=True)),
    sa.Column("work_total", sa.BigInteger()),
    sa.Column("work_done", sa.BigInteger()),
    sa.Column("work_todo", sa.BigInteger()),
    sa.Column("work_doing", sa.BigInteger()),
    sa.Column("work_failed", sa.BigInteger()),
    sa.Column("effective_rate_per_min", sa.Float()),
    sa.Column("last_progress_at", TIME),
    sa.Column("eta_seconds", sa.BigInteger()),
    sa.Column("eta_status", sa.String(32), nullable=False, server_default="insufficient_samples"),
    sa.Column("eta_reason", sa.String(64)),
    sa.Column("overrun_risk", sa.Boolean(), nullable=False, server_default="0"),
    sa.Column("progress_samples", sa.JSON(none_as_null=True)),
    sa.Column("current_stage", sa.String(48)),
    sa.Column("script_processed", sa.BigInteger()),
    sa.Column("script_written", sa.BigInteger()),
    sa.Column("script_errors", sa.BigInteger()),
    sa.Column("script_artifact_reports", sa.JSON(none_as_null=True)),
    sa.Column("is_dry_run", sa.Boolean(), nullable=False, server_default="0"),
    sa.Column("finalized", sa.Boolean(), nullable=False, server_default="0"),
    sa.Column("updated_at", TIME, nullable=False, server_default=NOW),
    sa.CheckConstraint(
        "telemetry_completeness IN ('complete', 'partial_gaps', 'legacy_only', 'unavailable', 'not_instrumented')",
        name="ck_rbm_completeness",
    ),
    sa.CheckConstraint(
        "(script_processed IS NULL OR script_processed >= 0) "
        "AND (script_written IS NULL OR script_written >= 0) "
        "AND (script_errors IS NULL OR script_errors >= 0)",
        name="ck_rbm_script_counts",
    ),
    sa.CheckConstraint(
        "eta_status IN ('estimated', 'completed', 'stalled', 'total_unknown', 'insufficient_samples', 'not_applicable')",
        name="ck_rbm_eta_status",
    ),
    sa.CheckConstraint("field_anomaly_count >= 0", name="ck_rbm_field_anomaly"),
    sa.CheckConstraint(
        "field_sample_rate IS NULL OR (field_sample_rate > 0 AND field_sample_rate <= 1)",
        name="ck_rbm_sample_rate",
    ),
    sa.Index("ix_rbm_scope_time", "project_id", "environment", "started_at", "crawl_run_id"),
    sa.Index("ix_rbm_scope_dry_time", "project_id", "environment", "is_dry_run", "started_at", "crawl_run_id"),
    sa.Index("ix_rbm_job_time", "job_id", "environment", "started_at", "crawl_run_id"),
    sa.Index("ix_rbm_finalized_updated", "finalized", "updated_at"),
)

platform_metric_rollup = table(
    "platform_metric_rollup",
    sa.Column("scope_key", sa.String(320), primary_key=True),
    sa.Column("metric_name", sa.String(64), nullable=False),
    sa.Column("project_id", ID, nullable=False),
    sa.Column("environment", ID, nullable=False),
    sa.Column("job_id", ID),
    sa.Column("acceptance_status", sa.String(24)),
    sa.Column("value", sa.BigInteger(), nullable=False),
    sa.Column("updated_at", TIME, nullable=False, server_default=NOW),
    sa.Index("ix_platform_metric_rollup_scope", "project_id", "environment", "metric_name"),
)

platform_metric_rollup_state = table(
    "platform_metric_rollup_state",
    sa.Column("id", sa.Integer, primary_key=True),
    sa.Column("watermark", TIME),
    sa.Column("updated_at", TIME, nullable=False, server_default=NOW),
)

run_field_quality = table(
    "run_field_quality",
    sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
    sa.Column("crawl_run_id", ID, sa.ForeignKey("crawl_run.id"), nullable=False),
    sa.Column("project_id", ID, nullable=False),
    sa.Column("environment", ID, nullable=False),
    sa.Column("job_id", ID, sa.ForeignKey("job.id"), nullable=False),
    sa.Column("target_name", sa.String(64), nullable=False),
    sa.Column("field_name", sa.String(64), nullable=False),
    sa.Column("field_type", sa.String(16), nullable=False),
    sa.Column("stage", sa.String(16), nullable=False),
    sa.Column("total_records", sa.BigInteger(), nullable=False),
    sa.Column("valid_count", sa.BigInteger(), nullable=False),
    sa.Column("missing_count", sa.BigInteger(), nullable=False),
    sa.Column("null_count", sa.BigInteger(), nullable=False),
    sa.Column("empty_count", sa.BigInteger(), nullable=False),
    sa.Column("type_error_count", sa.BigInteger(), nullable=False),
    sa.Column("rule_error_count", sa.BigInteger(), nullable=False),
    sa.Column("sample_rate", sa.Float(), nullable=False, server_default="1"),
    sa.Column("min_valid_ratio", sa.Float()),
    sa.Column("is_anomalous", sa.Boolean(), nullable=False, server_default="0"),
    sa.Column("recorded_at", TIME, nullable=False, server_default=NOW),
    sa.UniqueConstraint(
        "crawl_run_id", "target_name", "field_name", "stage", name="uq_rfq_run_field"
    ),
    sa.CheckConstraint(
        "field_type IN ('string', 'integer', 'number', 'boolean', 'array', 'object', 'any')",
        name="ck_rfq_type",
    ),
    sa.CheckConstraint("stage IN ('extract', 'validate', 'commit')", name="ck_rfq_stage"),
    sa.CheckConstraint(
        "total_records >= 0 AND valid_count >= 0 AND missing_count >= 0 "
        "AND null_count >= 0 AND empty_count >= 0 AND type_error_count >= 0 "
        "AND rule_error_count >= 0 "
        "AND valid_count + missing_count + null_count + empty_count "
        "+ type_error_count + rule_error_count = total_records",
        name="ck_rfq_counts",
    ),
    sa.CheckConstraint("sample_rate > 0 AND sample_rate <= 1", name="ck_rfq_sample_rate"),
    sa.Index(
        "ix_rfq_job_field_time",
        "job_id",
        "environment",
        "target_name",
        "field_name",
        "recorded_at",
    ),
    sa.Index("ix_rfq_scope_time", "project_id", "environment", "recorded_at"),
)

run_quality_samples = table(
    "run_quality_samples",
    sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
    sa.Column("crawl_run_id", ID, sa.ForeignKey("crawl_run.id"), nullable=False),
    sa.Column("execution_id", ID),
    sa.Column("target_name", sa.String(64), nullable=False),
    sa.Column("parser_name", sa.String(64)),
    sa.Column("field_name", sa.String(64), nullable=False),
    sa.Column("stage", sa.String(16), nullable=False),
    sa.Column("error_code", sa.String(24), nullable=False),
    sa.Column("expected_type", sa.String(24)),
    sa.Column("actual_type", sa.String(24)),
    sa.Column("record_fingerprint", sa.String(32), nullable=False),
    sa.Column("safe_hint", sa.String(128)),
    sa.Column("occurred_at", TIME, nullable=False, server_default=NOW),
    sa.CheckConstraint("stage IN ('extract', 'validate', 'commit')", name="ck_rqs_stage"),
    sa.CheckConstraint(
        "error_code IN ('missing', 'null_value', 'empty_value', 'type_mismatch', 'rule_failed', 'parse_exception')",
        name="ck_rqs_error",
    ),
    sa.Index("ix_rqs_run_time", "crawl_run_id", "occurred_at", "id"),
)

auto_recovery_attempt = table(
    "auto_recovery_attempt",
    sa.Column("id", ID, primary_key=True),
    sa.Column("crawl_run_id", ID, sa.ForeignKey("crawl_run.id"), nullable=False),
    sa.Column("root_crawl_run_id", ID, sa.ForeignKey("crawl_run.id"), nullable=False),
    sa.Column("job_id", ID, sa.ForeignKey("job.id"), nullable=False),
    sa.Column("project_id", ID, nullable=False),
    sa.Column("environment", ID, nullable=False),
    sa.Column("policy_revision", sa.BigInteger(), nullable=False),
    sa.Column("attempt_no", sa.Integer(), nullable=False),
    sa.Column("strategy", sa.String(16), nullable=False),
    sa.Column("trigger_reason", sa.String(32), nullable=False),
    sa.Column("state", sa.String(16), nullable=False),
    sa.Column("scheduled_at", TIME, nullable=False),
    sa.Column("source_execution_id", ID, sa.ForeignKey("execution.id"), nullable=False),
    sa.Column("target_execution_id", ID),
    sa.Column("target_crawl_run_id", ID, sa.ForeignKey("crawl_run.id")),
    sa.Column("detail", sa.String(256)),
    created_at(),
    sa.Column("updated_at", TIME, nullable=False, server_default=NOW),
    sa.UniqueConstraint("crawl_run_id", "source_execution_id", name="uq_ar_source_exec"),
    sa.CheckConstraint("attempt_no >= 1", name="ck_ar_attempt_no"),
    sa.CheckConstraint("policy_revision >= 1", name="ck_ar_policy_rev"),
    sa.CheckConstraint("strategy IN ('recover', 'rerun')", name="ck_ar_strategy"),
    sa.CheckConstraint(
        "trigger_reason IN ('runtime_failed', 'oom_killed', 'delivery_incomplete', 'unsafe_state')",
        name="ck_ar_trigger_reason",
    ),
    sa.CheckConstraint(
        "state IN ('SCHEDULED', 'EXECUTING', 'ACCEPTED', 'BLOCKED', 'EXHAUSTED', 'CANCELLED')",
        name="ck_ar_state",
    ),
    sa.Index("ix_ar_due", "state", "scheduled_at", "id"),
    sa.Index("ix_ar_job_window", "job_id", "environment", "created_at", "id"),
    sa.Index("ix_ar_root", "root_crawl_run_id", "attempt_no"),
)

run_checkpoint = table(
    "run_checkpoint",
    sa.Column("id", ID, primary_key=True),
    sa.Column("crawl_run_id", ID, sa.ForeignKey("crawl_run.id"), nullable=False),
    sa.Column("execution_id", ID, sa.ForeignKey("execution.id"), nullable=False),
    sa.Column("attempt", sa.Integer(), nullable=False),
    sa.Column("owner_epoch", sa.BigInteger(), nullable=False),
    sa.Column("mode", sa.String(24), nullable=False),
    sa.Column("state", sa.String(16), nullable=False),
    sa.Column("payload_json", sa.JSON(none_as_null=True)),
    sa.Column("payload_sha256", sa.String(72)),
    sa.Column("payload_bytes", sa.Integer()),
    sa.Column("cursor_summary", sa.JSON(none_as_null=True)),
    sa.Column("error_code", sa.String(64)),
    sa.Column("verified_at", TIME, nullable=False, server_default=NOW),
    created_at(),
    sa.UniqueConstraint("execution_id", "owner_epoch", name="uq_cp_exec_epoch"),
    sa.CheckConstraint("attempt >= 1", name="ck_cp_attempt"),
    sa.CheckConstraint("owner_epoch >= 1", name="ck_cp_epoch"),
    sa.CheckConstraint("mode IN ('file_cursor')", name="ck_cp_mode"),
    sa.CheckConstraint("state IN ('COMMITTED', 'INVALID', 'MISSING')", name="ck_cp_state"),
    sa.CheckConstraint(
        "payload_bytes IS NULL OR (payload_bytes >= 0 AND payload_bytes <= 262144)",
        name="ck_cp_bytes",
    ),
    sa.Index("ix_cp_run_attempt", "crawl_run_id", "attempt", "owner_epoch", "id"),
)

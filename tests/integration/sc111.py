"""SC-111：对一次性独立平台库做迁移、快照及数据库约束验收。"""

import json
import os
import platform
from importlib.metadata import version
from pathlib import Path

import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext
from strider_console.api import create_app
from strider_console.db import platform_engine
from strider_console.manifest import STRIDER_VERSION, parse_manifest
from strider_console.models import (
    crawl_run,
    deployment,
    dispatch_outbox,
    execution,
    job,
    metadata,
    project,
    release,
    resource_claim,
    run_event,
    trigger_record,
)
from strider_console.services.snapshots import (
    read_snapshot,
    record_initial_run,
    request_digest,
)

MANIFEST = Path("strider.yaml").read_text()
ENTRY = parse_manifest(MANIFEST).spiders["catalog_list"]
OUTPUT = Path("/evidence")


def save(name, data):
    (OUTPUT / name).write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def migrate(engine):
    config = Config("alembic.ini")
    with engine.connect() as conn:
        tables = sa.inspect(conn).get_table_names()
        assert not tables, "验收只能使用空库"
        assert conn.scalar(sa.text("SELECT DATABASE()")) == "console"
        assert conn.scalar(sa.text("SELECT @@session.time_zone")) == "+00:00"
        server = conn.scalar(sa.text("SELECT VERSION()"))
    app = create_app()
    try:
        response = app.test_client().get("/healthz")
        assert response.status_code == 503 and response.json["database"] == "unmigrated"
    finally:
        app.extensions["console_engine"].dispose()
    command.upgrade(config, "head")
    command.check(config)
    with engine.connect() as conn:
        head = MigrationContext.configure(conn).get_current_revision()
        tables_after = sa.inspect(conn).get_table_names()
        assert head == "0010" and set(tables_after) == set(metadata.tables) | {"alembic_version"}
        collations = conn.scalars(
            sa.text(
                "SELECT DISTINCT table_collation FROM information_schema.tables "
                "WHERE table_schema=DATABASE() AND table_name <> 'alembic_version'"
            )
        ).all()
        assert collations == ["utf8mb4_0900_bin"]
    record = {
        "mysql": server,
        "before": tables,
        "http_before": response.status_code,
        "head": head,
        "after": tables_after,
        "metadata_check": "matched",
        "collations": collations,
    }
    save("migration.json", record)
    print("空库升级及 Alembic 元数据比对通过", flush=True)
    return record


def register(conn, n):
    # 只登记夹具，不把挂载目录冒充已验证的 G1b 制品。
    conn.execute(
        release.insert().values(
            id=f"rel{n}",
            project_id="catalog",
            git_sha="a" * 40,
            image_digest="sha256:" + str(n) * 32,
            lock_digest="sha256:" + "b" * 64,
            manifest=MANIFEST,
            registry={ENTRY.name: ENTRY.factory},
            framework_version=STRIDER_VERSION,
            validation={"kind": "fixture"},
        )
    )
    conn.execute(
        deployment.insert().values(
            id=f"dep{n}",
            project_id="catalog",
            release_id=f"rel{n}",
            environment="test",
            pool="catalog-pool",
            control_ref=f"control-{n}",
            namespace=f"catalog:rel{n}:test",
            config_revision=f"cfg{n}",
            binding_revision=f"bind{n}",
            bindings={name: f"{name}-{n}" for name in ENTRY.connections},
            readiness={"ready": False, "reason": "fixture"},
        )
    )
    change = {
        "deployment_id": f"dep{n}",
        "revision": n,
        "parameters": {"threads": 4 if n == 42 else 8},
        "acceptance_rules": {"catalog_revision": n},
    }
    if n == 42:
        conn.execute(
            job.insert().values(
                id="daily",
                project_id="catalog",
                entry=ENTRY.name,
                mutex_rules={"overlap": "SKIP"},
                recovery_mode="none",
                **change,
            )
        )
    else:
        conn.execute(job.update().where(job.c.id == "daily").values(**change))


def trigger_values(key, decision="ACCEPTED"):
    return {
        "id": f"tr_{key}",
        "job_id": "daily",
        "trigger_key": f"manual:fixture:{key}",
        "source": "manual",
        "caller": "fixture",
        "request_digest": request_digest({"parameters": {}}),
        "decision": decision,
        "response": {
            "trigger_id": f"tr_{key}",
            "decision": decision,
            "crawl_run_id": f"cr_{key}" if decision == "ACCEPTED" else None,
        },
    }


def record(conn, key):
    conn.execute(trigger_record.insert().values(**trigger_values(key)))
    params = conn.scalar(sa.select(job.c.parameters).where(job.c.id == "daily"))
    run_id = f"run_{key}"
    resource = f"queue:catalog_list:{run_id}"
    record_initial_run(
        conn,
        trigger_id=f"tr_{key}",
        crawl_run_id=f"cr_{key}",
        runtime_run_id=run_id,
        execution_id=f"exec_{key}",
        control_run_id=run_id,
        intent_id=f"start_{key}",
        parameters=ENTRY.resolve(params),
        resource_keys=[resource],
    )
    conn.execute(
        resource_claim.insert().values(
            resource_key=resource,
            crawl_run_id=f"cr_{key}",
            generation=1,
            reason="fixture",
        )
    )
    conn.execute(
        run_event.insert().values(
            id=f"ev_{key}",
            crawl_run_id=f"cr_{key}",
            execution_id=f"exec_{key}",
            source="fixture",
            event_key="intent:START",
            occurred_at=sa.text("UTC_TIMESTAMP(6)"),
            payload={"action": "START"},
        )
    )


def read_chain(conn, key):
    row = (
        conn.execute(
            sa.select(
                trigger_record.c.trigger_key,
                execution.c.id.label("execution_id"),
                execution.c.control_run_id,
                execution.c.role,
                execution.c.slot,
                execution.c.attempt,
                execution.c.desired_state,
                execution.c.control_status,
                execution.c.owner_epoch,
                execution.c.namespace,
                execution.c.control_ref,
                dispatch_outbox.c.action,
                dispatch_outbox.c.phase,
                dispatch_outbox.c.request_digest,
                resource_claim.c.resource_key,
                resource_claim.c.generation,
                run_event.c.event_key,
            )
            .select_from(
                trigger_record.join(crawl_run)
                .join(execution)
                .join(dispatch_outbox)
                .join(resource_claim, resource_claim.c.crawl_run_id == crawl_run.c.id)
                .join(run_event, run_event.c.execution_id == execution.c.id)
            )
            .where(crawl_run.c.id == f"cr_{key}")
        )
        .mappings()
        .one()
    )
    snapshot = read_snapshot(conn, f"cr_{key}")
    assert snapshot["trigger_id"] == f"tr_{key}" and row["trigger_key"] == f"manual:fixture:{key}"
    assert row["execution_id"] == snapshot["execution_id"] == f"exec_{key}"
    assert (
        row["control_run_id"]
        == snapshot["control_run_id"]
        == snapshot["runtime_run_id"]
        == f"run_{key}"
    )
    assert row["request_digest"] == request_digest(snapshot)
    assert row["phase"] == "PENDING" and row["action"] == "START"
    assert row["desired_state"] == "RUN" and row["control_status"] is row["owner_epoch"] is None
    assert row["resource_key"] in snapshot["resource_keys"]
    for field in ("namespace", "control_ref"):
        assert row[field] == snapshot["deployment"][field]
    return dict(row, snapshot=snapshot)


def constraints(conn):
    rejected = {}

    def reject(label, stmt, errno=1062, reason=None):
        try:
            conn.execute(stmt)
        except sa.exc.DBAPIError as exc:
            code, message = exc.orig.args[:2]
            assert code == errno and (reason or label) in message, (label, code, message)
            rejected[label] = code
        else:
            raise AssertionError(f"数据库未拒绝 {label}")

    def copy_row(table, **changes):
        columns = [column for column in table.c if column.computed is None]
        data = dict(conn.execute(sa.select(*columns).limit(1)).mappings().one())
        return table.insert().values(data | changes)

    reject("uq_trigger_key", copy_row(trigger_record, id="tr_duplicate"))
    reject("uq_run_trigger", copy_row(crawl_run, id="cr_duplicate", runtime_run_id="run_other"))
    conn.execute(trigger_record.insert().values(**trigger_values("extra")))
    reject("uq_runtime_run", copy_row(crawl_run, id="cr_duplicate", trigger_id="tr_extra"))
    reject("uq_execution_slot", copy_row(execution, id="exec_other", control_run_id="run_other"))
    reject("uq_control_run", copy_row(execution, id="exec_other", attempt=2))
    reject("uq_dispatch_action", copy_row(dispatch_outbox, id="start_other"))
    reject("resource_key", copy_row(resource_claim), reason="PRIMARY")
    reject("uq_run_event", copy_row(run_event, id="ev_other"))
    reject(
        "fk_event_execution",
        run_event.insert().values(
            id="ev_cross",
            crawl_run_id="cr_Main",
            execution_id="exec_main",
            source="fixture",
            event_key="cross",
            occurred_at=sa.text("UTC_TIMESTAMP(6)"),
            payload={},
        ),
        1452,
    )
    for decision in ("BLOCKED", "SKIPPED"):
        conn.execute(trigger_record.insert().values(**trigger_values(decision, decision)))
        reject(
            decision,
            copy_row(
                crawl_run, id="cr_other", trigger_id=f"tr_{decision}", runtime_run_id="run_other"
            ),
            1644,
            "requires accepted trigger",
        )

    for table, changes in [
        (release, {"image_digest": "changed"}),
        (deployment, {"bindings": {}}),
        (trigger_record, {"decision": "BLOCKED"}),
        (crawl_run, {"snapshot": {"changed": True}}),
        (execution, {"namespace": "other"}),
        (dispatch_outbox, {"request_digest": "changed"}),
        (run_event, {"payload": {"changed": True}}),
    ]:
        reject(f"immutable {table.name}", table.update().values(**changes), 1644)
    reject("immutable execution recovery", execution.update().values(recovery={"resume_from": 4}), 1644)
    reject("event_delete", run_event.delete(), 1644, "immutable run_event")
    reject("intent_delete", dispatch_outbox.delete(), 1644, "immutable dispatch_outbox")
    reject(
        "snapshot_integer_to_double",
        sa.text(
            "UPDATE crawl_run SET snapshot=JSON_SET(snapshot, '$.parameters.threads', "
            "CAST('4.0' AS JSON)) WHERE id='cr_Main'"
        ),
        1644,
        "immutable crawl_run",
    )
    # 只冻结身份、路由和快照，不冻结后续对账需要更新的状态。
    assert conn.execute(crawl_run.update().values(acceptance_status="UNKNOWN")).rowcount == 2
    assert conn.execute(execution.update().values(desired_state="STOP")).rowcount == 2
    assert conn.execute(dispatch_outbox.update().values(phase="CLAIMED")).rowcount == 2
    return rejected


def main():
    if not __debug__:
        raise RuntimeError("验收入口不能禁用断言")
    engine = platform_engine()
    migration = migrate(engine)
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="catalog", repository="fixture:catalog-crawler"))
        register(conn, 42)
        record(conn, "Main")
    with engine.connect() as conn:
        before = read_chain(conn, "Main")
    save("before.json", before)
    # 仅此空库起步的隔离用例：带着已有运行回到 0001，再升级检查快照与权限初值。
    config = Config("alembic.ini")
    command.downgrade(config, "0001")
    with engine.connect() as conn:
        assert MigrationContext.configure(conn).get_current_revision() == "0001"
        assert read_chain(conn, "Main") == before
    command.upgrade(config, "head")
    with engine.connect() as conn:
        assert MigrationContext.configure(conn).get_current_revision() == "0010"
        assert read_chain(conn, "Main") == before
        scope = conn.execute(sa.select(crawl_run.c.project_id, crawl_run.c.environment)).one()
        assert scope.project_id == before["snapshot"]["project_id"]
        assert scope.environment == before["snapshot"]["deployment"]["environment"]
        migration["history_scope"] = list(scope)
        indexes = {
            idx["name"]: idx["column_names"] for idx in sa.inspect(conn).get_indexes("crawl_run")
        }
        assert indexes["ix_run_history"] == ["project_id", "environment", "created_at", "id"]
        migration["history_index"] = indexes["ix_run_history"]
        due = conn.scalars(
            sa.select(execution.c.id).where(execution.c.alert_due_at.is_not(None))
        ).all()
        assert due == ["exec_Main"]
        migration["monitor_pending"] = due
    migration["populated_upgrade"] = "0001 -> 0010: unchanged"
    with engine.begin() as conn:
        register(conn, 43)
        record(conn, "main")
    engine.dispose()
    with engine.connect() as conn:
        old = read_chain(conn, "Main")
        new = read_chain(conn, "main")
        assert before == old
        for chain, n, threads in ((old, 42, 4), (new, 43, 8)):
            s = chain["snapshot"]
            assert s["job_revision"] == n and s["parameters"] == {"threads": threads}
            assert s["acceptance_rules"] == {"catalog_revision": n}
            assert s["release"]["id"] == f"rel{n}" and s["deployment"]["id"] == f"dep{n}"
            assert s["deployment"]["binding_revision"] == f"bind{n}"
            assert s["deployment"]["bindings"] == {
                name: f"{name}-{n}" for name in ENTRY.connections
            }
        print("跨连接复读、大小写与换版对照通过", flush=True)
        rejected = constraints(conn)
        conn.rollback()
    with engine.connect() as conn:
        counts = {
            table.name: conn.scalar(sa.select(sa.func.count()).select_from(table))
            for table in metadata.tables.values()
        }
        expected = dict.fromkeys(metadata.tables, 2)
        expected.update(
            project=1,
            job=1,
            account=0,
            member=0,
            login_session=0,
            audit_log=0,
            deployment_default=0,
            schedule=0,
            alert_state=0,
            alert_notification=0,
            delivery_commit=0,
            delivery_summary=0,
            diagnostic_operation=0,
            run_operation=0,
            execution_node=0,
        )
        assert counts == expected
        assert read_chain(conn, "Main") == before
    save(
        "result.json",
        {
            "task": "SC-111",
            "fixture": "catalog-c1-v2; fixture releases only, not dispatchable",
            "prefix": os.environ["SC111_PREFIX"],
            "console_base": os.environ["CONSOLE_BASE"],
            "python": platform.python_version(),
            "packages": {n: version(n) for n in ("Flask", "SQLAlchemy", "alembic", "PyMySQL")},
            "migration": migration,
            "before": before,
            "after": old,
            "new": new,
            "rejected": rejected,
            "counts": counts,
        },
    )
    print("数据库约束与不可变快照通过", flush=True)


if __name__ == "__main__":
    main()

"""a6 与 a7 跨版本冷切换。每个阶段在指定版本的独立容器中执行，跨阶段只共享测试卷。"""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path

import g1_acceptance as g
import pymysql
import sqlalchemy as sa
from redis import Redis
from strider import RedisEventOutboxStore, control
from strider.diagnostics import event_inventory, queue_inventory
from strider_console.adapters.strider.dispatch import Control, Unavailable
from strider_console.adapters.strider.redis_identity import read_redis_identity
from strider_console.models import (
    audit_log,
    deployment,
    deployment_default,
    job,
    pending_trigger,
    release,
    trigger_record,
)
from strider_console.services import triggers


class Cutover:
    def __init__(self, stage, expected_version):
        self.stage = stage
        self.root = Path("/state")
        assert (
            __debug__
            and Path.cwd() == Path("/app")
            and os.environ["G2_NETWORK"].startswith("container:switch-")
        )
        assert "sitecustomize" not in sys.modules and "strider_console.control_compat" not in sys.modules
        self.installed = g.probe_installed_strider()
        assert self.installed["compatible"] and self.installed["installed_version"] == expected_version
        self.pw = os.environ["G1_PASSWORD"]
        new = self.stage in ("modern", "old_decoder", "retained")
        self.db = "orders_next" if new else "orders_success"
        os.environ.update(
            CONSOLE_MYSQL_USER="root",
            CONSOLE_MYSQL_PASSWORD=self.pw,
            CONSOLE_MYSQL_HOST="g1db",
            CONSOLE_MYSQL_DATABASE="platform_success",
            CONSOLE_PUBLICATIONS=str(g.ROOT),
            CONSOLE_LOG_ROOT="/tmp/g1-logs",
            G1_BUSINESS=self.db,
        )

    def fact(self, check, **values):
        print("RESULT", json.dumps(dict(stage=self.stage, check=check, **values), sort_keys=True), flush=True)

    def save(self, key, value):
        (self.root / key).write_text(json.dumps(value))

    def get(self, key):
        return json.loads((self.root / key).read_bytes())

    def sql(self, query, *args):
        with (
            pymysql.connect(
                host="g1db", user="root", password=self.pw, database=self.db, autocommit=True
            ) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(query, args or None)
            return list(cur.fetchall())

    def login(self):
        assert self.api.call("/healthz") == {"revision": "0021", "database": "ok"}
        if self.stage == "seed":
            with self.engine.begin() as conn:
                conn.execute(g.project.insert().values(id="g1", repository="local_g1"))
                g.access.create_account(conn, "admin", self.pw, [("g1", "test")])
                uid = g.access.create_account(conn, "user1", os.environ["SWITCH_USER"])
                token = g.access.login(conn, "admin", self.pw)["access_token"]
                account = g.access.authenticate(conn, "Bearer " + token, "member.grant")
                g.access.set_role(conn, account, "g1", "test", uid, "operator")
        auth = self.api.call("/auth/login", {"username": "user1", "password": os.environ["SWITCH_USER"]})
        self.api.headers["Authorization"] = "Bearer " + auth["access_token"]

    def snapshot(self, rid):
        with self.engine.connect() as conn:
            return conn.scalar(sa.select(g.crawl_run.c.snapshot).where(g.crawl_run.c.id == rid))

    def holds(self):
        with self.engine.connect() as conn:
            return conn.scalar(
                sa.select(sa.func.count())
                .select_from(g.resource_claim)
                .where(g.resource_claim.c.crawl_run_id.is_not(None))
            )

    def submit(self, which):
        body = {"parameters": {"scenario": 0}}

        def once():
            return self.api.call(
                "/jobs/" + self.get("job") + "/runs", body, 202, **{"Idempotency-Key": "switch-" + which}
            )

        accepted = once()
        assert accepted["decision"] == "ACCEPTED" and once() == accepted
        rid = accepted["crawl_run_id"]
        self.save(which, rid)
        snap = self.snapshot(rid)
        assert snap["settlement"]["version"] == "2"
        assert snap["release"]["framework_version"] == self.installed["installed_version"]
        self.save(which + "-digest", g.request_digest(snap))
        self.fact("accepted", rid=rid, held=self.holds(), release=snap["release"]["framework_version"])
        return snap

    def bind_old(self):
        if not g.ROOT.exists():
            shutil.copytree(self.root / "publications", g.ROOT)
        route = self.get("route")
        route["business"]["mysql"]["password"] = self.pw
        os.environ["CONSOLE_CONTROL_ROUTES"] = json.dumps({"local": route})
        return route

    def verify(self, which):
        """恢复前后逐项核对冻结快照、退出证明、队列、业务行、收据和归档。"""
        rid = self.get(which)
        snap = self.snapshot(rid)
        cid = snap["control_run_id"]
        assert g.request_digest(snap) == self.get(which + "-digest")
        ns = snap["deployment"]["namespace"]
        store = control.RedisRunStore(self.ctrl, ns)
        cmd = control.RedisCommandQueue(self.ctrl, ns).stats()
        record = store.get(cid)
        assert store.count_active_runs() == 0 and (
            not any((cmd.pending, cmd.inflight, cmd.delayed, cmd.dead))
        )
        assert (
            record.exit_proof.matches(record)
            and record.exit_proof.exit_code == 0
            and (not record.owner_lease_expires_at)
        )
        assert record.terminal_receipt["owner_epoch"] == record.owner_epoch
        result = record.terminal_receipt["run_result"]
        assert result["succeeded"] == 2 and result["delivery_status"] == "complete"
        assert self.holds() == 0
        data = self.api.call("/runs/" + rid)
        assert data["settled"] and (not data["held"]) and (data["acceptance_status"] == "PASSED")
        assert data["exit_status"] == "VERIFIED" and data["evidence_status"] == "CONFIRMED"
        assert data["release"]["framework_version"] == snap["release"]["framework_version"]
        assert data["delivery_summaries"][0]["inserted_count"] == 2
        assert self.sql("SELECT id,amount FROM orders ORDER BY id") == (
            [(1, 100), (2, 200), (3, 300), (4, 400)] if which == "returned" else [(1, 100), (2, 200)]
        )
        receipts = self.sql(
            "SELECT request_id,pipeline_name,fencing_token FROM strider_sink_receipts WHERE run_id=%s ORDER BY request_id",
            cid,
        )
        rows = self.sql(
            "SELECT request_id,sink_id,fencing_token,commit_id FROM strider_sink_commits WHERE run_id=%s ORDER BY request_id",
            cid,
        )
        assert len(rows) == len(receipts) == 2 and [r[:3] for r in rows] == receipts
        page = self.api.call("/runs/" + rid + "/commits")
        assert {x["commit_id"]: x["request_id"] for x in page["items"]} == {r[3]: r[0] for r in rows}
        q = g.RedisLeaseQueue("orders:" + cid, redis_client=self.biz)
        inv = dict(queue_inventory(q))
        events = dict(event_inventory(RedisEventOutboxStore("orders:" + cid, redis_client=self.biz)))
        assert (
            inv["completed"] == 2
            and (not any((v for k, v in inv.items() if k != "completed")))
            and (not any(events.values()))
        )
        assert set(self.biz.zrange(q.key_completed, 0, -1)) == {r[0] for r in rows}
        identity = read_redis_identity(self.biz)
        evidence = dict(
            rid=rid,
            run=cid,
            snapshot=g.request_digest(snap),
            dataset=identity.dataset_id,
            generation=identity.generation,
            proof=record.exit_proof.source,
            epoch=record.owner_epoch,
            commit_ids=[r[3] for r in rows],
            exit_status=data["exit_status"],
            status=data["acceptance_status"],
            completed=2,
            held=0,
        )
        if self.stage in ("finish", "modern") or which == "returned":
            self.save(which + "-facts", evidence)
            self.save(which + "-process", identity.process_run_id)
        assert evidence == self.get(which + "-facts")
        restarted = identity.process_run_id != self.get(which + "-process")
        if which != "returned" and self.stage in ("pre_restore", "upgrade", "rollback", "retained", "both"):
            assert restarted
        self.fact("complete", **evidence, restarted=restarted, events=events, queue=inv)

    def old_run(self, which="first"):
        route = self.bind_old()
        snap = self.snapshot(self.get(which))
        cid = snap["control_run_id"]
        ns = route["namespace"]
        store = control.RedisRunStore(self.ctrl, ns)
        agent = control.WorkerSupervisor(
            store,
            control.RedisCommandQueue(self.ctrl, ns),
            g.REGISTRY,
            env=self.env,
            execution_backend=g.LoggingBackend(
                os.environ["CONSOLE_LOG_ROOT"], python_executable=sys.executable
            ),
            host_id="g1local",
        )
        self.stack.callback(agent.stop)
        g.dispatch()
        assert store.get(cid).status == control.RunStatus.QUEUED
        assert agent.process_once()
        end = time.monotonic() + 35
        while not store.get(cid).status.is_terminal:
            assert time.monotonic() < end
            agent.process_once()
        g.dispatch()
        self.verify(which)
        build = g.publications.artifact("build", "g1", "local_g1")
        plan = g.publications.target("local", build, "test")
        g.readiness.Reporter(g.ROOT / "live/local", plan, build).publish(self.get("checks"), capacity=1)
        shutil.copytree(g.ROOT, self.root / "publications", dirs_exist_ok=True)

    def check_old_admission(self):
        route = self.bind_old()
        rid = self.get("first")
        snap = self.snapshot(rid)
        with self.engine.connect() as conn:
            dep = conn.execute(sa.select(deployment).where(deployment.c.id == "local")).one()
            current = conn.execute(sa.select(job).where(job.c.id == self.get("job"))).one()
            live = g.publications.live(dep.id, dep.readiness["identity"])
            assert live
            try:
                triggers._prepare(conn, current, dep, {"scenario": 0}, dry_run=False)
            except triggers.NotReady:
                ready = False
            else:
                ready = True
        try:
            Control({"local": route}).bind(snap, sending=True)
        except Unavailable:
            bound = False
        else:
            bound = True
        assert not ready and (not bound)
        self.fact("old_admission", heartbeat=live, ready=ready, dispatch=bound, held=self.holds())
        if self.stage == "pending":
            view = self.api.call("/runs/" + rid)
            assert view["dispatch_phase"] == "PENDING" and (not view["settled"]) and (self.holds() == 4)
            assert not control.RedisRunStore(self.ctrl, route["namespace"]).get(snap["control_run_id"])
            assert self.sql("SELECT count(*) FROM orders") == [(0,)]
            self.fact("blocked_cutover", held=self.holds(), phase="PENDING")
        else:
            self.verify("first")
            path = "/jobs/" + self.get("job") + "/runs"
            body = {"parameters": {"scenario": 0}}
            replay = self.api.call(path, body, 202, **{"Idempotency-Key": "switch-first"})
            assert replay["crawl_run_id"] == rid and self.holds() == 0
            self.fact("replay", rid=rid, held=0)
            outcome = self.api.call(path, body, 200, **{"Idempotency-Key": "cross-version"})
            with self.engine.connect() as conn:
                pending = conn.scalar(
                    sa.select(sa.func.count())
                    .select_from(g.dispatch_outbox)
                    .where(g.dispatch_outbox.c.phase == "PENDING")
                )
            self.fact(
                "fresh_to_old",
                decision=outcome["decision"],
                reason=outcome.get("reason"),
                pending=pending,
                held=self.holds(),
            )
            assert (
                outcome.get("reason") == "deployment_not_ready"
                and (not ready)
                and (outcome["decision"] == "BLOCKED")
                and (self.holds() == pending == 0)
            )

    def rollback_orders(self, environ, start_response):
        value = g.orders(environ, start_response)[0]
        return [str(int(value) + 2).encode()]

    def decoder(self):
        """旧端可只读解码新版结果，但不得领取或重新派发。"""
        snap = self.snapshot(self.get("second"))
        cid = snap["control_run_id"]
        store = control.RedisRunStore(self.ctrl, snap["deployment"]["namespace"])
        key = store._run_key(cid)
        before = self.ctrl.get(key)
        receipt = json.loads(before)["terminal_receipt"]
        assert "run_result" not in receipt and json.loads(receipt["run_result_json"])["succeeded"] == 2
        row = store.get(cid)
        assert row.terminal_receipt["run_result"] == json.loads(
            receipt["run_result_json"]
        ) and row.exit_proof.matches(row)
        assert self.ctrl.get(key) == before and self.holds() == 0
        assert self.sql("SELECT COUNT(*) FROM strider_sink_commits WHERE run_id=%s", cid) == [(2,)]
        self.fact("legacy_read_only", worker="docker", restored_result=True, raw_unchanged=True)
        route = self.get("new-route")
        dep = snap["deployment"]
        release = snap["release"]
        assert g.request_digest(snap) == self.get("second-digest")
        assert dep["id"] == "modern" and route["namespace"] == dep["base_namespace"]
        assert all(
            (route[k] == dep[k] for k in ("backend", "control_ref", "config_revision", "binding_revision"))
        )
        assert route["release_id"] == release["id"] and route["image_digest"] == release["image_digest"]
        assert (
            g.request_digest(route["registry"]) == release["registry_digest"]
            and snap["entry"] in route["registry"]
        )
        assert route["ready"] and dep["node"] and (dep["backend"] == "docker")
        old = Control({dep["id"]: route})
        assert old.version == "1.0.0a6" and release["framework_version"] == "1.0.0a7"

        def counts():
            with self.engine.connect() as conn:
                out = conn.execute(
                    sa.select(g.dispatch_outbox.c.id, g.dispatch_outbox.c.phase).order_by(
                        g.dispatch_outbox.c.id
                    )
                ).all()
            return (
                out,
                self.holds(),
                self.sql("SELECT id,amount FROM orders ORDER BY id"),
                self.sql("SELECT commit_id FROM strider_sink_commits ORDER BY commit_id"),
                self.ctrl.get(key),
            )

        prior = counts()
        assert len(prior[0]) == 2 and all((x.phase == "CONFIRMED" for x in prior[0]))
        assert prior[1] == 0 and len(prior[2]) == len(prior[3]) == 2 and (prior[4] == before)
        for sending in (False, True):
            try:
                old.bind(snap, sending=sending)
            except Unavailable:
                pass
            else:
                raise AssertionError("旧版控制端错误接管新版快照")
        assert counts() == prior
        self.fact(
            "reverse_guard",
            current_bound=True,
            old_read_bind=False,
            old_send_bind=False,
            outbox=2,
            held=0,
            commits=2,
            raw_unchanged=True,
        )

    def ddl(self):
        columns = self.sql(
            "SELECT TABLE_NAME,COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,COLUMN_DEFAULT,EXTRA FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=%s ORDER BY TABLE_NAME,ORDINAL_POSITION",
            self.db,
        )
        keys = self.sql(
            "SELECT TABLE_NAME,INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=%s ORDER BY TABLE_NAME,INDEX_NAME,SEQ_IN_INDEX",
            self.db,
        )
        assert {"orders", "strider_sink_receipts", "strider_sink_commits", "strider_task_fences"} <= {
            r[0] for r in columns
        }
        sig = hashlib.sha256(json.dumps([columns, keys]).encode()).hexdigest()
        if self.stage == "seed":
            self.save("schema", sig)
        assert self.get("schema") == sig and self.sql(
            "SELECT version_num FROM platform_success.alembic_version"
        ) == [("0021",)]
        self.fact("schema", schema="0021", columns=len(columns), keys=len(keys), digest=sig)

    def prepare_node(self):
        """先尝试复用旧业务域触发冲突，再在新域上执行真实 Docker Worker。"""
        import secrets
        from contextlib import closing

        from strider_console.node_agent import NodeAgent, NodeConfig
        from strider_console.release_manifest import PROTOCOL_VERSIONS

        target = self.stage
        bindings = self.get("bindings")
        if self.stage == "modern":
            with pymysql.connect(host="g1db", user="root", password=self.pw) as conn, conn.cursor() as cur:
                cur.execute("CREATE DATABASE orders_next CHARACTER SET utf8mb4")
            with closing(g.MysqlDB(ip="g1db", user_name="root", user_pass=self.pw, db=self.db)) as writer:
                writer.execute("CREATE TABLE orders(id INT PRIMARY KEY, amount INT NOT NULL) ENGINE=InnoDB")
                g.MysqlReceiptStore(writer).ensure_schema()
            ident = g.ensure_redis_identity(self.biz)
            assert ident.dataset_id != bindings["events"]["instance"]
            bindings["biz"]["db"] = self.db
            bindings["events"].update(instance=ident.dataset_id, generation=ident.generation)
            self.ddl()
        baked = json.loads(Path("upgrade_build.json").read_text())
        origin = self.env["G1_HTTP"]
        assert baked["id"] == "upgrade" and baked["registry"] == g.REGISTRY
        assert baked["source_digest"] == os.environ["G1_SOURCE"] and baked["git_sha"] == os.environ["G1_BASE"]
        meta = dict(
            repository="local_g1",
            git_sha=baked["git_sha"],
            git_ref=baked["git_sha"],
            source_digest=baked["source_digest"],
            image_digest=os.environ["G1_DIGEST"],
            image_id=os.environ["G1_ID"],
            lock_digest=g.readiness.installed_lock(),
            python_version=g.platform.python_version(),
            framework_version="1.0.0a7",
            manifest=baked["manifest"],
            registry=g.REGISTRY,
            passed=True,
        )
        spec = dict(
            project_id="g1",
            environment="test",
            release_id="upgrade",
            pool="private",
            backend="docker",
            control_ref="control4",
            config_revision="cfg4",
            binding_revision="bind4",
            bindings=bindings,
        )
        g.ROOT.mkdir()
        (g.ROOT / "artifacts.json").write_text(json.dumps({"upgrade": meta}))
        (g.ROOT / "targets.json").write_text(json.dumps({target: spec}))
        build = g.publications.artifact("upgrade", "g1", "local_g1")
        plan = g.publications.target(target, build, "test")
        node = "node-a"
        cfg = NodeConfig(
            node_id=node,
            deployment_id=target,
            publications_root=str(g.ROOT),
            log_root="/tmp/logs/" + node,
            control_redis={"host": "g1ctrl"},
            capacity=1,
            verify_docker=True,
            log_proxy_host="127.0.0.1",
            log_proxy_port=0,
            log_proxy_token=secrets.token_hex(24),
            live_inspect=dict(image_id=meta["image_id"], baked=baked, registry=g.REGISTRY),
            extra_run_args=("--network", os.environ["G2_NETWORK"], "-e", "G1_PASSWORD"),
            worker_env={"G1_HTTP": str(origin), "G1_BUSINESS": os.environ["G1_BUSINESS"]},
        )
        agent = NodeAgent(cfg)
        agent.start(start_supervisor=False)
        self.stack.callback(agent.stop)
        checks = agent._checks
        assert checks["bindings"] == bindings and checks["sink_targets"] == {g.SINK: "orders"}
        assert checks["preflight_pids"]["orders"] != os.getpid() and checks["delivery"] == ["transactional"]
        assert "docker_seed_protocol" not in checks and checks["strider"] == "1.0.0a7"
        assert {k: self.installed["protocols"][k] for k in PROTOCOL_VERSIONS} == PROTOCOL_VERSIONS
        self.fact("preflight", node=node, namespace=agent.context.node_namespace, protocol=PROTOCOL_VERSIONS)
        if self.stage == "conflict":
            self.api.call("/projects/g1/releases", {"environment": "test", "artifact_id": "upgrade"}, 201)
        self.api.call(
            "/deployments", {"target_id": target, "environment": "test", "release_id": "upgrade"}, 201
        )
        self.api.call(f"/deployments/{target}/nodes/{node}/register", {})
        route = {
            k: plan[k]
            for k in ("namespace", "control_ref", "release_id", "config_revision", "binding_revision")
        }
        route.update(
            backend="docker",
            ready=True,
            image_digest=meta["image_digest"],
            registry=g.REGISTRY,
            redis={"host": "g1ctrl"},
            business={
                "redis": {"host": "g1biz", "db": 0},
                "mysql": {
                    "host": "g1db",
                    "username": "root",
                    "password": os.environ["G1_PASSWORD"],
                    "database": os.environ["G1_BUSINESS"],
                },
            },
        )
        return agent, route

    def modern(self):
        target = self.stage
        agent, route = self.prepare_node()
        os.environ["CONSOLE_CONTROL_ROUTES"] = json.dumps({target: route})
        view = self.api.call(f"/deployments/{target}/impact")
        self.fact("impact", can_activate=view["can_activate"], blockers=view["blockers"])
        if self.stage == "conflict":
            assert not view["can_activate"] and any(
                (b["code"] == "cold_cutover_required" for b in view["blockers"])
            )
            assert (
                self.api.call(f"/deployments/{target}/activate", {"expected_revision": 1}, 409)["error"]
                == "cold_cutover_required"
            )
            assert self.holds() == 0
            return
        assert view["can_activate"]
        result = self.api.call(f"/deployments/{target}/activate", {"expected_revision": 1})
        assert result["revision"] == 2 and result["updated_jobs"] == 1
        old = self.api.call("/deployments/local/impact")
        assert not old["can_activate"] and any(
            (b.get("reason") == "framework_version_mismatch" for b in old["blockers"])
        )
        assert (
            self.api.call("/deployments/local/activate", {"expected_revision": 2}, 409)["error"]
            == "deployment_not_ready"
        )
        self.fact("rollback_guard", old=old["blockers"], activated=result)
        self.run_new_worker(agent, route)

    def run_new_worker(self, agent, route):
        target = self.stage
        snap = self.submit("second")
        assert snap["deployment"]["id"] == target and snap["release"]["framework_version"] == "1.0.0a7"
        assert snap["deployment"]["namespace"] != self.get("route")["namespace"]
        assert Control({target: route}).bind(snap, sending=True)
        self.save("new-route", {k: value for k, value in route.items() if k != "business"})
        cid = snap["control_run_id"]
        g.dispatch()
        sup = agent.supervisor
        assert sup.store.get(cid).status == control.RunStatus.QUEUED
        assert sup.process_once()
        record = sup.store.get(cid)
        assert record.execution_backend == "docker" and (not record.launch_pending)
        container = record.execution_ref.removeprefix("docker:")
        assert len(container) == 64
        assert (
            subprocess.check_output(
                ["docker", "inspect", "--format", "{{.Image}}", container], text=True
            ).strip()
            == os.environ["G1_ID"]
        )
        assert int(subprocess.check_output(["docker", "wait", container], timeout=40)) == 0
        assert sup.reap_finished() == 1
        g.dispatch()
        self.verify("second")
        assert self.snapshot(self.get("first"))["release"]["framework_version"] == "1.0.0a6"
        assert self.sql("SELECT COUNT(*) FROM orders_success.orders") == [(2,)]

    def rollback(self):
        self.bind_old()
        assert self.snapshot(self.get("second")) is None
        assert self.sql(
            "SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='orders_next'"
        ) == [(0,)]
        build = g.publications.artifact("build", "g1", "local_g1")
        plan = g.publications.target("local", build, "test")
        baked = json.loads(Path("g1_build.json").read_text())
        checks = g.readiness.inspect(
            plan, build, image_id=os.environ["G1_ID"], baked=baked, registry=baked["registry"], env=self.env
        )
        assert (
            checks["bindings"] == self.get("bindings") and checks["preflight_pids"]["orders"] != os.getpid()
        )
        assert checks["delivery"] == ["transactional"] and checks["strider"] == "1.0.0a6"
        g.readiness.Reporter(g.ROOT / "live/local", plan, build).publish(checks, capacity=1)
        self.fact("revalidated", delivery=checks["delivery"], version=checks["strider"])
        assert self.api.call(
            "/jobs/" + self.get("job") + "/runs",
            {"parameters": {"scenario": 0}},
            202,
            **{"Idempotency-Key": "switch-first"},
        )["crawl_run_id"] == self.get("first")
        assert self.holds() == 0
        self.submit("returned")
        self.old_run("returned")
        self.fact("isolated_rollback", original=2, additional=2, a7_run_absent=True)

    def checkpoint(self):
        """登录也会产生审计写入，必须先核对恢复点。"""
        tables = (
            audit_log,
            trigger_record,
            g.crawl_run,
            g.dispatch_outbox,
            pending_trigger,
            release,
            deployment,
        )
        with self.engine.connect() as conn:
            conn.exec_driver_sql("START TRANSACTION READ ONLY")
            counts = {t.name: conn.scalar(sa.select(sa.func.count()).select_from(t)) for t in tables}
            default = conn.execute(sa.select(deployment_default)).one()
            assert (default.deployment_id, default.revision) == ("local", 1)
            assert not counts[pending_trigger.name]
            assert (
                counts[g.crawl_run.name] == counts[trigger_record.name] == counts[g.dispatch_outbox.name] == 1
            )
            assert counts[release.name] == counts[deployment.name] == 1
            assert conn.scalar(sa.select(release.c.framework_version)) == "1.0.0a6"
            conn.rollback()
        if self.stage == "finish":
            self.save("old-state", counts)
        assert counts == self.get("old-state")
        self.fact("cold_checkpoint", counts=counts, default="local", held=self.holds())

    def read_before_login(self):
        with self.engine.connect() as conn:
            conn.exec_driver_sql("START TRANSACTION READ ONLY")
            rid = self.get("first")
            frozen = conn.scalar(sa.select(g.crawl_run.c.snapshot).where(g.crawl_run.c.id == rid))
            assert g.request_digest(frozen) == self.get("first-digest")
            assert conn.scalar(sa.select(sa.func.count()).select_from(g.crawl_run)) == 1
            assert not conn.scalar(
                sa.select(sa.func.count())
                .select_from(g.resource_claim)
                .where(g.resource_claim.c.crawl_run_id.is_not(None))
            )
            assert not conn.scalar(
                sa.select(sa.func.count())
                .select_from(g.dispatch_outbox)
                .where(g.dispatch_outbox.c.phase != "CONFIRMED")
            )
            cid = frozen["control_run_id"]
            assert (
                conn.exec_driver_sql(
                    "SELECT COUNT(*) FROM orders_success.strider_sink_commits WHERE run_id=%s", (cid,)
                ).scalar()
                == 2
            )
            store = control.RedisRunStore(self.ctrl, frozen["deployment"]["namespace"])
            rec = store.get(cid)
            assert rec.exit_proof.matches(rec) and rec.terminal_receipt["run_result"]["succeeded"] == 2
            assert read_redis_identity(self.biz).dataset_id == self.get("first-facts")["dataset"]
            assert (
                dict(queue_inventory(g.RedisLeaseQueue("orders:" + cid, redis_client=self.biz)))["completed"]
                == 2
            )
            conn.rollback()
            self.fact(
                "read_only_before_login", snapshot=self.get("first-digest"), commits=2, completed=2, held=0
            )

    def run(self):
        with ExitStack() as self.stack:
            if self.stage == "seed":
                bindings = g.setup_stores("success")
            else:
                for _ in range(140):
                    try:
                        with pymysql.connect(host="g1db", user="root", password=self.pw, connect_timeout=1):
                            pass
                        break
                    except pymysql.OperationalError:
                        time.sleep(0.2)
                else:
                    raise TimeoutError("恢复的私有 MySQL 尚未就绪")
            app = g.create_app()
            self.engine = g.platform_engine()
            self.stack.callback(self.engine.dispose)
            self.stack.callback(app.extensions["console_engine"].dispose)
            port = self.stack.enter_context(g.http(app))
            origin = self.stack.enter_context(
                g.http(self.rollback_orders if self.stage == "rollback" else g.orders)
            )
            self.api = g.Api(port)
            self.ctrl = self.stack.enter_context(Redis(host="g1ctrl"))
            self.biz = self.stack.enter_context(Redis(host="g1biz", decode_responses=True))
            if self.stage != "modern":
                self.ddl()
            if self.stage in ("pre_restore", "upgrade", "rollback"):
                self.checkpoint()
            if self.stage == "upgrade":
                self.read_before_login()
            if self.stage != "old_decoder":
                self.login()
            self.env = {
                k: os.environ[k]
                for k in ("PYTHONPATH", "PYTHONDONTWRITEBYTECODE", "G1_PASSWORD", "G1_BUSINESS")
            }
            self.env["G1_HTTP"] = str(origin)
            if self.stage == "seed":
                name, _, reporter, checks = g.prepare(self.api, bindings, self.env)
                self.save("job", name)
                self.save("checks", checks)
                route = json.loads(os.environ["CONSOLE_CONTROL_ROUTES"])["local"]
                del route["business"]["mysql"]["password"]
                self.save("route", route)
                self.save("bindings", bindings)
                self.submit("first")
                reporter.publish(checks, capacity=1)
                shutil.copytree(g.ROOT, self.root / "publications")
            elif self.stage in ("pending", "history"):
                self.check_old_admission()
            elif self.stage == "finish":
                self.old_run()
                self.checkpoint()
            elif self.stage in ("pre_restore", "upgrade", "rollback", "both"):
                self.verify("first")
                if self.stage == "rollback":
                    self.rollback()
                if self.stage == "both":
                    assert self.snapshot(self.get("returned")) is None
            elif self.stage == "old_decoder":
                self.decoder()
            elif self.stage == "retained":
                self.verify("second")
            elif self.stage in ("conflict", "modern"):
                self.modern()
            else:
                raise ValueError(self.stage)
        print("OK", self.stage, flush=True)


if __name__ == "__main__":
    Cutover(sys.argv[1], sys.argv[2]).run()

"""C03。真实 Redis 与 Worker，Docker 组使用装有同版 wheel 和 c03.workers 的专用测试镜像。"""

import json
import os
import subprocess
import sys
import time
from contextlib import ExitStack
from dataclasses import asdict, replace
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest
import sqlalchemy as sa
from strider import control as native

from strider_console import dispatcher
from strider_console.adapters.strider.dispatch import Control, InvalidStart
from strider_console.adapters.strider.output import LoggingBackend
from strider_console.models import crawl_run, dispatch_outbox, execution, resource_claim, run_event
from strider_console.node_agent import NodeAgent, NodeConfig
from strider_console.services import resources, stops
from strider_console.services.run_directives import new_control_run_id
from strider_console.services.snapshots import request_digest
from strider_console.services.triggers import attach_claims
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests.fixtures_settlement import freeze_transaction
from tests.test_c06_mysql import SOCKET, ledger as ledger
from tests.test_evidence_incremental_pagination import _seed_run
from tests.test_node_agent import _prepare_remote_publication

IMAGE = os.getenv("CONSOLE_C03_DOCKER_IMAGE")
DOCKER = pytest.param("docker", marks=pytest.mark.skipif(not IMAGE, reason="需 C03 专用 Docker 镜像"))
BACKENDS = ["local", DOCKER]


def _docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=20).strip()


def _agent(tmp_path, endpoint, biz):
    root = tmp_path / "pub"
    root.mkdir()
    meta = _prepare_remote_publication(root, biz, project_id="c03", entry="s", target_id="dep_ev")
    path = root / "artifacts.json"
    data = json.loads(path.read_text())
    data[meta["build_id"]].update(image_id=IMAGE, image_digest=IMAGE)
    path.write_text(json.dumps(data))
    return NodeAgent(NodeConfig(
        node_id="node03", deployment_id="dep_ev", publications_root=str(root),
        log_root=str(tmp_path / "logs"), control_redis=endpoint,
        # 控制容器仅启用 loopback。Worker 共享其网络命名空间，仍由同一个私有 Redis 提供激活与回执。
        verify_docker=True, extra_run_args=("--network", "container:" + os.environ["CONSOLE_C03_CONTROLLER"]),
        checks=dict(meta["checks"], image_id=IMAGE), log_proxy_host="127.0.0.1",
        log_proxy_port=0, log_proxy_token=uuid4().hex,
    ))


def _wait(check):
    until = time.monotonic() + 15
    while not check():
        assert time.monotonic() < until
        time.sleep(0.05)


class Chain:
    def __init__(self, engine, redis, tmp_path, agent):
        self.engine = engine
        self.redis = redis
        self.ready = tmp_path / "ready"
        self.agent = agent
        self.docker = agent is not None
        self.registry = agent.context.registry if agent else {"s": "tests.c03_worker:build_s"}
        backend = Path(__file__).resolve().parents[1]
        self.env = {
            "PYTHONPATH": os.pathsep.join((str(backend / "src"), str(backend))),
            "PYTHONDONTWRITEBYTECODE": "1", "C03_READY": str(self.ready),
        }
        self.backend = agent.backend if agent else LoggingBackend(str(tmp_path / "logs"), python_executable=sys.executable)

    def prepare(self, outcome="normal", *, database=None, business_redis=None, mode="none"):
        with self.engine.begin() as conn:
            snap, eid, self.cid = _seed_run(conn, run_id="cr_" + uuid4().hex, created_at=datetime.now(UTC).replace(tzinfo=None))
            dep = snap["deployment"]
            snap["parameters"] = {"threads": {"normal": 1, "failed": 2, "stop": 3}[outcome]}
            snap["release"].update(framework_version=CURRENT_STRIDER_VERSION, registry_digest=request_digest(self.registry))
            self.business = resources.mysql_key("server", "db", "orders")
            keys = [resources.job_slot(snap["job_id"])]
            route = {"redis": self.redis.endpoint, "ready": True, "registry": self.registry}
            if self.agent:
                ctx = self.agent.context
                dep.update(backend="docker", namespace=ctx.node_namespace, base_namespace=ctx.plan["namespace"],
                           pool=ctx.plan["pool"], control_ref=ctx.plan["control_ref"],
                           node={"id": "node03", "slot": 0, "capacity": 1})
                snap["release"].update(id=ctx.build["id"], image_digest=IMAGE)
                keys.append(resources.node_slot(snap["project_id"], "prod", dep["pool"], "node03", 0))
            if database:
                self.cid = new_control_run_id(spider=True)
                snap.update(runtime_run_id=self.cid, control_run_id=self.cid,
                            resource_policy={"sink_lock": "exclusive_table"})
                dep["bindings"] = {"biz": database.server}
                snap.update(spider_kind="AirSpider", acceptance_rules={"min_inserted": {"default:main": 1}})
                self.business = resources.mysql_key(database.server, database.name, "orders")
                route.update(database.route)
                self.env.update(C03_DB=database.name, CONSOLE_C06_MYSQL_SOCKET=os.environ["CONSOLE_C06_MYSQL_SOCKET"])
            if business_redis:
                from strider_console.adapters.strider.redis_identity import ensure_redis_identity

                with business_redis.client() as client:
                    identity = ensure_redis_identity(client)
                snap.update(spider_kind="Spider", recovery_mode=mode)
                if mode != "none":
                    snap["recovery_plan"] = native.RecoveryPlan(mode, "orders", "one", 1).to_dict()
                dep["redis_identity"] = asdict(identity)
                keys.extend(resources.redis_key(identity.dataset_id, 0, space, f"s:{self.cid}",
                                                generation=identity.generation) for space in ("queue", "outbox"))
                route["business"]["redis"] = business_redis.endpoint
                self.env["C03_QUEUE_PORT"] = str(business_redis.port)
            dep["sink_targets"] = {"default:main": "orders"}
            if self.env.get("C03_OUTPUT") == "sparse":
                dep["sink_targets"]["audit:aux"] = "audit_log"
                keys.append(resources.mysql_key(database.server, database.name, "audit_log"))
            snap["resource_keys"] = sorted([self.business, *keys])
            freeze_transaction(snap)
            self.snap = snap
            route.update(namespace=dep.get("base_namespace", dep["namespace"]), backend=dep["backend"],
                         control_ref=dep["control_ref"], release_id=snap["release"]["id"])
            self.ctrl = Control({dep["id"]: route})
            conn.execute(crawl_run.update().where(crawl_run.c.id == snap["crawl_run_id"]).values(
                runtime_run_id=self.cid, snapshot=snap, acceptance_status="PENDING"))
            conn.execute(execution.update().where(execution.c.id == eid).values(
                control_run_id=self.cid, namespace=dep["namespace"], control_ref=dep["control_ref"], owner_epoch=0,
                control_status=None, exit_status="PENDING", evidence_status="PENDING"))
            conn.execute(dispatch_outbox.update().where(dispatch_outbox.c.execution_id == eid).values(
                phase="PENDING" if database else "CONFIRMED", request_digest=request_digest(snap)))
            self.claims = resources.reserve(conn, snap["job_id"], snap["resource_keys"])
            attach_claims(conn, snap["crawl_run_id"], eid, self.claims, 1)
        self.sup = self.agent.supervisor if self.agent else self.supervisor()
        self.store = self.sup.store
        if database:
            dispatcher.send(self.engine, self.ctrl, dispatcher.claim(self.engine))
        else:
            # 无业务库的旧执行只验退出与保留。新版不能重发未标记的 START，仍须接收在途证明。
            digest = request_digest(snap)
            with pytest.raises(InvalidStart, match="invalid_start_directives"):
                self.ctrl.observe(self.ctrl.bind(snap, sending=True), snap, digest, sending=True)
            assert self.record() is None
            service = self.ctrl.bind(snap, sending=False)
            try:
                assert service.create_run_once(self.cid, snap["entry"], snap["parameters"], digest).created
            finally:
                service.store.redis_client.close()
            assert self.ctrl.observe(self.ctrl.bind(snap, sending=False), snap, digest, sending=False)["source"] == "lookup"
        assert self.record() and self.record().status == native.RunStatus.QUEUED

    def supervisor(self):
        ns = self.snap["deployment"]["namespace"]
        client = self.stack.enter_context(self.redis.client(decode_responses=False))
        sup = native.WorkerSupervisor(
            native.RedisRunStore(client, ns), native.RedisCommandQueue(client, ns), self.registry,
            host_id="node03" if self.agent else "host03", execution_backend=self.backend, env=self.env,
        )
        self.stack.callback(sup.stop)
        return sup

    def record(self):
        with self.redis.client(decode_responses=False) as client:
            return native.RedisRunStore(client, self.store.namespace).get(self.cid)

    def refresh(self):
        dispatcher.reconcile(self.engine, self.ctrl, startup=True)
        with self.engine.connect() as conn:
            self.worker = conn.execute(sa.select(execution).where(execution.c.id == self.snap["execution_id"])).one()
            self.verdict = conn.scalar(sa.select(crawl_run.c.acceptance_status).where(
                crawl_run.c.id == self.snap["crawl_run_id"]))
            self.held = dict(conn.execute(sa.select(resource_claim.c.resource_key, resource_claim.c.generation)
                                         .where(resource_claim.c.crawl_run_id == self.snap["crawl_run_id"])).all())

    def events(self, source):
        with self.engine.connect() as conn:
            return conn.scalars(sa.select(run_event.c.payload).where(
                run_event.c.execution_id == self.snap["execution_id"], run_event.c.source == source)).all()

    def start(self):
        q = self.sup.command_queue
        cmd = q.consume()
        assert cmd and self.sup._handle_start(cmd)
        assert q.ack(cmd.command_id, receipt_token=cmd.receipt_token)
        self.live = self.record()

    def launch(self, outcome="normal"):
        self.start()
        assert self.live.status == native.RunStatus.RUNNING and self.live.owner_lease_expires_at
        self.refresh()
        assert self.worker.control_status == "running" and self.held == self.claims
        ref = self.live.execution_ref
        if outcome == "stop":
            if self.docker:
                _wait(lambda: subprocess.run(["docker", "exec", ref[7:], "test", "-f", "/tmp/c03-ready"],
                                             capture_output=True, timeout=5).returncode == 0)
            else:
                _wait(self.ready.exists)
            with self.engine.begin() as conn:
                stops.request_stop(conn, self.worker)
            self.refresh()
            assert self.record().status == native.RunStatus.STOPPING
            assert self.worker.exit_status != "VERIFIED" and self.held == self.claims
            self.sup.process_once()
        else:
            proc = self.sup._executions[self.cid].proc
            rc = int(_docker("wait", ref[7:])) if self.docker else proc.wait(timeout=20)
            assert rc == int(outcome == "failed")

    def finish(self, outcome="normal", *, complete=False):
        _wait(lambda: self.sup.reap_finished() or self.record().status.is_terminal)
        end = self.record()
        proof = end.exit_proof
        assert proof.matches(end) and proof.supervisor_id == self.live.supervisor_id
        assert proof.owner_epoch == self.live.owner_epoch and end.owner_lease_expires_at is None
        assert proof.source == ("docker.inspect" if self.docker else "local_process.poll")
        assert end.status.value == {"normal": "succeeded", "failed": "failed", "stop": "stopped"}[outcome]
        assert not self.store.count_active_runs() and self.cid not in self.sup._executions
        for _ in range(2):
            self.refresh()
            assert self.worker.control_status == end.status.value
            assert self.worker.exit_status == "VERIFIED" and self.worker.exit_code == proof.exit_code
            assert self.worker.owner_epoch == proof.owner_epoch
            assert self.verdict == ("PASSED" if complete else "UNKNOWN" if outcome == "normal" else "FAILED")
            assert self.held == ({} if complete else {self.business: self.claims[self.business]})
            assert self.events("exit") == [{k: v for k, v in asdict(proof).items() if k != "observed_at"}]
            assert sorted(e["kind"] for e in self.events("release")) == (["business", "compute"] if complete else ["compute"])
            assert not self.events("conflict")
        if self.docker:
            assert not _docker("ps", "-aq", "--filter", f"label=strider.run_id={self.cid}")
            if outcome != "stop":
                receipt = end.terminal_receipt
                assert receipt and receipt["owner_epoch"] == proof.owner_epoch
                assert receipt["status"] == end.status.value and receipt["exit_code"] == proof.exit_code
                assert len(self.events("receipt")) == 1
                if outcome == "failed":
                    assert "本例应非零退出" in receipt["error"]
        return end


@pytest.fixture
def chain(request, console_engine, redis_factory, tmp_path):
    redis = redis_factory("ctrl")
    with ExitStack() as stack:
        agent = None
        if request.param == "docker":
            agent = _agent(tmp_path, redis.endpoint, redis_factory("biz"))
            agent.start(start_supervisor=False)
            stack.callback(agent.stop)
        item = Chain(console_engine, redis, tmp_path, agent)
        item.stack = stack
        if not agent:
            stack.callback(item.backend.flush)
        try:
            yield item
        finally:
            stack.close()
            if agent and hasattr(item, "cid"):
                for cid in _docker("ps", "-aq", "--no-trunc", "--filter", f"label=strider.run_id={item.cid}").splitlines():
                    _docker("rm", "-f", cid)


@pytest.mark.parametrize("chain", BACKENDS, indirect=True)
@pytest.mark.parametrize("outcome", ["normal", "failed", "stop"])
def test_observed_exit(chain, outcome):
    chain.prepare(outcome)
    chain.launch(outcome)
    end = chain.finish(outcome)
    if chain.docker and outcome == "stop":
        assert end.terminal_receipt["status"] == "stopped"
        assert end.terminal_receipt["owner_epoch"] == end.owner_epoch
        assert end.terminal_receipt["exit_code"] == end.exit_proof.exit_code
        assert len(chain.events("receipt")) == 1


@pytest.mark.skipif(not SOCKET, reason="需 C06 私有 MySQL socket")
@pytest.mark.parametrize("chain", ["local"], indirect=True)
@pytest.mark.parametrize("delayed", [False, True])
def test_complete_local_delivery(chain, ledger, delayed):
    chain.prepare(database=ledger)
    chain.launch()
    # Worker 已退出并写回结果，Supervisor 尚未 poll。不能仅凭回执释放任何占用。
    rec = chain.record()
    assert rec.exit_proof is None and rec.terminal_receipt["run_result"]["delivery_status"] == "complete"
    chain.refresh()
    assert chain.worker.exit_status != "VERIFIED" and len(chain.held) == 2
    if delayed:
        assert chain.sup.reap_finished() == 1
        final = chain.record()
        chain.store.save(replace(final, exit_proof=None))
        chain.refresh()
        assert chain.worker.exit_status == "UNVERIFIED" and chain.worker.evidence_status == "INCOMPLETE"
        assert chain.held == chain.claims and not chain.events("release")
        chain.store.save(final)
    end = chain.finish(complete=True)
    assert end.terminal_receipt["owner_epoch"] == end.owner_epoch == 1
    assert chain.worker.evidence_status == "CONFIRMED" and len(chain.events("receipt")) == 1
    assert ledger.reader.find("SELECT id,v FROM orders") == [(1, 1)]
    assert len(ledger.native.read_commits(chain.cid, "default:main")) == 1


def _expire(chain):
    _, ok = chain.store.transition(chain.cid, expected_statuses=(native.RunStatus.RUNNING,),
                                    updater=lambda r: setattr(r, "owner_lease_expires_at", 1))
    assert ok


@pytest.mark.parametrize("chain", BACKENDS, indirect=True)
@pytest.mark.parametrize("point", ["before_save", "before_release", "after_release"])
def test_interruption_and_redis_restart(chain, point):
    chain.prepare()
    chain.launch()
    read = chain.store.get

    def lose_reread(rid):
        rec = read(rid)
        if rec.status.is_terminal:
            raise ConnectionError(point)
        return rec

    method = {"before_save": "record_exit_proof", "before_release": "release_owner", "after_release": "get"}[point]
    with patch.object(chain.store, method, side_effect=lose_reread if point == "after_release" else ConnectionError(point)) as fault:
        assert chain.sup.reap_finished() == 1 and fault.called
    rec = chain.record()
    assert chain.cid in chain.sup._executions
    assert (rec.exit_proof is None) == (point == "before_save")
    assert rec.status.is_terminal == (point == "after_release")
    chain.refresh()
    if point != "after_release":
        assert chain.worker.exit_status != "VERIFIED" and chain.worker.exit_verified_at is None
        assert chain.held == chain.claims and not chain.events("release")
        _expire(chain)
    else:
        assert chain.worker.exit_status == "VERIFIED" and len(chain.held) == 1
    chain.redis.restart()
    assert chain.record().exit_proof == rec.exit_proof
    other = chain.supervisor()
    if point == "before_save" and not chain.docker:
        assert rec.terminal_receipt and not other.reconcile_runs()
        chain.refresh()
        assert chain.held == chain.claims and not chain.events("exit")
        assert chain.store.renew_owner(chain.cid, rec.supervisor_id, rec.owner_epoch, 30)[1]
    elif point != "after_release":
        assert other.reconcile_runs() == 1
    assert other.reconcile_runs() == 0
    if point == "before_release":
        terminal = chain.record()
        assert terminal.status.is_terminal
        # 终态若缺证，不能升级先前在持有租约时归档的证明。
        chain.store.save(replace(terminal, exit_proof=None))
        chain.refresh()
        assert chain.worker.exit_status == "UNVERIFIED" and chain.held == chain.claims
        chain.store.save(terminal)
    end = chain.finish()
    if rec.exit_proof:
        assert end.exit_proof == rec.exit_proof
    assert chain.sup.reap_finished() == 0


@pytest.mark.parametrize("chain", BACKENDS, indirect=True)
def test_takeover_then_late_proof(chain):
    chain.prepare()
    old, claimed = chain.store.claim_owner(chain.cid, "first", chain.sup.host_id, 30,
                                           execution_backend=chain.backend.backend_name)
    assert claimed and old.owner_epoch == 1
    chain.refresh()
    assert chain.worker.owner_epoch == 1
    _expire(chain)
    chain.launch()
    assert chain.sup.reap_finished() == 1
    end = chain.record()
    assert end.owner_epoch == 2 and end.exit_proof.matches(end)
    stale = replace(end.exit_proof, owner_epoch=1, supervisor_id="first")
    assert not chain.store.record_exit_proof(stale)[1]
    # 私有库注入历史缺证及乱序读取。只有重读真正的本代证明才可核销。
    for proof in (None, stale):
        chain.store.save(replace(end, exit_proof=proof))
        chain.refresh()
        assert chain.worker.owner_epoch == 2 and chain.worker.exit_status == "UNVERIFIED"
        assert chain.held == chain.claims and not chain.events("release")
    assert chain.events("stale") and not chain.events("exit")
    chain.store.save(end)
    chain.finish()


@pytest.mark.parametrize("chain", [DOCKER], indirect=True)
def test_docker_object_disappeared(chain):
    chain.prepare()
    chain.launch()
    _docker("rm", chain.live.execution_ref[7:])
    chain.sup.reap_finished()
    _expire(chain)
    assert chain.supervisor().reconcile_runs() == 0
    chain.refresh()
    assert chain.record().exit_proof is None and chain.store.count_active_runs() == 1
    assert chain.held == chain.claims and not chain.events("release")
    assert chain.worker.exit_status != "VERIFIED" and not chain.events("exit")


@pytest.mark.parametrize("chain", BACKENDS, indirect=True)
def test_control_unavailable_then_new_claim_generation(chain):
    chain.prepare()
    chain.launch()
    assert chain.sup.reap_finished() == 1
    chain.redis.stop()
    chain.refresh()
    assert chain.worker.observation_failed_at is not None
    assert chain.held == chain.claims and not chain.events("release")
    chain.redis.start()
    # 迟到的本代真证明也无权释放已经换代的计算资源。
    key = resources.job_slot(chain.snap["job_id"])
    with chain.engine.begin() as conn:
        conn.execute(resource_claim.update().where(resource_claim.c.resource_key == key)
                     .values(generation=chain.claims[key] + 1, reason="next"))
    chain.refresh()
    assert chain.worker.exit_status == "VERIFIED"
    # 节点槽仍属于原代，应单独释放。已换代的 job 槽和缺证的业务行都要保留。
    assert chain.held == {key: chain.claims[key] + 1, chain.business: chain.claims[chain.business]}
    expected = {k: v for k, v in chain.claims.items() if k not in chain.held}
    assert [e["released"] for e in chain.events("release")] == ([expected] if expected else [])
    with chain.engine.connect() as conn:
        assert conn.scalar(sa.select(resource_claim.c.reason).where(resource_claim.c.resource_key == key)) == "next"


@pytest.mark.parametrize("chain", [DOCKER], indirect=True)
@pytest.mark.parametrize("stop_first", [False, True])
def test_ambiguous_creation_needs_actual_container(chain, stop_first):
    chain.prepare()
    run = chain.backend._runner
    ids = []
    delayed = []
    with chain.engine.connect() as conn:
        intent = conn.execute(sa.select(dispatch_outbox.c.id, dispatch_outbox.c.claim_epoch)).one()
        row = dispatcher._intent(conn, dispatcher.Claim(*intent))

    def lose_reply(cmd, data, timeout):
        if cmd[1] == "run":
            # 先取计划读数，延迟到创建超时的观察已提交后再交给 Dispatcher。
            service = chain.ctrl.bind(chain.snap, sending=False)
            digest = request_digest(chain.snap)
            if stop_first:
                delayed.append(chain.ctrl.stop(service, chain.snap, digest))
            else:
                delayed.append(chain.ctrl.observe(service, chain.snap, digest, sending=False))
            result = run(cmd, data, timeout)
            assert result.returncode == 0
            ids.append(result.stdout.decode().strip())
        raise subprocess.TimeoutExpired(cmd, timeout)

    with patch.object(chain.backend, "_runner", side_effect=lose_reply):
        chain.start()
        assert chain.live.launch_pending and chain.live.exit_proof is None
        assert len(ids) == 1 and ids[0] not in chain.live.execution_ref
        # 未确认 docker run 的实际 ID，就不会执行第二阶段 ACTIVATE。a4 超时退出码为 2。
        assert int(_docker("wait", ids[0])) == 2
        assert chain.record().terminal_receipt is None
        assert not chain.record().worker_heartbeat_at
        chain.refresh()
        assert chain.live.termination_unverified and chain.worker.control_status == "stopping"
        assert chain.held == chain.claims and chain.worker.exit_status == "UNVERIFIED"
        since = chain.worker.unverified_since
        with chain.engine.begin() as conn:
            worker, _ = stops.lock_attempt(conn, chain.snap["execution_id"])
            dispatcher._record_control(conn, worker, row, delayed[0], None)
            assert conn.execute(sa.select(execution.c.control_status, execution.c.exit_status,
                                          execution.c.unverified_since)).one() == ("stopping", "UNVERIFIED", since)
        chain.refresh()
        assert since is not None and chain.worker.unverified_since == since
        assert not chain.events("exit")
    # 即使弱读丢失计划引用，也不能把已观察到的创建不明认作可信撤销。
    chain.store.save(replace(chain.live, status=native.RunStatus.STOPPED, finished_at=time.time(),
                             execution_ref=None, launch_pending=False, termination_unverified=False,
                             owner_lease_expires_at=None))
    chain.refresh()
    assert chain.worker.exit_status == "UNVERIFIED" and chain.held == chain.claims
    chain.store.save(replace(chain.live, owner_lease_expires_at=1))
    assert chain.supervisor().reconcile_runs() == 1
    end = chain.finish("stop")
    assert end.execution_ref == "docker:" + ids[0]
    assert end.exit_proof.exit_code == 2 and not chain.events("receipt")
    assert chain.worker.unverified_since is None


@pytest.mark.parametrize("chain", [DOCKER], indirect=True)
def test_stop_before_docker_spawn(chain):
    chain.prepare()
    intent = chain.store.record_launch_intent

    def stop_during_intent(*args, **kwargs):
        # 真实 STOP 在 claim 与登记计划之间到达。等登记完成后，先观察尚未撤回的计划。
        chain.ctrl.stop(chain.ctrl.bind(chain.snap, sending=False), chain.snap, request_digest(chain.snap))
        result = intent(*args, **kwargs)
        assert result[0].launch_pending
        chain.refresh()
        assert chain.held == chain.claims and chain.worker.control_status == "stopping"
        assert chain.worker.exit_status == "PENDING" and chain.worker.unverified_since is None
        return result

    with patch.object(chain.store, "record_launch_intent", side_effect=stop_during_intent):
        chain.start()
    rec = chain.record()
    assert rec.status == native.RunStatus.STOPPED and rec.activation_stage == "spawned"
    assert not rec.execution_ref and not rec.launch_pending and rec.owner_lease_expires_at is None
    assert not _docker("ps", "-aq", "--filter", f"label=strider.run_id={chain.cid}")
    chain.refresh()
    assert chain.worker.exit_status == "NOT_STARTED" and not chain.events("exit")
    assert not chain.held and chain.verdict == "NOT_APPLICABLE"


@pytest.mark.parametrize("chain", [DOCKER], indirect=True)
@pytest.mark.parametrize("history", ["empty", "same", "different"])
def test_stop_then_late_exit_code(chain, history):
    chain.prepare("stop")
    chain.launch("stop")
    _wait(lambda: chain.sup.reap_finished() or chain.record().status.is_terminal)
    end = chain.record()
    assert end.status == native.RunStatus.STOPPED and end.exit_proof.matches(end)
    assert end.terminal_receipt["owner_epoch"] == end.owner_epoch
    assert end.terminal_receipt["status"] == "stopped"
    # 单独重放历史缺回执的记录，确保没有新回执提前替代迟到证明的冲突检查。
    end = replace(end, terminal_receipt=None)
    code = {"empty": None, "same": end.exit_code, "different": 137 if end.exit_code == 0 else 0}[history]
    chain.store.save(replace(end, exit_proof=None, exit_code=code))
    chain.refresh()
    assert chain.worker.exit_status == "UNVERIFIED" and chain.held == chain.claims
    assert not chain.events("receipt") and not chain.events("exit")
    chain.store.save(end)
    if history == "different":
        for _ in range(2):
            chain.refresh()
            assert chain.worker.evidence_status == "CONFLICT" and chain.worker.exit_status == "UNVERIFIED"
            assert chain.events("conflict") == [{"reason": "control_exit_mismatch"}]
            assert not chain.events("release") and chain.held == chain.claims
    else:
        chain.finish("stop")


@pytest.mark.skipif(not SOCKET, reason="需 C06 私有 MySQL socket")
@pytest.mark.parametrize("chain", ["local"], indirect=True)
@pytest.mark.parametrize("mode", ["none", "checkpoint", "consume_only", "deterministic_reseed"])
def test_real_spider_holds_business_until_native_queue_evidence_returns(chain, ledger, redis_factory, mode):
    from strider.queue import RedisLeaseQueue

    business = redis_factory("orders")
    chain.registry = {"s": "tests.c03_worker:redis_orders"}
    chain.prepare(database=ledger, business_redis=business, mode=mode)
    chain.launch()
    assert chain.record().terminal_receipt["run_result"]["succeeded"] == 1
    assert ledger.reader.find("SELECT id,v FROM orders") == [(1, 1)]
    assert len(ledger.native.read_commits(chain.cid, "default:main")) == 1
    expected = {k: v for k, v in chain.claims.items() if k != resources.job_slot(chain.snap["job_id"])}
    assert len(expected) == 3

    def check_hold():
        chain.refresh()
        assert chain.worker.exit_status == "VERIFIED" and chain.verdict == "UNKNOWN"
        assert chain.held == expected and chain.events("assessment")[-1]["settled"] is False
        assert [e["kind"] for e in chain.events("release")] == ["compute"]

    with business.client() as client:
        queue = RedisLeaseQueue(f"s:{chain.cid}", redis_client=client)
        baseline = client.get(queue.key_eviction_baseline)
        assert baseline == "1:output:v1"
        from strider_console.adapters.strider.evidence import settlement

        facts = settlement(ledger.route, chain.snap, admission=True)
        assert facts["exact"].counts["completed"] == 1
        facts["exact"].close()
        assert baseline and client.delete(queue.key_eviction_baseline)
        assert chain.sup.reap_finished() == 1
        check_hold()
        client.set(queue.key_eviction_baseline, baseline)
        for key in (queue.key_lease, queue.key_prior_failures, queue.key_pending_root_acks):
            client.hset(key, "unfinished", "1")
            check_hold()
            client.delete(key)
    chain.finish(complete=True)
    assert chain.events("assessment")[-1]["settled"] is True


@pytest.mark.skipif(not SOCKET, reason="需提供独占 MySQL socket")
@pytest.mark.parametrize("chain", ["local"], indirect=True)
def test_real_sparse_worker(chain, ledger, redis_factory):
    from strider_console.adapters.strider.evidence import settlement
    from strider_console.dispatcher.recovery import _validate_business_facts
    from strider.queue import RedisLeaseQueue

    business = redis_factory("sparse")
    chain.env["C03_OUTPUT"] = "sparse"
    chain.registry = {"s": "tests.c03_worker:redis_orders"}
    chain.prepare(database=ledger, business_redis=business)
    chain.launch()
    assert ledger.reader.find("SELECT id,v FROM orders") == [(1, 1)]
    assert ledger.reader.find("SELECT id,v FROM audit_log") == [(2, 1)]
    with business.client() as client:
        q = RedisLeaseQueue(f"s:{chain.cid}", redis_client=client)
        for rid, kind in [("one", "routed"), ("audit", "routed"), ("empty", "empty"), ("skip", "validation_skipped")]:
            ref = client.hget(q.key_run_results, "output:" + rid)
            proof = json.loads(client.hget(q.key_run_results, ref))["output"]
            assert json.loads(proof["plan"])[3] == kind
    with chain.engine.connect() as conn:
        basis = _validate_business_facts(conn, chain.snap, settlement(ledger.route, chain.snap, admission=True))
        assert basis["prior_key_count"] == 2
    chain.finish(complete=True)


@pytest.mark.skipif(not SOCKET or os.getenv("CONSOLE_A09_SCALE") != "1", reason="独立 Worker 容量入口")
@pytest.mark.parametrize("chain", ["local"], indirect=True)
@pytest.mark.parametrize("batch_size", [1000, 100])
def test_real_worker_large_settlement(chain, ledger, redis_factory, batch_size, record_testsuite_property):
    import resource
    from strider_console.services.commits import archived_watermarks
    from tests.test_c06_mysql import _install_epoch

    _install_epoch(ledger)
    chain.env["C03_OUTPUT"] = "scale"
    chain.env["C03_BATCH_SIZE"] = str(batch_size)
    chain.registry = {"s": "tests.c03_worker:redis_orders"}
    chain.prepare(database=ledger, business_redis=redis_factory("large"))
    before = os.times()
    chain.start()
    proc = chain.sup._executions[chain.cid].proc
    started = time.monotonic()
    # 本场景没有后续命令。等子进程退出，长任务仍定期运行真实 Supervisor 续租和对账。
    deadline = started + 600
    while proc.poll() is None:
        remaining = deadline - time.monotonic()
        assert remaining > 0
        try:
            proc.wait(timeout=min(1.0, remaining))
        except subprocess.TimeoutExpired:
            chain.sup.process_once(timeout=0)
    exited = time.monotonic()
    assert exited <= deadline
    reaped = os.times()
    count = (500001 + batch_size - 1) // batch_size
    assert proc.returncode == 0 and chain.record().terminal_receipt["run_result"]["succeeded"] == count
    chain.sup.reap_finished()
    assert chain.record().exit_proof.matches(chain.record())
    progress = []
    for _ in range(40):
        chain.refresh()
        with chain.engine.connect() as conn:
            state = archived_watermarks(conn, chain.snap["crawl_run_id"]).sink_states["default:main"]
            if state["stage"] == "scan_commits":
                assert not state["complete"] and state["commit_count"] > 0
                progress.append(0)
            else:
                assert state["receipt_progress"], state
                progress.append(state["receipt_progress"]["seen"])
        if not chain.held:
            break
        assert len(chain.held) == 3 and not chain.events("assessment")[-1]["settled"]
    released = time.monotonic()
    settled = os.times()
    assert chain.verdict == "PASSED" and progress[-1] == 500001 and progress == sorted(progress)
    assert state["commit_count"] == count
    assert ledger.reader.find("SELECT COUNT(*) FROM orders")[0][0] == 500001
    assert ledger.reader.find("SELECT COUNT(*) FROM strider_sink_receipts")[0][0] == 500001
    assert sorted(row["kind"] for row in chain.events("release")) == ["business", "compute"]
    # 子进程已由 poll 回收。后半段只计控制器，数据库等独立进程由 CI_USAGE 统计。
    record_testsuite_property("WORKER_CPU", json.dumps({
        "batch_size": batch_size,
        "worker_cpu": round(reaped.children_user + reaped.children_system - before.children_user - before.children_system, 2),
        "settlement_cpu": round(settled.user + settled.system - reaped.user - reaped.system, 2),
        "worker_seconds": round(exited - started, 2),
        "settlement_seconds": round(released - exited, 2),
    }))
    print("WORKER_A09", state["commit_count"], progress, exited - started, released - exited,
          resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
          resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)


def _trigger_worker(chain, ledger, redis_factory, tmp_path, monkeypatch, mode):
    from tests.test_manual_review_closure import _make_client, _setup_env

    pub = tmp_path / "publications"
    pub.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub))
    business = redis_factory("business")
    env = _setup_env(chain.engine, pub, chain.redis, business, entry="s", ledger=ledger, mode=mode)
    client = _make_client(chain.engine, pub, monkeypatch)
    headers = {"Authorization": f"Bearer {env['op_token']}"}
    start = client.post(f"/api/v1/jobs/{env['job_id']}/runs", json={},
                        headers={**headers, "Idempotency-Key": "start"})
    assert start.status_code == 202, start.get_json()
    run_id = start.get_json()["crawl_run_id"]
    path = f"/api/v1/runs/{run_id}"
    with chain.engine.connect() as conn:
        chain.snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
    assert chain.snap["recovery_mode"] == mode
    chain.ctrl = env["ctrl"]
    chain.registry = chain.ctrl.routes[env["target_id"]]["registry"]
    chain.cid = chain.snap["control_run_id"]
    chain.env.update(C03_DB=ledger.name, CONSOLE_C06_MYSQL_SOCKET=SOCKET, C03_QUEUE_PORT=str(business.port))
    chain.sup = chain.supervisor()
    chain.store = chain.sup.store
    return client, path, headers, business


@pytest.mark.skipif(not SOCKET, reason="需提供独占 MySQL socket")
@pytest.mark.parametrize("chain", ["local"], indirect=True)
@pytest.mark.parametrize("mode", ["none", "checkpoint"])
def test_new_run_output_retention(chain, ledger, redis_factory, tmp_path, monkeypatch, mode):
    from strider.queue import RedisLeaseQueue

    _, _, _, business = _trigger_worker(chain, ledger, redis_factory, tmp_path, monkeypatch, mode)
    chain.env["C03_OUTPUT"] = "proof"
    dispatcher.send(chain.engine, chain.ctrl, dispatcher.claim(chain.engine))
    chain.start()
    assert chain.sup._executions[chain.cid].proc.wait(timeout=20) == 0
    assert chain.sup.reap_finished() == 1
    assert ledger.reader.find("SELECT id,v FROM orders") == [(1, 1)]
    with business.client() as redis:
        q = RedisLeaseQueue(f"s:{chain.cid}", redis_client=redis)
        assert sorted(redis.lrange("c03:freezes", 0, -1)) == ["empty", "routed", "validation_skipped"]
        assert redis.zcard(q.key_completed) == 3
        records = redis.hgetall(q.key_run_results)
        results = [json.loads(v) for k, v in records.items() if not k.startswith("output:")]
        assert len(results) == 3 and all(r["state"] == "succeeded" and r["lease_token"] for r in results)
        assert len(records) == (3 if mode == "none" else 6)
        assert all(("output" in r) == (mode != "none") for r in results)
        assert redis.get(q.key_eviction_baseline) == ("1" if mode == "none" else "1:output:v1")
    chain.refresh()
    assert chain.verdict == "PASSED" and not chain.held


@pytest.mark.skipif(not SOCKET, reason="需提供独占 MySQL socket")
@pytest.mark.parametrize("chain", ["local"], indirect=True)
@pytest.mark.parametrize("mode,manual", [
    ("none", False), ("checkpoint", False), ("consume_only", False),
    ("deterministic_reseed", False), ("checkpoint", True),
])
def test_trigger_through_real_worker_review(chain, ledger, redis_factory, tmp_path, monkeypatch, mode, manual):
    from datetime import timedelta
    from strider.queue import RedisLeaseQueue
    from strider_console.dispatcher.manual_review import process_manual_review

    client, path, headers, business = _trigger_worker(chain, ledger, redis_factory, tmp_path, monkeypatch, mode)
    dispatcher.send(chain.engine, chain.ctrl, dispatcher.claim(chain.engine))
    chain.start()
    proc = chain.sup._executions[chain.cid].proc
    assert proc.wait(timeout=20) == 0 and chain.sup.reap_finished() == 1
    assert chain.record().exit_proof.matches(chain.record())
    with business.client() as redis:
        q = RedisLeaseQueue(f"s:{chain.cid}", redis_client=redis)
        baseline = redis.get(q.key_eviction_baseline)
        assert baseline and redis.delete(q.key_eviction_baseline)
        chain.refresh()
        assert chain.worker.exit_status == "VERIFIED" and len(chain.held) == 3
        assert chain.verdict == "UNKNOWN" and chain.events("assessment")[-1]["settled"] is False
        with chain.engine.begin() as conn:
            conn.execute(run_event.update().where(run_event.c.execution_id == chain.worker.id,
                                                  run_event.c.source == "control").values(
                occurred_at=datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=120)))

        def review(key):
            res = client.post(path + "/manual-review", json={
                "execution_id": chain.worker.id, "mode": "reverify", "reason": "原始记录复核",
            }, headers={**headers, "Idempotency-Key": key})
            assert res.status_code == 202, res.get_json()
            assert process_manual_review(chain.engine, chain.ctrl)
            return client.get(path + "/operations/" + res.get_json()["id"], headers=headers).get_json()

        assert review("lost")["state"] == "REJECTED"
        redis.set(q.key_eviction_baseline, baseline)
        if mode == "checkpoint":
            from tests.test_c06_mysql import _change

            token, = ledger.reader.find("SELECT fencing_token FROM strider_sink_receipts")[0]
            _change(ledger, "UPDATE strider_sink_receipts SET fencing_token=99")
            assert review("wrong-token")["state"] == "REJECTED"
            assert [e["kind"] for e in chain.events("release")] == ["compute"]
            if manual:
                ticket = client.get(path + "/manual-review", headers=headers).get_json()
                res = client.post(path + "/manual-review", json={
                    "execution_id": chain.worker.id, "mode": "release_verified_exit",
                    "reason": "核对业务表后受控释放，原错代收据保留", "evidence_ref": "INC-C03-001",
                    "expected_owner_epoch": ticket["owner_epoch"],
                    "expected_generations": ticket["expected_generations"],
                }, headers={**headers, "Idempotency-Key": "release"})
                assert res.status_code == 202
                assert process_manual_review(chain.engine, chain.ctrl)
                detail = client.get(path, headers=headers).get_json()
                assert detail["manual_closed"] and not detail["settled"] and not detail["held"]
                assert detail["acceptance_status"] != "PASSED"
                assert [e["evidence_ref"] for e in chain.events("manual_close")] == ["INC-C03-001"]
                return
            _change(ledger, "UPDATE strider_sink_receipts SET fencing_token=%s", token)
        assert review("restored")["state"] == "ACCEPTED"
    detail = client.get(path, headers=headers).get_json()
    assert detail["acceptance_status"] == "PASSED" and detail["settled"] and not detail["held"]
    assert sorted(e["kind"] for e in chain.events("release")) == ["business", "compute"]


def _check_send_lifetime(chain, ledger, business, origin, drift, patches):
    """用独立事务检查同一组账本在取证、发布及首次平台复锁前的锁状态。"""
    import pymysql
    import sqlite3

    indexes = []
    connect = sqlite3.connect
    observe = chain.ctrl.observe
    inspect = dispatcher._inspect_settlement_with_watermarks
    db = patches.enter_context(pymysql.connect(unix_socket=SOCKET, user="root", database=ledger.name))
    redis = patches.enter_context(business.client())
    clients = {c["id"] for c in redis.client_list()}
    phases = []

    def index(path, *args, **kwargs):
        conn = connect(path, *args, **kwargs)
        if path == "":
            indexes.append(conn)
        return conn

    def rows(table):
        with db.cursor() as cur:
            cur.execute(f"SELECT * FROM {table} FORCE INDEX (PRIMARY) WHERE run_id=%s FOR UPDATE NOWAIT", (origin,))
            return cur.fetchall()

    tables = ("strider_sink_receipts", "strider_sink_commits")

    def assert_locked():
        for table in tables:
            with pytest.raises(pymysql.MySQLError) as blocked:
                rows(table)
            assert blocked.value.args[0] == 3572
            db.rollback()

    def publishing(*args, **kwargs):
        assert_locked()
        result = observe(*args, **kwargs)
        if drift == "lost_reply":
            raise dispatcher.Unconfirmed("creation_unconfirmed")
        return result

    def assert_released():
        for table in tables:
            assert rows(table)
        db.rollback()
        assert {c["id"] for c in redis.client_list()} <= clients
        assert indexes
        for conn in indexes:
            with pytest.raises(sqlite3.ProgrammingError):
                conn.execute("SELECT 1")

    def released(*args, **kwargs):
        assert_released()
        phases.append(kwargs["phase"])
        return inspect(*args, **kwargs)

    patches.enter_context(patch.object(sqlite3, "connect", index))
    if drift == "before_send":
        from strider_console.adapters.strider.admission import AdmissionProof

        read = AdmissionProof.read
        lock = dispatcher.engine_db_lock

        def relock(engine):
            assert_released()
            phases.append("relock")
            return lock(engine)

        def reading(*args, **kwargs):
            assert_locked()
            patches.enter_context(patch.object(dispatcher, "engine_db_lock", relock))
            return read(*args, **kwargs)

        patches.enter_context(patch.object(AdmissionProof, "read", reading))
        return phases

    patches.enter_context(patch.object(chain.ctrl, "observe", publishing))
    patches.enter_context(patch.object(dispatcher, "_inspect_settlement_with_watermarks", released))
    return phases


@pytest.mark.skipif(not SOCKET, reason="需提供独占 MySQL socket")
@pytest.mark.parametrize("chain", ["local"], indirect=True)
@pytest.mark.parametrize("mode,drift", [
    ("none", None),
    ("checkpoint", "lost_reply"),
    ("checkpoint", None), ("consume_only", None), ("deterministic_reseed", None),
    ("checkpoint", "token"), ("checkpoint", "seal"),
    ("checkpoint", "missing_empty"), ("checkpoint", "missing_skip"),
    ("checkpoint", "ttl_empty"), ("checkpoint", "ttl_skip"),
    ("checkpoint", "before_send"), ("checkpoint", "intact_child"), ("checkpoint", "intact_skip"),
    ("checkpoint", "incomplete_index"), ("checkpoint", "late_index"), ("checkpoint", "old_governance"),
    ("checkpoint", "late_child"), ("checkpoint", "late_both"), ("checkpoint", "reclaimed_child"), ("checkpoint", "before_control"),
    ("checkpoint", "attempt"), ("checkpoint", "late_ttl"), ("checkpoint", "after_control_read"),
    ("checkpoint", "evicted"), ("checkpoint", "no_baseline"), ("checkpoint", "late_attempt"),
])
def test_recover_after_real_ack(chain, ledger, redis_factory, tmp_path, monkeypatch, mode, drift):
    from strider.queue import RedisLeaseQueue
    from strider_console.dispatcher.recovery import process_recovery
    from strider_console.services.snapshots import effective

    if drift == "evicted":
        from tests import test_manual_review_closure as setup

        original = setup.observed_governance

        def limited(entry):
            settings = original(entry)
            settings[entry]["max_completed_tombstones"] = 1
            return settings

        monkeypatch.setattr(setup, "observed_governance", limited)
        chain.env["C03_EVICT"] = "1"
    client, path, headers, business = _trigger_worker(chain, ledger, redis_factory, tmp_path, monkeypatch, mode)
    chain.env["C03_OUTPUT"] = "interrupt"
    if drift and drift not in ("token", "seal", "old_governance"):
        chain.env["C03_CHILD"] = "skip" if drift in ("missing_skip", "intact_skip", "ttl_skip") else "empty"
    if drift in ("ttl_empty", "ttl_skip"):
        chain.env["C03_EXPIRE_CHILD"] = "1"
    origin = chain.cid
    dispatcher.send(chain.engine, chain.ctrl, dispatcher.claim(chain.engine))
    chain.start()
    assert chain.sup._executions[origin].proc.wait(timeout=20) == 1
    assert chain.sup.reap_finished() == 1
    if mode == "none":
        with business.client() as redis:
            queue = RedisLeaseQueue(f"s:{origin}", redis_client=redis)
            assert redis.zscore(queue.key_completed, "one") is not None
    else:
        assert chain.record().seed_complete
    assert len(ledger.native.read_commits(origin, "default:main")) == 1
    chain.refresh()
    assert chain.worker.exit_status == "VERIFIED" and chain.worker.control_status == "failed"

    def business_claims():
        with chain.engine.connect() as conn:
            rows = conn.execute(sa.select(resource_claim.c.resource_key, resource_claim.c.generation).where(
                resource_claim.c.crawl_run_id == chain.snap["crawl_run_id"],
                resource_claim.c.resource_key.in_(chain.held))).all()
        return dict(rows)

    def remove_child(*, expired=False):
        with business.client() as redis:
            q = RedisLeaseQueue(f"s:{origin}", redis_client=redis)
            child = chain.env["C03_CHILD"]
            assert redis.hget(q.key_run_results, "output:" + child)
            if expired:
                assert redis.zscore(q.key_completed, child) is None
                assert redis.zscore(q.key_completed, "later") and redis.zcard(q.key_completed) == 2
            else:
                assert redis.zrem(q.key_completed, child) == 1 and redis.zcard(q.key_completed) == 1
            assert redis.zscore(q.key_completed, "one") and not int(redis.get(q.key_tombstone_evictions) or 0)

    if drift in ("missing_empty", "missing_skip", "ttl_empty", "ttl_skip"):
        remove_child(expired=drift.startswith("ttl"))
    def change_output(kind):
        with business.client() as redis:
            q = RedisLeaseQueue(f"s:{origin}", redis_client=redis)
            ref = redis.hget(q.key_run_results, "output:empty")
            data = json.loads(redis.hget(q.key_run_results, ref))
            if kind == "attempt":
                data["lease_token"] = uuid4().hex
            elif kind == "late_ttl":
                seconds, micros = redis.time()
                ttl = chain.snap["deployment"]["queue_governance"]["completed_tombstone_ttl_seconds"]
                score = seconds + micros / 1e6 - ttl + 2
                redis.zadd(q.key_completed, {"empty": score})
                data["output"]["score"] = str(score)
            else:
                assert redis.hdel(q.key_run_results, ref)
                return
            redis.hset(q.key_run_results, ref, json.dumps(data))

    if drift in ("incomplete_index", "late_ttl"):
        change_output(drift)
    if drift in ("evicted", "no_baseline"):
        with business.client() as redis:
            q = RedisLeaseQueue(f"s:{origin}", redis_client=redis)
            if drift == "evicted":
                assert int(redis.get(q.key_tombstone_evictions)) == 1
                assert redis.zcard(q.key_completed) == 1
            else:
                assert redis.delete(q.key_eviction_baseline)
    if drift == "old_governance":
        del chain.snap["deployment"]["queue_governance"]
        with chain.engine.begin() as conn:
            conn.execute(crawl_run.update().where(crawl_run.c.id == chain.snap["crawl_run_id"]).values(snapshot=chain.snap))
            conn.execute(dispatch_outbox.update().where(dispatch_outbox.c.execution_id == chain.worker.id).values(
                request_digest=request_digest(chain.snap)))
    op = client.post(path + "/recover", json={"execution_id": chain.worker.id},
                     headers={**headers, "Idempotency-Key": "recover"})
    assert op.status_code == 202, op.get_json()
    process_recovery(chain.engine, chain.ctrl)
    result = client.get(path + "/operations/" + op.get_json()["id"], headers=headers).get_json()
    if mode == "none":
        assert (result["state"], result["reason"]) == ("REJECTED", "unsupported_recovery"), result
        with chain.engine.connect() as conn:
            assert conn.scalars(sa.select(execution.c.id).where(
                execution.c.crawl_run_id == chain.worker.crawl_run_id)).all() == [chain.worker.id]
            assert conn.scalars(sa.select(dispatch_outbox.c.phase).where(
                dispatch_outbox.c.execution_id == chain.worker.id, dispatch_outbox.c.action == "START"
            )).all() == ["CONFIRMED"]
        assert [r.run_id for r in chain.store.list_runs()] == [origin]
        assert not chain.sup.command_queue.stats().pending
        return
    if drift in ("old_governance", "incomplete_index", "evicted", "no_baseline"):
        expected = ("unsupported_settlement", "missing_queue_governance") if drift == "old_governance" else (
            "target_unverified", "incomplete_index" if drift == "incomplete_index" else "evicted_or_missing_baseline")
        assert result["state"] == "REJECTED" and (result["reason"], result["result"]["evidence_reason"]) == expected, result
        assert dispatcher.claim(chain.engine) is None and business_claims() == chain.held
        return
    if drift in ("missing_empty", "missing_skip", "ttl_empty", "ttl_skip"):
        assert result["state"] == "REJECTED" and result["reason"] == "target_unverified", result
        assert result["result"]["evidence_reason"] == "output_mismatch"
        assert len(chain.held) == 3 and business_claims() == chain.held
        assert dispatcher.claim(chain.engine) is None
        return
    assert result["state"] == "ACCEPTED", result.get("reason")
    with chain.engine.connect() as conn:
        next_worker = conn.execute(sa.select(execution).where(
            execution.c.crawl_run_id == chain.snap["crawl_run_id"], execution.c.attempt == 2)).one()
    chain.cid = next_worker.control_run_id
    chain.snap = effective(chain.snap, next_worker.id, chain.cid, next_worker.recovery)
    assert chain.cid != origin and chain.snap["runtime_run_id"] == origin
    from tests.test_c06_mysql import _change

    ticket = dispatcher.claim(chain.engine)
    inherited = business_claims()
    if drift in ("lost_reply", "late_child"):
        from strider_console.adapters.strider import admission
        close = admission._SnapshotDB.close

        def close_then_fail(reader):
            close(reader)
            raise OSError("cleanup after send decision")

        monkeypatch.setattr(admission._SnapshotDB, "close", close_then_fail)

    late = drift in ("late_child", "late_both", "reclaimed_child", "before_control", "late_ttl", "after_control_read", "late_attempt")
    if drift == "before_send":
        assert len(inherited) == 3 and inherited == {k: g + 1 for k, g in chain.held.items()}
        remove_child()
        with ExitStack() as patches:
            phases = _check_send_lifetime(chain, ledger, business, origin, drift, patches)
            dispatcher.send(chain.engine, chain.ctrl, ticket)
            assert phases == ["relock"]
    elif mode == "checkpoint" and drift in (None, "lost_reply", "after_control_read"):
        with ExitStack() as patches:
            phases = _check_send_lifetime(chain, ledger, business, origin, drift, patches)
            if drift == "after_control_read":
                previous = native.RedisRunStore._prepare_recovery

                def after_read(*args):
                    result = previous(*args)
                    remove_child()
                    return result

                patches.enter_context(patch.object(native.RedisRunStore, "_prepare_recovery", after_read))
            dispatcher.send(chain.engine, chain.ctrl, ticket)
            assert phases == [{None: "CONFIRMED", "lost_reply": "UNKNOWN", "after_control_read": "REJECTED"}[drift]]
        if drift == "lost_reply":
            assert chain.record() and chain.sup.command_queue.stats().pending == 1
            dispatcher._observe_ticket(chain.engine, chain.ctrl, (ticket.intent_id, ticket.epoch))
            assert chain.sup.command_queue.stats().pending == 1
            drift = None
    elif late:
        prepare = dispatcher._prepare_start_permit
        observe = chain.ctrl.observe

        def after_prepare(*args):
            assert prepare(*args)
            if drift == "late_ttl":
                time.sleep(2.01)
            elif drift == "late_attempt":
                change_output("attempt")
            elif drift not in ("before_control", "after_control_read"):
                remove_child()
            return True

        def before_control(*args, **kwargs):
            remove_child()
            return observe(*args, **kwargs)

        if drift == "reclaimed_child":
            def interrupted(*args):
                assert prepare(*args)
                raise InterruptedError

            with patch.object(dispatcher, "_prepare_start_permit", interrupted), pytest.raises(InterruptedError):
                dispatcher.send(chain.engine, chain.ctrl, ticket)
        with patch.object(dispatcher, "_prepare_start_permit", after_prepare):
            if drift == "reclaimed_child":
                dispatcher._observe_ticket(chain.engine, chain.ctrl, (ticket.intent_id, ticket.epoch))
            elif drift == "late_both":
                from strider_console.services import nodes
                from strider_console.models import deployment, execution_node

                with chain.engine.begin() as conn:
                    dep = conn.execute(sa.select(deployment).where(
                        deployment.c.id == chain.snap["deployment"]["id"])).one()
                    conn.execute(execution_node.insert().values(
                        project_id=dep.project_id, environment=dep.environment, pool=dep.pool,
                        node_id="peer", capacity=2, accepting=True, labels=[]))
                healthy = {"capacity": 2}
                owns = resources.owns_claims

                def node_after_prepare(engine, row):
                    # 本地 Worker 完成真实取证，给最终许可复核提供节点布局。
                    assert prepare(engine, row)
                    row.snapshot["deployment"]["node"] = {"id": "peer", "capacity": 2}
                    return True

                def invalidate_together(*args):
                    nonlocal healthy
                    assert owns(*args)
                    if args[2]["deployment"].get("node"):
                        healthy = None
                        remove_child()
                    return True

                with patch.object(dispatcher, "_prepare_start_permit", node_after_prepare), patch.object(
                    nodes, "_report", side_effect=lambda *_: healthy
                ), patch.object(resources, "owns_claims", invalidate_together):
                    dispatcher.send(chain.engine, chain.ctrl, ticket)
                assert healthy is None
            elif drift == "before_control":
                with patch.object(chain.ctrl, "observe", before_control):
                    dispatcher.send(chain.engine, chain.ctrl, ticket)
            else:
                assert dispatcher.send(chain.engine, chain.ctrl, ticket) == dispatcher.OUTCOME_NOOP
    elif drift == "seal":
        prepare = dispatcher._prepare_start_permit

        def interrupt(*args):
            assert prepare(*args)
            raise InterruptedError

        with patch.object(dispatcher, "_prepare_start_permit", side_effect=interrupt), pytest.raises(InterruptedError):
            dispatcher.send(chain.engine, chain.ctrl, ticket)
        _change(ledger, "UPDATE strider_sink_commits SET commit_id=REPEAT('f',32)")
        dispatcher._observe_ticket(chain.engine, chain.ctrl, (ticket.intent_id, ticket.epoch))
    else:
        if drift in ("attempt", "late_index"):
            change_output(drift)
        elif drift == "token":
            _change(ledger, "UPDATE strider_sink_receipts SET fencing_token=99")
        dispatcher.send(chain.engine, chain.ctrl, ticket)
    if drift and drift not in ("intact_child", "intact_skip"):
        with chain.engine.connect() as conn:
            start = conn.execute(sa.select(dispatch_outbox).where(
                dispatch_outbox.c.execution_id == next_worker.id, dispatch_outbox.c.action == "START")).one()
        assert start.phase == "REJECTED", start.phase
        assert start.confirmation["reason"] == "target_unverified", start.confirmation["reason"]
        if start.confirmation.get("evidence_reason"):
            detail = client.get(path, headers=headers).get_json()
            assert detail["exit_status"] == "NOT_STARTED"
            event, = [e for e in detail["events"] if e.get("action") == "2:not_started"]
            assert event["reason"] == "target_unverified"
            assert event["evidence_reason"] == start.confirmation["evidence_reason"]
        if late or drift in ("late_index", "attempt"):
            if late:
                assert start.confirmation["evidence_reason"] == (
                    "expired_tombstone" if drift == "late_ttl" else "queue_changed")
            if drift == "late_index":
                assert start.confirmation["evidence_reason"] == "incomplete_index"
            assert business_claims() == inherited
        if drift == "before_send":
            assert start.confirmation["evidence_reason"] == "output_mismatch"
            assert business_claims() == inherited
        assert chain.record() is None and not chain.sup.command_queue.stats().pending
        from strider_console.services.run_directives import run_directive_redis_key
        from strider_console.profiles import profile_redis_key
        with chain.redis.client() as redis:
            ns = chain.snap["deployment"]["namespace"]
            assert not redis.exists(run_directive_redis_key(ns, chain.cid), profile_redis_key(ns, chain.cid))
        return
    chain.start()
    assert chain.sup._executions[chain.cid].proc.wait(timeout=20) == 0
    assert chain.sup.reap_finished() == 1
    with business.client() as redis:
        q = RedisLeaseQueue(f"s:{origin}", redis_client=redis)
        baseline = redis.get(q.key_eviction_baseline)
        assert baseline and redis.delete(q.key_eviction_baseline)
        chain.refresh()
        assert chain.worker.exit_status == "VERIFIED" and len(chain.held) == 3
        assert not chain.events("assessment")[-1]["settled"]
        redis.set(q.key_eviction_baseline, baseline)
        held = chain.held
        for key in (q.key_lease, q.key_prior_failures, q.key_pending_root_acks):
            redis.hset(key, "unfinished", "1")
            chain.refresh()
            assert chain.held == held and not chain.events("assessment")[-1]["settled"]
            redis.delete(key)
    chain.finish(complete=True)
    assert len(ledger.native.read_commits(origin, "default:main")) == 1


@pytest.mark.skipif(not SOCKET, reason="需提供独占 MySQL socket")
@pytest.mark.parametrize("chain", ["local"], indirect=True)
@pytest.mark.parametrize("mode", ["checkpoint", "none"])
def test_rerun_uses_new_business_queue(chain, ledger, redis_factory, tmp_path, monkeypatch, mode):
    from strider.queue import RedisLeaseQueue
    from strider_console.dispatcher.recovery import process_recovery

    client, path, headers, business = _trigger_worker(chain, ledger, redis_factory, tmp_path, monkeypatch, mode)
    parent = chain.snap
    dispatcher.send(chain.engine, chain.ctrl, dispatcher.claim(chain.engine))
    chain.start()
    assert chain.sup._executions[chain.cid].proc.wait(timeout=20) == 0
    assert chain.sup.reap_finished() == 1
    chain.refresh()
    assert chain.worker.exit_status == "VERIFIED" and chain.verdict == "PASSED" and not chain.held
    chain.env["C03_OUTPUT"] = "next_order"
    op = client.post(path + "/rerun", json={"execution_id": parent["execution_id"]},
                     headers={**headers, "Idempotency-Key": "rerun"})
    assert op.status_code == 202, op.get_json()
    process_recovery(chain.engine, chain.ctrl)
    result = client.get(path + "/operations/" + op.get_json()["id"], headers=headers).get_json()
    assert result["state"] == "ACCEPTED", result.get("reason")
    with chain.engine.connect() as conn:
        chain.snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(
            crawl_run.c.id == result["result"]["crawl_run_id"]))
    assert chain.snap["parent_run_id"] == parent["crawl_run_id"]
    chain.cid = chain.snap["control_run_id"]
    assert chain.cid == chain.snap["runtime_run_id"] and chain.cid != parent["runtime_run_id"]
    dispatcher.send(chain.engine, chain.ctrl, dispatcher.claim(chain.engine))
    chain.start()
    assert chain.sup._executions[chain.cid].proc.wait(timeout=20) == 0
    assert chain.sup.reap_finished() == 1 and chain.record().exit_proof.matches(chain.record())
    with business.client() as redis:
        old = RedisLeaseQueue("s:" + parent["runtime_run_id"], redis_client=redis)
        new = RedisLeaseQueue("s:" + chain.cid, redis_client=redis)
        assert redis.exists(old.key_eviction_baseline) and redis.zcard(old.key_completed) == 1
        assert redis.exists(new.key_eviction_baseline) and redis.zcard(new.key_completed) == 1
        assert redis.get(old.key_eviction_baseline) == redis.get(new.key_eviction_baseline) == (
            "1" if mode == "none" else "1:output:v1")
    chain.refresh()
    assert chain.worker.exit_status == "VERIFIED" and chain.verdict == "PASSED" and not chain.held
    assert chain.events("assessment")[-1]["settled"]
    assert sorted(e["kind"] for e in chain.events("release")) == ["business", "compute"]

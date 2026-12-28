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

    def prepare(self, outcome="normal", *, database=None):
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
            dep["sink_targets"] = {"default:main": "orders"}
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

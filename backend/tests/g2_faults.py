"""a4 故障联验。仅限 C04 独占 Docker 环境，独立于镜像加载，不改应用或框架实现。"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import timedelta
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading

import pymysql
from redis import Redis, Connection
from redis.exceptions import ConnectionError as RedisDisconnect
import sqlalchemy as sa

import g1_acceptance as g1
import g2_acceptance as g2
from strider import control
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import SinkExecutionContext
from strider.queue import RedisLeaseQueue
from strider_console.adapters.strider.dispatch import Control
from strider_console.adapters.strider.redis_identity import read_redis_identity
from strider_console.dispatcher import claim, send
from strider_console.dispatcher import auto_recovery as auto
from strider_console.dispatcher.recovery import process_recovery
from strider_console.models import (
    alert_notification, audit_log, auto_recovery_attempt, crawl_run, dispatch_outbox, execution, resource_claim,
    run_event, run_operation,
)

GROUP = {'rerun_stop', 'threshold', 'fresh', 'wire', 'rerun', 'group_backup'}
CASES = GROUP | {'revoked', 'manual_stop', 'live', 'restart', 'backup', 'auto', 'limit', 'race', 'stop', 'window'}


def fact(name, **values):
    print("FACT", json.dumps(dict(check=name, **values), sort_keys=True), flush=True)


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True, timeout=25).strip()


class FaultControl(Control):
    """仅在专用连接实际收到原子创建的数组响应后、调用方读取前切断。"""

    def bind(self, snapshot, *, sending):
        service = super().bind(snapshot, sending=sending)
        if sending:
            class DropReply(Connection):
                def send_command(self, *args, **kwargs):
                    self.armed = any(isinstance(v, str) and v.endswith(':runs:once') for v in args)
                    return super().send_command(*args, **kwargs)

                def read_response(self, *args, **kwargs):
                    if getattr(self, 'armed', False) and self._sock.recv(1, socket.MSG_PEEK) == b'*':
                        fact('cut', mode=sys.argv[2], control_id=snapshot['control_run_id'])
                        if sys.argv[2] == 'crash':
                            os._exit(73)
                        self.disconnect()
                        raise RedisDisconnect('验收中断创建响应')
                    return super().read_response(*args, **kwargs)

            service.store.redis_client.connection_pool.connection_class = DropReply
        return service


def interrupt():
    engine = g1.platform_engine()
    ctrl = FaultControl(json.loads(os.environ['CONSOLE_CONTROL_ROUTES']))
    ticket = claim(engine, route=tuple(sys.argv[3:5]))
    assert ticket
    send(engine, ctrl, ticket)
    engine.dispose()


class Check:
    def __init__(self, stack, case):
        self.case = case
        self.group = case in GROUP
        bindings = g1.setup_stores(case)
        app = g1.create_app()
        self.engine = g1.platform_engine()
        stack.callback(self.engine.dispose)
        stack.callback(app.extensions['console_engine'].dispose)
        api = self.api = g1.Api(stack.enter_context(g1.http(app, threaded=True)))
        api.login(self.engine)
        self.leases = []
        self.block_orders = False
        self.fetching, self.release_orders = threading.Event(), threading.Event()

        def orders(environ, start_response):
            if self.block_orders:
                self.fetching.set()
                assert self.release_orders.wait(20)
            if (self.group or case == 'revoked') and environ['PATH_INFO'] == '/orders/1':
                lease = json.loads(self.client.hget(self.queue.key_lease, '1'))
                self.leases.append((lease['attempt'], lease['fencing_token']))
                if case == 'revoked':
                    if lease['attempt'] == 1:
                        # 请求仍在下载。用真实队列撤销这个租约，再让原执行者收到可正常解析的响应。
                        assert self.queue.nack('1', lease['lease_token'], delay_seconds=0.5) == 1
                        assert not self.queue.verify_lease('1', lease['lease_token'])
                        assert not self.queue.ack('1', lease['lease_token'])
                    else:
                        self.fetching.set()
                        assert self.release_orders.wait(15)
            return g1.orders(environ, start_response)

        origin = stack.enter_context(g1.http(orders, threaded=True))
        self.policy = None
        if case in {'auto', 'race', 'limit', 'stop', 'window'}:
            self.policy = dict(enabled=True, strategy='recover_only', retry_on=['oom_killed', 'runtime_failed'],
                               max_retries=1 if case == 'limit' else 2, initial_delay_seconds=10,
                               backoff_multiplier=2.0, max_delay_seconds=30, window_seconds=3600,
                               window_max_restarts=1 if case in {'window', 'race', 'stop'} else 5)

        class Setup:
            def call(_, path, data=None, *args, **kwargs):
                if path == '/jobs' and self.case == 'threshold':
                    data = dict(data, min_inserted={g1.SINK: 3})
                if path == '/jobs' and self.policy:
                    data = dict(data, auto_recovery_policy=self.policy)
                return api.call(path, data, *args, **kwargs)

        self.job, self.agents, self.ctrl = g2.prepare(
            'retry' if self.group else 'checkpoint', stack, Setup(), bindings, origin,
        )
        self.client = stack.enter_context(Redis(host='g1biz', decode_responses=True))
        conn = stack.enter_context(pymysql.connect(host='g1db', user='root', password=os.environ['G1_PASSWORD'],
                                                  database=os.environ['G1_BUSINESS'], autocommit=True))
        self.sql = stack.enter_context(conn.cursor())
        path = f'/jobs/{self.job}/runs'
        params = {'parameters': {'scenario': 0 if self.group else 1}}
        headers = {'Idempotency-Key': 'fault-'+case}
        receipt = api.call(path, params, 202, **headers)
        assert api.call(path, params, 202, **headers) == receipt and receipt['decision'] == 'ACCEPTED'
        self.rid = receipt['crawl_run_id']
        self.snap = self.rows(crawl_run)[0].snapshot
        assert self.snap['crawl_run_id'] == self.rid
        if self.policy:
            assert self.snap['auto_recovery_policy'] == dict(self.policy, policy_revision=1)
        self.run = self.snap['runtime_run_id']
        self.queue = RedisLeaseQueue('orders:' + self.run, redis_client=self.client)
        self.agent = self.agents['node-a']
        self.store = self.agent.supervisor.store
        self.cid = self.snap['control_run_id']
        fact('accepted', case=case, rid=self.rid, runtime=self.run, mode=self.snap['recovery_mode'])

    def rows(self, table, *conditions):
        with self.engine.connect() as conn:
            return conn.execute(sa.select(table).where(*conditions)).all()

    def detail(self):
        return self.api.call('/runs/'+self.rid)

    def dispatch_cut(self):
        states = {}
        for member, mode in zip(self.snap['members'], ('crash', 'drop'), strict=True):
            agent = self.agents[member['node']['id']]
            cid = member['control_run_id']
            ns = agent.context.node_namespace
            result = subprocess.run([sys.executable, '-u', __file__, 'interrupt', mode,
                                     self.snap['deployment']['control_ref'], ns], timeout=25)
            assert result.returncode == (73 if mode == 'crash' else 0)
            ticket, = self.rows(dispatch_outbox, dispatch_outbox.c.execution_id == member['execution_id'])
            assert ticket.phase == ('SENDING' if mode == 'crash' else 'UNKNOWN'), ticket.phase
            if mode == 'drop':
                assert ticket.confirmation['reason'] == 'creation_unconfirmed', ticket.confirmation
            store = agent.supervisor.store
            record = store.get(cid)
            assert record.owner_epoch == 0 and record.request_digest == ticket.request_digest
            queue = control.RedisCommandQueue(store.redis_client, ns)
            keys = store.redis_client.hkeys(queue._payload_key)
            assert len(keys) == 1
            states[cid] = (ticket.claim_epoch, record, keys)
            assert len(self.rows(resource_claim, resource_claim.c.crawl_run_id == self.rid)) == 6
            fact('outbox', mode=mode, phase=ticket.phase, cid=cid, claims=6, commands=1)
        g1.dispatch()
        g1.dispatch()
        for member in self.snap['members']:
            cid = member['control_run_id']
            agent = self.agents[member['node']['id']]
            epoch, record, keys = states[cid]
            ticket, = self.rows(dispatch_outbox, dispatch_outbox.c.execution_id == member['execution_id'])
            assert ticket.phase == 'CONFIRMED' and ticket.confirmation['source'] == 'lookup'
            assert ticket.claim_epoch == epoch and agent.supervisor.store.get(cid) == record
            redis = agent.supervisor.store.redis_client
            assert redis.hkeys(control.RedisCommandQueue(redis, agent.context.node_namespace)._payload_key) == keys
        fact('reconciled', ids=sorted(states), commands=2, claims=len(self.rows(resource_claim, resource_claim.c.crawl_run_id == self.rid)))

    def settle(self):
        for _ in range(3):
            g1.dispatch()
            detail = self.detail()
            if detail['acceptance_status'] == 'PASSED':
                break
            assert detail['held'] and 'evidence_scan_incomplete' in detail['delivery_summaries'][0]['coverage']['gaps']
        for _ in range(2):
            assert detail['acceptance_status'] == 'PASSED' and detail['settled'] and not detail['held']
            assert detail['exit_status'] == 'VERIFIED' and detail['evidence_status'] == 'CONFIRMED'
            assert not self.rows(resource_claim, resource_claim.c.crawl_run_id == self.rid)
            summary, = detail['delivery_summaries']
            assert summary['coverage'] == dict(complete=True, covered=2, receipts=2, ratio=1., gaps=[])
            actual = g1.business_rows(self.sql, self.client, self.queue, self.run, 'success')
            page = self.api.call(f'/runs/{self.rid}/commits')
            assert {c['commit_id']:c['request_id'] for c in page['items']} == actual
            if self.group:
                assert detail['inventory']['queue']['cooperative_acks'] == 2
            g1.dispatch()
            detail = self.detail()
        assert detail['acceptance_status'] == 'PASSED' and not detail['held']
        fact('settled', rid=self.rid, coverage=2, held=0, commits=actual)

    def stale_write(self):
        # 使用已被本次真实重试淘汰的 fence 和从未登记的收据键，排除同键去重掩盖过期写入。
        sql = self.sql
        sql.execute("SELECT fencing_token FROM strider_sink_commits WHERE run_id=%s AND request_id='1'", (self.run,))
        high, = sql.fetchone()
        (first, old), (second, current) = self.leases
        assert (first, second) == (1, 2) and 0 < old < current == high
        with g1.closing(g1.MysqlDB(ip='g1db', user_name='root', user_pass=os.environ['G1_PASSWORD'],
                                   db=os.environ['G1_BUSINESS'])) as db:
            pipe = MysqlPipeline(db=db, target_table='orders', pipeline_id='main', insert_policy='strict')
            result = pipe.commit_with_receipts('orders', [dict(id=999, amount=1)], operation='save',
                  execution_context=SinkExecutionContext(self.run, '1', old), receipt_store=g1.MysqlReceiptStore(db),
                  pipeline_name=g1.SINK, item_keys=['stale-write'])
            assert not result.ok and result.status == 'stale_fence', result.status
        g1.business_rows(sql, self.client, self.queue, self.run, self.case)
        fact('stale_dml', request='1', fence=old, current=high, result=result.status, committed=2)

    def save_rdb(self, version):
        assert version in {'original', 'latest'}
        name = os.environ['G2_BIZ']
        assert name.startswith('isolated-c04-') and name.endswith('-g1biz')
        self.client.config_set('save', '')
        self.client.set('backup:'+self.run, version)
        self.client.save()
        docker('exec', name, 'cp', '/data/dump.rdb', '/data/'+version+'.rdb')

    def reload_rdb(self, version):
        name = os.environ['G2_BIZ']
        assert name.startswith('isolated-c04-') and name.endswith('-g1biz')
        assert version in {'original', 'latest'}
        before = read_redis_identity(self.client)
        self.client.config_set('save', '')
        docker('exec', name, 'cp', '/data/'+version+'.rdb', '/data/dump.rdb')
        assert docker('restart', '-t', '8', name) == name
        self.client.connection_pool.disconnect()
        def available():
            try:
                return self.client.ping()
            except RedisDisconnect:
                return False
        g2.wait_for(available)
        assert self.client.get('backup:'+self.run) == version
        after = read_redis_identity(self.client)
        assert before.process_run_id != after.process_run_id
        assert (before.dataset_id, before.generation) == (after.dataset_id, after.generation)
        fact('reloaded', rdb=version, same_dataset=True, generation=after.generation,
             changed_process=True, completed=self.client.zcard(self.queue.key_completed))

    def post(self, kind, key=None, eid=None):
        path = f'/runs/{self.rid}/{kind}'
        body = dict(execution_id=eid or self.snap['execution_id'])
        headers = {'Idempotency-Key': key or kind+'-'+self.case}
        op = self.api.call(path, body, 202, **headers)
        assert self.api.call(path, body, 202, **headers)['id'] == op['id']
        return op['id']

    def operation(self, oid):
        status = self.api.call(f'/runs/{self.rid}/operations/{oid}')
        row, = self.rows(run_operation, run_operation.c.id == oid)
        assert row.state == status['state'] and row.session_ref is None
        assert (row.response == status.get('result') and row.reason == status.get('reason'))
        fact('operation', kind=row.kind, state=row.state, reason=row.reason, oid=oid)
        return status

    def interrupt_worker(self):
        if self.case == 'backup':
            self.save_rdb('original')
        g1.dispatch()
        rec = g2.launch(self.agent, self.cid)
        ident = rec.execution_ref[7:]
        if self.case == 'revoked':
            try:
                assert self.fetching.wait(10)
                (first, old), (retry, new) = self.leases
                assert (first, retry) == (1, 2) and new > old
                self.sql.execute('SELECT (SELECT COUNT(*) FROM orders), '
                                 '(SELECT COUNT(*) FROM strider_sink_receipts), '
                                 '(SELECT COUNT(*) FROM strider_sink_commits)')
                counts = self.sql.fetchone()
                assert counts == (0, 0, 0), counts
                assert self.client.zscore(self.queue.key_completed, '1') is None
                fact('revoked_before_commit', fence=old, retry=new, stale_ack=False, rows=counts)
            finally:
                self.release_orders.set()
        g2.wait_for(lambda: self.client.zscore(self.queue.key_completed, '1') is not None, 10)
        assert self.store.get(self.cid).seed_cursor == 1
        self.sql.execute('SELECT request_id FROM strider_sink_commits')
        assert self.sql.fetchall() == (('1',),)
        if self.case == 'revoked':
            self.sql.execute("SELECT fencing_token FROM strider_sink_commits WHERE request_id='1'")
            assert self.sql.fetchall() == ((new,),)
            fact('only_current', fence=new, commits=1)
        if self.case == 'live':
            self.live_control_restart(rec)
        if self.case in {'restart', 'backup'}:
            assert docker('pause', ident) == ident
            self.save_rdb('latest')
            self.reload_rdb('latest' if self.case == 'restart' else 'original')
            assert docker('inspect', '--format', '{{.State.Paused}}', ident) == 'true'
            assert self.store.get(self.cid).status == control.RunStatus.RUNNING
            fact('inflight', cid=self.cid, cursor=1, paused=True, mysql_commits=1)
        assert docker('kill', ident) == ident
        end = g2.finish(self.agent, self.cid, 137)
        assert end.seed_cursor == 1 and not end.seed_complete
        g1.dispatch()
        detail = self.detail()
        assert detail['exit_status'] == 'VERIFIED' and detail['control_status'] == 'failed'
        assert not detail['settled'] and len(detail['held']) == 3
        fact('interrupted', status=detail['acceptance_status'], held=len(detail['held']), risks=detail['risks'])

    def finish_recovery(self, cid):
        assert cid != self.cid
        if not self.store.get(cid):
            g1.dispatch()
        assert self.store.get(self.cid).successor_run_id == cid
        previous = self.store.get(self.cid)
        current = self.store.get(cid)
        assert current.run_context.previous_control_run_id == self.cid and current.run_context.resume_from == 1
        assert previous.seed_dataset == current.seed_dataset and previous.seed_generation == current.seed_generation
        assert current.run_context.runtime_run_id == self.run
        g2.launch(self.agent, cid)
        done = g2.finish(self.agent, cid)
        assert done.seed_complete and done.seed_cursor == 2
        assert self.client.lrange(self.run+':generated', 0, -1) == ['1', '2']
        parsed = sorted(self.client.lrange(self.run+':requests', 0, -1))
        if self.case == 'revoked':
            assert parsed == ['1', '1', '2']
            fact('after_revoke', parsed=parsed)
        else:
            assert parsed == ['1', '2']
        assert self.client.lrange(self.run+':calls', 0, -1) == [self.cid, cid]
        self.settle()
        assert self.store.get(self.cid).exit_proof == previous.exit_proof
        assert len(self.rows(execution)) == len(self.rows(dispatch_outbox)) == (3 if self.case == 'stop' else 2)
        fact('resumed', previous=self.cid, successor=cid, resume_from=1, cursor=2)

    def manual(self):
        oid = self.post('recover', 'verified-'+self.case)
        g1.dispatch()
        op = self.operation(oid)
        assert op['state'] == 'ACCEPTED'
        assert self.api.call(f'/runs/{self.rid}/recover', dict(execution_id=self.snap['execution_id']),
                             **{'Idempotency-Key':'verified-'+self.case}) == op
        self.finish_recovery(op['result']['control_run_id'])

    def backup(self):
        assert not self.client.zcard(self.queue.key_completed)
        oid = self.post('recover')
        g1.dispatch()
        result = self.operation(oid)
        assert result['state'] == 'REJECTED' and result['reason'] in (
            'queue_unverified', 'target_unverified', 'settlement_unverified', 'request_mismatch',
        ), result['reason']
        assert not self.store.get(self.cid).successor_run_id and len(self.rows(execution)) == 1
        assert len(self.rows(resource_claim, resource_claim.c.crawl_run_id == self.rid)) == 3 and not self.detail()['settled']
        assert 'queue_evidence_lost' in self.detail()['risks']
        fact('backup_blocked', held=3, reason=result['reason'], successors=0)
        self.reload_rdb('latest')
        self.manual()

    def group_backup(self, seal):
        self.save_rdb('latest')
        self.reload_rdb('original')
        assert not self.client.exists(self.queue.key_cooperative_acks)
        assert 'cooperative_acks' in g2.queue_inventory(self.queue, expected_cooperation_seal=seal).missing
        self.sql.execute('SELECT COUNT(*) FROM strider_sink_commits')
        assert self.sql.fetchone() == (2,)
        for _ in range(2):
            g1.dispatch()
            detail = self.detail()
            assert not detail['settled'] and detail['acceptance_status'] != 'PASSED'
            assert len(detail['held']) == len(self.rows(resource_claim, resource_claim.c.crawl_run_id == self.rid)) == 6
        fact('backup_blocked', state=detail['acceptance_status'], held=6, missing='cooperative_acks')
        self.reload_rdb('latest')
        assert self.client.scard(self.queue.key_cooperative_acks) == 2

    def attempts(self):
        ar = sorted(self.rows(auto_recovery_attempt), key=lambda a: a.attempt_no)
        displayed = {item['id']: item for item in self.detail()['auto_recovery_attempts']}
        assert set(displayed) == {a.id for a in ar}
        for row in ar:
            for field in ('state', 'source_execution_id', 'target_execution_id', 'target_crawl_run_id',
                          'attempt_no', 'detail', 'trigger_reason', 'root_crawl_run_id', 'policy_revision'):
                assert displayed[row.id][field] == getattr(row, field)
            assert row.root_crawl_run_id == self.rid and row.policy_revision == 1
        fact('budget', decisions=[(a.attempt_no, a.state, a.detail) for a in ar])
        return ar

    def audits(self, action):
        return self.rows(audit_log, audit_log.c.action == 'run.'+action, audit_log.c.object_id == self.rid)

    def current_hold(self):
        return {r.resource_key: r.generation
                for r in self.rows(resource_claim, resource_claim.c.crawl_run_id == self.rid)}

    def scheduled(self):
        auto.schedule_auto_recoveries(self.engine)
        row, = self.attempts()
        assert row.state == 'SCHEDULED' and row.attempt_no == 1 and row.trigger_reason == 'oom_killed'
        assert row.source_execution_id == self.snap['execution_id']
        assert row.detail == 'backoff:10s' and row.scheduled_at - row.created_at == timedelta(seconds=10)
        assert auto.execute_due_auto_recoveries(
            self.engine, self.ctrl, now=row.scheduled_at-timedelta(microseconds=1)
        ) == 0
        assert not self.audits('auto_recover')
        return row

    def check_auto(self, state):
        row, = self.attempts()
        entry, = self.audits('auto_recover')
        assert entry.role == 'system' and row.state == state
        if state == 'ACCEPTED':
            assert (entry.decision, entry.result, entry.reason) == ('ALLOW', 'accepted', 'oom_killed')
            assert entry.trigger_id == self.snap['trigger_id']
            current, = self.rows(execution, execution.c.id == row.target_execution_id)
            assert current.crawl_run_id == self.rid and not current.superseded
        else:
            assert not (row.target_execution_id or row.target_crawl_run_id)
            assert (entry.decision, entry.result, entry.reason) == ('DENY', 'cancelled', row.detail)
        fact('audit', action=entry.action, decision=entry.decision, result=entry.result,
             reason=entry.reason)
        return row

    def automatic(self):
        row = self.scheduled()
        if self.case in {'race', 'stop'}:
            return self.race(row)
        when = row.scheduled_at + timedelta(milliseconds=1)
        if self.case == 'auto':
            # 使用实际数据库时间等候退避，并由新进程推进。
            g2.wait_for(lambda: self.due(row), timeout=14)
            g1.dispatch()
        else:
            # 预算边界用生产调度入口的显式时钟，两个消费者同时争抢同一到期排程。
            barrier = threading.Barrier(2)
            def take(_):
                barrier.wait(10)
                return auto.execute_due_auto_recoveries(self.engine, self.ctrl, now=when)
            with ThreadPoolExecutor(2) as pool:
                assert sorted(pool.map(take, range(2))) == [0, 1]
        accepted = self.check_auto('ACCEPTED')
        assert auto.execute_due_auto_recoveries(self.engine, self.ctrl, now=when) == 0
        child, = self.rows(execution, execution.c.id == accepted.target_execution_id)
        if self.case == 'auto':
            self.finish_recovery(child.control_run_id)
            self.check_auto('ACCEPTED')
        else:
            self.exhaust(child)

    def due(self, row):
        with self.engine.connect() as conn:
            return conn.scalar(sa.select(sa.text('UTC_TIMESTAMP(6)'))) >= row.scheduled_at

    def kill_during_fetch(self, cid):
        # 心跳只能证明启动。阻塞本次 HTTP 响应，确保强制退出时还未写入终态回执。
        self.block_orders = True
        try:
            record = g2.launch(self.agent, cid)
            assert self.fetching.wait(8)
            ident = record.execution_ref[7:]
            assert docker('kill', ident) == ident
            g2.finish(self.agent, cid, 137)
        finally:
            self.release_orders.set()
            self.block_orders = False

    def exhaust(self, child):
        cid = child.control_run_id
        if not self.store.get(cid):
            g1.dispatch()
        self.kill_during_fetch(cid)
        g1.dispatch()
        for _ in range(2):
            auto.process_auto_recovery(self.engine, self.ctrl)
        first, last = self.attempts()
        reason = 'max_retries_exceeded' if self.case == 'limit' else 'window_budget_exceeded'
        assert first.state == 'ACCEPTED' and first.target_execution_id == last.source_execution_id == child.id
        assert last.state == 'EXHAUSTED' and last.attempt_no == 2 and last.detail == reason+':1/1'
        assert not last.target_execution_id and len(self.rows(execution)) == len(self.rows(dispatch_outbox)) == 2
        assert not self.store.get(cid).successor_run_id
        assert len(self.current_hold()) == 3
        records = self.audits('auto_recover')
        assert sorted((x.decision, x.result, x.reason) for x in records) == [
            ('ALLOW', 'accepted', 'oom_killed'), ('DENY', 'exhausted', reason)]
        alert, = self.rows(alert_notification, alert_notification.c.reason == 'auto_recovery_exhausted')
        assert alert.payload['execution_id'] == child.id and alert.payload['crawl_run_id'] == self.rid
        assert alert.payload['auto_recovery_attempt'] == 2 and alert.payload['auto_recovery_detail'] == last.detail
        fact('exhausted', reason=reason, accepted=1, denied=1, alerts=1, held=3)

    def race(self, row):
        # 在自动恢复已持久化 EXECUTING、正核对外部事实时，允许其他真实请求先完成事务。
        entered, resume = threading.Event(), threading.Event()

        class DelayedRead(Control):
            def bind(inner, snapshot, *, sending):
                service = super().bind(snapshot, sending=sending)
                entered.set()
                assert resume.wait(25)
                return service

        when = row.scheduled_at + timedelta(milliseconds=1)
        held = self.current_hold()
        with ThreadPoolExecutor(4) as pool:
            pending = pool.submit(auto.execute_due_auto_recoveries, self.engine, DelayedRead(self.ctrl.routes), now=when)
            try:
                assert entered.wait(10)
                working, = self.attempts()
                assert working.id == row.id and working.state == 'EXECUTING'
                assert auto.execute_due_auto_recoveries(self.engine, self.ctrl, now=when) == 0
                if self.case == 'race':
                    gate = threading.Barrier(3)
                    def submit(kind):
                        gate.wait(8)
                        if kind == 'stop':
                            return self.api.call(f'/runs/{self.rid}/stop', {}, 200)
                        return self.post(kind)
                    recover, rerun, terminal = list(pool.map(submit, ['recover', 'rerun', 'stop']))
                    assert terminal['exit_status'] == 'VERIFIED'
                    assert [x.result for x in self.audits('stop')] == ['already_finished']
                    assert self.current_hold() == held and len(self.rows(execution)) == 1
                else:
                    # 旧读被挂起。新调度方按过期阈值接管，抢在已领取的 START 发送前停止。
                    expires = working.updated_at + timedelta(seconds=auto.STALE_EXECUTING_SECONDS)
                    assert auto.execute_due_auto_recoveries(
                        self.engine, self.ctrl, now=expires-timedelta(microseconds=1)
                    ) == 0
                    assert auto.execute_due_auto_recoveries(self.engine, self.ctrl, now=expires) == 1
                    accepted = self.check_auto('ACCEPTED')
                    child, = self.rows(execution, execution.c.id == accepted.target_execution_id)
                    ticket = claim(self.engine)
                    assert ticket
                    start, = self.rows(dispatch_outbox, dispatch_outbox.c.execution_id == child.id)
                    assert start.phase == 'CLAIMED'
                    stopped = self.api.call(f'/runs/{self.rid}/stop', {}, 202)
                    assert stopped['exit_status'] == 'NOT_STARTED'
                    send(self.engine, self.ctrl, ticket)
                    assert self.store.get(child.control_run_id) is None
                    guard = self.current_hold()
                    assert held.keys() == guard.keys() and all(guard[k] > held[k] for k in guard)
            finally:
                resume.set()
            handled = pending.result(timeout=15)
        if self.case == 'stop':
            assert handled == 0
            g1.dispatch()
            assert self.current_hold() == guard and not self.store.get(self.cid).successor_run_id
            assert not self.store.get(child.control_run_id) and len(self.rows(execution)) == 2
            assert [r.result for r in self.audits('stop')] == ['cancelled_before_send']
            final, = self.rows(dispatch_outbox, dispatch_outbox.c.execution_id == child.id)
            assert final.phase == 'CANCELLED' and self.check_auto('ACCEPTED').id == row.id
            fact('stale_executor', expired_at=auto.STALE_EXECUTING_SECONDS, effective_starts=0,
                 stop=final.phase, held=len(guard))
            oid = self.post('recover', eid=child.id)
            process_recovery(self.engine, self.ctrl)
            op = self.operation(oid)
            assert op['state'] == 'ACCEPTED'
            self.finish_recovery(op['result']['control_run_id'])
            self.next_window(charged=True)
            return
        cancelled = self.check_auto('CANCELLED')
        assert cancelled.detail == 'superseded_by_operator'
        # 手动意图均在库中。原运行仍占有业务资源，独立重跑不能窃取。
        for _ in range(2):
            process_recovery(self.engine, self.ctrl)
        accepted, rejected = self.operation(recover), self.operation(rerun)
        assert accepted['state'] == 'ACCEPTED' and rejected['state'] == 'REJECTED'
        assert rejected['reason'] in {'stale_execution', 'resource_busy', 'no_capacity', 'node_capacity'}
        for kind, final in [('recover', 'accepted'), ('rerun', 'rejected')]:
            rows = self.audits(kind)
            assert sorted(r.result for r in rows) == sorted(['queued', 'replayed', final])
            assert sum(r.decision == 'DENY' for r in rows) == int(kind == 'rerun')
        assert len(self.rows(crawl_run)) == 1 and len(self.rows(execution)) == 2
        inherited = self.current_hold()
        assert all(inherited[k] > held[k] for k in held)
        fact('contenders', accepted='manual', stop='already_finished', auto=cancelled.detail,
             rerun=rejected['reason'], advanced=len(held))
        self.finish_recovery(accepted['result']['control_run_id'])
        self.check_auto('CANCELLED')
        self.next_window(charged=False)

    def rerun(self):
        # 已结清的组可以独立重跑。并发提交同一操作并重读，不能建出额外成员。
        source = {m['control_run_id'] for m in self.snap['members']}
        gate = threading.Barrier(2)
        def repeat(_):
            gate.wait(10)
            return self.post('rerun')
        with ThreadPoolExecutor(2) as pool:
            a, b = pool.map(repeat, range(2))
        assert a == b
        g1.dispatch()
        op = self.operation(a)
        assert op['state'] == 'ACCEPTED'
        assert self.api.call(f'/runs/{self.rid}/rerun', {'execution_id': self.snap['execution_id']},
                             **{'Idempotency-Key': 'rerun-'+self.case}) == op
        assert sorted(r.result for r in self.audits('rerun')) == ['accepted', 'queued'] + ['replayed']*4
        rid = op['result']['crawl_run_id']
        child, = self.rows(crawl_run, crawl_run.c.id == rid)
        snap = child.snapshot
        runtime = snap['runtime_run_id']
        assert snap['parent_run_id'] == self.rid and rid != self.rid and runtime != self.run
        assert len(self.rows(crawl_run)) == 2 and len(self.rows(execution)) == 4
        assert len(self.rows(dispatch_outbox)) == 4
        assert not self.current_hold()
        child_holds = {x.resource_key: x.generation for x in self.rows(resource_claim, resource_claim.c.crawl_run_id == rid)}
        assert len(child_holds) == 6
        assert len([x for x in child_holds.values() if x > 1]) >= 3
        plan = control.CooperationPlan.from_dict(snap['cooperation'])
        seeder, consumer = snap['members']
        assert list(plan.members) == [seeder['control_run_id'], consumer['control_run_id']]
        assert plan.runtime_run_id == runtime and not source.intersection(plan.members)
        assert plan.seed_count == self.snap['cooperation']['seed_count'] == 2
        fact('rerun', parent=self.rid, child=rid, members=list(plan.members), claims=6)
        g1.dispatch()
        agents = [self.agents[m['node']['id']] for m in (seeder, consumer)]
        scid, ccid = plan.members
        # 同一轮两个命名空间各有一个 START，不能靠再次派发补齐被跳过的成员。
        for member, agent in zip((seeder, consumer), agents, strict=True):
            start, = self.rows(dispatch_outbox, dispatch_outbox.c.execution_id == member['execution_id'],
                               dispatch_outbox.c.action == 'START')
            assert start.phase == 'CONFIRMED' and start.claim_epoch == 1
            queued = agent.supervisor.store.get(member['control_run_id'])
            assert queued and queued.status == control.RunStatus.QUEUED
            assert queued.request_digest == start.request_digest and queued.owner_epoch == 0
        first = g2.launch(agents[1], ccid)
        g2.wait_for(lambda: agents[1].supervisor.store.get(ccid).seed_dataset)
        second = g2.launch(agents[0], scid)
        g2.wait_for(lambda: self.client.llen(runtime+':generators'))
        assert not self.client.exists(runtime+':generated')
        # 组已启动，消费者异常退出，平台必须停止同伴且不能用父组 ACK 结清。
        ident = first.execution_ref[7:]
        assert docker('kill', ident) == ident
        g2.finish(agents[1], ccid, 137)
        g1.dispatch()
        g1.dispatch()
        sup = agents[0].supervisor
        def stopped():
            sup.process_once()
            return sup.store.get(scid).exit_proof
        proof = g2.wait_for(stopped, timeout=35)
        assert proof.execution_ref == second.execution_ref and proof.matches(sup.store.get(scid))
        for _ in range(2):
            g1.dispatch()
            detail = self.api.call('/runs/'+rid)
            assert detail['acceptance_status'] == 'FAILED' and not detail['settled']
            assert {x['kind'] for x in detail['held']} == {'sink', 'queue', 'outbox'}
            workers = self.rows(execution, execution.c.crawl_run_id == rid)
            assert all(r.exit_status == 'VERIFIED' for r in workers)
            assert any(r.desired_state == 'STOP' and r.control_run_id == scid for r in workers)
            assert all(child_holds[r.resource_key] == r.generation for r in
                       self.rows(resource_claim, resource_claim.c.crawl_run_id == rid))
            assert self.detail()['acceptance_status'] == 'PASSED' and not self.current_hold()
        assert self.client.scard(self.queue.key_cooperative_acks) == 2
        assert not self.client.exists(runtime+':generated')
        self.sql.execute('SELECT COUNT(*) FROM strider_sink_commits WHERE run_id=%s', (runtime,))
        assert self.sql.fetchone() == (0,)
        g1.business_rows(self.sql, self.client, self.queue, self.run, self.case)
        fact('member_failed', cid=ccid, stopped=scid, exits=2, state='FAILED', held=3, child_commits=0)

    def live_control_restart(self, rec):
        name = os.environ['G2_CTRL']
        assert name.startswith('isolated-c04-') and name.endswith('-g1ctrl')
        with Redis(host='g1ctrl') as redis:
            before = redis.info('server')['run_id']
            redis.save()
            assert docker('restart', '-t', '8', name) == name
            redis.connection_pool.disconnect()
            def changed():
                try:
                    return redis.info('server')['run_id'] != before
                except RedisDisconnect:
                    return False
            g2.wait_for(changed)
        self.store.redis_client.connection_pool.disconnect()
        observed = self.store.get(self.cid)
        assert observed.execution_ref == rec.execution_ref and observed.seed_cursor == 1
        def progressed():
            current = self.store.get(self.cid)
            assert current.status == control.RunStatus.RUNNING
            assert current.owner_epoch == rec.owner_epoch and current.execution_ref == rec.execution_ref
            return current.worker_heartbeat_at > observed.worker_heartbeat_at
        g2.wait_for(progressed, timeout=15)
        g1.dispatch()
        ticket, = self.rows(dispatch_outbox)
        assert ticket.phase == 'CONFIRMED' and ticket.claim_epoch == 1
        assert self.client.lrange(self.run+':calls', 0, -1) == [self.cid]
        fact('live_control', process_changed=True, same_worker=True, heartbeat_advanced=True, epoch=rec.owner_epoch)

    def threshold(self):
        commits = g1.business_rows(self.sql, self.client, self.queue, self.run, self.case)
        assert len(self.current_hold()) == 6
        self.agents['node-a'].publish_heartbeat()
        for _ in range(3):
            g1.dispatch()
            detail = self.detail()
            if detail['settled']:
                break
            assert self.current_hold() and not detail['settled']
        for _ in range(2):
            assert detail['acceptance_status'] == 'FAILED' and detail['settled']
            assert not detail['held'] and not self.current_hold()
            summary, = detail['delivery_summaries']
            assert summary['coverage']['complete'] and summary['inserted_count'] == 2
            assert 'sink.default:main.min_inserted' in detail['risks']
            assert detail['inventory']['queue']['cooperative_acks'] == 2
            assert commits == g1.business_rows(self.sql, self.client, self.queue, self.run, self.case)
            g1.dispatch()
            detail = self.detail()
        fact('minimum', min_inserted=3, actual=2, status='FAILED', settled=True, held=0)

    def fresh(self):
        # 父组在首发前取消，没有订单。重跑使用全新身份写入同一业务表。
        parent = self.rid
        self.api.call(f'/runs/{parent}/stop', {}, 202)
        g1.dispatch()
        assert not self.current_hold() and self.detail()['acceptance_status'] == 'NOT_APPLICABLE'
        assert all(x.exit_status == 'NOT_STARTED' for x in self.rows(execution))
        oid = self.post('rerun')
        g1.dispatch()
        op = self.operation(oid)
        assert op['state'] == 'ACCEPTED'
        child, = self.rows(crawl_run, crawl_run.c.id == op['result']['crawl_run_id'])
        assert child.snapshot['parent_run_id'] == parent and child.runtime_run_id != self.run
        assert child.id != parent and not self.current_hold()
        assert not {m['control_run_id'] for m in self.snap['members']}.intersection(
            m['control_run_id'] for m in child.snapshot['members'])
        self.rid, self.run, self.snap = child.id, child.runtime_run_id, child.snapshot
        self.queue = RedisLeaseQueue('orders:' + self.run, redis_client=self.client)
        assert len(self.current_hold()) == 6 and len(self.rows(execution)) == 4
        g1.dispatch()
        g2.run_group(self.snap, self.agents, self.ctrl, self.client, self.queue, self.sql)
        self.stale_write()
        self.settle()
        assert self.api.call('/runs/'+parent)['acceptance_status'] == 'NOT_APPLICABLE'
        fact('rerun_success', parent=parent, child=child.id, verified=2, held=0)

    def stop_successor(self):
        # 手动恢复保留业务代次，独立重跑持有全新运行。都在已领取且尚未越过发送边界时收到 STOP。
        action = 'rerun' if self.group else 'recover'
        if self.group:
            self.api.call('/runs/'+self.rid+'/stop', {}, 202)
            g1.dispatch()
            assert not self.current_hold() and self.detail()['acceptance_status'] == 'NOT_APPLICABLE'
        else:
            self.interrupt_worker()
        original = self.current_hold()
        oid = self.post(action)
        process_recovery(self.engine, self.ctrl)
        op = self.operation(oid)
        assert op['state'] == 'ACCEPTED'
        rid = op['result']['crawl_run_id']
        assert (rid != self.rid) == self.group
        workers = self.rows(execution, execution.c.crawl_run_id == rid, ~execution.c.superseded)
        assert len(workers) == (2 if self.group else 1)
        ticket = claim(self.engine)
        assert ticket and len(self.rows(dispatch_outbox, dispatch_outbox.c.phase == 'CLAIMED')) == 1
        self.api.call('/runs/'+rid+'/stop', {}, 202)
        send(self.engine, self.ctrl, ticket)
        g1.dispatch()
        detail = self.api.call('/runs/'+rid)
        for worker in workers:
            start, = self.rows(dispatch_outbox, dispatch_outbox.c.execution_id == worker.id)
            assert start.phase == 'CANCELLED'
            assert all(not a.supervisor.store.get(worker.control_run_id) for a in self.agents.values())
            row, = self.rows(execution, execution.c.id == worker.id)
            assert row.exit_status == 'NOT_STARTED' and row.desired_state == 'STOP'
        stop, = self.rows(audit_log, audit_log.c.action == 'run.stop', audit_log.c.object_id == rid)
        assert stop.decision == 'ALLOW' and stop.result == ('stop_requested' if self.group else 'cancelled_before_send')
        assert [r.result for r in self.audits(action)].count('accepted') == 1
        if self.group:
            assert not detail['held'] and detail['acceptance_status'] == 'NOT_APPLICABLE'
        else:
            assert not self.store.get(self.cid).successor_run_id and len(detail['held']) == 3
            assert all(self.current_hold()[k] > old for k, old in original.items())
        fact('stop_successor', action=action, child=rid, cancelled=len(workers), starts=0,
             held=len(detail['held']), audit=stop.result)

    def next_window(self, charged):
        # 复用同一作业的窗口额度，独立受理第二个根运行，在首条响应到达前制造第二次失败。
        receipt = self.api.call(f'/jobs/{self.job}/runs', dict(parameters={'scenario': 1}), 202,
                                **{'Idempotency-Key': 'second-'+self.case})
        assert receipt['decision'] == 'ACCEPTED'
        rid = receipt['crawl_run_id']
        assert rid != self.rid
        other, = self.rows(crawl_run, crawl_run.c.id == rid)
        assert other.snapshot['auto_recovery_policy']['window_max_restarts'] == 1
        g1.dispatch()
        cid = other.snapshot['control_run_id']
        self.kill_during_fetch(cid)
        g1.dispatch()
        auto.schedule_auto_recoveries(self.engine)
        other_ar, = self.rows(auto_recovery_attempt, auto_recovery_attempt.c.crawl_run_id == rid)
        assert other_ar.root_crawl_run_id == rid and other_ar.attempt_no == 1
        assert (other_ar.state, other_ar.detail) == (
            ('EXHAUSTED', 'window_budget_exceeded:1/1') if charged else ('SCHEDULED', 'backoff:10s')
        ), (other_ar.state, other_ar.detail)
        audits = self.rows(audit_log, audit_log.c.action == 'run.auto_recover', audit_log.c.object_id == rid)
        assert [(a.decision, a.reason) for a in audits] == ([('DENY', 'window_budget_exceeded')] if charged else [])
        assert len(self.rows(alert_notification, alert_notification.c.reason == 'auto_recovery_exhausted')) == int(charged)
        self.sql.execute('SELECT COUNT(*) FROM strider_sink_commits WHERE run_id=%s', (other.runtime_run_id,))
        assert self.sql.fetchone() == (0,)
        fact('next_root', limit=1, state=other_ar.state, detail=other_ar.detail, root=rid, action_count=len(audits))

    def verify_archive(self):
        # 不以进程退出、HTTP 状态或预算推断实际执行。逐代比对独立证明和释放事件。
        audit = []
        stores = {a.context.node_namespace: a.supervisor.store for a in self.agents.values()}
        workers = self.rows(execution)
        assert len({w.control_run_id for w in workers}) == len(workers)
        released = set()
        for worker in workers:
            cid = worker.control_run_id
            store = stores[worker.namespace]
            rec = store.get(cid)
            start, = self.rows(dispatch_outbox, dispatch_outbox.c.execution_id == worker.id,
                               dispatch_outbox.c.action == 'START')
            exits = self.rows(run_event, run_event.c.execution_id == worker.id, run_event.c.source == 'exit')
            if worker.exit_status == 'NOT_STARTED':
                assert rec is None and not exits and start.phase == 'CANCELLED'
            else:
                assert worker.exit_status == 'VERIFIED' and start.phase == 'CONFIRMED'
                assert rec.request_digest == start.request_digest and rec.owner_epoch == worker.owner_epoch
                assert rec.exit_proof.matches(rec) and not rec.owner_lease_expires_at
                event, = exits
                assert event.owner_epoch == worker.owner_epoch
                assert event.payload['source'] == 'docker.inspect' and event.payload['run_id'] == cid
                assert event.payload['execution_ref'] == rec.execution_ref
                assert event.payload['exit_code'] == worker.exit_code == rec.exit_proof.exit_code
            for event in self.rows(run_event, run_event.c.execution_id == worker.id, run_event.c.source == 'release'):
                for key, gen in event.payload['released'].items():
                    assert (key, gen) not in released
                    released.add((key, gen))
            audit.append(dict(cid=cid, run=worker.crawl_run_id, phase=start.phase, epoch=worker.owner_epoch,
                              exit=worker.exit_status, code=worker.exit_code, proofs=len(exits)))
        held = self.rows(resource_claim, resource_claim.c.crawl_run_id.is_not(None))
        assert not released.intersection((r.resource_key, r.generation) for r in held)
        assert all(store.count_active_runs() == 0 for store in stores.values())
        assert not self.rows(run_operation, run_operation.c.state == 'PENDING')
        fact('archive', executions=audit, holds=len(held), released_generations=len(released))

    def execute(self):
        if self.case in {'manual_stop', 'rerun_stop'}:
            return self.stop_successor()
        if self.case == 'fresh':
            return self.fresh()
        if self.group:
            if self.case == 'group_backup':
                self.save_rdb('original')
            if self.case == 'wire':
                self.dispatch_cut()
            else:
                g1.dispatch()
            seal = g2.run_group(self.snap, self.agents, self.ctrl, self.client, self.queue, self.sql)
            self.stale_write()
            if self.case == 'group_backup':
                self.group_backup(seal)
            if self.case == 'threshold':
                return self.threshold()
            self.settle()
            if self.case == 'rerun':
                self.rerun()
        else:
            self.interrupt_worker()
            if self.case in {'restart', 'live', 'revoked'}:
                self.manual()
            elif self.case == 'backup':
                self.backup()
            else:
                self.automatic()


if __name__ == '__main__':
    if not __debug__ or Path.cwd() != Path('/app') or not os.environ.get('G2_NETWORK', '').startswith('container:isolated-c04-'):
        raise RuntimeError('只允许在本轮专用验收容器中执行')
    assert not {'sitecustomize', 'strider_console.control_compat'} & sys.modules.keys()
    if sys.argv[1] == 'interrupt':
        interrupt()
    else:
        assert sys.argv[1] in CASES
        with ExitStack() as stack:
            check = Check(stack, sys.argv[1])
            check.execute()
            check.verify_archive()
        print('PASS', sys.argv[1])

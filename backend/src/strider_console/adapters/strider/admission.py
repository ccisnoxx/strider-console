"""仅用于发送和恢复准入。F11 会话内完成取证，平台事务内只读临时索引。"""

from collections import Counter
from contextlib import ExitStack, closing, contextmanager
import hashlib
import sqlite3
from time import monotonic
import weakref

from dbutils.pooled_db import InvalidConnectionError
import pymysql
from redis import Redis, RedisError
import sqlalchemy as sa
from strider import RedisEventOutboxStore
from strider.db.mysqldb import MysqlConnectionError, MysqlDB
from strider.diagnostics import InventoryUnavailable
from strider.exact_view import ReadBudget, SeedPrefix, exact_view
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue import QueueConnectionError, QueueGovernanceConfig, RedisLeaseQueue

from strider_console.adapters.strider.commit_schema import check_commit_schema
from strider_console.adapters.strider.commits import (
    _outside_frozen_sinks,
    default_evidence_batch_limit,
    default_evidence_time_budget_sec,
    default_receipt_row_limit,
)
from strider_console.adapters.strider.redis_identity import (
    REDIS_IDENTITY_KEY, matches_redis_binding, read_redis_identity,
)
from strider_console.io_deadline import IoDeadlineExceeded, remaining_io_timeout
from strider_console.models import delivery_commit
from strider_console.services.commits import commit_evidence, update_evidence_digest, valid_commit
from strider_console.services.resources import matches_mysql_binding, redis_key
from strider_console.services.settlement import valid_acceptance_rules, valid_queue_governance


class _SnapshotDB(MysqlDB):
    """通过原生借连接入口取得同一只读事务。事务的开始、回滚和归还由 F11 负责。"""

    def get_connection(self):
        self.connection, cursor = super().get_connection()
        return self.connection, cursor


def _reader(config):
    url = sa.URL.create("mysql+pymysql", **config)
    if not url.database or not url.username or not (url.host or url.query.get("unix_socket")):
        raise ValueError("未配置业务库")
    timeout = remaining_io_timeout(3)
    return _SnapshotDB(
        ip=url.host or "localhost", port=url.port or 3306, db=url.database,
        user_name=url.username, user_pass=url.password or "", **url.query,
        connect_timeout=remaining_io_timeout(2), read_timeout=timeout, write_timeout=timeout,
        maxconnections=1, maxcached=1, cursorclass=pymysql.cursors.Cursor,
    )


def _verify_storage(db, snapshot, targets):
    with db.connection.cursor() as cur:
        cur.execute("SELECT DATABASE(), @@server_uuid")
        database, server = cur.fetchone()
        if not all(matches_mysql_binding(snapshot["resource_keys"], server, database, table=table)
                   for table in targets.values()):
            raise InventoryUnavailable("commit", "binding_mismatch")
        check_commit_schema(cur)
        if _outside_frozen_sinks(cur, snapshot["runtime_run_id"], sorted(targets)):
            raise InventoryUnavailable("commit", "unexpected_sink")
    if snapshot["spider_kind"] == "TaskSpider":
        from strider_console.adapters.strider.tasks import read_tasks

        return read_tasks(db, snapshot, server, database)
    if snapshot["spider_kind"] == "BatchSpider":
        from strider_console.adapters.strider.batches import read_batch

        return read_batch(db, snapshot, server, database)


@contextmanager
def _queue(stack, endpoint, snapshot, prefix, intent):
    from strider.runtime_bindings import bind_output_routes
    from strider_console.services.run_directives import retain_output_proof

    if endpoint is None:
        yield None, None, ()
        return
    namespace = snapshot["entry"] + ":" + snapshot["runtime_run_id"]
    timeout = remaining_io_timeout(2)
    client = stack.enter_context(Redis(**endpoint, decode_responses=True, socket_connect_timeout=timeout, socket_timeout=timeout))
    box = RedisEventOutboxStore(namespace, redis_client=client)
    # F11 监视队列。将数据集身份和影响准入的事件索引也纳入共同读取区间。
    with client.pipeline() as guard:
        keys = (REDIS_IDENTITY_KEY, box.key_ready, box.key_leased, box.key_dead,
                    box.key_succeeded, box.key_data, box.key_meta)
        guard.watch(*keys)
        identity = read_redis_identity(client)
        if not matches_redis_binding(snapshot["resource_keys"], identity, endpoint.get("db", 0), namespace):
            raise InventoryUnavailable("queue", "binding_mismatch")
        frozen = snapshot["deployment"].get("queue_governance")
        if frozen is not None and not valid_queue_governance(frozen):
            raise InventoryUnavailable("queue", "invalid_queue_governance")
        queue = RedisLeaseQueue(namespace, redis_client=client,
                                governance=QueueGovernanceConfig(**frozen) if frozen else None)
        if snapshot["spider_kind"] == "Spider" and not snapshot.get("cooperation"):
            bind_output_routes(queue, [
                redis_key(identity.dataset_id, endpoint.get("db", 0), kind, namespace, generation=identity.generation)
                for kind in ("queue", "outbox")
            ], retain_proof=retain_output_proof(snapshot))
        if frozen is None:
            # 历史运行只有无墓碑时才不依赖 TTL。监视到读完，防止空读后再新增。
            guard.watch(queue.key_completed)
            if client.zcard(queue.key_completed):
                raise InventoryUnavailable("queue", "missing_queue_governance")
        if intent:
            guard.watch(queue.key_seed_proofs)
            prefix = _bound_prefix(client, queue, prefix, intent)
        yield queue, prefix, keys
        guard.multi()
        guard.info("server")
        info, = guard.execute()
        if info["run_id"] != identity.process_run_id:
            raise InventoryUnavailable("queue", "connection_changed")


def _fingerprint(cid, evidence):
    digest = hashlib.sha256()
    update_evidence_digest(digest, cid, evidence)
    return digest.digest()


class AdmissionProof:
    """暂存逐提交摘要，在持锁阶段查验已归档子集。永不序列化临时索引。"""

    def __init__(self, snapshot, page_size, timeout):
        self.deadline = monotonic() + remaining_io_timeout(timeout, minimum=0)
        self.run = snapshot["runtime_run_id"]
        self.targets = dict(snapshot["deployment"]["sink_targets"])
        policy = snapshot.get("resource_policy") or {}
        self.policy = policy.get("write_policy") if policy.get("sink_lock") == "concurrent_write" else None
        self.page_size = page_size
        self.seal = self.evictions = None
        self.counts = Counter()
        self.request_count = 0
        self.pages = self.resumes = self.response_bytes = 0
        self._index = sqlite3.connect("")
        # 如果复锁时工单已取消或失去所有权，结果可能直接被丢弃。
        self.close = weakref.finalize(self, self._index.close)
        self._index.execute("CREATE TABLE commits(sink, cid, digest, PRIMARY KEY(sink,cid)) WITHOUT ROWID")
        self._index.execute("CREATE TABLE requests(id PRIMARY KEY) WITHOUT ROWID")

    def remaining(self):
        # 保留外层调度时钟，且外读阶段结束后仍执行同一个总截止时间。
        seconds = remaining_io_timeout(self.deadline - monotonic(), minimum=0)
        if seconds <= 0:
            raise IoDeadlineExceeded("io_deadline_exceeded")
        return seconds

    def verify_send(self):
        from strider_console.adapters.strider.dispatch import InvalidStart

        try:
            self.remaining()
            self.verify_view()
            self.remaining()
        except (InventoryUnavailable, IoDeadlineExceeded) as exc:
            reason = exc.reason if isinstance(exc, InventoryUnavailable) else "deadline"
            raise InvalidStart("target_unverified", evidence_reason=reason) from exc

    def _consume(self, rows):
        for row in rows:
            kind = row["kind"]
            self.counts[kind] += 1
            if kind != "commit":
                continue
            sink, cid = row["sink_id"], row["commit_id"]
            if (
                sink not in self.targets
                or not valid_commit(row, self.run, sink, self.targets[sink], version="2")
                or (self.policy and row["write_policy"] != self.policy)
            ):
                raise InventoryUnavailable("commit", "invalid_evidence")
            self._index.execute("INSERT INTO commits VALUES(?,?,?)", (
                sink, cid, _fingerprint(cid, commit_evidence(row, "2")),
            ))
            self._index.execute("INSERT OR IGNORE INTO requests VALUES(?)", (row["request_id"],))

    def read(self, view, seconds):
        cursor, budget, offset = None, None, 0
        while True:
            remaining = min(self.remaining(), seconds)
            if budget is None:
                budget = ReadBudget(max_rows=default_receipt_row_limit(), seconds=remaining)
            page = view.read(cursor, budget=budget)
            if page.complete:
                if (not page.seal or page.cursor is not None or page.rows or page.reason
                        or offset != view.total):
                    raise InventoryUnavailable("view", "incomplete_coverage")
                self.request_count, = self._index.execute("SELECT count(*) FROM requests").fetchone()
                self.seal = page.seal
                return
            if page.rows:
                offset += len(page.rows)
                if (len(page.rows) > self.page_size or offset > view.total or page.cursor is None
                        or page.cursor.offset != offset or (cursor and cursor.view_id != page.cursor.view_id)):
                    raise InventoryUnavailable("view", "invalid_cursor")
                self._consume(page.rows)
                cursor = page.cursor
                self.pages += 1
                self.response_bytes += page.response_bytes
            elif page.cursor != cursor or not page.reason:
                raise InventoryUnavailable("view", "missing_page")
            if page.reason:
                if page.reason not in ("time", "rows", "bytes"):
                    raise InventoryUnavailable("view", "incomplete_coverage")
                self.resumes += 1
                budget = None

    def covers_archive(self, conn, crawl_run_id):
        dc = delivery_commit.c
        query = sa.select(dc.sink_id, dc.commit_id, dc.evidence).where(dc.crawl_run_id == crawl_run_id)
        query = query.order_by(dc.sink_id, dc.commit_id).limit(self.page_size)
        after = None
        while True:
            self.remaining()
            batch = conn.execute(query if after is None else query.where(
                sa.tuple_(dc.sink_id, dc.commit_id) > after,
            )).all()
            for sink, cid, evidence in batch:
                row = self._index.execute(
                    "SELECT digest FROM commits WHERE sink=? AND cid=?", (sink, cid)
                ).fetchone()
                if row is None or row[0] != _fingerprint(cid, evidence):
                    return False
            self.remaining()
            if len(batch) < self.page_size:
                return True
            after = batch[-1][:2]


def _bound_prefix(client, queue, prefix, intent):
    # 两个 Redis 之间可能只完成了最后一次入队。F11 将在 WATCH 下再核实实际位置和正文。
    raw = client.hget(queue.key_seed_proofs, "count")
    if raw == str(prefix.count):
        return prefix
    if raw != str(prefix.count + 1) or queue.verify_recovery_seed(prefix.count, prefix.dataset) != intent:
        raise InventoryUnavailable("seed", "seed_prefix_mismatch")
    return SeedPrefix(prefix.generation, prefix.dataset, prefix.count + 1)


def _read(config, snapshot, adapter, proof, seconds, seed_prefix, seed_intent, prepared_plan, send_stack):
    from strider_console.adapters.strider.evidence import _inventory

    inventory, gaps = None, []
    endpoint = config.get("redis") if adapter.requires_redis else None
    if adapter.requires_redis and not endpoint:
        raise InventoryUnavailable("queue", "queue_unconfigured")
    # 一般读取随函数返回关闭。恢复 START 由同一次 send 持有至控制写入边界。
    with ExitStack() as local:
        stack = send_stack if send_stack is not None else local
        if send_stack is not None:
            # 许可准备失败或失去所有权时可能跳过归档复核，仍须释放本地索引。
            stack.callback(proof.close)
        db = stack.enter_context(closing(_reader(config["mysql"])))
        with _queue(stack, endpoint, snapshot, seed_prefix, seed_intent) as (queue, prefix, keys):
            options = {"send_keys": keys} if send_stack is not None else {}
            view = stack.enter_context(exact_view(
                proof.run, queue=queue, receipt_store=MysqlReceiptStore(db), sink_ids=sorted(proof.targets),
                page_size=proof.page_size, seed_prefix=prefix, **options,
            ))
            if send_stack is not None:
                proof.verify_view = view.verify_send
            if queue is not None:
                inventory, gaps = _inventory(endpoint, snapshot, admission=True, prepared_plan=prepared_plan)
                if inventory is None:
                    raise InventoryUnavailable("queue", gaps[0])
            tasks = _verify_storage(db, snapshot, proof.targets)
            if tasks and tasks.get("missing") in ("missing_schema", "incompatible_schema", "binding_mismatch"):
                raise InventoryUnavailable("tasks", "settlement_unverified")
            if tasks is not None and inventory is not None:
                inventory["task_dispatch"] = (tasks.get("dispatch") or {}).get("counts")
            proof.read(view, seconds)
            if queue is not None:
                if any(inventory["queue"][k] != proof.counts[k] for k in ("ready", "delayed", "completed")):
                    raise InventoryUnavailable("queue", "incomplete_coverage")
                proof.evictions = view.tombstone_evictions
    proof.remaining()
    return {"inventory": inventory, "gaps": gaps, "exact": proof,
            "check": {"tasks": tasks, "gaps": [], "failures": [], "inputs": {}}}


def read_admission(config, snapshot, adapter, *, batch_limit=None, time_budget_sec=None,
                   seed_prefix=None, seed_intent=None, prepared_plan=None, send_stack=None):
    page_size = default_evidence_batch_limit() if batch_limit is None else batch_limit
    seconds = default_evidence_time_budget_sec()
    proof = None
    try:
        proof = AdmissionProof(snapshot, page_size, time_budget_sec if time_budget_sec is not None else 30)
        proof.remaining()
        if not valid_acceptance_rules(snapshot.get("acceptance_rules"), proof.targets):
            raise InventoryUnavailable("view", "unsupported_rule")
        return _read(config, snapshot, adapter, proof, seconds, seed_prefix, seed_intent, prepared_plan, send_stack)
    except IoDeadlineExceeded:
        reason = "deadline"
    except InventoryUnavailable as exc:
        reason = exc.reason
    except (RedisError, QueueConnectionError, InvalidConnectionError, MysqlConnectionError, pymysql.MySQLError, sqlite3.Error,
            OSError, ValueError, TypeError, KeyError):
        reason = "unavailable"
    if proof is not None:
        proof.close()
    return {"inventory": None, "gaps": ["exact_unavailable"], "reason": reason,
            "check": {"tasks": None, "gaps": ["evidence_scan_incomplete"], "failures": [], "inputs": {}}}

"""单批入口。由业务 Worker 保存协调器的决定，观察者不参与开批或关批。"""

import os

from strider import BatchSpider
from strider.core.task_runtime import MysqlBatchCoordinator

from catalog.tasks import CatalogRanges, ready
from catalog.workers import log


class CatalogCoordinator(MysqlBatchCoordinator):
    def __init__(self, db, run_id):
        super().__init__("catalog_batches", "catalog_daily", mysqldb=db)
        self.run_id = run_id
        self.opened = None
        self.peer_close = None

    def _record(self, sql, args):
        conn, cursor = self._db.get_connection()
        try:
            if cursor.execute(sql, args) != 1:
                raise RuntimeError("批次运行记录与开批身份不符")
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def open_batch(self, *, now=None, task_source=None, on_new_batch=None):
        # 仅接受同库原子开批。此路径的 None 是协调器明确判定未到期，不是被动等待重置。
        if not self.shares_database(task_source):
            raise ValueError("批次与任务源必须同库")
        batch = super().open_batch(
            now=now, task_source=task_source, on_new_batch=on_new_batch
        )
        self.opened = batch
        self._record(
            "INSERT INTO catalog_batch_runs "
            "(runtime_run_id,coordinator,batch_name,origin,batch_id,batch_epoch) "
            "VALUES (%s,%s,%s,%s,%s,%s)",
            (
                self.run_id,
                self._table,
                self.batch_name,
                ("new" if batch.is_new else "takeover") if batch else "not_due",
                batch.batch_id if batch else None,
                batch.batch_epoch if batch else None,
            ),
        )
        return batch

    def closed_batch(self, batch):
        # Runner 失去关批竞争后才查询胜出者的回执。不能从本地列表为空反推他人关批。
        self.peer_close = super().closed_batch(batch)
        return self.peer_close

    def record_close(self, runner):
        batch = self.opened
        local = runner.completed_batches
        log(self.run_id, "cycles", cycles=runner.batches_run, local_closes=len(local))
        if not batch or runner.batches_run != 1:
            return
        final = local[0] if len(local) == 1 else self.peer_close
        if final and (batch.batch_id, batch.batch_epoch) == (
            final.batch_id,
            final.batch_epoch,
        ):
            self._record(
                "UPDATE catalog_batch_runs SET closed_by=%s "
                "WHERE runtime_run_id=%s AND batch_id=%s AND batch_epoch=%s AND closed_by IS NULL",
                (
                    "local" if local else "peer",
                    self.run_id,
                    batch.batch_id,
                    batch.batch_epoch,
                ),
            )


class CatalogBatchSpider(CatalogRanges, BatchSpider):
    name = "catalog_batch"

    def coordination(self):
        return {
            "batch_coordinator": CatalogCoordinator(self.db, self.runtime_id),
            "max_batches": 1,
            "auto_start_next_batch": False,
        }

    def run_blocking(self):
        super().run_blocking()
        self.runner.batch_coordinator.record_close(self.runner)
        if os.environ.get("C1_EXIT_BEFORE_RECEIPT") == "1":
            # 与 B02 相同的隔离故障点：已真实关批，未返回 worker_entry 写终态回执。
            log(self.runtime_id, "exit_before_receipt")
            os._exit(0)


def build_batch(*, run_id, parameters, stop_event):
    return ready(CatalogBatchSpider(run_id, parameters, "catalog_batch_tasks"))

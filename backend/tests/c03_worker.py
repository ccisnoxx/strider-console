"""C03 真实 worker_entry 目标。本地和离线 Docker 使用同一文件。"""

import os
from importlib.metadata import version
from pathlib import Path


def build_s(*, run_id, parameters, stop_event):
    assert version("strider") == "1.0.0a5"
    if parameters.get("threads") == 2:
        raise RuntimeError("本例应非零退出")
    if parameters.get("threads") == 3:
        Path(os.environ.get("C03_READY", "/tmp/c03-ready")).touch()
        if not stop_event.wait(30):
            raise TimeoutError("未收到主动停止")
    if "C03_DB" not in os.environ:
        return None

    from strider import AirSpider, Item
    from strider.db.mysqldb import MysqlDB
    from strider.pipelines.mysql_pipeline import MysqlPipeline
    from strider.pipelines.receipt import MysqlReceiptStore

    class Order(Item):
        __table_name__ = "orders"

    class Orders(AirSpider):
        name = "s"

        def start_requests(self):
            yield Order(id=1, v=1)

    db = MysqlDB(ip="localhost", user_name="root", user_pass="", db=os.environ["C03_DB"],
                 unix_socket=os.environ["CONSOLE_C06_MYSQL_SOCKET"])
    pipeline = MysqlPipeline(db=db, target_table="orders", pipeline_id="main", insert_policy="strict")
    worker = Orders.as_runtime_adapter(
        thread_count=1, run_id=run_id, pipelines=[pipeline], receipt_store=MysqlReceiptStore(db),
    )
    worker.pipeline = pipeline
    return worker

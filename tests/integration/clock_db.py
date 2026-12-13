from datetime import datetime

import sqlalchemy as sa


class Clock:
    """仅对本次验收的连接设定 MySQL 会话时间。业务代码不注入时钟。"""

    def __init__(self, engine):
        self.engine = engine
        self.value = None
        sa.event.listen(engine, "checkout", self.pin)

    def pin(self, dbapi, record, proxy):
        with dbapi.cursor() as cursor:
            cursor.execute("SET SESSION timestamp = %s", (self.value,))

    def at(self, moment):
        self.value = int(datetime.fromisoformat(moment).timestamp())
        with self.engine.connect() as conn:
            actual = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
            assert actual.isoformat() + "Z" == moment, (actual, moment)
        return self

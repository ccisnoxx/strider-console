"""平台库在线迁移。连接信息只来自运行环境。"""

from alembic import context
from strider_console.db import platform_engine
from strider_console.models import metadata

with platform_engine().connect() as connection:
    context.configure(connection=connection, target_metadata=metadata, compare_type=True)
    with context.begin_transaction():
        context.run_migrations()

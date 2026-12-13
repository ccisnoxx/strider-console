"""平台专用连接；迁移、Flask 与测试使用同一配置，不读取业务连接。"""

import os

from sqlalchemy import URL, Engine, create_engine


def platform_engine() -> Engine:
    url = URL.create(
        "mysql+pymysql",
        host=os.environ["CONSOLE_MYSQL_HOST"],
        port=int(os.environ.get("CONSOLE_MYSQL_PORT", "3306")),
        username=os.environ["CONSOLE_MYSQL_USER"],
        password=os.environ["CONSOLE_MYSQL_PASSWORD"],
        database=os.environ["CONSOLE_MYSQL_DATABASE"],
        query={"charset": "utf8mb4"},
    )
    return create_engine(
        url,
        connect_args={"init_command": "SET SESSION time_zone = '+00:00'"},
        hide_parameters=True,
    )

"""隔离运行入口，启动时不迁移、不加载爬虫业务代码。"""

import os

from alembic.migration import MigrationContext
from flask import Flask, send_from_directory
from sqlalchemy.exc import SQLAlchemyError

from strider_console.api.access import api, create_account
from strider_console.api.diagnostics import api as diagnostics
from strider_console.api.manual_review import api as manual_review
from strider_console.api.recovery import api as recovery
from strider_console.api.releases import api as releases
from strider_console.api.schedules import api as schedules
from strider_console.api.triggers import api as triggers
from strider_console.db import platform_engine

api.register_blueprint(triggers)
api.register_blueprint(diagnostics)
api.register_blueprint(manual_review)
api.register_blueprint(recovery)
api.register_blueprint(releases)
api.register_blueprint(schedules)


def create_app() -> Flask:
    app = Flask(__name__, static_folder=None)
    if ui := os.environ.get("CONSOLE_UI_ROOT"):
        app.add_url_rule("/", "index", lambda: send_from_directory(ui, "index.html"))
        app.add_url_rule(
            "/assets/<path:name>",
            "assets",
            lambda name: send_from_directory(os.path.join(ui, "assets"), name),
        )
    app.config["CONSOLE_LOG_ROOT"] = os.environ.get("CONSOLE_LOG_ROOT")
    app.config["CONSOLE_NODE_LOG_PROXIES"] = os.environ.get("CONSOLE_NODE_LOG_PROXIES")
    engine = platform_engine()
    app.extensions["console_engine"] = engine
    app.register_blueprint(api)
    app.cli.add_command(create_account)

    @app.get("/healthz")
    def health():
        try:
            with engine.connect() as conn:
                revision = MigrationContext.configure(conn).get_current_revision()
        except SQLAlchemyError:
            return {"database": "unavailable"}, 503
        if revision is None:
            return {"database": "unmigrated"}, 503
        if revision != "0010":
            return {"database": "migration_required", "revision": revision}, 503
        return {"database": "ok", "revision": revision}

    return app

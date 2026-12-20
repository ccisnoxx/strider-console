"""E2E 临时服务夹具与平台迁移版本的契约回归。"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import sqlalchemy as sa

from strider_console.db import PLATFORM_SCHEMA_REVISION
from tests._sqlite_compat import make_sqlite_engine


def test_frontend_e2e_fixture_seeds_current_platform_schema_revision(tmp_path: Path):
    fixture_path = Path(__file__).parents[2] / "frontend" / "e2e" / "serve_e2e_app.py"
    spec = importlib.util.spec_from_file_location("strider_console_frontend_e2e_fixture", fixture_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    engine = module._seed_db(tmp_path / "e2e.db")
    with engine.connect() as conn:
        revision = conn.scalar(sa.text("SELECT version_num FROM alembic_version"))

    assert revision == PLATFORM_SCHEMA_REVISION == "0020"

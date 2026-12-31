"""CI 两个 pytest 作业共用的分组。仅常规作业以 -p ci_replay 加载本插件。"""

import sys
import xml.etree.ElementTree as ET
from pathlib import Path

TESTS = Path(__file__).resolve().parents[1] / "backend/tests"


def replay_cases():
    special = (TESTS / "replay_cases.txt").read_text().splitlines()
    extra = (TESTS / "replay_ci_extra.txt").read_text().splitlines()
    cases = special + extra
    if len(special) != 149 or len(cases) != 280 or len(set(cases)) != len(cases):
        raise ValueError("CI 实机清单必须包含 149 项交付专项和 131 项补充用例，且不能重复")
    if any(not name.startswith("backend/tests/test_") or ".py::test_" not in name for name in cases):
        raise ValueError("CI 实机清单需逐行指定完整的 pytest 用例名")
    return cases


def pytest_collection_modifyitems(config, items):
    import pytest

    expected = set(replay_cases())
    isolated = [item for item in items if item.nodeid in expected]
    missing = expected - {item.nodeid for item in isolated}
    if missing or len(isolated) != len(expected):
        raise pytest.UsageError(f"实机用例未被唯一收集，缺少 {sorted(missing)}")
    items[:] = [item for item in items if item.nodeid not in expected]
    config.hook.pytest_deselected(items=isolated)


def verify_backend(xml):
    """常规作业必须零跳过，原先缺少 Redis 的用例和两项 schema 检查必须各通过一次。"""
    passed = set()
    for case in ET.parse(xml).iter("testcase"):
        name = f"{case.attrib['classname']}::{case.attrib['name']}"
        if name in passed or any(case.find(tag) is not None for tag in ("skipped", "failure", "error")):
            raise ValueError(f"常规用例重复、跳过或失败 {name}")
        passed.add(name)
        print("PASS", name)
    redis = (TESTS / "ci_redis_cases.txt").read_text().splitlines()
    if len(redis) != 129 or len(set(redis)) != len(redis):
        raise ValueError("Redis 必验清单必须包含 129 个不同用例")
    required = {
        "backend.tests.test_frontend_e2e_fixture::test_frontend_e2e_fixture_seeds_current_platform_schema_revision",
        "backend.tests.test_delivery_pipeline::test_release_manifest_schema_revision_matches_alembic_head",
    }
    for nodeid in redis:
        module, test = nodeid.split(".py::", 1)
        required.add(f"{module.replace('/', '.')}::{test}")
    if missing := required - passed:
        raise ValueError(f"常规作业缺少必验用例 {sorted(missing)}")


if __name__ == "__main__":
    verify_backend(sys.argv[1])

"""CI 的 pytest 分组和测试报告核对。仅常规作业以 -p ci_replay 加载本插件。"""

import argparse
import json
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


def extended_cases():
    cases = (TESTS / "replay_extended.txt").read_text().splitlines()
    if len(cases) != 11 or len(set(cases)) != 11 or set(cases).intersection(replay_cases()):
        raise ValueError("扩展清单要求 11 项独立用例，不能与已有专项重复")
    return cases


def pytest_collection_modifyitems(config, items):
    import pytest

    expected = set(replay_cases() + extended_cases())
    isolated = [item for item in items if item.nodeid in expected]
    missing = expected - {item.nodeid for item in isolated}
    if missing or len(isolated) != len(expected):
        raise pytest.UsageError(f"实机用例未被唯一收集，缺少 {sorted(missing)}")
    items[:] = [item for item in items if item.nodeid not in expected]
    config.hook.pytest_deselected(items=isolated)


def junit_id(nodeid):
    path, test = nodeid.split(".py::", 1)
    function, bracket, params = test.partition("[")
    *classes, name = function.split("::")
    return ".".join([path.replace("/", "."), *classes]) + "::" + name + bracket + params


def verify_coverage(passed, collected):
    """所有开关开启后新增的参数也必须在常规报告或某个实机清单中，不能靠零跳过掩盖漏收。"""
    isolated = {junit_id(n) for n in replay_cases() + extended_cases()}
    expected = {junit_id(n) for n in collected}
    if (duplicates := passed & isolated) or len(expected) != len(collected):
        raise ValueError(f"用例重复收集或分组重叠 {sorted(duplicates)}")
    if missing := expected ^ (passed | isolated):
        raise ValueError(f"完整收集结果与 CI 覆盖不一致 {sorted(missing)}")
    print(f"COVERAGE {len(passed)} + {len(isolated)} = {len(expected)}")


def expanded_collection():
    import pytest

    class Collection:
        def pytest_collection_finish(self, session):
            self.ids = [item.nodeid for item in session.items]

    collection = Collection()
    if pytest.main(["--collect-only", "--rootdir=.", "-qq", "backend/tests"], plugins=[collection]):
        raise RuntimeError("完整收集失败")
    return collection.ids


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
    required.update(map(junit_id, redis))
    if missing := required - passed:
        raise ValueError(f"常规作业缺少必验用例 {sorted(missing)}")
    return passed


def browser_outcomes(suite):
    for child in suite.get("suites", []):
        yield from browser_outcomes(child)
    for spec in suite.get("specs", []):
        for test in spec["tests"]:
            yield test["expectedStatus"] == "passed" and [r["status"] for r in test["results"]] == ["passed"]


def verify_frontend(kind, report):
    """前端命令即使退出成功也不能接受跳过、待实现、预期失败或重试后才通过。"""
    if kind == "vitest":
        statuses = [case["status"] for file in report["testResults"] for case in file["assertionResults"]]
        valid = (report["success"] and len(statuses) == report["numTotalTests"] == report["numPassedTests"]
                 and all(status == "passed" for status in statuses)
                 and not any(report[k] for k in ("numPendingTests", "numTodoTests", "numFailedTests")))
        count = len(statuses)
    else:
        stats = report["stats"]
        count = stats["expected"]
        outcomes = list(browser_outcomes(report))
        valid = (not report["errors"] and not any(stats[k] for k in ("unexpected", "skipped", "flaky"))
                 and len(outcomes) == count and all(outcomes))
    if not valid or count < 1:
        raise ValueError(f"{kind} 必须有测试且全部直接通过")
    print(f"PASS {kind} {count}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("report", type=Path)
    parser.add_argument("--frontend", choices=("vitest", "playwright"))
    args = parser.parse_args()
    if args.frontend:
        verify_frontend(args.frontend, json.loads(args.report.read_text()))
    else:
        verify_coverage(verify_backend(args.report), expanded_collection())

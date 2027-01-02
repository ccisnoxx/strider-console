"""CI 的 pytest 分组和测试报告核对。仅常规作业以 -p ci_replay 加载本插件。"""

import argparse
import json
import os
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


def docker_worker_case(name):
    """C03 的 docker 参数使用真实节点、Worker 和私有 Redis，不请求 MySQL 夹具。"""
    return name.startswith("backend/tests/test_c03_execution.py::") and name.endswith("docker]")


def replay_parts(names, scale_seconds=None, *, shared_mysql=False):
    """只用容量验收选择并行度，所有组仍按原清单逐名验收。"""
    separate = scale_seconds is not None and scale_seconds >= 11
    if shared_mysql and scale_seconds is not None:
        # 两项大批量结算仍在不同控制器的首尾。把密集建删库与第二项写入错开。
        first, local, workers = [], [], []
        for name in names:
            if name.endswith("::test_real_worker_large_settlement[100-local]"):
                first.insert(0, name)
            elif docker_worker_case(name) or name.startswith(("backend/tests/test_c10_", "backend/tests/test_c11_")):
                workers.append(name)
            elif name.startswith("backend/tests/test_c03_execution.py::"):
                local.append(name)
            elif separate and name.endswith("::test_background_pages_receipts_across_default_limit[50000]"):
                workers.append(name)
            else:
                first.append(name)
        local.sort(key=lambda n: n.endswith("::test_real_worker_large_settlement[1000-local]"))
        if separate:
            # 慢档前半段完成 C10/C11，后半段用无需 MySQL 的 Docker 用例与大批量核销并行。
            workers.sort(key=docker_worker_case)
            return [first, local, workers]

        # 快档把 C06 与本地 Worker 放在一起，另一组先跑 Docker，再建库，最后跑大批次。
        workers.sort(key=lambda n: not docker_worker_case(n))
        first.extend(local[:-1])
        workers.extend(local[-1:])
        return [first, workers]

    # 本地并行重放仍用独立实例，第三组只能包含无需数据库的 Docker 场景。
    workers = [n for n in names if docker_worker_case(n)] if separate else []
    database = [n for n in names if not docker_worker_case(n)] if separate else names

    def cost(name):
        # 实测相对权重只影响排程，不改变任何验收预算。
        module, case = name.split("::", 1)
        if separate:
            if module == "backend/tests/test_stage5_acceptance.py":
                return 4.5
            if case.startswith("test_background_pages_receipts_across_default_limit["):
                return 3
            if module == "backend/tests/test_c10_mysql.py":
                return 0.5
        if module != "backend/tests/test_c03_execution.py":
            return 0.25
        if case == "test_real_worker_large_settlement[100-local]":
            # 慢档中该组两次落后约 14 秒，按逐项计时回放后让出部分短任务。
            return 106 if separate else 70
        if case == "test_real_worker_large_settlement[1000-local]":
            return 40
        if case.startswith("test_ambiguous_creation_needs_actual_container["):
            return 12
        return 4 if docker_worker_case(name) else (2.5 if separate else 2.25)

    parts = [[], []]
    loads = [0.0, 0.0]
    limits = [len(database) // 2, (len(database) + 1) // 2]
    for name in sorted(database, key=cost, reverse=True):
        available = (i for i, part in enumerate(parts) if len(part) < limits[i])
        index = min(available, key=loads.__getitem__)
        parts[index].append(name)
        loads[index] += cost(name)
    # 两项 500,001 行结算仍在不同组的首尾执行。
    parts[1].reverse()
    if workers:
        parts.append(workers)
    return parts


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


def require_verified_images():
    # 每个进程独立打开状态文件。构建分支退出释放独占锁后，空文件或不完整的结果都必须失败。
    if status := os.environ.get("CI_UI_STATUS"):
        import fcntl

        with open(status) as stream:
            fcntl.flock(stream, fcntl.LOCK_SH)
            if stream.read() != "verified\n":
                raise RuntimeError("Console 镜像的 UI 未通过检查或镜像入口核验失败")


def pytest_runtest_setup(item):
    if item.path == TESTS / "test_stage5_acceptance.py":
        require_verified_images()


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


def verify_playwright(report):
    """浏览器测试须全部首次通过，包括嵌套套件内的每个项目。"""
    stats = report["stats"]
    count = stats["expected"]
    outcomes = list(browser_outcomes(report))
    if (
        report["errors"]
        or any(stats[k] for k in ("unexpected", "skipped", "flaky"))
        or count < 1
        or len(outcomes) != count
        or not all(outcomes)
    ):
        raise ValueError("Playwright 必须有测试且全部直接通过")
    print(f"PASS playwright {count}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("report", type=Path)
    parser.add_argument("--playwright", action="store_true")
    args = parser.parse_args()
    if args.playwright:
        verify_playwright(json.loads(args.report.read_text()))
    else:
        verify_coverage(verify_backend(args.report), expanded_collection())

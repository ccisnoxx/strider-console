"""WP33 & WP35 校验测试：GitHub Actions 双库 CI 配置、Grafana 预置看板与真实 Prometheus 指标一致性。"""

from __future__ import annotations

import hashlib
import json
import re
import runpy
import subprocess
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
_METRIC_NAME_RE = re.compile(r"\b(strider_[a-z0-9_]+)\b")


def _exported_metric_names() -> set[str]:
    """从 metrics.py 源码中提取所有真实导出的 Prometheus 指标名（含 Histogram 自动后缀）。"""
    src = (ROOT / "backend" / "src" / "strider_console" / "metrics.py").read_text(encoding="utf-8")
    names: set[str] = set()
    for m in re.finditer(r'add_metric\(\s*"(strider_[a-z0-9_]+)"', src):
        names.add(m.group(1))
    for m in re.finditer(r'add_histogram\(\s*"(strider_[a-z0-9_]+)"', src):
        base = m.group(1)
        names.update({base, f"{base}_bucket", f"{base}_sum", f"{base}_count"})
    return names


def test_replay_image_defaults_match_release_manifest():
    manifest = json.loads((ROOT / "release-manifest.json").read_text(encoding="utf-8"))
    dockerfile = (ROOT / "backend/tests/replay.Dockerfile").read_text(encoding="utf-8")
    defaults = dict(re.findall(r"^ARG (\w+)=(\S+)$", dockerfile, re.MULTILINE))
    assert defaults["PYTHON_IMAGE"] == manifest["console"]["base_image"]
    assert defaults["REDIS_IMAGE"] == manifest["services"]["redis_image"]


def test_replay_ca_requires_all_indexed_roots(tmp_path):
    import ssl
    from tests.replay_ca import verify_ca_directory

    # 对照本机两个公开根证书，不读写任何私钥或系统目录。
    first, second = ssl.create_default_context().get_ca_certs(binary_form=True)[:2]
    pem = ssl.DER_cert_to_PEM_cert
    bundle = tmp_path / "bundle"
    bundle.write_text(pem(first) + pem(second))
    directory = tmp_path / "certs"
    directory.mkdir()
    for i, der in enumerate((first, second)):
        (directory / f"{i}.pem").write_text(pem(der))
    subprocess.run(["openssl", "rehash", directory], check=True)
    assert verify_ca_directory(bundle, directory) == 2
    (directory / "1.pem").write_text(pem(first))
    with pytest.raises(ValueError, match="不一致"):
        verify_ca_directory(bundle, directory)
    (directory / "1.pem").unlink()
    with pytest.raises(FileNotFoundError):
        verify_ca_directory(bundle, directory)
    bundle.write_text("")
    with pytest.raises(ValueError, match="为空"):
        verify_ca_directory(bundle, directory)


@pytest.mark.parametrize(
    ("local", "responses", "delays", "succeeds"),
    [
        (True, [], [], True),
        (False, ["failed to authorize: failed to fetch oauth token: 502 Bad Gateway", ""], [2], True),
        (False, ["502 Bad Gateway", "503 Service Unavailable", "504 Gateway Timeout"], [2, 5], False),
        (False, ["401 Unauthorized"], [], False),
    ],
    ids=["local", "gateway-recovered", "gateway-exhausted", "unauthorized"],
)
def test_replay_service_image_pull(monkeypatch, capsys, local, responses, delays, succeeds):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    import replay_docker

    image = json.loads((ROOT / "release-manifest.json").read_text())["services"]["redis_image"]
    pulls, waits = [], []

    def docker(*args):
        assert args == ("image", "ls", "--quiet", "--", image)
        return "existing-id" if local else ""

    def pull(command, **kwargs):
        assert command == ["docker", "pull", "--quiet", "--", image]
        error = responses[len(pulls)]
        pulls.append(error)
        return subprocess.CompletedProcess(command, 1 if error else 0, stderr=error)

    monkeypatch.setattr(replay_docker, "docker", docker)
    monkeypatch.setattr(subprocess, "run", pull)
    monkeypatch.setattr(replay_docker.time, "sleep", waits.append)
    if succeeds:
        replay_docker.ensure_service_image(image)
    else:
        with pytest.raises(subprocess.CalledProcessError):
            replay_docker.ensure_service_image(image)
    assert pulls == responses
    assert waits == delays
    assert capsys.readouterr().err == "".join(responses)


def test_github_actions_ci_matches_release_manifest_and_security_invariants():
    """校验 CI 工作流与复用 Action 严格对齐 release-manifest.json 版本、权限最小化且无非法 Docker 参数。"""
    manifest = json.loads((ROOT / "release-manifest.json").read_text(encoding="utf-8"))
    ci = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"))
    action = yaml.safe_load(
        (ROOT / ".github" / "actions" / "setup-strider-env" / "action.yml").read_text(encoding="utf-8")
    )

    assert ci["permissions"] == {"contents": "read"}
    assert "concurrency" in ci
    assert action["inputs"]["wheel-only"]["default"] == "false"
    assert [
        name for name, job in ci["jobs"].items()
        for step in job["steps"] if step.get("with", {}).get("wheel-only") == "true"
    ] == ["backend-replay", "backend-isolated", "backend-recovery"]
    jobs = ci["jobs"]
    assert {"frontend-build", "frontend-e2e", "backend-unit-and-offline-gates", "live-mysql8-and-redis7-e2e"} <= set(jobs)

    # 校验实机双库镜像版本与 release-manifest.json 精确一致
    live_job = jobs["live-mysql8-and-redis7-e2e"]
    assert live_job["services"]["mysql"]["image"] == manifest["services"]["mysql_image"]
    assert live_job["services"]["redis"]["image"] == manifest["services"]["redis_image"]

    # 防止将 mysqld 参数误放进 docker create 的 options 字段
    mysql_opts = live_job["services"]["mysql"].get("options", "")
    for bad_flag in ("--character-set-server", "--collation-server", "--default-time-zone"):
        assert bad_flag not in mysql_opts

    # 校验复用 Action 强制 HTTPS、防凭据进入 CLI argv 与交付摘要校验
    action_script = action["runs"]["steps"][1]["run"]
    assert "--proto '=https'" in action_script
    assert "--verify-file-sha256" in action_script
    assert "--require-exact-version" in action_script
    assert 'curl -K "$CURL_CFG" --proto \'=https\' --tlsv1.2' in action_script
    assert '::add-mask::${AUTH_B64}' in action_script
    assert "GIT_CONFIG_COUNT=1" in action_script
    assert 'git -C "$GIT_DIR" -c "http.extraHeader=' not in action_script

    # 校验关键门禁命令全部纳入 CI
    ci_text = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    for required_cmd in (
        "npm --prefix frontend run test",
        "npm --prefix frontend run build",
        "npm --prefix frontend run test:e2e",
        "scripts/verify-mysql-migrations --check-sql-offline",
        "pytest backend/tests --rootdir=. -p ci_replay",
        'python scripts/ci_replay.py "$RUNNER_TEMP/backend-tests.xml"',
        "scripts/verify-e2e-live",
        "--require-published --check-remote --wheel",
        "--reporter=./ci-reporter.ts",
        "--playwright",
        "docker build -f deploy/compose/console.Dockerfile",
        "docker build -f deploy/compose/node-agent.Dockerfile",
        "strider_console.services.retention --dry-run",
        "scripts/sync-reason-codes.py --check",
        "scripts/verify-migration-references",
        "python scripts/verify-migration-references --root frontend/dist",
    ):
        assert required_cmd in ci_text

    backend_steps = jobs["backend-unit-and-offline-gates"]["steps"]
    builds = next(s for s in backend_steps if "docker build" in s.get("run", ""))
    assert "if" not in builds
    for target in ("console", "node-agent"):
        assert f"docker build -f deploy/compose/{target}.Dockerfile" in builds["run"]
    assert 'wait "$agent_pid" || status=$?' in builds["run"] and 'exit "$status"' in builds["run"]
    assert not any("docker build" in step.get("run", "") for step in live_job["steps"])

    frontend_e2e_steps = jobs["frontend-e2e"]["steps"]
    setup = next(s for s in frontend_e2e_steps if "ci_playwright.py install" in s.get("run", ""))
    assert "if" not in setup
    assert "playwright install-deps --dry-run chromium" in setup["run"]
    assert "playwright install --only-shell chromium" in setup["run"]
    save = next(s for s in frontend_e2e_steps if s.get("uses", "").startswith("actions/cache/save@"))
    assert "github.event_name == 'push'" in save["if"] and "github.ref == 'refs/heads/main'" in save["if"]
    e2e_build_step = next(step for step in frontend_e2e_steps if step.get("name") == "Build UI for Playwright")
    e2e_build_run = e2e_build_step["run"]
    assert 'mktemp -d /tmp/pw-apt.' in e2e_build_run
    assert 'echo "APT_CONFIG=$APT_CONFIG" >> "$GITHUB_ENV"' in e2e_build_run
    assert 'test -s "$APT_CONFIG"' in setup["run"]
    assert 'Dir::Etc::sourcelist "/etc/apt/sources.list.d/ubuntu.sources"' in e2e_build_run
    assert 'Dir::Etc::sourceparts "$apt_root/sources"' in e2e_build_run
    assert 'Dir::State::lists "$apt_root/lists"' in e2e_build_run
    assert 'apt-get -c "$APT_CONFIG"' in e2e_build_run and "update --error-on=any" in e2e_build_run
    assert 'wait "$apt_pid" || status=$?' in e2e_build_run
    assert e2e_build_run.index('exit "$status"') < e2e_build_run.index("ci_playwright.py plan")
    assert e2e_build_run.index("npm --prefix frontend run build") < e2e_build_run.index(
        "python scripts/verify-migration-references --root frontend/dist"
    )


def test_g1_stop_reaches_running_executor_before_seeding(monkeypatch, tmp_path):
    from threading import current_thread
    from unittest.mock import Mock

    from strider import InMemoryEventOutboxStore, Spider
    from strider.queue import InMemoryLeaseQueue
    from tests import g1_worker

    # 使用正式包的执行器。回调必须在主执行线程收到 STOP，不能拖到独立投种线程。
    runner = current_thread()
    ready = tmp_path / "started"
    monkeypatch.setattr(g1_worker, "Path", lambda path: ready)
    monkeypatch.setenv("G1_PASSWORD", "fixture")
    monkeypatch.setenv("G1_BUSINESS", "fixture")
    for name in ("Redis", "MysqlDB", "MysqlPipeline", "RedisLeaseQueue", "RedisEventOutboxStore", "MysqlReceiptStore"):
        monkeypatch.setattr(g1_worker, name, Mock())

    factory = Spider.as_runtime_adapter.__func__

    def in_memory(cls, *, run_id, keep_alive, thread_count, **kwargs):
        assert not keep_alive
        return factory(cls, run_id=run_id, keep_alive=keep_alive, thread_count=thread_count,
                       queue=InMemoryLeaseQueue(), event_outbox=InMemoryEventOutboxStore())

    monkeypatch.setattr(Spider, "as_runtime_adapter", classmethod(in_memory))

    def stop(timeout):
        assert current_thread() is runner and ready.exists() and worker.status == "running"
        worker.stop()
        return True

    signal = Mock()
    signal.wait.side_effect = stop
    worker = g1_worker.build_orders(run_id="stop-test", parameters={"scenario": 3}, stop_event=signal)
    try:
        worker.run_blocking()
        signal.wait.assert_called_once_with(30)
        assert worker.result.execution_status == "stopped"
        assert worker.executor.stats().seeded_count == 0
    finally:
        worker.close()


def test_g1_cold_dispatch_and_current_route(monkeypatch):
    import sys
    from unittest.mock import Mock

    monkeypatch.syspath_prepend(str(ROOT / "backend/tests"))
    import g1_acceptance as g1

    run = Mock()
    channel = Mock()
    monkeypatch.setattr(g1.subprocess, "run", run)
    monkeypatch.setattr(g1, "dispatch_channel", channel)
    monkeypatch.setenv("CONSOLE_CONTROL_ROUTES", "first")
    g1.dispatch(cold=True)
    channel.send_bytes.assert_not_called()
    run.assert_called_once_with([sys.executable, "-m", "strider_console.dispatcher", "--once"],
                                check=True, timeout=30)

    channel.recv_bytes.side_effect = [b"done", b"failed"]
    g1.dispatch()
    monkeypatch.setenv("CONSOLE_CONTROL_ROUTES", "second")
    with pytest.raises(RuntimeError, match="未确认完成"):
        g1.dispatch()
    routes = [json.loads(call.args[0])["CONSOLE_CONTROL_ROUTES"] for call in channel.send_bytes.call_args_list]
    assert routes == ["first", "second"]
    run.assert_called_once()


@pytest.mark.parametrize("status", [None, 9])
def test_dispatch_reaps_failed_process_and_rejects_timeout(monkeypatch, status):
    from unittest.mock import Mock
    monkeypatch.syspath_prepend(str(ROOT / "backend/tests"))
    import replay_driver as driver

    process = Mock(exitcode=status)
    process.is_alive.return_value = status is None
    ctx = Mock()
    ctx.Process.return_value = process
    error = subprocess.TimeoutExpired if status is None else subprocess.CalledProcessError
    with pytest.raises(error) as failed:
        driver.dispatch_once(ctx, {})
    if status is None:
        assert failed.value.timeout == 30
        process.kill.assert_called_once_with()
        process.join.assert_called_with()
    else:
        assert failed.value.returncode == status
        process.kill.assert_not_called()
    process.close.assert_called_once_with()


def test_backend_waits_for_both_branches_and_propagates_failure(tmp_path):
    jobs = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())["jobs"]
    steps = jobs["backend-unit-and-offline-gates"]["steps"]
    script, = [s["run"] for s in steps if "--suite extended" in s.get("run", "")]
    # 执行实际的 Bash 控制流，替身只记录外部命令。构建或入口失败时不得启动扩展组。
    commands = """
    RUNNER_ENVIRONMENT=github-hosted GITHUB_RUN_ID=123 RUNNER_TEMP=$PWD
    docker() {
        case "$*" in
            "build "*node-agent*) echo agent >> events; return "$AGENT" ;;
            "build "*console*) echo console >> events; return "$CONSOLE" ;;
            "run "*alembic*) echo '0021 (head)' ;;
            "run "*node_agent*) return "$ENTRY" ;;
            "cp "*)
                mkdir -p frontend/dist
                until [[ -e waiting && -e preparing ]]; do (( SECONDS < 5 )) || return 8; sleep 0.02; done
                echo ui > frontend/dist/index.html ;;
            "rm "*) echo clean >> events; return "$CLEAN" ;;
            "context rm "*) echo removed >> events ;;
        esac
    }
    jq() {
        case "$2" in
            .strider.wheel_filename) echo verified.whl ;;
            .console.schema_revision) echo 0021 ;;
            *) return 1 ;;
        esac
    }
    python() {
        if [[ $1 == scripts/replay-console ]]; then
            touch preparing
            echo prepare >> events
            [[ "$PREPARE" == 0 ]] || return "$PREPARE"
            PYTHONPATH=scripts python3 -c '
import runpy, sys
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
main = runpy.run_path(sys.argv[1])["main"]
calls = []
main.__globals__.update(
    ROOT=Path.cwd(), require_empty=lambda: calls.append("empty"),
    replay_image=lambda *a, **kw: nullcontext(SimpleNamespace(id="replay")),
    docker=lambda *a: calls.append("run"),
    run_suite=lambda *a, **kw: calls.append("suite"),
)
sys.argv = sys.argv[1:] + ["--base-commit", "a" * 40]
try:
    main()
finally:
    if calls:
        Path("started").touch()
assert calls == ["empty", "run", "suite", "empty"]
' "$@" || return 1
            grep -Fxq clean events || return 2
            # UI 检查不能反过来等整组扩展测试退出。
            until [[ -e checked ]]; do (( SECONDS < 5 )) || return 8; sleep 0.02; done
            echo extended >> events
            return "$EXTENDED"
        fi
    }
    pytest() {
        echo host >> events
        python3 -c '
import fcntl, os
from pathlib import Path
from types import SimpleNamespace
import ci_replay
stage = SimpleNamespace(path=ci_replay.TESTS / "test_stage5_acceptance.py")
if os.environ["EXPECT_UI"] == "1":
    with open(os.environ["CI_UI_STATUS"]) as f:
        try:
            fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            raise AssertionError("镜像构建期间未锁定 UI")
    Path("waiting").touch()
    ci_replay.pytest_runtest_setup(stage)
    assert Path("frontend/dist/index.html").read_text().strip() == "ui"
else:
    Path("waiting").touch()
    try:
        ci_replay.pytest_runtest_setup(stage)
    except RuntimeError as exc:
        assert "UI 未通过" in str(exc)
    else:
        raise AssertionError("构建失败后仍采纳 UI")
Path("checked").touch()
' || return 3
        return "$HOST"
    }
    export EXPECT_UI=$8 PREPARE=$6 CLEAN=$7 RUNNER_ENVIRONMENT
    AGENT=$1 CONSOLE=$2 ENTRY=$3 HOST=$4 EXTENDED=$5
    """
    for i, failure in enumerate((None, "agent", "console", "prepare", "clean", "entry", "host", "extended")):
        root = tmp_path / str(i)
        root.mkdir()
        (root / "release-manifest.json").write_text('{"services":{"mysql_image":"mysql"}}')
        states = ["7" if branch == failure else "0" for branch in (
            "agent", "console", "entry", "host", "extended", "prepare", "clean"
        )]
        (root / "scripts").symlink_to(ROOT / "scripts", target_is_directory=True)
        build_failed = failure in ("agent", "console")
        ready = "0" if build_failed or failure in ("entry", "clean") else "1"
        rc = subprocess.run(["bash", "-c", commands + script, "ci", *states, ready], cwd=root, timeout=10)
        assert (root / "checked").exists()
        assert rc.returncode == (7 if failure else 0), failure
        expected = ["host", "agent", "console", "prepare", "removed"]
        if not build_failed:
            expected.append("clean")
            if failure not in ("entry", "prepare", "clean"):
                expected.append("extended")
        assert (root / "started").exists() == ("extended" in expected)
        assert sorted((root / "events").read_text().splitlines()) == sorted(expected)


def test_ci_replay_covers_each_suite_once_on_dedicated_runners(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    from replay_upgrade import PREVIOUS_COMMIT

    drivers = runpy.run_path(str(ROOT / "scripts/replay-console"))["DRIVERS"]
    sizes = {"g1": 11, "g2": 8, "faults": 16, "c10": 21}
    assert drivers.keys() == sizes.keys()
    for suite, (_, _, names) in drivers.items():
        assert len(names.split()) == len(set(names.split())) == sizes[suite]

    ci = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
    replay = ci["jobs"]["backend-replay"]
    assert replay["runs-on"] == "ubuntu-26.04-arm"
    regular = ci["jobs"]["backend-unit-and-offline-gates"]
    assert "if" not in regular and regular["runs-on"] == "ubuntu-latest"
    extended = next(s for s in regular["steps"] if "--suite extended" in s.get("run", ""))
    assert "if" not in extended and "github-hosted" in extended["run"]
    assert 'wait "$extended_pid" || status=$?' in extended["run"] and 'exit "$status"' in extended["run"]
    collection = next(s for s in regular["steps"] if "python scripts/ci_replay.py" in s.get("run", ""))
    assert collection["env"]["CONSOLE_A09_SCALE"] == "1" and collection["env"]["CONSOLE_C06_MYSQL_SOCKET"]
    lanes = []
    for name, prerequisite, suites in (
        ("backend-replay", None, "upgrade faults"),
        ("backend-isolated", "frontend-build", "scale ci g1"),
        ("backend-recovery", "frontend-e2e", "g2 c10"),
    ):
        job = ci["jobs"][name]
        assert job.get("needs") == prerequisite
        assert job["if"] == "${{ !cancelled() }}"
        assert job["runs-on"] == replay["runs-on"] and job["steps"] == replay["steps"]
        assert job["timeout-minutes"] == 35 and job["strategy"]["fail-fast"] is False
        lane, = job["strategy"]["matrix"]["include"]
        assert lane["suites"] == suites
        lanes.append(lane)
    assert sorted(name for lane in lanes for name in lane["suites"].split()) == sorted(
        [*drivers, "ci", "scale", "upgrade"]
    )
    for lane in lanes:
        if "upgrade" in lane["suites"].split():
            assert lane["previous"] == PREVIOUS_COMMIT
        else:
            assert "previous" not in lane
    step = next(s for s in replay["steps"] if "scripts/replay-console" in s.get("run", ""))
    assert "if" not in step and "github-hosted" in step["run"]
    assert step["env"]["REPLAY_SUITES"] == "${{ matrix.suites }}"
    assert '--parallel --context ci-replay --suite "${suites[@]}"' in step["run"]


def test_parallel_replay_keeps_independent_results_and_exclusive_suites(monkeypatch, tmp_path, capsys):
    from threading import Barrier

    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    replay = runpy.run_path(str(ROOT / "scripts/replay-console"))
    monkeypatch.delenv("RUNNER_ENVIRONMENT", raising=False)
    run = replay["run_suite"]

    def check(suite, sizes, *, seconds=None, parallel=True, hosted=False):
        root = tmp_path / f"{suite}-{seconds}-{parallel}-{hosted}"
        root.mkdir()
        barrier = Barrier(len(sizes), timeout=5)
        calls = []

        def execute(name, names, current, services, output):
            assert name == suite
            barrier.wait()
            calls.append((output, names))
            return names, None

        monkeypatch.setitem(run.__globals__, "replay", execute)
        run(suite, None, None, root, parallel, scale_seconds=seconds)
        expected = replay["suite_cases"](suite)
        if len(sizes) == 1:
            assert sizes == [len(expected)] and calls == [(root, expected)]
        else:
            assert sorted((output, len(names)) for output, names in calls) == [
                (root / f"{suite}-{i}", size) for i, size in enumerate(sizes)
            ]
            assert all(output.is_dir() for output, _ in calls)
            assert sorted(name for _, names in calls for name in names) == sorted(expected)
        if suite == "ci":
            assert capsys.readouterr().out.splitlines().count("PASS ci ci") == 1
        if suite in replay["DRIVERS"]:
            left, right = [names for _, names in sorted(calls)]
            assert left == expected[::2] and sorted(right) == sorted(expected[1::2])
            if not hosted:
                assert right == expected[1::2]
            return left, right

    check("ci", [140, 140])
    check("ci", [140, 140], seconds=8.6)
    check("ci", [132, 133, 15], seconds=17.2)
    check("ci", [280], parallel=False)
    for suite in replay["DRIVERS"]:
        count = len(replay["suite_cases"](suite))
        check(suite, [(count + 1) // 2, count // 2])
    for suite in ("scale", "special", "extended"):
        check(suite, [len(replay["suite_cases"](suite))])

    monkeypatch.setenv("RUNNER_ENVIRONMENT", "github-hosted")
    for suite, pair in (("c10", ("tasktakeover", "batchtakeover")), ("g2", ("drain_before", "drain_after")),
                        ("faults", ("rerun", "fresh"))):
        count = len(replay["suite_cases"](suite))
        left, right = check(suite, [(count + 1) // 2, count // 2], hosted=True)
        assert left.index(pair[0]) != right.index(pair[1])
        if suite == "faults":
            assert right.index("rerun_stop") < right.index("race")
            assert right.index("group_backup") > right.index("auto")
            assert right.index("group_backup") != left.index("wire")


def test_parallel_replay_rejects_incomplete_results_and_waits_for_cleanup(monkeypatch, tmp_path, capsys):
    from threading import Barrier, Event

    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    monkeypatch.delenv("RUNNER_ENVIRONMENT", raising=False)
    run = runpy.run_path(str(ROOT / "scripts/replay-console"))["run_suite"]
    barrier = Barrier(2, timeout=5)
    closed = []
    failed = Event()

    def execute(suite, names, current, services, output):
        try:
            barrier.wait()
            if suite == "g1" and "success" in names:
                raise RuntimeError("worker failed")
            if output.parent == tmp_path / "error":
                if output.name == "ci-0":
                    failed.set()
                    raise RuntimeError("controller failed")
                assert failed.wait(timeout=5)
                return names, None
            return names[:-1] + [names[0]], None
        finally:
            closed.append(output)

    monkeypatch.setitem(run.__globals__, "replay", execute)
    with pytest.raises(RuntimeError, match="worker failed"):
        run("g1", None, None, tmp_path, True)
    assert len(closed) == 2
    for seconds, count in ((None, 2), (17.2, 3)):
        root = tmp_path / str(seconds)
        root.mkdir()
        barrier = Barrier(count, timeout=5)
        closed.clear()
        with pytest.raises(ValueError, match="完成记录"):
            run("ci", None, None, root, True, scale_seconds=seconds)
        assert sorted(closed) == [root / f"ci-{i}" for i in range(count)]
    root = tmp_path / "error"
    root.mkdir()
    barrier = Barrier(3, timeout=5)
    closed.clear()
    with pytest.raises(RuntimeError, match="controller failed"):
        run("ci", None, None, root, True, scale_seconds=17.2)
    assert sorted(closed) == [root / f"ci-{i}" for i in range(3)]
    assert "PASS " not in capsys.readouterr().out


@pytest.mark.parametrize("outcome", ["peer-removed", "still-present", "daemon-error", "leftover"])
def test_parallel_replay_worker_ownership(monkeypatch, outcome):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    import replay_docker

    removed = []
    worker = "a" * 64

    def engine(action, *args, **kwargs):
        if action == "create":
            return "controller-id"
        if action == "rm":
            removed.append(args[-1])
            return args[-1]
        assert action == "ps" and "--no-trunc" in args
        if args[-1] == "id=" + worker:
            return worker if outcome == "still-present" else ""
        return "peer-id\n" + worker

    def inspect(command, **kwargs):
        if command[-1] == "peer-id":
            return subprocess.CompletedProcess(command, 0, "container:peer", "")
        if outcome == "leftover":
            return subprocess.CompletedProcess(command, 0, "container:controller-id", "")
        error = "daemon unavailable" if outcome == "daemon-error" else f"Error: No such container: {worker}"
        return subprocess.CompletedProcess(command, 1, "", error)

    monkeypatch.setattr(replay_docker, "docker", engine)
    monkeypatch.setattr(subprocess, "run", inspect)

    def close():
        with replay_docker.controller("image", "network", "client", [], {}, []):
            pass

    if outcome == "peer-removed":
        close()
    elif outcome == "leftover":
        with pytest.raises(RuntimeError, match="遗留 Worker"):
            close()
    else:
        with pytest.raises(subprocess.CalledProcessError):
            close()
    assert removed == ["controller-id"] + ([worker] if outcome == "leftover" else [])


def test_cutover_requires_complete_evidence_and_stopped_sources(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    from replay_upgrade import Switch, verify_stage

    path = tmp_path / "pending.log"
    results = [f'RESULT {json.dumps({"stage": "pending", "check": k})}\n'
               for k in ("schema", "old_admission", "blocked_cutover")]
    path.write_text("".join(results) + "OK pending\n")
    verify_stage("pending", path)
    for partial in (results[:-1], results + results[-1:], results[::-1]):
        path.write_text("".join(partial) + "OK pending\n")
        with pytest.raises(ValueError):
            verify_stage("pending", path)
    path.write_text("".join(results))
    with pytest.raises(ValueError):
        verify_stage("pending", path)

    from types import SimpleNamespace

    with pytest.raises(RuntimeError, match="停写"):
        Switch.copy(SimpleNamespace(running={"g1db": "active"}), "main", "pre", ("db",))


def test_ci_backend_requires_all_redis_and_schema_checks_and_rejects_any_skip(tmp_path):
    verify = runpy.run_path(str(ROOT / "scripts/ci_replay.py"))["verify_backend"]
    xml = tmp_path / "results.xml"
    suite = ET.Element("testsuite")
    for module, test in (
        ("test_frontend_e2e_fixture", "test_frontend_e2e_fixture_seeds_current_platform_schema_revision"),
        ("test_delivery_pipeline", "test_release_manifest_schema_revision_matches_alembic_head"),
    ):
        ET.SubElement(suite, "testcase", classname=f"backend.tests.{module}", name=test)
    for nodeid in (ROOT / "backend/tests/ci_redis_cases.txt").read_text().splitlines():
        path, test = nodeid.split("::", 1)
        ET.SubElement(suite, "testcase", classname=f"backend.tests.{Path(path).stem}", name=test)
    tree = ET.ElementTree(suite)
    tree.write(xml)
    verify(xml)

    for missing in (suite[0], suite[-1]):
        suite.remove(missing)
        tree.write(xml)
        with pytest.raises(ValueError, match="缺少必验用例"):
            verify(xml)
        suite.append(missing)

    duplicate = ET.SubElement(suite, "testcase", **suite[0].attrib)
    tree.write(xml)
    with pytest.raises(ValueError, match="重复"):
        verify(xml)
    suite.remove(duplicate)

    extra = ET.SubElement(suite, "testcase", classname="other", name="unrelated")
    ET.SubElement(extra, "skipped")
    tree.write(xml)
    with pytest.raises(ValueError, match="跳过"):
        verify(xml)


def test_ci_rejects_unassigned_parameter_and_overlapping_suites():
    ci = runpy.run_path(str(ROOT / "scripts/ci_replay.py"))
    verify = ci["verify_coverage"]
    isolated = ci["replay_cases"]() + ci["extended_cases"]()
    ordinary = "backend/tests/test_cron.py::CalendarTests::test_every_minute_across_gap[::1]"
    passed = {"backend.tests.test_cron.CalendarTests::test_every_minute_across_gap[::1]"}
    verify(passed, isolated + [ordinary])
    with pytest.raises(ValueError, match="覆盖不一致"):
        verify(passed, isolated + [ordinary, "backend/tests/test_hidden.py::test_case[mysql]"])
    with pytest.raises(ValueError, match="重叠"):
        verify(passed | {ci["junit_id"](isolated[-1])}, isolated + [ordinary])


def test_playwright_plan_requires_recognized_probe_and_sha256():
    ci = runpy.run_path(str(ROOT / "scripts/ci_playwright.py"))
    missing = ci["missing_packages"]
    assert missing(0, "All system dependencies are installed.\n") == []
    assert missing(1, "Missing system dependencies (1):\n  fonts-wqy-zenhei\n") == ["fonts-wqy-zenhei"]
    for error in ("", "Missing system dependencies (2):\n  fonts-wqy-zenhei", "Missing system dependencies (1):\n  --help"):
        with pytest.raises(RuntimeError):
            missing(1, error)

    parse = ci["archives"]
    name = "fonts-wqy-zenhei_0.9.45-8build1_all.deb"
    digest = "a" * 64
    line = f"'mirror+file:/etc/apt/apt-mirrors.txt/pool/universe/f/{name}' {name} 7863000 SHA256:{digest}"
    assert parse(line) == {name: (digest, f"universe/f/{name}")}
    for invalid in ("", line.replace("SHA256:", "MD5Sum:"), line.replace(name, "../bad.deb"), line + "\n" + line):
        with pytest.raises(ValueError):
            parse(invalid)


def test_playwright_cache_only_reuses_matching_debs_and_installs_offline(tmp_path, monkeypatch):
    ci = runpy.run_path(str(ROOT / "scripts/ci_playwright.py"))
    files = {f"{k}.deb": (hashlib.sha256(k.encode()).hexdigest(), f"main/{k}.deb") for k in ("fonts", "lib")}
    plan = json.dumps([["fonts", "lib"], files])
    cache = tmp_path / "pw-debs"
    cache.mkdir()
    (cache / "fonts.deb").write_bytes(b"fonts")
    (cache / "lib.deb").write_bytes(b"bad")  # 长度相同但内容不符
    (cache / "extra.deb").write_bytes(b"unused")
    calls = []

    def run(command, **kwargs):
        calls.append(command)
        if command[0] == "curl":
            assert command[-1] == "https://archive.ubuntu.com/ubuntu/pool/main/lib.deb"
            Path(command[command.index("--output") + 1]).write_bytes(b"lib")
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(subprocess, "run", run)
    (tmp_path / "pw-plan.json").write_text(plan)
    ci["install"](tmp_path, tmp_path / "apt.conf")
    assert len(calls) == 2 and calls[0][0] == "curl" and "--no-download" in calls[1]
    assert {p.name: p.read_bytes() for p in cache.iterdir()} == {"fonts.deb": b"fonts", "lib.deb": b"lib"}

    warm = tmp_path / "warm"
    warm.mkdir()
    cache.rename(warm / "pw-debs")
    (warm / "pw-plan.json").write_text(plan)
    calls.clear()
    ci["install"](warm, warm / "apt.conf")
    assert len(calls) == 1 and "--no-download" in calls[0]


@pytest.mark.parametrize("valid", [False, True])
def test_playwright_partial_download_requires_verified_apt_recovery(tmp_path, monkeypatch, valid):
    ci = runpy.run_path(str(ROOT / "scripts/ci_playwright.py"))
    digest = hashlib.sha256(b"package").hexdigest()
    plan = [["fonts"], {"fonts.deb": (digest, "main/fonts.deb")}]
    (tmp_path / "pw-plan.json").write_text(json.dumps(plan))
    public = tmp_path / "apt"
    public.mkdir()
    path = public / "pw-archives/fonts.deb"

    installed = []

    def run(command, **kwargs):
        if command[0] == "curl":
            path.write_bytes(b"partial")
            return subprocess.CompletedProcess(command, 28)
        assert kwargs["check"]
        assert command[command.index("-c") + 1] == str(public / "apt.conf")
        assert f"Dir::Cache::archives={path.parent}" in command
        assert path.parent.stat().st_mode & 0o777 == 0o755
        if "--download-only" in command:
            assert not path.exists()
            path.write_bytes(b"package" if valid else b"invalid")
            path.chmod(0o444)
        else:
            assert "--no-download" in command
            installed.append(path.read_bytes())

    def protected_link(*args, **kwargs):
        raise PermissionError("APT 归档只允许读取")

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr("os.link", protected_link)
    if valid:
        ci["install"](tmp_path, public / "apt.conf")
        assert installed == [b"package"]
        assert (tmp_path / "pw-debs/fonts.deb").read_bytes() == b"package"
    else:
        with pytest.raises(ValueError, match="校验失败"):
            ci["install"](tmp_path, public / "apt.conf")
        assert not installed


def test_playwright_rejects_incomplete_or_retried_runs():
    verify = runpy.run_path(str(ROOT / "scripts/ci_replay.py"))["verify_playwright"]
    case = {"expectedStatus": "passed", "results": [{"status": "passed"}]}
    browser = dict(errors=[], stats=dict(expected=1, unexpected=0, skipped=0, flaky=0),
                   suites=[{"suites": [{"specs": [{"tests": [case]}]}]}])
    verify(browser)
    for key in ("skipped", "flaky", "unexpected"):
        with pytest.raises(ValueError):
            verify(dict(browser, stats={**browser["stats"], key: 1}))
    case["results"].insert(0, {"status": "failed"})
    with pytest.raises(ValueError):
        verify(browser)


def test_grafana_dashboards_and_prometheus_alerts_reference_only_real_metrics():
    """校验 Grafana Provisioning、两张预置看板与 prometheus-alerts.yaml 仅引用 metrics.py 真实导出的指标（零幽灵指标）。"""
    exported = _exported_metric_names()
    assert len(exported) >= 35

    # 1. 校验 compose.observability.yaml 挂载 provisioning 与 dashboards 为只读
    obs_compose = yaml.safe_load(
        (ROOT / "deploy" / "observability" / "compose.observability.yaml").read_text(encoding="utf-8")
    )
    grafana_vols = obs_compose["services"]["grafana"]["volumes"]
    assert any("/etc/grafana/provisioning:ro" in v for v in grafana_vols)
    assert any("/var/lib/grafana/dashboards:ro" in v for v in grafana_vols)

    # 2. 校验 datasources.yaml 与 dashboards.yaml
    ds_cfg = yaml.safe_load(
        (ROOT / "deploy" / "observability" / "grafana" / "provisioning" / "datasources" / "datasources.yaml").read_text(
            encoding="utf-8"
        )
    )
    ds_uids = {d["uid"] for d in ds_cfg["datasources"]}
    assert {"strider-prometheus", "strider-loki"} <= ds_uids

    db_prov = yaml.safe_load(
        (ROOT / "deploy" / "observability" / "grafana" / "provisioning" / "dashboards" / "dashboards.yaml").read_text(
            encoding="utf-8"
        )
    )
    assert db_prov["providers"][0]["options"]["path"] == "/var/lib/grafana/dashboards"

    # 3. 校验全部 Grafana 看板 JSON 合法、datasource UID 匹配且每个 strider_* 指标均真实存在
    dashboards_dir = ROOT / "deploy" / "observability" / "grafana" / "dashboards"
    dashboard_files = sorted(dashboards_dir.glob("*.json"))
    assert len(dashboard_files) >= 2
    referenced_metrics: set[str] = set()
    for path in dashboard_files:
        board = json.loads(path.read_text(encoding="utf-8"))
        assert board.get("uid") and board.get("title")
        assert board.get("panels")
        for panel in board["panels"]:
            ds = panel.get("datasource") or {}
            if ds.get("uid"):
                assert ds["uid"] in ds_uids, f"{path.name} panel {panel.get('id')} unknown datasource {ds}"
            for target in panel.get("targets", []):
                expr = target.get("expr", "")
                for metric in _METRIC_NAME_RE.findall(expr):
                    referenced_metrics.add(metric)
                    assert metric in exported, f"幽灵指标 {metric} 出现在 {path.name}"

    assert "strider_retention_pruned_rows_total" in referenced_metrics
    assert "strider_business_runs_current" in referenced_metrics

    # 4. 校验 prometheus-alerts.yaml 中所有 strider_* 指标同样 100% 真实存在
    alerts_cfg = yaml.safe_load(
        (ROOT / "deploy" / "observability" / "prometheus-alerts.yaml").read_text(encoding="utf-8")
    )
    for group in alerts_cfg["groups"]:
        for rule in group["rules"]:
            expr = rule.get("expr", "")
            for metric in _METRIC_NAME_RE.findall(expr):
                assert metric in exported, f"幽灵指标 {metric} 出现在告警规则 {rule.get('alert')}"


def test_loki_production_config_has_retention_limits_and_tenant_auth():
    """Loki 必须使用仓库内显式配置，不能回落到无 retention 的镜像默认配置。"""
    compose = yaml.safe_load(
        (ROOT / "deploy" / "observability" / "compose.observability.yaml").read_text(encoding="utf-8")
    )
    loki = compose["services"]["loki"]
    assert "../observability/loki.yaml:/etc/loki/loki.yaml:ro" in loki["volumes"]
    assert any(item in {"--config.file=/etc/loki/loki.yaml", "-config.file=/etc/loki/loki.yaml"} for item in loki["command"])

    cfg = yaml.safe_load((ROOT / "deploy" / "observability" / "loki.yaml").read_text(encoding="utf-8"))
    assert cfg["auth_enabled"] is True
    assert cfg["compactor"]["retention_enabled"] is True
    limits = cfg["limits_config"]
    assert limits["retention_period"]
    assert limits["max_entries_limit_per_query"] > 0
    assert limits["max_query_series"] > 0
    assert limits["ingestion_rate_mb"] > 0

    alloy = (ROOT / "deploy" / "observability" / "alloy.river").read_text(encoding="utf-8")
    assert '"X-Scope-OrgID"' in alloy
    assert "LOKI_TENANT_ID" in alloy
    datasource = yaml.safe_load(
        (ROOT / "deploy" / "observability" / "grafana" / "provisioning" / "datasources" / "datasources.yaml").read_text(
            encoding="utf-8"
        )
    )
    loki_ds = next(item for item in datasource["datasources"] if item["uid"] == "strider-loki")
    assert loki_ds["jsonData"]["httpHeaderName1"] == "X-Scope-OrgID"
    assert "httpHeaderValue1" in loki_ds["secureJsonData"]


def test_ci_usage_counts_busy_cpu_once_and_keeps_interior_peak(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    from ci_resources import cpu_ticks, summarize

    ticks = cpu_ticks("cpu 100 20 30 800 100 2 3 10 35 5")
    assert ticks == 155
    assert summarize([(0, ticks, 2048), (0.25, 200, 5120), (0.5, 255, 1024)], 100) == {
        "seconds": 0.5, "cpu_seconds": 1.0, "peak_mib": 5.0, "samples": 3, "max_gap": 0.25,
    }
    with pytest.raises(ValueError):
        summarize([(0, ticks, 2048), (1, 0, 2048)], 100)


def test_ci_usage_covers_each_hosted_job():
    jobs = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())["jobs"]
    for job in jobs.values():
        checkout, start, *work, report = job["steps"]
        assert checkout["uses"].startswith("actions/checkout@")
        assert start["id"] == "usage" and "ci_resources.py ready" in start["run"]
        assert "ci_resources.py finish" in report["run"] and "always()" in report["if"]
        assert work


def test_redis_teardown_reaps_every_child_after_a_wait_failure(tmp_path):
    from unittest.mock import Mock
    from tests.conftest import LocalRedisInstance, _stop_redis_instances

    instances = [LocalRedisInstance(tmp_path / str(i), port=1) for i in range(3)]
    processes = [Mock() for _ in instances]

    def timeout_then_reap(*, timeout):
        assert timeout == 5 and all(p.terminate.called for p in processes)
        if not processes[1].kill.called:
            raise subprocess.TimeoutExpired("redis-server", timeout)

    for inst, proc in zip(instances, processes):
        inst.proc = proc
        proc.poll.return_value = None
    processes[0].wait.side_effect = OSError("wait failed")
    processes[1].wait.side_effect = timeout_then_reap
    with pytest.raises(OSError, match="wait failed"):
        _stop_redis_instances(instances)
    processes[1].kill.assert_called_once_with()
    processes[2].wait.assert_called_once_with(timeout=5)
    assert instances[0].proc is processes[0] and instances[1].proc is instances[2].proc is None


def test_ci_replay_staggers_large_workers_without_changing_manifest(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    from ci_replay import replay_cases, replay_parts

    names = replay_cases()
    left, right = replay_parts(names)
    assert replay_parts(names, 8.6) == [left, right]
    assert len(left) == len(right) == 140 and sorted(left + right) == sorted(names)
    assert left[0].endswith("::test_real_worker_large_settlement[100-local]")
    assert right[-1].endswith("::test_real_worker_large_settlement[1000-local]")

    left, right, rest = replay_parts(names, 11)
    assert [len(left), len(right), len(rest)] == [132, 133, 15]
    assert rest == [n for n in names if n.endswith("docker]")]
    assert sorted(left + right + rest) == sorted(names)
    assert left[0].endswith("::test_real_worker_large_settlement[100-local]")
    assert right[-1].endswith("::test_real_worker_large_settlement[1000-local]")
    assert set(left).isdisjoint(right)

    left, right = replay_parts(names, 8.6, shared_mysql=True)
    assert [len(left), len(right)] == [115, 165]
    assert sorted(left + right) == sorted(names) and set(left).isdisjoint(right)
    assert left[0].endswith("::test_real_worker_large_settlement[100-local]")
    assert right[-1].endswith("::test_real_worker_large_settlement[1000-local]")
    assert right[:15] == [n for n in names if n.endswith("docker]")]
    assert all("/test_c10_" in n or "/test_c11_" in n for n in right[15:-1])
    assert any("/test_stage5_acceptance.py::" in n for n in left)

    left, right, rest = replay_parts(names, 11, shared_mysql=True)
    assert [len(left), len(right), len(rest)] == [71, 44, 165]
    assert not any("test_stage5_acceptance.py::" in n for n in rest)
    assert "backend/tests/test_c06_mysql.py::test_background_pages_receipts_across_default_limit[50000]" in rest
    assert rest[:15] == [n for n in names if n.endswith("docker]")]
    assert all("/test_c03_execution.py::" in n for n in right)
    assert sorted(left + right + rest) == sorted(names)
    assert left[0].endswith("::test_real_worker_large_settlement[100-local]")
    assert right[-1].endswith("::test_real_worker_large_settlement[1000-local]")
    assert set(left).isdisjoint(right)


def test_ci_docker_workers_require_no_third_mysql_and_clean_up_on_failure(monkeypatch, tmp_path):
    from types import SimpleNamespace

    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    replay = runpy.run_path(str(ROOT / "scripts/replay-console"))["replay"]
    from ci_replay import replay_cases, replay_parts

    workers = replay_parts(replay_cases(), 17)[2]
    assert workers == [n for n in replay_cases() if n.endswith("docker]")]
    commands = []

    def controller(image, network, client, mounts, env, command):
        assert env["CONSOLE_C03_DOCKER_IMAGE"] == image
        assert env["CONSOLE_C03_CONTROLLER"] == client
        assert "/var/run/docker.sock:/var/run/docker.sock" in mounts
        assert not any("MYSQL" in key for key in env)
        assert command[-len(workers):] == workers
        raise RuntimeError("controller failed")

    monkeypatch.setitem(replay.__globals__, "controller", controller)
    monkeypatch.setitem(replay.__globals__, "docker", lambda *args: commands.append(args))
    with pytest.raises(RuntimeError, match="controller failed"):
        replay("ci", workers, SimpleNamespace(id="test-image"), {}, tmp_path)
    network = commands[0][-1]
    assert commands == [("network", "create", "--internal", network), ("network", "rm", network)]


@pytest.mark.parametrize("seconds, count", [(8, 2), (11, 3)])
def test_hosted_ci_keeps_socket_alive_until_last_controller_exits(monkeypatch, tmp_path, seconds, count):
    from contextlib import contextmanager
    from threading import Barrier, Event

    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    monkeypatch.setenv("RUNNER_ENVIRONMENT", "github-hosted")
    run = runpy.run_path(str(ROOT / "scripts/replay-console"))["run_suite"]
    start = Barrier(count, timeout=5)
    failed = Event()
    clients = {}
    closed = []

    @contextmanager
    def environment(suite, names, current, services, output):
        assert suite == "ci" and len(names) == 280
        try:
            yield "private", ["-v", "socket:/var/run/mysqld:ro"], dict(
                CONSOLE_C06_MYSQL_SOCKET="/var/run/mysqld/mysqld.sock",
                CONSOLE_MYSQL_PASSWORD="private", CONSOLE_TEST_USE_MYSQL="1",
            )
        finally:
            assert len(closed) == count

    def execute(suite, names, current, output, network, client, mounts, env):
        assert env["CONSOLE_C03_CONTROLLER"] == client
        assert env["CONSOLE_C06_MYSQL_SOCKET"] and mounts[-1].endswith(":ro")
        platform = any("test_stage5_acceptance.py::" in n for n in names)
        assert network == ("private" if platform else "none")
        assert ("CONSOLE_MYSQL_PASSWORD" in env) == ("CONSOLE_TEST_USE_MYSQL" in env) == platform
        clients[client] = network
        try:
            start.wait()
            if output.name == "ci-0":
                failed.set()
                raise RuntimeError("controller failed")
            assert failed.wait(timeout=5)
            return names, None
        finally:
            closed.append(client)

    monkeypatch.setitem(run.__globals__, "replay_environment", environment)
    monkeypatch.setitem(run.__globals__, "run_cases", execute)
    with pytest.raises(RuntimeError, match="controller failed"):
        run("ci", None, None, tmp_path, True, scale_seconds=seconds)
    assert len(clients) == count and list(clients.values()).count("private") == 1


def test_worker_cpu_metrics_require_a_complete_replay(monkeypatch, tmp_path, capsys):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    verify = runpy.run_path(str(ROOT / "scripts/replay-console"))["verify_results"]
    xml = tmp_path / "result.xml"
    report = ET.Element("testsuites")
    suite = ET.SubElement(report, "testsuite")
    properties = ET.SubElement(suite, "properties")
    ET.SubElement(properties, "property", name="WORKER_CPU", value='{"batch_size": 100}')
    ET.SubElement(properties, "property", name="other", value="unrelated")
    case = ET.SubElement(suite, "testcase", classname="tests.test_replay", name="test_worker", time="2.3")
    expected = "backend/tests/test_replay.py::test_worker"
    ET.ElementTree(report).write(xml)
    assert verify([expected], xml) == {expected: 2.3}
    assert capsys.readouterr().out.splitlines() == ['WORKER_CPU {"batch_size": 100}']
    ET.SubElement(case, "skipped")
    ET.ElementTree(report).write(xml)
    with pytest.raises(ValueError, match="跳过"):
        verify([expected], xml)
    assert not capsys.readouterr().out


def test_ci_replay_requires_mysql_durability_and_monitoring(monkeypatch, capsys):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    replay = runpy.run_path(str(ROOT / "scripts/replay-console"))
    wait = replay["wait_for_mysql"]
    values = ["0", "8388608", "1", "1", "1", "100663296", "0", "+00:00", "0", "134217728",
              "1024", "400", "1", "256", "NO"]
    ready_at = 90

    def docker(*args, **kwargs):
        if args[2] == "mysql":
            return "\t".join(values)
        # 在同一 shell 内模拟轮询，禁止调用本机 mysqladmin 或真实等待。
        probe = """
            n=0
            mysqladmin() { n=$((n+1)); [ "$n" = "$READY_AT" ]; }
            sleep() { [ "$1" = 1 ]; }
        """
        return subprocess.check_output(
            ["/bin/sh", *args[3:-1], probe + args[-1]], text=True, stderr=subprocess.PIPE, timeout=5,
            env={"READY_AT": str(ready_at), "PATH": "/nonexistent"},
        )

    monkeypatch.setitem(wait.__globals__, "docker", docker)
    wait("db", suite="special", runtime_label=None)
    assert not capsys.readouterr().out
    ready_at = 91
    with pytest.raises(subprocess.CalledProcessError) as failed:
        wait("db", suite="ci", runtime_label="ci-0")
    assert "独占 MySQL 未就绪" in failed.value.stderr
    ready_at = 1
    wait("db", suite="ci", runtime_label="ci-0")
    assert capsys.readouterr().out.split() == ["MYSQL_RUNTIME", "ci-0", *values]
    # 串行重放的输出目录可以任意指定，不能影响表空间校验。
    wait("db", suite="ci", runtime_label="extended")
    assert capsys.readouterr().out.split() == ["MYSQL_RUNTIME", "extended", *values]
    wait("db", suite="ci", runtime_label="")
    assert capsys.readouterr().out.split() == ["MYSQL_RUNTIME", "ci", *values]
    with pytest.raises(RuntimeError, match="实机 MySQL"):
        wait("db", suite="extended", runtime_label="result")
    for index, replacement in (
        (5, "50331648"), (10, "256"), (11, "2000"), (12, "16"), (13, "10000"),
        (14, "YES"),
    ):
        old, values[index] = values[index], replacement
        with pytest.raises(RuntimeError, match="实机 MySQL"):
            wait("db", suite="ci", runtime_label="ci")
        values[index] = old
    values[6] = "1"
    with pytest.raises(RuntimeError, match="实机 MySQL"):
        wait("db", suite="scale", runtime_label="scale")
    values[5] = "50331648"
    wait("db", suite="scale", runtime_label="scale")
    assert capsys.readouterr().out.split() == ["MYSQL_RUNTIME", "scale", *values]
    wait("db", suite="extended", runtime_label="result")
    assert capsys.readouterr().out.split() == ["MYSQL_RUNTIME", "result", *values]
    for index, replacement in enumerate(["1", "16777216", "2", "0", "0", "134217728", "0", "SYSTEM", "1", "33554432"]):
        old, values[index] = values[index], replacement
        with pytest.raises(RuntimeError, match="实机 MySQL"):
            wait("db", suite="extended", runtime_label="result")
        values[index] = old
    assert not capsys.readouterr().out

    verify = replay["verify_business_mysql"]
    values = ["1", "1", "1", "2048", "256", "YES", "NO", "16777216", "1", "0", "1357"]
    monkeypatch.setitem(verify.__globals__, "docker", lambda *args: "\t".join(values))
    verify("db", "g2-1", 2048)
    assert capsys.readouterr().out.split() == ["BUSINESS_MYSQL", "g2-1", *values]
    for index, replacement in enumerate(["2", "0", "0", "10000", "10000", "NO", "YES", "33554432", "16", "1", "0"]):
        old, values[index] = values[index], replacement
        with pytest.raises(RuntimeError, match="业务 MySQL"):
            verify("db", "g2-1", 2048)
        values[index] = old
    assert not capsys.readouterr().out


def test_ci_capacity_uses_only_full_exact_read_and_rejects_incomplete_results(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    verify = runpy.run_path(str(ROOT / "scripts/replay-console"))["verify_log"]
    path = tmp_path / "scale.log"
    rows = [
        dict(size=size, mode=mode, seconds=12.5 if (size, mode) == (100000, "exact") else 0.1, rss_kib=42)
        for size in (100000, 10000, 0) for mode in ("exact", "summary")
    ]

    def read():
        path.write_text("".join(".F11 " + json.dumps(row) + "\n" for row in rows))
        return verify("scale", "scale", path)

    assert read() == 12.5
    rows[0]["seconds"] = 0
    with pytest.raises(ValueError, match="有效计时"):
        read()
    rows.pop()
    with pytest.raises(ValueError, match="不完整"):
        read()


def test_ci_usage_separates_replay_from_job_and_aligns_samples(monkeypatch, tmp_path, capsys):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    import ci_resources

    # 构建时的峰值不能算到 280 项中。空缺的整秒不能被下一秒的读数填补。
    readings = iter([(1, 0, 9216), (1.5, 80, 4096), (3.1, 180, 3072), (3.2, 190, 3072)])
    (tmp_path / "ci.json").write_text(json.dumps([[1.2, 50, 2048], [1.8, 110, 1024], True]))

    def tick():
        value = next(readings)
        if value[0] == 3.1:
            (tmp_path / "stop").touch()
        return value

    monkeypatch.setattr(ci_resources, "snapshot", tick)
    monkeypatch.setattr(ci_resources.time, "time", lambda: 10.0)
    monkeypatch.setattr(ci_resources.time, "sleep", lambda _: None)
    monkeypatch.setattr(ci_resources.os, "sysconf", lambda _: 100)
    ci_resources.sample(tmp_path)
    report, memory = capsys.readouterr().out.splitlines()
    results = json.loads(report.removeprefix("CI_USAGE "))
    assert results["job"]["cpu_seconds"] == 1.9 and results["job"]["peak_mib"] == 9
    assert results["ci"]["complete"]
    assert results["ci"]["cpu_seconds"] == 0.6 and results["ci"]["peak_mib"] == 4
    assert memory == "CI_MEMORY_MIB 10 [9,null,3]"
    assert (tmp_path / "done").exists()


def test_ci_usage_stops_late_sampler_and_marks_failed_replay(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    import ci_resources

    clock = iter([0, 11])
    monkeypatch.setattr(ci_resources.time, "monotonic", lambda: next(clock))
    with pytest.raises(TimeoutError):
        ci_resources.wait_for_start(tmp_path)
    assert (tmp_path / "stop").exists()

    samples = iter([(2, 10, 100), (4, 30, 200)])
    monkeypatch.setattr(ci_resources, "snapshot", lambda: next(samples))
    with pytest.raises(RuntimeError, match="cleanup"):
        with ci_resources.measure_ci(tmp_path):
            raise RuntimeError("cleanup")
    assert json.loads((tmp_path / "ci.json").read_text()) == [[2, 10, 100], [4, 30, 200], False]

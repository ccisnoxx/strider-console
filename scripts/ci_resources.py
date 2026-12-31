"""托管 Linux 运行器的整机资源采样，包含 Docker 引擎、服务与 Worker。"""

import json
import os
import sys
import time
from pathlib import Path


def cpu_ticks(line):
    # guest 已计入 user/nice。idle、iowait、steal 都不是本机执行消耗。
    label, user, nice, system, idle, iowait, irq, softirq, *_ = line.split()
    if label != "cpu":
        raise ValueError("缺少整机 CPU 计数")
    return sum(map(int, (user, nice, system, irq, softirq)))


def snapshot():
    with open("/proc/stat") as stat:
        ticks = cpu_ticks(stat.readline())
    with open("/proc/meminfo") as mem:
        values = {k: int(v.split()[0]) for k, v in (line.split(":") for line in mem)
                  if k in ("MemTotal", "MemAvailable")}
    return time.monotonic(), ticks, values["MemTotal"] - values["MemAvailable"]


def summarize(samples, hz):
    start, first, _ = samples[0]
    end, last, _ = samples[-1]
    if end <= start or last < first:
        raise ValueError("资源采样时间或 CPU 计数无效")
    return {
        "seconds": round(end - start, 3),
        "cpu_seconds": round((last - first) / hz, 3),
        "peak_mib": round(max(s[2] for s in samples) / 1024, 2),
        "samples": len(samples),
        "max_gap": round(max(b[0] - a[0] for a, b in zip(samples, samples[1:])), 3),
    }


def sample(root):
    start = time.time()
    samples = [snapshot()]
    (root / "ready").touch()
    while not (root / "stop").exists():
        time.sleep(0.25)
        samples.append(snapshot())
    samples.append(snapshot())
    hz = os.sysconf("SC_CLK_TCK")
    report = {"job": summarize(samples, hz)}
    window = root / "ci.json"
    if window.exists():
        before, after = json.loads(window.read_text())
        inside = [row for row in samples if before[0] < row[0] < after[0]]
        report["ci"] = summarize([before, *inside, after], hz)
    # 便于跨运行器按秒对齐，避免把不同时间的峰值相加。
    peaks = {}
    for tick, _, kib in samples:
        second = int(start + (tick - samples[0][0]))
        peaks[second] = max(peaks.get(second, 0), round(kib / 1024))
    print("CI_USAGE", json.dumps(report))
    series = [peaks.get(i) for i in range(int(start), max(peaks) + 1)]
    print("CI_MEMORY_MIB", int(start), json.dumps(series, separators=(",", ":")), flush=True)
    (root / "done").touch()


def wait_for(path):
    deadline = time.monotonic() + 10
    while not path.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"运行器资源采样未就绪 {path.name}")
        time.sleep(0.05)


if __name__ == "__main__":
    if os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise SystemExit("仅用于 GitHub 托管运行器")
    root = Path(os.environ["RUNNER_TEMP"]) / "ci-usage"
    match sys.argv[1]:
        case "sample":
            root.mkdir(mode=0o700)
            sample(root)
        case "ready":
            wait_for(root / "ready")
        case "finish":
            (root / "stop").touch()
            wait_for(root / "done")
        case _:
            raise SystemExit("需要 sample、ready 或 finish")

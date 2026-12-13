"""归档引擎读数；吞吐量包含冷启动，资源按成员实际执行窗口采样。"""

import json
import sys
from datetime import datetime
from itertools import pairwise
from pathlib import Path


def seconds(raw):
    return datetime.fromisoformat(raw).timestamp()


def measure(case, workers):
    start, end, cpu_usec = [], [], 0
    readings = []
    for member in case["members"]:
        worker = workers.pop(member["ref"])
        assert member["finished_at"] == worker["finished_at"] and worker["exit_code"] == 0
        assert member["node"]["id"] == worker["node"]
        samples = member["samples"]
        assert all(
            t2 > t and c2 >= c and mem > 0 for (t, c, mem), (t2, c2, _) in pairwise(samples)
        )
        start.append(seconds(worker["started_at"]))
        end.append(seconds(worker["finished_at"]))
        assert start[-1] <= samples[0][0] / 1e9 < samples[-1][0] / 1e9 <= end[-1]
        cpu_usec += samples[-1][1] - samples[0][1]
        readings.extend((t, worker["ref"], mem) for t, _, mem in samples)
        readings.append((samples[-1][0] + 1, worker["ref"], 0))
        member["engine"] = worker

    # 不将各成员不同时间的峰值相加。成员末次采样后退出曲线。
    current, peak = {}, 0
    for _, key, memory in sorted(readings):
        current[key] = memory
        peak = max(peak, sum(current.values()))
    elapsed = max(end) - min(start)
    return {
        "wall_seconds": round(elapsed, 6),
        "unique_products_per_second": round(len(case["tables"]["products"]) / elapsed, 4),
        "worker_cpu_seconds": cpu_usec / 1e6,
        "sampled_concurrent_mib": round(peak / 2**20, 2),
    }


def main(root, project):
    report = json.loads((root / "observations.json").read_text())
    assert project == report["batch"]
    workers = {}
    for line in (root / "workers.txt").read_text().splitlines():
        node, cid, image, state, code, started, finished, restarts, network, *mounts = line.split()
        assert state == "exited" and restarts == "0" and image == report["image"]
        assert network == project + "_business" and sorted(mounts) == ["/cert", "/signals"]
        ref = "docker:" + cid
        assert ref not in workers
        workers[ref] = {
            "node": node,
            "ref": ref,
            "started_at": started,
            "finished_at": finished,
            "network": network,
            "mounts": mounts,
            "restarts": 0,
            "exit_code": int(code),
        }
    assert len(workers) == 18
    for m in report["failed"]["members"]:
        worker = workers.pop(m["ref"])
        assert m["finished_at"] == worker["finished_at"] and m["exit_code"] == worker["exit_code"]
        assert m["node"]["id"] == worker["node"]
        m["engine"] = worker
    report["docker"] = (root / "docker.txt").read_text().strip()
    report["sample_columns"] = ["unix_ns", "cpu_usage_usec", "memory_current_bytes"]
    for name, case in report["runs"].items():
        metrics = measure(case, workers)
        if name != "lost":
            case["metrics"] = metrics
            print(name, metrics)
    assert not workers
    (root / "result.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2])

"""在本批 Spider 到达 P05 后短暂停采；只记录身份匹配结果，不保留命令行。"""

import json
import os
import signal
import sys
import time
from pathlib import Path

root = Path("/signals")
data = json.load(sys.stdin)
rid = data["run"]
assert (root / "waiting").read_text() == rid and (root / "hold").exists()
trace = [json.loads(line) for line in (root / "trace.jsonl").read_text().splitlines()]
(ready,) = [e for e in trace if e["run_id"] == rid and e["event"] == "ready"]
pid = ready["pid"]
with os.fdopen(os.pidfd_open(pid), "rb", buffering=0) as worker:
    args = Path(f"/proc/{pid}/cmdline").read_bytes().decode()
    assert data["marker"] not in args
    parts = args.split("\0")
    start = parts.index("strider.control.worker_entry")
    assert parts[start + 1 : start + 5] == [
        "--target",
        "catalog.workers:build_delivery",
        "--run-id",
        rid,
    ]
    signal.pidfd_send_signal(worker.fileno(), signal.SIGSTOP)
    try:
        time.sleep(1.2)
    finally:
        signal.pidfd_send_signal(worker.fileno(), signal.SIGCONT)
    time.sleep(0.5)
(root / "window.json").write_text(
    json.dumps({"pid": pid, "runtime_run_id": rid, "marker_hits": 0})
)

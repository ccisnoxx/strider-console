"""只在本次 Supervisor 的 PID 空间中中断正停在 P05 的指定真实 Worker。"""

import json
import os
import signal
from pathlib import Path

root = Path("/signals")
run_id = (root / "interrupt").read_text()
if not run_id or run_id != (root / "waiting").read_text() or not (root / "hold").exists():
    raise RuntimeError("未到达本次提交屏障")
events = [json.loads(line) for line in (root / "trace.jsonl").read_text().splitlines()]
(ready,) = [e for e in events if e["run_id"] == run_id and e["event"] == "ready"]
pid = ready["pid"]
# 持有 pidfd，核对进程身份后即使原进程退出，也不会给复用 PID 的新进程发信号。
with os.fdopen(os.pidfd_open(pid), "rb", buffering=0) as worker:
    args = Path(f"/proc/{pid}/cmdline").read_bytes().decode().split("\0")
    start = args.index("strider.control.worker_entry")
    if args[start + 1 : start + 5] != ["--target", "catalog.workers:build_air", "--run-id", run_id]:
        raise RuntimeError("不是待验证的 AirSpider 实例")
    signal.pidfd_send_signal(worker.fileno(), signal.SIGKILL)
(root / "hold").unlink()
print("已中断本批 AirSpider", run_id, pid)

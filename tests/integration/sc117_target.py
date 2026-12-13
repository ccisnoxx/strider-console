"""验收专用工厂：预检仍构造真实样本；运行时只设置输出和采样屏障。"""

import os
import sys
import threading
import time
from pathlib import Path

from catalog import telemetry
from catalog.workers import build_list

MODE = os.environ.get("SC117_MODE")
ROOT = Path(os.environ["CATALOG_TRACE"]).parent


def wait(name):
    deadline = time.monotonic() + 35
    while not (ROOT / name).exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(name)
        time.sleep(0.01)


if MODE == "broken":
    print("catalog.ready", file=sys.stderr)
    print("Authorization: Bearer SC117_INVALID_MARKER")
    (ROOT / "importing").touch()
    wait("continue")
    raise ImportError("SC117_INVALID_MARKER")


def pause_sample(frame, event, arg):
    if (
        event == "call"
        and frame.f_code is telemetry._sample.__code__
        and frame.f_locals["sequence"] == 2
    ):
        (ROOT / "sampling_paused").touch()
        wait("resume_sampling")


def build(*, run_id, parameters, stop_event):
    if MODE == "normal":
        os.write(1, b"catalog.ready\n")
        os.write(2, b'{"body":"SC117_INVALID_MARKER","token":"SC117_INVALID_MARKER"}\n')
        os.write(1, b"Authorization: Bea")
        os.write(1, b"rer SC117_INVALID_MARKER\n")
        os.write(1, b"password=" + b"x" * 50000 + b"SC117_INVALID_MARKER\n")
        (ROOT / "live").touch()
        for key, count in (
            ("rotate", 17),
            ("expire", 81),
            ("fault", 24),
            ("recover", 3),
        ):
            wait(key)
            os.write(1, b"catalog.ready\n" * count)
            os.write(1, b"catalog.product P09\n" if key == "expire" else b"catalog.product P10\n")
            (ROOT / (key + "_sent")).touch()
        wait("continue")
        threading.setprofile(pause_sample)
    if MODE == "pressure":
        print("catalog.ready")
        wait("writer_stalled")
        for _ in range(2048):
            os.write(2, b"SC117_INVALID_MARKER" + b"x" * 2028 + b"\n")
        (ROOT / "flood_sent").touch()
    return build_list(run_id=run_id, parameters=parameters, stop_event=stop_event)

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from catalog.site import serve
from catalog.workers import build_list
from fixture import HISTORY, barrier, check_result, check_sample, new_id, observe, read_db, save


def run(name):
    run_id = new_id()
    with (
        TemporaryDirectory() as tmp,
        serve(fail="P07" if name == "fail" else None, slow=name == "slow") as site,
    ):
        trace = Path(tmp) / "sample.jsonl"
        os.environ.update(CATALOG_TRACE=str(trace), CATALOG_SITE=site.url)
        try:
            worker = build_list(
                run_id=run_id, parameters={"threads": 4}, stop_event=threading.Event()
            )
            with closing(worker):
                timings = {}
                with ThreadPoolExecutor(1) as pool:
                    future = pool.submit(worker.run_blocking)
                    if name == "slow":
                        try:
                            timings = barrier(site, run_id)
                        finally:
                            timings["released_at"] = time.time()
                            site.release.set()
                    future.result(timeout=60)
                actual = observe(site, trace, run_id)
                actual.update(result=worker.result.to_dict(), **timings)
                save(f"SC-101-{name}", actual)
                check_sample(actual, name)
                check_result(actual, name)
                return actual
        finally:
            del os.environ["CATALOG_TRACE"], os.environ["CATALOG_SITE"]


def main():
    history = read_db(HISTORY)
    first = run("first")
    second = run("second")
    reread = {HISTORY: read_db(HISTORY), first["runtime_run_id"]: read_db(first["runtime_run_id"])}
    save("SC-101-after-second", reread)
    assert first["queue_id"] != second["queue_id"]
    assert reread[first["runtime_run_id"]] == first["db"] and reread[HISTORY] == history
    run("fail")
    run("slow")
    print("SC-101 PASS", flush=True)

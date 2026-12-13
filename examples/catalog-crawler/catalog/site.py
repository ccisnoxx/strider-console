"""仅监听回环地址。屏障在写入事务内到达，由测试观察者放行。"""

import json
import re
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

PRODUCTS = json.loads(Path(__file__).with_name("products.json").read_text())


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # 只记录结构化轨迹，不留原请求。

    def do_GET(self):
        match = re.fullmatch(r"/(run_[a-f0-9-]+)/(P\d{2})", self.path)
        if not match or match[2] not in PRODUCTS:
            self.send_error(404)
            return
        run_id, key = match.groups()
        status = 503 if key == self.server.fail else 200
        self.server.requests.append((run_id, key, status))
        if signals := self.server.signals:
            with (signals / "requests.jsonl").open("a") as stream:
                stream.write(json.dumps([run_id, key, status]) + "\n")
        product = "P11" if self.server.wrong_key and key == "P10" else key
        data = {"product_key": product, "price_cents": PRODUCTS[key]} if status == 200 else {}
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        match = re.fullmatch(r"/(run_[a-f0-9-]+)/P05", self.path)
        if not match:
            self.send_error(404)
            return
        if (signals := self.server.signals) and (signals / "hold").exists():
            (signals / "waiting").write_text(match[1])
            deadline = time.monotonic() + 15
            while (signals / "hold").exists():
                if time.monotonic() >= deadline:
                    self.send_error(504)
                    return
                time.sleep(0.02)
        if self.server.slow:
            self.server.waiting_run = match[1]
            self.server.arrived.set()
            if not self.server.release.wait(15):
                self.send_error(504)
                return
        self.send_response(204)
        self.end_headers()


@contextmanager
def serve(*, fail=None, slow=False, wrong_key=False, signals=None):
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.fail, server.slow = fail, slow
        server.wrong_key = wrong_key
        server.requests = []
        server.signals = signals
        server.arrived = threading.Event()
        server.release = threading.Event()
        server.url = f"http://127.0.0.1:{server.server_port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.release.set()
            server.shutdown()
            thread.join()

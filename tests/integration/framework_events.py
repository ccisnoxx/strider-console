"""独立 HTTPS 入口与样本站点。故障限于本批请求的到达和应答边界。"""

import json
import os
import threading
import time
from http.server import ThreadingHTTPServer
from pathlib import Path

from catalog.site import Handler
from flask import request
from redis import Redis
from strider.control import RedisRunStore, create_docker_worker_app
from werkzeug.serving import make_server

ROOT = Path("/signals")
store = RedisRunStore(Redis(host="control", decode_responses=True), os.environ["C1_PREFIX"])
app = create_docker_worker_app(store)


@app.before_request
def interrupt():
    if (ROOT / "offline").exists() and request.get_json()["event"] == "heartbeat":
        (ROOT / "missed").touch()
        return "", 503


@app.after_request
def ack(response):
    if request.get_json()["event"] == "terminal" and (ROOT / "drop-ack").exists():
        if response.status_code == 204:
            # 先保存首次落库的正文，避免驱动端直到重试后才读到“首份”回执。
            first = store.get(request.get_json()["run_id"]).terminal_receipt
            (ROOT / "first.json").write_text(json.dumps(first))
            (ROOT / "accepted").touch()
            response.status_code = 503
        elif response.status_code == 200:
            (ROOT / "duplicate").touch()
    return response


class Site(Handler):
    def do_GET(self):
        # 两名消费者各领取一条后，驱动先读取 Redis 真实租约再放行站点。
        deadline = time.monotonic() + 20
        while (ROOT / "hold-requests").exists():
            if time.monotonic() >= deadline:
                self.send_error(504)
                return
            time.sleep(0.05)
        self.server.wrong_key = (ROOT / "wrong").exists()
        super().do_GET()


if __name__ == "__main__":
    site = ThreadingHTTPServer(("0.0.0.0", 8080), Site)
    site.signals, site.requests, site.fail, site.slow = ROOT, [], False, False
    threading.Thread(target=site.serve_forever, daemon=True).start()
    server = make_server(
        "0.0.0.0", 8443, app, threaded=True, ssl_context=("/cert/tls.crt", "/private/tls.key")
    )
    Path("/tmp/running").touch()
    server.serve_forever()

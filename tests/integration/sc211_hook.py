"""SC-211 回环接收端：首个交付异常返回 503，保存每次请求的真实顺序。"""

import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

root = Path("/receipts")
receipts = root / "requests.jsonl"


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        assert (
            self.path == "/alerts"
            and self.headers["Content-Type"] == "application/json"
        )
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert self.headers["Idempotency-Key"] == body["event_id"]
        code = 503 if not receipts.exists() else 204
        with receipts.open("a") as stream:
            stream.write(json.dumps({"http": code, **body}) + "\n")
        self.send_response(code)
        self.end_headers()


with HTTPServer(("127.0.0.1", 8091), Receiver) as server:
    (root / "ready").touch()
    server.serve_forever()

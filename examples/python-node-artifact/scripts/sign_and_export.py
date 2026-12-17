#!/usr/bin/env python3
"""Python + Node.js Helper + 产物验收 + 轻量 Telemetry SDK 示例脚本。"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

from strider_console.telemetry import TelemetryEmitter, TelemetryIdentity


def _load_params() -> dict:
    params_file = os.environ.get("STRIDER_PARAMS_FILE")
    if not params_file:
        raise RuntimeError("缺少 STRIDER_PARAMS_FILE")
    return json.loads(Path(params_file).read_text(encoding="utf-8"))


def _sign_via_node(helper_path: Path, requests: list[dict]) -> list[str]:
    ndjson_in = "\n".join(json.dumps(req, separators=(",", ":")) for req in requests) + "\n"
    proc = subprocess.run(
        ["node", str(helper_path)],
        input=ndjson_in,
        capture_output=True,
        text=True,
        timeout=15.0,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"node_helper_failed:{proc.returncode}")
    signatures: list[str] = []
    for line in proc.stdout.splitlines():
        if not line.strip():
            continue
        resp = json.loads(line)
        if not resp.get("ok") or not isinstance(resp.get("signature"), str):
            raise RuntimeError("node_helper_bad_response")
        signatures.append(resp["signature"])
    if len(signatures) != len(requests):
        raise RuntimeError("node_helper_count_mismatch")
    return signatures


def main() -> int:
    params = _load_params()
    biz_date = str(params["biz_date"])
    limit = int(params["limit"])

    art_dir = os.environ.get("STRIDER_ARTIFACT_DIR")
    if not art_dir:
        raise RuntimeError("缺少 STRIDER_ARTIFACT_DIR")

    emitter = TelemetryEmitter(TelemetryIdentity.from_env())
    emitter.emit_script_metric(stage="sign_prepare", stage_status="running", processed=0)

    helper_path = Path(__file__).resolve().parent.parent / "node" / "sign_helper.mjs"
    reqs = [{"id": idx, "sku_id": f"SKU-{idx:04d}", "biz_date": biz_date} for idx in range(1, limit + 1)]
    signatures = _sign_via_node(helper_path, reqs)

    out_file = Path(art_dir) / "out" / biz_date / "items.jsonl"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    with out_file.open("w", encoding="utf-8") as fh:
        for req, sig in zip(reqs, signatures):
            row = {"sku_id": req["sku_id"], "biz_date": biz_date, "signature": sig}
            fh.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
            written += 1

    emitter.emit_script_metric(
        stage="finalize",
        stage_status="ok",
        processed=len(reqs),
        written=written,
        errors=0,
        last_progress_at=time.time(),
        custom={"js_sign_calls": len(reqs)},
        artifact_reports=[{"id": "signed_items", "reported_records": written}],
    )
    emitter.end_metrics()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

// 最小长驻 NDJSON Node.js 签名 Helper：协议输出走 stdout，诊断信息走 stderr。
import crypto from "node:crypto";
import readline from "node:readline";

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });

rl.on("line", (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  try {
    const req = JSON.parse(trimmed);
    const payload = `${req.sku_id ?? ""}:${req.biz_date ?? ""}`;
    const signature = crypto.createHash("sha256").update(payload).digest("hex").slice(0, 16);
    process.stdout.write(JSON.stringify({ ok: true, id: req.id ?? null, signature }) + "\n");
  } catch (err) {
    process.stderr.write(`[node] invalid_request: ${err?.name || "Error"}\n`);
    process.stdout.write(JSON.stringify({ ok: false, error: "invalid_json" }) + "\n");
  }
});

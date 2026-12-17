// strider-console 标准 Node.js Helper 宿主：
// 严格执行行定界 NDJSON 协议（stdout 仅输出协议帧，stderr 输出诊断信息），
// 顺序处理请求，禁止在协议响应中回传原始请求参数或未脱敏凭据。
import path from "node:path";
import { pathToFileURL } from "node:url";

const MAX_FRAME_BYTES = Math.min(
  4 * 1024 * 1024,
  Math.max(1024, Number.parseInt(process.env.STRIDER_NODE_HELPER_MAX_FRAME_BYTES || "1048576", 10) || 1048576),
);

const SAFE_CODE_RE = /^[A-Za-z0-9_.-]{1,64}$/;
const SECRET_RE = /(?:[a-zA-Z][a-zA-Z0-9+.-]*:\/\/\S+|(?:Proxy-)?Authorization\s*:\s*(?:(?:Bearer|Basic|Digest|Token)\s+)?\S+|Cookie\s*:\s*[^\s;]+(?:\s*;\s*[A-Za-z0-9_.-]+=[^\s;]+)*|(?:Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{4,}|eyJ[A-Za-z0-9_-]{10,}(?:\.[A-Za-z0-9_-]*)*|[A-Za-z0-9_.-]*(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|credential|cookie|dsn)[A-Za-z0-9_.-]*\s*[:=]\s*(?:"(?:\\.|[^"])*"|'(?:\\.|[^'])*'|\S+)|\b[0-9a-fA-F]{32,}\b|\b(?=[A-Za-z0-9_-]{32,}\b)(?=.*[A-Za-z])(?=.*\d)[A-Za-z0-9_-]{32,}\b)/gi;

function sanitizeMsg(raw) {
  let text = "";
  try {
    text = typeof raw === "string" ? raw : String(raw ?? "");
  } catch {
    text = "handler_error";
  }
  const normalized = text.replace(/[\r\n]+/g, " ").replace(/\s+/g, " ").trim();
  const redacted = normalized.replace(SECRET_RE, "[redacted]");
  return redacted.slice(0, 200) || "handler_error";
}

function safeErrorCode(raw) {
  try {
    const candidate = typeof raw === "string" ? raw : "";
    if (SAFE_CODE_RE.test(candidate)) return candidate;
  } catch {
    // ignore
  }
  return "handler_error";
}

function safeJsonParse(line) {
  return JSON.parse(line, (key, value) => {
    if (key === "__proto__" || key === "constructor" || key === "prototype") {
      return undefined;
    }
    return value;
  });
}

const handlerArg = process.argv[2];
if (!handlerArg) {
  process.stderr.write("missing_handler_module_path\n");
  process.exit(2);
}

let handlers = null;
try {
  const mod = await import(pathToFileURL(path.resolve(handlerArg)).href);
  const candidate = mod.handlers ?? mod.default;
  if (!candidate || typeof candidate !== "object") {
    throw new TypeError("handler module must export 'handlers' object");
  }
  handlers = candidate;
} catch (err) {
  process.stderr.write(`load_handler_failed:${safeErrorCode(err?.name)}\n`);
  process.exit(3);
}

function writeFrame(obj) {
  const line = JSON.stringify(obj) + "\n";
  if (Buffer.byteLength(line, "utf8") > MAX_FRAME_BYTES) {
    const fallback = JSON.stringify({
      id: obj.id ?? null,
      ok: false,
      error_code: "response_too_large",
      message: "response exceeded max_frame_bytes",
    }) + "\n";
    process.stdout.write(fallback);
    return;
  }
  process.stdout.write(line);
}

async function handleLine(rawLine) {
  const trimmed = rawLine.trim();
  if (!trimmed) return;
  let req;
  try {
    req = safeJsonParse(trimmed);
  } catch {
    process.stderr.write("invalid_request_json\n");
    writeFrame({ id: null, ok: false, error_code: "invalid_json", message: "invalid request json" });
    return;
  }
  if (
    !req ||
    typeof req !== "object" ||
    Array.isArray(req) ||
    !Number.isInteger(req.id) ||
    req.id < 1 ||
    typeof req.method !== "string"
  ) {
    writeFrame({
      id: Number.isInteger(req?.id) ? req.id : null,
      ok: false,
      error_code: "invalid_request",
      message: "invalid request envelope",
    });
    return;
  }
  const fn = Object.prototype.hasOwnProperty.call(handlers, req.method)
    ? handlers[req.method]
    : null;
  if (typeof fn !== "function") {
    writeFrame({
      id: req.id,
      ok: false,
      error_code: "method_not_found",
      message: `unknown method: ${safeErrorCode(req.method)}`,
    });
    return;
  }
  const params = req.params === undefined ? {} : req.params;
  if (!params || typeof params !== "object" || Array.isArray(params)) {
    writeFrame({
      id: req.id,
      ok: false,
      error_code: "invalid_params",
      message: "params must be a JSON object",
    });
    return;
  }
  try {
    const result = await fn(params);
    writeFrame({ id: req.id, ok: true, result: result === undefined ? null : result });
  } catch (err) {
    const code = safeErrorCode(err?.code) !== "handler_error"
      ? safeErrorCode(err?.code)
      : safeErrorCode(err?.name);
    process.stderr.write(`handler_error method=${safeErrorCode(req.method)} error=${code}\n`);
    writeFrame({
      id: req.id,
      ok: false,
      error_code: code,
      message: sanitizeMsg(err?.message ?? code),
    });
  }
}

// 增量 chunk 缓冲：先按长度判超限，再单次合并并释放大数组引用，杜绝 O(N^2) 拷贝放大
let chunks = [];
let bufferedBytes = 0;
let queue = Promise.resolve();

function enqueueLine(line) {
  queue = queue
    .then(() => handleLine(line))
    .catch(() => {
      process.stderr.write("internal_host_error\n");
      process.exit(5);
    });
}

process.stdin.on("data", (chunk) => {
  let offset = 0;
  while (offset < chunk.length) {
    const nlIdx = chunk.indexOf(0x0a, offset);
    if (nlIdx === -1) {
      const rem = chunk.subarray(offset);
      if (bufferedBytes + rem.length > MAX_FRAME_BYTES) {
        process.stderr.write("request_frame_too_large\n");
        process.exit(4);
      }
      chunks.push(Buffer.from(rem));
      bufferedBytes += rem.length;
      return;
    }
    const piece = chunk.subarray(offset, nlIdx);
    if (bufferedBytes + piece.length > MAX_FRAME_BYTES) {
      process.stderr.write("request_frame_too_large\n");
      process.exit(4);
    }
    const frameBuf = chunks.length
      ? Buffer.concat([...chunks, piece], bufferedBytes + piece.length)
      : piece;
    chunks = [];
    bufferedBytes = 0;
    enqueueLine(frameBuf.toString("utf8"));
    offset = nlIdx + 1;
  }
});

process.stdin.on("end", () => {
  if (bufferedBytes > 0 && bufferedBytes <= MAX_FRAME_BYTES) {
    const frameBuf = Buffer.concat(chunks, bufferedBytes);
    chunks = [];
    bufferedBytes = 0;
    enqueueLine(frameBuf.toString("utf8"));
  }
  queue.finally(() => process.exit(0));
});

for (const sig of ["SIGTERM", "SIGINT"]) {
  process.on(sig, () => {
    process.exit(0);
  });
}

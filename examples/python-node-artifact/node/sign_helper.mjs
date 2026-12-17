// 标准 Node.js Helper 处理模块（由 strider_console.runners.NodeHelperClient 托管驱动）。
import crypto from "node:crypto";

export const handlers = {
  sign({ sku_id, biz_date }) {
    const payload = `${sku_id ?? ""}:${biz_date ?? ""}`;
    const signature = crypto.createHash("sha256").update(payload).digest("hex").slice(0, 16);
    return { signature };
  },
};

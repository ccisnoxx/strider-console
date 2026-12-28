<script setup lang="ts">
import { computed } from 'vue'
import { formatEtaText } from '../api/monitoring'
import { utc, type Detail } from '../api/runs'

const props = defineProps<{ run: Detail }>()
const batch = computed(() => props.run.batch_monitor)
const counts = computed(() => batch.value?.confirmed ? batch.value.settlement : null)
const retained = computed(() => batch.value?.retained ?? (!batch.value?.confirmed ? batch.value?.settlement : null))
const biz = computed(() => props.run.business_summary)
const missing: Record<string, string> = {
  no_opening: '缺少本次开批决定，无法区分未到期与已开批。',
  invalid_opening: '开批记录不完整，无法确认批次身份。',
  closer_missing: '已找到关批记录，缺少执行者的关批确认。',
  no_matching_close: '未取得同批同代的关批回执。',
  missing_schema: '批次证据表或必要字段缺失。',
  invalid_outcome: '关批计数不一致。',
  unavailable: '批次证据暂不可读。',
  binding_mismatch: '协调器或任务源与原部署不符。',
  runner_missing: '缺少同代执行回执，或回执报告结算缺口。',
  receipt_mismatch: '批次记录与执行回执不一致。',
  dispatch_pending: '仍有派发或任务节点待处理。',
  dispatch_missing: '无法确认任务派发库存。',
  output_conflict: '未到期的运行出现了业务写入证据。',
  output_unverified: '尚未核实所有目标端均无业务写入。',
  execution_unverified: '无法确认本轮未执行任务。',
  unsupported_upstream_diagnostics: '当前框架未提供批次诊断。',
}
const outcome = computed(() => {
  const b = batch.value
  const c = counts.value
  if (props.run.exit_status === 'NOT_STARTED') return '未启动'
  if (b?.missing) return '待核对'
  if (b?.origin === 'not_due') return b.confirmed ? '未到期' : '等待核验'
  if (!c) return b?.batch_id ? '等待关批核验' : '等待开批决定'
  if (!c.total) return '空批已关'
  if (!c.failed) return '正常关批'
  return c.succeeded ? '部分失败' : '全部失败'
})
</script>

<template>
  <section aria-label="批次监控" class="batch-monitor">
    <header class="run-row">
      <h3>批次监控</h3>
      <span v-if="batch" class="muted mono">协调器 {{ batch.coordinator }} / {{ batch.batch_name }}</span>
    </header>
    <div class="run-note">
      <div class="batch-line">
        <strong v-if="batch?.batch_id" class="mono">批次 #{{ batch.batch_id }} · 第 {{ batch.batch_epoch }} 代</strong>
        <span v-if="batch?.batch_id" class="badge">{{ batch.origin === 'new' ? '本次新开' : '接管原批' }}</span>
        <b
          class="status"
          :data-state="counts ? (counts.failed ? 'failed' : 'succeeded') : 'unobserved'"
          :class="{ stale: batch?.missing }"
        >
          {{ outcome }}
        </b>
      </div>
      <p v-if="batch?.missing" class="stale">{{ missing[batch.missing] ?? '批次证据不足。' }} 结算未知。</p>
      <p v-else-if="batch?.origin === 'not_due' && batch.confirmed" class="muted">协调器未开启新批次，本次不计为空批。</p>
      <template v-else-if="counts">
        <p class="mono">
          已结算 {{ counts.done }} / {{ counts.total }} 条任务　成功 {{ counts.succeeded }} · 失败 {{ counts.failed }}
        </p>
        <span class="muted">
          {{ batch?.closed_by === 'peer' ? '其他执行者关批' : '本次执行关批' }} · 同批同代回执已核对
        </span>
      </template>
      <p v-if="retained" class="muted">
        待核对记录 {{ retained.done ?? '未知' }} / {{ retained.total ?? '未知' }} 条任务
        · 成功 {{ retained.succeeded ?? '未知' }} · 失败 {{ retained.failed ?? '未知' }}
      </p>
      <div v-if="biz" class="biz-timeliness" aria-label="批次时效分析">
        <span>
          有效速率：<b class="mono">{{ biz.effective_rate_per_min !== null ? `${biz.effective_rate_per_min} 条/分` : '—' }}</b>
        </span>
        <span>
          最后进展：<b class="mono">{{ biz.last_progress_at ? `${utc(biz.last_progress_at)} UTC` : '—' }}</b>
        </span>
        <span :class="{ stale: biz.eta_status === 'stalled' || biz.overrun_risk }">
          时效评估：<b>{{ formatEtaText(biz) }}</b>
        </span>
        <span v-if="biz.overrun_risk" class="badge warn">预计超出 SLA</span>
        <span v-if="biz.slowest_parser" class="muted mono">
          最慢解析器：{{ biz.slowest_parser.name }} ({{ biz.slowest_parser.avg_latency_ms }} ms)
        </span>
      </div>
    </div>
  </section>
</template>

<style scoped>
.batch-monitor { margin-bottom: 18px; }
.batch-monitor .run-row { margin-bottom: 10px; gap: 4px 12px; font-size: 13px; }
.batch-monitor h3 { margin: 0; }
.batch-line { display: flex; align-items: center; flex-wrap: wrap; gap: 6px 14px; }
.batch-line strong { font-size: 16px; overflow-wrap: anywhere; color: var(--text-primary); }
.batch-line .status { font-size: 14px; }
.batch-monitor p { font-variant-numeric: tabular-nums; }
.batch-monitor .muted { font-size: 13px; overflow-wrap: anywhere; }
.biz-timeliness {
  margin-top: 10px;
  padding-top: 8px;
  border-top: 1px dashed var(--border-subtle);
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px 14px;
  font-size: 12.5px;
  color: var(--text-secondary);
}
.biz-timeliness b { color: var(--text-primary); font-weight: 560; }
</style>

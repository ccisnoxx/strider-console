<script setup lang="ts">
import { computed } from 'vue'
import { formatEtaText } from '../api/monitoring'
import { utc, type Detail } from '../api/runs'

const props = defineProps<{ run: Detail }>()
const monitor = computed(() => props.run.task_monitor)
const biz = computed(() => props.run.business_summary)
// 同一读数不重复归档，使用这份证据的记录时间，不拿页面刷新时间充当采样时间。
const recordedAt = computed(
  () =>
    props.run.events
      .filter(event => event.source === 'assessment' && event.owner_epoch === props.run.owner_epoch)
      .at(-1)?.observed_at,
)
const stock = computed(() => monitor.value?.stock)
const settled = computed(() => monitor.value?.confirmed ? monitor.value.settlement : null)
const retained = computed(() => monitor.value?.retained ?? (!monitor.value?.confirmed ? monitor.value?.settlement : null))
const result = computed(() => props.run.run_result)
const queue = computed(() => props.run.inventory?.queue)
const missing: Record<string, string> = {
  missing_schema: '缺少任务结算表或必要字段',
  no_run_receipts: '未找到本轮结算凭据',
  runner_missing: '缺少同代 Runner 的完整结算回执',
  receipt_mismatch: '历史不完整或与执行回执不一致',
  invalid_outcome: '留存凭据含异常状态',
  binding_mismatch: '任务源与运行快照不符',
  unavailable: '任务源暂不可读',
  dispatch_pending: '仍有派发或任务节点待处理',
  dispatch_missing: '无法确认任务派发库存',
  stock_missing: '无法核实任务源库存',
  unsupported_upstream_diagnostics: '当前框架未提供任务诊断',
}
</script>

<template>
  <section aria-label="任务监控" class="task-monitor">
    <div class="run-row">
      <h3>任务监控</h3>
      <span class="muted" v-if="run.exit_status === 'NOT_STARTED'">未启动</span>
      <span class="muted mono" v-else-if="recordedAt">
        {{ run.exit_status === 'VERIFIED' ? '退出后快照' : '观测快照' }} · {{ utc(recordedAt) }} UTC
      </span>
    </div>
    <div class="task-counts">
      <div>
        <span class="tc-label">任务源库存 · 全部运行</span>
        <strong>{{ stock?.total ?? '未知' }}<small v-if="stock"> 条任务</small></strong>
        <template v-if="stock">
          <span>待领取 {{ stock.todo ?? '未知' }} · 处理中 {{ stock.doing ?? '未知' }}</span>
          <span>成功 {{ stock.succeeded }} · 失败 {{ stock.failed }}</span>
        </template>
        <span v-else-if="monitor?.stock_missing" class="stale">
          {{ monitor.stock_missing === 'missing_schema' ? '缺少任务源表或字段' : '未取得源库存' }}
        </span>
      </div>
      <div>
        <span class="tc-label">本轮已结算 · 含失败</span>
        <strong>{{ settled?.done ?? '未知' }}<small v-if="settled"> 条任务</small></strong>
        <template v-if="settled">
          <span>成功 {{ settled.succeeded }} · 失败 {{ settled.failed }}</span>
          <span>与同代执行回执一致</span>
        </template>
        <span v-else-if="run.exit_status === 'VERIFIED'" class="stale">
          {{ missing[monitor?.missing ?? ''] ?? '结算证据不足' }}
        </span>
        <span v-else-if="run.exit_status !== 'NOT_STARTED'">等待本轮结算凭据</span>
        <span v-if="retained">待核对记录 {{ retained.done ?? '未知' }} 条（失败 {{ retained.failed ?? '未知' }}）</span>
        <span v-if="monitor?.missing && result?.source_failed">执行回执记录失败 {{ result.source_failed }} 条</span>
      </div>
      <div>
        <span class="tc-label">本轮请求</span>
        <template v-if="result">
          <strong>{{ result.succeeded ?? '未知' }}<small> 成功</small></strong>
          <span>死信 {{ result.dead ?? '未知' }} · 待核对 {{ result.uncertain ?? '未知' }}</span>
        </template>
        <template v-else-if="queue && run.exit_status === 'PENDING'">
          <strong>{{ queue.processing }}<small> 处理中</small></strong>
          <span>就绪 {{ queue.ready }} · 延迟 {{ queue.delayed }}</span>
        </template>
        <strong v-else>未知</strong>
      </div>
    </div>
    <div v-if="biz" class="task-timeliness" aria-label="任务时效分析">
      <span>
        有效处理速率：<b class="mono">{{ biz.effective_rate_per_min !== null ? `${biz.effective_rate_per_min} 条/分` : '—' }}</b>
      </span>
      <span>
        最后有进度时间：<b class="mono">{{ biz.last_progress_at ? `${utc(biz.last_progress_at)} UTC` : '—' }}</b>
      </span>
      <span :class="{ stale: biz.eta_status === 'stalled' || biz.overrun_risk }">
        预计完成：<b>{{ formatEtaText(biz) }}</b>
      </span>
      <span v-if="biz.overrun_risk" class="badge warn">预计超出 SLA</span>
      <span v-if="biz.slowest_parser" class="muted mono">
        最慢解析器：{{ biz.slowest_parser.name }} ({{ biz.slowest_parser.avg_latency_ms }} ms)
      </span>
    </div>
  </section>
</template>

<style scoped>
.task-monitor { margin-bottom: 18px; }
.task-monitor .run-row { margin-bottom: 10px; flex-wrap: wrap; gap: 4px; }
.task-monitor h3 { margin: 0; }
.task-counts {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
  border-radius: var(--radius-control);
  padding: 14px 0;
}
.task-counts > div {
  display: grid;
  align-content: start;
  gap: 4px;
  padding: 0 16px;
  font-size: 13px;
  color: var(--text-secondary);
}
.task-counts > div + div { border-left: 1px solid var(--border-subtle); }
.tc-label { color: var(--text-muted); font-size: 12px; font-weight: 560; }
.task-counts strong {
  font-size: 21px;
  line-height: 1.4;
  color: var(--text-primary);
  font-family: var(--font-mono);
  font-variant-numeric: tabular-nums;
}
.task-counts small { font-size: 13px; font-weight: 500; color: var(--text-muted); font-family: var(--font-sans); }
.task-timeliness {
  margin-top: 8px;
  padding: 9px 14px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px 14px;
  font-size: 12.5px;
  color: var(--text-secondary);
}
.task-timeliness b { color: var(--text-primary); font-weight: 560; }
@media (max-width: 820px) {
  .task-counts { grid-template-columns: 1fr; padding: 0 14px; }
  .task-counts > div { grid-template-columns: 1fr auto; align-items: center; padding: 10px 0; }
  .task-counts > div + div { border-left: none; border-top: 1px solid var(--border-subtle); }
  .task-counts strong { font-size: 17px; }
  .task-counts span:not(:first-child) { grid-column: 1 / -1; }
}
</style>

<script setup lang="ts">
import { computed } from 'vue'
import type { Detail } from '../api/runs'

const props = defineProps<{ run: Detail }>()
const batch = computed(() => props.run.batch_monitor)
const counts = computed(() => batch.value?.settlement)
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
}
const outcome = computed(() => {
  const b = batch.value
  const c = counts.value
  if (props.run.exit_status === 'NOT_STARTED') return '未启动'
  if (b?.missing) return '待核对'
  if (b?.origin === 'not_due') return '未到期'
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
      <p v-if="batch?.missing" class="stale">{{ missing[batch.missing] }} 结算未知。</p>
      <p v-else-if="batch?.origin === 'not_due'" class="muted">协调器未开启新批次，本次不计为空批。</p>
      <template v-else-if="counts">
        <p class="mono">
          已结算 {{ counts.done }} / {{ counts.total }} 条任务　成功 {{ counts.succeeded }} · 失败 {{ counts.failed }}
        </p>
        <span class="muted">
          {{ batch?.closed_by === 'peer' ? '其他执行者关批' : '本次执行关批' }} · 同批同代回执已核对
        </span>
      </template>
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
</style>

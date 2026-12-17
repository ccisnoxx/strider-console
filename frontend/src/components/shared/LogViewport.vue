<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref } from 'vue'
import { ElButton } from 'element-plus'
import { Pause, Play } from 'lucide-vue-next'
import { message } from '../../api'
import { readLogs, type Detail, type LogCapability, type LogEvent, type PermanentLogGap } from '../../api/runs'

// 父视图按执行和代次重建此组件。仅在整页读取成功后推进游标。
const props = defineProps<{
  run: Detail
  executionId?: string
  ownerEpoch?: number | null
  logCapabilities?: LogCapability
}>()

const effectiveExecutionId = computed(() => props.executionId ?? props.run.execution_id)
const effectiveOwnerEpoch = computed(() =>
  props.ownerEpoch !== undefined ? props.ownerEpoch : props.run.owner_epoch,
)
const effectiveLogCap = computed(() => props.logCapabilities ?? props.run.capabilities?.logs)

const records = ref<LogEvent[]>([])
const metric = ref<Extract<LogEvent, { type: 'metric' }>>()
const scriptMetric = ref<Extract<LogEvent, { type: 'script_metric' }>>()
const lastMetricAt = ref<number | null>(null)
const nowSec = ref(Date.now() / 1000)
const closed = ref(false)
const sourceEnded = ref(false)
const ingestionComplete = ref(true)
const historyComplete = ref<boolean | null>(null)
const ingestionWaiting = ref(false)
const confirmedSeq = ref<number | null>(null)
const highestSeenSeq = ref<number | null>(null)
const paused = ref(false)
const error = ref('')
const trimmed = ref(false)
const cursorLabel = ref<string>()
const output = ref<HTMLElement>()
// 仅持久累计真实/不可恢复缺口事实；暂时性摄取延迟（loki_ingestion_incomplete）绝不计入永久缺口。
const logGapCounts = ref<Record<string, number>>({})
const metricGapCounts = ref<Record<string, number>>({})
const permanentGapDetails = ref<PermanentLogGap[]>([])
const seenPermanentKeys = new Set<string>()
let cursor: string | undefined
let timer: number
let clockTimer: number
let sequence = 0
let ingestionRetryAttempt = 0

const METRIC_GAP_REASONS = new Set(['metrics_missing', 'metrics_interrupted', 'metrics_unavailable'])
const PERMANENT_LOG_GAP_REASONS = new Set([
  'write_failed',
  'backpressure',
  'line_too_long',
  'expired',
  'collector_interrupted',
  'metrics_missing',
  'metrics_interrupted',
])
const TRANSIENT_INGESTION_GAPS = new Set(['loki_ingestion_incomplete'])
const TRANSIENT_TRANSPORT_GAPS = new Set([
  'loki_unavailable',
  'remote_proxy_unavailable',
  'remote_logs_unavailable',
  'unavailable',
])
const METRIC_STALE_SEC = 30

const gaps: Record<string, string> = {
  unavailable: '日志目录不可读',
  collector_interrupted: '采集器中断',
  collector_reattached: '节点重启后已重新关联采集位置',
  expired: '早期日志已轮转',
  write_failed: '日志写入失败',
  backpressure: '缓冲区积压',
  line_too_long: '日志行过长',
  metrics_missing: '指标缺样',
  metrics_interrupted: '指标中断',
  metrics_unavailable: '指标不可读',
  remote_logs_unconfigured: 'Docker 远程节点尚未接入日志存储或节点代理',
  remote_logs_unavailable: '远程节点尚未落盘或暂未同步到中央日志目录',
  remote_proxy_unavailable: '受控节点日志代理暂不可达',
  loki_unavailable: 'Loki 历史日志服务暂不可达',
  loki_ingestion_incomplete: '历史日志仍在异步补采入库，暂未封口',
  worker_image_mismatch: '容器实际镜像与发布物不符',
  logs_unconfigured: '平台未配置日志目录',
}

const modeLabels: Record<string, string> = {
  local_journal: '本地日志卷',
  central_journal: '中央共享日志',
  node_proxy: '受控节点代理',
  loki: 'Loki 集中检索',
  unconfigured: '未接入',
}

// 维度 1：传输状态（区分暂时补采等待、用户手动暂停与真实传输中断）
type TransportState = 'unconfigured' | 'waiting' | 'streaming' | 'catching_up' | 'paused' | 'unreachable' | 'closed'

const transportState = computed<TransportState>(() => {
  if (effectiveLogCap.value && !effectiveLogCap.value.available) return 'unconfigured'
  if (closed.value) return 'closed'
  if (error.value) return 'unreachable'
  if (paused.value) return 'paused'
  if (ingestionWaiting.value) return 'catching_up'
  if (records.value.length > 0) return 'streaming'
  return 'waiting'
})

const transportLabels: Record<TransportState, string> = {
  unconfigured: '未配置采集',
  waiting: '等待首条日志',
  streaming: '跟随中',
  catching_up: '补采等待中',
  paused: '已暂停',
  unreachable: '传输中断',
  closed: '已封口',
}

// 维度 2：数据完整性（独立于传输状态，暂时摄取延迟补齐后自动恢复为完整，永久缺失长期保留）
type CompletenessState = 'complete' | 'catching_up' | 'log_gaps' | 'metric_gaps' | 'log_and_metric_gaps'

const hasHistoryIncomplete = computed(() => closed.value && historyComplete.value === false)
const hasPermanentLogGaps = computed(() =>
  permanentGapDetails.value.some((pg) => !METRIC_GAP_REASONS.has(pg.reason)),
)
const hasPermanentMetricGaps = computed(() =>
  permanentGapDetails.value.some((pg) => METRIC_GAP_REASONS.has(pg.reason)),
)
const hasLogGaps = computed(
  () => Object.keys(logGapCounts.value).length > 0 || hasPermanentLogGaps.value || hasHistoryIncomplete.value,
)
const hasMetricGaps = computed(() => Object.keys(metricGapCounts.value).length > 0 || hasPermanentMetricGaps.value)
const hasAnyGap = computed(() => hasLogGaps.value || hasMetricGaps.value)

const completenessState = computed<CompletenessState>(() => {
  if (hasLogGaps.value && hasMetricGaps.value) return 'log_and_metric_gaps'
  if (hasLogGaps.value) return 'log_gaps'
  if (hasMetricGaps.value) return 'metric_gaps'
  if (ingestionWaiting.value || (!closed.value && !ingestionComplete.value)) return 'catching_up'
  return 'complete'
})

const completenessLabels: Record<CompletenessState, string> = {
  complete: '数据完整',
  catching_up: '摄取补齐中',
  log_gaps: '日志存在缺口',
  metric_gaps: '指标缺样/中断',
  log_and_metric_gaps: '日志与指标均存在缺口',
}

const gapSummaryEntries = computed(() => {
  const merged: Record<string, number> = {}
  for (const [k, v] of Object.entries(logGapCounts.value)) merged[k] = (merged[k] ?? 0) + v
  for (const [k, v] of Object.entries(metricGapCounts.value)) merged[k] = (merged[k] ?? 0) + v
  return Object.entries(merged)
    .filter(([, count]) => count > 0)
    .map(([reason, count]) => ({
      reason,
      label: gaps[reason] ?? reason,
      count,
    }))
})

// 维度 3：指标新鲜度
const metricAgeSec = computed(() => {
  if (lastMetricAt.value === null) return null
  return Math.max(0, Math.floor(nowSec.value - lastMetricAt.value))
})

const metricStale = computed(() => {
  if (lastMetricAt.value === null || closed.value) return false
  return metricAgeSec.value !== null && metricAgeSec.value > METRIC_STALE_SEC
})

const metricFreshnessLabel = computed(() => {
  if (lastMetricAt.value === null) return ''
  const stamp = new Date(lastMetricAt.value * 1000).toISOString().slice(11, 19) + ' UTC'
  if (closed.value) return `终态末次采样 ${stamp}`
  if (metricStale.value) return `采样已过期（${metricAgeSec.value}s 前 · ${stamp}）`
  return `最后采样 ${stamp}`
})

function isPermanentGapEvent(event: Extract<LogEvent, { type: 'gap' }>): boolean {
  if (event.permanent === true) return true
  if (event.permanent === false) return false
  return PERMANENT_LOG_GAP_REASONS.has(event.reason)
}

function recordPermanentRange(detail: PermanentLogGap, uniqueKey?: string): boolean {
  const hasSeq = detail.from_seq !== undefined || detail.to_seq !== undefined
  const key = hasSeq
    ? `seq:${detail.reason}:${detail.from_seq ?? ''}:${detail.to_seq ?? ''}`
    : (uniqueKey ?? `anon:${detail.reason}:${permanentGapDetails.value.length}`)
  if (seenPermanentKeys.has(key)) {
    if (hasSeq) {
      const idx = permanentGapDetails.value.findIndex(
        (item) =>
          item.reason === detail.reason &&
          item.from_seq === detail.from_seq &&
          item.to_seq === detail.to_seq,
      )
      if (idx >= 0 && detail.count > permanentGapDetails.value[idx].count) {
        const next = [...permanentGapDetails.value]
        next[idx] = { ...next[idx], count: detail.count }
        permanentGapDetails.value = next
      }
    }
    return false
  }
  seenPermanentKeys.add(key)
  permanentGapDetails.value = [...permanentGapDetails.value, detail]
  return true
}

function recordGap(reason: string, metricsLost = false) {
  if (TRANSIENT_INGESTION_GAPS.has(reason)) {
    return
  }
  if (METRIC_GAP_REASONS.has(reason)) {
    metricGapCounts.value = {
      ...metricGapCounts.value,
      [reason]: (metricGapCounts.value[reason] ?? 0) + 1,
    }
    return
  }
  logGapCounts.value = {
    ...logGapCounts.value,
    [reason]: (logGapCounts.value[reason] ?? 0) + 1,
  }
  if (metricsLost) {
    metricGapCounts.value = {
      ...metricGapCounts.value,
      metrics_missing: (metricGapCounts.value.metrics_missing ?? 0) + 1,
    }
  }
}

function formatScriptMetricLine(item: Extract<LogEvent, { type: 'script_metric' }>) {
  const parts = [`脚本采样 #${item.sample}`]
  if (item.stage) parts.push(item.stage_status ? `阶段 ${item.stage}（${item.stage_status}）` : `阶段 ${item.stage}`)
  if (item.processed !== undefined) parts.push(`已处理 ${item.processed}`)
  if (item.written !== undefined) parts.push(`已写入 ${item.written}`)
  if (item.errors !== undefined) parts.push(`错误 ${item.errors}`)
  if (item.custom && Object.keys(item.custom).length) {
    parts.push(Object.entries(item.custom).map(([k, v]) => `${k}=${v}`).join(' '))
  }
  return parts.join(' · ')
}

function formatFields(fields?: Record<string, string | number | boolean>) {
  if (!fields) return ''
  return Object.entries(fields).map(([k, v]) => `${k}=${v}`).join(' ')
}

function formatTime(item: LogEvent) {
  if (item.source_ts) return item.source_ts.slice(11, 23) + ' UTC'
  if (item.at) return new Date(item.at * 1000).toISOString().slice(11, 23) + ' UTC'
  return ''
}

function timeTooltip(item: LogEvent) {
  const parts: string[] = []
  if (item.source_ts) parts.push(`源时间 ${item.source_ts}`)
  if (item.observed_at) parts.push(`采集时间 ${new Date(item.observed_at * 1000).toISOString()}`)
  return parts.join(' / ') || undefined
}

function pause() {
  sequence++
  clearTimeout(timer)
  ingestionWaiting.value = false
  paused.value = true
}

function resumeFollow() {
  ingestionRetryAttempt = 0
  follow()
}

async function follow() {
  if (!effectiveOwnerEpoch.value) return
  if (effectiveLogCap.value && !effectiveLogCap.value.available) {
    paused.value = true
    return
  }
  paused.value = false
  error.value = ''
  const current = ++sequence
  try {
    const page = await readLogs(props.run, cursor, {
      execution_id: effectiveExecutionId.value,
      owner_epoch: effectiveOwnerEpoch.value,
    })
    if (current !== sequence) return
    const box = output.value
    const atBottom = !box || box.scrollHeight - box.scrollTop - box.clientHeight < 20
    const pageSeqlessPermRecorded: Record<string, number> = {}
    for (const event of page.events) {
      records.value.push(event)
      if (event.type === 'metric') {
        metric.value = event
        lastMetricAt.value = event.observed_at ?? event.at ?? Date.now() / 1000
      } else if (event.type === 'script_metric') {
        scriptMetric.value = event
        lastMetricAt.value = event.observed_at ?? event.at ?? Date.now() / 1000
      } else if (event.type === 'gap') {
        if (isPermanentGapEvent(event)) {
          const fromSeq = event.lost_seq_from ?? event.seq
          const toSeq = event.lost_seq_to ?? event.seq
          const defaultCount =
            fromSeq !== undefined && toSeq !== undefined && toSeq >= fromSeq ? toSeq - fromSeq + 1 : 1
          const hasSeq = fromSeq !== undefined || toSeq !== undefined
          recordPermanentRange(
            {
              reason: event.reason,
              from_seq: fromSeq,
              to_seq: toSeq,
              count: event.count ?? defaultCount,
            },
            hasSeq ? undefined : `cur:${event.cursor}`,
          )
          if (!hasSeq) {
            pageSeqlessPermRecorded[event.reason] = (pageSeqlessPermRecorded[event.reason] ?? 0) + 1
          }
          if (event.metrics_lost && !METRIC_GAP_REASONS.has(event.reason)) {
            recordGap('metrics_missing')
          }
        } else {
          recordGap(event.reason, Boolean(event.metrics_lost))
        }
      }
    }
    if (page.permanent_gaps?.length) {
      const seqlessSeenInSummary: Record<string, number> = {}
      for (const pg of page.permanent_gaps) {
        const hasSeq = pg.from_seq !== undefined || pg.to_seq !== undefined
        if (!hasSeq) {
          const seen = (seqlessSeenInSummary[pg.reason] ?? 0) + 1
          seqlessSeenInSummary[pg.reason] = seen
          if (seen <= (pageSeqlessPermRecorded[pg.reason] ?? 0)) {
            continue
          }
        }
        recordPermanentRange(pg)
      }
    }
    if (records.value.length > 500) {
      records.value = records.value.slice(-500)
      trimmed.value = true
    }
    cursor = page.next_cursor ?? undefined
    cursorLabel.value = cursor
    closed.value = page.closed
    const isTransientTransport = Boolean(page.gap && TRANSIENT_TRANSPORT_GAPS.has(page.gap))
    if (!(isTransientTransport && page.events.length === 0)) {
      if (page.source_ended !== undefined) sourceEnded.value = page.source_ended
      if (page.ingestion_complete !== undefined) {
        ingestionComplete.value = page.ingestion_complete
      } else if (!page.gap) {
        ingestionComplete.value = true
      }
      if (page.history_complete !== undefined) {
        historyComplete.value = page.history_complete
      } else if (!page.gap) {
        historyComplete.value = null
      }
    }
    if (page.confirmed_seq !== undefined) confirmedSeq.value = page.confirmed_seq
    if (page.highest_seen_seq !== undefined) highestSeenSeq.value = page.highest_seen_seq

    if (page.gap && TRANSIENT_INGESTION_GAPS.has(page.gap)) {
      // 暂时性摄取延迟：保持等待态并自动退避重试，绝不写入永久缺口也不误置手动暂停。
      ingestionWaiting.value = true
      ingestionComplete.value = false
      const delayMs = Math.min(8000, 1000 * Math.pow(2, ingestionRetryAttempt))
      ingestionRetryAttempt = Math.min(ingestionRetryAttempt + 1, 4)
      timer = window.setTimeout(follow, delayMs)
    } else if (isTransientTransport && page.gap) {
      // 后端存储/代理暂时不可达属于传输层中断，不应污染永久数据完整性状态。
      ingestionWaiting.value = false
      ingestionRetryAttempt = 0
      error.value = gaps[page.gap] ?? page.gap
      pause()
    } else if (page.gap) {
      ingestionWaiting.value = false
      ingestionRetryAttempt = 0
      recordGap(page.gap)
      error.value = gaps[page.gap] ?? page.gap
      pause()
    } else {
      ingestionWaiting.value = false
      ingestionRetryAttempt = 0
      if (!page.closed) {
        timer = window.setTimeout(follow, page.events.length ? 250 : 1500)
      }
    }
    if (atBottom && box) {
      await nextTick()
      box.scrollTop = box.scrollHeight
    }
  } catch (e) {
    if (current !== sequence) return
    ingestionWaiting.value = false
    error.value = message(e)
    pause()
  }
}

onMounted(() => {
  clockTimer = window.setInterval(() => {
    nowSec.value = Date.now() / 1000
  }, 5000)
  follow()
})
onUnmounted(() => {
  window.clearInterval(clockTimer)
  pause()
})
</script>

<template>
  <div v-if="run.capabilities || effectiveLogCap" class="log-cap-bar">
    <span v-if="run.capabilities">执行后端 <code>{{ run.capabilities.execution_backend }}</code></span>
    <span v-if="effectiveLogCap">日志采集 <strong>{{ modeLabels[effectiveLogCap.mode] ?? effectiveLogCap.mode }}</strong></span>
    <span v-if="cursorLabel">游标 <code>{{ cursorLabel }}</code></span>
  </div>

  <p v-if="effectiveLogCap && !effectiveLogCap.available" class="warning">
    {{ (effectiveLogCap.reason && gaps[effectiveLogCap.reason]) ?? '当前后端未接入日志与即时指标采集。' }}
  </p>
  <p v-else-if="!effectiveOwnerEpoch" class="muted">尚无已观测的 Owner 代次，不能读取实例日志。</p>

  <template v-else>
    <div class="run-row log-header">
      <div class="log-meta-group">
        <code>{{ effectiveExecutionId }} · Owner {{ effectiveOwnerEpoch }}</code>
        <span class="log-state-pill" :data-log-state="transportState">
          {{ transportLabels[transportState] }}
        </span>
        <span class="log-completeness-pill" :data-completeness="completenessState">
          {{ completenessLabels[completenessState] }}
        </span>
      </div>
      <div class="log-controls">
        <span v-if="closed && !hasAnyGap" class="badge ok">正常封口</span>
        <span v-else-if="closed && hasAnyGap" class="badge warn">已封口 · 存在缺口</span>
        <ElButton v-else-if="paused" size="small" type="primary" @click="resumeFollow">
          <Play :size="14" />继续跟随
        </ElButton>
        <ElButton v-else size="small" @click="pause">
          <Pause :size="14" />暂停跟随
        </ElButton>
      </div>
    </div>

    <p v-if="error" role="alert">{{ error }}</p>
    <p v-if="ingestionWaiting && !paused && !error && !closed" class="warning" role="status">
      <template v-if="sourceEnded">源实例已结束，</template>历史日志库仍在异步补齐入库，正在自动退避重试…<template
        v-if="confirmedSeq !== null && highestSeenSeq !== null && highestSeenSeq > confirmedSeq"
      >（已连续确认至 seq #{{ confirmedSeq }}，已见最高 seq #{{ highestSeenSeq }}）</template>
    </p>
    <p v-else-if="!ingestionComplete && (paused || error) && !closed" class="warning" role="status">
      <template v-if="sourceEnded">源实例已结束，但</template>历史日志库尚未补齐入库（当前已停止自动重试，可点击「继续跟随」恢复补采）<template
        v-if="confirmedSeq !== null && highestSeenSeq !== null && highestSeenSeq > confirmedSeq"
      >（已连续确认至 seq #{{ confirmedSeq }}，已见最高 seq #{{ highestSeenSeq }}）</template>
    </p>
    <div v-if="gapSummaryEntries.length || permanentGapDetails.length || hasHistoryIncomplete" class="log-gap-summary" role="status">
      <strong>完整性提示：</strong>
      <span v-for="entry in gapSummaryEntries" :key="entry.reason" class="log-gap-chip">
        {{ entry.label }} ×{{ entry.count }}
      </span>
      <span
        v-for="(pg, idx) in permanentGapDetails"
        :key="`perm-${idx}`"
        class="log-gap-chip permanent"
      >
        永久缺失 {{ gaps[pg.reason] ?? pg.reason }}<template v-if="pg.from_seq !== undefined">
          （seq {{ pg.from_seq }}<template v-if="pg.to_seq !== undefined && pg.to_seq !== pg.from_seq">–{{ pg.to_seq }}</template>）
        </template>
      </span>
      <span
        v-if="hasHistoryIncomplete && !gapSummaryEntries.length && !permanentGapDetails.length"
        class="log-gap-chip permanent"
      >
        早期页面存在永久日志缺口（历史不完整）
      </span>
    </div>

    <div v-if="metric" class="log-metric-strip" :class="{ stale: metricStale }">
      <span>采样 <b>#{{ metric.sample }}</b></span>
      <span>成功 <b>{{ metric.succeeded }}</b></span>
      <span>失败 <b>{{ metric.failed }}</b></span>
      <span>成功率 <b>{{ metric.success_ratio === null ? '—' : (100 * metric.success_ratio).toFixed(1) + '%' }}</b></span>
      <span>就绪 <b>{{ metric.ready }}</b></span>
      <span>处理中 <b>{{ metric.processing ?? '—' }}</b></span>
      <span>待写 <b>{{ metric.sink_pending ?? '—' }}</b></span>
      <span>待投事件 <b>{{ metric.events_pending ?? '—' }}</b></span>
      <template v-if="metric.custom && Object.keys(metric.custom).length">
        <span v-for="(val, key) in metric.custom" :key="key">{{ key }} <b>{{ val }}</b></span>
      </template>
      <span v-if="metricFreshnessLabel" class="metric-freshness" :class="{ expired: metricStale }">
        {{ metricFreshnessLabel }}<template v-if="hasMetricGaps">（含缺样/中断）</template>
      </span>
    </div>

    <div v-else-if="scriptMetric" class="log-metric-strip" :class="{ stale: metricStale }">
      <span>脚本采样 <b>#{{ scriptMetric.sample }}</b></span>
      <span v-if="scriptMetric.stage">
        阶段 <b>{{ scriptMetric.stage }}<template v-if="scriptMetric.stage_status"> ({{ scriptMetric.stage_status }})</template></b>
      </span>
      <span v-if="scriptMetric.processed !== undefined">已处理 <b>{{ scriptMetric.processed }}</b></span>
      <span v-if="scriptMetric.written !== undefined">已写入 <b>{{ scriptMetric.written }}</b></span>
      <span v-if="scriptMetric.errors !== undefined">错误 <b>{{ scriptMetric.errors }}</b></span>
      <template v-if="scriptMetric.custom && Object.keys(scriptMetric.custom).length">
        <span v-for="(val, key) in scriptMetric.custom" :key="key">{{ key }} <b>{{ val }}</b></span>
      </template>
      <span v-if="metricFreshnessLabel" class="metric-freshness" :class="{ expired: metricStale }">
        {{ metricFreshnessLabel }}<template v-if="hasMetricGaps">（含缺样/中断）</template>
      </span>
    </div>

    <p v-if="trimmed" class="muted" style="margin-top: 8px; font-size: 12.5px">
      此窗口仅保留最近 500 条（完整性缺口摘要保持累计）。重新打开此页签可从最早保留段读取。
    </p>

    <div ref="output" class="log-lines" role="log" aria-label="实例日志（UTC）" tabindex="0">
      <div v-if="!records.length" class="muted">暂无日志记录</div>
      <div v-for="item in records" :key="item.cursor" :data-type="item.type">
        <time v-if="formatTime(item)" :title="timeTooltip(item)">{{ formatTime(item) }}</time>
        <span v-if="item.type === 'log'">
          {{ item.stream }} <template v-if="item.level">[{{ item.level }}] </template><template v-if="item.component">{{ item.component }} </template>{{ item.message }}<template v-if="item.fields"> {{ formatFields(item.fields) }}</template>
        </span>
        <span v-else-if="item.type === 'metric'">
          采样 #{{ item.sample }} · 成功 {{ item.succeeded }} · 失败 {{ item.failed }} · 就绪 {{ item.ready }}
        </span>
        <span v-else-if="item.type === 'script_metric'">
          {{ formatScriptMetricLine(item) }}
        </span>
        <span v-else-if="item.type === 'gap'">
          <template v-if="item.permanent">永久缺口</template><template v-else>缺口</template> · {{ gaps[item.reason] ?? item.reason }}
          {{ item.count ?? '' }}<template v-if="item.lost_seq_from !== undefined">（seq {{ item.lost_seq_from }}<template v-if="item.lost_seq_to !== undefined && item.lost_seq_to !== item.lost_seq_from">–{{ item.lost_seq_to }}</template>）</template>{{ item.exit_code !== undefined ? `（退出码 ${item.exit_code}）` : '' }}{{ item.metrics_lost ? '（含指标）' : '' }}
        </span>
        <span v-else>日志结束</span>
      </div>
    </div>
  </template>
</template>

<style scoped>
.log-cap-bar {
  display: flex;
  flex-wrap: wrap;
  gap: 8px 18px;
  font-size: 12.5px;
  color: var(--text-muted);
  margin-bottom: 12px;
}
.log-cap-bar strong { color: var(--text-primary); font-weight: 560; }
.log-meta-group {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
}
.log-controls {
  display: flex;
  align-items: center;
  gap: 8px;
}
.log-metric-strip {
  display: flex;
  flex-wrap: wrap;
  gap: 8px 16px;
  padding: 10px 13px;
  margin-top: 10px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
  font-size: 12.5px;
  color: var(--text-muted);
}
.log-metric-strip b {
  font-family: var(--font-mono);
  color: var(--text-primary);
  font-weight: 600;
}
.log-metric-strip.stale {
  border-color: rgba(245, 158, 11, 0.45);
}
.metric-freshness {
  margin-left: auto;
  font-size: 12px;
  color: var(--text-muted);
}
.metric-freshness.expired {
  color: #f59e0b;
  font-weight: 560;
}
.log-completeness-pill {
  display: inline-flex;
  align-items: center;
  padding: 2px 9px;
  border-radius: 999px;
  font-size: 12px;
  font-weight: 540;
  border: 1px solid var(--border-subtle);
  background: var(--surface-inset);
  color: var(--text-muted);
}
.log-completeness-pill[data-completeness='complete'] {
  color: #34d399;
  border-color: rgba(52, 211, 153, 0.35);
}
.log-completeness-pill[data-completeness='catching_up'] {
  color: #60a5fa;
  border-color: rgba(96, 165, 250, 0.4);
  background: rgba(96, 165, 250, 0.1);
}
.log-completeness-pill[data-completeness='log_gaps'],
.log-completeness-pill[data-completeness='metric_gaps'],
.log-completeness-pill[data-completeness='log_and_metric_gaps'] {
  color: #f59e0b;
  border-color: rgba(245, 158, 11, 0.45);
  background: rgba(245, 158, 11, 0.1);
}
.log-gap-summary {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px 10px;
  margin-top: 8px;
  padding: 8px 12px;
  border-radius: var(--radius-control);
  border: 1px solid rgba(245, 158, 11, 0.4);
  background: rgba(245, 158, 11, 0.08);
  font-size: 12.5px;
  color: #fbbf24;
}
.log-gap-chip {
  padding: 1px 7px;
  border-radius: 6px;
  background: rgba(245, 158, 11, 0.14);
}
.badge.warn {
  color: #fbbf24;
  border-color: rgba(245, 158, 11, 0.45);
  background: rgba(245, 158, 11, 0.12);
}
</style>

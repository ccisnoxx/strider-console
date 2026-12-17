<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref, watch } from 'vue'
import { ElButton } from 'element-plus'
import {
  Activity,
  AlertTriangle,
  BarChart3,
  Clock,
  ExternalLink,
  Layers,
  RefreshCw,
  ShieldAlert,
} from 'lucide-vue-next'
import { message, type Detail } from '../api'
import {
  formatDuration,
  formatEtaText,
  formatRatio,
  getFieldTrend,
  getMonitoringOverview,
  stageAnomalyLabels,
  stageLabels,
  type CustomMetricSeries,
  type FieldQualitySummaryItem,
  type FieldTrendResponse,
  type MonitoringOverview,
  type MonitoringWindow,
} from '../api/monitoring'
import { states, utc, verdicts } from '../api/runs'
import TrendChart, { type ChartMarker, type ChartSeries } from '../components/shared/TrendChart.vue'
import AnomalyDrilldown from '../components/AnomalyDrilldown.vue'

const props = defineProps<{ scope: Detail }>()
const emit = defineEmits<{
  'open-run': [id: string]
  'open-jobs': []
}>()

type ViewTab = 'requests' | 'output' | 'fields' | 'progress'

const windows: { key: MonitoringWindow; label: string }[] = [
  { key: '24h', label: '近 24 小时' },
  { key: '7d', label: '近 7 天' },
  { key: '30d', label: '近 30 天' },
]

const jobId = ref('')
const windowRange = ref<MonitoringWindow>('7d')
const view = ref<ViewTab>('requests')
const data = ref<MonitoringOverview>()
const loading = ref(false)
const error = ref('')

const selectedRunId = ref<string>()
const selectedOutputIdx = ref<number | null>(null)
const selectedField = ref<FieldQualitySummaryItem>()
const fieldTrend = ref<FieldTrendResponse>()
const fieldLoading = ref(false)
const fieldError = ref('')
const drilldownEl = ref<HTMLElement>()

let overviewSeq = 0
let fieldSeq = 0
let disposed = false

function shortLabel(iso: string): string {
  return iso.slice(5, 16).replace('T', ' ')
}

function controlLabel(status: string | null): string {
  if (!status) return '未知'
  return states[status as keyof typeof states] ?? status
}

function clearSelectedField() {
  fieldSeq++
  selectedField.value = undefined
  fieldTrend.value = undefined
  fieldLoading.value = false
  fieldError.value = ''
}

function verdictLabel(status: string): string {
  return verdicts[status as keyof typeof verdicts] ?? status
}

async function loadOverview() {
  if (disposed) return
  const cur = ++overviewSeq
  loading.value = true
  error.value = ''
  try {
    const res = await getMonitoringOverview(
      { projectId: props.scope.project_id, environment: props.scope.environment },
      { jobId: jobId.value || undefined, window: windowRange.value },
    )
    if (disposed || cur !== overviewSeq) return
    data.value = res
    selectedOutputIdx.value = res.output_series.length ? res.output_series.length - 1 : null
    if (selectedField.value) {
      const still = res.field_quality_summary.find(
        f =>
          f.target_name === selectedField.value!.target_name &&
          f.field_name === selectedField.value!.field_name &&
          f.stage === selectedField.value!.stage &&
          f.job_id === selectedField.value!.job_id,
      )
      if (still) {
        selectedField.value = still
        loadFieldTrend(still)
      } else {
        clearSelectedField()
      }
    }
  } catch (e) {
    if (disposed || cur !== overviewSeq) return
    error.value = message(e)
  } finally {
    if (!disposed && cur === overviewSeq) loading.value = false
  }
}

async function loadFieldTrend(item: FieldQualitySummaryItem) {
  selectedField.value = item
  const cur = ++fieldSeq
  fieldLoading.value = true
  fieldError.value = ''
  try {
    const res = await getFieldTrend(
      { projectId: props.scope.project_id, environment: props.scope.environment },
      {
        target: item.target_name,
        field: item.field_name,
        jobId: jobId.value || item.job_id,
        stage: item.stage,
        window: windowRange.value,
      },
    )
    if (disposed || cur !== fieldSeq) return
    fieldTrend.value = res
  } catch (e) {
    if (disposed || cur !== fieldSeq) return
    fieldError.value = message(e)
    fieldTrend.value = undefined
  } finally {
    if (!disposed && cur === fieldSeq) fieldLoading.value = false
  }
}

async function openDrilldown(runId: string) {
  selectedRunId.value = runId
  await nextTick()
  drilldownEl.value?.scrollIntoView({ behavior: 'smooth', block: 'nearest' })
}

function buildReleaseMarkers(runIds: string[]): ChartMarker[] {
  const markers = data.value?.release_markers ?? []
  if (!markers.length || !runIds.length) return []
  const indexByRun = new Map<string, number>()
  runIds.forEach((id, idx) => indexByRun.set(id, idx))
  const out: ChartMarker[] = []
  for (const m of markers) {
    const idx = indexByRun.get(m.crawl_run_id)
    if (idx !== undefined) {
      const label = jobId.value ? m.to_release_id : `${m.job_label}:${m.to_release_id}`
      out.push({ index: idx, label })
    }
  }
  return out
}

const completenessBadge = computed(() => {
  const counts = data.value?.completeness_counts ?? {}
  if ((counts.unavailable ?? 0) > 0) {
    return { tone: 'warn', text: `遥测摘要不可用（${counts.unavailable} 次运行）` }
  }
  if ((counts.partial_gaps ?? 0) > 0) {
    return { tone: 'warn', text: `部分遥测缺口（${counts.partial_gaps} 次运行）` }
  }
  if ((counts.complete ?? 0) > 0) {
    const suffix = (counts.not_instrumented ?? 0) > 0 ? ` · 另有 ${counts.not_instrumented} 次未接入脚本` : ''
    return { tone: 'ok', text: `完整业务遥测（${counts.complete} 次运行${suffix}）` }
  }
  if ((counts.not_instrumented ?? 0) > 0 && !(counts.legacy_only ?? 0)) {
    return { tone: '', text: `未接入业务遥测（${counts.not_instrumented} 次脚本运行）` }
  }
  if ((counts.legacy_only ?? 0) > 0) {
    return { tone: 'info', text: `存量兼容汇总（${counts.legacy_only} 次运行）` }
  }
  return { tone: '', text: '暂无遥测样本' }
})

const reqPoints = computed(() => data.value?.request_parse_series ?? [])
const reqLabels = computed(() => reqPoints.value.map(p => shortLabel(p.started_at)))
const reqMarkers = computed(() => buildReleaseMarkers(reqPoints.value.map(p => p.crawl_run_id)))

const reqThroughputSeries = computed<ChartSeries[]>(() => [
  {
    key: 'succeeded',
    label: '请求成功',
    color: 'var(--status-ok)',
    values: reqPoints.value.map(p => p.requests_succeeded),
  },
  {
    key: 'failed',
    label: '请求失败/死信',
    color: 'var(--status-danger)',
    values: reqPoints.value.map(p => p.requests_failed),
  },
  {
    key: 'parse_errors',
    label: '解析异常',
    color: 'var(--status-warn)',
    values: reqPoints.value.map(p => p.parse_errors),
  },
])

const reqRatioSeries = computed<ChartSeries[]>(() => [
  {
    key: 'success_ratio',
    label: '请求成功率',
    color: 'var(--status-info)',
    values: reqPoints.value.map(p => p.success_ratio),
  },
])

const hasLatencyData = computed(() =>
  reqPoints.value.some(p => p.avg_latency_ms !== null || p.p95_latency_ms !== null),
)

const reqLatencySeries = computed<ChartSeries[]>(() => [
  {
    key: 'avg_latency',
    label: '平均耗时',
    color: 'var(--accent-link)',
    values: reqPoints.value.map(p => p.avg_latency_ms),
  },
  {
    key: 'p95_latency',
    label: 'P95 耗时',
    color: 'var(--status-warn)',
    values: reqPoints.value.map(p => p.p95_latency_ms),
  },
])

const outPoints = computed(() => data.value?.output_series ?? [])
const outLabels = computed(() => outPoints.value.map(p => shortLabel(p.started_at)))
const outMarkers = computed(() => buildReleaseMarkers(outPoints.value.map(p => p.crawl_run_id)))

const outputFunnelSeries = computed<ChartSeries[]>(() => [
  {
    key: 'committed',
    label: '权威已提交',
    color: 'var(--status-ok)',
    values: outPoints.value.map(p => p.items_committed),
  },
  {
    key: 'validated',
    label: '校验通过',
    color: 'var(--status-info)',
    values: outPoints.value.map(p => p.items_validated),
  },
  {
    key: 'extracted',
    label: '提取条数',
    color: 'var(--status-neutral)',
    values: outPoints.value.map(p => p.items_extracted),
  },
  {
    key: 'failed',
    label: '提交失败',
    color: 'var(--status-danger)',
    values: outPoints.value.map(p => p.items_failed),
  },
])

const activeOutputPoint = computed(() => {
  if (!outPoints.value.length) return undefined
  const idx = selectedOutputIdx.value ?? outPoints.value.length - 1
  return outPoints.value[idx] ?? outPoints.value[outPoints.value.length - 1]
})

const fieldSummary = computed(() => data.value?.field_quality_summary ?? [])
const anomalousFieldCount = computed(() => fieldSummary.value.filter(f => f.is_anomalous).length)

const fieldTrendLabels = computed(() =>
  (fieldTrend.value?.points ?? []).map(p => shortLabel(p.started_at)),
)
const fieldTrendSeries = computed<ChartSeries[]>(() => [
  {
    key: 'valid_ratio',
    label: '有效率',
    color: 'var(--status-ok)',
    values: (fieldTrend.value?.points ?? []).map(p => p.valid_ratio),
  },
])

const progressItems = computed(() => data.value?.progress_board ?? [])

const customMetricGroups = computed(() => {
  const groups = new Map<string, CustomMetricSeries[]>()
  for (const cm of data.value?.custom_metrics ?? []) {
    const key = cm.group || '业务指标'
    const list = groups.get(key) ?? []
    list.push(cm)
    groups.set(key, list)
  }
  return Array.from(groups.entries())
})

function onSelectRequestPoint(idx: number) {
  const p = reqPoints.value[idx]
  if (p) openDrilldown(p.crawl_run_id)
}

function onSelectOutputPoint(idx: number) {
  selectedOutputIdx.value = idx
  const p = outPoints.value[idx]
  if (p) openDrilldown(p.crawl_run_id)
}

function onSelectFieldTrendPoint(idx: number) {
  const p = fieldTrend.value?.points[idx]
  if (p) openDrilldown(p.crawl_run_id)
}

function onSelectCustomMetricPoint(cm: CustomMetricSeries, idx: number) {
  const p = cm.points[idx]
  if (p) openDrilldown(p.crawl_run_id)
}

function progressPercent(done: number | null, total: number | null): number | null {
  if (done === null || total === null || total <= 0) return null
  return Math.max(0, Math.min(100, Math.round((done / total) * 100)))
}

function formatDelta(delta: number | null): string {
  if (delta === null || !Number.isFinite(delta)) return '—'
  const pct = (delta * 100).toFixed(1)
  return delta >= 0 ? `+${pct}%` : `${pct}%`
}

watch(
  () => [props.scope.project_id, props.scope.environment, jobId.value, windowRange.value] as const,
  ([proj, env], prev) => {
    if (prev && (proj !== prev[0] || env !== prev[1])) {
      selectedRunId.value = undefined
      clearSelectedField()
      if (jobId.value !== '') {
        jobId.value = ''
        return
      }
    }
    loadOverview()
  },
)

onMounted(loadOverview)
onUnmounted(() => {
  disposed = true
  overviewSeq++
  fieldSeq++
})
</script>

<template>
  <div class="monitoring-root">
    <section class="panel mon-toolbar" aria-label="业务监控筛选">
      <div class="mon-filters">
        <label class="mon-select-wrap">
          <span>作业范围</span>
          <select v-model="jobId" aria-label="筛选作业">
            <option value="">全部作业</option>
            <option v-for="j in data?.jobs ?? []" :key="j.job_id" :value="j.job_id">
              {{ j.display_name ? `${j.display_name} (${j.entry})` : j.entry }}
            </option>
          </select>
        </label>

        <div class="mon-windows" role="group" aria-label="统计时间窗口">
          <button
            v-for="w in windows"
            :key="w.key"
            type="button"
            :aria-pressed="windowRange === w.key"
            @click="windowRange = w.key"
          >
            {{ w.label }}
          </button>
        </div>
      </div>

      <div class="mon-meta-actions">
        <span v-if="data" class="badge" :class="completenessBadge.tone">{{ completenessBadge.text }}</span>
        <span v-if="(data?.kpi.dry_run_runs ?? 0) > 0 && !data?.include_dry_run" class="badge neutral">
          已隔离 {{ data?.kpi.dry_run_runs }} 次样本试运行
        </span>
        <span v-if="data" class="muted mono" style="font-size: 12px">
          更新于 {{ utc(data.generated_at) }} UTC
        </span>
        <ElButton size="small" :loading="loading" @click="loadOverview">
          <RefreshCw :size="13" />刷新
        </ElButton>
      </div>
    </section>

    <p v-if="error" role="alert">{{ error }}</p>
    <p v-else-if="loading && !data" class="panel empty" role="status">正在加载业务监控视图…</p>

    <template v-else-if="data">
      <div class="mon-kpi-grid" aria-label="业务健康摘要">
        <div class="panel mon-kpi">
          <span class="kpi-label">统计运行数</span>
          <strong class="kpi-val mono">{{ data.kpi.total_runs }}</strong>
          <span class="muted">
            通过 {{ data.kpi.passed_runs }}<template v-if="(data.kpi.not_configured_runs ?? 0) > 0"> · 未配置 {{ data.kpi.not_configured_runs }}</template> · 失败 {{ data.kpi.failed_runs }} · 进行中 {{ data.kpi.active_runs }}
          </span>
        </div>

        <div class="panel mon-kpi">
          <span class="kpi-label">权威已提交总量</span>
          <strong class="kpi-val mono">{{ data.kpi.total_committed.toLocaleString() }}</strong>
          <span class="muted">源自 MySQL 交付核验，非估算值</span>
        </div>

        <div class="panel mon-kpi">
          <span class="kpi-label">平均请求成功率</span>
          <strong class="kpi-val mono">{{ formatRatio(data.kpi.avg_success_ratio) }}</strong>
          <span class="muted">窗口内已观测请求的平均值</span>
        </div>

        <div class="panel mon-kpi" :class="{ alert: data.kpi.anomaly_runs > 0 || (data.kpi.stage_anomaly_runs ?? 0) > 0 }">
          <span class="kpi-label">质量与阶段异常运行</span>
          <strong class="kpi-val mono">{{ data.kpi.anomaly_runs + (data.kpi.stage_anomaly_runs ?? 0) }}</strong>
          <span class="muted">
            字段异常 {{ data.kpi.anomaly_runs }}
            <template v-if="(data.kpi.stage_anomaly_runs ?? 0) > 0">
              · 脚本阶段异常 {{ data.kpi.stage_anomaly_runs }}
            </template>
          </span>
        </div>

        <div class="panel mon-kpi" :class="{ alert: data.kpi.stalled_runs > 0 }">
          <span class="kpi-label">停滞运行告警</span>
          <strong class="kpi-val mono">{{ data.kpi.stalled_runs }}</strong>
          <span class="muted">活跃运行超过 SLA 停滞窗口无进展</span>
        </div>
      </div>

      <section class="panel mon-main">
        <nav class="project-tabs" aria-label="业务监控维度">
          <button type="button" :aria-pressed="view === 'requests'" @click="view = 'requests'">
            <Activity :size="15" />请求与解析
          </button>
          <button type="button" :aria-pressed="view === 'output'" @click="view = 'output'">
            <Layers :size="15" />数据产出
          </button>
          <button type="button" :aria-pressed="view === 'fields'" @click="view = 'fields'">
            <ShieldAlert :size="15" />字段质量
            <span v-if="anomalousFieldCount" class="tab-pill warn">{{ anomalousFieldCount }}</span>
          </button>
          <button type="button" :aria-pressed="view === 'progress'" @click="view = 'progress'">
            <Clock :size="15" />任务与批次时效
            <span v-if="data.kpi.stalled_runs" class="tab-pill warn">{{ data.kpi.stalled_runs }}</span>
          </button>
        </nav>

        <!-- 视图 1：请求与解析 -->
        <div v-if="view === 'requests'" class="mon-view">
          <div class="mon-charts-grid">
            <TrendChart
              title="请求吞吐与解析异常"
              subtitle="竖虚线标记发布版本变更，点击任意点位可下钻"
              mode="bar"
              :labels="reqLabels"
              :series="reqThroughputSeries"
              :markers="reqMarkers"
              @select="onSelectRequestPoint"
            />
            <TrendChart
              title="请求成功率趋势"
              subtitle="按运行时间顺序排列"
              mode="line"
              unit="%"
              :y-min="0"
              :y-max="1"
              :labels="reqLabels"
              :series="reqRatioSeries"
              :markers="reqMarkers"
              @select="onSelectRequestPoint"
            />
          </div>

          <TrendChart
            v-if="hasLatencyData"
            title="响应耗时趋势（平均 / P95）"
            subtitle="由 Telemetry v2 周期采样上报"
            mode="line"
            unit="ms"
            :labels="reqLabels"
            :series="reqLatencySeries"
            :markers="reqMarkers"
            @select="onSelectRequestPoint"
          />

          <div v-if="reqPoints.length" class="mon-table-wrap">
            <h4>窗口内运行请求明细（最新 15 次）</h4>
            <table class="mon-table" aria-label="请求与解析运行明细">
              <thead>
                <tr>
                  <th>开始时间 (UTC)</th>
                  <th>作业</th>
                  <th>版本</th>
                  <th>成功 / 失败 / 解析错</th>
                  <th>成功率</th>
                  <th>验收状态</th>
                  <th>操作</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="p in reqPoints.slice().reverse().slice(0, 15)" :key="p.crawl_run_id">
                  <td class="mono">{{ utc(p.started_at) }}</td>
                  <td>
                    <strong>{{ p.job_label }}</strong>
                    <span v-if="p.field_anomaly_count > 0" class="badge warn" style="margin-left: 6px">
                      {{ p.field_anomaly_count }} 字段异常
                    </span>
                  </td>
                  <td class="mono">{{ p.release_id }} · {{ p.git_sha.slice(0, 7) }}</td>
                  <td class="mono">
                    <template v-if="p.spider_kind === 'PythonScript'">
                      <span v-if="p.telemetry_completeness === 'not_instrumented'" class="muted">未接入业务遥测</span>
                      <span v-else>
                        处理 {{ p.script_processed ?? '—' }} / 写 {{ p.script_written ?? '—' }} / 错 {{ p.script_errors ?? '—' }}
                        <span v-if="p.current_stage" class="badge" style="margin-left: 6px">{{ p.current_stage }}</span>
                      </span>
                    </template>
                    <template v-else>
                      {{ p.requests_succeeded ?? '—' }} / {{ p.requests_failed ?? '—' }} / {{ p.parse_errors ?? '—' }}
                    </template>
                  </td>
                  <td class="mono">{{ formatRatio(p.success_ratio) }}</td>
                  <td>{{ verdictLabel(p.acceptance_status) }}</td>
                  <td class="mon-row-ops">
                    <button type="button" class="run-link" @click="openDrilldown(p.crawl_run_id)">诊断下钻</button>
                    <button type="button" class="run-link" @click="emit('open-run', p.crawl_run_id)">详情</button>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
          <p v-else class="empty">当前时间窗口内尚无运行记录。</p>
        </div>

        <!-- 视图 2：数据产出 -->
        <div v-else-if="view === 'output'" class="mon-view">
          <TrendChart
            title="数据产出与权威提交对比"
            subtitle="权威已提交量源自 MySQL 交付核验；提取/校验条数源自爬虫过程遥测"
            mode="line"
            :labels="outLabels"
            :series="outputFunnelSeries"
            :markers="outMarkers"
            :highlight-index="selectedOutputIdx"
            @select="onSelectOutputPoint"
          />

          <div v-if="activeOutputPoint" class="mon-sink-box">
            <header class="mon-sink-head">
              <div>
                <h4>
                  选中运行的目标端权威拆分：<code>{{ activeOutputPoint.job_label }}</code>
                </h4>
                <span class="muted mono">
                  {{ utc(activeOutputPoint.started_at) }} UTC · {{ activeOutputPoint.release_id }} ·
                  {{ activeOutputPoint.crawl_run_id.slice(0, 12) }}
                </span>
              </div>
              <div class="mon-row-ops">
                <button type="button" class="run-link" @click="openDrilldown(activeOutputPoint.crawl_run_id)">
                  诊断下钻
                </button>
                <button type="button" class="run-link" @click="emit('open-run', activeOutputPoint.crawl_run_id)">
                  查看交付证据 <ExternalLink :size="12" />
                </button>
              </div>
            </header>

            <table
              v-if="Object.keys(activeOutputPoint.sink_breakdown).length"
              class="mon-table"
              aria-label="目标端权威提交拆分"
            >
              <thead>
                <tr>
                  <th>输出目标 (Sink)</th>
                  <th>权威提交总数</th>
                  <th>新增</th>
                  <th>更新</th>
                  <th>忽略</th>
                  <th>失败</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="(sb, sinkId) in activeOutputPoint.sink_breakdown" :key="sinkId">
                  <td>
                    <code>{{ sinkId }}</code>
                    <span v-if="sb.breakdown_ambiguous" class="badge" style="margin-left: 6px">
                      增更拆分存在歧义
                    </span>
                  </td>
                  <td class="mono"><strong>{{ sb.committed ?? '—' }}</strong></td>
                  <td class="mono">{{ sb.inserted ?? '—' }}</td>
                  <td class="mono">{{ sb.updated ?? '—' }}</td>
                  <td class="mono">{{ sb.ignored ?? '—' }}</td>
                  <td class="mono" :class="{ stale: (sb.failed ?? 0) > 0 }">{{ sb.failed ?? '—' }}</td>
                </tr>
              </tbody>
            </table>
            <p v-else class="empty">该次运行暂无结构化目标端交付记录。</p>
          </div>
        </div>

        <!-- 视图 3：字段质量 -->
        <div v-else-if="view === 'fields'" class="mon-view">
          <div class="mon-callout">
            <AlertTriangle :size="15" />
            <span>
              字段质量严格按类型分类判定：数值 <code>0</code> / <code>0.0</code> 与布尔 <code>False</code>
              计为合法值；缺失、<code>null</code>、空值、类型错、规则错分项统计并标注采样阶段与覆盖率。
            </span>
          </div>

          <div v-if="fieldSummary.length" class="mon-table-wrap">
            <table class="mon-table" aria-label="字段质量汇总">
              <thead>
                <tr>
                  <th>作业</th>
                  <th>目标 · 字段</th>
                  <th>阶段 / 抽样</th>
                  <th>最新有效率（变化）</th>
                  <th>覆盖量</th>
                  <th>缺失 / null / 空 / 类型 / 规则</th>
                  <th>状态</th>
                  <th>操作</th>
                </tr>
              </thead>
              <tbody>
                <tr
                  v-for="f in fieldSummary"
                  :key="`${f.job_id}:${f.target_name}:${f.field_name}:${f.stage}`"
                  :class="{ selected: selectedField === f }"
                >
                  <td><strong>{{ f.job_label }}</strong></td>
                  <td>
                    <code>{{ f.target_name }}.{{ f.field_name }}</code>
                    <span class="badge" style="margin-left: 6px">{{ f.field_type }}</span>
                  </td>
                  <td>{{ stageLabels[f.stage] ?? f.stage }} · {{ Math.round(f.sample_rate * 100) }}%</td>
                  <td class="mono" :class="{ stale: f.is_anomalous }">
                    <strong>{{ formatRatio(f.valid_ratio) }}</strong>
                    <span class="muted"> ({{ formatDelta(f.delta) }})</span>
                  </td>
                  <td class="mono">{{ f.total_records }}</td>
                  <td class="mono">
                    {{ f.missing_count }} / {{ f.null_count }} / {{ f.empty_count }} /
                    {{ f.type_error_count }} / {{ f.rule_error_count }}
                  </td>
                  <td>
                    <span class="badge" :class="f.is_anomalous ? 'warn' : 'ok'">
                      {{ f.is_anomalous ? '异常' : '正常' }}
                    </span>
                  </td>
                  <td class="mon-row-ops">
                    <button type="button" class="run-link" @click="loadFieldTrend(f)">趋势</button>
                    <button type="button" class="run-link" @click="openDrilldown(f.latest_crawl_run_id)">
                      下钻样本
                    </button>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
          <p v-else class="empty">
            当前窗口内尚无 Telemetry v2 字段质量采样。接入 <code>FieldQualityTracker</code> 后将自动生成字段健康表与趋势图。
          </p>

          <div v-if="selectedField" class="mon-field-trend">
            <p v-if="fieldError" role="alert">{{ fieldError }}</p>
            <p v-else-if="fieldLoading" class="muted" role="status">正在加载字段趋势…</p>
            <TrendChart
              v-else-if="fieldTrend"
              :title="`${selectedField.target_name}.${selectedField.field_name} 有效率变化趋势`"
              :subtitle="`阶段：${stageLabels[selectedField.stage] ?? selectedField.stage}${selectedField.min_valid_ratio !== null ? ` · 阈值 ${formatRatio(selectedField.min_valid_ratio)}` : ''} · 点击任意点位可下钻当次运行与脱敏样本`"
              mode="line"
              unit="%"
              :y-min="0"
              :y-max="1"
              :threshold="selectedField.min_valid_ratio"
              :labels="fieldTrendLabels"
              :series="fieldTrendSeries"
              @select="onSelectFieldTrendPoint"
            />
          </div>
        </div>

        <!-- 视图 4：任务与批次时效 -->
        <div v-else class="mon-view">
          <div v-if="progressItems.length" class="mon-table-wrap">
            <table class="mon-table" aria-label="任务与批次进度时效看板">
              <thead>
                <tr>
                  <th>作业 / 爬虫类型</th>
                  <th>运行状态 / 耗时</th>
                  <th>库存与完成进度</th>
                  <th>有效处理速率</th>
                  <th>最后进展 (UTC)</th>
                  <th>预计完成 (ETA) 与瓶颈</th>
                  <th>操作</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="item in progressItems" :key="item.crawl_run_id">
                  <td>
                    <strong>{{ item.job_label }}</strong>
                    <span class="badge" style="margin-left: 6px">{{ item.spider_kind }}</span>
                  </td>
                  <td>
                    <span>{{ controlLabel(item.control_status) }}</span>
                    <span class="muted mono" style="display: block; font-size: 12px">
                      {{ formatDuration(item.duration_seconds) }} · {{ verdictLabel(item.acceptance_status) }}
                    </span>
                  </td>
                  <td>
                    <template v-if="item.spider_kind === 'PythonScript'">
                      <span v-if="item.telemetry_completeness === 'not_instrumented'" class="muted">未接入业务进度</span>
                      <div v-else class="mono" style="font-size: 12.5px">
                        <span v-if="item.current_stage" class="badge" style="margin-right: 6px">{{ item.current_stage }}</span>
                        处理 {{ item.script_processed ?? '—' }} · 写 {{ item.script_written ?? '—' }} · 错 {{ item.script_errors ?? '—' }}
                        <div v-if="item.stage_anomaly_codes?.length" style="margin-top: 4px; display: flex; flex-wrap: wrap; gap: 4px">
                          <span
                            v-for="code in item.stage_anomaly_codes"
                            :key="code"
                            class="badge"
                            :class="code === 'session_manual_intervention_required' ? 'danger' : 'warn'"
                          >
                            {{ stageAnomalyLabels[code] ?? code }}
                          </span>
                        </div>
                      </div>
                    </template>
                    <template v-else-if="item.work_total !== null && item.work_done !== null">
                      <div class="mon-prog-row">
                        <span class="mono">{{ item.work_done }} / {{ item.work_total }}</span>
                        <span class="muted mono">{{ progressPercent(item.work_done, item.work_total) }}%</span>
                      </div>
                      <div class="mon-prog-bar" aria-hidden="true">
                        <span :style="{ width: `${progressPercent(item.work_done, item.work_total) ?? 0}%` }" />
                      </div>
                      <span
                        v-if="item.work_todo !== null || item.work_doing !== null || item.work_failed !== null"
                        class="muted mono"
                        style="font-size: 11.5px"
                      >
                        待领 {{ item.work_todo ?? '—' }} · 处理中 {{ item.work_doing ?? '—' }} · 失败 {{ item.work_failed ?? '—' }}
                      </span>
                    </template>
                    <span v-else class="muted">总量未知</span>
                  </td>
                  <td class="mono">
                    {{ item.effective_rate_per_min !== null ? `${item.effective_rate_per_min} 条/分` : '—' }}
                  </td>
                  <td class="mono">{{ item.last_progress_at ? utc(item.last_progress_at) : '—' }}</td>
                  <td>
                    <span
                      :class="{
                        stale: item.eta_status === 'stalled' || item.overrun_risk,
                        muted: item.eta_status === 'total_unknown' || item.eta_status === 'insufficient_samples',
                      }"
                    >
                      {{ formatEtaText(item) }}
                    </span>
                    <span v-if="item.overrun_risk" class="badge warn" style="margin-left: 6px">超时风险</span>
                    <span
                      v-if="item.slowest_parser"
                      class="muted mono"
                      style="display: block; font-size: 11.5px"
                    >
                      最慢解析器：{{ item.slowest_parser.name }} ({{ item.slowest_parser.avg_latency_ms }} ms)
                    </span>
                  </td>
                  <td class="mon-row-ops">
                    <button type="button" class="run-link" @click="openDrilldown(item.crawl_run_id)">诊断</button>
                    <button type="button" class="run-link" @click="emit('open-run', item.crawl_run_id)">详情</button>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
          <p v-else class="empty">当前时间窗口内尚无任务与批次进度记录。</p>
        </div>
      </section>

      <!-- 声明式自定义业务指标自动面板 -->
      <section v-if="customMetricGroups.length" class="panel mon-custom" aria-label="自定义业务指标">
        <header class="mon-custom-head">
          <h3><BarChart3 :size="16" />自定义业务指标（按 manifest 声明自动编排）</h3>
          <span class="muted">点击曲线或柱状点位可直接下钻对应运行</span>
        </header>

        <div v-for="[groupName, metrics] in customMetricGroups" :key="groupName" class="mon-custom-group">
          <h4>{{ groupName }}</h4>
          <div class="mon-charts-grid">
            <template v-for="cm in metrics" :key="cm.name">
              <div v-if="cm.chart === 'stat'" class="mon-stat-card">
                <span class="kpi-label">{{ cm.label }}</span>
                <strong class="kpi-val mono">
                  {{ cm.points.length ? cm.points[cm.points.length - 1].value : '—' }}
                  <small v-if="cm.unit">{{ cm.unit }}</small>
                </strong>
                <span class="muted">
                  共 {{ cm.points.length }} 次观测 · {{ cm.kind === 'counter' ? '累计值' : '瞬时值' }}
                </span>
              </div>
              <TrendChart
                v-else
                :title="cm.label"
                :subtitle="`${cm.name} · ${cm.kind === 'counter' ? '计数器' : '指标值'}`"
                :mode="cm.chart === 'bar' ? 'bar' : 'line'"
                :unit="cm.unit"
                :labels="cm.points.map(p => shortLabel(p.started_at))"
                :series="[
                  {
                    key: cm.name,
                    label: cm.label,
                    color: 'var(--accent-link)',
                    values: cm.points.map(p => p.value),
                  },
                ]"
                @select="onSelectCustomMetricPoint(cm, $event)"
              />
            </template>
          </div>
        </div>
      </section>

      <!-- 6 步异常诊断下钻 -->
      <div v-if="selectedRunId" ref="drilldownEl">
        <AnomalyDrilldown
          :run-id="selectedRunId"
          @close="selectedRunId = undefined"
          @open-run="emit('open-run', $event)"
          @open-jobs="emit('open-jobs')"
        />
      </div>
    </template>
  </div>
</template>

<style scoped>
.monitoring-root { display: grid; gap: 16px; }
.mon-toolbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 14px 16px;
}
.mon-filters, .mon-meta-actions { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; }
.mon-select-wrap {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  font-size: 13px;
  color: var(--text-secondary);
}
.mon-select-wrap select {
  height: 34px;
  padding: 0 10px;
  border-radius: var(--radius-control);
  border: 1px solid var(--border-strong);
  background: var(--surface-inset);
  color: var(--text-primary);
}
.mon-windows {
  display: inline-flex;
  border: 1px solid var(--border-subtle);
  border-radius: var(--radius-control);
  overflow: hidden;
  background: var(--surface-inset);
}
.mon-windows button {
  padding: 6px 12px;
  font-size: 12.5px;
  color: var(--text-secondary);
  transition: background-color 120ms ease, color 120ms ease;
}
.mon-windows button[aria-pressed="true"] {
  background: var(--surface-glass-active);
  color: #ffffff;
  font-weight: 600;
}

.mon-kpi-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
  gap: 12px;
}
.mon-kpi {
  padding: 14px 16px;
  display: grid;
  gap: 4px;
}
.mon-kpi.alert {
  border-color: var(--status-warn-border);
  background: linear-gradient(180deg, rgba(242, 189, 92, 0.08), var(--surface-solid));
}
.kpi-label { font-size: 12.5px; color: var(--text-muted); font-weight: 560; }
.kpi-val { font-size: 24px; line-height: 1.25; color: var(--text-primary); }
.kpi-val small { font-size: 13px; color: var(--text-muted); margin-left: 4px; }
.mon-kpi .muted { font-size: 12px; }

.mon-main { padding: 16px; display: grid; gap: 14px; }
.mon-view { display: grid; gap: 14px; }
.mon-charts-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(320px, 1fr));
  gap: 12px;
}
.tab-pill {
  display: inline-grid;
  place-items: center;
  min-width: 18px;
  height: 18px;
  padding: 0 5px;
  border-radius: 999px;
  font-size: 11px;
  font-weight: 650;
  margin-left: 4px;
}
.tab-pill.warn { background: var(--status-warn-bg); color: var(--status-warn); border: 1px solid var(--status-warn-border); }

.mon-callout {
  display: flex;
  align-items: flex-start;
  gap: 8px;
  padding: 10px 12px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
  font-size: 12.5px;
  color: var(--text-secondary);
}

.mon-table-wrap { overflow-x: auto; display: grid; gap: 8px; }
.mon-table-wrap h4, .mon-sink-head h4 { margin: 0; font-size: 13.5px; color: var(--text-primary); }
.mon-table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
.mon-table th, .mon-table td {
  padding: 8px 10px;
  text-align: left;
  border-bottom: 1px solid var(--border-subtle);
  vertical-align: top;
}
.mon-table th {
  background: var(--surface-table-head);
  color: var(--text-muted);
  font-weight: 560;
  white-space: nowrap;
}
.mon-table tr.selected { background: var(--surface-row-selected); }
.mon-row-ops { display: inline-flex; flex-wrap: wrap; gap: 10px; white-space: nowrap; }

.mon-sink-box {
  padding: 14px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
  display: grid;
  gap: 10px;
}
.mon-sink-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}

.mon-prog-row { display: flex; justify-content: space-between; gap: 8px; font-size: 12px; }
.mon-prog-bar {
  height: 5px;
  margin: 4px 0;
  border-radius: 999px;
  background: rgba(255, 255, 255, 0.08);
  overflow: hidden;
  min-width: 110px;
}
.mon-prog-bar span {
  display: block;
  height: 100%;
  border-radius: 999px;
  background: var(--status-info);
}

.mon-custom { padding: 16px; display: grid; gap: 14px; }
.mon-custom-head {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  justify-content: space-between;
  gap: 8px;
}
.mon-custom-head h3 { display: inline-flex; align-items: center; gap: 6px; margin: 0; font-size: 15px; }
.mon-custom-group { display: grid; gap: 10px; }
.mon-custom-group h4 { margin: 0; font-size: 13px; color: var(--text-secondary); }
.mon-stat-card {
  padding: 14px 16px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
  display: grid;
  gap: 4px;
}
</style>

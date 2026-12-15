<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { ElButton } from 'element-plus'
import { Activity, ArrowRight, CalendarDays, Layers, RefreshCw, Server } from 'lucide-vue-next'
import { message, roles, type Detail } from '../api'
import { jobs as loadJobs, type Job, type JobPage, type Schedule } from '../api/jobs'
import { control, evidence, exits, listRuns, utc, verdicts, type Run } from '../api/runs'
import type { WorkspaceSection } from '../components/shared/AppShell.vue'

const props = defineProps<{ scope: Detail }>()
const emit = defineEmits<{
  navigate: [section: WorkspaceSection]
  'open-run': [id: string]
}>()

const jobPage = ref<JobPage>()
const runs = ref<Run[]>([])
const loading = ref(false)
const error = ref('')
const lastUpdatedAt = ref<string | null>(null)
let requestSeq = 0
let disposed = false
let pollTimer: number

const OVERVIEW_POLL_MS = 15000

const defaultDeployment = computed(() =>
  props.scope.deployments.find(d => d.deployment_id === props.scope.default_deployment_id),
)
const readyDeployments = computed(() => props.scope.deployments.filter(d => d.ready).length)

const scheduledJobs = computed<Job[]>(() => {
  const list = jobPage.value?.jobs ?? []
  return list
    .filter(j => j.schedule?.enabled && j.schedule.next_at)
    .slice()
    .sort((a, b) => (a.schedule!.next_at ?? '').localeCompare(b.schedule!.next_at ?? ''))
})

const activeRunsCount = computed(() =>
  runs.value.filter(r => ['queued', 'running', 'stopping'].includes(r.control_status ?? '')).length,
)

const attentionRunsCount = computed(() =>
  runs.value.filter(
    r =>
      r.freshness === 'stale' ||
      r.acceptance_status === 'FAILED' ||
      r.acceptance_status === 'UNKNOWN' ||
      r.evidence_status === 'INCOMPLETE' ||
      r.evidence_status === 'CONFLICT',
  ).length,
)

function formatNext(plan: Schedule) {
  return new Date(plan.next_at!).toLocaleString('sv-SE', {
    timeZone: plan.timezone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
  })
}

function clearPoll() {
  window.clearTimeout(pollTimer)
}

function schedulePoll() {
  clearPoll()
  if (disposed || document.visibilityState === 'hidden') return
  pollTimer = window.setTimeout(() => {
    if (!disposed && document.visibilityState !== 'hidden') load()
  }, OVERVIEW_POLL_MS)
}

function onVisibilityChange() {
  if (document.visibilityState === 'hidden') {
    clearPoll()
  } else if (!disposed && !loading.value) {
    load()
  }
}

async function load() {
  if (disposed) return
  clearPoll()
  const seq = ++requestSeq
  loading.value = true
  error.value = ''
  const target = { projectId: props.scope.project_id, environment: props.scope.environment }
  try {
    const [jobsRes, runsRes] = await Promise.all([
      loadJobs(target),
      listRuns(target, { status: '', acceptance_status: '', from: '', to: '', limit: 12 }),
    ])
    if (disposed || seq !== requestSeq) return
    jobPage.value = jobsRes
    runs.value = runsRes.items
    lastUpdatedAt.value = new Date().toISOString().slice(11, 19) + ' UTC'
    schedulePoll()
  } catch (e) {
    if (disposed || seq !== requestSeq) return
    error.value = message(e)
    schedulePoll()
  } finally {
    if (!disposed && seq === requestSeq) loading.value = false
  }
}

onMounted(() => {
  document.addEventListener('visibilitychange', onVisibilityChange)
  load()
})
onUnmounted(() => {
  disposed = true
  requestSeq++
  clearPoll()
  document.removeEventListener('visibilitychange', onVisibilityChange)
})
</script>

<template>
  <div class="overview-root">
    <div class="overview-kpi-grid" aria-label="环境实时摘要">
      <button type="button" class="panel kpi-card" @click="emit('navigate', 'versions')">
        <div class="kpi-top">
          <span class="kpi-label">默认部署</span>
          <Layers :size="16" />
        </div>
        <strong class="kpi-value mono">{{ defaultDeployment?.release_id ?? '未设置' }}</strong>
        <div class="kpi-foot">
          <span v-if="defaultDeployment" class="status" :class="{ ready: defaultDeployment.ready }">
            {{ defaultDeployment.ready ? '已就绪' : '未就绪' }}
          </span>
          <span class="muted">就绪 {{ readyDeployments }}/{{ scope.deployments.length }}</span>
        </div>
      </button>

      <button type="button" class="panel kpi-card" @click="emit('navigate', 'jobs')">
        <div class="kpi-top">
          <span class="kpi-label">作业与计划</span>
          <CalendarDays :size="16" />
        </div>
        <strong class="kpi-value mono">{{ jobPage ? jobPage.jobs.length : '—' }}</strong>
        <div class="kpi-foot">
          <span class="muted">已启用计划 {{ scheduledJobs.length }} 项</span>
          <ArrowRight :size="14" />
        </div>
      </button>

      <button type="button" class="panel kpi-card" @click="emit('navigate', 'runs')">
        <div class="kpi-top">
          <span class="kpi-label">最近 12 次运行</span>
          <Activity :size="16" />
        </div>
        <strong class="kpi-value mono">{{ loading && !runs.length ? '—' : runs.length }}</strong>
        <div class="kpi-foot">
          <span class="muted">进行中 {{ activeRunsCount }} · 需核对 {{ attentionRunsCount }}</span>
          <ArrowRight :size="14" />
        </div>
      </button>

      <button type="button" class="panel kpi-card" @click="emit('navigate', 'nodes')">
        <div class="kpi-top">
          <span class="kpi-label">执行节点池</span>
          <Server :size="16" />
        </div>
        <strong class="kpi-value">{{ scope.role === 'operator' ? '可管理' : roles[scope.role] }}</strong>
        <div class="kpi-foot">
          <span class="muted">{{ scope.role === 'operator' ? '查看槽位、心跳与停收状态' : '节点操作仅限运维者' }}</span>
          <ArrowRight :size="14" />
        </div>
      </button>
    </div>

    <p v-if="error" role="alert">{{ error }}</p>

    <div class="overview-columns">
      <section class="panel overview-card" aria-label="最近运行">
        <header class="overview-card-head">
          <h2>最近运行 <span class="count">{{ runs.length }}</span></h2>
          <div class="overview-head-actions">
            <span v-if="lastUpdatedAt" class="muted mono" style="font-size: 12px">更新于 {{ lastUpdatedAt }}</span>
            <ElButton size="small" :loading="loading" @click="load"><RefreshCw :size="13" />刷新</ElButton>
            <button type="button" class="run-link" @click="emit('navigate', 'runs')">全部运行</button>
          </div>
        </header>

        <div v-if="runs.length" class="overview-run-list">
          <button
            v-for="item in runs.slice(0, 8)"
            :key="item.crawl_run_id"
            type="button"
            class="overview-run-item"
            @click="emit('open-run', item.crawl_run_id)"
          >
            <div class="overview-run-main">
              <b>{{ item.entry }}</b>
              <code class="muted">{{ item.crawl_run_id.slice(0, 12) }} · {{ utc(item.created_at) }} UTC</code>
            </div>
            <div class="overview-run-axes">
              <span class="status" :data-state="item.control_status">{{ control(item) }}</span>
              <span class="muted">{{ exits[item.exit_status] }} / {{ evidence[item.evidence_status] }}</span>
              <span class="status" :data-state="item.acceptance_status">{{ verdicts[item.acceptance_status] }}</span>
            </div>
          </button>
        </div>
        <p v-else class="empty">{{ loading ? '正在读取最近运行…' : '当前环境暂无运行记录' }}</p>
      </section>

      <section class="panel overview-card" aria-label="即将触发的计划">
        <header class="overview-card-head">
          <h2>计划排期 <span class="count">{{ scheduledJobs.length }}</span></h2>
          <button type="button" class="run-link" @click="emit('navigate', 'jobs')">管理作业</button>
        </header>

        <div v-if="scheduledJobs.length" class="overview-schedule-list">
          <div v-for="job in scheduledJobs.slice(0, 8)" :key="job.job_id" class="overview-schedule-item">
            <div>
              <b>{{ job.entry }}</b>
              <code class="sub">{{ job.schedule!.cron }} · {{ job.schedule!.timezone }}</code>
            </div>
            <div class="overview-schedule-time">
              <time :datetime="job.schedule!.next_at!">{{ formatNext(job.schedule!) }}</time>
              <span class="sub">补跑 {{ job.schedule!.catch_up_minutes }} 分钟</span>
            </div>
          </div>
        </div>
        <p v-else class="empty">{{ loading ? '正在读取计划…' : '当前没有已启用的定时计划' }}</p>
      </section>
    </div>
  </div>
</template>

<style scoped>
.overview-root {
  display: grid;
  gap: 18px;
}

.overview-kpi-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 14px;
}

.kpi-card {
  display: grid;
  gap: 10px;
  padding: 16px 18px;
  text-align: left;
  transition: border-color 140ms ease, background-color 140ms ease;
}
.kpi-card:hover {
  border-color: var(--border-strong);
  background: var(--surface-elevated);
}

.kpi-top {
  display: flex;
  align-items: center;
  justify-content: space-between;
  color: var(--text-muted);
  font-size: 12.5px;
  font-weight: 560;
}

.kpi-value {
  font-size: 20px;
  color: var(--text-primary);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.kpi-foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  font-size: 12.5px;
  color: var(--text-muted);
}

.overview-columns {
  display: grid;
  grid-template-columns: minmax(0, 1.45fr) minmax(0, 1fr);
  gap: 18px;
  align-items: start;
}

.overview-card {
  padding: 18px 20px;
}

.overview-card-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  margin-bottom: 14px;
  flex-wrap: wrap;
}
.overview-card-head h2 {
  display: flex;
  align-items: center;
  gap: 8px;
}
.overview-head-actions {
  display: flex;
  align-items: center;
  gap: 12px;
}

.overview-run-list,
.overview-schedule-list {
  display: grid;
  gap: 8px;
}

.overview-run-item {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px 14px;
  width: 100%;
  padding: 11px 13px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
  text-align: left;
  transition: background-color 130ms ease, border-color 130ms ease;
}
.overview-run-item:hover {
  background: var(--surface-row-hover);
  border-color: var(--border-strong);
}
.overview-run-main {
  display: grid;
  gap: 3px;
  min-width: 0;
}
.overview-run-main b { font-size: 14px; color: var(--text-primary); }
.overview-run-main code { font-size: 12px; }

.overview-run-axes {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px 14px;
  font-size: 12.5px;
}

.overview-schedule-item {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 11px 13px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
}
.overview-schedule-item b { font-size: 14px; color: var(--text-primary); }
.overview-schedule-time { text-align: right; flex: none; }
.overview-schedule-time time { font-size: 13px; color: var(--text-primary); }

@media (max-width: 1120px) {
  .overview-kpi-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .overview-columns { grid-template-columns: 1fr; }
}

@media (max-width: 600px) {
  .overview-kpi-grid { grid-template-columns: 1fr; }
  .overview-card { padding: 14px; }
  .overview-schedule-item { flex-direction: column; align-items: flex-start; }
  .overview-schedule-time { text-align: left; }
}
</style>

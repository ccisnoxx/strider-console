<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import {
  Box,
  CalendarDays,
  FlaskConical,
  Pause,
  Pencil,
  Play,
  Plus,
  Search,
  Server,
  SlidersHorizontal,
  Square,
  Tag,
  User,
  XCircle,
} from 'lucide-vue-next'
import { message, RequestError } from '../api'
import { session } from '../stores/session'
import {
  autoRecoveryStrategyLabels,
  batchToggleSchedules,
  cancelPending,
  dryRun,
  explanation,
  formatProfileLimits,
  formatScheduleLabel,
  jobs,
  labels,
  modes,
  overlapLabels,
  save,
  start,
} from '../api/jobs'
import type { ActiveRunSummary, AutoRecoveryPolicy, DryRunHistoryItem, Job, JobPage, MutexRules, ParamValue, Schedule, Scope } from '../api/jobs'
import { states, stopRun, verdicts } from '../api/runs'
import { dryRunParamDiffs, initialRawParams, prefillFromDryRun, validateRawParams } from '../utils/params'
import { reasonLabel } from '../utils/reasonCodes'
import ActionDialog from '../components/shared/ActionDialog.vue'
import ParameterFields, { type RawParamMap } from '../components/shared/ParameterFields.vue'
import CreateJob from '../components/CreateJob.vue'
import EditJobMetadata from '../components/EditJobMetadata.vue'
import EditJobPolicy from '../components/EditJobPolicy.vue'
import ScheduleEditor from '../components/ScheduleEditor.vue'
import './jobs.css'

const props = defineProps<Scope & { initialJobId?: string }>()
const emit = defineEmits<{ role: [role: JobPage['role']]; run: [id: string] }>()
const data = ref<JobPage>()
const current = computed(() => data.value?.jobs.find(item => item.job_id === data.value?.selected_job_id))
const modal = ref<
  | 'create'
  | 'schedule'
  | 'metadata'
  | 'policy'
  | 'pause'
  | 'stop'
  | 'manual_start'
  | 'dry_run'
  | 'cancel_pending'
  | 'batch_pause'
  | 'batch_resume'
>()
const pauseReasonInput = ref('')
const batchPauseReason = ref('')
const selectedJobIds = ref<string[]>([])
const manualParamFields = ref<RawParamMap>({})
const manualParamError = ref('')
const manualStartSourceRun = ref<string | null>(null)
const manualStartDriftNotes = ref<string[]>([])
const dryRunTimeout = ref('')
const pending = ref(false)
const error = ref('')
const notice = ref('')

type FilterPreset = 'all' | 'mine' | 'running' | 'paused' | 'attention'
const preset = ref<FilterPreset>('all')
const tagFilter = ref('')
const searchText = ref('')

// 切换项目、环境或版本页后仍可核对；退出登录时随原会话一起丢弃。
const retry = session.value!.starts
let timer: number
let sequence = 0
let disposed = false

const allTags = computed(() => {
  const set = new Set<string>()
  for (const job of data.value?.jobs ?? []) {
    for (const tag of job.tags ?? []) set.add(tag)
  }
  return Array.from(set).sort()
})

function isMine(job: Job) {
  if (!job.owner) return false
  if (session.value?.accountId && job.owner.account_id === session.value.accountId) return true
  return Boolean(session.value?.name && job.owner.username === session.value.name)
}

function isAttention(job: Job) {
  const r = job.active_run ?? job.last_run
  if (!r) return false
  return (
    r.control_status === 'failed' ||
    r.acceptance_status === 'FAILED' ||
    r.acceptance_status === 'UNKNOWN' ||
    r.exit_status === 'UNVERIFIED'
  )
}

const filteredJobs = computed(() => {
  const q = searchText.value.trim().toLowerCase()
  return (data.value?.jobs ?? []).filter(job => {
    if (preset.value === 'mine' && !isMine(job)) return false
    if (preset.value === 'running' && !job.active_run) return false
    if (preset.value === 'paused' && !(job.schedule && !job.schedule.enabled)) return false
    if (preset.value === 'attention' && !isAttention(job)) return false
    if (tagFilter.value && !(job.tags ?? []).includes(tagFilter.value)) return false
    if (q) {
      const hay = [
        job.display_name ?? '',
        job.entry,
        job.job_id,
        job.description ?? '',
        job.owner?.username ?? '',
        ...(job.tags ?? []),
      ]
        .join(' ')
        .toLowerCase()
      if (!hay.includes(q)) return false
    }
    return true
  })
})

const selectedSet = computed(() => new Set(selectedJobIds.value))
const selectedJobs = computed(() =>
  filteredJobs.value.filter(job => selectedSet.value.has(job.job_id)),
)
const allFilteredSelected = computed(() => {
  if (!filteredJobs.value.length) return false
  const cap = filteredJobs.value.slice(0, 50)
  return cap.every(j => selectedSet.value.has(j.job_id))
})

function toggleJobSelection(jobId: string) {
  const cur = new Set(selectedJobIds.value)
  if (cur.has(jobId)) {
    cur.delete(jobId)
  } else if (cur.size < 50) {
    cur.add(jobId)
  }
  selectedJobIds.value = Array.from(cur)
}

function toggleSelectAllFiltered() {
  if (allFilteredSelected.value) {
    const visible = new Set(filteredJobs.value.map(j => j.job_id))
    selectedJobIds.value = selectedJobIds.value.filter(id => !visible.has(id))
  } else {
    selectedJobIds.value = filteredJobs.value.slice(0, 50).map(j => j.job_id)
  }
}

function clearSelection() {
  selectedJobIds.value = []
}

async function submitBatchSchedule(enabled: boolean) {
  if (pending.value || !selectedJobs.value.length) return
  invalidate()
  pending.value = true
  notice.value = error.value = ''
  try {
    const expectedRevs: Record<string, number> = {}
    for (const j of selectedJobs.value) {
      if (j.schedule) expectedRevs[j.job_id] = j.schedule.revision
    }
    const reasonText = batchPauseReason.value.trim()
    const res = await batchToggleSchedules(props, {
      enabled,
      job_ids: selectedJobs.value.map(j => j.job_id),
      ...(!enabled && reasonText ? { pause_reason: reasonText } : {}),
      expected_revisions: expectedRevs,
    })
    modal.value = undefined
    selectedJobIds.value = []
    batchPauseReason.value = ''
    const { updated, unchanged, skipped, conflict } = res.summary
    const label = enabled ? '批量恢复计划' : '批量暂停计划'
    const parts = [`更新 ${updated} 个`]
    if (unchanged) parts.push(`无变化 ${unchanged} 个`)
    if (skipped) parts.push(`跳过 ${skipped} 个`)
    if (conflict) parts.push(`修订冲突 ${conflict} 个`)
    notice.value = `${label}完成：${parts.join('，')}。`
  } catch (e) {
    error.value = message(e)
    modal.value = undefined
  } finally {
    await load(current.value?.job_id)
    pending.value = false
  }
}
function next(plan: Schedule) {
  return new Date(plan.next_at!).toLocaleString('sv-SE', {
    timeZone: plan.timezone, year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit',
  })
}

function activeRunLabel(run: ActiveRunSummary) {
  if (run.exit_status === 'NOT_STARTED') return '未启动'
  const base = states[run.control_status ?? 'unobserved'] ?? '未观测'
  if (run.cooperation) {
    return `${base} · ${run.cooperation.active}/${run.cooperation.total} 活跃`
  }
  return base
}

function invalidate() {
  sequence++
  clearTimeout(timer)
}

async function load(id = current.value?.job_id) {
  if (disposed) return
  invalidate()
  const request = sequence
  try {
    const page = await jobs(props, id)
    if (request !== sequence) return
    data.value = page
    if (!page.can_schedule) {
      selectedJobIds.value = []
    } else {
      const visibleIds = new Set(filteredJobs.value.map(j => j.job_id))
      selectedJobIds.value = selectedJobIds.value.filter(jid => visibleIds.has(jid))
    }
    emit('role', page.role)
    timer = window.setTimeout(() => {
      notice.value = ''
      load()
    }, 10000)
  } catch (e) {
    if (request !== sequence) return
    error.value = message(e)
    data.value = undefined
  }
}

function formatMutexSummary(rules?: MutexRules) {
  const overlap = rules?.overlap ?? 'SKIP'
  if (overlap === 'COALESCE_ONE') {
    return `${overlapLabels.COALESCE_ONE} · 最长等 ${rules?.wait_timeout_seconds ?? 3600}s`
  }
  if (overlap === 'REPLACE') {
    return `${overlapLabels.REPLACE} · 停旧超时 ${rules?.replace_timeout_seconds ?? 300}s`
  }
  return overlapLabels.SKIP
}

function formatAutoRecoverySummary(policy?: AutoRecoveryPolicy | null) {
  if (!policy || !policy.enabled) return '未启用'
  return `${autoRecoveryStrategyLabels[policy.strategy]} · 最多 ${policy.max_retries} 次（窗口 ${policy.window_max_restarts} 次/${Math.round(policy.window_seconds / 60)}分）`
}

function formatUtcShort(iso: string) {
  return iso.slice(0, 19).replace('T', ' ') + ' UTC'
}

function formatDurationShort(sec: number | null) {
  if (sec === null || sec === undefined) return '—'
  const rounded = Math.max(0, Math.round(sec))
  if (rounded < 60) return `${rounded}s`
  const mins = Math.floor(rounded / 60)
  const rem = rounded % 60
  return `${mins}m ${rem}s`
}

const dryRunDiffsById = computed(() => {
  const map: Record<string, { key: string; value: string; baseline: string | null }[]> = {}
  const base = current.value?.parameters ?? null
  for (const dr of data.value?.recent_dry_runs ?? []) {
    map[dr.crawl_run_id] = dryRunParamDiffs(dr.parameters, base)
  }
  return map
})

function open(
  type:
    | 'create'
    | 'schedule'
    | 'metadata'
    | 'policy'
    | 'pause'
    | 'stop'
    | 'manual_start'
    | 'dry_run'
    | 'cancel_pending'
    | 'batch_pause'
    | 'batch_resume',
) {
  invalidate()
  notice.value = error.value = ''
  manualStartSourceRun.value = null
  manualStartDriftNotes.value = []
  if (type === 'pause') {
    pauseReasonInput.value = current.value?.schedule?.pause_reason ?? ''
  } else if (type === 'batch_pause') {
    batchPauseReason.value = ''
  } else if ((type === 'manual_start' || type === 'dry_run') && current.value) {
    manualParamFields.value = current.value.parameter_schema
      ? initialRawParams(current.value.parameter_schema, current.value.parameters)
      : {}
    manualParamError.value = ''
    dryRunTimeout.value = ''
  }
  modal.value = type
}

function startFromDryRun(job: Job, item: DryRunHistoryItem) {
  if (pending.value || retry.has(job.job_id) || job.parameters === null) return
  invalidate()
  notice.value = error.value = ''
  manualParamError.value = ''
  manualStartSourceRun.value = item.crawl_run_id
  if (job.parameter_schema && Object.keys(job.parameter_schema).length) {
    const { fields, notes } = prefillFromDryRun(job.parameter_schema, item.parameters, job.parameters)
    manualParamFields.value = fields
    manualStartDriftNotes.value = notes
  } else {
    manualParamFields.value = {}
    const extraKeys = Object.keys(item.parameters ?? {}).sort()
    manualStartDriftNotes.value = extraKeys.length
      ? [`历史试运行包含已从当前版本移除的参数（${extraKeys.join('、')}），已自动忽略。`]
      : []
  }
  modal.value = 'manual_start'
}

function handleStartClick(job: Job) {
  const saved = retry.get(job.job_id)
  if (saved) {
    dispatch(job, 'start', saved.parameters)
    return
  }
  if (!job.parameter_schema || !Object.keys(job.parameter_schema).length) {
    dispatch(job, 'start')
    return
  }
  open('manual_start')
}

function confirmManualStart(job: Job) {
  manualParamError.value = ''
  try {
    const parsed =
      job.parameter_schema && Object.keys(job.parameter_schema).length
        ? validateRawParams(job.parameter_schema, manualParamFields.value)
        : undefined
    dispatch(job, 'start', parsed)
  } catch (e) {
    manualParamError.value = message(e)
  }
}

function confirmDryRun(job: Job) {
  manualParamError.value = ''
  try {
    const parsed = job.parameter_schema
      ? validateRawParams(job.parameter_schema, manualParamFields.value)
      : undefined
    let timeoutSeconds: number | undefined
    const rawTimeout = dryRunTimeout.value.trim()
    if (rawTimeout) {
      if (!/^\d+$/.test(rawTimeout)) {
        throw new RequestError('试运行超时上限须为 10～86400 之间的整数秒。')
      }
      const n = Number(rawTimeout)
      if (!Number.isSafeInteger(n) || n < 10 || n > 86400) {
        throw new RequestError('试运行超时上限须在 10～86400 秒之间。')
      }
      timeoutSeconds = n
    }
    dispatch(job, 'dry_run', parsed, timeoutSeconds)
  } catch (e) {
    manualParamError.value = message(e)
  }
}

async function handleCreateClosed(jobId?: string, dryRunId?: string, dryRunNotice?: string) {
  if (dryRunId) {
    modal.value = undefined
    emit('run', dryRunId)
    return
  }
  await refresh(dryRunNotice || (jobId ? '作业已创建。' : ''), jobId)
}

function cancelModal() {
  if (pending.value) return
  modal.value = undefined
  manualStartSourceRun.value = null
  manualStartDriftNotes.value = []
  load()
}

async function refresh(info = '', id?: string) {
  modal.value = undefined
  manualStartSourceRun.value = null
  manualStartDriftNotes.value = []
  pending.value = true
  error.value = ''
  notice.value = info
  await load(id)
  pending.value = false
}

// 丢失 HTTP 响应时按原调用键核对，不再产生新的手动决定。
async function dispatch(
  job: Job,
  action: 'start' | 'dry_run' | 'resume' | 'pause' | 'stop' | 'cancel_pending',
  suppliedParams?: Record<string, ParamValue>,
  dryRunTimeoutSec?: number,
) {
  if (pending.value) return
  invalidate()
  pending.value = true
  notice.value = error.value = ''
  try {
    if (action === 'start') {
      const saved = retry.get(job.job_id)
      const key = saved?.key ?? crypto.randomUUID()
      const payloadParams = saved ? saved.parameters : suppliedParams
      retry.set(job.job_id, { key, parameters: payloadParams })
      const result = await start(job, key, payloadParams)
      if (!disposed && retry.get(job.job_id)?.key === key) retry.delete(job.job_id)
      modal.value = undefined
      manualStartSourceRun.value = null
      manualStartDriftNotes.value = []
      const feedback = `手动触发${labels[result.decision]} · ${explanation(result)}`
      if (result.decision === 'ACCEPTED' || result.decision === 'QUEUED') notice.value = feedback
      else error.value = feedback
    } else if (action === 'dry_run') {
      const result = await dryRun(job, crypto.randomUUID(), {
        ...(suppliedParams ? { parameters: suppliedParams } : {}),
        ...(dryRunTimeoutSec !== undefined ? { timeout_seconds: dryRunTimeoutSec } : {}),
      })
      modal.value = undefined
      const feedback = `样本试运行${labels[result.decision]} · ${explanation(result)}`
      if (result.decision === 'ACCEPTED') notice.value = feedback
      else error.value = feedback
    } else if (action === 'cancel_pending') {
      const res = await cancelPending(job)
      modal.value = undefined
      if (!res.cancelled) {
        notice.value = '当前已无等待中的触发槽。'
      } else if (res.previous_state === 'STOPPING_OLD') {
        notice.value = '已取消待启动触发；已向旧运行发出的停止请求不会被撤回。'
      } else {
        notice.value = '已取消当前等待中的触发槽。'
      }
    } else if (action === 'resume') {
      await save(job, { enabled: true })
      notice.value = '定时计划已恢复（暂停期间的时刻不补跑）。'
    } else if (action === 'pause') {
      await save(job, {
        enabled: false,
        pause_reason: pauseReasonInput.value.trim() || null,
      })
      modal.value = undefined
      notice.value = job.active_run
        ? '定时计划已暂停；当前运行中的实例不受影响，如需中止请单独点击「停止当前运行」。'
        : '定时计划已暂停。'
    } else if (action === 'stop' && job.active_run) {
      const response = await stopRun(job.active_run.crawl_run_id)
      modal.value = undefined
      if (response.exit_status === 'NOT_STARTED') notice.value = '已确认本次运行未启动。'
      else if (['succeeded', 'failed', 'stopped'].includes(response.control_status ?? '')) {
        notice.value = '当前运行已结束，停止请求未改变终态。'
      } else {
        notice.value = '已受理停止当前运行请求（未暂停定时计划），请核对退出证明。'
      }
    }
  } catch (e) {
    if (
      action === 'start' &&
      e instanceof RequestError &&
      e.status !== undefined &&
      e.status >= 400 &&
      e.status < 500
    ) {
      // 确定性 4xx 业务拒绝未形成待核对的模糊状态，清理重试键避免按钮死锁或误用旧参数。
      retry.delete(job.job_id)
    }
    error.value = message(e)
    modal.value = undefined
    manualStartSourceRun.value = null
    manualStartDriftNotes.value = []
  } finally {
    await load(job.job_id)
    pending.value = false
  }
}
watch([preset, tagFilter, searchText], () => {
  const visibleIds = new Set(filteredJobs.value.map(j => j.job_id))
  selectedJobIds.value = selectedJobIds.value.filter(jid => visibleIds.has(jid))
})
watch(
  () => [props.projectId, props.environment] as const,
  () => {
    selectedJobIds.value = []
    modal.value = undefined
    batchPauseReason.value = ''
    manualStartSourceRun.value = null
    manualStartDriftNotes.value = []
    preset.value = 'all'
    tagFilter.value = ''
    searchText.value = ''
    data.value = undefined
    error.value = ''
    notice.value = ''
    load(props.initialJobId)
  },
)
watch(
  () => props.initialJobId,
  id => {
    if (id && id !== current.value?.job_id && !pending.value) load(id)
  },
)
onMounted(() => load(props.initialJobId))
onUnmounted(() => {
  disposed = true
  invalidate()
})
</script>

<template>
  <p v-if="error" role="alert">{{ error }}</p>
  <p v-else-if="!data" role="status">正在读取作业…</p>
  <template v-if="data">
    <section class="panel versions job-list">
      <header>
        <h2>作业列表 <span class="count">{{ filteredJobs.length }} / {{ data.jobs.length }}</span></h2>
        <ElButton v-if="data.creation" type="primary" :disabled="pending || 'reason' in data.creation"
          @click="open('create')"><Plus :size="18" />创建作业</ElButton>
      </header>
      <p v-if="data.creation && 'reason' in data.creation" class="warning">
        {{ data.creation.reason === 'no_default' ? '请先在版本页设置默认部署。' : '默认部署未就绪，请在版本页检查。' }}
      </p>
      <ul v-if="data.creation && 'diagnostics' in data.creation && data.creation.diagnostics?.length" class="readiness-diagnostics">
        <li v-for="item in data.creation.diagnostics" :key="`${item.name}:${item.reason}`">
          <strong>{{ item.name }}</strong>
          <span>{{ item.kind ? ` · ${item.kind}` : '' }} · {{ reasonLabel(item.reason) }}</span>
          <small v-if="item.next_action"> · {{ item.next_action }}</small>
        </li>
      </ul>

      <div v-if="data.jobs.length" class="job-filter-bar">
        <div class="job-presets" role="group" aria-label="快捷筛选">
          <button
            v-for="item in [
              { key: 'all', label: '全部' },
              { key: 'mine', label: '我负责的' },
              { key: 'running', label: '运行中' },
              { key: 'paused', label: '计划已暂停' },
              { key: 'attention', label: '近期异常' },
            ] as const"
            :key="item.key"
            type="button"
            class="preset-chip"
            :aria-pressed="preset === item.key"
            @click="preset = item.key"
          >
            {{ item.label }}
          </button>
        </div>
        <div class="job-filter-inputs">
          <select v-if="allTags.length" v-model="tagFilter" aria-label="按标签筛选" class="job-tag-select">
            <option value="">全部标签</option>
            <option v-for="t in allTags" :key="t" :value="t">{{ t }}</option>
          </select>
          <ElInput
            v-model="searchText"
            aria-label="搜索作业"
            placeholder="搜名称 / 入口 / 负责人 / 标签"
            :prefix-icon="Search"
            clearable
            style="width: 220px"
          />
        </div>
      </div>

      <div v-if="data.can_schedule && filteredJobs.length" class="batch-bar" role="region" aria-label="批量定时计划操作">
        <label class="batch-select-all">
          <input
            type="checkbox"
            :checked="allFilteredSelected"
            :disabled="pending"
            @change="toggleSelectAllFiltered"
          />
          <span>
            {{ selectedJobIds.length ? `已选 ${selectedJobIds.length} 个作业` : '全选当前筛选（最多 50 个）' }}
          </span>
        </label>
        <div v-if="selectedJobIds.length" class="batch-actions">
          <ElButton size="small" type="warning" plain :disabled="pending" @click="open('batch_pause')">
            <Pause :size="13" />批量暂停计划
          </ElButton>
          <ElButton size="small" plain :disabled="pending" @click="open('batch_resume')">
            <Play :size="13" />批量恢复计划
          </ElButton>
          <ElButton size="small" text :disabled="pending" @click="clearSelection">清空</ElButton>
        </div>
      </div>

      <table v-if="filteredJobs.length" aria-label="作业列表">
        <thead><tr><th>作业</th><th>当前运行态</th><th>定时计划</th><th>下次触发</th></tr></thead>
        <tbody>
          <tr v-for="job in filteredJobs" :key="job.job_id" :class="{ selected: current === job }"
            @click="!pending && current !== job && refresh('', job.job_id)">
            <td>
              <div class="job-row-lead">
                <input
                  v-if="data.can_schedule"
                  type="checkbox"
                  class="job-row-check"
                  :aria-label="`选择作业 ${job.display_name || job.entry}`"
                  :checked="selectedSet.has(job.job_id)"
                  :disabled="pending || (!selectedSet.has(job.job_id) && selectedJobIds.length >= 50)"
                  @click.stop
                  @change="toggleJobSelection(job.job_id)"
                />
                <button class="build" :disabled="pending" :aria-pressed="current === job" :title="job.job_id">
                <Box :size="21" />
                <span>
                  <b>{{ job.display_name || job.entry }}</b>
                  <code>{{ job.display_name ? `${job.entry} · ` : '' }}{{ job.job_id.slice(0, 12) }}</code>
                  <span
                    v-if="
                      job.owner ||
                      job.tags.length ||
                      job.effective_resource_profile ||
                      job.auto_recovery_policy?.enabled
                    "
                    class="job-meta-inline"
                  >
                    <span v-if="job.owner" class="meta-chip">
                      <User :size="11" />{{ job.owner.username ?? job.owner.account_id.slice(0, 10) }}
                    </span>
                    <span
                      v-if="job.effective_resource_profile"
                      class="meta-chip mono"
                      :title="`${job.effective_resource_profile.label} · ${job.effective_resource_profile.slots} 槽`"
                    >
                      {{ job.effective_resource_profile.name }}
                    </span>
                    <span v-if="job.auto_recovery_policy?.enabled" class="meta-chip">
                      自动恢复
                    </span>
                    <span v-for="tag in job.tags.slice(0, 3)" :key="tag" class="meta-chip tag-chip">
                      <Tag :size="10" />{{ tag }}
                    </span>
                    <span v-if="job.tags.length > 3" class="muted">+{{ job.tags.length - 3 }}</span>
                  </span>
                </span>
              </button>
              </div>
            </td>
            <td>
              <template v-if="job.active_run">
                <span
                  class="status"
                  :class="{ ready: job.active_run.control_status === 'running' }"
                  :data-state="job.active_run.control_status ?? 'unobserved'"
                >
                  {{ activeRunLabel(job.active_run) }}
                </span>
                <button
                  type="button"
                  class="run-link sub"
                  @click.stop="emit('run', job.active_run.crawl_run_id)"
                >
                  <code>{{ job.active_run.crawl_run_id.slice(0, 12) }}</code>
                </button>
              </template>
              <template v-else>
                <span class="status neutral">空闲</span>
                <span v-if="job.last_run" class="sub">
                  最近：{{ verdicts[job.last_run.acceptance_status] }}
                </span>
              </template>
              <span v-if="job.pending_trigger" class="sub pending-chip">
                {{
                  job.pending_trigger.state === 'STOPPING_OLD'
                    ? '停旧待启'
                    : `排队等待${job.pending_trigger.coalesced_count > 0 ? ` (+${job.pending_trigger.coalesced_count})` : ''}`
                }}
              </span>
            </td>
            <td>
              <span class="status" :class="{ ready: job.schedule?.enabled, neutral: !job.schedule }">
                {{ !job.schedule ? '未配置' : job.schedule.enabled ? '已启用' : '已暂停' }}
              </span>
              <code v-if="job.schedule" class="sub">{{ formatScheduleLabel(job.schedule) }}</code>
              <span v-if="job.schedule && !job.schedule.enabled && job.schedule.pause_reason" class="sub pause-note">
                原因：{{ job.schedule.pause_reason }}
              </span>
            </td>
            <td>
              <time v-if="job.schedule?.next_at" :datetime="job.schedule.next_at">{{ next(job.schedule) }}</time>
              <span v-else>—</span>
              <code v-if="job.schedule" class="sub">{{ job.schedule.timezone }}</code>
            </td>
          </tr>
        </tbody>
      </table>
      <p v-else class="empty">{{ data.jobs.length ? '当前筛选条件下暂无作业' : '此环境暂无作业' }}</p>
    </section>

    <section v-if="current" class="panel versions job-detail" aria-label="作业详情">
      <header>
        <div class="job-title">
          <Box :size="26" />
          <div>
            <h2 :title="current.job_id">
              {{ current.display_name || current.entry }}
              <span v-if="current.display_name" class="badge">{{ current.entry }}</span>
            </h2>
            <span>
              <Server :size="15" />部署 {{ current.deployment_id }} · 执行修订 {{ current.revision }} · 信息修订 {{ current.metadata_revision }}
            </span>
          </div>
        </div>
        <div class="job-actions">
          <ElButton v-if="data.can_edit_metadata" :disabled="pending" @click="open('metadata')">
            <Pencil :size="15" />编辑信息
          </ElButton>
          <ElButton v-if="data.can_edit_metadata" :disabled="pending" @click="open('policy')">
            <SlidersHorizontal :size="15" />运行策略
          </ElButton>
          <ElButton
            v-if="current.schedule && data.can_schedule"
            :disabled="pending"
            @click="current.schedule.enabled ? open('pause') : dispatch(current, 'resume')"
          >
            <component :is="current.schedule.enabled ? Pause : Play" :size="16" />
            {{ current.schedule.enabled ? '暂停计划' : '恢复计划' }}
          </ElButton>
          <ElButton :disabled="pending" @click="open('schedule')">
            <CalendarDays :size="16" />
            {{ !data.can_schedule ? '计划预览' : current.schedule ? '编辑计划' : '配置计划' }}
          </ElButton>
          <ElButton
            v-if="current.active_run && current.active_run.actions.stop.enabled"
            type="danger"
            plain
            :disabled="pending"
            @click="open('stop')"
          >
            <Square :size="14" />停止当前运行
          </ElButton>
          <ElButton v-if="data.can_start" :disabled="pending" @click="open('dry_run')">
            <FlaskConical :size="15" />样本试运行
          </ElButton>
          <ElButton v-if="data.can_start" :disabled="pending" type="primary" @click="handleStartClick(current)">
            <Play :size="16" />{{ retry.has(current.job_id) ? '核对上次启动' : '立即执行' }}
          </ElButton>
        </div>
      </header>

      <div v-if="current.active_run" class="active-run-banner">
        <div>
          <strong>{{ current.active_run.is_dry_run ? '当前活跃试运行：' : '当前活跃运行：' }}</strong>
          <span v-if="current.active_run.is_dry_run" class="badge warn" style="margin-right: 6px">样本试运行</span>
          <span class="status" :class="{ ready: current.active_run.control_status === 'running' }">
            {{ activeRunLabel(current.active_run) }}
          </span>
          <span class="muted"> · 验收 {{ verdicts[current.active_run.acceptance_status] }}</span>
        </div>
        <button type="button" class="run-link" @click="emit('run', current.active_run.crawl_run_id)">
          查看运行详情 <code>{{ current.active_run.crawl_run_id }}</code>
        </button>
      </div>

      <div v-if="current.pending_trigger" class="pending-banner">
        <div>
          <template v-if="current.pending_trigger.state === 'STOPPING_OLD'">
            <strong>停旧启新进行中：</strong>
            等待旧运行
            <button
              v-if="current.pending_trigger.target_run_id"
              type="button"
              class="run-link"
              @click="emit('run', current.pending_trigger.target_run_id)"
            >
              <code>{{ current.pending_trigger.target_run_id }}</code>
            </button>
            核实退出并释放作业槽后再受理（截止 {{ formatUtcShort(current.pending_trigger.deadline_at) }}）。
          </template>
          <template v-else>
            <strong>单槽合并等待中：</strong>
            来源 {{ current.pending_trigger.source === 'manual' ? '手动' : '计划' }}
            <span v-if="current.pending_trigger.caller"> · 调用方 {{ current.pending_trigger.caller }}</span>
            <span v-if="current.pending_trigger.coalesced_count > 0">
              · 已合并 {{ current.pending_trigger.coalesced_count }} 次重叠触发
            </span>
            <span v-if="current.pending_trigger.parameter_digest">
              · 参数摘要 <code>{{ current.pending_trigger.parameter_digest.slice(0, 12) }}</code>
            </span>
            <span v-if="current.pending_trigger.parameter_keys?.length">
              · 参数字段 {{ current.pending_trigger.parameter_keys.join('、') }}
            </span>
            <span v-if="current.pending_trigger.origin_trigger_id">
              · 原触发 <code>{{ current.pending_trigger.origin_trigger_id }}</code>
            </span>
            · 截止 {{ formatUtcShort(current.pending_trigger.deadline_at) }}。
          </template>
          <span v-if="current.pending_trigger.selected_trigger_id && current.pending_trigger.selected_trigger_id !== current.pending_trigger.origin_trigger_id">
            · 当前触发 <code>{{ current.pending_trigger.selected_trigger_id }}</code>
          </span>
        </div>
        <ElButton
          v-if="data.can_stop"
          size="small"
          type="warning"
          plain
          :disabled="pending"
          @click="open('cancel_pending')"
        >
          <XCircle :size="14" />取消等待
        </ElButton>
      </div>

      <div
        v-if="current.schedule && !current.schedule.enabled && current.schedule.pause_reason"
        class="warning"
        style="margin: 12px 0"
      >
        定时计划已暂停 · 原因：{{ current.schedule.pause_reason }}
      </div>

      <div class="job-meta-card">
        <dl class="job-meta-grid">
          <dt>负责人</dt>
          <dd>
            <template v-if="current.owner">
              <strong>{{ current.owner.username ?? current.owner.account_id }}</strong>
              <span v-if="!current.owner.active_in_scope" class="badge warn" style="margin-left: 6px">已无当前环境权限</span>
            </template>
            <span v-else class="muted">未指定</span>
          </dd>
          <dt>标签</dt>
          <dd>
            <span v-if="!current.tags.length" class="muted">—</span>
            <span v-for="t in current.tags" :key="t" class="meta-chip tag-chip" style="margin-right: 6px">{{ t }}</span>
          </dd>
          <dt>参数与恢复</dt>
          <dd>
            <span v-if="!current.parameters" class="stale">参数与当前版本不兼容</span>
            <span v-else-if="!Object.keys(current.parameters).length" class="muted">无额外参数</span>
            <code v-else>{{ Object.entries(current.parameters).map(([k, v]) => `${k}=${v}`).join(' · ') }}</code>
            <span v-if="current.recovery_mode !== 'none'" class="badge" style="margin-left: 8px">
              {{ modes[current.recovery_mode] }}
            </span>
          </dd>
          <dt>重叠策略</dt>
          <dd>{{ formatMutexSummary(current.mutex_rules) }}</dd>
          <dt>资源规格</dt>
          <dd>
            <code class="badge">{{ current.effective_resource_profile?.name || current.resource_profile || 'http-small' }}</code>
            <span v-if="current.effective_resource_profile" class="muted" style="margin-left: 6px">
              {{ current.effective_resource_profile.label }} · {{ current.effective_resource_profile.slots }} 槽 ·
              {{ formatProfileLimits(current.effective_resource_profile) }}
            </span>
            <span class="muted" style="margin-left: 6px">
              （{{ current.resource_profile ? '作业覆盖' : '入口默认' }}）
            </span>
          </dd>
          <dt>自动恢复</dt>
          <dd>
            <span :class="current.auto_recovery_policy?.enabled ? 'badge warn' : 'muted'">
              {{ formatAutoRecoverySummary(current.auto_recovery_policy) }}
            </span>
          </dd>
          <template v-if="current.runner_type === 'python_script' || current.session_binding">
            <dt>执行与验收</dt>
            <dd>
              <code class="badge">{{ current.runner_type || 'strider' }}</code>
              <code v-if="current.runtime_stack" class="badge" style="margin-left: 6px">{{ current.runtime_stack }}</code>
              <code v-if="current.settlement_adapter" class="badge" style="margin-left: 6px">{{ current.settlement_adapter }}</code>
              <span v-if="current.session_binding" class="muted" style="margin-left: 6px">
                会话引用 <code>{{ current.session_binding.ref }}</code>（{{ current.session_binding.allow_concurrent ? '允许并发' : '独占互斥' }}）
              </span>
            </dd>
          </template>
          <template v-if="current.last_dry_run">
            <dt>最近试运行</dt>
            <dd>
              <span class="badge warn" style="margin-right: 6px">样本试运行</span>
              <button type="button" class="run-link" @click="emit('run', current.last_dry_run.crawl_run_id)">
                <code>{{ current.last_dry_run.crawl_run_id }}</code>
              </button>
              <span class="muted" style="margin-left: 6px">
                {{ states[current.last_dry_run.control_status ?? 'unobserved'] }} · 验收 {{ verdicts[current.last_dry_run.acceptance_status] }}
              </span>
            </dd>
          </template>
          <template v-if="current.source_summary || current.sink_summary">
            <dt>来源 / 输出</dt>
            <dd>{{ current.source_summary || '—' }} → {{ current.sink_summary || '—' }}</dd>
          </template>
          <template v-if="current.description">
            <dt>业务说明</dt>
            <dd>{{ current.description }}</dd>
          </template>
          <template v-if="current.runbook_note">
            <dt>运维说明</dt>
            <dd style="white-space: pre-wrap">{{ current.runbook_note }}</dd>
          </template>
        </dl>
      </div>

      <p v-for="(value, sink) in current.min_inserted" :key="sink" class="minimum">{{ sink }} · 最低新增 {{ value }}</p>
      <p v-for="(value, artifactId) in current.min_records" :key="'art-' + artifactId" class="minimum">产物 {{ artifactId }} · 最低记录数 {{ value }}</p>
      <p v-if="notice" class="notice" role="status">{{ notice }}</p>

      <template v-if="data.recent_dry_runs?.length">
        <h3>近期样本试运行对比（最近 {{ data.recent_dry_runs.length }} 次）</h3>
        <table class="dry-run-compare-table" aria-label="近期样本试运行对比">
          <thead>
            <tr>
              <th>试运行 / 时间（UTC）</th>
              <th>状态 / 验收</th>
              <th>参数差异（相对默认）</th>
              <th>耗时 / 脚本指标</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="dr in data.recent_dry_runs" :key="dr.crawl_run_id">
              <td>
                <button type="button" class="run-link" @click="emit('run', dr.crawl_run_id)">
                  <code>{{ dr.crawl_run_id.slice(0, 14) }}</code>
                </button>
                <time class="sub" :datetime="dr.created_at">
                  {{ dr.created_at.slice(0, 19).replace('T', ' ') }}
                </time>
              </td>
              <td>
                <span
                  class="status"
                  :class="{ ready: dr.control_status === 'succeeded', neutral: !dr.control_status }"
                >
                  {{ states[dr.control_status ?? 'unobserved'] }}
                </span>
                <span class="sub">
                  验收 {{ verdicts[dr.acceptance_status] }}
                  <template v-if="dr.exit_code !== null"> · exit {{ dr.exit_code }}</template>
                </span>
              </td>
              <td>
                <div v-if="dryRunDiffsById[dr.crawl_run_id]?.length" class="dry-diff-list">
                  <span
                    v-for="diff in dryRunDiffsById[dr.crawl_run_id]"
                    :key="diff.key"
                    class="meta-chip mono"
                    :title="diff.baseline !== null ? `默认：${diff.baseline}` : '作业默认无此键'"
                  >
                    {{ diff.key }}={{ diff.value }}
                  </span>
                </div>
                <span v-else class="muted">与默认参数一致</span>
                <span v-if="dr.dry_run_options?.timeout_seconds" class="sub mono">
                  超时上限 {{ dr.dry_run_options.timeout_seconds }}s
                </span>
              </td>
              <td class="mono">
                <span>{{ formatDurationShort(dr.duration_seconds) }}</span>
                <span
                  v-if="dr.script_processed !== null || dr.script_written !== null || dr.script_errors !== null"
                  class="sub"
                >
                  处理 {{ dr.script_processed ?? '—' }} · 写入 {{ dr.script_written ?? '—' }} · 错误 {{ dr.script_errors ?? '—' }}
                </span>
                <span v-else-if="dr.current_stage" class="sub">阶段 {{ dr.current_stage }}</span>
              </td>
              <td>
                <ElButton
                  v-if="data.can_start && current.parameters !== null"
                  size="small"
                  :disabled="pending || retry.has(current.job_id)"
                  :title="retry.has(current.job_id) ? '请先核对上次启动状态' : '将该次试运行参数预填至正式执行确认弹窗'"
                  @click="startFromDryRun(current, dr)"
                >
                  <Play :size="13" />用此参数正式执行
                </ElButton>
                <span v-else class="muted">—</span>
              </td>
            </tr>
          </tbody>
        </table>
      </template>

      <h3>最近触发</h3>
      <p v-if="!data.recent.length" class="empty">暂无触发记录</p>
      <table v-else aria-label="最近触发">
        <thead><tr><th>时间（UTC）</th><th>来源</th><th>决定</th><th>运行或原因</th></tr></thead>
        <tbody>
          <tr v-for="record in data.recent" :key="record.trigger_id" :title="record.trigger_id">
            <td><time :datetime="record.scheduled_at ?? record.created_at">
              {{ (record.scheduled_at ?? record.created_at).slice(0, 19).replace('T', ' ') }}
            </time><span class="mobile"> UTC</span></td>
            <td>
              {{
                record.source === 'dry_run'
                  ? '样本试运行'
                  : record.source === 'auto_recovery'
                    ? '自动恢复'
                    : record.source === 'rerun'
                      ? '重跑'
                      : record.source === 'schedule'
                        ? '计划'
                        : '手动'
              }}
            </td>
            <td>
              <span
                class="status"
                :class="{ ready: record.decision === 'ACCEPTED', queued: record.decision === 'QUEUED' }"
              >
                {{ labels[record.decision] }}
              </span>
            </td>
            <td>
              <span v-if="!record.crawl_run_id">{{ explanation(record) }}</span>
              <button v-if="record.crawl_run_id" class="run-link" @click="emit('run', record.crawl_run_id)">
                <code>{{ record.crawl_run_id }}</code>
              </button>
              <button v-else-if="record.blocked_by" class="run-link sub" @click="emit('run', record.blocked_by)">
                <code>{{ record.blocked_by }}</code>
              </button>
            </td>
          </tr>
        </tbody>
      </table>
    </section>

    <CreateJob v-if="modal === 'create' && data.creation && 'entries' in data.creation"
      :scope="props" :options="data.creation" :can-start="data.can_start" @close="handleCreateClosed" />
    <ScheduleEditor v-if="modal === 'schedule' && current" :scope="props" :job="current"
      :writable="data.can_schedule" @close="saved => refresh(saved ? '计划已保存。' : '')" />
    <EditJobMetadata v-if="modal === 'metadata' && current" :scope="props" :job="current"
      @close="saved => refresh(saved ? '作业业务信息已更新。' : '')" />
    <EditJobPolicy v-if="modal === 'policy' && current" :scope="props" :job="current"
      @close="saved => refresh(saved ? '作业运行策略已更新。' : '')" />

    <ActionDialog
      v-if="modal === 'cancel_pending' && current?.pending_trigger"
      title="取消等待中的触发"
      :scope="`${props.projectId} / ${props.environment} · ${current.display_name || current.entry}`"
      :identifier="current.pending_trigger.id"
      :consequence="
        current.pending_trigger.state === 'STOPPING_OLD'
          ? '取消后将不再自动启动新运行，但已向旧运行发出的停止请求不会被撤回，旧运行仍将按退出证明自然收敛。'
          : '取消后将清空当前等待槽，后续重叠触发会重新按作业重叠策略判定。'
      "
      tone="warning"
      width="500px"
      :busy="pending"
      @close="cancelModal"
    >
      <template #footer>
        <ElButton :disabled="pending" @click="cancelModal">返回</ElButton>
        <ElButton type="warning" :loading="pending" @click="dispatch(current, 'cancel_pending')">
          确认取消等待
        </ElButton>
      </template>
    </ActionDialog>

    <ActionDialog
      v-if="modal === 'batch_pause' && selectedJobs.length"
      title="批量暂停定时计划"
      :scope="`${props.projectId} / ${props.environment}`"
      :identifier="`已选 ${selectedJobs.length} 个作业`"
      consequence="仅暂停所选作业未来的定时触发，不会停止正在运行的实例；未配置计划或已暂停的作业将按实情跳过或保持不变。恢复后不补跑暂停期间错过的时刻。"
      tone="warning"
      width="520px"
      :busy="pending"
      @close="cancelModal"
    >
      <label style="margin-top: 0">
        统一暂停原因（可选，写入所选作业的计划说明与审计）
        <ElInput
          v-model="batchPauseReason"
          maxlength="256"
          placeholder="例如：上游接口维护窗口 02:00-04:00"
          :disabled="pending"
        />
      </label>
      <template #footer>
        <ElButton :disabled="pending" @click="cancelModal">取消</ElButton>
        <ElButton type="warning" :loading="pending" @click="submitBatchSchedule(false)">
          确认批量暂停（{{ selectedJobs.length }}）
        </ElButton>
      </template>
    </ActionDialog>

    <ActionDialog
      v-if="modal === 'batch_resume' && selectedJobs.length"
      title="批量恢复定时计划"
      :scope="`${props.projectId} / ${props.environment}`"
      :identifier="`已选 ${selectedJobs.length} 个作业`"
      consequence="将恢复所选作业的定时计划并从当前时刻重新计算下次触发（不补跑暂停期间错过的时刻）；未配置计划或已过期的单次计划会自动安全跳过。"
      tone="info"
      width="520px"
      :busy="pending"
      @close="cancelModal"
    >
      <template #footer>
        <ElButton :disabled="pending" @click="cancelModal">取消</ElButton>
        <ElButton type="primary" :loading="pending" @click="submitBatchSchedule(true)">
          确认批量恢复（{{ selectedJobs.length }}）
        </ElButton>
      </template>
    </ActionDialog>

    <ActionDialog
      v-if="modal === 'pause' && current"
      title="暂停定时计划"
      :scope="`${props.projectId} / ${props.environment} · ${current.display_name || current.entry}`"
      :identifier="current.job_id"
      :consequence="
        current.active_run
          ? '仅停止产生未来的定时触发，不会停止当前正在运行中的实例。恢复计划后，暂停期间错过的时刻不会补跑。'
          : '暂停后不再产生新的定时触发。恢复计划后，暂停期间错过的时刻不会补跑。'
      "
      tone="warning"
      width="500px"
      :busy="pending"
      @close="cancelModal"
    >
      <label style="margin-top: 0">
        暂停原因（可选，便于团队交接与后续复查）
        <ElInput
          v-model="pauseReasonInput"
          maxlength="256"
          placeholder="例如：上游接口维护，预计明天恢复"
          :disabled="pending"
        />
      </label>
      <template #footer>
        <ElButton :disabled="pending" @click="cancelModal">取消</ElButton>
        <ElButton type="warning" :loading="pending" @click="dispatch(current, 'pause')">确认暂停计划</ElButton>
      </template>
    </ActionDialog>

    <ActionDialog
      v-if="modal === 'stop' && current?.active_run"
      title="停止当前运行"
      :scope="`${props.projectId} / ${props.environment} · ${current.display_name || current.entry}`"
      :identifier="current.active_run.crawl_run_id"
      consequence="只请求停止当前这一轮运行，不会暂停定时计划。已提交数据保留且不会回滚，停止结果以可信退出证明为准。"
      tone="danger"
      width="500px"
      :busy="pending"
      @close="cancelModal"
    >
      <template #footer>
        <ElButton :disabled="pending" @click="cancelModal">取消</ElButton>
        <ElButton type="danger" :loading="pending" @click="dispatch(current, 'stop')">确认停止当前运行</ElButton>
      </template>
    </ActionDialog>

    <ActionDialog
      v-if="modal === 'manual_start' && current"
      title="立即执行（确认本次参数）"
      :scope="`${props.projectId} / ${props.environment} · 部署 ${current.deployment_id}`"
      :identifier="`${current.display_name || current.entry} · 修订 #${current.revision}`"
      consequence="将按当前作业绑定部署版本发起一次手动执行；此处修改的参数仅作用于本次运行，不会改动作业默认参数。"
      width="520px"
      :busy="pending"
      :error="manualParamError"
      @close="cancelModal"
    >
      <p v-if="manualStartSourceRun" class="notice" style="margin: 0 0 12px; font-size: 12.5px">
        已从样本试运行 <code>{{ manualStartSourceRun }}</code> 预填参数；确认后将发起正式运行（不改动默认参数）。
      </p>
      <div v-if="manualStartDriftNotes.length" class="warning" style="margin: 0 0 12px; font-size: 12.5px">
        <strong>参数 Schema 漂移提示（请核对后提交）：</strong>
        <ul style="margin: 4px 0 0; padding-left: 18px">
          <li v-for="(note, idx) in manualStartDriftNotes" :key="idx">{{ note }}</li>
        </ul>
      </div>
      <form id="manual-start-form" @submit.prevent="confirmManualStart(current)" @input="manualParamError = ''">
        <ParameterFields
          v-if="current.parameter_schema && Object.keys(current.parameter_schema).length"
          v-model="manualParamFields"
          :schema="current.parameter_schema"
          :disabled="pending"
        />
        <p v-else class="muted" style="margin: 0; font-size: 13px">
          当前入口无额外业务参数，确认后将直接按当前作业配置发起一次正式运行。
        </p>
      </form>
      <template #footer>
        <ElButton :disabled="pending" @click="cancelModal">取消</ElButton>
        <ElButton type="primary" :loading="pending" form="manual-start-form" native-type="submit">确认立即执行</ElButton>
      </template>
    </ActionDialog>
    <ActionDialog
      v-if="modal === 'dry_run' && current"
      title="受控样本试运行"
      :scope="`${props.projectId} / ${props.environment} · 部署 ${current.deployment_id}`"
      :identifier="`${current.display_name || current.entry} · 修订 #${current.revision}`"
      consequence="试运行不进入等待槽、绝不替换正在运行的正式任务，且结果严格隔离于正式 SLA 统计、自动恢复与告警通知（退出码与产物契约照常独立核验）。"
      tone="info"
      width="520px"
      :busy="pending"
      :error="manualParamError"
      @close="cancelModal"
    >
      <form id="dry-run-form" @submit.prevent="confirmDryRun(current)" @input="manualParamError = ''">
        <ParameterFields
          v-if="current.parameter_schema && Object.keys(current.parameter_schema).length"
          v-model="manualParamFields"
          :schema="current.parameter_schema"
          :disabled="pending"
        />
        <label v-if="current.runner_type === 'python_script' || current.entry_kind === 'PythonScript'">
          试运行超时上限（可选，仅允许收紧，默认 ≤ 300 秒）
          <ElInput
            v-model="dryRunTimeout"
            inputmode="numeric"
            placeholder="留空按默认安全上限（min(脚本超时, 300s)）"
            :disabled="pending"
          />
        </label>
        <p class="muted" style="margin-top: 8px; font-size: 12.5px">
          PythonScript 运行时将自动注入受控环境变量 <code>STRIDER_DRY_RUN=1</code>，脚本可据此主动缩减样本量。
        </p>
      </form>
      <template #footer>
        <ElButton :disabled="pending" @click="cancelModal">取消</ElButton>
        <ElButton type="primary" :loading="pending" form="dry-run-form" native-type="submit">发起样本试运行</ElButton>
      </template>
    </ActionDialog>
  </template>
</template>

<script setup lang="ts">
import { computed, onUnmounted, ref, watch } from 'vue'
import { ElButton } from 'element-plus'
import { message, roles, type Detail as Project } from '../api'
import { control, exits, readRunEvents, states, utc, verdicts, type Detail, type Status } from '../api/runs'

const props = defineProps<{ run: Detail; role: Project['role']; selectedExecutionId?: string }>()
const emit = defineEmits<{ 'select-execution': [executionId: string] }>()
const mode = ref<'live' | 'history'>('live')
const pagedEvents = ref<Detail['events']>()
const pagedTotal = ref<number | null>(null)
const loadedMemberId = ref<string | null>(null)
const pageCursor = ref<string | null>(null)
const tailCursor = ref<string | null>(null)
const hasMore = ref(false)
const loadingEvents = ref(false)
const pageError = ref('')
const memberFilter = ref<string>('')
let requestSeq = 0
let disposed = false

const isCooperative = computed(() => Boolean(props.run.cooperation))
const activeMemberExecutionId = computed(() => {
  if (!isCooperative.value) return undefined
  if (memberFilter.value && memberFilter.value !== props.run.execution_id) return memberFilter.value
  return undefined
})

const displayedEvents = computed(() =>
  mode.value === 'history' && pagedEvents.value ? pagedEvents.value : props.run.events,
)
const displayedTotal = computed(() =>
  mode.value === 'history' && pagedTotal.value !== null ? pagedTotal.value : props.run.events_total,
)

const newEventsDelta = computed(() => {
  if (mode.value !== 'history' || !pagedEvents.value || hasMore.value || activeMemberExecutionId.value) return 0
  const total = props.run.events_total ?? props.run.events.length
  return Math.max(0, total - pagedEvents.value.length)
})

function priorCommitText(attempt: Detail['attempts'][number]) {
  const count = attempt.prior_key_count ?? attempt.prior_keys?.length
  return count == null ? '接续前提交数量未知' : `接续前已提交 ${count} 件`
}

function resetHistory() {
  requestSeq++
  mode.value = 'live'
  pagedEvents.value = undefined
  pagedTotal.value = null
  loadedMemberId.value = null
  pageCursor.value = null
  tailCursor.value = null
  hasMore.value = false
  loadingEvents.value = false
  pageError.value = ''
}

watch(() => props.run.crawl_run_id, () => {
  memberFilter.value = ''
  resetHistory()
})

watch(
  [() => props.selectedExecutionId, () => props.run.execution_id],
  ([selected, repId]) => {
    if (!isCooperative.value) return
    const next = selected || repId
    memberFilter.value = next
    if (next && next !== repId) {
      if (loadedMemberId.value !== next) {
        loadMoreEvents(true, next)
      }
    } else if (loadedMemberId.value !== null) {
      resetHistory()
    }
  },
  { immediate: true },
)

function onSelectMember(value: string) {
  memberFilter.value = value
  if (value) emit('select-execution', value)
  if (value && value !== props.run.execution_id) {
    loadMoreEvents(true, value)
  } else {
    resetHistory()
  }
}

onUnmounted(() => {
  disposed = true
  requestSeq++
})

async function loadMoreEvents(reset = false, explicitExecutionId?: string) {
  if (!reset && loadingEvents.value) return
  const runId = props.run.crawl_run_id
  const targetExec = explicitExecutionId !== undefined ? explicitExecutionId : activeMemberExecutionId.value
  const seq = ++requestSeq
  loadingEvents.value = true
  pageError.value = ''
  if (reset) {
    pagedEvents.value = undefined
    pagedTotal.value = null
    pageCursor.value = null
    tailCursor.value = null
    hasMore.value = false
    loadedMemberId.value = targetExec ?? null
  }
  try {
    const cursor = reset ? undefined : (pageCursor.value ?? tailCursor.value ?? undefined)
    const res = await readRunEvents(runId, {
      cursor,
      limit: 100,
      direction: 'asc',
      executionId: targetExec,
    })
    if (disposed || seq !== requestSeq || props.run.crawl_run_id !== runId) return
    mode.value = 'history'
    pagedEvents.value = reset || !pagedEvents.value ? res.items : [...pagedEvents.value, ...res.items]
    pagedTotal.value = res.total_count
    loadedMemberId.value = targetExec ?? null
    pageCursor.value = res.next_cursor
    if (res.tail_cursor) {
      tailCursor.value = res.tail_cursor
    } else if (res.next_cursor) {
      tailCursor.value = res.next_cursor
    }
    hasMore.value = res.has_more
  } catch (e) {
    if (disposed || seq !== requestSeq || props.run.crawl_run_id !== runId) return
    pageError.value = message(e)
  } finally {
    if (!disposed && seq === requestSeq) loadingEvents.value = false
  }
}

const sources: Record<string, string> = {
  assessment: '验收评估',
  control: '控制观测',
  receipt: 'Worker 回执',
  exit: '退出证明',
  release: '释放占用',
  conflict: '证据冲突',
  console: '平台操作',
  manual: '转人工',
  manual_close: '人工结案',
}

function describe(event: Detail['events'][number]) {
  return [
    event.action,
    event.outcome,
    event.reason,
    event.operator_id && '操作人 ' + event.operator_id,
    event.evidence_ref && '依据 ' + event.evidence_ref,
    event.status && (states[event.status as Status] ?? event.status),
    event.activation_stage,
    event.backend,
    event.exit_code != null && '退出码 ' + event.exit_code,
    event.acceptance_status && verdicts[event.acceptance_status],
    ...Object.entries(event.delivery_revisions ?? {}).map(([key, rev]) => key + ' 修订 ' + rev),
    ...(event.released?.map(c => c.kind + ' #' + c.generation) ?? []),
  ]
    .filter(Boolean)
    .join(' · ')
}
</script>

<template>
  <h3>停止依据</h3>
  <div class="run-note">
    <p v-if="run.actions.stop.disabled_reason === 'forbidden'">
      服务端未授予该运行的停止权限。项目角色：{{ roles[role] }} · 环境 {{ run.environment }}
    </p>
    <p v-else-if="run.actions.stop.disabled_reason === 'stop_requested'">
      已记录停止意图，等待控制端处理与退出核实。
    </p>
    <p v-else-if="run.actions.stop.disabled_reason === 'already_finished'">
      {{ run.exit_status === 'NOT_STARTED' ? '已确认不会启动此实例。' : '已观测到控制终态，不重复发送停止指令。' }}
    </p>
    <p v-else>可请求停止当前运行。停止意图不等于退出证明。</p>
    <p>
      目标 <code>{{ run.desired_state }}</code> · 控制 <strong>{{ control(run) }}</strong>
      · {{ exits[run.exit_status] }} · 退出码 <span class="mono">{{ run.exit_code ?? '—' }}</span>
    </p>
    <p>
      最后观测（UTC）<span class="mono">{{ utc(run.observed_at) }}</span>
      <template v-if="run.observation_failed_at">
        · 核对失败 <span class="mono">{{ utc(run.observation_failed_at) }}</span>
      </template>
    </p>
  </div>

  <template v-if="!isCooperative && run.attempts.length > 1">
    <h3>执行沿革</h3>
    <dl class="run-fields">
      <template v-for="attempt in run.attempts" :key="attempt.execution_id">
        <dt>第 {{ attempt.attempt }} 次</dt>
        <dd>
          <code>{{ attempt.execution_id }}</code> · {{ exits[attempt.exit_status] }}
          <template v-if="attempt.exit_code !== null"> · 退出码 {{ attempt.exit_code }}</template>
          <br />控制 ID <code>{{ attempt.control_run_id }}</code>
          <template v-if="attempt.resume_from !== null">
            <br />{{ priorCommitText(attempt) }}
            <template v-if="run.recovery_mode === 'checkpoint'"> · 从游标 {{ attempt.resume_from }} 续投</template>
          </template>
        </dd>
      </template>
    </dl>
  </template>

  <h3>冻结版本与实例</h3>
  <dl class="run-fields">
    <dt>运行</dt><dd><code>{{ run.crawl_run_id }}</code></dd>
    <dt>触发</dt><dd><code>{{ run.trigger_id }}</code></dd>
    <template v-if="run.schedule">
      <dt>计划</dt>
      <dd>
        <code v-if="run.schedule.kind === 'interval' && run.schedule.interval_seconds">
          固定间隔 {{ run.schedule.interval_seconds }}s（{{ run.schedule.interval_mode ?? 'fixed_rate' }}）
        </code>
        <code v-else-if="run.schedule.kind === 'date'">
          单次定时 {{ run.schedule.run_at ?? '—' }}
        </code>
        <code v-else>{{ run.schedule.cron }}</code>
        · {{ run.schedule.timezone }} · 修订 {{ run.schedule.revision }}
        · {{ utc(run.trigger.scheduled_at) }} UTC
      </dd>
    </template>
    <dt>作业</dt><dd><code>{{ run.job_id }}</code> · 修订 {{ run.job_revision }}</dd>
    <dt>参数</dt><dd><code>{{ JSON.stringify(run.parameters) }}</code></dd>
    <dt>发布</dt><dd>{{ run.release.id }} · Strider <code>{{ run.release.framework_version }}</code></dd>
    <dt>Git</dt><dd><code>{{ run.release.git_sha }}</code></dd>
    <dt>镜像</dt><dd><code>{{ run.release.image_digest }}</code></dd>
    <dt>部署</dt><dd><code>{{ run.deployment_id }}</code> · 配置修订 {{ run.config_revision }} · 绑定修订 {{ run.binding_revision }}</dd>
    <dt>执行</dt><dd><code>{{ run.execution_id }}</code> · Owner {{ run.owner_epoch ?? '—' }}</dd>
    <dt>实例</dt><dd>{{ run.instance.role }} · 槽位 {{ run.instance.slot }} · 第 {{ run.instance.attempt }} 次 · {{ run.spider_kind ?? run.entry }}</dd>
    <dt>控制 ID</dt><dd><code>{{ run.control_run_id }}</code></dd>
    <dt>Runtime ID</dt><dd><code>{{ run.runtime_run_id }}</code></dd>
    <dt>派发 / 激活</dt><dd><code>{{ run.dispatch_phase }}</code> / <code>{{ run.activation_stage ?? '—' }}</code></dd>
  </dl>

  <div class="run-row" style="margin-top: 20px">
    <h3 style="margin: 0">
      事件时间线 · UTC<template v-if="displayedTotal != null">（共 {{ displayedTotal }} 条）</template>
      <span class="muted" style="margin-left: 8px; font-size: 12px; font-weight: 400">
        {{ mode === 'history' ? '历史浏览模式' : '实时尾随模式' }}
      </span>
    </h3>
    <div style="display: flex; gap: 8px; align-items: center; flex-wrap: wrap">
      <select
        v-if="isCooperative"
        aria-label="按成员筛选事件"
        :value="memberFilter || run.execution_id"
        style="height: 28px; padding: 0 8px; border-radius: var(--radius-control); background: var(--surface-solid); border: 1px solid var(--border-strong); color: var(--text-primary); font-size: 12.5px"
        @change="onSelectMember(($event.target as HTMLSelectElement).value)"
      >
        <option v-for="m in run.attempts" :key="m.execution_id" :value="m.execution_id">
          {{ m.role === 'seeder' ? '投种者 (seeder)' : `消费者 #${m.slot ?? 0}` }}
          {{ m.execution_id === run.execution_id ? ' · 代表实例' : '' }}
        </option>
      </select>
      <ElButton
        v-if="mode === 'live' && run.events_truncated"
        size="small"
        :loading="loadingEvents"
        @click="loadMoreEvents(true)"
      >
        按页浏览全部历史
      </ElButton>
      <template v-else-if="mode === 'history'">
        <ElButton v-if="hasMore" size="small" :loading="loadingEvents" @click="loadMoreEvents(false)">
          加载下一页
        </ElButton>
        <ElButton
          v-else-if="newEventsDelta > 0"
          size="small"
          type="primary"
          :loading="loadingEvents"
          @click="loadMoreEvents(false)"
        >
          拉取新增事件（+{{ newEventsDelta }}）
        </ElButton>
        <ElButton v-if="!activeMemberExecutionId" size="small" @click="resetHistory">
          返回实时
        </ElButton>
        <ElButton v-else size="small" :loading="loadingEvents" @click="loadMoreEvents(true)">
          刷新该成员事件
        </ElButton>
      </template>
    </div>
  </div>

  <p v-if="mode === 'live' && run.events_truncated" class="muted" style="margin: 8px 0 10px; font-size: 13px">
    实时尾随默认展示最近 {{ run.events.length }} 条事件；点击右上角可按游标分页读取完整事件历史。
  </p>
  <p v-else-if="mode === 'history'" class="muted" style="margin: 8px 0 10px; font-size: 13px">
    当前处于历史分页快照（已载入 {{ displayedEvents.length }} 条）。<template v-if="newEventsDelta > 0">检测到 {{ newEventsDelta }} 条新事件，可点击「拉取新增事件」续读或「返回实时」。</template><template v-else>可随时点击「返回实时」继续跟随最新事件。</template>
  </p>
  <p v-if="pageError" role="alert" style="margin: 10px 0">{{ pageError }}</p>
  <table v-if="displayedEvents.length" class="events" aria-label="事件时间线" style="margin-top: 10px">
    <thead>
      <tr>
        <th>发生 / 观测</th>
        <th>来源</th>
        <th>记录</th>
      </tr>
    </thead>
    <tbody>
      <tr v-for="(event, i) in displayedEvents" :key="i">
        <td>
          <span class="mono">{{ utc(event.occurred_at) }}</span>
          <span class="sub mono">{{ utc(event.observed_at) }}</span>
        </td>
        <td>
          {{ sources[event.source] ?? event.source }}
          <span class="sub mono">Owner {{ event.owner_epoch ?? '—' }}</span>
        </td>
        <td>{{ describe(event) }}</td>
      </tr>
    </tbody>
  </table>
  <p v-else class="muted" style="margin-top: 10px">尚无已归档事件</p>
</template>

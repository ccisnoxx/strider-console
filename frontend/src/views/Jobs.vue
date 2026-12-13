<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { ElButton } from 'element-plus'
import { Box, CalendarDays, Pause, Play, Plus, Server } from 'lucide-vue-next'
import { message } from '../api'
import { session } from '../stores/session'
import { explanation, jobs, labels, modes, save, start } from '../api/jobs'
import type { Job, JobPage, Schedule, Scope } from '../api/jobs'
import CreateJob from '../components/CreateJob.vue'
import ScheduleEditor from '../components/ScheduleEditor.vue'
import './jobs.css'

const props = defineProps<Scope>()
const emit = defineEmits<{ role: [role: JobPage['role']]; run: [id: string] }>()
const data = ref<JobPage>()
const current = computed(() => data.value?.jobs.find(item => item.job_id === data.value?.selected_job_id))
const modal = ref<'create' | 'schedule'>()
const pending = ref(false)
const error = ref('')
const notice = ref('')
// 切换项目、环境或版本页后仍可核对；退出登录时随原会话一起丢弃。
const retry = session.value!.starts
let timer: number
let sequence = 0
let disposed = false

function next(plan: Schedule) {
  return new Date(plan.next_at!).toLocaleString('sv-SE', {
    timeZone: plan.timezone, year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit',
  })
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

function open(type: 'create' | 'schedule') {
  invalidate()
  notice.value = error.value = ''
  modal.value = type
}

async function refresh(info = '', id?: string) {
  modal.value = undefined
  pending.value = true
  error.value = ''
  notice.value = info
  await load(id)
  pending.value = false
}

// 丢失 HTTP 响应时按原调用键核对，不再产生新的手动决定。
async function dispatch(job: Job, action: 'start' | 'toggle') {
  if (pending.value) return
  invalidate()
  pending.value = true
  notice.value = error.value = ''
  try {
    if (action === 'start') {
      const key = retry.get(job.job_id) ?? crypto.randomUUID()
      retry.set(job.job_id, key)
      const result = await start(job, key)
      if (!disposed && retry.get(job.job_id) === key) retry.delete(job.job_id)
      const feedback = `手动触发${labels[result.decision]} · ${explanation(result)}`
      if (result.decision === 'ACCEPTED') notice.value = feedback
      else error.value = feedback
    } else {
      const result = await save(job, { enabled: !job.schedule!.enabled })
      notice.value = result.enabled ? '计划已恢复，暂停期间的时刻不补跑。' : '计划已暂停，已受理的运行不受影响。'
    }
  } catch (e) {
    error.value = message(e)
  } finally {
    await load(job.job_id)
    pending.value = false
  }
}
onMounted(() => load())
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
        <h2>作业列表 <span class="count">{{ data.jobs.length }}</span></h2>
        <ElButton v-if="data.creation" type="primary" :disabled="pending || 'reason' in data.creation"
          @click="open('create')"><Plus :size="18" />创建作业</ElButton>
      </header>
      <p v-if="data.creation && 'reason' in data.creation" class="warning">
        {{ data.creation.reason === 'no_default' ? '请先在版本页设置默认部署。' : '默认部署未就绪，请在版本页检查。' }}
      </p>
      <table v-if="data.jobs.length" aria-label="作业列表">
        <thead><tr><th>作业</th><th>参数</th><th>计划</th><th>下次触发</th></tr></thead>
        <tbody>
          <tr v-for="job in data.jobs" :key="job.job_id" :class="{ selected: current === job }"
            @click="!pending && current !== job && refresh('', job.job_id)">
            <td>
              <button class="build" :disabled="pending" :aria-pressed="current === job" :title="job.job_id">
                <Box :size="21" /><span><b>{{ job.entry }}</b><code>{{ job.job_id.slice(0, 12) }}</code></span>
              </button>
            </td>
            <td>
              <span v-if="!job.parameters">参数不兼容</span>
              <div v-else-if="!Object.keys(job.parameters).length">—</div>
              <div v-for="(value, key) in job.parameters" :key="key">{{ key }} = {{ value }}</div>
              <span v-if="job.recovery_mode !== 'none'" class="sub">{{ modes[job.recovery_mode] }}</span>
            </td>
            <td>
              <span class="status" :class="{ ready: job.schedule?.enabled, neutral: !job.schedule }">
                {{ !job.schedule ? '未配置' : job.schedule.enabled ? '已启用' : '已暂停' }}
              </span>
              <code v-if="job.schedule" class="sub">{{ job.schedule.cron }}</code>
            </td>
            <td>
              <time v-if="job.schedule?.next_at" :datetime="job.schedule.next_at">{{ next(job.schedule) }}</time>
              <span v-else>—</span>
              <code v-if="job.schedule" class="sub">{{ job.schedule.timezone }}</code>
            </td>
          </tr>
        </tbody>
      </table>
      <p v-else class="empty">此环境暂无作业</p>
    </section>
    <section v-if="current" class="panel versions job-detail" aria-label="作业详情">
      <header>
        <div class="job-title">
          <Box :size="26" />
          <div>
            <h2 :title="current.job_id">{{ current.entry }}</h2>
            <span><Server :size="15" />部署 {{ current.deployment_id }} · 作业修订 {{ current.revision }}</span>
          </div>
        </div>
        <div class="job-actions">
          <ElButton v-if="current.schedule && data.can_schedule" :disabled="pending"
            @click="dispatch(current, 'toggle')">
            <component :is="current.schedule.enabled ? Pause : Play" :size="17" />
            {{ current.schedule.enabled ? '暂停计划' : '恢复计划' }}
          </ElButton>
          <ElButton :disabled="pending" @click="open('schedule')">
            <CalendarDays :size="17" />
            {{ !data.can_schedule ? '计划预览' : current.schedule ? '编辑计划' : '配置计划' }}
          </ElButton>
          <ElButton v-if="data.can_start" :disabled="pending" type="primary" @click="dispatch(current, 'start')">
            <Play :size="17" />{{ retry.has(current.job_id) ? '核对上次启动' : '手动启动' }}
          </ElButton>
        </div>
      </header>
      <p v-for="(value, sink) in current.min_inserted" :key="sink" class="minimum">{{ sink }} · 最低新增 {{ value }}</p>
      <p v-if="notice" class="notice" role="status">{{ notice }}</p>
      <h3>最近触发</h3>
      <p v-if="!data.recent.length" class="empty">暂无触发记录</p>
      <table v-else aria-label="最近触发">
        <thead><tr><th>时间（UTC）</th><th>来源</th><th>决定</th><th>运行或原因</th></tr></thead>
        <tbody>
          <tr v-for="record in data.recent" :key="record.trigger_id" :title="record.trigger_id">
            <td><time :datetime="record.scheduled_at ?? record.created_at">
              {{ (record.scheduled_at ?? record.created_at).slice(0, 19).replace('T', ' ') }}
            </time><span class="mobile"> UTC</span></td>
            <td>{{ record.source === 'rerun' ? '重跑' : record.source === 'schedule' ? '计划' : '手动' }}</td>
            <td><span class="status" :class="{ ready: record.decision === 'ACCEPTED' }">{{ labels[record.decision] }}</span></td>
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
      :scope="props" :options="data.creation" @close="id => refresh(id ? '作业已创建。' : '', id)" />
    <ScheduleEditor v-if="modal === 'schedule' && current" :scope="props" :job="current"
      :writable="data.can_schedule" @close="saved => refresh(saved ? '计划已保存。' : '')" />
  </template>
</template>

<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref } from 'vue'
import { ElButton, ElDialog } from 'element-plus'
import { ArrowLeft, Layers, ScrollText, ShieldCheck, Square, SquareTerminal } from 'lucide-vue-next'
import { message, type Detail as ProjectDetail } from '../api'
import { control, delivery, evidence, exits, runDetail, stopRun, utc, verdicts, type Detail } from '../api/runs'
import DeliveryEvidence from '../components/DeliveryEvidence.vue'
import ExecutionEvents from '../components/ExecutionEvents.vue'
import InstanceLogs from '../components/InstanceLogs.vue'
import RecoveryActions from '../components/RecoveryActions.vue'
import RunIssues from '../components/RunIssues.vue'

const props = defineProps<{ id: string; role: ProjectDetail['role'] }>()
defineEmits<{ back: []; open: [id: string] }>()
const tabs = {
  delivery: { label: '交付证据', icon: Layers }, execution: { label: '执行与事件', icon: ScrollText },
  logs: { label: '实例日志', icon: SquareTerminal }, issues: { label: '异常处置', icon: ShieldCheck },
}
type Tab = keyof typeof tabs
const tab = ref<Tab>('delivery')
const run = ref<Detail>()
const stop = computed(() => run.value?.actions.stop)
const deliverySummaryText = computed(() => {
  const current = run.value
  if (!current) return ''
  if (current.batch_monitor?.origin === 'not_due') return '本次未开批'
  if (current.delivery_summaries?.length) return `已核对 ${current.delivery_summaries.length} 个目标端`
  if (current.run_result?.succeeded != null) return `成功请求 ${current.run_result.succeeded}`
  return '交付读数未知'
})
const reasons = {
  already_finished: '已结束，查看依据', forbidden: '无停止权限，查看依据', stop_requested: '已请求停止，查看依据',
}
const confirm = ref(false)
const busy = ref(false)
const error = ref('')
const notice = ref('')
const panel = ref<HTMLElement>()
let sequence = 0
let timer: number
let disposed = false

function invalidate() {
  clearTimeout(timer)
  sequence++
}

async function load() {
  if (disposed) return
  invalidate()
  const current = sequence
  error.value = ''
  try {
    const detail = await runDetail(props.id)
    if (current !== sequence) return
    run.value = detail
    if (detail.control_status === 'stopped' && detail.exit_status === 'VERIFIED') notice.value = ''
    if (!detail.settled && !detail.manual_review && detail.exit_status !== 'NOT_STARTED') {
      timer = window.setTimeout(load, 3000)
    }
  } catch (e) {
    if (current !== sequence) return
    run.value = undefined
    error.value = message(e)
  }
}

async function locate(target: Tab) {
  tab.value = target
  await nextTick()
  panel.value?.focus({ preventScroll: true })
  panel.value?.scrollIntoView({ block: 'nearest' })
}

function askStop() {
  invalidate()
  confirm.value = true
}

function cancel() {
  if (!confirm.value || busy.value) return
  confirm.value = false
  load()
}

async function submit() {
  if (busy.value || !stop.value?.enabled) return
  busy.value = true
  notice.value = ''
  try {
    const response = await stopRun(props.id)
    if (response.exit_status === 'NOT_STARTED') notice.value = '已确认未启动。'
    else if (['succeeded', 'failed', 'stopped'].includes(response.control_status ?? '')) {
      notice.value = '运行已结束，停止请求未改变终态。'
    } else notice.value = '停止请求已受理，请核对控制状态与退出证明。'
  } catch (e) {
    // 未确认时也重读原运行，不能把超时当成已停止或另建实例。
    notice.value = message(e)
  } finally {
    confirm.value = false
    await load()
    busy.value = false
  }
}

onMounted(load)
onUnmounted(() => {
  disposed = true
  invalidate()
})
</script>

<template>
  <section class="panel run-panel run-overview" aria-label="运行详情">
    <header class="run-row">
      <button class="run-link back" @click="$emit('back')"><ArrowLeft :size="20" />返回运行列表</button>
      <template v-if="run">
        <h2>{{ run.entry }}</h2>
        <code :title="run.crawl_run_id">{{ run.crawl_run_id.slice(0, 12) }}</code>
        <div v-if="stop" class="run-actions">
          <ElButton type="danger" plain :disabled="!stop.enabled || busy" @click="askStop">
            <Square :size="16" />停止运行
          </ElButton>
          <button v-if="stop.disabled_reason" class="run-link" @click="locate('execution')">
            {{ reasons[stop.disabled_reason] }}
          </button>
        </div>
      </template>
    </header>
    <p v-if="error" role="alert">{{ error }} <button class="run-link" @click="load">重新读取</button></p>
    <p v-else-if="!run" role="status">正在读取运行…</p>
    <template v-else>
      <p class="run-meta">{{ run.trigger.source === 'rerun' ? '独立重跑' : run.trigger.source === 'manual' ? '手动' : '计划' }} · {{ utc(run.created_at) }} UTC · 部署 {{ run.deployment_id }}</p>
      <p v-if="run.freshness === 'stale'" class="warning">
        观测已陈旧 · {{ run.stale_reason === 'observation_failed' ? '后台核对失败' : '超过 30 秒未更新' }}。
        上次观测：{{ utc(run.observed_at) }} UTC
      </p>
      <div class="verdicts">
        <div>
          控制与退出
          <b class="status" :data-state="run.control_status">{{ control(run) }}</b>
          <span>{{ exits[run.exit_status] }}<template v-if="run.exit_code !== null"> · 退出码 {{ run.exit_code }}</template></span>
        </div>
        <div>
          框架交付
          <b class="status" :data-state="run.delivery_status">{{ delivery[run.delivery_status] }}</b>
          <span>{{ deliverySummaryText }}</span>
        </div>
        <div>
          业务验收
          <b class="status" :data-state="run.acceptance_status">{{ verdicts[run.acceptance_status] }}</b>
          <span :data-state="run.evidence_status">{{ evidence[run.evidence_status] }}</span>
        </div>
      </div>
      <RecoveryActions v-if="run.local_operations.includes('recovery') && ['Spider', 'AirSpider'].includes(run.spider_kind ?? '')"
        :run="run" :operator="role === 'operator'" @refresh="load" @open="$emit('open', $event)" />
      <p v-if="notice" class="warning" role="status">{{ notice }}</p>
      <button v-if="run.risks.length || run.manual_review" class="issue-entry" @click="locate('issues')">
        {{ run.manual_review ? '需人工核对' : run.acceptance_status === 'PENDING' ? '等待验收' : '发现 ' + run.risks.length + ' 项风险' }} · 查看异常处置
      </button>
    </template>
  </section>
  <section v-if="run" class="panel run-panel run-inspector">
    <nav class="project-tabs" aria-label="运行证据">
      <button v-for="(item, key) in tabs" :key="key" :aria-pressed="tab === key" @click="tab = key">
        <component :is="item.icon" :size="20" />{{ item.label }}
      </button>
    </nav>
    <div ref="panel" tabindex="-1">
      <DeliveryEvidence v-if="tab === 'delivery'" :run="run" />
      <ExecutionEvents v-else-if="tab === 'execution'" :run="run" :role="role" />
      <InstanceLogs v-else-if="tab === 'logs'" :run="run" :key="run.execution_id + ':' + run.owner_epoch" />
      <RunIssues v-else :run="run" :role="role" @locate="locate" @refresh="load" />
    </div>
    <ElDialog v-if="confirm" :model-value="true" title="停止运行" width="500px" align-center
      :show-close="!busy" :close-on-click-modal="false" :close-on-press-escape="!busy" @close="cancel">
      <p class="scope">{{ run.project_id }} / {{ run.environment }} · {{ run.entry }}</p>
      <code>{{ run.crawl_run_id }}</code>
      <p class="plan-note">只请求停止这次运行，不暂停计划。已提交的数据会保留，停止是否完成以退出证据为准。</p>
      <template #footer>
        <ElButton :disabled="busy" @click="cancel">取消</ElButton>
        <ElButton type="danger" :loading="busy" @click="submit">确认停止</ElButton>
      </template>
    </ElDialog>
  </section>
</template>

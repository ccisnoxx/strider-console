<script setup lang="ts">
import { computed, nextTick, ref, watch } from 'vue'
import { useLatestRequest } from '../utils/useLatestRequest'
import { ElButton } from 'element-plus'
import { BarChart3, Layers, ScrollText, ShieldCheck, SquareTerminal } from 'lucide-vue-next'
import { message, type Detail as ProjectDetail } from '../api'
import { runDetail, stopRun, type Detail } from '../api/runs'
import ActionDialog from '../components/shared/ActionDialog.vue'
import RunStateSummary from '../components/shared/RunStateSummary.vue'
import AnomalyDrilldown from '../components/AnomalyDrilldown.vue'
import CooperativeGroup from '../components/CooperativeGroup.vue'
import DeliveryEvidence from '../components/DeliveryEvidence.vue'
import ExecutionEvents from '../components/ExecutionEvents.vue'
import InstanceLogs from '../components/InstanceLogs.vue'
import RecoveryActions from '../components/RecoveryActions.vue'
import RunIssues from '../components/RunIssues.vue'

const props = defineProps<{ id: string; role: ProjectDetail['role'] }>()
defineEmits<{ back: []; open: [id: string] }>()

const tabs = {
  delivery: { label: '交付证据', icon: Layers },
  quality: { label: '业务质量', icon: BarChart3 },
  execution: { label: '执行与事件', icon: ScrollText },
  logs: { label: '实例日志', icon: SquareTerminal },
  issues: { label: '异常处置', icon: ShieldCheck },
}
type Tab = keyof typeof tabs

const tab = ref<Tab>('delivery')
const run = ref<Detail>()
const selectedExecutionId = ref<string>()
const stop = computed(() => run.value?.actions.stop)
const confirm = ref(false)
const stopRequest = useLatestRequest()
const { loading: busy } = stopRequest
const details = useLatestRequest()
const { loading: reading } = details
const error = ref('')
const notice = ref('')
const panel = ref<HTMLElement>()
let refreshAfterRead = false

function refreshDelay(detail: Detail) {
  if (detail.manual_review) return
  const recovery = detail.auto_recovery_status
  if (recovery?.state === 'SCHEDULED' || recovery?.state === 'WAITING') {
    // 退避期间最多等 30 秒再检查一次，以便发现取消或人工接管。
    return Math.min(30000, Math.max(3000, (recovery.check_in_seconds ?? 0) * 1000))
  }
  if (recovery?.state === 'PENDING' || recovery?.state === 'EXECUTING') return 3000
  // 人工核销可以保留未结算的业务结果，此时原执行已无需继续对账。
  if (!detail.settled && !detail.manual_closed && detail.exit_status !== 'NOT_STARTED') return 3000
}

function load() {
  if (confirm.value) return
  // 操作完成时，已有读请求可能还在返回提交前的状态。丢弃该响应并合并为一次重读。
  if (reading.value) refreshAfterRead = true
  else readDetail()
}

function readDetail(): Promise<void> {
  refreshAfterRead = false
  error.value = ''
  return details.run(
    () => runDetail(props.id),
    detail => {
      if (refreshAfterRead) return readDetail()
      run.value = detail
      if (detail.control_status === 'stopped' && detail.exit_status === 'VERIFIED') notice.value = ''
      const delay = refreshDelay(detail)
      if (delay !== undefined) details.schedule(load, delay)
    },
    e => {
      if (refreshAfterRead) return readDetail()
      run.value = undefined
      error.value = message(e)
    },
  )
}

async function locate(target: Tab) {
  tab.value = target
  await nextTick()
  panel.value?.focus({ preventScroll: true })
  panel.value?.scrollIntoView({ block: 'nearest' })
}

function inspectMemberLogs(executionId: string) {
  selectedExecutionId.value = executionId
  locate('logs')
}

function inspectMemberEvents(executionId: string) {
  selectedExecutionId.value = executionId
  locate('execution')
}

watch([() => props.id, () => props.role], () => {
  details.invalidate()
  stopRequest.invalidate()
  run.value = undefined
  selectedExecutionId.value = undefined
  tab.value = 'delivery'
  confirm.value = false
  notice.value = ''
  load()
}, { immediate: true })

function askStop() {
  if (!stop.value?.enabled || busy.value) return
  details.invalidate()
  confirm.value = true
}

function cancel() {
  if (!confirm.value || busy.value) return
  confirm.value = false
  load()
}

function submit() {
  if (!confirm.value || busy.value || !stop.value?.enabled) return
  notice.value = ''
  function finish(text: string) {
    notice.value = text
    confirm.value = false
    // 未确认时也重读原运行，不能把超时当成已停止。
    load()
  }
  return stopRequest.run(
    () => stopRun(props.id),
    response => {
      if (response.exit_status === 'NOT_STARTED') finish('已确认未启动。')
      else if (['succeeded', 'failed', 'stopped'].includes(response.control_status ?? '')) {
        finish('运行已结束，停止请求未改变终态。')
      } else finish('停止请求已受理，请核对控制状态与退出证明。')
    },
    e => finish(message(e)),
  )
}
</script>

<template>
  <RunStateSummary
    :run="run"
    :busy="busy || reading || confirm"
    :error="error"
    :notice="notice"
    @back="$emit('back')"
    @reload="load"
    @stop="askStop"
    @locate="locate"
  >
    <template #recovery>
      <RecoveryActions
        v-if="
          run &&
          (run.local_operations.includes('recovery') ||
            run.local_operations.includes('rerun') ||
            Boolean(run.checkpoint) ||
            Boolean(run.auto_recovery_status?.attempt) ||
            Boolean(run.auto_recovery_attempts?.length) ||
            Boolean(run.auto_recovery_policy?.enabled))
        "
        :run="run"
        :operator="role === 'operator'"
        @refresh="load"
        @open="$emit('open', $event)"
      />
    </template>
  </RunStateSummary>

  <CooperativeGroup
    v-if="run?.cooperation"
    :run="run"
    :selected-execution-id="selectedExecutionId"
    @inspect-logs="inspectMemberLogs"
    @inspect-events="inspectMemberEvents"
  />

  <section v-if="run" class="panel run-panel run-inspector">
    <nav class="project-tabs" aria-label="运行证据">
      <button v-for="(item, key) in tabs" :key="key" type="button" :aria-pressed="tab === key" @click="tab = key">
        <component :is="item.icon" :size="16" />{{ item.label }}
      </button>
    </nav>
    <div ref="panel" tabindex="-1">
      <DeliveryEvidence
        v-if="tab === 'delivery'"
        :run="run"
        :can-download="role === 'operator' || (role === 'developer' && run.environment === 'test')"
      />
      <AnomalyDrilldown v-else-if="tab === 'quality'" :run-id="run.crawl_run_id" inline />
      <ExecutionEvents
        v-else-if="tab === 'execution'"
        :run="run"
        :role="role"
        :selected-execution-id="selectedExecutionId"
        @select-execution="selectedExecutionId = $event"
      />
      <InstanceLogs
        v-else-if="tab === 'logs'"
        :run="run"
        :selected-execution-id="selectedExecutionId"
        @select-execution="selectedExecutionId = $event"
      />
      <RunIssues v-else :run="run" :role="role" @locate="locate" @refresh="load" />
    </div>

    <ActionDialog
      v-if="confirm"
      title="停止运行"
      :scope="`${run.project_id} / ${run.environment} · ${run.entry}`"
      :identifier="`${run.crawl_run_id} · Owner #${run.owner_epoch ?? '—'}`"
      consequence="只请求停止这次运行，不暂停定时计划。已提交的数据会保留且不会回滚，停止是否完成以可信退出证明为准。"
      tone="danger"
      width="500px"
      :busy="busy"
      @close="cancel"
    >
      <template #footer>
        <ElButton :disabled="busy" @click="cancel">取消</ElButton>
        <ElButton type="danger" :loading="busy" @click="submit">确认停止</ElButton>
      </template>
    </ActionDialog>
  </section>
</template>

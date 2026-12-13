<script setup lang="ts">
import { computed, onUnmounted, ref } from 'vue'
import { ElButton, ElDialog } from 'element-plus'
import { RotateCcw, Play } from 'lucide-vue-next'
import { message, request } from '../api'
import { modes } from '../api/jobs'
import type { Detail } from '../api/runs'

const props = defineProps<{ run: Detail; operator: boolean }>()
const emit = defineEmits<{ refresh: []; open: [id: string] }>()
const actions = { recover: '恢复运行', rerun: '独立重跑' }
type Kind = keyof typeof actions
type Operation = {
  id: string; state: 'PENDING' | 'REJECTED' | 'ACCEPTED'
  result: { crawl_run_id: string }; reason: string
}
const blocks: Record<string, string> = {
  resource_changed: '原资源已释放或换代，不能接续。',
  resource_busy: '共享资源仍被占用，请先核对原运行的结算结果。',
  seed_unknown: '缺少可信的投种进度。', seed_incomplete: '投种尚未完成，不能只消费剩余请求。',
  previous_unverified: '前序控制记录或退出证明无法核实。', exit_unverified: '旧实例尚未确认退出。',
  progress_gap: '已投种的请求既无提交证据，也不在队列中。',
  queue_unverified: '队列与已提交键无法对应。', stale_execution: '该实例已有后继，已刷新当前状态。',
  target_occupied: '新运行的目标空间已有数据。', target_unverified: '目标数据、收据或提交证据不一致。',
  settlement_unverified: '仍有未核实的事件或请求。', deployment_not_ready: '原部署当前不可用。',
}
const cancelled = computed(() => props.run.instance.attempt > 1 && props.run.exit_status === 'NOT_STARTED'
  && ['CANCELLED', 'REJECTED'].includes(props.run.dispatch_phase))
const interrupted = computed(() => cancelled.value || ['failed','stopped'].includes(props.run.control_status ?? ''))
const canRecover = computed(() => {
  const { exit_status, seeds, recovery_mode, held } = props.run
  if (!interrupted.value || recovery_mode === 'none' || !held.length) return false
  if (cancelled.value) return true
  return exit_status === 'VERIFIED' && seeds?.cursor != null &&
    (recovery_mode !== 'consume_only' || seeds.complete)
})
const progress = computed(() => {
  const { seeds, recovery_mode } = props.run
  if (cancelled.value) return '上次未启动，重新核对前序'
  if (seeds?.complete) return '投种已完成'
  if (seeds?.cursor == null) return '投种进度未知'
  return recovery_mode === 'checkpoint' ? '已确认游标 ' + seeds.cursor : '投种未完成'
})
const prompt = ref<{ kind: Kind; execution: string; key: string }>()
const busy = ref(false)
const notice = ref('')
let disposed = false
onUnmounted(() => { disposed = true })

function ask(kind: Kind) {
  prompt.value = { kind, execution: props.run.execution_id, key: crypto.randomUUID() }
  notice.value = ''
}

async function submit() {
  const intent = prompt.value
  if (!intent || busy.value) return
  busy.value = true
  const path = 'runs/' + props.run.crawl_run_id
  try {
    let op = await request<Operation>(path + '/' + intent.kind, { execution_id: intent.execution }, { key: intent.key })
    while (!disposed && op.state === 'PENDING') {
      await new Promise(resolve => window.setTimeout(resolve, 800))
      if (disposed) return
      op = await request<Operation>(path + '/operations/' + op.id)
    }
    if (disposed) return
    prompt.value = undefined
    if (op.state === 'ACCEPTED' && intent.kind === 'rerun') {
      emit('open', op.result.crawl_run_id)
      return
    }
    notice.value = op.state === 'REJECTED' ? blocks[op.reason] ?? '未通过准入检查，请核对原运行。' : ''
    emit('refresh')
  } catch (e) {
    notice.value = message(e)
  } finally {
    busy.value = false
  }
}
</script>

<template>
  <section aria-label="恢复与重跑" class="continuation">
    <div class="run-row">
      <div class="run-tools">
        <b>第 {{ run.instance.attempt }} 次执行</b>
        <span v-if="run.recovery_mode && run.recovery_mode !== 'none'" class="muted">
          {{ modes[run.recovery_mode] }} · {{ progress }}
        </span>
        <button v-if="run.parent_run_id" class="run-link" :title="run.parent_run_id"
          @click="emit('open', run.parent_run_id)">父运行 {{ run.parent_run_id.slice(0, 12) }}</button>
      </div>
      <div v-if="operator && (cancelled || run.exit_status === 'VERIFIED')" class="run-tools">
        <ElButton v-if="interrupted && run.recovery_mode !== 'none'" type="primary"
          :disabled="!canRecover || busy" @click="ask('recover')"><Play :size="16" />恢复运行</ElButton>
        <ElButton :disabled="!!run.held.length || busy" @click="ask('rerun')"><RotateCcw :size="16" />独立重跑</ElButton>
      </div>
    </div>
    <p v-if="notice && !prompt" role="status">{{ notice }}</p>
    <p v-else-if="interrupted && run.exit_status === 'VERIFIED' && run.held.length" class="muted">
      <template v-if="run.recovery_mode === 'none'">此作业未开启恢复。</template>
      <template v-else-if="run.seeds?.cursor == null">缺少投种证据，不能恢复。</template>
      <template v-else-if="run.recovery_mode === 'consume_only' && !run.seeds.complete">只消费模式要求先投完全部种子。</template>
      原资源仍被占用，结算前不能独立重跑。
    </p>
    <ElDialog v-if="prompt" :model-value="true" :title="actions[prompt.kind]" width="500px" align-center
      :show-close="!busy" :close-on-click-modal="false" :close-on-press-escape="!busy" @close="prompt = undefined">
      <p class="scope">{{ run.entry }} · {{ run.environment }} / {{ run.deployment_id }}</p>
      <code>{{ run.crawl_run_id }}</code>
      <p v-if="prompt.kind === 'recover'" class="plan-note">
        沿用原版本、Runtime ID 和队列，按「{{ modes[run.recovery_mode!] }}」接续。平台将核对退出证明、占用代次和提交记录。
      </p>
      <p v-else class="plan-note">复用原版本和参数，创建新运行和独立队列。原运行将作为父运行，交付结果分开验收。</p>
      <p v-if="notice" role="alert">{{ notice }}</p>
      <template #footer>
        <ElButton :disabled="busy" @click="prompt = undefined">取消</ElButton>
        <ElButton type="primary" :loading="busy" @click="submit">{{ busy ? '正在核对' : '确认' + actions[prompt.kind] }}</ElButton>
      </template>
    </ElDialog>
  </section>
</template>

<style scoped>
.continuation { margin-top: 20px; padding-top: 16px; border-top: 1px solid var(--line); font-size: 14px; }
.continuation p { margin-top: 10px; }
.run-tools { justify-content: start; gap: 10px; }
.run-tools .el-button + .el-button { margin-left: 0; }
.el-button svg { margin-right: 6px; }
</style>

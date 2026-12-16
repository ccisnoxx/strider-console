<script setup lang="ts">
import { onUnmounted, ref } from 'vue'
import { ElButton } from 'element-plus'
import { message, request } from '../api'
import type { Detail } from '../api/runs'
import ActionDialog from './shared/ActionDialog.vue'

const props = defineProps<{ run: Detail }>()
const kinds = {
  command: ['命令死信', '回放命令', 'command.replay', '将原控制命令交还当前部署，仍由 Supervisor 核对状态。'],
  request: ['请求死信', '重新入队', 'request.requeue', '只重投原请求，保留尝试次数，不重置任务。'],
  event: ['事件死信', '回放事件', 'event.replay', '只重投原通知，保留事件标识和尝试次数。'],
  uncertain: ['写入待核对', '标记完成', 'write.mark_completed', '只解除这个请求的待核对状态，不重试、不补写，也不改业务验收结论。'],
} as const
type Kind = keyof typeof kinds

const reasons: Record<string, string> = {
  body_expired: '请求正文已过期，仅保留失败凭据',
  run_inactive: '原实例已停止或不再接收新工作',
  command_obsolete: '原命令已失效',
  missing_or_changed: '原记录已过期、被处置或已变化，请重新核对',
  write_detected: '已存在写入或收据，请先查交付证据',
  task_or_unknown: '无法证明任务可重投',
  payload_invalid: '缺少有效的原始请求',
  event_not_replayable: '无安全回放依据，保留原事件',
  write_unverified: '写入证据不完整，禁止重试和标记完成',
  ownership_changed: '原资源或执行代次已变化',
  binding_or_identity: '原实例或部署未核实',
  role_forbidden: '处置权限已变更',
  remote_drain_unsupported: '远程 Docker 容器暂不支持运行中热排空重投，请待运行退出后再恢复或改用命令回放/写入核对',
}

type Proof = 'absent' | 'matched' | 'conflict'
const status = { absent: '无写入', matched: '收据与提交一致', conflict: '证据不符' }
type Item = {
  ticket: string
  label: string
  blocked: string | null
  native_id: string | null
  attempts: number | null
  targets?: Record<string, Proof>
}
type Result = {
  id: string
  state: string
  reason: string
  can_apply: boolean
  report?: { items: Item[]; epoch: number; truncated: boolean }
}

const path = 'runs/' + encodeURIComponent(props.run.crawl_run_id) + '/diagnostics'
const kind = ref<Kind>()
const result = ref<Result>()
const selected = ref<Item>()
const busy = ref(false)
const notice = ref('')
const error = ref('')
let closed = false
onUnmounted(() => {
  closed = true
})

async function send(key: Kind, item?: Item) {
  if (busy.value) return
  busy.value = true
  kind.value = key
  selected.value = undefined
  notice.value = error.value = ''
  const scan = result.value
  result.value = undefined
  let id = ''
  try {
    const job =
      item && scan
        ? await request<Result>(path + '/' + scan.id, { action: kinds[key][2], ticket: item.ticket })
        : await request<Result>(path, { kind: key })
    id = job.id
    for (let i = 0; i < 40; i++) {
      await new Promise(resolve => setTimeout(resolve, 400))
      if (closed) return
      const response = await request<Result>(path + '/' + id)
      if (['PENDING', 'SENDING'].includes(response.state)) continue
      if (response.state !== 'DONE') {
        error.value = reasons[response.reason] ?? '结果未核实，请保留操作编号核对，勿重复提交。'
        error.value += ' ' + id
      } else if (item) {
        notice.value =
          item.label +
          (key === 'uncertain'
            ? ' 已标记完成，未补写。'
            : ' 已交回原队列，消费结果请查执行证据。')
      } else result.value = response
      return
    }
    error.value = '等待超时，请核对操作编号，勿重复提交。' + id
  } catch (e) {
    error.value = message(e) + (id ? ' ' + id : '')
  } finally {
    busy.value = false
  }
}
</script>

<template>
  <section class="diagnosis" aria-label="诊断与补偿">
    <h3>诊断与补偿</h3>
    <div class="choices">
      <template v-for="(choice, key) in kinds" :key="key">
        <button
          v-if="key === 'command' || run.spider_kind !== 'AirSpider'"
          type="button"
          :aria-pressed="key === kind"
          :disabled="busy"
          @click="send(key)"
        >
          {{ choice[0] }}
        </button>
      </template>
    </div>

    <div role="status">
      <p v-if="busy" class="muted">正在核对原实例与资源占用…</p>
      <p v-else-if="error" class="warning">{{ error }}</p>
      <p v-else-if="notice" class="notice">{{ notice }}</p>
      <p v-else-if="!kind" class="muted">选择一类记录，读取原运行的当前现场。</p>
    </div>

    <template v-if="result?.report && kind">
      <p class="muted">
        执行代次 #{{ result.report.epoch }} · {{ result.report.items.length }} 条留存记录
        <span v-if="result.report.truncated"> · 仅核对前 100 条，结果不完整</span>
        <span v-if="!result.can_apply"> · 只读</span>
      </p>
      <div v-for="item in result.report.items" :key="item.ticket" class="finding">
        <div>
          <strong>{{ item.label }}</strong>
          <span v-if="item.attempts != null" class="muted"> · 已尝试 {{ item.attempts }} 次</span>
          · <code>{{ kind === 'event' && item.native_id ? item.native_id : item.ticket.slice(0, 10) }}</code>
          <p v-if="item.targets && Object.keys(item.targets).length" class="muted">
            <span v-for="(state, table) in item.targets" :key="table">{{ table }}：{{ status[state] }}　</span>
          </p>
        </div>
        <span v-if="item.blocked" class="badge warn">{{ reasons[item.blocked] }}</span>
        <ElButton v-else-if="result.can_apply" size="small" @click="selected = item">
          {{ kinds[kind][1] }}
        </ElButton>
      </div>
    </template>

    <ActionDialog
      v-if="kind && selected"
      :title="kinds[kind][1] + ' · ' + selected.label"
      :scope="`${run.project_id} / ${run.environment} · ${run.entry} · 执行代次 #${result?.report?.epoch}`"
      :identifier="`对象 ${selected.native_id ?? selected.ticket.slice(0, 10)}`"
      :consequence="kinds[kind][3]"
      :tone="kind === 'uncertain' ? 'warning' : 'info'"
      width="480px"
      :busy="busy"
      @close="selected = undefined"
    >
      <div v-if="selected.targets && Object.keys(selected.targets).length" class="run-note">
        <p v-for="(state, table) in selected.targets" :key="table">
          <code>{{ table }}</code>：{{ status[state] }}
        </p>
      </div>
      <template #footer>
        <ElButton :disabled="busy" @click="selected = undefined">取消</ElButton>
        <ElButton type="primary" :loading="busy" @click="send(kind, selected)">
          确认{{ kinds[kind][1] }}
        </ElButton>
      </template>
    </ActionDialog>
  </section>
</template>

<style scoped>
.diagnosis {
  margin: 18px 0;
  padding: 16px;
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
  border-radius: var(--radius-control);
  overflow-wrap: anywhere;
}
.diagnosis h3 { margin: 0 0 12px; }
.diagnosis p { margin: 10px 0 0; }
.choices, .finding { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
.choices button {
  border: 1px solid var(--border-strong);
  border-radius: var(--radius-control);
  padding: 6px 12px;
  background: var(--surface-solid);
  color: var(--text-secondary);
  font-size: 13px;
  transition: background-color 140ms ease, border-color 140ms ease, color 140ms ease;
}
.choices button:hover:not(:disabled) {
  background: var(--surface-elevated);
  color: var(--text-primary);
}
.choices button[aria-pressed="true"] {
  color: var(--btn-primary-text);
  background: var(--btn-primary-bg);
  border-color: var(--btn-primary-bg);
  font-weight: 600;
}
.finding {
  justify-content: space-between;
  margin-top: 12px;
  padding-top: 12px;
  border-top: 1px solid var(--border-subtle);
}
.finding strong { font-size: 14px; color: var(--text-primary); }
.finding div { min-width: 0; overflow-wrap: anywhere; }
.finding code { color: var(--text-muted); }
</style>

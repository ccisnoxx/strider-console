<script setup lang="ts">
import { onUnmounted, ref } from 'vue'
import { ElButton, ElDialog } from 'element-plus'
import { message, request } from '../api'
import type { Detail } from '../api/runs'

const props = defineProps<{ run: Detail }>()
const kinds = {
  command: ['命令死信', '回放命令', 'command.replay', '将原控制命令交还当前部署，仍由 Supervisor 核对状态。'],
  request: ['请求死信', '重新入队', 'request.requeue', '只重投原请求，保留尝试次数，不重置任务。'],
  event: ['事件死信', '回放事件', 'event.replay', '只重投原通知，保留事件标识和尝试次数。'],
  uncertain: ['写入待核对', '标记完成', 'write.mark_completed', '只解除这个请求的待核对状态，不重试、不补写，也不改验收结论。'],
} as const
type Kind = keyof typeof kinds
const reasons: Record<string, string> = {
  body_expired: '请求正文已过期，仅保留失败凭据',
  run_inactive: '原实例已停止或不再接收新工作', command_obsolete: '原命令已失效',
  missing_or_changed: '原记录已过期、被处置或已变化，请重新核对',
  write_detected: '已存在写入或收据，请先查交付证据', task_or_unknown: '无法证明任务可重投',
  payload_invalid: '缺少有效的原始请求', event_not_replayable: '无安全回放依据，保留原事件',
  write_unverified: '写入证据不完整，禁止重试和标记完成', ownership_changed: '原资源或执行代次已变化',
  binding_or_identity: '原实例或部署未核实', role_forbidden: '处置权限已变更',
}
type Proof = 'absent' | 'matched' | 'conflict'
const status = { absent: '无写入', matched: '值、收据及提交一致', conflict: '证据不符' }
type Item = { ticket: string; label: string; blocked: string | null; native_id: string | null; attempts: number | null
  targets?: { products?: Proof; product_mirror?: Proof } }
type Result = { id: string; state: string; reason: string; can_apply: boolean
  report?: { items: Item[]; epoch: number; truncated: boolean } }

const path = 'runs/' + encodeURIComponent(props.run.crawl_run_id) + '/diagnostics'
const kind = ref<Kind>()
const result = ref<Result>()
const selected = ref<Item>()
const busy = ref(false)
const notice = ref('')
const error = ref('')
let closed = false
onUnmounted(() => { closed = true })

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
    const job = item && scan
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
        notice.value = item.label + (key === 'uncertain' ? ' 已标记完成，未补写。' : ' 已交回原队列，消费结果请查执行证据。')
      } else result.value = response
      return
    }
    error.value = '等待超时，请核对操作编号，勿重复提交。' + id
  } catch (e) {
    error.value = message(e) + (id ? ' ' + id : '')
  } finally { busy.value = false }
}
</script>

<template>
  <section class="diagnosis" aria-label="诊断与补偿">
    <h3>诊断与补偿</h3>
    <div class="choices">
      <template v-for="(choice, key) in kinds" :key="key">
        <button v-if="key === 'command' || run.spider_kind !== 'AirSpider'" :aria-pressed="key === kind"
          :disabled="busy" @click="send(key)">{{ choice[0] }}</button>
      </template>
    </div>
    <div role="status">
      <p v-if="busy">正在核对原实例与资源占用…</p>
      <p v-else-if="error" class="warning">{{ error }}</p>
      <p v-else-if="notice">{{ notice }}</p>
      <p v-else-if="!kind" class="muted">选择一类记录，读取原运行的当前现场。</p>
    </div>
    <template v-if="result?.report && kind">
      <p class="muted">执行代次 {{ result.report.epoch }} · {{ result.report.items.length }} 条留存记录
        <span v-if="result.report.truncated"> · 仅核对前 100 条，结果不完整</span>
        <span v-if="!result.can_apply"> · 只读</span>
      </p>
      <div v-for="item in result.report.items" :key="item.ticket" class="finding">
        <div>
          <strong>{{ item.label }}</strong> · <span v-if="item.attempts != null">已尝试 {{ item.attempts }} 次 · </span>
          <code>{{ kind === 'event' && item.native_id ? item.native_id : item.ticket.slice(0, 10) }}</code>
          <p v-if="item.targets?.products && item.targets.product_mirror">
            主表：{{ status[item.targets.products] }}　镜像：{{ status[item.targets.product_mirror] }}
          </p>
        </div>
        <span v-if="item.blocked" class="warning">{{ reasons[item.blocked] }}</span>
        <ElButton v-else-if="result.can_apply" @click="selected = item">{{ kinds[kind][1] }}</ElButton>
      </div>
    </template>
    <ElDialog v-if="kind && selected" :model-value="true" :title="kinds[kind][1] + ' · ' + selected.label"
      width="min(460px, 92vw)" @close="selected = undefined">
      <p>{{ run.project_id }} / {{ run.environment }} · {{ run.entry }} · 执行代次 {{ result?.report?.epoch }}</p>
      <p class="object">对象 {{ selected.native_id ?? selected.ticket.slice(0, 10) }}</p>
      <p v-if="selected.targets?.products && selected.targets.product_mirror">
        主表：{{ status[selected.targets.products] }}<br>镜像：{{ status[selected.targets.product_mirror] }}
      </p>
      <p>{{ kinds[kind][3] }}</p>
      <template #footer>
        <ElButton @click="selected = undefined">取消</ElButton>
        <ElButton type="primary" @click="send(kind, selected)">确认{{ kinds[kind][1] }}</ElButton>
      </template>
    </ElDialog>
  </section>
</template>

<style scoped>
.diagnosis { margin: 20px 0; padding: 18px; background: #f6f9ff; border-radius: 9px; overflow-wrap: anywhere; }
.diagnosis h3 { margin: 0 0 12px; }
.diagnosis p { margin: 10px 0 0; }
.choices, .finding { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
.choices button { border: 1px solid var(--line); border-radius: 6px; padding: 6px 12px; background: white; }
.choices button[aria-pressed=true] { color: white; background: var(--accent); border-color: var(--accent); }
.finding { justify-content: space-between; margin-top: 14px; padding-top: 14px; border-top: 1px solid var(--line); }
.finding strong { font-size: 17px; }
.object, .finding div { min-width: 0; overflow-wrap: anywhere; }
.finding code { color: var(--muted); }
</style>

<script setup lang="ts">
import { computed, onUnmounted, ref } from 'vue'
import { ElButton } from 'element-plus'
import { Play, RotateCcw } from 'lucide-vue-next'
import { message, request } from '../api'
import { autoRecoveryStrategyLabels, exactRecoveryCondition, modes } from '../api/jobs'
import { utc, type AutoRecoveryAttempt, type Detail } from '../api/runs'
import ActionDialog from './shared/ActionDialog.vue'

const props = defineProps<{ run: Detail; operator: boolean }>()
const emit = defineEmits<{ refresh: []; open: [id: string] }>()

type Kind = 'recover' | 'rerun'
type Operation = {
  id: string
  state: 'PENDING' | 'REJECTED' | 'ACCEPTED'
  result: { crawl_run_id: string; evidence_reason?: string }
  reason: string
}

const blocks: Record<string, string> = {
  resource_changed: '原资源已释放或换代，不能接续。',
  resource_busy: '共享资源仍被占用，请先核对原运行的结算结果。',
  seed_unknown: '缺少可信的投种进度。',
  seed_incomplete: '投种尚未完成，不能只消费剩余请求。',
  previous_unverified: '前序控制记录或退出证明无法核实。',
  exit_unverified: '旧实例尚未确认退出。',
  progress_gap: '已投种的请求既无提交证据，也不在队列中。',
  queue_unverified: '队列与已提交键无法对应。',
  recovery_read_failed: '恢复核验读取失败，需检查业务证据后再试。',
  source_changed: '原执行的状态或代次已变化，旧恢复决定已取消。',
  stale_execution: '该实例已有后继，已刷新当前状态。',
  target_occupied: '新运行的目标空间已有数据。',
  queue_changed: '发送前队列或事件证据已变化，请重新核对运行。',
  incomplete_index: '队列索引引用的记录缺失，请核对请求和成功结果。',
  evicted_or_missing_baseline: '完成记录已被容量淘汰或缺少基线，无法确认队列历史。',
  unsupported_settlement: '原运行的结算配置不支持接续，请核对部署版本和预检结果。',
  output_pending: '请求已冻结输出目标，尚未完成确认。请核对中断前的写入进度。',
  output_mismatch: '请求输出证明与当前代次、目标或收据不一致。',
  different_sink_requests: '各写入目标的请求集合不一致，当前无法按请求分流接续。',
  completed_without_commit: '已完成请求缺少目标提交，当前无法核实零输出或跳过校验。',
  missing_receipts: '提交对应的收据缺失，请核对业务库中的收据和提交记录。',
  orphan_receipt: '收据没有匹配的提交，请核对同批写入记录。',
  request_not_in_queue: '提交的请求已无法在当前队列中核实。',
  missing_queue_governance: '缺少队列保留策略，请重新预检部署。',
  expired_tombstone: '请求的完成记录已超过保留期，无法核实完成历史。',
  target_unverified: '目标数据、收据或提交证据不一致。',
  settlement_unverified: '仍有未核实的事件或请求。',
  deployment_not_ready: '原部署当前不可用。',
  no_registered_nodes: '节点池中暂无已登记的执行节点。',
  all_nodes_draining: '全部执行节点均处于停收排空状态。',
  all_nodes_stale: '全部执行节点心跳均已过期或能力核验失败。',
  no_matching_node_label: '缺少具备该资源规格所需标签的可用节点。',
  insufficient_slots: '当前无单节点具备足够连续空闲槽位。',
  project_quota_exceeded: '当前项目/环境的活跃并发槽位已达上限配额。',
  unsupported_recovery: '当前运行类型或模式不支持接续恢复。',
  unsupported_release: '当前部署版本不支持该恢复操作。',
  not_interrupted: '仅中断（失败或已停止）的运行允许恢复原运行。',
  checkpoint_missing: '未检测到脚本提交的有效检查点游标，不能按断点恢复（请使用独立重跑）。',
  checkpoint_invalid: '脚本检查点文件格式损坏或校验失败，已保守阻断恢复。',
  checkpoint_contains_secret: '脚本检查点包含敏感字段或凭据特征，已拒绝入库与恢复。',
  checkpoint_too_large: '脚本检查点文件超出声明的字节上限。',
  checkpoint_too_complex: '脚本检查点 JSON 嵌套深度或键数超出安全限制。',
  checkpoint_unsafe_path: '脚本检查点路径不安全（符号链接或非常规文件），已拒绝读取。',
  checkpoint_unreadable: '脚本检查点文件权限不可读，无法采集核验。',
  checkpoint_unobserved: '最新执行检查点尚未采集入库，请发起恢复以触发在线核验。',
  checkpoint_reader_unavailable: '节点检查点代理暂不可达，已保守阻止恢复以避免跳过未核验游标。',
}

const arStates: Record<AutoRecoveryAttempt['state'], { label: string; tone: string }> = {
  SCHEDULED: { label: '退避等待', tone: 'info' },
  EXECUTING: { label: '核验执行中', tone: 'info' },
  ACCEPTED: { label: '已触发恢复', tone: 'ok' },
  BLOCKED: { label: '安全阻断', tone: 'warn' },
  EXHAUSTED: { label: '预算耗尽', tone: 'danger' },
  CANCELLED: { label: '已取消', tone: 'neutral' },
}
const arTriggers: Record<AutoRecoveryAttempt['trigger_reason'], string> = {
  runtime_failed: '程序运行失败',
  oom_killed: 'OOM 退出 (137)',
  delivery_incomplete: '交付验收未通过',
  unsafe_state: '不安全状态闸门',
}

const evaluationReasons: Record<string, string> = {
  policy_mismatch: '失败原因未命中策略',
  user_stopped: '已请求停止',
  manual_recovery: '人工恢复已受理',
  waiting_for_exit: '等待退出证明',
  waiting_for_evidence: '等待验收证据',
  waiting_for_manual: '等待人工操作结果',
  window_expired: '已超过恢复评估窗口',
  invalid_roster: '执行成员与冻结名单不符',
  unknown_failure_time: '无法确定失败时间',
}
const recovery = computed(() => props.run.auto_recovery_status)
const decision = computed(() => {
  const status = recovery.value
  if (!status) return '接口未提供本次恢复状态，可刷新运行详情。'
  if (status.state === 'PENDING') return '等待首次恢复评估'
  if (status.state === 'WAITING') return evaluationReasons[status.reason ?? ''] ?? '等待重新评估'
  if (status.state === 'NOT_REQUIRED') return '无需自动恢复'
  if (status.state === 'UNKNOWN') return '暂无可确认的恢复决定'
  return arStates[status.state].label
})
const attempts = computed(() => {
  const current = recovery.value?.attempt
  const history = props.run.auto_recovery_attempts ?? []
  return current ? [current, ...history.filter(row => row.id !== current.id)] : history
})

const isScriptCheckpoint = computed(
  () =>
    props.run.spider_kind === 'PythonScript' &&
    props.run.entry_capabilities?.checkpoint_mode === 'file_cursor' &&
    props.run.recovery_mode === 'file_cursor',
)
const actions = computed(() =>
  isScriptCheckpoint.value
    ? { recover: '按检查点续跑', rerun: '忽略检查点重跑' }
    : { recover: '恢复运行', rerun: '独立重跑' },
)
const supportsRecover = computed(() => {
  if (props.run.is_dry_run) return false
  if (isScriptCheckpoint.value) {
    return props.run.local_operations.includes('recovery')
  }
  return (
    props.run.local_operations.includes('recovery') &&
    !props.run.cooperation &&
    ['Spider', 'AirSpider'].includes(props.run.spider_kind ?? '')
  )
})
const exactRecovery = computed(() =>
  supportsRecover.value && props.run.spider_kind === 'Spider' &&
  Boolean(props.run.recovery_mode && props.run.recovery_mode !== 'none'),
)
const startFailure = computed(() => {
  if (props.run.exit_status !== 'NOT_STARTED') return
  const key = props.run.instance.attempt === 1 ? 'not_started' : props.run.instance.attempt + ':not_started'
  const event = props.run.events.find(e => e.source === 'console' && e.action === key)
  return blocks[event?.evidence_reason ?? '']
})
const supportsRerun = computed(
  () =>
    props.run.local_operations.includes('recovery') ||
    props.run.local_operations.includes('rerun'),
)
const allMembersVerified = computed(() => {
  if (!props.run.cooperation) return props.run.exit_status === 'VERIFIED'
  return props.run.attempts.every(a => a.exit_status === 'VERIFIED' || a.exit_status === 'NOT_STARTED')
})

const cancelled = computed(
  () =>
    props.run.instance.attempt > 1 &&
    props.run.exit_status === 'NOT_STARTED' &&
    ['CANCELLED', 'REJECTED'].includes(props.run.dispatch_phase),
)
const interrupted = computed(
  () => cancelled.value || ['failed', 'stopped'].includes(props.run.control_status ?? ''),
)
const canRecover = computed(() => {
  const { exit_status, seeds, recovery_mode, held, checkpoint } = props.run
  if (!interrupted.value || recovery_mode === 'none') return false
  if (isScriptCheckpoint.value) {
    if (held.length) return false
    if (cancelled.value) return true
    if (exit_status !== 'VERIFIED') return false
    return Boolean(checkpoint?.recoverable) || checkpoint?.state === 'UNOBSERVED'
  }
  if (!held.length) return false
  if (cancelled.value) return true
  return (
    exit_status === 'VERIFIED' &&
    seeds?.cursor != null &&
    (recovery_mode !== 'consume_only' || seeds.complete)
  )
})
const progress = computed(() => {
  const { seeds, recovery_mode, checkpoint } = props.run
  if (cancelled.value) return '上次未启动，重新核对前序'
  if (isScriptCheckpoint.value) {
    if (checkpoint?.recoverable) {
      return `已确认检查点（第 ${checkpoint.source_attempt} 次执行 · ${checkpoint.payload_bytes ?? 0} B）`
    }
    if (checkpoint?.state === 'INVALID') {
      return `检查点无效（${blocks[checkpoint.error_code ?? ''] ?? checkpoint.error_code ?? '校验失败'}）`
    }
    if (checkpoint?.state === 'UNOBSERVED') {
      return '检查点尚未采集，点击恢复将在核验节点游标后决定是否接续'
    }
    return '尚未采集到有效检查点游标'
  }
  if (seeds?.complete) return '投种已完成'
  if (seeds?.cursor == null) return '投种进度未知'
  return recovery_mode === 'checkpoint' ? '已确认游标 ' + seeds.cursor : '投种未完成'
})
const checkpointPreviewPairs = computed(() => {
  const preview = props.run.checkpoint?.cursor_summary?.preview
  if (!preview) return []
  return Object.entries(preview).map(([k, v]) => `${k}=${v === null ? 'null' : String(v)}`)
})
const injectedByExec = computed(() => {
  const map: Record<string, string> = {}
  for (const a of props.run.attempts) {
    if (a.checkpoint_id) map[a.execution_id] = a.checkpoint_id
  }
  return map
})
function formatCursorPreview(summary?: { preview?: Record<string, string | number | boolean | null> } | null) {
  if (!summary?.preview) return ''
  return Object.entries(summary.preview)
    .map(([k, v]) => `${k}=${v === null ? 'null' : String(v)}`)
    .join(' · ')
}
const cpStateLabel: Record<string, string> = {
  COMMITTED: '已提交',
  INVALID: '无效阻断',
  MISSING: '未提交',
}

const prompt = ref<{ kind: Kind; execution: string; key: string }>()
const busy = ref(false)
const notice = ref('')
let disposed = false
let operationTimer: number
onUnmounted(() => {
  disposed = true
  clearTimeout(operationTimer)
})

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
    let op = await request<Operation>(
      path + '/' + intent.kind,
      { execution_id: intent.execution },
      { key: intent.key },
    )
    while (!disposed && op.state === 'PENDING') {
      await new Promise<void>(resolve => { operationTimer = window.setTimeout(resolve, 800) })
      if (disposed) return
      op = await request<Operation>(path + '/operations/' + op.id)
    }
    if (disposed) return
    prompt.value = undefined
    if (op.state === 'ACCEPTED' && intent.kind === 'rerun') {
      emit('open', op.result.crawl_run_id)
      return
    }
    notice.value =
      op.state === 'REJECTED'
        ? blocks[op.result?.evidence_reason ?? ''] ?? blocks[op.reason] ?? '未通过准入检查，请核对原运行。'
        : ''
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
      <div class="run-tools" style="margin-top: 0">
        <b>第 {{ run.instance.attempt }} 次执行</b>
        <span v-if="run.recovery_mode && run.recovery_mode !== 'none'" class="muted">
          {{ modes[run.recovery_mode] }} · {{ progress }}
        </span>
        <button
          v-if="run.parent_run_id"
          type="button"
          class="run-link"
          :title="run.parent_run_id"
          @click="emit('open', run.parent_run_id)"
        >
          父运行 {{ run.parent_run_id.slice(0, 12) }}
        </button>
      </div>
      <div v-if="operator && (cancelled || allMembersVerified)" class="run-tools" style="margin-top: 0">
        <ElButton
          v-if="supportsRecover && interrupted && run.recovery_mode !== 'none'"
          type="primary"
          size="small"
          :disabled="!canRecover || busy"
          @click="ask('recover')"
        >
          <Play :size="14" />{{ actions.recover }}
        </ElButton>
        <ElButton
          v-if="supportsRerun"
          size="small"
          :disabled="!!run.held.length || busy"
          @click="ask('rerun')"
        >
          <RotateCcw :size="14" />{{ actions.rerun }}
        </ElButton>
      </div>
    </div>

    <p v-if="notice && !prompt" role="status" class="warning">{{ notice }}</p>
    <div
      v-if="run.checkpoint && run.entry_capabilities?.checkpoint_mode === 'file_cursor'"
      class="auto-recovery-box"
      aria-label="脚本检查点状态"
    >
      <div class="auto-recovery-head">
        <strong>文件游标检查点（file_cursor）</strong>
        <span
          class="badge"
          :class="
            run.checkpoint.recoverable
              ? 'ok'
              : run.checkpoint.state === 'INVALID'
                ? 'danger'
                : run.checkpoint.state === 'UNOBSERVED'
                  ? 'info'
                  : 'neutral'
          "
        >
          {{
            run.checkpoint.recoverable
              ? '已确认可接续'
              : run.checkpoint.state === 'INVALID'
                ? '检查点无效'
                : run.checkpoint.state === 'UNOBSERVED'
                  ? '待在线核验'
                  : '未提交游标'
          }}
        </span>
        <span v-if="run.checkpoint.payload_sha256" class="muted mono">
          {{ run.checkpoint.payload_sha256.slice(0, 19) }}… · {{ run.checkpoint.payload_bytes }} B
        </span>
        <span v-if="run.checkpoint.verified_at" class="muted mono">
          核验于 {{ utc(run.checkpoint.verified_at) }} UTC
        </span>
      </div>
      <p v-if="checkpointPreviewPairs.length" class="muted mono" style="margin: 6px 0 0; font-size: 12px">
        当前可接续游标预览：{{ checkpointPreviewPairs.join(' · ') }}
      </p>
      <p v-else-if="run.checkpoint.error_code && !run.checkpoint.recoverable" class="muted" style="margin: 6px 0 0">
        {{ blocks[run.checkpoint.error_code] ?? run.checkpoint.error_code }}
      </p>
      <div v-if="run.checkpoint.history?.length" class="cp-timeline" aria-label="检查点演进时间线">
        <div class="cp-timeline-title muted">
          检查点演进时间线（按执行代次，仅展示脱敏游标摘要<template v-if="run.checkpoint.history_truncated">；已展示最近 {{ run.checkpoint.history.length }} / 共 {{ run.checkpoint.history_total }} 条并保留生效锚点</template>）
        </div>
        <table class="cp-table">
          <thead>
            <tr>
              <th>尝试 / 代次</th>
              <th>注入上游游标</th>
              <th>产出检查点</th>
              <th>摘要 / 大小</th>
              <th>脱敏游标或阻断原因</th>
              <th>核验时间（UTC）</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="cp in run.checkpoint.history" :key="cp.checkpoint_id">
              <td class="mono">
                #{{ cp.attempt }} · Owner #{{ cp.owner_epoch }}
              </td>
              <td class="mono" :title="injectedByExec[cp.execution_id] ?? ''">
                {{
                  injectedByExec[cp.execution_id]
                    ? injectedByExec[cp.execution_id].slice(0, 14) + '…'
                    : cp.attempt === 1
                      ? '首次执行'
                      : '未注入'
                }}
              </td>
              <td>
                <span
                  class="badge"
                  :class="cp.state === 'COMMITTED' ? 'ok' : cp.state === 'INVALID' ? 'danger' : 'neutral'"
                >
                  {{ cpStateLabel[cp.state] ?? cp.state }}
                </span>
                <span v-if="cp.is_selected_recoverable" class="badge info" style="margin-left: 4px">
                  续跑锚点
                </span>
              </td>
              <td class="mono" :title="cp.payload_sha256 ?? ''">
                <template v-if="cp.payload_sha256">
                  {{ cp.payload_sha256.slice(0, 17) }}… · {{ cp.payload_bytes ?? 0 }} B
                </template>
                <span v-else>—</span>
              </td>
              <td class="mono">
                <span v-if="formatCursorPreview(cp.cursor_summary)">
                  {{ formatCursorPreview(cp.cursor_summary) }}
                </span>
                <span v-else-if="cp.error_code" class="stale">
                  {{ blocks[cp.error_code] ?? cp.error_code }}
                </span>
                <span v-else class="muted">—</span>
              </td>
              <td class="mono">{{ utc(cp.verified_at) }}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
    <p v-else-if="interrupted && run.exit_status === 'VERIFIED' && run.held.length" class="muted">
      <template v-if="!supportsRecover">当前运行类型不支持接续恢复（仅支持释放占用后独立重跑）。</template>
      <template v-else-if="run.recovery_mode === 'none'">此作业未开启原地接续。</template>
      <template v-else-if="run.seeds?.cursor == null">缺少投种证据，不能恢复。</template>
      <template v-else-if="run.recovery_mode === 'consume_only' && !run.seeds.complete">
        只消费模式要求先投完全部种子。
      </template>
      原资源仍被占用，结算前不能独立重跑。
    </p>

    <p v-if="exactRecovery" class="muted">{{ exactRecoveryCondition }}</p>
    <p v-if="startFailure" class="muted">{{ startFailure }}</p>
    <div
      v-if="run.auto_recovery_policy?.enabled || attempts.length"
      class="auto-recovery-box"
      aria-label="自动恢复记录"
    >
      <div class="auto-recovery-head">
        <strong>受控自动恢复</strong>
        <span v-if="run.auto_recovery_policy?.enabled" class="muted">
          冻结策略：{{ autoRecoveryStrategyLabels[run.auto_recovery_policy.strategy] }} · 最多
          {{ run.auto_recovery_policy.max_retries }} 次（窗口
          {{ run.auto_recovery_policy.window_max_restarts }} 次/{{
            Math.round(run.auto_recovery_policy.window_seconds / 60)
          }}分）
        </span>
      </div>
      <p v-if="!recovery?.attempt" role="status">
        本次执行 · {{ decision }}
        <span v-if="recovery?.state !== 'WAITING' && recovery?.reason && evaluationReasons[recovery.reason]" class="muted">
          · {{ evaluationReasons[recovery.reason] }}
        </span>
      </p>
      <div v-if="attempts.length" class="auto-recovery-list">
        <div v-for="att in attempts" :key="att.id" class="ar-row">
          <strong v-if="att.id === recovery?.attempt?.id">本次执行</strong>
          <span v-else class="muted">恢复链记录</span>
          <span class="mono">#{{ att.attempt_no }}</span>
          <span class="badge" :class="arStates[att.state].tone">{{ arStates[att.state].label }}</span>
          <span>{{ att.strategy === 'recover' ? '接续恢复' : '独立重跑' }}</span>
          <span class="muted">{{ arTriggers[att.trigger_reason] }}</span>
          <code class="muted">计划 {{ utc(att.scheduled_at) }} UTC</code>
          <span v-if="att.detail" class="muted">· {{ blocks[att.detail] ?? att.detail }}</span>
          <button
            v-if="att.target_crawl_run_id && att.target_crawl_run_id !== run.crawl_run_id"
            type="button"
            class="run-link mono"
            @click="emit('open', att.target_crawl_run_id)"
          >
            后继运行 {{ att.target_crawl_run_id.slice(0, 12) }}
          </button>
        </div>
      </div>
    </div>

    <ActionDialog
      v-if="prompt"
      :title="actions[prompt.kind]"
      :scope="`${run.entry} · ${run.environment} / ${run.deployment_id}`"
      :identifier="`${run.crawl_run_id} · 执行 ${prompt.execution}`"
      :consequence="
        prompt.kind === 'recover'
          ? isScriptCheckpoint
            ? '沿用原冻结版本、参数与逻辑运行 ID，将已核验的只读检查点游标（STRIDER_CHECKPOINT_IN）注入新执行实例并继续处理；失败或重启支持跨健康节点漂移。'
            : `沿用原冻结版本、Runtime ID 与业务队列，按「${modes[run.recovery_mode!]}」接续现场。平台将核对退出证明、占用代次和提交记录。`
          : '复用原冻结版本与参数，建立全新运行并从头执行（不加载历史检查点）。原运行作为父运行保留，两次结果分开验收。'
      "
      tone="info"
      width="500px"
      :busy="busy"
      :error="notice"
      @close="prompt = undefined"
    >
      <template #footer>
        <ElButton :disabled="busy" @click="prompt = undefined">取消</ElButton>
        <ElButton type="primary" :loading="busy" @click="submit">
          {{ busy ? '正在核对' : '确认' + actions[prompt.kind] }}
        </ElButton>
      </template>
    </ActionDialog>
  </section>
</template>

<style scoped>
.continuation {
  min-width: 0;
  max-width: 100%;
  margin-top: 16px;
  padding-top: 14px;
  border-top: 1px solid var(--border-subtle);
  font-size: 13.5px;
}
.continuation p { margin-top: 10px; }
.run-tools { justify-content: start; gap: 10px; }
.run-tools .el-button + .el-button { margin-left: 0; }
.auto-recovery-box {
  min-width: 0;
  max-width: 100%;
  margin-top: 12px;
  padding: 10px 12px;
  border: 1px solid var(--border-subtle);
  border-radius: var(--radius-control);
  background: var(--surface-inset);
}
.auto-recovery-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}
.auto-recovery-list {
  display: flex;
  flex-direction: column;
  gap: 6px;
  margin-top: 8px;
}
.ar-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  font-size: 12.5px;
}
.cp-timeline {
  margin-top: 10px;
  padding-top: 8px;
  border-top: 1px dashed var(--border-subtle);
  overflow-x: auto;
}
.cp-timeline-title {
  font-size: 12px;
  margin-bottom: 6px;
}
.cp-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 12px;
}
.cp-table th,
.cp-table td {
  padding: 6px 8px;
  text-align: left;
  border-bottom: 1px solid var(--border-subtle);
  vertical-align: top;
}
.cp-table th {
  color: var(--text-muted);
  font-weight: 600;
  white-space: nowrap;
}
@media (max-width: 660px) {
  .cp-table {
    display: table;
    width: max-content;
    min-width: 100%;
  }
  .cp-table thead {
    display: table-header-group;
  }
  .cp-table tbody {
    display: table-row-group;
  }
  .cp-table tr {
    display: table-row;
    border: 0;
    padding: 0;
  }
  .cp-table th,
  .cp-table td {
    display: table-cell;
    white-space: nowrap;
  }
}
</style>

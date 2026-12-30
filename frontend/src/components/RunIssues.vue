<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import { RefreshCw, ShieldAlert, ShieldCheck } from 'lucide-vue-next'
import { message, type Detail as Project } from '../api'
import {
  manualReviewTicket,
  submitManualReview,
  type Detail,
  type ManualReviewTicket,
} from '../api/runs'
import { useLatestRequest } from '../utils/useLatestRequest'
import { useRunOperation } from '../utils/useRunOperation'
import ActionDialog from './shared/ActionDialog.vue'
import ResourceClaimList from './shared/ResourceClaimList.vue'
import RunDiagnostics from './RunDiagnostics.vue'

const props = defineProps<{ run: Detail; role?: Project['role'] }>()
const emit = defineEmits<{ locate: [target: 'delivery' | 'execution' | 'logs']; refresh: [] }>()

const risks: Record<string, string> = {
  different_batch: '与此前归档的开批身份冲突',
  'batch.output_conflict': '未到期记录与目标端证据不一致，需核对写入',
  'missing.batch_settlement': '执行回执缺少本批结算',
  'batch.no_opening': '未取得本次运行的开批决定',
  'batch.invalid_opening': '开批凭据不完整或有冲突',
  'batch.closer_missing': '缺少执行者的关批确认',
  'batch.no_matching_close': '未取得同批同代的关批回执',
  'batch.missing_schema': '缺少批次证据表或字段',
  'batch.invalid_outcome': '关批计数不一致',
  'batch.unavailable': '批次证据读取失败',
  'batch.binding_mismatch': '协调器或任务源与原部署不符',
  'batch.runner_missing': '缺少同代执行回执或结算有缺口',
  'batch.receipt_mismatch': '本次批次记录与执行回执不符',
  'task.empty_run_conflict': '本轮结算为零，队列或提交记录与之不符',
  'task.no_run_receipts': '本轮没有留存结算凭据，不能按零条结算',
  'task.receipt_mismatch': '本轮任务凭据与同代回执不一致',
  'task.runner_missing': '缺少同代 Runner 的完整任务结算回执',
  'task.missing_schema': '任务结算表或必要字段缺失',
  'task.binding_mismatch': '任务源与原运行部署不一致',
  'task.unavailable': '任务源暂不可读',
  'task.invalid_outcome': '留存的任务结算状态异常',
  'missing.source_settlement': '执行回执报告任务结算有缺口',
  'task.stock_missing': '任务源库存未知',
  'task.dispatch_missing': '派发库存未知',
  'task.dispatch_pending': '任务派发尚未排空',
  source_failed: '本轮有失败任务',
  missing_run_result: '缺少同代 Worker 回执，核对实例日志和退出证明',
  evidence_not_confirmed: '证据尚未确认',
  exit_unverified: '原实例退出尚未核实',
  'delivery.partial_failure': '部分交付，核对未写入的数据与死信',
  'delivery.incomplete': '交付未完成，核对已提交范围和剩余库存',
  storage_unobserved: '尚未读取业务存储证据',
  storage_unavailable: '业务存储暂不可读',
  resource_changed: '原业务资源已释放或换代，请逐表核对占用与提交证据',
  storage_binding_mismatch: '业务存储与冻结部署不符',
  evidence_scan_incomplete: '提交证据仍在分批增量扫描中，暂未封口',
  receipt_budget_exceeded: '目标端收据量超过单轮预算上限，需人工核对或调大预算',
  unsupported_settlement: '该运行缺少匹配的结算适配器，业务占用保持锁定',
  unsupported_rule: '验收规则不受当前版本支持',
  queue_binding_mismatch: '业务队列数据集身份或世代与冻结部署不符',
  queue_identity_missing: '业务 Redis 缺少持久数据集身份标识',
  cooperation_aborted: '协作组已中止，需复核各成员退出和业务占用',
  member_not_started: '部分成员未启动，不能按全组成功结算',
  queue_evidence_lost: '队列确认记录缺失或与结算数量不符，需人工核对',
  'queue.delayed': '队列仍有延迟请求',
  'queue.ready': '队列仍有就绪请求',
  'queue.dead': '队列有死信',
  dead: '存在失败请求',
  uncertain: '写入结果待核对',
  'execution.stopped': 'Worker 已停止',
  'execution.failed': 'Worker 执行失败',
  'control.failed': '控制端报告失败',
  'control.stopped': '控制端已停止',
  nonzero_exit: '进程非零退出',
  pending_events: '仍有待投事件',
  failed_events: '存在失败事件',
  receipt_conflict: '回执与控制证据冲突',
  artifact_verifier_unavailable: '产物核验服务或节点代理暂不可达，占用保持锁定等待复核',
  artifact_root_unconfigured: '平台或节点未配置产物隔离根目录 CONSOLE_ARTIFACT_ROOT',
  artifact_root_unavailable: '单运行产物隔离目录不可读或尚未创建',
  artifact_unobserved: '尚未取得独立只读产物核验结果',
  missing_receipt: '缺少声明产物的独立核验回执',
  invalid_artifact_contract: '冻结的产物验收契约无效或损坏',
  parquet_verifier_unavailable: '当前运行环境缺少 pyarrow，无法核验 Parquet 产物',
  session_manual_intervention_required: '外部共享会话需要人工介入处理（如账号验证或二次确认）',
  session_refresh_failed: '外部受控会话刷新失败，请核对会话存储与刷新器状态',
  node_helper_timeout: 'Node.js Helper 单次调用超时并已强制回收重启',
  node_helper_errors: 'Node.js Helper 调用发生错误，请核对组件为 node 的实例日志',
}

const artifactErrorLabels: Record<string, string> = {
  artifact_missing: '声明的产物文件缺失',
  min_records_not_met: '产物记录数未达到最低阈值',
  missing_required_fields: '产物存在缺少必需字段的记录',
  path_escape: '产物路径越界或命中符号链接',
  not_regular_file: '产物目标不是普通只读文件',
  max_bytes_exceeded: '产物文件大小超出声明上限',
  json_too_large: 'JSON 产物超过单文件解析内存上限',
  invalid_jsonl: 'JSONL 产物格式不合法',
  invalid_csv: 'CSV 产物格式或列结构不合法',
  invalid_json: 'JSON 产物格式不合法',
  invalid_parquet: 'Parquet 产物格式或元数据不合法',
  verify_timeout: '产物独立核验超出时间预算',
  artifact_read_error: '读取产物文件时发生 I/O 错误',
  parquet_verifier_unavailable: '运行环境缺少 pyarrow，无法核验 Parquet 产物',
  missing_receipt: '缺少该产物的独立核验回执',
}

function explain(reason: string) {
  if (reason.startsWith('artifact.')) {
    const parts = reason.split('.')
    const code = parts[parts.length - 1]
    if (code && artifactErrorLabels[code]) return artifactErrorLabels[code]
    return '核对产物独立核验明细'
  }
  if (reason.endsWith('.coverage')) return '核对目标端收据覆盖缺口'
  if (reason.endsWith('.inserted_unknown')) return '缺少精确新增证据'
  if (reason.endsWith('.min_inserted')) return '未达最低新增量'
  return risks[reason] ?? '核对原始记录'
}

const rejectReasons: Record<string, string> = {
  evidence_incomplete: '重新核验后仍存在缺失证据，占用继续保留。',
  evidence_conflict: '存在不可消除的证据冲突，未自动释放。',
  exit_unverified: '原实例退出尚未核实，禁止释放业务占用。',
  still_active: '原实例仍在运行中，禁止人工核销。',
  in_flight_work_remaining: '业务队列或 Outbox 仍有在途处理中的租约，拒绝释放。',
  inventory_unverified: '业务队列或 Outbox 库存无法核验，拒绝释放业务占用。',
  owner_epoch_mismatch: 'Owner 代次已变化，请刷新工单后重试。',
  stale_owner_epoch: '控制端返回旧代证明，禁止释放当前占用。',
  claim_generation_mismatch: '资源代次已变更或已被新运行占用，旧代操作被拒绝。',
  control_unavailable: '控制端暂不可达，未执行释放。',
  route_unavailable: '原部署控制路由不可用。',
  already_closed: '该运行的人工核对工单已结案。',
  no_held_claims: '当前无残留资源占用。',
}

const requiresRedis = computed(
  () =>
    props.run.spider_kind !== 'AirSpider' &&
    props.run.spider_kind !== 'PythonScript' &&
    props.run.runner_type !== 'python_script' &&
    props.run.queue_backend !== 'memory' &&
    props.run.queue_backend !== 'none',
)

// 与后端三态守卫保持一致：需外部 Redis 的入口在库存不可读/字段缺失时为 UNKNOWN，有在途租约时为 BUSY。
const inventoryState = computed<'IDLE' | 'BUSY' | 'UNKNOWN'>(() => {
  if (!requiresRedis.value) return 'IDLE'
  const inv = props.run.inventory
  if (!inv || !inv.queue || !inv.outbox) return 'UNKNOWN'
  const processing = inv.queue.processing
  const pendingAcks = inv.queue.pending_acks
  const leased = inv.outbox.leased
  const valid = (n: unknown): n is number => typeof n === 'number' && Number.isInteger(n) && n >= 0
  if (!valid(processing) || !valid(pendingAcks) || !valid(leased)) {
    return 'UNKNOWN'
  }
  if (props.run.cooperation || 'pending_root_acks' in inv.queue) {
    if (!valid(inv.queue.pending_root_acks)) return 'UNKNOWN'
    if (inv.queue.pending_root_acks > 0) return 'BUSY'
  }
  if (processing > 0 || pendingAcks > 0 || leased > 0) return 'BUSY'
  if (props.run.spider_kind === 'TaskSpider' || props.run.spider_kind === 'BatchSpider') {
    const dispatch = inv.task_dispatch
    if (!dispatch || dispatch === 'NOT_APPLICABLE') return 'UNKNOWN'
    const counts = [dispatch.active, dispatch.unsettled, dispatch.pending_nodes]
    if (!counts.every(valid)) return 'UNKNOWN'
    if (counts.some(n => n > 0)) return 'BUSY'
  }
  return 'IDLE'
})

const releaseBlockedByInventory = computed(() => inventoryState.value !== 'IDLE')

const releaseBlockMessage = computed(() => {
  if (inventoryState.value === 'UNKNOWN') {
    return '队列、Outbox 或任务派发库存当前为 UNKNOWN（不可读、身份不符或字段缺失）。按结算契约禁止提交人工核销，请先恢复业务存储并执行「重新核验补证」。'
  }
  if (inventoryState.value === 'BUSY') {
    return '队列、Outbox 或任务派发仍有在途工作（BUSY），禁止提交人工核销。'
  }
  return ''
})

const ticket = ref<ManualReviewTicket>()
const ticketNotice = ref('')
const dialogMode = ref<'reverify' | 'release_verified_exit' | null>(null)
const formReason = ref('')
const formEvidenceRef = ref('')
const tickets = useLatestRequest()
const { loading: readingTicket } = tickets
const operation = useRunOperation()
const { busy: submitting } = operation

const displayClaims = computed(() => {
  if (ticket.value?.held_claims.length) {
    return ticket.value.held_claims
  }
  return props.run.held.map(item => ({
    kind: item.kind,
    generation: item.generation,
    reason: item.reason,
  }))
})

function loadTicket() {
  if (!props.run.manual_review && !props.run.manual_closed && !props.run.held.length) {
    tickets.invalidate()
    ticket.value = undefined
    dialogMode.value = null
    return
  }
  return tickets.run(
    () => manualReviewTicket(props.run.crawl_run_id),
    data => {
      const current = ticket.value
      const mode = dialogMode.value
      if (mode && current && (
        current.execution_id !== data.execution_id ||
        current.owner_epoch !== data.owner_epoch ||
        !data.eligible_modes[mode].enabled ||
        Object.keys(current.expected_generations).length !== Object.keys(data.expected_generations).length ||
        Object.entries(current.expected_generations).some(([key, generation]) => data.expected_generations[key] !== generation)
      )) {
        dialogMode.value = null
        ticketNotice.value = '工单状态或占用代次已变化，请重新核对。'
      }
      ticket.value = data
    },
    e => {
      dialogMode.value = null
      ticket.value = undefined
      ticketNotice.value = message(e)
    },
  )
}

function openDialog(mode: 'reverify' | 'release_verified_exit') {
  dialogMode.value = mode
  formReason.value = mode === 'reverify' ? '重新核验控制退出与业务结算证据' : ''
  formEvidenceRef.value = ''
  ticketNotice.value = ''
}

function submitTicket() {
  const mode = dialogMode.value
  const current = ticket.value
  if (!mode || !current || readingTicket.value || submitting.value || props.role !== 'operator' || !current.eligible_modes[mode].enabled) return
  if (mode === 'release_verified_exit' && releaseBlockedByInventory.value) {
    ticketNotice.value = releaseBlockMessage.value
    return
  }
  if (!formReason.value.trim()) {
    ticketNotice.value = '请填写处置原因。'
    return
  }
  if (mode === 'release_verified_exit' && !formEvidenceRef.value.trim()) {
    ticketNotice.value = '人工核销占用必须提供离线核查依据或工单编号。'
    return
  }
  ticketNotice.value = ''
  const body = {
    execution_id: current.execution_id,
    mode,
    reason: formReason.value.trim(),
    ...(formEvidenceRef.value.trim() ? { evidence_ref: formEvidenceRef.value.trim() } : {}),
    ...(current.owner_epoch !== null ? { expected_owner_epoch: current.owner_epoch } : {}),
    ...(mode === 'release_verified_exit' ? { expected_generations: current.expected_generations } : {}),
  }
  return operation.submit(
    current.crawl_run_id, body,
    key => submitManualReview(current.crawl_run_id, body, key),
    op => {
      dialogMode.value = null
      if (op.state === 'ACCEPTED') {
        ticketNotice.value = op.reason === 'manual_verified_release'
          ? '已完成人工核销结案并释放原代占用（验收状态保持原值）。'
          : '重新核验通过，已自动结算释放并结案。'
      } else {
        ticketNotice.value = (op.reason && rejectReasons[op.reason]) || '处置未通过：' + (op.reason ?? 'unknown')
      }
      emit('refresh')
      loadTicket()
    },
    e => { ticketNotice.value = message(e) + '（重试会核对原请求或工单）' },
  )
}

watch([() => props.run.crawl_run_id, () => props.run.execution_id, () => props.run.owner_epoch, () => props.role], () => {
  operation.reset()
  dialogMode.value = null
  ticket.value = undefined
  ticketNotice.value = ''
})
watch([() => props.run, () => props.role], loadTicket, { immediate: true })
</script>

<template>
  <div class="run-row">
    <h3>
      {{
        run.manual_review
          ? '需人工核对'
          : run.manual_closed
            ? '已人工结案'
            : run.exit_status === 'NOT_STARTED'
              ? '未启动'
              : run.settled
                ? '已结算'
                : '尚未结算'
      }}
    </h3>
    <ElButton size="small" @click="$emit('refresh')"><RefreshCw :size="14" />刷新证据</ElButton>
  </div>

  <p v-if="run.freshness === 'stale'" class="warning">现场观测已陈旧，请先核对最后观测时间。</p>
  <p v-if="run.manual_review" class="warning">
    已转人工，后台不再自动核对。请先核查控制退出与业务证据，再通过下方人工核对工单完成补证结案。
  </p>
  <p v-else-if="run.manual_closed" class="muted" style="margin-top: 8px">
    该运行已通过人工核对工单结案，原始事件与结案记录均已归档。
  </p>
  <p v-if="run.spider_kind === 'AirSpider'" class="muted" style="margin-top: 8px">
    AirSpider 现场在进程内，进程退出后不能恢复内存队列。
  </p>
  <p v-if="run.held.length" class="warning">
    占用未释放。先核对原实例退出、队列和写入证据，不要重复启动。
  </p>

  <div class="run-tools">
    <button type="button" class="run-link" @click="$emit('locate', 'execution')">核对执行与退出</button>
    <button type="button" class="run-link" @click="$emit('locate', 'delivery')">核对交付与收据</button>
    <button type="button" class="run-link" @click="$emit('locate', 'logs')">查看实例日志</button>
  </div>

  <section
    v-if="ticket && (ticket.open || ticket.held_claims.length || ticket.operations.length)"
    class="run-note"
    style="margin-top: 16px"
    aria-label="人工核对工单"
  >
    <div class="run-row">
      <h3>人工核对工单</h3>
      <div v-if="role === 'operator'" class="run-tools" style="margin-top: 0">
        <ElButton
          type="primary"
          plain
          size="small"
          :disabled="!ticket.eligible_modes.reverify.enabled || submitting"
          @click="openDialog('reverify')"
        >
          <ShieldCheck :size="15" />重新核验补证
        </ElButton>
        <ElButton
          type="warning"
          plain
          size="small"
          :disabled="!ticket.eligible_modes.release_verified_exit.enabled || submitting"
          @click="openDialog('release_verified_exit')"
        >
          <ShieldAlert :size="15" />退出已核实后核销占用
        </ElButton>
      </div>
    </div>
    <p class="muted">
      实例 <code>{{ ticket.execution_id }}</code> · Owner {{ ticket.owner_epoch ?? '—' }} · 待处置占用 {{ ticket.held_claims.length }} 项
    </p>
    <p v-if="releaseBlockedByInventory && ticket.held_claims.length" class="warning" style="margin-top: 10px">
      {{ releaseBlockMessage }}
    </p>
    <p v-for="op in ticket.operations.slice(0, 3)" :key="op.id" class="muted">
      工单 <code>{{ op.id.slice(0, 12) }}</code> · {{ op.state }} · {{ op.reason ?? '处理中' }} · 操作人 {{ op.account_id }}
    </p>
  </section>

  <p v-if="ticketNotice && !dialogMode" role="status" class="info-banner" style="margin-top: 10px">{{ ticketNotice }}</p>
  <ActionDialog
    v-if="dialogMode && ticket"
    :title="dialogMode === 'reverify' ? '重新核验补证并条件结案' : '退出已核实后人工核销占用'"
    :scope="`运行 ${ticket.crawl_run_id} · 实例 ${ticket.execution_id}`"
    :identifier="`Owner #${ticket.owner_epoch ?? '—'} · 持有占用 ${ticket.held_claims.length} 项 · 库存状态 ${inventoryState}`"
    :consequence="
      dialogMode === 'reverify'
        ? '后台将从可信控制端和业务存储重新查询退出证明、队列、Outbox 与提交收据；只有证据完整且结算通过时才释放占用并结案。'
        : '仅在确认原实例已物理退出、无在途租约且业务现场已完成离线处置时使用。本操作按原资源代次释放占用，不会将业务验收状态改为已通过。'
    "
    :tone="dialogMode === 'reverify' ? 'info' : 'warning'"
    width="540px"
    :busy="submitting"
    :error="ticketNotice"
    @close="dialogMode = null"
  >
    <p
      v-if="dialogMode === 'release_verified_exit' && releaseBlockedByInventory"
      role="alert"
      data-test="inventory-release-blocked"
      style="margin-bottom: 12px"
    >
      {{ releaseBlockMessage }}
    </p>

    <label style="margin-top: 0">
      处置说明 / 结案原因（必填）
      <ElInput
        v-model="formReason"
        placeholder="填写核对说明或结案原因（必填）"
        maxlength="256"
        :disabled="submitting || (dialogMode === 'release_verified_exit' && releaseBlockedByInventory)"
      />
    </label>

    <label v-if="dialogMode === 'release_verified_exit'">
      离线核查依据 / 工单编号（必填）
      <ElInput
        v-model="formEvidenceRef"
        placeholder="例如 INC-2026-0412 或离线核验单号"
        maxlength="128"
        :disabled="submitting || releaseBlockedByInventory"
      />
    </label>

    <template #footer>
      <ElButton :disabled="submitting" @click="dialogMode = null">取消</ElButton>
      <ElButton
        :type="dialogMode === 'reverify' ? 'primary' : 'warning'"
        :loading="submitting"
        :disabled="submitting || readingTicket || (dialogMode === 'release_verified_exit' && releaseBlockedByInventory)"
        data-test="manual-review-submit"
        @click="submitTicket"
      >
        {{ submitting ? '正在核验' : dialogMode === 'release_verified_exit' && releaseBlockedByInventory ? '库存未核验，禁止提交' : '确认提交' }}
      </ElButton>
    </template>
  </ActionDialog>

  <RunDiagnostics v-if="run.local_operations.includes('diagnostics')" :key="run.execution_id" :run="run" />

  <h3>{{ run.acceptance_status === 'PENDING' ? '待核对项' : '风险与冲突' }}</h3>
  <p v-if="!run.risks.length && !run.conflicts.length" class="muted">未记录风险或冲突</p>
  <p v-for="reason in new Set([...run.risks, ...run.conflicts])" :key="reason" class="risk">
    <span>{{ explain(reason) }}</span>
    <code>{{ reason }}</code>
  </p>

  <div style="margin-top: 20px">
    <ResourceClaimList
      :claims="displayClaims"
      :owner-epoch="run.owner_epoch"
      :execution-id="run.execution_id"
      :inventory-state="requiresRedis ? inventoryState : undefined"
    />
  </div>

  <h3>库存核对</h3>
  <div v-if="run.inventory" class="run-note">
    <p v-if="run.inventory.queue">
      队列 · 就绪 <span class="mono">{{ run.inventory.queue.ready }}</span>
      · 处理中 <span class="mono">{{ run.inventory.queue.processing }}</span>
      · 延迟 <span class="mono">{{ run.inventory.queue.delayed }}</span>
      · 死信 <span class="mono">{{ run.inventory.queue.dead }}</span>
      · 不确定 <span class="mono">{{ run.inventory.queue.uncertain }}</span>
      · 暂存 <span class="mono">{{ run.inventory.queue.staged }}</span>
      <template v-if="run.inventory.queue.pending_acks != null">
        · 待确认 <span class="mono">{{ run.inventory.queue.pending_acks }}</span>
      </template>
      <template v-if="run.inventory.queue.pending_root_acks != null">
        · 根请求待确认 <span class="mono">{{ run.inventory.queue.pending_root_acks }}</span>
      </template>
    </p>
    <p v-if="run.inventory.task_dispatch && run.inventory.task_dispatch !== 'NOT_APPLICABLE'">
      任务派发 · 活跃 <span class="mono">{{ run.inventory.task_dispatch.active }}</span>
      · 待结算 <span class="mono">{{ run.inventory.task_dispatch.unsettled }}</span>
      · 待处理节点 <span class="mono">{{ run.inventory.task_dispatch.pending_nodes }}</span>
    </p>
    <p v-if="run.inventory.outbox">
      事件 · 待投 <span class="mono">{{ run.inventory.outbox.pending }}</span>
      · 已领取 <span class="mono">{{ run.inventory.outbox.leased }}</span>
      · 死信 <span class="mono">{{ run.inventory.outbox.dead }}</span>
    </p>
  </div>
  <p v-else class="muted">
    {{ !requiresRedis ? '内存队列无外部库存读数（按入口契约视为无外部在途租约）' : '无可用库存读数（UNKNOWN）' }}
  </p>
</template>

<script setup lang="ts">
import { computed } from 'vue'
import { ElButton } from 'element-plus'
import { AlertTriangle, ArrowLeft, Square } from 'lucide-vue-next'
import { control, delivery, evidence, exits, utc, verdicts, type Detail } from '../../api/runs'

const props = defineProps<{
  run?: Detail
  busy?: boolean
  error?: string
  notice?: string
}>()

defineEmits<{
  back: []
  reload: []
  stop: []
  locate: [target: 'execution' | 'issues']
}>()

const stopReasons: Record<string, string> = {
  already_finished: '已结束，查看依据',
  forbidden: '无停止权限，查看依据',
  stop_requested: '已请求停止，查看依据',
}

const stopAction = computed(() => props.run?.actions.stop)
const isArtifactCheck = computed(() => props.run?.settlement_adapter === 'script.artifact_check')
const isProcessExit = computed(
  () =>
    !isArtifactCheck.value &&
    (props.run?.settlement_adapter === 'script.process_exit' ||
      props.run?.runner_type === 'python_script'),
)

const deliverySummaryText = computed(() => {
  const current = props.run
  if (!current) return ''
  if (isArtifactCheck.value) {
    const verdictsList = current.artifact_verdicts
    const expectedTotal = current.artifact_contract?.artifacts.length ?? verdictsList?.length ?? 0
    if (verdictsList?.length) {
      const ok = verdictsList.filter(v => v.status === 'passed').length
      return `独立核验通过 ${ok} / ${expectedTotal || verdictsList.length} 项产物`
    }
    if (
      current.acceptance_status === 'FAILED' ||
      current.control_status === 'stopped' ||
      current.control_status === 'failed'
    ) {
      return '进程非正常退出或已停止，未执行产物验收'
    }
    return expectedTotal ? `待独立核验 ${expectedTotal} 项产物` : '独立产物验收契约'
  }
  if (isProcessExit.value) return '进程完成契约（无框架事务交付）'
  if (current.batch_monitor?.origin === 'not_due') return current.batch_monitor.confirmed ? '本次未开批' : '未开批记录待核对'
  if (current.delivery_summaries?.length) return `已核对 ${current.delivery_summaries.length} 个目标端`
  if (current.run_result?.succeeded != null) return `成功请求 ${current.run_result.succeeded}`
  return '交付读数未知'
})

const triggerLabel = computed(() => {
  const source = props.run?.trigger.source
  if (source === 'dry_run') return '样本试运行'
  if (source === 'auto_recovery') return '自动恢复'
  if (source === 'rerun') return '独立重跑'
  if (source === 'manual') return '手动触发'
  return '计划触发'
})

const dispatchLabel = computed(() => {
  const labels: Record<string, string> = {
    PENDING: '等待派发', CLAIMED: '已领取', SENDING: '正在发送', CONFIRMED: '已确认',
    UNKNOWN: '派发待核对', FAILED: '派发失败', REJECTED: '派发已拒绝',
  }
  return labels[props.run?.dispatch_phase ?? ''] ?? props.run?.dispatch_phase ?? '未观测'
})

const activationLabel = computed(() => {
  const labels: Record<string, string> = {
    pending: '等待激活', spawning: '正在创建', spawned: '已创建', activated: '已激活',
    stopping: '停止中', stopped: '已停止', unknown: '激活待核对',
  }
  return labels[props.run?.activation_stage ?? ''] ?? props.run?.activation_stage ?? '未观测'
})

const nextStep = computed(() => {
  const run = props.run
  if (!run) return ''
  if (run.dispatch_phase === 'REJECTED') return '查看拒绝原因，核对运行配置后再发起'
  if (run.dispatch_phase === 'UNKNOWN' || run.activation_stage === 'unknown') return '等待控制端确认，必要时进入人工核对'
  if (run.dispatch_phase && !['CONFIRMED'].includes(run.dispatch_phase)) return '等待 Dispatcher 完成派发'
  if (run.exit_status === 'UNVERIFIED' || run.evidence_status === 'CONFLICT') return '检查退出和交付证据，保留资源占用'
  return ''
})
</script>

<template>
  <section class="panel run-panel run-overview" aria-label="运行详情">
    <header class="run-row">
      <button class="run-link back" type="button" @click="$emit('back')">
        <ArrowLeft :size="17" />返回运行列表
      </button>
      <template v-if="run">
        <h2>{{ run.entry }}</h2>
        <code :title="run.crawl_run_id">{{ run.crawl_run_id.slice(0, 12) }}</code>
        <span v-if="run.spider_kind" class="badge">{{ run.spider_kind }}</span>
        <span v-if="run.is_dry_run" class="badge warn">样本试运行 · 隔离正式 SLA/告警</span>
        <span v-if="run.runtime_stack && run.runtime_stack !== 'python'" class="badge mono">
          {{ run.runtime_stack }}
        </span>
        <button class="run-link" type="button" :disabled="busy" @click="$emit('reload')">
          刷新运行详情
        </button>
        <div v-if="stopAction" class="run-actions">
          <ElButton
            type="danger"
            plain
            :disabled="!stopAction.enabled || busy"
            @click="$emit('stop')"
          >
            <Square :size="14" />停止运行
          </ElButton>
          <button
            v-if="stopAction.disabled_reason"
            class="run-link"
            type="button"
            @click="$emit('locate', 'execution')"
          >
            {{ stopReasons[stopAction.disabled_reason] }}
          </button>
        </div>
      </template>
    </header>

    <p v-if="error" role="alert" style="margin-top: 14px">
      {{ error }}
      <button class="run-link" type="button" style="margin-left: 8px" @click="$emit('reload')">重新读取</button>
    </p>
    <p v-else-if="!run" class="empty" role="status">正在读取运行…</p>

    <template v-else>
      <div class="run-meta">
        <span>{{ triggerLabel }}</span>
        <span>{{ utc(run.created_at) }} UTC</span>
        <span>部署 <code>{{ run.deployment_id }}</code></span>
        <span
          v-if="run.resource_profile"
          class="badge mono"
          :title="`CPU ${run.resource_profile.cpus} / 内存 ${run.resource_profile.memory_mb} MiB${run.resource_profile.shm_mb ? ` / shm ${run.resource_profile.shm_mb} MiB` : ''}`"
        >
          规格 {{ run.resource_profile.name }} · {{ run.resource_profile.slots }} 槽 ({{ run.resource_profile.cpus }}C/{{ run.resource_profile.memory_mb }}MiB)
        </span>
        <span v-if="run.owner_epoch !== null">Owner <code>#{{ run.owner_epoch }}</code></span>
        <span class="badge" :data-state="run.dispatch_phase">派发 {{ dispatchLabel }}</span>
        <span class="badge" :data-state="run.activation_stage ?? 'unobserved'">激活 {{ activationLabel }}</span>
        <span v-if="run.dry_run_options?.timeout_seconds" class="badge mono">
          试运行超时上限 {{ run.dry_run_options.timeout_seconds }}s
        </span>
        <span v-if="run.runtime_attestation?.node_version" class="badge mono">
          Node {{ run.runtime_attestation.node_version }}
        </span>
        <span v-if="run.runtime_attestation?.browser_engine" class="badge mono">
          {{ run.runtime_attestation.browser_engine }} {{ run.runtime_attestation.browser_version }}
        </span>
        <span v-if="run.session_binding" class="badge mono">
          会话 {{ run.session_binding.ref }} · {{ run.session_binding.allow_concurrent ? '共享并发' : '互斥独占' }}
        </span>
        <span v-if="run.manual_closed" class="badge ok">已人工结案</span>
        <span v-else-if="run.settled" class="badge ok">已结算</span>
      </div>

      <p v-if="nextStep" class="info-banner" role="status">下一步：{{ nextStep }}</p>

      <p v-if="run.freshness === 'stale'" class="warning">
        观测已陈旧 · {{ run.stale_reason === 'observation_failed' ? '后台核对失败' : '超过 30 秒未更新' }}。
        上次观测：{{ utc(run.observed_at) }} UTC
      </p>

      <div class="verdicts" aria-label="三轴独立状态">
        <div>
          <span class="axis-label">1. 控制与物理退出</span>
          <b class="status" :data-state="run.control_status">{{ control(run) }}</b>
          <span class="axis-sub">
            {{ exits[run.exit_status] }}<template v-if="run.exit_code !== null"> · 退出码 {{ run.exit_code }}</template>
          </span>
        </div>
        <div>
          <span class="axis-label">
            {{ isArtifactCheck ? '2. 独立产物验收' : isProcessExit ? '2. 交付契约' : '2. 框架交付' }}
          </span>
          <b class="status" :data-state="run.delivery_status">{{ delivery[run.delivery_status] }}</b>
          <span class="axis-sub">{{ deliverySummaryText }}</span>
        </div>
        <div>
          <span class="axis-label">3. 业务验收</span>
          <b class="status" :data-state="run.acceptance_status">{{ verdicts[run.acceptance_status] }}</b>
          <span class="axis-sub" :data-state="run.evidence_status">
            {{
              run.acceptance_status === 'NOT_CONFIGURED'
                ? `${evidence[run.evidence_status]} · 未配置独立数据验收`
                : evidence[run.evidence_status]
            }}
          </span>
        </div>
      </div>

      <slot name="recovery" />

      <p v-if="notice" class="info-banner" role="status" style="margin-top: 14px">{{ notice }}</p>

      <button
        v-if="run.risks.length || run.manual_review"
        type="button"
        class="issue-entry"
        @click="$emit('locate', 'issues')"
      >
        <AlertTriangle :size="16" />
        <span>
          {{ run.manual_review ? '需人工核对' : run.acceptance_status === 'PENDING' ? '等待验收' : '发现 ' + run.risks.length + ' 项风险' }}
          · 查看异常处置
        </span>
      </button>
    </template>
  </section>
</template>

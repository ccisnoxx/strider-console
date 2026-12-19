<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { ElButton } from 'element-plus'
import {
  activate,
  check,
  choices,
  deploymentImpact,
  message,
  reason,
  register,
  RequestError,
} from '../api'
import type {
  ActivationImpact,
  Artifact,
  ArtifactDiagnostic,
  Check,
  Detail,
} from '../api'
import ActionDialog from './shared/ActionDialog.vue'

const props = defineProps<{
  scope: Detail
  initial: { id?: string; confirm?: boolean; rollback?: boolean }
}>()
const emit = defineEmits<{ close: [result?: string] }>()

const artifacts = ref<Artifact[]>([])
const diagnostics = ref<ArtifactDiagnostic[]>([])
const artifactId = ref('')
const build = computed(() => artifacts.value.find(a => a.artifact_id === artifactId.value))
const target = ref('')
const selectedTargetStatus = computed(() =>
  target.value ? build.value?.target_statuses?.[target.value] : undefined,
)
const checked = ref<Check>()
const impact = ref<ActivationImpact>()
const busy = ref(false)
const errorText = ref('')
const confirming = ref(Boolean(props.initial.confirm))
const stageLabels: Record<string, string> = {
  artifact: '制品校验',
  target: '目标配置',
  readiness: '现场心跳',
}
const routeCauseLabels: Record<string, string> = {
  protocol_change: '跨框架协议版本变更',
  shared_source: '与旧版本共享任务源或批次源',
}
const entryFieldLabels: Record<string, string> = {
  kind: '入口类型',
  runtime_stack: '运行栈',
  settlement_adapter: '结算适配器',
  session_ref: '共享会话引用',
  session_restore_strategy: '会话恢复策略',
}

const isRollback = computed(() =>
  impact.value ? impact.value.is_rollback : Boolean(props.initial.rollback),
)
const title = computed(() =>
  checked.value && confirming.value
    ? isRollback.value
      ? '回滚默认版本'
      : '切换默认版本'
    : props.initial.id || checked.value
      ? '部署就绪与影响预检'
      : '登记制品',
)
const selectable = computed(
  () =>
    props.scope.can_publish &&
    Boolean(checked.value?.ready) &&
    checked.value?.deployment_id !== checked.value?.default_deployment_id &&
    Boolean(impact.value?.can_activate),
)
const hasSessionDiff = computed(() => {
  const diff = impact.value?.session_binding_diff
  return Boolean(diff && (diff.added.length || diff.removed.length || diff.changed.length))
})
const highlightedJobs = computed(() =>
  (impact.value?.jobs ?? []).filter(item => !item.compatible || item.has_diff),
)
const unchangedCompatibleCount = computed(() => {
  const summary = impact.value?.summary
  if (!summary) return 0
  if (typeof summary.unchanged_compatible_jobs_count === 'number') {
    return summary.unchanged_compatible_jobs_count
  }
  if (impact.value?.jobs_truncated) return 0
  return Math.max(0, summary.compatible_jobs_count - highlightedJobs.value.filter(j => j.compatible).length)
})

const consequence = computed(() => {
  if (confirming.value && checked.value) {
    const verb = isRollback.value ? '回滚' : '切换'
    const followCount = impact.value?.summary.following_jobs_count ?? 0
    const pinnedCount = impact.value?.summary.pinned_other_jobs_count ?? 0
    const pinnedNote = pinnedCount > 0 ? `另有 ${pinnedCount} 个独立绑定其他部署的作业保持不变，` : ''
    return `默认部署将从 ${checked.value.default_deployment_id ?? '未设置'}（修订 #${checked.value.default_revision}）${verb}至 ${checked.value.deployment_id}。预计迁移 ${followCount} 个跟随原默认的作业；${pinnedNote}已受理的运行仍按原冻结版本执行。`
  }
  return undefined
})

async function perform(action: () => Promise<void>) {
  if (busy.value) return
  busy.value = true
  errorText.value = ''
  try {
    await action()
  } catch (error) {
    confirming.value = false
    errorText.value = message(error)
  } finally {
    busy.value = false
  }
}

async function inspect(id: string) {
  const [status, impactData] = await Promise.all([check(id), deploymentImpact(id)])
  if (
    status.environment !== props.scope.environment ||
    status.default_revision !== props.scope.default_revision ||
    status.default_deployment_id !== props.scope.default_deployment_id ||
    impactData.default_revision !== status.default_revision ||
    impactData.default_deployment_id !== status.default_deployment_id
  ) {
    throw new RequestError(reason('default_changed'))
  }
  const bothReady = Boolean(status.ready && impactData.ready)
  const reconciledStatus: Check = bothReady
    ? status
    : { ...status, ready: false, reason: status.reason ?? impactData.reason ?? 'deployment_not_ready' }
  const reconciledImpact: ActivationImpact = bothReady
    ? impactData
    : {
        ...impactData,
        ready: false,
        reason: impactData.reason ?? status.reason ?? 'deployment_not_ready',
        can_activate: false,
      }
  checked.value = reconciledStatus
  impact.value = reconciledImpact
  if (!selectable.value) confirming.value = false
}

onMounted(() =>
  perform(async () => {
    if (props.initial.id) return inspect(props.initial.id)
    const res = await choices(props.scope)
    artifacts.value = res.artifacts
    diagnostics.value = res.diagnostics ?? []
  }),
)

function submit() {
  const artifact = build.value
  if (!artifact || !target.value) return
  perform(async () => {
    const deployment = await register(props.scope, artifact, target.value)
    await inspect(deployment.deployment_id)
  })
}

function switchDefault() {
  const row = checked.value
  if (!row || !selectable.value) return
  const verb = isRollback.value ? '回滚' : '切换'
  perform(async () => {
    const result = await activate(row)
    emit(
      'close',
      `已${verb}至 ${result.deployment_id} · 修订 ${result.revision}，更新了 ${result.updated_jobs} 个作业。`,
    )
  })
}

function formatMeta(meta: Record<string, unknown>) {
  return Object.entries(meta)
    .map(([k, v]) => `${k}=${String(v)}`)
    .join(', ')
}
</script>

<template>
  <ActionDialog
    :title="title"
    :scope="`${scope.project_id} / ${scope.environment} · 修订 #${scope.default_revision}`"
    :identifier="checked?.deployment_id"
    :consequence="consequence"
    :tone="confirming ? 'warning' : 'info'"
    :busy="busy"
    :error="errorText"
    width="680px"
    @close="emit('close')"
  >
    <template v-if="checked">
      <dl>
        <dt>发布版</dt><dd>{{ checked.release_id }}</dd>
        <dt>部署</dt><dd><code>{{ checked.deployment_id }}</code></dd>
        <dt>就绪状态</dt>
        <dd v-if="errorText"><span class="status">需重新检查</span></dd>
        <dd v-else>
          <span class="status" :class="{ ready: checked.ready }">
            {{ checked.ready ? '已就绪' : '未就绪' }}
          </span>
          <span v-if="checked.capacity"> · 容量 {{ checked.capacity }}</span>
          <span v-if="checked.reason"> · {{ reason(checked.reason) }}</span>
        </dd>
        <template v-if="!errorText && checked.observed_at">
          <dt>最近心跳</dt><dd>{{ new Date(checked.observed_at * 1000).toLocaleString() }}</dd>
        </template>
        <dt>Git SHA</dt><dd><code>{{ checked.git_sha }}</code></dd>
        <dt>镜像摘要</dt><dd><code>{{ checked.image_digest }}</code></dd>
        <template v-if="checked.checks.strider">
          <dt>执行环境</dt><dd>Python {{ checked.checks.python }} · Strider {{ checked.checks.strider }}</dd>
          <dt>交付</dt>
          <dd>
            {{ checked.checks.pipeline }}
            <template v-if="checked.checks.delivery?.every(mode => mode === 'transactional')">
              · {{ checked.checks.delivery.length }} 个事务目标
            </template>
          </dd>
        </template>
        <template v-if="checked.checks.entries">
          <dt>入口</dt>
          <dd>
            <div v-for="(kind, entry) in checked.checks.entries" :key="entry">
              {{ entry }} · {{ kind }}
            </div>
          </dd>
        </template>
      </dl>

      <section
        v-if="impact && !impact.is_already_default && !errorText"
        class="impact-box"
        aria-label="激活影响预检"
      >
        <header class="impact-head">
          <strong>{{ isRollback ? '回滚影响预检' : '激活影响预检' }}</strong>
          <span class="status" :class="{ ready: impact.can_activate }">
            {{ impact.can_activate ? '预检通过，可安全切换' : '存在阻断项，已禁止切换' }}
          </span>
        </header>

        <div class="impact-stats">
          <span>跟随迁移 <b>{{ impact.summary.following_jobs_count }}</b></span>
          <span>兼容 <b>{{ impact.summary.compatible_jobs_count }}</b></span>
          <span :class="{ danger: impact.summary.incompatible_jobs_count > 0 }">
            不兼容 <b>{{ impact.summary.incompatible_jobs_count }}</b>
          </span>
          <span>参数/契约变化 <b>{{ impact.summary.jobs_with_diffs_count }}</b></span>
          <span v-if="impact.summary.pinned_other_jobs_count > 0">
            独立绑定不迁移 <b>{{ impact.summary.pinned_other_jobs_count }}</b>
          </span>
        </div>

        <ul v-if="impact.blockers.length" class="impact-blockers" role="alert">
          <li v-for="(blocker, idx) in impact.blockers" :key="idx">
            <template v-if="blocker.code === 'cold_cutover_required'">
              <strong>需冷切换隔离存储：</strong>
              {{ (blocker.causes ?? []).map(c => routeCauseLabels[c] ?? c).join('、') || reason('cold_cutover_required') }}
            </template>
            <template v-else-if="blocker.code === 'incompatible_job'">
              <strong>作业不兼容：</strong>
              共 {{ blocker.count ?? impact.summary.incompatible_jobs_count }} 个跟随原默认的作业不满足目标版本契约，请先调整或拆分后再切换。
            </template>
            <template v-else>
              <strong>部署未就绪：</strong>
              {{ reason(blocker.reason ?? 'deployment_not_ready') }}
            </template>
          </li>
        </ul>

        <div v-if="hasSessionDiff" class="impact-sub">
          <div class="impact-sub-title">共享会话绑定变化</div>
          <ul class="impact-diff-list">
            <li v-for="item in impact.session_binding_diff.added" :key="`add-${item.ref}`">
              <span class="badge ok">新增</span>
              <code>{{ item.ref }}</code>
              <span>{{ formatMeta(item.after) }}</span>
            </li>
            <li v-for="item in impact.session_binding_diff.removed" :key="`rm-${item.ref}`">
              <span class="badge warn">移除</span>
              <code>{{ item.ref }}</code>
              <span>{{ formatMeta(item.before) }}</span>
            </li>
            <li v-for="item in impact.session_binding_diff.changed" :key="`chg-${item.ref}`">
              <span class="badge warn">变更</span>
              <code>{{ item.ref }}</code>
              <span>{{ formatMeta(item.before) }} → {{ formatMeta(item.after) }}</span>
            </li>
          </ul>
        </div>

        <div v-if="highlightedJobs.length" class="impact-sub">
          <div class="impact-sub-title">受影响作业明细</div>
          <ul class="impact-job-list">
            <li
              v-for="item in highlightedJobs"
              :key="item.job_id"
              :class="{ incompatible: !item.compatible }"
            >
              <div class="impact-job-head">
                <span class="badge" :class="item.compatible ? 'warn' : 'danger'">
                  {{ item.compatible ? '有变更' : '不兼容' }}
                </span>
                <b>{{ item.display_name || item.job_id }}</b>
                <code>{{ item.entry }}</code>
              </div>
              <ul v-if="item.issues.length" class="impact-issues">
                <li v-for="(issue, i) in item.issues" :key="i">{{ issue.message }}</li>
              </ul>
              <ul v-if="item.entry_changes.length" class="impact-changes">
                <li v-for="(chg, i) in item.entry_changes" :key="i">
                  {{ entryFieldLabels[chg.field] ?? chg.field }}：
                  <code>{{ chg.before ?? '无' }}</code> → <code>{{ chg.after ?? '无' }}</code>
                </li>
              </ul>
              <ul
                v-if="
                  item.parameter_diff.added_defaults.length ||
                  item.parameter_diff.removed_keys.length ||
                  item.parameter_diff.default_changed.length ||
                  item.parameter_diff.constraint_changed.length
                "
                class="impact-changes"
              >
                <li v-for="d in item.parameter_diff.added_defaults" :key="`pa-${d.key}`">
                  新增默认参数 <code>{{ d.key }}</code> = <code>{{ JSON.stringify(d.default) }}</code>
                </li>
                <li v-for="k in item.parameter_diff.removed_keys" :key="`pr-${k}`">
                  移除声明参数 <code>{{ k }}</code>
                </li>
                <li v-for="d in item.parameter_diff.default_changed" :key="`pd-${d.key}`">
                  未显式配置的参数 <code>{{ d.key }}</code> 默认值变更：
                  <code>{{ JSON.stringify(d.before) }}</code> → <code>{{ JSON.stringify(d.after) }}</code>
                </li>
                <li v-for="d in item.parameter_diff.constraint_changed" :key="`pc-${d.key}`">
                  参数 <code>{{ d.key }}</code> 校验约束已变化
                </li>
              </ul>
            </li>
          </ul>
          <p v-if="impact.jobs_truncated" class="muted impact-note">
            作业数量较多，仅展示前 {{ impact.jobs.length }} 条（已优先置顶所有不兼容与含变更作业）。
          </p>
        </div>

        <p v-if="unchangedCompatibleCount > 0" class="muted impact-note">
          另有 {{ unchangedCompatibleCount }} 个跟随原默认的作业完全兼容且无参数/契约变化。
        </p>
        <p v-else-if="impact.summary.following_jobs_count === 0" class="muted impact-note">
          当前没有跟随原默认部署的作业需要迁移。
        </p>
      </section>
    </template>

    <template v-else-if="!initial.id && artifacts.length">
      <label>
        CI 制品
        <select v-model="artifactId" :disabled="busy" @change="target = ''; errorText = ''">
          <option value="" disabled>请选择制品</option>
          <option v-for="item in artifacts" :key="item.artifact_id">{{ item.artifact_id }}</option>
        </select>
      </label>
      <dl v-if="build" style="margin-top: 14px">
        <dt>Git 引用</dt><dd><code>{{ build.git_ref }}</code></dd>
        <template v-if="build.git_sha !== build.git_ref">
          <dt>Git SHA</dt><dd><code>{{ build.git_sha }}</code></dd>
        </template>
        <dt>镜像摘要</dt><dd><code>{{ build.image_digest }}</code></dd>
        <dt>Strider</dt><dd>{{ build.framework_version }}</dd>
      </dl>
      <label>
        部署目标
        <select v-model="target" :disabled="busy || !build" @change="errorText = ''">
          <option value="" disabled>请选择部署目标</option>
          <option v-for="id in build?.targets" :key="id" :value="id">
            {{ id }}
            <template v-if="build?.target_statuses?.[id]">
              · {{ build.target_statuses[id].ready ? `在线（容量 ${build.target_statuses[id].capacity ?? '—'}）` : '未就绪' }}
            </template>
          </option>
        </select>
      </label>
      <p v-if="selectedTargetStatus" class="target-live-hint" :class="{ stale: !selectedTargetStatus.ready }">
        <span class="status" :class="{ ready: selectedTargetStatus.ready }">
          {{ selectedTargetStatus.ready ? '目标心跳在线' : '目标当前未就绪' }}
        </span>
        <span v-if="selectedTargetStatus.ready && selectedTargetStatus.capacity">
          · 容量 {{ selectedTargetStatus.capacity }}
        </span>
        <span v-else-if="selectedTargetStatus.reason">
          · {{ reason(selectedTargetStatus.reason) }}
        </span>
      </p>
      <details v-if="diagnostics.length" class="diag-box">
        <summary>存在 {{ diagnostics.length }} 项未通过校验的候选制品/目标</summary>
        <ul class="diag-list">
          <li v-for="(d, idx) in diagnostics" :key="idx">
            <span class="badge">{{ stageLabels[d.stage] ?? d.stage }}</span>
            <code v-if="d.artifact_id">{{ d.artifact_id }}</code>
            <code v-if="d.target_id">{{ d.target_id }}</code>
            <span>{{ reason(d.reason) }}</span>
          </li>
        </ul>
      </details>
    </template>

    <p v-else-if="busy" role="status" class="muted">正在读取…</p>
    <template v-else-if="!errorText">
      <p class="muted">当前环境暂无通过校验且已配置部署目标的制品。</p>
      <details v-if="diagnostics.length" class="diag-box" open>
        <summary>排查诊断：{{ diagnostics.length }} 项候选记录未通过校验</summary>
        <ul class="diag-list">
          <li v-for="(d, idx) in diagnostics" :key="idx">
            <span class="badge">{{ stageLabels[d.stage] ?? d.stage }}</span>
            <code v-if="d.artifact_id">{{ d.artifact_id }}</code>
            <code v-if="d.target_id">{{ d.target_id }}</code>
            <span>{{ reason(d.reason) }}</span>
          </li>
        </ul>
      </details>
    </template>

    <template #footer>
      <ElButton :disabled="busy" @click="emit('close')">关闭</ElButton>
      <ElButton
        v-if="!initial.id && !checked && artifacts.length"
        type="primary"
        :disabled="!target"
        :loading="busy"
        @click="submit"
      >
        登记并检查
      </ElButton>
      <ElButton
        v-if="checked && !confirming"
        :loading="busy"
        @click="perform(() => inspect(checked!.deployment_id))"
      >
        重新检查
      </ElButton>
      <ElButton
        v-if="selectable && !errorText"
        :type="isRollback ? 'warning' : 'primary'"
        :loading="busy"
        @click="confirming ? switchDefault() : confirming = true"
      >
        {{ confirming ? (isRollback ? '确认回滚' : '确认切换') : (isRollback ? '预检并回滚' : '设为默认') }}
      </ElButton>
    </template>
  </ActionDialog>
</template>

<style scoped>
.target-live-hint {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  margin: 10px 0 0;
  font-size: 12.5px;
  color: var(--text-secondary);
}
.target-live-hint.stale { color: var(--status-warn); }
.diag-box {
  margin-top: 14px;
  padding: 10px 12px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
  font-size: 12.5px;
}
.diag-box summary { cursor: pointer; font-weight: 560; color: var(--status-warn); }
.diag-list {
  margin: 10px 0 0;
  padding: 0;
  list-style: none;
  display: grid;
  gap: 8px;
}
.diag-list li {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 6px 8px;
  color: var(--text-secondary);
  line-height: 1.5;
}
.impact-box {
  margin-top: 14px;
  padding: 12px 14px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
  display: grid;
  gap: 10px;
}
.impact-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}
.impact-stats {
  display: flex;
  flex-wrap: wrap;
  gap: 8px 14px;
  font-size: 12.5px;
  color: var(--text-secondary);
}
.impact-stats .danger { color: var(--status-danger, #dc2626); }
.impact-blockers {
  margin: 0;
  padding: 10px 12px 10px 26px;
  border-radius: var(--radius-control);
  background: color-mix(in srgb, var(--status-danger, #dc2626) 9%, transparent);
  border: 1px solid color-mix(in srgb, var(--status-danger, #dc2626) 30%, transparent);
  color: var(--status-danger, #dc2626);
  font-size: 12.5px;
  display: grid;
  gap: 4px;
}
.impact-sub { display: grid; gap: 6px; }
.impact-sub-title { font-size: 12px; font-weight: 600; color: var(--text-secondary); }
.impact-diff-list,
.impact-job-list {
  margin: 0;
  padding: 0;
  list-style: none;
  display: grid;
  gap: 6px;
  max-height: 220px;
  overflow-y: auto;
}
.impact-diff-list li {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 6px;
  font-size: 12.5px;
}
.impact-job-list > li {
  padding: 8px 10px;
  border-radius: var(--radius-control);
  background: var(--surface-elevated);
  border: 1px solid var(--border-subtle);
  display: grid;
  gap: 4px;
  font-size: 12.5px;
}
.impact-job-list > li.incompatible {
  border-color: color-mix(in srgb, var(--status-danger, #dc2626) 38%, transparent);
}
.impact-job-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
}
.impact-issues,
.impact-changes {
  margin: 0;
  padding-left: 18px;
  display: grid;
  gap: 2px;
  font-size: 12px;
}
.impact-issues { color: var(--status-danger, #dc2626); }
.impact-changes { color: var(--text-secondary); }
.impact-note { margin: 0; font-size: 12px; }
.badge.ok { color: var(--status-ok); }
.badge.warn { color: var(--status-warn, #d97706); }
.badge.danger { color: var(--status-danger, #dc2626); }
</style>

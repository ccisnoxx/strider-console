<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { ElButton } from 'element-plus'
import { activate, check, choices, message, reason, register, RequestError } from '../api'
import type { Artifact, ArtifactDiagnostic, Check, Detail } from '../api'
import ActionDialog from './shared/ActionDialog.vue'

const props = defineProps<{ scope: Detail; initial: { id?: string; confirm?: boolean } }>()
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
const busy = ref(false)
const errorText = ref('')
const confirming = ref(props.initial.confirm)
const stageLabels: Record<string, string> = {
  artifact: '制品校验',
  target: '目标配置',
  readiness: '现场心跳',
}

const title = computed(() =>
  checked.value && confirming.value
    ? '切换默认版本'
    : props.initial.id || checked.value
      ? '部署就绪检查'
      : '登记制品',
)
const selectable = computed(
  () =>
    props.scope.can_publish &&
    checked.value?.ready &&
    checked.value.deployment_id !== checked.value.default_deployment_id,
)

const consequence = computed(() => {
  if (confirming.value && checked.value) {
    return `默认部署将从 ${checked.value.default_deployment_id ?? '未设置'}（修订 #${checked.value.default_revision}）切换至 ${checked.value.deployment_id}。跟随原默认的作业将使用新版本，已受理的运行仍按原冻结版本执行。`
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
  const status = await check(id)
  if (
    status.environment !== props.scope.environment ||
    status.default_revision !== props.scope.default_revision ||
    status.default_deployment_id !== props.scope.default_deployment_id
  ) {
    throw new RequestError(reason('default_changed'))
  }
  checked.value = status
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
  perform(async () => {
    const result = await activate(row)
    emit(
      'close',
      `已切换至 ${result.deployment_id} · 修订 ${result.revision}，更新了 ${result.updated_jobs} 个作业。`,
    )
  })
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
    width="560px"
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
        type="primary"
        :loading="busy"
        @click="confirming ? switchDefault() : confirming = true"
      >
        {{ confirming ? '确认切换' : '设为默认' }}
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
</style>

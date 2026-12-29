<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import { message, roles, RequestError } from '../api'
import {
  autoRecoveryStrategyLabels,
  create,
  dryRun,
  exactRecoveryCondition,
  formatProfileLimits,
  listResourceProfiles,
  modes,
  overlapLabels,
  type AutoRecoveryPolicy,
  type AutoRecoveryStrategy,
  type Creation,
  type MutexRules,
  type OverlapMode,
  type ResourceProfile,
  type Scope,
} from '../api/jobs'
import { listMembers, type MemberItem } from '../api/members'
import { initialRawParams, validateRawParams } from '../utils/params'
import ActionDialog from './shared/ActionDialog.vue'
import ParameterFields, { type RawParamMap } from './shared/ParameterFields.vue'

const props = defineProps<{ scope: Scope; options: Creation; canStart?: boolean }>()
const emit = defineEmits<{ close: [jobId?: string, dryRunId?: string, dryRunNotice?: string] }>()

const selected = ref(props.options.entries[0].name)
const entry = computed(() => props.options.entries.find(e => e.name === selected.value)!)
const isScript = computed(() => entry.value.runner_type === 'python_script' || entry.value.kind === 'PythonScript')
const supportsScriptCheckpoint = computed(
  () =>
    isScript.value &&
    entry.value.capabilities?.checkpoint_mode === 'file_cursor' &&
    entry.value.recovery_modes.includes('file_cursor'),
)
const isArtifactCheck = computed(() => entry.value.settlement_adapter === 'script.artifact_check')
const artifactSpecs = computed(() => (isArtifactCheck.value ? (entry.value.artifacts ?? []) : []))
const needsBrowser = computed(() => (entry.value.runtime_stack ?? '').includes('browser'))
const sinkIds = computed(() => (isScript.value ? [] : (entry.value.sink_ids ?? props.options.sink_ids)))
const runtimeBadgeText = computed(() => {
  const att = props.options.runtime_attestation
  if (!att) return ''
  const parts: string[] = []
  if (att.node_version) parts.push(`Node ${att.node_version}`)
  if (att.browser_engine && att.browser_version) parts.push(`${att.browser_engine} ${att.browser_version}`)
  return parts.join(' · ')
})
const sessionBadgeText = computed(() => {
  const sb = entry.value.session_binding
  if (!sb) return ''
  return `受控会话 ${sb.ref}（${sb.allow_concurrent ? '允许并发' : '平台互斥独占'} · ${sb.provider}）`
})
const entrySummaryText = computed(() => {
  const stack = entry.value.runtime_stack ?? 'python'
  if (isScript.value) {
    const logHint =
      entry.value.script_log_mode === 'redacted_lines' ? '受控脱敏行日志' : '仅结构化与异常摘要日志'
    const settleHint = isArtifactCheck.value
      ? `独立核验 ${artifactSpecs.value.length} 项输出产物（支持配置最低记录数门槛）`
      : '未配置独立业务数据验收'
    const telHint =
      entry.value.capabilities?.telemetry_mode === 'sdk'
        ? '已声明轻量脚本遥测 SDK'
        : '未接入业务进度遥测'
    const cpHint = supportsScriptCheckpoint.value
      ? '支持 file_cursor 文件游标检查点续跑（可选开启）'
      : '不支持断点恢复'
    return `普通 Python 脚本（环境 ${stack}）：提供运行状态、真实退出码与日志（${logHint}）；${settleHint}；${telHint}；${cpHint}。`
  }
  return `Strider ${entry.value.kind}（环境 ${stack}）：按框架事务契约核验数据交付。`
})
const mode = ref('none')
const overlap = ref<OverlapMode>('SKIP')
const waitTimeout = ref('3600')
const replaceTimeout = ref('300')
const profiles = ref<ResourceProfile[]>([])
const resourceProfile = ref('')
const autoEnabled = ref(false)
const autoStrategy = ref<AutoRecoveryStrategy>('recover_then_rerun')
const autoMaxRetries = ref('2')
const fields = ref<RawParamMap>({})
const thresholds = ref<Record<string, string>>({})
const artifactThresholds = ref<Record<string, string>>({})
const displayName = ref('')
const ownerAccountId = ref('')
const tagsText = ref('')
const sourceSummary = ref('')
const sinkSummary = ref('')
const description = ref('')
const startDryRunAfterCreate = ref(false)
const members = ref<MemberItem[]>([])
const busy = ref(false)
const error = ref('')

onMounted(async () => {
  try {
    members.value = (await listMembers(props.scope)).members
  } catch {
    members.value = []
  }
  try {
    profiles.value = (await listResourceProfiles()).profiles
  } catch {
    profiles.value = []
  }
})

watch(
  entry,
  current => {
    const scriptEntry = current.runner_type === 'python_script' || current.kind === 'PythonScript'
    const hasScriptCp =
      scriptEntry &&
      current.capabilities?.checkpoint_mode === 'file_cursor' &&
      current.recovery_modes.includes('file_cursor')
    mode.value = hasScriptCp ? 'file_cursor' : 'none'
    if (scriptEntry && !hasScriptCp) {
      autoStrategy.value = 'rerun_only'
      thresholds.value = {}
      artifactThresholds.value = {}
    } else if (autoStrategy.value === 'recover_only') {
      autoStrategy.value = 'recover_then_rerun'
      artifactThresholds.value = {}
    } else {
      artifactThresholds.value = {}
    }
    if ((current.runtime_stack ?? '').includes('browser') && resourceProfile.value) {
      const prof = profiles.value.find(p => p.name === resourceProfile.value)
      if (prof && !prof.required_labels.includes('browser')) {
        resourceProfile.value = ''
      }
    }
    fields.value = initialRawParams(current.parameters)
    error.value = ''
  },
  { immediate: true },
)

watch(mode, currentMode => {
  if (currentMode === 'none' && autoStrategy.value === 'recover_only') {
    autoStrategy.value = 'recover_then_rerun'
  }
})

// 后端接受 64 位整数。超过安全整数的门槛不能先转成 Number 再发送。
function limit(value: string) {
  if (!/^\d+$/.test(value) || BigInt(value) > 9223372036854775807n) {
    throw new RequestError('最低新增量须为 0～9223372036854775807 的整数。')
  }
  if (Number.isSafeInteger(Number(value))) return Number(value)
  if ('rawJSON' in JSON && typeof JSON.rawJSON === 'function') {
    return JSON.rawJSON(BigInt(value).toString())
  }
  throw new RequestError('当前浏览器无法精确发送此门槛，请使用支持大整数 JSON 的浏览器。')
}

async function submit() {
  if (busy.value) return
  error.value = ''
  busy.value = true
  try {
    const parameters = validateRawParams(entry.value.parameters, fields.value)
    const minimum: Record<string, unknown> = {}
    for (const id of sinkIds.value) {
      const raw = thresholds.value[id]?.trim()
      if (raw) minimum[id] = limit(raw)
    }
    const minRecords: Record<string, unknown> = {}
    for (const art of artifactSpecs.value) {
      const raw = artifactThresholds.value[art.id]?.trim()
      if (!raw) continue
      const parsed = limit(raw)
      if (BigInt(raw) < BigInt(art.min_records)) {
        throw new RequestError(`产物 ${art.id} 的最低记录数不得低于清单下限 ${art.min_records}。`)
      }
      minRecords[art.id] = parsed
    }
    const tags = tagsText.value
      .split(/[,，\s]+/)
      .map(s => s.trim())
      .filter(Boolean)
    if (tags.length > 10) {
      throw new RequestError('最多设置 10 个分类标签。')
    }
    const metadata = {
      ...(displayName.value.trim() ? { display_name: displayName.value.trim() } : {}),
      ...(ownerAccountId.value ? { owner_account_id: ownerAccountId.value } : {}),
      ...(tags.length ? { tags } : {}),
      ...(sourceSummary.value.trim() ? { source_summary: sourceSummary.value.trim() } : {}),
      ...(sinkSummary.value.trim() ? { sink_summary: sinkSummary.value.trim() } : {}),
      ...(description.value.trim() ? { description: description.value.trim() } : {}),
    }
    let mutexRules: MutexRules = { overlap: 'SKIP' }
    if (overlap.value === 'COALESCE_ONE') {
      const sec = Number(waitTimeout.value.trim())
      if (!/^\d+$/.test(waitTimeout.value.trim()) || sec < 60 || sec > 86400) {
        throw new RequestError('合并等待超时须为 60～86400 之间的整数秒。')
      }
      mutexRules = { overlap: 'COALESCE_ONE', wait_timeout_seconds: sec }
    } else if (overlap.value === 'REPLACE') {
      const sec = Number(replaceTimeout.value.trim())
      if (!/^\d+$/.test(replaceTimeout.value.trim()) || sec < 30 || sec > 3600) {
        throw new RequestError('停旧超时须为 30～3600 之间的整数秒。')
      }
      mutexRules = { overlap: 'REPLACE', replace_timeout_seconds: sec }
    }
    let autoPolicy: AutoRecoveryPolicy | null = null
    if (autoEnabled.value) {
      const retries = Number(autoMaxRetries.value.trim())
      if (!/^\d+$/.test(autoMaxRetries.value.trim()) || retries < 1 || retries > 5) {
        throw new RequestError('单链最大自动恢复次数须为 1～5 的整数。')
      }
      autoPolicy = {
        enabled: true,
        strategy: autoStrategy.value,
        retry_on: ['runtime_failed', 'oom_killed'],
        max_retries: retries,
        initial_delay_seconds: 30,
        backoff_multiplier: 2,
        max_delay_seconds: 600,
        window_seconds: 3600,
        window_max_restarts: 5,
      }
    }
    const result = await create(
      props.scope,
      props.options.default_revision,
      selected.value,
      parameters,
      minimum,
      mode.value,
      metadata,
      mutexRules,
      resourceProfile.value || null,
      autoPolicy,
      minRecords,
    )
    let dryRunId: string | undefined
    let dryRunNotice: string | undefined
    if (startDryRunAfterCreate.value && props.canStart) {
      try {
        const dec = await dryRun({ job_id: result.job_id }, crypto.randomUUID(), { parameters })
        if (dec.decision === 'ACCEPTED' && dec.crawl_run_id) {
          dryRunId = dec.crawl_run_id
        } else {
          dryRunNotice = `作业已创建，但试运行未受理（${dec.decision}${dec.reason ? '：' + dec.reason : ''}）。`
        }
      } catch (dryErr) {
        dryRunNotice = `作业已创建，但试运行触发失败：${message(dryErr)}`
      }
    }
    emit('close', result.job_id, dryRunId, dryRunNotice)
  } catch (e) {
    error.value = message(e)
  } finally {
    busy.value = false
  }
}
</script>

<template>
  <ActionDialog
    title="创建作业"
    :scope="`${scope.projectId} / ${scope.environment} · 默认部署 ${options.deployment_id} · 修订 #${options.default_revision}`"
    consequence="作业将绑定当前默认部署修订；若后续切换默认版本，跟随默认的作业将同步升级，单次已受理运行仍按冻结版本执行。"
    :busy="busy"
    :error="error"
    width="540px"
    @close="emit('close')"
  >
    <form id="job-form" @submit.prevent="submit" @input="error = ''">
      <label style="margin-top: 0">
        程序入口
        <select v-model="selected" :disabled="busy">
          <option v-for="item in options.entries" :key="item.name" :value="item.name">
            {{ item.name }} · {{ item.kind }}
          </option>
        </select>
      </label>
      <p class="muted" style="margin: 6px 0 10px; font-size: 12.5px; line-height: 1.5">
        {{ entrySummaryText }}
      </p>
      <p
        v-if="runtimeBadgeText || sessionBadgeText"
        class="muted mono"
        style="margin: -4px 0 12px; font-size: 12px; line-height: 1.4"
      >
        <span v-if="runtimeBadgeText">已验镜像运行时：{{ runtimeBadgeText }}</span>
        <span v-if="runtimeBadgeText && sessionBadgeText"> · </span>
        <span v-if="sessionBadgeText">{{ sessionBadgeText }}</span>
      </p>
      <ParameterFields v-model="fields" :schema="entry.parameters" :disabled="busy" />
      <label v-if="entry.recovery_modes.length">
        中断恢复方式
        <select v-model="mode" :disabled="busy">
          <option v-for="key in ['none', ...entry.recovery_modes]" :key="key" :value="key">
            {{ modes[key] }}
          </option>
        </select>
      </label>
      <p v-if="entry.kind === 'Spider' && mode !== 'none'" class="muted">{{ exactRecoveryCondition }}</p>
      <details class="thresholds">
        <summary>重叠冲突策略（当前：{{ overlapLabels[overlap] }}）</summary>
        <label>
          上一轮未结束时的处理策略
          <select v-model="overlap" :disabled="busy">
            <option value="SKIP">{{ overlapLabels.SKIP }}</option>
            <option value="COALESCE_ONE">{{ overlapLabels.COALESCE_ONE }}</option>
            <option value="REPLACE">{{ overlapLabels.REPLACE }}</option>
          </select>
        </label>
        <label v-if="overlap === 'COALESCE_ONE'">
          等待超时（秒，60～86400）
          <ElInput v-model="waitTimeout" inputmode="numeric" :disabled="busy" />
        </label>
        <label v-if="overlap === 'REPLACE'">
          等待旧运行退出超时（秒，30～3600）
          <ElInput v-model="replaceTimeout" inputmode="numeric" :disabled="busy" />
        </label>
      </details>
      <details class="thresholds">
        <summary>
          资源规格与自动恢复（规格：{{ resourceProfile || entry.default_resource_profile || 'http-small' }}）
        </summary>
        <label>
          资源规格模板
          <select v-model="resourceProfile" :disabled="busy">
            <option value="">
              沿用入口默认（{{ entry.default_resource_profile || 'http-small' }}）
            </option>
            <option
              v-for="prof in profiles"
              :key="prof.name"
              :value="prof.name"
              :disabled="needsBrowser && !prof.required_labels.includes('browser')"
            >
              {{ prof.label }}（{{ prof.name }} · {{ prof.slots }} 槽 · {{ formatProfileLimits(prof) }}）
            </option>
          </select>
        </label>
        <label style="display: flex; flex-direction: row; align-items: center; gap: 8px; margin-top: 10px">
          <input v-model="autoEnabled" type="checkbox" style="width: auto; margin: 0" :disabled="busy" />
          <span>启用受控异常自动恢复（默认退避 30s×2，窗口上限 5 次/时）</span>
        </label>
        <template v-if="autoEnabled">
          <label>
            恢复动作策略
            <select v-model="autoStrategy" :disabled="busy">
              <option value="recover_then_rerun" :disabled="isScript && !supportsScriptCheckpoint">
                {{ autoRecoveryStrategyLabels.recover_then_rerun }}
              </option>
              <option value="recover_only" :disabled="(isScript && !supportsScriptCheckpoint) || mode === 'none'">
                {{ autoRecoveryStrategyLabels.recover_only }}
              </option>
              <option value="rerun_only">{{ autoRecoveryStrategyLabels.rerun_only }}</option>
            </select>
          </label>
          <label>
            单链最大连续重试（1～5）
            <ElInput v-model="autoMaxRetries" inputmode="numeric" :disabled="busy" />
          </label>
        </template>
      </details>
      <details v-if="artifactSpecs.length" class="thresholds">
        <summary>产物最低记录数门槛（可选，不可低于清单下限）</summary>
        <label v-for="art in artifactSpecs" :key="art.id">
          {{ art.id }}（{{ art.format }} · {{ art.relative_path }} · 清单下限 {{ art.min_records }}）
          <ElInput
            v-model="artifactThresholds[art.id]"
            :aria-label="art.id"
            maxlength="19"
            inputmode="numeric"
            :placeholder="`留空沿用清单下限 ${art.min_records}`"
            :disabled="busy"
          />
        </label>
      </details>
      <details v-if="sinkIds.length" class="thresholds">
        <summary>最低新增量（可选）</summary>
        <label v-for="id in sinkIds" :key="id">
          {{ id }}
          <ElInput
            v-model="thresholds[id]"
            :aria-label="id"
            maxlength="19"
            inputmode="numeric"
            placeholder="留空不设门槛"
            :disabled="busy"
          />
        </label>
      </details>
      <details class="thresholds">
        <summary>业务名称、负责人与标签（可选）</summary>
        <label>
          业务名称
          <ElInput v-model="displayName" maxlength="128" placeholder="留空默认显示爬虫入口名" :disabled="busy" />
        </label>
        <label>
          负责人
          <select v-model="ownerAccountId" :disabled="busy">
            <option value="">暂不指定</option>
            <option v-for="m in members" :key="m.account_id" :value="m.account_id">
              {{ m.username }}（{{ roles[m.role] }}）
            </option>
          </select>
        </label>
        <label>
          标签（逗号或空格分隔）
          <ElInput v-model="tagsText" placeholder="例如：核心业务, 每日" :disabled="busy" />
        </label>
        <label>
          数据来源说明
          <ElInput v-model="sourceSummary" maxlength="256" placeholder="可选" :disabled="busy" />
        </label>
        <label>
          输出目标说明
          <ElInput v-model="sinkSummary" maxlength="256" placeholder="可选" :disabled="busy" />
        </label>
        <label>
          业务描述
          <ElInput v-model="description" maxlength="512" placeholder="可选" :disabled="busy" />
        </label>
      </details>
      <label
        v-if="canStart"
        style="display: flex; flex-direction: row; align-items: center; gap: 8px; margin-top: 12px"
      >
        <input v-model="startDryRunAfterCreate" type="checkbox" style="width: auto; margin: 0" :disabled="busy" />
        <span>创建后立即发起一次受控样本试运行（暂不启定时，不计入正式 SLA 与告警）</span>
      </label>
    </form>

    <template #footer>
      <ElButton :disabled="busy" @click="emit('close')">取消</ElButton>
      <ElButton type="primary" :loading="busy" form="job-form" native-type="submit">
        {{ startDryRunAfterCreate && canStart ? '创建并试运行' : '创建' }}
      </ElButton>
    </template>
  </ActionDialog>
</template>

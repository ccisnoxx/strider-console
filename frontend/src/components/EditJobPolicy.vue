<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import { message, RequestError } from '../api'
import {
  autoRecoveryStrategyLabels,
  autoRecoveryTriggerLabels,
  formatProfileLimits,
  listResourceProfiles,
  modes,
  overlapLabels,
  updatePolicy,
  type AutoRecoveryPolicy,
  type AutoRecoveryStrategy,
  type AutoRecoveryTrigger,
  type Job,
  type MutexRules,
  type OverlapMode,
  type ResourceProfile,
  type Scope,
} from '../api/jobs'
import ActionDialog from './shared/ActionDialog.vue'

const props = defineProps<{ scope: Scope; job: Job }>()
const emit = defineEmits<{ close: [saved?: boolean] }>()

const overlap = ref<OverlapMode>(props.job.mutex_rules?.overlap ?? 'SKIP')
const waitTimeout = ref(String(props.job.mutex_rules?.wait_timeout_seconds ?? 3600))
const replaceTimeout = ref(String(props.job.mutex_rules?.replace_timeout_seconds ?? 300))

const profiles = ref<ResourceProfile[]>([])
const profilesFailed = ref(false)
const resourceProfile = ref<string>(props.job.resource_profile ?? '')

const existingAr = props.job.auto_recovery_policy
const isScript = computed(
  () => props.job.runner_type === 'python_script' || props.job.entry_kind === 'PythonScript',
)
const availableRecoveryModes = computed(() => props.job.recovery_modes ?? [])
const supportsScriptCheckpoint = computed(
  () =>
    isScript.value &&
    props.job.capabilities?.checkpoint_mode === 'file_cursor' &&
    availableRecoveryModes.value.includes('file_cursor'),
)
const recoveryMode = ref<string>(props.job.recovery_mode ?? 'none')
const canRecoverStrategy = computed(
  () => (!isScript.value || supportsScriptCheckpoint.value) && recoveryMode.value !== 'none',
)
watch(canRecoverStrategy, allowed => {
  if (!allowed && autoStrategy.value === 'recover_only') {
    autoStrategy.value = isScript.value ? 'rerun_only' : 'recover_then_rerun'
  }
})
const isArtifactCheck = computed(
  () => props.job.settlement_adapter === 'script.artifact_check' && Boolean(props.job.artifacts?.length),
)
const artifactSpecs = computed(() => (isArtifactCheck.value ? (props.job.artifacts ?? []) : []))
const artifactThresholds = ref<Record<string, string>>(
  Object.fromEntries(
    (props.job.artifacts ?? []).map(a => [a.id, props.job.min_records?.[a.id] ?? '']),
  ),
)
const needsBrowser = computed(() => (props.job.runtime_stack ?? '').includes('browser'))
const autoEnabled = ref<boolean>(Boolean(existingAr?.enabled))
const autoStrategy = ref<AutoRecoveryStrategy>(
  existingAr?.strategy ?? (isScript.value && !supportsScriptCheckpoint.value ? 'rerun_only' : 'recover_then_rerun'),
)
const autoTriggers = ref<AutoRecoveryTrigger[]>(
  (() => {
    const base: AutoRecoveryTrigger[] = existingAr?.retry_on?.length
      ? [...existingAr.retry_on]
      : ['runtime_failed', 'oom_killed']
    return isScript.value && !isArtifactCheck.value
      ? base.filter(t => t !== 'delivery_incomplete')
      : base
  })(),
)
const maxRetries = ref(String(existingAr?.max_retries ?? 2))
const initialDelay = ref(String(existingAr?.initial_delay_seconds ?? 30))
const backoffMultiplier = ref(String(existingAr?.backoff_multiplier ?? 2))
const maxDelay = ref(String(existingAr?.max_delay_seconds ?? 600))
const windowSeconds = ref(String(existingAr?.window_seconds ?? 3600))
const windowMaxRestarts = ref(String(existingAr?.window_max_restarts ?? 5))

const busy = ref(false)
const error = ref('')

onMounted(async () => {
  try {
    const res = await listResourceProfiles()
    profiles.value = res.profiles
    profilesFailed.value = false
  } catch {
    profiles.value = []
    profilesFailed.value = true
  }
})

function parseBoundedInt(raw: string, min: number, max: number, label: string): number {
  if (!/^\d+$/.test(raw.trim())) {
    throw new RequestError(`${label}须为 ${min}～${max} 之间的整数。`)
  }
  const n = Number(raw.trim())
  if (!Number.isSafeInteger(n) || n < min || n > max) {
    throw new RequestError(`${label}须在 ${min}～${max} 之间。`)
  }
  return n
}

function toggleTrigger(trigger: AutoRecoveryTrigger) {
  const idx = autoTriggers.value.indexOf(trigger)
  if (idx >= 0) {
    autoTriggers.value.splice(idx, 1)
  } else {
    autoTriggers.value.push(trigger)
  }
}

async function submit() {
  if (busy.value) return
  error.value = ''
  busy.value = true
  try {
    let rules: MutexRules = { overlap: 'SKIP' }
    if (overlap.value === 'COALESCE_ONE') {
      rules = {
        overlap: 'COALESCE_ONE',
        wait_timeout_seconds: parseBoundedInt(waitTimeout.value, 60, 86400, '等待超时（秒）'),
      }
    } else if (overlap.value === 'REPLACE') {
      rules = {
        overlap: 'REPLACE',
        replace_timeout_seconds: parseBoundedInt(replaceTimeout.value, 30, 3600, '停旧超时（秒）'),
      }
    }

    let autoPolicy: AutoRecoveryPolicy | null = null
    if (autoEnabled.value) {
      const effectiveTriggers =
        isScript.value && !isArtifactCheck.value
          ? autoTriggers.value.filter(t => t !== 'delivery_incomplete')
          : [...autoTriggers.value]
      if (!effectiveTriggers.length) {
        throw new RequestError('启用自动恢复时至少需勾选一项触发条件。')
      }
      const retries = parseBoundedInt(maxRetries.value, 1, 5, '最大连续恢复次数')
      const initSec = parseBoundedInt(initialDelay.value, 10, 3600, '初始退避延迟（秒）')
      const maxSec = parseBoundedInt(maxDelay.value, 30, 14400, '退避上限（秒）')
      if (maxSec < initSec) {
        throw new RequestError('退避上限不得小于初始退避延迟。')
      }
      const mult = Number(backoffMultiplier.value.trim())
      if (!Number.isFinite(mult) || mult < 1 || mult > 4) {
        throw new RequestError('退避倍率须为 1.0～4.0 之间的数字。')
      }
      const winSec = parseBoundedInt(windowSeconds.value, 300, 86400, '预算时间窗口（秒）')
      const winMax = parseBoundedInt(windowMaxRestarts.value, 1, 20, '窗口内重启上限')
      autoPolicy = {
        enabled: true,
        strategy: autoStrategy.value,
        retry_on: effectiveTriggers,
        max_retries: retries,
        initial_delay_seconds: initSec,
        backoff_multiplier: Math.round(mult * 100) / 100,
        max_delay_seconds: maxSec,
        window_seconds: winSec,
        window_max_restarts: winMax,
      }
    } else if (existingAr) {
      const normalizedStrategy: AutoRecoveryStrategy =
        !canRecoverStrategy.value && existingAr.strategy === 'recover_only'
          ? isScript.value
            ? 'rerun_only'
            : 'recover_then_rerun'
          : existingAr.strategy
      autoPolicy = { ...existingAr, enabled: false, strategy: normalizedStrategy }
    }

    let minRecordsPatch: Record<string, unknown> | undefined
    if (isArtifactCheck.value) {
      const nextLimits: Record<string, unknown> = {}
      for (const art of artifactSpecs.value) {
        const raw = (artifactThresholds.value[art.id] ?? '').trim()
        if (!raw) continue
        if (!/^\d+$/.test(raw) || BigInt(raw) > 9223372036854775807n) {
          throw new RequestError(`产物 ${art.id} 最低记录数须为有效非负整数。`)
        }
        if (BigInt(raw) < BigInt(art.min_records)) {
          throw new RequestError(`产物 ${art.id} 最低记录数不得低于清单下限 ${art.min_records}。`)
        }
        if (Number.isSafeInteger(Number(raw))) {
          nextLimits[art.id] = Number(raw)
        } else if ('rawJSON' in JSON && typeof JSON.rawJSON === 'function') {
          nextLimits[art.id] = JSON.rawJSON(BigInt(raw).toString())
        } else {
          throw new RequestError('当前浏览器不支持发送超出安全整数范围的门槛。')
        }
      }
      minRecordsPatch = nextLimits
    }

    await updatePolicy(props.job, {
      mutex_rules: rules,
      resource_profile: resourceProfile.value || null,
      ...(availableRecoveryModes.value.length ? { recovery_mode: recoveryMode.value } : {}),
      auto_recovery_policy: autoPolicy,
      ...(isArtifactCheck.value ? { min_records: minRecordsPatch ?? {} } : {}),
    })
    emit('close', true)
  } catch (e) {
    error.value = message(e)
  } finally {
    busy.value = false
  }
}
</script>

<template>
  <ActionDialog
    title="编辑作业运行策略"
    :scope="`${scope.projectId} / ${scope.environment} · ${job.display_name || job.entry}`"
    :identifier="`${job.job_id} · 执行修订 #${job.revision}`"
    consequence="修改将递增作业执行修订，并冻结作用于后续新受理的运行；不会改写或强制中断当前已受理运行的快照。"
    :tone="overlap === 'REPLACE' || autoEnabled ? 'warning' : 'info'"
    :busy="busy"
    :error="error"
    width="580px"
    @close="emit('close')"
  >
    <form id="policy-form" @submit.prevent="submit" @input="error = ''">
      <fieldset class="policy-section">
        <legend>1. 重叠冲突策略</legend>
        <label style="margin-top: 0">
          当上一轮运行尚未结束时
          <select v-model="overlap" :disabled="busy">
            <option value="SKIP">{{ overlapLabels.SKIP }}</option>
            <option value="COALESCE_ONE">{{ overlapLabels.COALESCE_ONE }}</option>
            <option value="REPLACE">{{ overlapLabels.REPLACE }}</option>
          </select>
        </label>

        <p v-if="overlap === 'SKIP'" class="plan-note">
          直接跳过本次重叠触发并记录 <code>SKIPPED · job_overlap</code>，适合高频短采集任务。
        </p>

        <template v-else-if="overlap === 'COALESCE_ONE'">
          <label>
            最长等待时间（秒，60～86400）
            <ElInput v-model="waitTimeout" inputmode="numeric" :disabled="busy" />
          </label>
          <p class="plan-note">
            每作业仅保留 1 个等待槽，重复重叠触发会合并计数并保留最新参数；待当前运行自然释放后自动晋升。
          </p>
        </template>

        <template v-else>
          <label>
            等待旧运行退出超时（秒，30～3600）
            <ElInput v-model="replaceTimeout" inputmode="numeric" :disabled="busy" />
          </label>
          <p class="warning" style="margin-top: 8px">
            停旧启新仅在全部成员完成可信退出（VERIFIED / NOT_STARTED）且作业槽释放后才启动新运行；绝不强抢未释放的业务资源。
          </p>
        </template>
      </fieldset>

      <fieldset class="policy-section">
        <legend>2. 资源规格模板</legend>
        <label style="margin-top: 0">
          执行资源规格（控制多槽位核算、节点标签筛选与 Docker 容器上限）
          <select v-model="resourceProfile" :disabled="busy">
            <option value="">
              沿用入口默认规格（当前生效：{{ job.effective_resource_profile?.name || 'http-small' }}）
            </option>
            <option
              v-if="resourceProfile && !profiles.some(p => p.name === resourceProfile)"
              :value="resourceProfile"
            >
              当前已配置：{{ resourceProfile }}
            </option>
            <option
              v-for="prof in profiles"
              :key="prof.name"
              :value="prof.name"
              :disabled="needsBrowser && !prof.required_labels.includes('browser')"
            >
              {{ prof.label }}（{{ prof.name }} · {{ prof.slots }} 槽 · {{ formatProfileLimits(prof) }}
              {{ prof.required_labels.length ? ` · 需标签 ${prof.required_labels.join('/')}` : '' }}）
            </option>
          </select>
        </label>
        <p v-if="profilesFailed" class="warning" style="margin-top: 6px">
          资源规格目录暂未加载成功，已保留当前已配置规格；请刷新后再切换其他模板。
        </p>
      </fieldset>

      <fieldset class="policy-section">
        <legend>3. 中断恢复与受控自动恢复策略</legend>
        <label v-if="availableRecoveryModes.length" style="margin-top: 0; margin-bottom: 10px">
          中断恢复方式
          <select v-model="recoveryMode" :disabled="busy" @change="recoveryMode === 'none' && autoStrategy === 'recover_only' && (autoStrategy = 'rerun_only')">
            <option v-for="key in ['none', ...availableRecoveryModes]" :key="key" :value="key">
              {{ modes[key] ?? key }}
            </option>
          </select>
        </label>
        <label class="checkbox-row" style="margin-top: 0">
          <input v-model="autoEnabled" type="checkbox" :disabled="busy" />
          <span>启用受控异常自动恢复（带退避、单链次数与滑动窗口预算上限）</span>
        </label>

        <template v-if="autoEnabled">
          <label>
            恢复动作策略
            <select v-model="autoStrategy" :disabled="busy">
              <option value="recover_then_rerun" :disabled="isScript && !supportsScriptCheckpoint">
                {{ autoRecoveryStrategyLabels.recover_then_rerun }}
              </option>
              <option value="recover_only" :disabled="!canRecoverStrategy">
                {{ autoRecoveryStrategyLabels.recover_only }}{{ !canRecoverStrategy ? '（当前作业不支持中断恢复）' : '' }}
              </option>
              <option value="rerun_only">{{ autoRecoveryStrategyLabels.rerun_only }}</option>
            </select>
          </label>

          <div class="trigger-checks">
            <span class="field-caption">允许自动恢复的失败类型</span>
            <label
              v-for="key in (isScript && !isArtifactCheck ? (['runtime_failed', 'oom_killed'] as const) : (['runtime_failed', 'oom_killed', 'delivery_incomplete'] as const))"
              :key="key"
              class="checkbox-row"
            >
              <input
                type="checkbox"
                :checked="autoTriggers.includes(key)"
                :disabled="busy"
                @change="toggleTrigger(key)"
              />
              <span>{{ autoRecoveryTriggerLabels[key] }}</span>
            </label>
          </div>

          <div class="policy-grid">
            <label>
              单链最大重试（1～5）
              <ElInput v-model="maxRetries" inputmode="numeric" :disabled="busy" />
            </label>
            <label>
              初始退避延迟（秒，10～3600）
              <ElInput v-model="initialDelay" inputmode="numeric" :disabled="busy" />
            </label>
            <label>
              退避倍率（1.0～4.0）
              <ElInput v-model="backoffMultiplier" inputmode="decimal" :disabled="busy" />
            </label>
            <label>
              退避上限（秒，30～14400）
              <ElInput v-model="maxDelay" inputmode="numeric" :disabled="busy" />
            </label>
            <label>
              预算窗口（秒，300～86400）
              <ElInput v-model="windowSeconds" inputmode="numeric" :disabled="busy" />
            </label>
            <label>
              窗口内重启上限（1～20）
              <ElInput v-model="windowMaxRestarts" inputmode="numeric" :disabled="busy" />
            </label>
          </div>

          <p class="plan-note" style="margin-top: 8px">
            安全硬闸门：用户主动停止、退出未核验（UNVERIFIED）、证据冲突（CONFLICT）或人工核对未结案时绝不自动重启，将直接阻断并发送告警通知。
          </p>
        </template>
      </fieldset>

      <fieldset v-if="isArtifactCheck" class="policy-section">
        <legend>4. 产物验收最低记录数门槛</legend>
        <label v-for="art in artifactSpecs" :key="art.id" style="margin-top: 8px">
          {{ art.id }}（{{ art.format }} · {{ art.relative_path }} · 清单下限 {{ art.min_records }}）
          <ElInput
            v-model="artifactThresholds[art.id]"
            inputmode="numeric"
            maxlength="19"
            :placeholder="`留空沿用清单下限 ${art.min_records}`"
            :disabled="busy"
          />
        </label>
      </fieldset>
    </form>

    <template #footer>
      <ElButton :disabled="busy" @click="emit('close')">取消</ElButton>
      <ElButton
        :type="overlap === 'REPLACE' || autoEnabled ? 'warning' : 'primary'"
        :loading="busy"
        form="policy-form"
        native-type="submit"
      >
        保存策略
      </ElButton>
    </template>
  </ActionDialog>
</template>

<style scoped>
.policy-section {
  border: 1px solid var(--border-subtle);
  border-radius: var(--radius-control);
  padding: 12px 14px;
  margin: 0 0 12px;
}
.policy-section legend {
  padding: 0 6px;
  font-size: 13px;
  font-weight: 600;
  color: var(--text-primary);
}
.checkbox-row {
  display: flex;
  flex-direction: row;
  align-items: center;
  gap: 8px;
  font-size: 13px;
  margin-top: 6px;
}
.checkbox-row input {
  width: auto;
  margin: 0;
}
.trigger-checks {
  margin-top: 10px;
}
.field-caption {
  display: block;
  font-size: 12.5px;
  color: var(--text-secondary);
  margin-bottom: 4px;
}
.policy-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 8px 12px;
  margin-top: 8px;
}
</style>

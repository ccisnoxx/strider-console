<script setup lang="ts">
import { ref, watch } from 'vue'
import { ElButton } from 'element-plus'
import { message, RequestError } from '../api'
import {
  preview,
  save,
  type Job,
  type Preview,
  type ScheduleKind,
  type ScheduleSpecInput,
  type Scope,
} from '../api/jobs'
import ActionDialog from './shared/ActionDialog.vue'
import SchedulePreview from './shared/SchedulePreview.vue'

const props = defineProps<{ scope: Scope; job: Job; writable: boolean }>()
const emit = defineEmits<{ close: [saved?: boolean] }>()

function toLocalDateTimeInput(iso?: string | null): string {
  const date = iso ? new Date(iso) : new Date(Date.now() + 3600_000)
  if (Number.isNaN(date.getTime())) return ''
  const pad = (n: number) => String(n).padStart(2, '0')
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`
}

function initialInterval(seconds?: number | null): { value: string; unit: 'minutes' | 'hours' | 'days' } {
  if (!seconds) return { value: '30', unit: 'minutes' }
  if (seconds % 86400 === 0) return { value: String(seconds / 86400), unit: 'days' }
  if (seconds % 3600 === 0) return { value: String(seconds / 3600), unit: 'hours' }
  return { value: String(Math.max(1, Math.round(seconds / 60))), unit: 'minutes' }
}

const plan = props.job.schedule
const initInt = initialInterval(plan?.interval_seconds)
const kind = ref<ScheduleKind>(plan?.kind ?? 'cron')
const cron = ref(plan?.cron ?? '0 9 * * *')
const intervalValue = ref(initInt.value)
const intervalUnit = ref<'minutes' | 'hours' | 'days'>(initInt.unit)
const runAtLocal = ref(toLocalDateTimeInput(plan?.run_at))
const zone = ref(plan?.timezone ?? 'Asia/Shanghai')
const minutes = ref(String(plan?.catch_up_minutes ?? (kind.value === 'date' ? 0 : 30)))
const times = ref<Preview>()
const busy = ref(false)
const error = ref('')
const conflict = ref(false)
const reEnableOnSave = ref(Boolean(plan && !plan.enabled && plan.kind === 'date' && !plan.pause_reason))
const title = !props.writable ? '计划预览' : plan ? '编辑计划' : '配置计划'

watch([kind, cron, intervalValue, intervalUnit, runAtLocal, zone, minutes], () => {
  times.value = undefined
  error.value = ''
})

watch(kind, next => {
  if (next === 'date' && minutes.value === '30' && !plan) minutes.value = '0'
  if (next !== 'date' && minutes.value === '0') minutes.value = '30'
})

function buildSpec(includeDateWindow: boolean): { spec: ScheduleSpecInput; windowMinutes: number } {
  const tz = zone.value.trim()
  const minW = kind.value === 'date' ? 0 : 1
  const windowMinutes = Number(minutes.value)
  if (!/^\d+$/.test(minutes.value) || windowMinutes < minW || windowMinutes > 2147483647) {
    throw new RequestError(
      kind.value === 'date'
        ? '单次定时允许延迟窗口须为 0～2147483647 的整数分钟。'
        : '补跑窗口须为 1～2147483647 的整数分钟。',
    )
  }
  if (kind.value === 'cron') {
    return { spec: { kind: 'cron', cron: cron.value.trim(), timezone: tz }, windowMinutes }
  }
  if (kind.value === 'interval') {
    const raw = Number(intervalValue.value)
    if (!/^\d+$/.test(intervalValue.value.trim()) || raw < 1) {
      throw new RequestError('固定间隔须为正整数。')
    }
    const mult = intervalUnit.value === 'days' ? 86400 : intervalUnit.value === 'hours' ? 3600 : 60
    const seconds = raw * mult
    if (seconds < 60 || seconds > 31536000) {
      throw new RequestError('固定间隔须在 1 分钟至 365 天之间。')
    }
    return {
      spec: { kind: 'interval', interval_seconds: seconds, interval_mode: 'fixed_rate', timezone: tz },
      windowMinutes,
    }
  }
  if (!runAtLocal.value) {
    throw new RequestError('请选择单次执行时间。')
  }
  const dt = new Date(runAtLocal.value)
  if (Number.isNaN(dt.getTime())) {
    throw new RequestError('单次执行时间格式无效。')
  }
  return {
    spec: {
      kind: 'date',
      run_at: dt.toISOString(),
      timezone: tz,
      ...(includeDateWindow ? { catch_up_minutes: windowMinutes } : {}),
    },
    windowMinutes,
  }
}

async function calculate() {
  if (busy.value) return
  busy.value = true
  error.value = ''
  times.value = undefined
  try {
    const { spec } = buildSpec(true)
    times.value = await preview(props.job, spec)
  } catch (e) {
    error.value = message(e)
  } finally {
    busy.value = false
  }
}

async function submit() {
  if (!props.writable || busy.value || !times.value || conflict.value) return
  busy.value = true
  error.value = ''
  try {
    const { spec, windowMinutes } = buildSpec(false)
    await save(props.job, {
      ...spec,
      catch_up_minutes: windowMinutes,
      ...(plan && !plan.enabled && reEnableOnSave.value ? { enabled: true } : {}),
    })
    emit('close', true)
  } catch (e) {
    error.value = message(e)
    if (e instanceof RequestError && e.code === 'schedule_changed') conflict.value = true
  } finally {
    busy.value = false
  }
}
</script>

<template>
  <ActionDialog
    :title="title"
    :scope="`${scope.projectId} / ${scope.environment} · ${job.display_name || job.entry}`"
    :identifier="`${job.job_id} · 计划修订 #${plan?.revision ?? 0}`"
    dialog-class="schedule-editor"
    width="640px"
    :busy="busy"
    :error="error"
    @close="emit('close')"
  >
    <SchedulePreview
      v-model:kind="kind"
      v-model:cron="cron"
      v-model:interval-value="intervalValue"
      v-model:interval-unit="intervalUnit"
      v-model:run-at-local="runAtLocal"
      v-model:timezone="zone"
      v-model:catch-up-minutes="minutes"
      :writable="writable"
      :disabled="busy"
      :conflict="conflict"
      :enabled-state="plan?.enabled ?? null"
      :preview="times"
    />

    <label
      v-if="writable && plan && !plan.enabled"
      style="display: flex; align-items: center; gap: 8px; margin-top: 12px; cursor: pointer"
    >
      <input v-model="reEnableOnSave" type="checkbox" :disabled="busy || conflict" />
      <span>保存后同时启用该计划（未勾选时将保持暂停状态）</span>
    </label>

    <template #footer>
      <ElButton :disabled="busy" @click="emit('close')">关闭</ElButton>
      <ElButton
        :disabled="busy || conflict"
        :type="writable ? 'default' : 'primary'"
        :loading="busy && !times"
        @click="calculate"
      >
        {{ kind === 'date' ? '预览时间' : '预览五次' }}
      </ElButton>
      <ElButton
        v-if="writable"
        type="primary"
        :disabled="!times || busy || conflict"
        :loading="busy && !!times"
        @click="submit"
      >
        保存计划
      </ElButton>
    </template>
  </ActionDialog>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ElButton } from 'element-plus'
import { message } from '../api'
import { preview, save, type Job, type Preview, type Scope } from '../api/jobs'
import ActionDialog from './shared/ActionDialog.vue'
import SchedulePreview from './shared/SchedulePreview.vue'

const props = defineProps<{ scope: Scope; job: Job; writable: boolean }>()
const emit = defineEmits<{ close: [saved?: boolean] }>()

const plan = props.job.schedule
const cron = ref(plan?.cron ?? '0 9 * * *')
const zone = ref(plan?.timezone ?? 'Asia/Shanghai')
const minutes = ref(String(plan?.catch_up_minutes ?? 30))
const calendar = computed(() => ({ cron: cron.value.trim(), timezone: zone.value.trim() }))
const times = ref<Preview>()
const busy = ref(false)
const error = ref('')
const conflict = ref(false)
const title = !props.writable ? '计划预览' : plan ? '编辑计划' : '配置计划'

watch([cron, zone], () => {
  times.value = undefined
  error.value = ''
})

async function calculate() {
  if (busy.value) return
  busy.value = true
  error.value = ''
  times.value = undefined
  try {
    times.value = await preview(props.job, calendar.value)
  } catch (e) {
    error.value = message(e)
  } finally {
    busy.value = false
  }
}

async function submit() {
  if (!props.writable || busy.value || !times.value || conflict.value) return
  const windowMinutes = Number(minutes.value)
  if (!/^\d+$/.test(minutes.value) || windowMinutes < 1 || windowMinutes > 2147483647) {
    error.value = '补跑窗口须为 1～2147483647 的整数分钟。'
    return
  }
  busy.value = true
  error.value = ''
  try {
    await save(props.job, { ...calendar.value, catch_up_minutes: windowMinutes })
    emit('close', true)
  } catch (e) {
    error.value = message(e)
    conflict.value = true
  } finally {
    busy.value = false
  }
}
</script>

<template>
  <ActionDialog
    :title="title"
    :scope="`${scope.projectId} / ${scope.environment} · ${job.entry}`"
    :identifier="`${job.job_id} · 计划修订 #${plan?.revision ?? 0}`"
    dialog-class="schedule-editor"
    width="620px"
    :busy="busy"
    :error="error"
    @close="emit('close')"
  >
    <SchedulePreview
      v-model:cron="cron"
      v-model:timezone="zone"
      v-model:catch-up-minutes="minutes"
      :writable="writable"
      :disabled="busy"
      :conflict="conflict"
      :enabled-state="plan?.enabled ?? null"
      :preview="times"
    />

    <template #footer>
      <ElButton :disabled="busy" @click="emit('close')">关闭</ElButton>
      <ElButton
        :disabled="busy || conflict"
        :type="writable ? 'default' : 'primary'"
        :loading="busy && !times"
        @click="calculate"
      >
        预览五次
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

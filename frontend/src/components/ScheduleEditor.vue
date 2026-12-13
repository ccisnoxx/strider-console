<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ElButton, ElDialog, ElInput } from 'element-plus'
import { message } from '../api'
import { preview, save, type Job, type Preview, type Scope } from '../api/jobs'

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
  const window = Number(minutes.value)
  if (!/^\d+$/.test(minutes.value) || window < 1 || window > 2147483647) {
    error.value = '补跑窗口须为 1～2147483647 的整数分钟。'
    return
  }
  busy.value = true
  error.value = ''
  try {
    await save(props.job, { ...calendar.value, catch_up_minutes: window })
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
  <ElDialog :model-value="true" :title="title" width="620px" align-center class="schedule-editor"
    :show-close="!busy" :close-on-click-modal="false" :close-on-press-escape="!busy" @close="emit('close')">
    <p class="scope">{{ scope.projectId }} / {{ scope.environment }} · {{ job.entry }} · {{ job.job_id.slice(0, 12) }}</p>
    <div class="calendar-fields">
      <label>Cron（分 时 日 月 周）
        <ElInput v-model="cron" aria-label="Cron" :disabled="busy || conflict" maxlength="256" />
      </label>
      <label>时区
        <ElInput v-model="zone" aria-label="时区" :disabled="busy || conflict" maxlength="128" />
      </label>
    </div>
    <label v-if="writable">补跑窗口（分钟）
      <ElInput v-model="minutes" aria-label="补跑窗口" :disabled="busy || conflict" inputmode="numeric" />
    </label>
    <p class="plan-note" v-if="writable">{{ plan?.enabled === false ? '保存后仍为暂停状态。' : '保存后按计划触发。' }}上次运行未结束时跳过。</p>
    <section v-if="times" class="preview" aria-label="未来五次触发">
      <h3>未来五次触发</h3>
      <div class="time-pair"><strong>当地时间 · {{ zone }}</strong><strong>UTC</strong></div>
      <div v-for="time in times.times" :key="time.utc" class="time-pair">
        <time :datetime="time.local">{{ time.local.replace('T', '\n') }}</time>
        <time :datetime="time.utc">{{ time.utc.slice(0, 19).replace('T', '\n') }}</time>
      </div>
    </section>
    <p v-if="error" role="alert">{{ error }}</p>
    <template #footer>
      <ElButton :disabled="busy" @click="emit('close')">关闭</ElButton>
      <ElButton :disabled="busy || conflict" :type="writable ? 'default' : 'primary'" @click="calculate">预览五次</ElButton>
      <ElButton v-if="writable" type="primary" :disabled="!times || busy || conflict" @click="submit">
        保存计划
      </ElButton>
    </template>
  </ElDialog>
</template>

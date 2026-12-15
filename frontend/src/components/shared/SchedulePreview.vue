<script setup lang="ts">
import { ElInput } from 'element-plus'
import type { Preview } from '../../api/jobs'

defineProps<{
  cron: string
  timezone: string
  catchUpMinutes: string
  writable: boolean
  disabled?: boolean
  conflict?: boolean
  enabledState?: boolean | null
  preview?: Preview
}>()

const emit = defineEmits<{
  'update:cron': [value: string]
  'update:timezone': [value: string]
  'update:catchUpMinutes': [value: string]
}>()
</script>

<template>
  <div class="schedule-preview-block">
    <div class="calendar-fields">
      <label>
        Cron（分 时 日 月 周）
        <ElInput
          :model-value="cron"
          aria-label="Cron"
          :disabled="disabled || conflict"
          maxlength="256"
          @update:model-value="emit('update:cron', String($event))"
        />
      </label>
      <label>
        时区（IANA）
        <ElInput
          :model-value="timezone"
          aria-label="时区"
          :disabled="disabled || conflict"
          maxlength="128"
          @update:model-value="emit('update:timezone', String($event))"
        />
      </label>
    </div>

    <label v-if="writable">
      补跑窗口（分钟）
      <ElInput
        :model-value="catchUpMinutes"
        aria-label="补跑窗口"
        :disabled="disabled || conflict"
        inputmode="numeric"
        @update:model-value="emit('update:catchUpMinutes', String($event))"
      />
    </label>

    <p v-if="writable" class="plan-note">
      {{ enabledState === false ? '保存后仍为暂停状态。' : '保存后按计划触发。' }}上次运行未结束时跳过。
    </p>
    <p v-else class="plan-note">
      只读预览模式：可试算 Cron 与时区对应的未来触发时间，不修改服务端计划。
    </p>

    <p v-if="conflict" class="warning" style="margin-top: 10px">
      计划修订已发生变化，请关闭弹窗并刷新后再重新编辑。
    </p>

    <section v-if="preview" class="preview" aria-label="未来五次触发">
      <h3>未来五次触发</h3>
      <div class="time-pair head">
        <strong>当地时间 · {{ timezone }}</strong>
        <strong>UTC</strong>
      </div>
      <div v-for="time in preview.times" :key="time.utc" class="time-pair">
        <time :datetime="time.local">{{ time.local.replace('T', '\n') }}</time>
        <time :datetime="time.utc">{{ time.utc.slice(0, 19).replace('T', '\n') }}</time>
      </div>
    </section>
  </div>
</template>

<style scoped>
.schedule-preview-block {
  display: flex;
  flex-direction: column;
}
</style>

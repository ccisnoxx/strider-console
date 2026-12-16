<script setup lang="ts">
import { ElInput } from 'element-plus'
import type { Preview, ScheduleKind } from '../../api/jobs'

defineProps<{
  kind: ScheduleKind
  cron: string
  intervalValue: string
  intervalUnit: 'minutes' | 'hours' | 'days'
  runAtLocal: string
  timezone: string
  catchUpMinutes: string
  writable: boolean
  disabled?: boolean
  conflict?: boolean
  enabledState?: boolean | null
  preview?: Preview
}>()

const emit = defineEmits<{
  'update:kind': [value: ScheduleKind]
  'update:cron': [value: string]
  'update:intervalValue': [value: string]
  'update:intervalUnit': [value: 'minutes' | 'hours' | 'days']
  'update:runAtLocal': [value: string]
  'update:timezone': [value: string]
  'update:catchUpMinutes': [value: string]
}>()
</script>

<template>
  <div class="schedule-preview-block">
    <div class="kind-switcher" role="radiogroup" aria-label="计划类型">
      <button
        v-for="item in [
          { key: 'cron', label: 'Cron 周期' },
          { key: 'interval', label: '固定间隔' },
          { key: 'date', label: '指定时间单次' },
        ] as const"
        :key="item.key"
        type="button"
        class="kind-pill"
        :disabled="disabled || conflict"
        :aria-pressed="kind === item.key"
        @click="emit('update:kind', item.key)"
      >
        {{ item.label }}
      </button>
    </div>

    <div v-if="kind === 'cron'" class="calendar-fields">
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

    <div v-else-if="kind === 'interval'" class="calendar-fields">
      <label>
        间隔周期（固定周期 fixed_rate）
        <div class="interval-row">
          <ElInput
            :model-value="intervalValue"
            aria-label="间隔数值"
            :disabled="disabled || conflict"
            inputmode="numeric"
            @update:model-value="emit('update:intervalValue', String($event))"
          />
          <select
            aria-label="间隔单位"
            :value="intervalUnit"
            :disabled="disabled || conflict"
            @change="emit('update:intervalUnit', ($event.target as HTMLSelectElement).value as 'minutes' | 'hours' | 'days')"
          >
            <option value="minutes">分钟</option>
            <option value="hours">小时</option>
            <option value="days">天</option>
          </select>
        </div>
      </label>
      <label>
        展示时区（IANA）
        <ElInput
          :model-value="timezone"
          aria-label="时区"
          :disabled="disabled || conflict"
          maxlength="128"
          @update:model-value="emit('update:timezone', String($event))"
        />
      </label>
    </div>

    <div v-else class="calendar-fields">
      <label>
        执行时间（浏览器本地时间，预览核对目标时区与 UTC）
        <input
          type="datetime-local"
          aria-label="执行时间"
          class="native-dt"
          :value="runAtLocal"
          :disabled="disabled || conflict"
          @input="emit('update:runAtLocal', ($event.target as HTMLInputElement).value)"
        />
      </label>
      <label>
        展示时区（IANA）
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
      {{ kind === 'date' ? '错过允许延迟窗口（分钟，填 0 表示错过即跳过）' : '补跑窗口（分钟）' }}
      <ElInput
        :model-value="catchUpMinutes"
        aria-label="补跑窗口"
        :disabled="disabled || conflict"
        inputmode="numeric"
        @update:model-value="emit('update:catchUpMinutes', String($event))"
      />
    </label>

    <p v-if="writable" class="plan-note">
      <template v-if="kind === 'interval'">
        采用固定周期（<code>fixed_rate</code>）：从计划时刻等间隔推进，不随单次执行耗时顺延。重叠冲突遵循作业重叠策略。
      </template>
      <template v-else-if="kind === 'date'">
        单次定时到期触发一次后将自动关闭，不会重复执行；填 0 分钟表示错过即跳过（保留 60 秒轮询宽限）。
      </template>
      <template v-else>
        按日历 Cron 周期触发；重叠冲突遵循作业重叠策略。
      </template>
      <strong v-if="enabledState === false" style="display: block; margin-top: 4px">
        当前计划处于已暂停/已关闭状态；除非勾选「保存后同时启用」，否则保存后不会自动触发。
      </strong>
    </p>
    <p v-else class="plan-note">
      只读预览模式：可试算时间规则对应的未来触发时刻，不修改服务端计划。
    </p>

    <p v-if="conflict" class="warning" style="margin-top: 10px">
      计划修订已发生变化，请关闭弹窗并刷新后再重新编辑。
    </p>

    <section v-if="preview" class="preview" aria-label="计划触发预览">
      <h3>{{ kind === 'date' ? '单次触发预览' : '未来五次触发' }}</h3>
      <div class="time-pair head">
        <strong>当地时间 · {{ timezone }}</strong>
        <strong>UTC</strong>
      </div>
      <div v-for="time in preview.times" :key="time.utc" class="time-pair">
        <time :datetime="time.local">{{ time.local.replace('T', '\n') }}</time>
        <time :datetime="time.utc">{{ time.utc.slice(0, 19).replace('T', '\n') }}</time>
      </div>
      <div v-if="preview.latest_start_at" class="time-pair latest-row">
        <span>最晚允许启动：{{ preview.latest_start_at.local.replace('T', ' ') }}</span>
        <span>{{ preview.latest_start_at.utc.slice(0, 19).replace('T', ' ') }} UTC</span>
      </div>
    </section>
  </div>
</template>

<style scoped>
.schedule-preview-block {
  display: flex;
  flex-direction: column;
}
.kind-switcher {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 14px;
}
.kind-pill {
  padding: 6px 13px;
  border-radius: 999px;
  font-size: 13px;
  border: 1px solid var(--border-subtle);
  background: var(--surface-inset);
  color: var(--text-secondary);
}
.kind-pill[aria-pressed='true'] {
  border-color: var(--accent-link);
  background: var(--surface-row-selected);
  color: var(--text-primary);
  font-weight: 580;
}
.interval-row {
  display: grid;
  grid-template-columns: 1fr 96px;
  gap: 8px;
}
.native-dt {
  width: 100%;
  height: 36px;
  padding: 0 10px;
  border-radius: var(--radius-control);
  border: 1px solid var(--border-strong);
  background: var(--surface-solid);
  color: var(--text-primary);
  font: inherit;
}
.latest-row {
  background: rgba(96, 165, 250, 0.08);
  color: var(--text-secondary);
}
</style>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import { message, RequestError } from '../api'
import { create, modes, type Creation, type Scope } from '../api/jobs'
import ActionDialog from './shared/ActionDialog.vue'

const props = defineProps<{ scope: Scope; options: Creation }>()
const emit = defineEmits<{ close: [jobId?: string] }>()

const selected = ref(props.options.entries[0].name)
const entry = computed(() => props.options.entries.find(e => e.name === selected.value)!)
const sinkIds = computed(() => entry.value.sink_ids ?? props.options.sink_ids)
const mode = ref('none')
const fields = ref<Record<string, string>>({})
const thresholds = ref<Record<string, string>>({})
const busy = ref(false)
const error = ref('')

watch(
  entry,
  current => {
    mode.value = 'none'
    fields.value = Object.fromEntries(
      Object.entries(current.parameters).map(([name, rule]) => [name, String(rule.default)]),
    )
    error.value = ''
  },
  { immediate: true },
)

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
    const parameters: Record<string, number> = {}
    for (const [key, rule] of Object.entries(entry.value.parameters)) {
      const raw = fields.value[key].trim()
      const value = Number(raw)
      if (
        !/^-?\d+$/.test(raw) ||
        !Number.isSafeInteger(value) ||
        value < rule.minimum ||
        value > rule.maximum
      ) {
        throw new RequestError(`${key} 必须是 ${rule.minimum}～${rule.maximum} 的整数。`)
      }
      parameters[key] = value
    }
    const minimum: Record<string, unknown> = {}
    for (const id of sinkIds.value) {
      const raw = thresholds.value[id]?.trim()
      if (raw) minimum[id] = limit(raw)
    }
    const result = await create(
      props.scope,
      props.options.default_revision,
      selected.value,
      parameters,
      minimum,
      mode.value,
    )
    emit('close', result.job_id)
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
        爬虫入口
        <select v-model="selected" :disabled="busy">
          <option v-for="item in options.entries" :key="item.name" :value="item.name">
            {{ item.name }} · {{ item.kind }}
          </option>
        </select>
      </label>
      <label v-for="(rule, key) in entry.parameters" :key="key">
        {{ key }}（{{ rule.minimum }}～{{ rule.maximum }}）
        <ElInput v-model="fields[key]" :aria-label="key" inputmode="numeric" :disabled="busy" />
      </label>
      <label v-if="entry.recovery_modes.length">
        中断恢复方式
        <select v-model="mode" :disabled="busy">
          <option v-for="key in ['none', ...entry.recovery_modes]" :key="key" :value="key">
            {{ modes[key] }}
          </option>
        </select>
      </label>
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
    </form>

    <template #footer>
      <ElButton :disabled="busy" @click="emit('close')">取消</ElButton>
      <ElButton type="primary" :loading="busy" form="job-form" native-type="submit">创建</ElButton>
    </template>
  </ActionDialog>
</template>

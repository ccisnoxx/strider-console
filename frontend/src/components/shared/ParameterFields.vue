<script setup lang="ts">
import { ElInput, ElSwitch } from 'element-plus'
import type { ParamRule } from '../../api/jobs'

export type RawParamMap = Record<string, string | boolean>

const props = defineProps<{
  schema: Record<string, ParamRule>
  modelValue: RawParamMap
  disabled?: boolean
}>()

const emit = defineEmits<{
  'update:modelValue': [value: RawParamMap]
}>()

function ruleType(rule: ParamRule): 'integer' | 'boolean' | 'enum' | 'string' {
  return rule.type ?? 'integer'
}

function updateField(key: string, value: string | boolean) {
  emit('update:modelValue', { ...props.modelValue, [key]: value })
}

function labelHint(rule: ParamRule): string {
  const t = ruleType(rule)
  if (t === 'integer' && 'minimum' in rule) return `（整数 ${rule.minimum}～${rule.maximum}）`
  if (t === 'boolean') return '（开关）'
  if (t === 'enum' && 'values' in rule) return `（枚举，共 ${rule.values.length} 项）`
  if (t === 'string' && 'maxLength' in rule) {
    if (rule.format === 'date') return '（日期 YYYY-MM-DD）'
    const min = rule.minLength ?? 0
    return `（文本 ${min}～${rule.maxLength} 字符${rule.pattern ? ` · ${rule.pattern}` : ''}）`
  }
  return ''
}
</script>

<template>
  <template v-for="(rule, key) in schema" :key="key">
    <label v-if="ruleType(rule) === 'boolean'" class="param-bool-row">
      <span>{{ key }}{{ labelHint(rule) }}</span>
      <ElSwitch
        :model-value="Boolean(modelValue[key])"
        :aria-label="key"
        :disabled="disabled"
        @update:model-value="updateField(key, Boolean($event))"
      />
    </label>

    <label v-else-if="ruleType(rule) === 'enum' && 'values' in rule">
      {{ key }}{{ labelHint(rule) }}
      <select
        :aria-label="key"
        :value="String(modelValue[key] ?? rule.default)"
        :disabled="disabled"
        @change="updateField(key, ($event.target as HTMLSelectElement).value)"
      >
        <option v-for="opt in rule.values" :key="opt" :value="opt">{{ opt }}</option>
      </select>
    </label>

    <label v-else-if="ruleType(rule) === 'string' && 'maxLength' in rule">
      {{ key }}{{ labelHint(rule) }}
      <ElInput
        :model-value="String(modelValue[key] ?? '')"
        :aria-label="key"
        :maxlength="rule.maxLength"
        :placeholder="rule.format === 'date' ? 'YYYY-MM-DD' : undefined"
        :disabled="disabled"
        @update:model-value="updateField(key, String($event))"
      />
    </label>

    <label v-else>
      {{ key }}{{ labelHint(rule) }}
      <ElInput
        :model-value="String(modelValue[key] ?? '')"
        :aria-label="key"
        inputmode="numeric"
        :disabled="disabled"
        @update:model-value="updateField(key, String($event))"
      />
    </label>
  </template>
</template>

<style scoped>
.param-bool-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
}
</style>

<script setup lang="ts">
import { ElDialog } from 'element-plus'
import { AlertTriangle, Info, ShieldAlert } from 'lucide-vue-next'

withDefaults(
  defineProps<{
    title: string
    scope?: string
    identifier?: string
    consequence?: string
    tone?: 'info' | 'warning' | 'danger'
    busy?: boolean
    error?: string
    width?: string
    dialogClass?: string
  }>(),
  {
    tone: 'info',
    busy: false,
    width: '540px',
  },
)

const emit = defineEmits<{ close: [] }>()
</script>

<template>
  <ElDialog
    :model-value="true"
    :title="title"
    :width="width"
    align-center
    :class="dialogClass"
    :show-close="!busy"
    :close-on-click-modal="false"
    :close-on-press-escape="!busy"
    @close="emit('close')"
  >
    <div v-if="scope || identifier" class="action-dialog-context">
      <span v-if="scope" class="action-dialog-scope">{{ scope }}</span>
      <code v-if="identifier" class="action-dialog-id">{{ identifier }}</code>
    </div>

    <div v-if="consequence" class="action-dialog-notice" :class="tone">
      <ShieldAlert v-if="tone === 'danger'" :size="16" />
      <AlertTriangle v-else-if="tone === 'warning'" :size="16" />
      <Info v-else :size="16" />
      <span>{{ consequence }}</span>
    </div>

    <div class="action-dialog-body">
      <slot />
    </div>

    <p v-if="error" role="alert" class="action-dialog-error">{{ error }}</p>

    <template #footer>
      <slot name="footer" />
    </template>
  </ElDialog>
</template>

<style scoped>
.action-dialog-context {
  display: flex;
  flex-direction: column;
  gap: 5px;
  padding: 10px 12px;
  margin-bottom: 14px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
}

.action-dialog-scope {
  font-size: 13px;
  color: var(--text-secondary);
}

.action-dialog-id {
  font-size: 12.5px;
  color: var(--text-muted);
  word-break: break-all;
}

.action-dialog-notice {
  display: flex;
  align-items: flex-start;
  gap: 9px;
  padding: 10px 12px;
  margin-bottom: 14px;
  border-radius: var(--radius-control);
  font-size: 13px;
  line-height: 1.55;
  border: 1px solid transparent;
}
.action-dialog-notice svg { margin-top: 2px; }
.action-dialog-notice.info {
  background: var(--status-info-bg);
  border-color: var(--status-info-border);
  color: #cde2ff;
}
.action-dialog-notice.warning {
  background: var(--status-warn-bg);
  border-color: var(--status-warn-border);
  color: #fde6ad;
}
.action-dialog-notice.danger {
  background: var(--status-danger-bg);
  border-color: var(--status-danger-border);
  color: #fecaca;
}

.action-dialog-body {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.action-dialog-error {
  margin-top: 14px;
}
</style>

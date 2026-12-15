<script setup lang="ts">
import BatchMonitor from './BatchMonitor.vue'
import TaskMonitor from './TaskMonitor.vue'
import EvidenceTable from './shared/EvidenceTable.vue'
import { states, type Detail } from '../api/runs'

defineProps<{ run: Detail }>()
</script>

<template>
  <TaskMonitor v-if="run.spider_kind === 'TaskSpider'" :run="run" />
  <BatchMonitor v-if="run.spider_kind === 'BatchSpider'" :run="run" />

  <EvidenceTable
    v-if="run.acceptance_status !== 'NOT_APPLICABLE' || run.batch_monitor?.origin !== 'not_due'"
    :run="run"
  />

  <h3>Worker 回执</h3>
  <div v-if="run.run_result" class="run-note">
    <p>
      {{ ['TaskSpider', 'BatchSpider'].includes(run.spider_kind ?? '') ? '请求执行' : '执行' }}：
      <strong>{{ run.run_result.execution_status ? states[run.run_result.execution_status] : '未知' }}</strong>
      · 请求成功 <span class="mono">{{ run.run_result.succeeded ?? '未知' }}</span>
      · 死信 <span class="mono">{{ run.run_result.dead ?? '未知' }}</span>
      · 不确定写入 <span class="mono">{{ run.run_result.uncertain ?? '未知' }}</span>
    </p>
    <p>
      待投事件 <span class="mono">{{ run.run_result.pending_events ?? '未知' }}</span>
      · 失败事件 <span class="mono">{{ run.run_result.failed_events ?? '未知' }}</span>
    </p>
    <p v-if="run.run_result.missing_evidence?.length" class="stale">
      缺失：{{ run.run_result.missing_evidence.join('、') }}
    </p>
  </div>
  <p v-else-if="run.exit_status === 'NOT_STARTED'" class="muted">未启动，无 Worker 回执。</p>
  <p v-else-if="run.evidence_status === 'PENDING'" class="muted">正在等待本次执行的回执。</p>
  <p v-else class="muted">未取得同代 RunResult，不能从退出码推断交付结果。</p>
</template>

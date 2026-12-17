<script setup lang="ts">
import { computed } from 'vue'
import BatchMonitor from './BatchMonitor.vue'
import TaskMonitor from './TaskMonitor.vue'
import EvidenceTable from './shared/EvidenceTable.vue'
import { exits, states, verdicts, type Detail } from '../api/runs'

const props = defineProps<{ run: Detail }>()
const isProcessExit = computed(
  () =>
    props.run.settlement_adapter === 'script.process_exit' ||
    props.run.runner_type === 'python_script',
)
</script>

<template>
  <template v-if="isProcessExit">
    <h3>进程完成契约</h3>
    <div class="run-note">
      <p>
        结算适配器：<code>{{ run.settlement_adapter ?? 'script.process_exit' }}</code>
        · 运行环境：<code>{{ run.runtime_stack ?? 'python' }}</code>
      </p>
      <p>
        退出核验：<strong>{{ exits[run.exit_status] }}</strong>
        <template v-if="run.exit_code !== null"> · 退出码 <span class="mono">{{ run.exit_code }}</span></template>
        · 业务验收：<strong>{{ verdicts[run.acceptance_status] }}</strong>
      </p>
      <p class="muted">
        该普通 Python 脚本入口仅核验可信退出证明与退出码，未配置独立业务数据验收；若需核验输出数据完整性，请接入产物验收契约或 Strider 事务管道。
      </p>
    </div>
  </template>

  <template v-else>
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
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { ElButton } from 'element-plus'
import BatchMonitor from './BatchMonitor.vue'
import TaskMonitor from './TaskMonitor.vue'
import EvidenceTable from './shared/EvidenceTable.vue'
import { message } from '../api'
import {
  downloadArtifact,
  exits,
  previewArtifact,
  states,
  verdicts,
  type ArtifactPreview,
  type Detail,
} from '../api/runs'

const props = defineProps<{ run: Detail; canDownload?: boolean }>()
const isArtifactCheck = computed(() => props.run.settlement_adapter === 'script.artifact_check')
const isProcessExit = computed(
  () =>
    !isArtifactCheck.value &&
    (props.run.settlement_adapter === 'script.process_exit' ||
      props.run.runner_type === 'python_script'),
)
const selfReports = computed(() => props.run.business_summary?.script_artifact_reports ?? [])

const artifactStatusLabels: Record<string, string> = {
  passed: '通过',
  failed: '失败',
  gap: '待核对',
}

const previewData = ref<ArtifactPreview | null>(null)
const previewBusyId = ref<string | null>(null)
const downloadBusyId = ref<string | null>(null)
const artifactNotice = ref('')

async function openPreview(artifactId: string) {
  artifactNotice.value = ''
  previewBusyId.value = artifactId
  try {
    previewData.value = await previewArtifact(props.run.crawl_run_id, artifactId, 20)
  } catch (e) {
    previewData.value = null
    artifactNotice.value = message(e)
  } finally {
    previewBusyId.value = null
  }
}

async function triggerDownload(artifactId: string) {
  artifactNotice.value = ''
  downloadBusyId.value = artifactId
  try {
    const { blob, filename } = await downloadArtifact(props.run.crawl_run_id, artifactId)
    const url = URL.createObjectURL(blob)
    const a = document.createElement('a')
    a.href = url
    a.download = filename
    document.body.appendChild(a)
    a.click()
    a.remove()
    URL.revokeObjectURL(url)
  } catch (e) {
    artifactNotice.value = message(e)
  } finally {
    downloadBusyId.value = null
  }
}

function formatBytes(n: number | null): string {
  if (n === null || n === undefined) return '—'
  if (n < 1024) return `${n} B`
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`
  return `${(n / (1024 * 1024)).toFixed(2)} MiB`
}
</script>

<template>
  <template v-if="isArtifactCheck">
    <h3>独立产物验收契约（平台只读核验）</h3>
    <div class="run-note" style="margin-bottom: 14px">
      <p>
        结算适配器：<code>script.artifact_check</code>
        · 运行环境：<code>{{ run.runtime_stack ?? 'python' }}</code>
        <template v-if="run.session_binding">
          · 受控会话：<code>{{ run.session_binding.ref }}</code>（{{ run.session_binding.allow_concurrent ? '允许并发' : '互斥独占' }}）
        </template>
      </p>
      <p>
        退出核验：<strong>{{ exits[run.exit_status] }}</strong>
        <template v-if="run.exit_code !== null"> · 退出码 <span class="mono">{{ run.exit_code }}</span></template>
        · 业务验收：<strong>{{ verdicts[run.acceptance_status] }}</strong>
      </p>
    </div>

    <table v-if="run.artifact_verdicts?.length" class="sinks" aria-label="独立产物验收明细">
      <thead>
        <tr>
          <th>产物 ID / 冻结路径</th>
          <th>格式</th>
          <th>实测条数 / 门槛</th>
          <th>文件大小</th>
          <th>SHA-256 摘要</th>
          <th>平台独立结论</th>
          <th>受控操作</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="item in run.artifact_verdicts" :key="item.id">
          <td>
            <strong>{{ item.id }}</strong>
            <div class="muted mono" style="font-size: 12px">{{ item.resolved_relative_path }}</div>
          </td>
          <td class="mono">{{ item.format }}</td>
          <td class="mono">
            {{ item.record_count ?? '—' }} / ≥ {{ item.min_records }}
            <span v-if="item.missing_fields_count > 0" class="stale" style="display: block; font-size: 11.5px">
              缺必需字段行：{{ item.missing_fields_count }}
            </span>
          </td>
          <td class="mono">{{ formatBytes(item.size_bytes) }}</td>
          <td class="mono" :title="item.sha256 ?? ''">
            {{ item.sha256 ? item.sha256.slice(0, 20) + '…' : '—' }}
          </td>
          <td>
            <span
              class="status"
              :data-state="item.status === 'passed' ? 'PASSED' : item.status === 'failed' ? 'FAILED' : 'UNKNOWN'"
            >
              {{ artifactStatusLabels[item.status] ?? item.status }}
            </span>
            <div v-if="item.error_code" class="stale mono" style="font-size: 11.5px">
              {{ item.error_code }}
            </div>
          </td>
          <td>
            <div style="display: flex; gap: 6px; flex-wrap: wrap">
              <ElButton
                v-if="run.exit_status === 'VERIFIED' && ['jsonl', 'csv', 'json'].includes(item.format)"
                size="small"
                :loading="previewBusyId === item.id"
                @click="openPreview(item.id)"
              >
                脱敏预览
              </ElButton>
              <ElButton
                v-if="canDownload && run.exit_status === 'VERIFIED' && item.status === 'passed'"
                size="small"
                type="primary"
                plain
                :loading="downloadBusyId === item.id"
                @click="triggerDownload(item.id)"
              >
                下载
              </ElButton>
            </div>
          </td>
        </tr>
      </tbody>
    </table>
    <p v-else-if="run.artifact_contract?.artifacts.length" class="muted">
      <template
        v-if="
          run.acceptance_status === 'FAILED' ||
          run.control_status === 'stopped' ||
          run.control_status === 'failed'
        "
      >
        进程非正常退出或已停止，未执行产物验收（未产出独立核验明细）。
      </template>
      <template v-else>
        已冻结 {{ run.artifact_contract.artifacts.length }} 项待核验产物；等待退出确认与独立只读核验完成后展示明细。
      </template>
    </p>
    <p v-if="artifactNotice" class="stale" style="margin-top: 8px">{{ artifactNotice }}</p>
    <div v-if="previewData" class="run-note" style="margin-top: 12px">
      <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px">
        <strong>
          脱敏预览 · {{ previewData.id }}（{{ previewData.format }} · {{ formatBytes(previewData.size_bytes) }}）
        </strong>
        <ElButton size="small" text @click="previewData = null">关闭</ElButton>
      </div>
      <p v-if="!previewData.preview_supported" class="muted">
        当前产物不支持在线预览（{{ previewData.reason ?? 'binary' }}）。
      </p>
      <template v-else>
        <p class="muted" style="font-size: 12px; margin-bottom: 6px">
          展示前 {{ previewData.rows.length }} 条脱敏样例{{ previewData.truncated ? '（已截断）' : '' }}；敏感字段与凭据特征已自动脱敏。
        </p>
        <pre class="mono" style="max-height: 280px; overflow: auto; font-size: 12px; margin: 0">{{ JSON.stringify(previewData.rows, null, 2) }}</pre>
      </template>
    </div>

    <template v-if="selfReports.length">
      <h3>脚本自报产物参考（非平台验收依据）</h3>
      <div class="run-note">
        <p class="muted" style="margin-bottom: 6px">
          以下计数由脚本通过 Telemetry SDK 自行上报，仅作过程参考，绝不替代上方平台独立只读核验结果。
        </p>
        <p v-for="rep in selfReports" :key="rep.id" class="mono">
          <code>{{ rep.id }}</code> · 脚本自报条数：<strong>{{ rep.reported_records }}</strong>
        </p>
      </div>
    </template>
  </template>

  <template v-else-if="isProcessExit">
    <h3>进程完成契约</h3>
    <div class="run-note">
      <p>
        结算适配器：<code>{{ run.settlement_adapter ?? 'script.process_exit' }}</code>
        · 运行环境：<code>{{ run.runtime_stack ?? 'python' }}</code>
        <template v-if="run.session_binding">
          · 受控会话：<code>{{ run.session_binding.ref }}</code>（{{ run.session_binding.allow_concurrent ? '允许并发' : '互斥独占' }}）
        </template>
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

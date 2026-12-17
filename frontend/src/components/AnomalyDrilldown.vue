<script setup lang="ts">
import { ref, watch } from 'vue'
import { ElButton } from 'element-plus'
import { ExternalLink, GitBranch, Play, RefreshCw, ShieldAlert, X } from 'lucide-vue-next'
import { message } from '../api'
import {
  completenessLabels,
  errorCodeLabels,
  formatDuration,
  formatEtaText,
  formatRatio,
  getRunQuality,
  stageAnomalyLabels,
  stageLabels,
  type RunQualityDetail,
} from '../api/monitoring'
import { utc, verdicts } from '../api/runs'

const props = defineProps<{
  runId: string
  inline?: boolean
}>()
const emit = defineEmits<{
  close: []
  'open-run': [runId: string]
  'open-jobs': []
}>()

const detail = ref<RunQualityDetail>()
const loading = ref(false)
const error = ref('')
let seq = 0

async function load() {
  const cur = ++seq
  loading.value = true
  error.value = ''
  try {
    const res = await getRunQuality(props.runId)
    if (cur !== seq) return
    detail.value = res
  } catch (e) {
    if (cur !== seq) return
    error.value = message(e)
    detail.value = undefined
  } finally {
    if (cur === seq) loading.value = false
  }
}

watch(
  () => props.runId,
  () => {
    detail.value = undefined
    load()
  },
  { immediate: true },
)
</script>

<template>
  <section class="drilldown-root" :class="{ panel: !inline }" aria-label="运行质量异常下钻">
    <header class="drilldown-head">
      <div>
        <h3>
          <ShieldAlert :size="17" />
          {{ inline ? '本次运行业务质量与异常样本' : '异常运行 6 步诊断下钻' }}
        </h3>
        <code class="muted">{{ runId }}</code>
      </div>
      <div class="drilldown-actions">
        <ElButton size="small" :loading="loading" @click="load"><RefreshCw :size="13" />刷新</ElButton>
        <ElButton v-if="!inline" size="small" type="primary" plain @click="emit('open-run', runId)">
          <ExternalLink :size="13" />查看运行详情与日志
        </ElButton>
        <ElButton v-if="!inline && detail?.can_rerun" size="small" type="primary" @click="emit('open-jobs')">
          <Play :size="13" />前往作业补采
        </ElButton>
        <ElButton v-if="!inline" size="small" @click="emit('close')"><X :size="14" /></ElButton>
      </div>
    </header>

    <p v-if="error" role="alert">{{ error }}</p>
    <p v-else-if="loading && !detail" role="status" class="muted">正在读取运行质量与变更对比…</p>

    <template v-else-if="detail">
      <div class="dd-version-grid">
        <div class="dd-box">
          <div class="dd-box-title"><GitBranch :size="14" />当时冻结的代码与配置版本</div>
          <dl class="dd-kv">
            <dt>发布版 / Git</dt>
            <dd class="mono">
              {{ detail.version.release_id ?? '—' }} · {{ detail.version.git_sha?.slice(0, 7) ?? '—' }}
            </dd>
            <dt>配置 / 绑定修订</dt>
            <dd class="mono">{{ detail.version.config_revision ?? '—' }} / {{ detail.version.binding_revision ?? '—' }}</dd>
            <dt>验收与耗时</dt>
            <dd>
              {{ verdicts[detail.acceptance_status as keyof typeof verdicts] ?? detail.acceptance_status }}
              · {{ formatDuration(detail.summary?.duration_seconds) }}
              <span v-if="detail.summary" class="muted"> · {{ formatEtaText(detail.summary) }}</span>
            </dd>
            <dt>运行参数</dt>
            <dd class="mono">
              {{
                Object.keys(detail.version.parameters).length
                  ? Object.entries(detail.version.parameters).map(([k, v]) => `${k}=${v}`).join(' · ')
                  : '默认参数'
              }}
            </dd>
          </dl>
        </div>

        <div class="dd-box">
          <div class="dd-box-title">与前一次健康运行的变更对比</div>
          <template v-if="detail.previous_healthy">
            <p class="muted" style="margin: 0 0 8px; font-size: 12.5px">
              对照基线：<code>{{ detail.previous_healthy.crawl_run_id.slice(0, 12) }}</code>
              （{{ utc(detail.previous_healthy.started_at) }} UTC · {{ detail.previous_healthy.release_id }}）
            </p>
            <div class="dd-diff-chips">
              <span class="badge" :class="{ warn: detail.diff.release_changed }">
                代码版本：{{ detail.diff.release_changed ? '已变更' : '未变' }}
              </span>
              <span class="badge" :class="{ warn: detail.diff.config_changed }">
                配置修订：{{ detail.diff.config_changed ? '已变更' : '未变' }}
              </span>
              <span class="badge" :class="{ warn: detail.diff.params_changed }">
                参数：{{
                  detail.diff.params_changed
                    ? `变更 (${detail.diff.changed_param_keys.join(', ')})`
                    : '未变'
                }}
              </span>
            </div>
          </template>
          <p v-else class="muted" style="margin: 0; font-size: 13px">
            该作业尚无更早的“验收通过且字段无异常”基线运行可供对比。
          </p>
        </div>
      </div>

      <div v-if="detail.spider_kind === 'PythonScript' && detail.summary" class="dd-section">
        <h4>
          脚本运行遥测摘要
          <span class="badge" style="margin-left: 6px">
            {{ completenessLabels[detail.summary.telemetry_completeness] ?? detail.summary.telemetry_completeness }}
          </span>
        </h4>
        <p v-if="detail.summary.telemetry_completeness === 'not_instrumented'" class="empty">
          该普通 Python 脚本未接入轻量业务遥测 SDK，平台仅记录控制状态、物理退出证明与日志（不生成虚假零值）。
        </p>
        <div v-else class="dd-box">
          <dl class="dd-kv">
            <dt>当前阶段</dt>
            <dd class="mono">{{ detail.summary.current_stage ?? '—' }}</dd>
            <dt>处理 / 写入 / 错误</dt>
            <dd class="mono">
              {{ detail.summary.script_processed ?? '—' }} / {{ detail.summary.script_written ?? '—' }} /
              {{ detail.summary.script_errors ?? '—' }}
            </dd>
            <dt>有效处理速率</dt>
            <dd class="mono">
              {{ detail.summary.effective_rate_per_min !== null ? `${detail.summary.effective_rate_per_min} 条/分` : '—' }}
            </dd>
            <dt v-if="detail.summary.script_artifact_reports?.length">脚本自报产物参考</dt>
            <dd v-if="detail.summary.script_artifact_reports?.length" class="mono">
              {{
                detail.summary.script_artifact_reports
                  .map(r => `${r.id}: ${r.reported_records}`)
                  .join(' · ')
              }}（自报参考，非验收依据）
            </dd>
          </dl>
          <div
            v-if="detail.script_stage_anomalies?.length"
            class="warning"
            style="margin-top: 10px"
            role="status"
          >
            <strong>阶段级异常诊断：</strong>
            <ul style="margin: 6px 0 0; padding-left: 18px">
              <li v-for="anom in detail.script_stage_anomalies" :key="`${anom.code}:${anom.stage ?? ''}`">
                <span class="badge" :class="anom.severity === 'critical' ? 'danger' : 'warn'">
                  {{ anom.severity === 'critical' ? '需人工处理' : '告警' }}
                </span>
                {{ stageAnomalyLabels[anom.code] ?? anom.code }}
                <template v-if="anom.stage"> · 阶段 <code>{{ anom.stage }}</code></template>
                <template v-if="anom.count !== undefined"> · 次数 <span class="mono">{{ anom.count }}</span></template>
                <template v-else-if="anom.processed !== undefined">
                  · 已处理 <span class="mono">{{ anom.processed }}</span> / 已写入 <span class="mono">{{ anom.written ?? 0 }}</span>
                </template>
              </li>
            </ul>
          </div>
        </div>
      </div>

      <div v-if="detail.parsers.length" class="dd-section">
        <h4>解析器吞吐与耗时（按平均耗时降序）</h4>
        <table class="dd-table" aria-label="解析器耗时拆解">
          <thead>
            <tr><th>解析器</th><th>成功</th><th>错误</th><th>产出条目</th><th>平均耗时</th></tr>
          </thead>
          <tbody>
            <tr v-for="p in detail.parsers" :key="p.name">
              <td><code>{{ p.name }}</code></td>
              <td class="mono">{{ p.succeeded ?? '—' }}</td>
              <td class="mono" :class="{ stale: (p.errors ?? 0) > 0 }">{{ p.errors ?? '—' }}</td>
              <td class="mono">{{ p.items ?? '—' }}</td>
              <td class="mono">{{ p.avg_latency_ms !== undefined ? `${p.avg_latency_ms} ms` : '—' }}</td>
            </tr>
          </tbody>
        </table>
      </div>

      <div class="dd-section">
        <h4>
          字段质量明细
          <span class="muted" style="font-weight: 400; font-size: 12px">
            （严格按类型判定：数值 0 / 0.0 与布尔 False 计为合法有效值）
          </span>
        </h4>
        <table v-if="detail.fields.length" class="dd-table" aria-label="单次运行字段质量">
          <thead>
            <tr>
              <th>目标 / 字段</th>
              <th>阶段 / 抽样</th>
              <th>有效率</th>
              <th>覆盖量</th>
              <th>缺失 / null / 空 / 类型错 / 规则错</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="f in detail.fields" :key="`${f.target_name}:${f.field_name}:${f.stage}`">
              <td>
                <code>{{ f.target_name }}.{{ f.field_name }}</code>
                <span class="badge" style="margin-left: 6px">{{ f.field_type }}</span>
              </td>
              <td>{{ stageLabels[f.stage] ?? f.stage }} · {{ Math.round(f.sample_rate * 100) }}%</td>
              <td class="mono" :class="{ stale: f.is_anomalous }">
                <strong>{{ formatRatio(f.valid_ratio) }}</strong>
                <span v-if="f.min_valid_ratio !== null" class="muted">
                  (门槛 {{ formatRatio(f.min_valid_ratio) }})
                </span>
              </td>
              <td class="mono">{{ f.total_records }}</td>
              <td class="mono">
                {{ f.missing_count }} / {{ f.null_count }} / {{ f.empty_count }} /
                {{ f.type_error_count }} / {{ f.rule_error_count }}
              </td>
            </tr>
          </tbody>
        </table>
        <p v-else class="empty">本次运行未上报 Telemetry v2 字段质量采样（存量爬虫仍可通过交付证据核对提交结果）。</p>
      </div>

      <div class="dd-section">
        <h4>脱敏结构化异常样本（最多保留 20 条，绝不含原始正文与凭据）</h4>
        <table v-if="detail.samples.length" class="dd-table" aria-label="脱敏异常样本">
          <thead>
            <tr>
              <th>时间 (UTC)</th>
              <th>目标 / 字段 / 解析器</th>
              <th>异常类型</th>
              <th>期望 → 实际类型</th>
              <th>记录指纹与安全提示</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(s, idx) in detail.samples" :key="`${s.record_fingerprint}-${idx}`">
              <td class="mono">{{ utc(s.occurred_at) }}</td>
              <td>
                <code>{{ s.target_name }}.{{ s.field_name }}</code>
                <span v-if="s.parser_name" class="muted"> · {{ s.parser_name }}</span>
              </td>
              <td><span class="badge warn">{{ errorCodeLabels[s.error_code] ?? s.error_code }}</span></td>
              <td class="mono">{{ s.expected_type ?? '—' }} → {{ s.actual_type ?? '—' }}</td>
              <td class="mono">
                <code>#{{ s.record_fingerprint }}</code>
                <span v-if="s.safe_hint" class="muted"> · {{ s.safe_hint }}</span>
              </td>
            </tr>
          </tbody>
        </table>
        <p v-else class="empty">本次运行无字段异常样本记录。</p>
      </div>
    </template>
  </section>
</template>

<style scoped>
.drilldown-root { display: grid; gap: 14px; }
.drilldown-head {
  display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 10px;
}
.drilldown-head h3 {
  display: inline-flex; align-items: center; gap: 6px; margin: 0 8px 0 0; font-size: 15px;
}
.drilldown-actions { display: flex; flex-wrap: wrap; gap: 8px; }
.dd-version-grid {
  display: grid; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); gap: 12px;
}
.dd-box {
  padding: 12px 14px; border-radius: var(--radius-control);
  background: var(--surface-inset); border: 1px solid var(--border-subtle);
}
.dd-box-title {
  display: flex; align-items: center; gap: 6px; font-weight: 600; font-size: 13px;
  color: var(--text-primary); margin-bottom: 8px;
}
.dd-kv {
  display: grid; grid-template-columns: 100px minmax(0, 1fr); gap: 6px 10px; margin: 0; font-size: 12.5px;
}
.dd-kv dt { color: var(--text-muted); }
.dd-kv dd { margin: 0; color: var(--text-primary); overflow-wrap: anywhere; }
.dd-diff-chips { display: flex; flex-wrap: wrap; gap: 8px; }
.dd-section h4 { margin: 0 0 8px; font-size: 13.5px; color: var(--text-primary); }
.dd-table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
.dd-table th, .dd-table td {
  padding: 8px 10px; text-align: left; border-bottom: 1px solid var(--border-subtle);
}
.dd-table th { color: var(--text-muted); font-weight: 560; background: var(--surface-table-head); }
</style>

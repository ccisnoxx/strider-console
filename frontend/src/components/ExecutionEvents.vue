<script setup lang="ts">
import { roles, type Detail as Project } from '../api'
import { control, exits, states, utc, verdicts, type Detail, type Status } from '../api/runs'

defineProps<{ run: Detail; role: Project['role'] }>()
const sources: Record<string, string> = {
  assessment: '验收评估', control: '控制观测', receipt: 'Worker 回执', exit: '退出证明',
  release: '释放占用', conflict: '证据冲突', console: '平台操作', manual: '转人工',
}
function describe(event: Detail['events'][number]) {
  return [
    event.action, event.reason, event.status && (states[event.status as Status] ?? event.status),
    event.activation_stage, event.backend, event.exit_code != null && '退出码 ' + event.exit_code,
    event.acceptance_status && verdicts[event.acceptance_status],
    ...Object.entries(event.delivery_revisions ?? {}).map(([key, rev]) => key + ' 修订 ' + rev),
    ...event.released?.map(c => c.kind + ' #' + c.generation) ?? [],
  ].filter(Boolean).join(' · ')
}
</script>

<template>
  <h3>停止依据</h3>
  <div class="run-note">
    <p v-if="run.actions.stop.disabled_reason === 'forbidden'">服务端未授予该运行的停止权限。项目角色：{{ roles[role] }} · 环境 {{ run.environment }}</p>
    <p v-else-if="run.actions.stop.disabled_reason === 'stop_requested'">已记录停止意图，等待控制端处理与退出核实。</p>
    <p v-else-if="run.actions.stop.disabled_reason === 'already_finished'">
      {{ run.exit_status === 'NOT_STARTED' ? '已确认不会启动此实例。' : '已观测到控制终态，不重复发送停止指令。' }}
    </p>
    <p v-else>可请求停止当前运行。停止意图不等于退出证明。</p>
    <p>目标 {{ run.desired_state }} · 控制 {{ control(run) }} · {{ exits[run.exit_status] }} · 退出码 {{ run.exit_code ?? '—' }}</p>
    <p>最后观测（UTC）{{ utc(run.observed_at) }}<template v-if="run.observation_failed_at"> · 核对失败 {{ utc(run.observation_failed_at) }}</template></p>
  </div>
  <template v-if="run.attempts.length > 1">
    <h3>执行沿革</h3>
    <dl class="run-fields">
      <template v-for="attempt in run.attempts" :key="attempt.execution_id">
        <dt>第 {{ attempt.attempt }} 次</dt>
        <dd>
          <code>{{ attempt.execution_id }}</code> · {{ exits[attempt.exit_status] }}
          <template v-if="attempt.exit_code !== null"> · 退出码 {{ attempt.exit_code }}</template>
          <br>控制 ID <code>{{ attempt.control_run_id }}</code>
          <template v-if="attempt.resume_from !== null">
            <br>接续前已提交 {{ attempt.prior_keys.length }} 件
            <template v-if="run.recovery_mode === 'checkpoint'"> · 从游标 {{ attempt.resume_from }} 续投</template>
          </template>
        </dd>
      </template>
    </dl>
  </template>
  <h3>冻结版本与实例</h3>
  <dl class="run-fields">
    <dt>运行</dt><dd><code>{{ run.crawl_run_id }}</code></dd>
    <dt>触发</dt><dd><code>{{ run.trigger_id }}</code></dd>
    <template v-if="run.schedule">
      <dt>计划</dt><dd>{{ run.schedule.cron }} · {{ run.schedule.timezone }} · 修订 {{ run.schedule.revision }} · {{ utc(run.trigger.scheduled_at) }} UTC</dd>
    </template>
    <dt>作业</dt><dd><code>{{ run.job_id }}</code> · 修订 {{ run.job_revision }}</dd>
    <dt>参数</dt><dd><code>{{ JSON.stringify(run.parameters) }}</code></dd>
    <dt>发布</dt><dd>{{ run.release.id }} · Strider {{ run.release.framework_version }}</dd>
    <dt>Git</dt><dd><code>{{ run.release.git_sha }}</code></dd>
    <dt>镜像</dt><dd><code>{{ run.release.image_digest }}</code></dd>
    <dt>部署</dt><dd>{{ run.deployment_id }} · 配置修订 {{ run.config_revision }} · 绑定修订 {{ run.binding_revision }}</dd>
    <dt>执行</dt><dd><code>{{ run.execution_id }}</code> · Owner {{ run.owner_epoch ?? '—' }}</dd>
    <dt>实例</dt><dd>{{ run.instance.role }} · 槽位 {{ run.instance.slot }} · 第 {{ run.instance.attempt }} 次 · {{ run.spider_kind ?? run.entry }}</dd>
    <dt>控制 ID</dt><dd><code>{{ run.control_run_id }}</code></dd>
    <dt>Runtime ID</dt><dd><code>{{ run.runtime_run_id }}</code></dd>
    <dt>派发 / 激活</dt><dd>{{ run.dispatch_phase }} / {{ run.activation_stage ?? '—' }}</dd>
  </dl>
  <h3>事件时间线 · UTC</h3>
  <table v-if="run.events.length" class="events" aria-label="事件时间线">
    <thead><tr><th>发生 / 观测</th><th>来源</th><th>记录</th></tr></thead>
    <tbody>
      <tr v-for="(event, i) in run.events" :key="i">
        <td>{{ utc(event.occurred_at) }}<span class="sub">{{ utc(event.observed_at) }}</span></td>
        <td>{{ sources[event.source] ?? event.source }}<span class="sub">Owner {{ event.owner_epoch ?? '—' }}</span></td>
        <td>{{ describe(event) }}</td>
      </tr>
    </tbody>
  </table>
  <p v-else class="muted">尚无已归档事件</p>
</template>

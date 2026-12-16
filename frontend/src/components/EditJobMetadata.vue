<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import { message, roles } from '../api'
import { updateMetadata, type Job, type JobMetadataInput, type Scope } from '../api/jobs'
import { listMembers, type MemberItem } from '../api/members'
import ActionDialog from './shared/ActionDialog.vue'

const props = defineProps<{ scope: Scope; job: Job }>()
const emit = defineEmits<{ close: [saved?: boolean] }>()

const displayName = ref(props.job.display_name ?? '')
const ownerAccountId = ref(props.job.owner_account_id ?? '')
const tagsText = ref((props.job.tags ?? []).join(', '))
const sourceSummary = ref(props.job.source_summary ?? '')
const sinkSummary = ref(props.job.sink_summary ?? '')
const description = ref(props.job.description ?? '')
const runbookNote = ref(props.job.runbook_note ?? '')

const members = ref<MemberItem[]>([])
const membersLoaded = ref(false)
const busy = ref(false)
const error = ref('')

function parseTags(raw: string): string[] {
  const seen = new Set<string>()
  const out: string[] = []
  for (const part of raw.split(/[,，\s]+/)) {
    const t = part.trim()
    if (t && !seen.has(t)) {
      seen.add(t)
      out.push(t)
    }
  }
  return out
}

onMounted(async () => {
  try {
    members.value = (await listMembers(props.scope)).members
    membersLoaded.value = true
  } catch {
    members.value = []
  }
})

async function submit() {
  if (busy.value) return
  busy.value = true
  error.value = ''
  try {
    const tags = parseTags(tagsText.value)
    if (tags.length > 10) {
      error.value = '最多设置 10 个标签。'
      return
    }
    const nextDisplayName = displayName.value.trim() || null
    const nextOwnerId = ownerAccountId.value || null
    const nextSource = sourceSummary.value.trim() || null
    const nextSink = sinkSummary.value.trim() || null
    const nextDesc = description.value.trim() || null
    const nextRunbook = runbookNote.value.trim() || null

    const changes: JobMetadataInput = {}
    if (nextDisplayName !== (props.job.display_name ?? null)) changes.display_name = nextDisplayName
    if (nextOwnerId !== (props.job.owner_account_id ?? null)) changes.owner_account_id = nextOwnerId
    if (JSON.stringify(tags) !== JSON.stringify(props.job.tags ?? [])) changes.tags = tags
    if (nextSource !== (props.job.source_summary ?? null)) changes.source_summary = nextSource
    if (nextSink !== (props.job.sink_summary ?? null)) changes.sink_summary = nextSink
    if (nextDesc !== (props.job.description ?? null)) changes.description = nextDesc
    if (nextRunbook !== (props.job.runbook_note ?? null)) changes.runbook_note = nextRunbook

    if (!Object.keys(changes).length) {
      emit('close', false)
      return
    }
    await updateMetadata(props.job, changes)
    emit('close', true)
  } catch (e) {
    error.value = message(e)
  } finally {
    busy.value = false
  }
}
</script>

<template>
  <ActionDialog
    title="编辑作业业务信息"
    :scope="`${scope.projectId} / ${scope.environment} · ${job.entry}`"
    :identifier="`${job.job_id} · 元数据修订 #${job.metadata_revision}`"
    consequence="仅更新作业业务元数据，不改变执行修订号、参数、交付门槛，也不影响已受理或在途运行。"
    width="580px"
    :busy="busy"
    :error="error"
    @close="emit('close')"
  >
    <form id="edit-job-meta-form" @submit.prevent="submit" @input="error = ''">
      <label style="margin-top: 0">
        业务名称（留空则显示入口名 {{ job.entry }}）
        <ElInput v-model="displayName" maxlength="128" placeholder="例如：图书类目日更采集" :disabled="busy" />
      </label>

      <label>
        负责人
        <select v-model="ownerAccountId" :disabled="busy">
          <option value="">未指定</option>
          <option v-for="m in members" :key="m.account_id" :value="m.account_id">
            {{ m.username }}（{{ roles[m.role] }}）
          </option>
          <option
            v-if="ownerAccountId && !members.some(m => m.account_id === ownerAccountId)"
            :value="ownerAccountId"
          >
            {{ job.owner?.username ?? ownerAccountId }}{{
              job.owner?.active_in_scope === false || membersLoaded ? '（当前已无环境权限）' : ''
            }}
          </option>
        </select>
      </label>

      <label>
        分类标签（逗号或空格分隔，最多 10 个）
        <ElInput v-model="tagsText" placeholder="例如：核心榜单, 浏览器采集, 每日" :disabled="busy" />
      </label>

      <div class="meta-pair">
        <label>
          数据来源说明
          <ElInput v-model="sourceSummary" maxlength="256" placeholder="如：开放目录接口" :disabled="busy" />
        </label>
        <label>
          输出目标说明
          <ElInput v-model="sinkSummary" maxlength="256" placeholder="如：商品基础库表" :disabled="busy" />
        </label>
      </div>

      <label>
        业务用途描述
        <ElInput
          v-model="description"
          type="textarea"
          :rows="2"
          maxlength="512"
          placeholder="简要说明该爬虫的采集范围与预期更新频率"
          :disabled="busy"
        />
      </label>

      <label>
        运维与异常处置说明
        <ElInput
          v-model="runbookNote"
          type="textarea"
          :rows="3"
          maxlength="2000"
          placeholder="记录常见告警排查步骤、补采注意事项或上游依赖联系人"
          :disabled="busy"
        />
      </label>
    </form>

    <template #footer>
      <ElButton :disabled="busy" @click="emit('close')">取消</ElButton>
      <ElButton type="primary" :loading="busy" form="edit-job-meta-form" native-type="submit">
        保存信息
      </ElButton>
    </template>
  </ActionDialog>
</template>

<style scoped>
.meta-pair {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 12px;
}
@media (max-width: 600px) {
  .meta-pair { grid-template-columns: 1fr; }
}
</style>

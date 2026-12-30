import { ref } from 'vue'

export type PendingStart = {
  key: string
  timeout_seconds?: number
  parameters?: Record<string, number | boolean | string>
}

// 仅在当前标签页的内存中持有会话。服务端对每个请求重新授权。
export const session = ref<{
  name: string
  accountId?: string
  token: string
  starts: Map<string, PendingStart>
  dryRuns: Map<string, PendingStart>
}>()
export const expired = ref(false)

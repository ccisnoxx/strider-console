import { ref } from 'vue'

// 仅在当前标签页的内存中持有会话。服务端对每个请求重新授权。
export const session = ref<{ name: string; token: string; starts: Map<string, string> }>()
export const expired = ref(false)

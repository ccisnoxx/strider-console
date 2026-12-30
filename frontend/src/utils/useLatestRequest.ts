import { onScopeDispose, ref } from 'vue'

// 每个独立的查询或操作持有自己的实例。失效只撤销更新页面的资格，已提交的写入仍由服务端处理。
export function useLatestRequest() {
  const loading = ref(false)
  let revision = 0
  let disposed = false
  let timer: number | undefined

  function clearTimer() {
    window.clearTimeout(timer)
    timer = undefined
  }

  function invalidate() {
    revision++
    clearTimer()
    loading.value = false
  }

  function schedule(refresh: () => void, delay: number) {
    clearTimer()
    if (!disposed) timer = window.setTimeout(refresh, delay)
  }

  async function run<T>(
    request: () => Promise<T>,
    success: (value: T) => void | Promise<void>,
    failure: (error: unknown) => void | Promise<void>,
  ) {
    if (disposed) return
    clearTimer()
    const current = ++revision
    loading.value = true
    try {
      let value: T
      try {
        value = await request()
      } catch (error) {
        if (current === revision) await failure(error)
        return
      }
      if (current === revision) await success(value)
    } finally {
      if (current === revision) loading.value = false
    }
  }

  onScopeDispose(() => {
    disposed = true
    invalidate()
  })
  return { loading, run, schedule, clearTimer, invalidate }
}

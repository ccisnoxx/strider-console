import { ref } from 'vue'
import { readRunOperation, type RunOperation } from '../api/runs'
import { useLatestRequest } from './useLatestRequest'

// 提交结果不明时复用原键，拿到工单 ID 后只查询该工单。等待下一轮查询时仍禁止重复提交。
export function useRunOperation() {
  const request = useLatestRequest()
  const busy = ref(false)
  let pending: { runId: string; body: string; key: string; id?: string } | undefined

  function reset() {
    request.invalidate()
    pending = undefined
    busy.value = false
  }

  function submit(
    runId: string,
    body: object,
    create: (key: string) => Promise<RunOperation>,
    complete: (op: RunOperation) => void,
    fail: (error: unknown) => void,
  ) {
    if (busy.value) return
    const serialized = JSON.stringify(body)
    if (!pending || pending.runId !== runId || pending.body !== serialized) {
      pending = { runId, body: serialized, key: crypto.randomUUID() }
    }
    const intent = pending
    busy.value = true

    function check() {
      return request.run(
        () => intent.id ? readRunOperation(runId, intent.id) : create(intent.key),
        op => {
          if (op.state === 'PENDING') {
            intent.id = op.id
            request.schedule(check, 800)
            return
          }
          reset()
          complete(op)
        },
        error => {
          busy.value = false
          fail(error)
        },
      )
    }
    return check()
  }

  return { busy, reset, submit }
}

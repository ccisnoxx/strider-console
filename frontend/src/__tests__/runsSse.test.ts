import { afterEach, describe, expect, it, vi } from 'vitest'
import { subscribeLogs, type Detail } from '../api/runs'
import { session } from '../stores/session'

const run = { crawl_run_id: 'run_sse' } as Detail

afterEach(() => {
  vi.restoreAllMocks()
  session.value = undefined
})

describe('run log SSE subscription', () => {
  it('parses event frames and resumes with the last cursor', async () => {
    session.value = { name: 'operator', token: 'token-sse', starts: new Map(), dryRuns: new Map() }
    const fetchMock = vi.spyOn(globalThis, 'fetch').mockResolvedValue(
      new Response(
        ': heartbeat\n' +
          'id: run_sse:1:2\n' +
          'event: log\n' +
          'data: {"type":"line","seq":2,"message":"ready"}\n\n',
        { status: 200, headers: { 'Content-Type': 'text/event-stream' } },
      ),
    )
    const frames: unknown[] = []
    await subscribeLogs(
      run,
      'run_sse:1:1',
      { execution_id: 'exec_sse', owner_epoch: 1 },
      (frame) => {
        frames.push(frame)
      },
      new AbortController().signal,
    )

    expect(frames).toEqual([
      {
        id: 'run_sse:1:2',
        event: 'log',
        data: { type: 'line', seq: 2, message: 'ready' },
      },
    ])
    expect(fetchMock).toHaveBeenCalledWith(
      '/api/v1/runs/run_sse/logs?execution_id=exec_sse&owner_epoch=1&cursor=run_sse%3A1%3A1',
      expect.objectContaining({
        headers: expect.objectContaining({
          Accept: 'text/event-stream',
          Authorization: 'Bearer token-sse',
          'Last-Event-ID': 'run_sse:1:1',
        }),
      }),
    )
  })

  it('treats a closed stream without pending events as a normal completion', async () => {
    vi.spyOn(globalThis, 'fetch').mockResolvedValue(new Response(null, { status: 204 }))
    await expect(
      subscribeLogs(run, undefined, { execution_id: 'exec_sse', owner_epoch: 1 }, () => undefined, new AbortController().signal),
    ).resolves.toBeUndefined()
  })
})

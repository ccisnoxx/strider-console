import { flushPromises, mount } from '@vue/test-utils'
import { expect, it, vi } from 'vitest'
import { readRunCommits, type Detail } from '../api/runs'
import EvidenceTable from '../components/shared/EvidenceTable.vue'
import { makeRun } from './runFixture'

vi.mock('../api/runs', async importOriginal => ({
  ...await importOriginal<typeof import('../api/runs')>(),
  readRunCommits: vi.fn(),
}))

function summary(sink: string, table: string, complete: boolean): NonNullable<Detail['delivery_summaries']>[number] {
  return {
    sink_id: sink, target_table: table, evidence_source: 'mysql', revision: 1,
    committed_count: complete ? 2 : null, inserted_count: complete ? 2 : null,
    updated_count: null, affected_rows: null, breakdown_ambiguous: null,
    commit_ids: [], commit_ids_truncated: complete,
    min_inserted: { minimum: 2, verdict: complete ? 'PASSED' : 'UNKNOWN' },
    coverage: { covered: complete ? 2 : null, receipts: 2, complete, gaps: complete ? [] : ['unexpected_sink'] },
  }
}

it('按目标展示门槛和缺证，切换后不采信上一目标迟到的提交页', async () => {
  const run = makeRun({ delivery_summaries: [
    summary('default:main', 'orders', true), summary('audit:aux', 'audit_log', false),
  ] })
  type Page = Awaited<ReturnType<typeof readRunCommits>>
  let reply!: (value: Page) => void
  vi.mocked(readRunCommits).mockReturnValueOnce(new Promise<Page>(resolve => { reply = resolve }))
  const view = mount(EvidenceTable, { props: { run } })
  const rows = view.findAll('.sinks tbody tr')
  expect(rows).toHaveLength(2)
  expect(rows[0].text()).toContain('orders')
  expect(rows[0].text()).toContain('2/2')
  expect(rows[1].text()).toContain('audit_log')
  expect(rows[1].text()).toContain('未知')
  expect(rows[1].text()).toContain('有缺口')
  expect(view.findAll('.checks [data-state]').map(el => el.attributes('data-state'))).toEqual(['PASSED', 'UNKNOWN'])
  await rows[0].get('button').trigger('click')
  await view.get('.evidence-drawer button').trigger('click')
  expect(readRunCommits).toHaveBeenCalledWith(run.crawl_run_id, expect.objectContaining({ sinkId: 'default:main' }))
  await rows[1].get('button').trigger('click')
  reply({
    items: [{ sink_id: 'default:main', commit_id: 'orders-late', committed_count: 1, inserted_count: 1, status: 'ok' }],
    next_cursor: null, has_more: false, total_count: 1,
  })
  await flushPromises()
  const drawer = view.get('.evidence-drawer').text()
  expect(drawer).toContain('audit:aux')
  expect(drawer).toContain('发现冻结范围外的写入目标')
  expect(drawer).not.toContain('orders-late')
  view.unmount()
})

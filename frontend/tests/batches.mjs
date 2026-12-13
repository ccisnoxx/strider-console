import assert from 'node:assert/strict'
import { writeFileSync } from 'node:fs'
import { join } from 'node:path'
import {
  api, batch, browser, button, credentials, dc, evidence, page,
  probe, result, shot, signIn,
} from './browser.mjs'

const click = name => button(page, name).click()
const monitor = page.getByRole('region', { name: '批次监控' })
result.case = process.env.SC302_CASE
result.runs = []
let last
function summary(d) {
  return {
    crawl_run_id: d.crawl_run_id, runtime_run_id: d.runtime_run_id, execution_id: d.execution_id,
    control_run_id: d.control_run_id, owner_epoch: d.owner_epoch, job_id: d.job_id,
    status: d.control_status, exit: d.exit_status, acceptance: d.acceptance_status, settled: d.settled,
    batch_monitor: d.batch_monitor, requests: d.run_result?.succeeded,
    held: d.held, risks: d.risks, delivery: d.delivery_status,
  }
}
async function detail(id, ready) {
  const response = await page.waitForResponse(async r => {
    if (!r.url().endsWith('/runs/' + id) || !r.ok()) return false
    const d = await r.json()
    last = summary(d)
    return ready(d)
  }, { timeout: 43000 })
  const d = await response.json()
  assert.equal(d.crawl_run_id, id)
  assert.equal(d.spider_kind, 'BatchSpider')
  assert.ok(!d.task_monitor)
  assert.doesNotMatch(JSON.stringify(d), /"(bindings|control_ref|namespace|registry|manifest|password|access_token)":/)
  return d
}
async function launch(job, active = false) {
  await click('作业')
  const trigger = page.waitForResponse(r => r.url().endsWith('/jobs/' + job.job_id + '/runs'))
  await click('手动启动')
  const t = await (await trigger).json()
  assert.equal(t.decision, 'ACCEPTED')
  const id = t.crawl_run_id
  const view = detail(id, d => active
    ? d.batch_monitor?.batch_id && d.inventory?.queue.processing > 0
    : d.exit_status === 'VERIFIED' && (d.batch_monitor?.confirmed || d.batch_monitor?.missing))
  await click(id)
  return view
}
async function check(d, name, label, origin, id, epoch, closedBy, counts, verdict) {
  const m = d.batch_monitor
  assert.equal(d.acceptance_status, verdict)
  assert.equal(m.coordinator, 'catalog_batches')
  assert.deepEqual([m.origin, m.batch_id, m.batch_epoch, m.closed_by], [origin, id, epoch, closedBy])
  assert.equal(m.confirmed, true)
  assert.deepEqual(m.settlement, counts)
  assert.equal(d.settled, verdict !== 'FAILED')
  if (d.settled) assert.deepEqual(d.held, [])
  else assert.ok(d.held.some(c => c.kind === 'coordinator'))
  await monitor.getByText(label, { exact: true }).waitFor()
  if (id) {
    await monitor.getByText('批次 #' + id + ' · 第 ' + epoch + ' 代').waitFor()
    await monitor.getByText(origin === 'new' ? '本次新开' : '接管原批').waitFor()
    await monitor.getByText(closedBy === 'peer' ? /其他执行者关批/ : /本次执行关批/).waitFor()
    await monitor.getByText('已结算 ' + counts.done + ' / ' + counts.total, {exact:false}).waitFor()
  }
  result.runs.push(summary(d))
  await shot(name)
}
async function verify() {
  const token = (await api('auth/login', { body: { username: 'operator', password: credentials.operator } })).access_token
  const release = batch + '-local'
  await api('projects/catalog/releases', { token, body: { environment: 'test', artifact_id: release }, expected: 201 })
  await api('deployments', { token, body: { environment: 'test', release_id: release, target_id: 'local' }, expected: 201 })
  result.activations.push(await api('deployments/local/activate', { token, body: { expected_revision: 0 } }))
  const job = await api('jobs', { token, expected: 201, body: {
    project_id: 'catalog', environment: 'test', expected_default_revision: 1,
    entry: 'catalog_batch', parameters: { threads: 1 },
  } })
  await signIn(page, 'operator')
  if (result.case === 'lost') {
    const lost = await launch(job)
    assert.equal(lost.exit_code, 0)
    assert.equal(lost.run_result, null)
    assert.equal(lost.business.committed_count, 10)
    assert.equal(lost.batch_monitor.missing, 'runner_missing')
    assert.equal(lost.batch_monitor.settlement, null)
    assert.equal(lost.acceptance_status, 'UNKNOWN')
    assert.ok(!lost.settled && lost.held.some(c => c.kind === 'coordinator'))
    await monitor.getByText(/缺少同代执行回执/).waitFor()
    result.runs.push(summary(lost))
    await shot('missing-runner')
    return
  }
  if (result.case === 'empty') {
    probe('empty')
    const empty = await launch(job)
    assert.equal(empty.run_result.succeeded, 0)
    assert.ok(empty.risks.includes('products.missing'))
    await check(empty, 'empty', '空批已关', 'new', '41', 1, 'local',
      { total:0, done:0, succeeded:0, failed:0 }, 'FAILED')
    return
  }
  assert.equal(result.case, 'cycles')
  probe('hold')
  const live = await launch(job, true)
  const id = live.crawl_run_id
  assert.equal(live.batch_monitor.origin, 'new')
  assert.equal(live.batch_monitor.settlement, null)
  await monitor.getByText('等待关批核验').waitFor()
  result.active = summary(live)
  await shot('opening')
  dc(['stop','-t','1','dispatcher'])
  probe('hide', { runtime_run_id: live.runtime_run_id })
  dc(['start','dispatcher'])
  result.gaps = []
  for (const [reason, message, next] of [
    ['no_opening', /缺少本次开批决定/, 'mismatch'],
    ['no_matching_close', /未取得同批同代/, 'restore'],
  ]) {
    const gap = await detail(id, d => d.exit_status === 'VERIFIED' && d.batch_monitor?.missing === reason)
    assert.equal(gap.acceptance_status, 'UNKNOWN')
    assert.equal(gap.batch_monitor.settlement, null)
    assert.equal(gap.run_result.succeeded, 10)
    assert.equal(gap.delivery_status, 'complete')
    assert.ok(!gap.settled && gap.held.some(c => c.kind === 'coordinator'))
    result.gaps.push(summary(gap))
    await monitor.getByText(message).waitFor()
    await shot(reason)
    probe(next)
  }
  const full = { total:2, done:2, succeeded:2, failed:0 }
  const first = await detail(id, d => d.settled)
  await check(first, 'first', '正常关批', 'new', '41', 1, 'local', full, 'PASSED')
  const notDue = await launch(job)
  assert.equal(notDue.run_result.succeeded, 0)
  assert.equal(notDue.delivery_status, 'complete')
  assert.deepEqual(notDue.delivery_summaries, [])
  await check(notDue, 'not-due', '未到期', 'not_due', null, null, null, null, 'NOT_APPLICABLE')
  probe('open')
  const livePeer = await launch(job, true)
  assert.equal(livePeer.batch_monitor.origin, 'takeover')
  await monitor.getByText('接管原批').waitFor()
  dc(['stop','-t','1','dispatcher'])
  probe('peer', { runtime_run_id: livePeer.runtime_run_id })
  dc(['start','dispatcher'])
  const peer = await detail(livePeer.crawl_run_id, d => d.settled)
  await check(peer, 'peer', '正常关批', 'takeover', '42', 2, 'peer', full, 'PASSED')
  const partial = await launch(job)
  assert.equal(partial.run_result.succeeded, 10)
  assert.ok(partial.risks.includes('source_failed'))
  await check(partial, 'partial', '部分失败', 'takeover', '43', 3, 'local',
    { total:3, done:3, succeeded:2, failed:1 }, 'FAILED')
  await click('返回运行列表')
  const previous = detail(peer.crawl_run_id, d => d.settled)
  await page.locator('button[title="' + peer.crawl_run_id + '"]').click()
  const history = await previous
  assert.deepEqual(history.batch_monitor, peer.batch_monitor)
  assert.deepEqual(history.run_result, peer.run_result)
  result.after_next_close = summary(history)
  await page.setViewportSize({width:390,height:844})
  await monitor.getByText(/其他执行者关批/).waitFor()
  await shot('history-mobile')
}
try {
  await verify()
  assert.deepEqual(result.errors, [])
  writeFileSync(join(evidence, 'browser.json'),JSON.stringify(result,null,2))
} catch(error) {
  console.error('批次监控检查失败', result.screenshots.map(s=>s.name),result.errors,last)
  if (await page.locator('.workspace').count()) await shot('diagnostic')
  throw error
} finally { await browser.close() }

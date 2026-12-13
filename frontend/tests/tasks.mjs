import assert from 'node:assert/strict'
import { writeFileSync } from 'node:fs'
import { join } from 'node:path'
import {
  api, batch, browser, button, credentials, dc, evidence, page,
  probe, result, shot, signIn,
} from './browser.mjs'

const click = name => button(page, name).click()
const monitor = page.getByRole('region', { name: '任务监控' })
const row = id => page.locator('button[title="' + id + '"]')
const details = async (id, ready) => {
  const response = await page.waitForResponse(async r =>
    r.url().endsWith('/runs/' + id) && r.ok() && ready(await r.json()), { timeout: 50000 })
  const view = await response.json()
  assert.equal(view.spider_kind, 'TaskSpider')
  assert.equal(view.crawl_run_id, id)
  assert.doesNotMatch(JSON.stringify(view), /"(bindings|control_ref|namespace|registry|manifest|password|access_token)":/)
  return view
}
const summary = d => ({
  crawl_run_id: d.crawl_run_id, runtime_run_id: d.runtime_run_id, execution_id: d.execution_id,
  control_run_id: d.control_run_id, owner_epoch: d.owner_epoch, job_id: d.job_id,
  status: d.control_status, exit: d.exit_status, acceptance: d.acceptance_status, settled: d.settled,
  held: d.held, task_monitor: d.task_monitor, requests: d.run_result?.succeeded, inventory: d.inventory, risks: d.risks,
})
async function verify() {
  const token = (await api('auth/login', { body: { username: 'operator', password: credentials.operator } })).access_token
  const release = batch + '-local'
  await api('projects/catalog/releases', { token, body: { environment: 'test', artifact_id: release }, expected: 201 })
  await api('deployments', { token, body: { environment: 'test', release_id: release, target_id: 'local' }, expected: 201 })
  result.activations.push(await api('deployments/local/activate', { token, body: { expected_revision: 0 } }))
  const job = await api('jobs', { token, expected: 201, body: {
    project_id: 'catalog', environment: 'test', expected_default_revision: 1,
    entry: 'catalog_task', parameters: { threads: 1 }, min_inserted: { 'default:catalog.products': 10 },
  } })
  await signIn(page, 'operator')
  await click('作业')
  async function launch() {
    const trigger = page.waitForResponse(r => r.url().endsWith('/jobs/' + job.job_id + '/runs'))
    await click('手动启动')
    const t = await (await trigger).json()
    assert.equal(t.decision, 'ACCEPTED')
    return t.crawl_run_id
  }
  const id = await launch()
  const running = details(id, d => d.task_monitor?.stock?.doing > 0 && d.inventory?.queue.processing > 0)
  await click(id)
  const live = await running
  assert.equal(live.task_monitor.stock.total, 3)
  await monitor.getByText('本轮请求').waitFor()
  result.active = summary(live)
  await shot('running')
  dc(['stop','-t','1','dispatcher'])
  probe('hide', { runtime_run_id: live.runtime_run_id })
  dc(['start','dispatcher'])
  result.gaps = []
  for (const [reason, label, next] of [
    ['missing_schema', '缺少任务结算表或必要字段', 'empty'],
    ['no_run_receipts', '未找到本轮结算凭据', 'partial'],
    ['receipt_mismatch', '历史不完整或与执行回执不一致', 'restore'],
  ]) {
    const view = await details(id, d => d.exit_status === 'VERIFIED' && d.task_monitor?.missing === reason)
    assert.equal(view.acceptance_status, 'UNKNOWN')
    assert.equal(view.task_monitor.settlement, null)
    if (reason === 'no_run_receipts') {
      assert.deepEqual(view.task_monitor.stock, { total: 0, todo: 0, doing: 0, done: 0, succeeded: 0, failed: 0 })
    } else {
      assert.equal(view.task_monitor.stock.total, 3)
    }
    assert.equal(view.run_result.succeeded, 10)
    assert.ok(view.held.some(item=>item.kind==='task_source'))
    assert.ok(!view.settled)
    assert.ok(view.risks.includes('task.'+reason))
    result.gaps.push(summary(view))
    await monitor.getByText(label).waitFor()
    assert.match(await monitor.innerText(), /本轮已结算 · 含失败\s+未知/)
    if (next === 'partial') {
      assert.match(await monitor.innerText(), /任务源库存 · 全部运行\s+0\s*条任务/)
      await shot('unknown')
    }
    if (next === 'restore') {
      assert.deepEqual(view.task_monitor.retained, {done: 1, succeeded: 1, failed: 0})
      await monitor.getByText('留存 1 条（失败 0），非总数').waitFor()
      await shot('incomplete')
    }
    probe(next)
  }
  const a = await details(id, d => d.settled)
  assert.equal(a.acceptance_status, 'PASSED')
  assert.equal(a.held.length, 0)
  assert.equal(a.task_monitor.stock.failed, 1)
  assert.equal(a.task_monitor.confirmed, true)
  assert.deepEqual(a.task_monitor.settlement, { done: 2, succeeded: 2, failed: 0 })
  await monitor.getByText('与同代执行回执一致').waitFor()
  await shot('first')
  probe('reuse')
  await click('作业')
  const second = await launch()
  const failed = details(second, d => d.exit_status === 'VERIFIED' && d.task_monitor?.confirmed)
  await click(second)
  const b = await failed
  assert.equal(b.acceptance_status,'FAILED')
  assert.ok(b.risks.includes('source_failed'))
  assert.equal(b.run_result.succeeded, 10)
  assert.deepEqual(b.task_monitor.settlement,{ done: 3, succeeded: 2, failed: 1 })
  await monitor.getByText('与同代执行回执一致').waitFor()
  await shot('reused')
  assert.ok(b.held.some(c => c.kind === 'task_source'))
  probe('replace', { runtime_run_id: b.runtime_run_id })
  const previous = await details(second, d => d.task_monitor?.stock?.succeeded === 3)
  assert.deepEqual(previous.task_monitor.settlement, b.task_monitor.settlement)
  assert.equal(previous.acceptance_status, 'FAILED')
  assert.equal(previous.task_monitor.stock.failed, 0)
  assert.ok(previous.held.some(c => c.kind === 'task_source'))
  await monitor.getByText('成功 3 · 失败 0').waitFor()
  await monitor.getByText('成功 2 · 失败 1').waitFor()
  await monitor.getByText(/退出后快照 · .* UTC/).waitFor()
  assert.match(await monitor.innerText(), /本轮请求\s+10\s*成功/)
  await shot('failure-after-reuse')
  result.after_reuse = summary(previous)
  await click('返回运行列表')
  const after = details(id, d=>d.settled)
  await row(id).click()
  const original = await after
  assert.deepEqual(original.task_monitor,a.task_monitor)
  assert.deepEqual(original.run_result,a.run_result)
  assert.equal(original.acceptance_status,'PASSED')
  result.runs = [a,b].map(summary)
  result.original_after_reuse = summary(original)
  await page.setViewportSize({width:390,height:844})
  await monitor.getByText('与同代执行回执一致').waitFor()
  await shot('history-mobile')
  assert.deepEqual(result.errors,[])
  writeFileSync(join(evidence, 'browser.json'),JSON.stringify(result,null,2))
}
try { await verify() } catch(error) {
  console.error('任务监控检查失败', result.screenshots.map(s=>s.name),result.errors)
  if (await page.locator('.workspace').count()) await shot('diagnostic')
  throw error
} finally { await browser.close() }

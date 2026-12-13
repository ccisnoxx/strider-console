import assert from 'node:assert/strict'
import { readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import {
  api, batch, browser, button, credentials, dc, desktop, dialog, evidence, page,
  probe, result, shot, signIn, signOut,
} from './browser.mjs'

const scenario = process.env.SC210_CASE
assert.ok(['main', 'partial', 'lost'].includes(scenario))
result.scenario = scenario
result.details = {}
const mobile = { width: 390, height: 844 }
const verdicts = page.locator('.verdicts')
const inspector = page.locator('.run-inspector')
const lines = page.locator('.log-lines')
const row = id => page.locator('button[title="' + id + '"]')
const click = name => button(page, name).click()
const account = async username => (await api('auth/login', {
  body: { username, password: credentials[username] },
})).access_token

async function prepare(token) {
  const release = batch + '-local'
  await api('projects/catalog/releases', {
    token, body: { environment: 'test', artifact_id: release }, expected: 201,
  })
  await api('deployments', {
    token, body: { environment: 'test', release_id: release, target_id: 'local' }, expected: 201,
  })
  result.activations.push(await api('deployments/local/activate', { token, body: { expected_revision: 0 } }))
  const job = await api('jobs', { token, expected: 201, body: {
    project_id: 'catalog', environment: 'test', expected_default_revision: 1,
    entry: scenario === 'lost' ? 'catalog_air' : 'catalog_list',
    parameters: { threads: 1 }, min_inserted: { 'default:catalog.products': 10 },
  } })
  await signIn(page, 'operator')
  await click('运行')
  await page.getByText('没有符合条件的运行').waitFor()
  await click('作业')
  await button(page, '手动启动').waitFor()
  return 'jobs/' + job.job_id + '/runs'
}

// 留下浏览器实际采用的详情响应，不用另一个请求代替页面轮询。
async function detail(id, name, ready) {
  const response = await page.waitForResponse(async r =>
    r.url().endsWith('/runs/' + id) && r.ok() && ready(await r.json()), { timeout: 50000 })
  const view = await response.json()
  assert.equal(view.crawl_run_id, id)
  assert.doesNotMatch(JSON.stringify(view), /"(bindings|control_ref|namespace|registry|manifest|password|access_token)":/)
  result.details[name] = view
  return view
}

async function logs(view, label) {
  const pending = page.waitForResponse(r => r.url().includes('/runs/' + view.crawl_run_id + '/logs?'))
  await click(label)
  const response = await pending
  const args = new URL(response.url()).searchParams
  assert.equal(args.get('execution_id'), view.execution_id)
  assert.equal(args.get('owner_epoch'), '1')
  const data = await response.json()
  await lines.getByText(/catalog.started/).waitFor()
  return data
}

async function passed(id, token) {
  await verdicts.getByText('待核对').waitFor()
  const mirror = page.locator('.sinks tr').filter({ hasText: 'catalog.mirror' })
  assert.match(await mirror.innerText(), /9\/10\s*有缺口/)
  await click('查看 default:catalog.mirror')
  assert.equal(await page.locator('.commit-ids code').count(), 9)
  await shot('gap')
  await click('异常处置')
  await inspector.locator('.risk').getByText('sink.default:catalog.mirror.coverage', { exact: true }).waitFor()
  await click('核对交付与收据')
  probe('restore')
  const view = await detail(id, 'passed', d => d.settled && d.acceptance_status === 'PASSED')
  await verdicts.getByText('已通过').waitFor()
  assert.match(await verdicts.innerText(), /退出已核实[\s\S]*完整交付[\s\S]*证据已确认/)
  assert.equal(await page.locator('.sinks tr').filter({ hasText: '10/10' }).count(), 2)
  const target = view.delivery_summaries.find(t => t.sink_id === 'default:catalog.mirror')
  assert.equal(await mirror.locator('td').nth(2).innerText(), target.breakdown_ambiguous ? '不可区分' : String(target.inserted_count))
  assert.ok(await button(page, '停止运行').isDisabled())
  await shot('passed')
  await click('已结束，查看依据')
  await inspector.getByRole('heading', { name: '停止依据' }).waitFor()
  const fields = await page.locator('.run-fields').innerText()
  for (const field of [id, view.execution_id, view.runtime_run_id, view.release.git_sha]) assert.ok(fields.includes(field))
  assert.match(await page.locator('.events').innerText(), /退出证明/)
  await shot('execution')
  const data = await logs(view, '实例日志')
  await page.getByText('日志已封口').waitFor()
  assert.equal(await lines.locator('[data-type=log]').filter({ hasText: 'catalog.product' }).count(), 10)
  assert.match(await lines.innerText(), /catalog.finished/)
  assert.ok(data.closed && data.events.at(-1).type === 'end')
  result.log = { execution: view.execution_id, events: data.events.map(e => e.type), closed: data.closed }
  await shot('logs')
  await api('runs/' + id + '/logs?execution_id=other&owner_epoch=1', { token, expected: 404 })
}

async function stop(path, token) {
  probe('hold')
  const trigger = await api(path, { token, body: {}, key: 'slow-' + batch, expected: 202 })
  assert.equal(trigger.decision, 'ACCEPTED')
  const id = trigger.crawl_run_id
  const first = await api('runs/' + id, { token })
  probe('barrier', { case: 'stop', runtime_run_id: first.runtime_run_id })
  await click('返回运行列表')
  await row(id).click()
  await click('停止运行')
  const modal = dialog(page)
  await modal.getByText(id, { exact: true }).waitFor()
  await button(modal, '取消').click()
  await modal.waitFor({ state: 'hidden' })
  await click('停止运行')
  await shot('stop-confirm')
  const submitted = page.waitForResponse(r => r.url().endsWith('/runs/' + id + '/stop'))
  await button(modal, '确认停止').click()
  const receipt = await submitted
  assert.equal(receipt.status(), 202)
  result.stop = await receipt.json()
  assert.equal(result.stop.desired_state, 'STOP')
  assert.equal(result.stop.crawl_run_id, id)
  const stopped = detail(id, 'stop', d => d.exit_status === 'VERIFIED' && d.control_status === 'stopped')
  // START 正常每十秒核对一次，STOP 会立即唤醒核对。由真实响应确认已看到这一代。
  await click('已请求停止，查看依据')
  await inspector.getByText(/已记录停止意图/).waitFor()
  await page.locator('.run-fields').getByText(/Owner 1/).waitFor()
  await logs(first, '实例日志')
  await click('暂停读取')
  const resumed = page.waitForResponse(r => r.url().includes('/runs/' + id + '/logs?') && r.url().includes('cursor='))
  await click('继续读取')
  const response = await resumed
  assert.ok(response.ok())
  result.resumed = new URL(response.url()).searchParams.get('cursor')
  probe('release-stop')
  await stopped
  await verdicts.getByText('已停止').waitFor()
  await verdicts.getByText('交付未完成').waitFor()
  await page.getByText('日志已封口').waitFor()
  assert.equal(await lines.locator('[data-type=log]').filter({ hasText: 'catalog.started' }).count(), 1)
  await shot('stopped')
  await click('交付证据')
  for (const [sink, count] of [['products', 5], ['mirror', 4]]) {
    const target = page.locator('.sinks tr').filter({ hasText: 'catalog.' + sink })
    assert.ok((await target.innerText()).includes(count + '/' + count))
    assert.match(await target.innerText(), /请求键不匹配/)
  }
  await shot('stop-delivery')
  return id
}

async function history(first, last) {
  await click('返回运行列表')
  await row(last).waitFor()
  await page.locator('.run-list tbody').getByText('已停止').waitFor()
  await shot('list')
  await page.getByLabel('每页').fill('1')
  await click('查询')
  await page.getByText('第 1 页 · 本页 1 条').waitFor()
  await row(last).waitFor()
  await click('下一页')
  await row(first).waitFor()
  await page.getByText('第 2 页 · 本页 1 条').waitFor()
  await row(first).click()
  await verdicts.getByText('已通过').waitFor()
  await click('返回运行列表')
  await page.getByText('第 2 页 · 本页 1 条').waitFor()
  await click('上一页')
  await row(last).waitFor()
  await page.getByLabel('业务验收').selectOption('PASSED')
  await page.getByLabel('控制状态').selectOption('succeeded')
  await page.getByLabel('起始时间').fill('2020-01-01T00:00:00')
  const filtered = page.waitForResponse(r => r.url().includes('/runs?') && r.url().includes('acceptance_status=PASSED'))
  await click('查询')
  await row(first).waitFor()
  const response = await filtered
  const criteria = Object.fromEntries(new URL(response.url()).searchParams)
  assert.equal(criteria.from, '2020-01-01T00:00:00.000Z')
  assert.equal(criteria.status, 'succeeded')
  const ids = (await response.json()).items.map(i => i.crawl_run_id)
  assert.deepEqual(ids, [first])
  result.history = { criteria, ids, pages: [last, first] }
  await page.setViewportSize(mobile)
  await click('重置')
  await row(last).waitFor()
  await shot('mobile-list')
  await row(first).click()
  await verdicts.getByText('已通过').waitFor()
  await shot('mobile-passed')
  await page.getByLabel('环境', { exact: true }).selectOption('uat')
  await page.getByText('没有符合条件的运行').waitFor()
  await page.setViewportSize(desktop)
  await signOut(page)
  await signIn(page, 'reader')
  await click('运行')
  const reading = page.waitForResponse(r => r.url().endsWith('/runs/' + first))
  await row(first).click()
  result.reader = (await (await reading).json()).actions.stop
  assert.deepEqual(result.reader, { enabled: false, disabled_reason: 'forbidden' })
  await click('无停止权限，查看依据')
  assert.ok(await button(page, '停止运行').isDisabled())
  await inspector.getByText(/服务端未授予该运行的停止权限/).waitFor()
  await shot('reader')
  const token = await account('reader')
  await api('runs/' + first + '/stop', { token, body: {}, expected: 403 })
  await api('runs?project_id=catalog&environment=prod', { token, expected: 404 })
}

async function verify() {
  const token = await account('operator')
  const path = await prepare(token)
  if (scenario !== 'partial') probe('hold')
  const pending = page.waitForResponse(r => r.url().endsWith('/' + path))
  await click('手动启动')
  const trigger = await (await pending).json()
  assert.equal(trigger.decision, 'ACCEPTED')
  const id = trigger.crawl_run_id
  const first = await api('runs/' + id, { token })
  const name = scenario === 'main' ? 'gap' : scenario
  if (scenario !== 'partial') probe('barrier', { case: name, runtime_run_id: first.runtime_run_id })
  if (scenario === 'lost') {
    dc(['exec', '-T', 'supervisor', 'python', '-c', readFileSync('tests/integration/sc207_interrupt.py', 'utf8')])
  }
  const terminal = detail(id, name, d => d.exit_status === 'VERIFIED' && d.business !== null)
  await click(id)
  const view = await terminal
  if (scenario === 'main') {
    await passed(id, token)
    const last = await stop(path, token)
    await history(id, last)
  } else if (scenario === 'partial') {
    await verdicts.getByText('部分交付').waitFor()
    await verdicts.getByText('未通过').waitFor()
    await inspector.getByText('缺少 P07', { exact: true }).waitFor()
    await shot('partial')
    await page.locator('.issue-entry').click()
    await inspector.locator('.risk').getByText('delivery.partial_failure', { exact: true }).waitFor()
    await shot('partial-issues')
  } else {
    await verdicts.getByText('缺少证据').waitFor()
    await verdicts.getByText('交付未知').waitFor()
    await inspector.getByText(/未取得同代 RunResult/).waitFor()
    await shot('lost')
    await click('异常处置')
    await inspector.getByText(/不能恢复内存队列/).waitFor()
    await inspector.locator('.risk').getByText('missing_run_result', { exact: true }).waitFor()
    assert.equal(await inspector.getByText(/目标表 · 代次/).count(), 2)
    await shot('lost-issues')
    await page.setViewportSize(mobile)
    const data = await logs(view, '查看实例日志')
    await lines.locator('[data-type=gap]').first().waitFor()
    result.gaps = data.events.filter(e => e.type === 'gap')
    assert.ok(result.gaps.some(e => e.reason === 'metrics_interrupted'))
    assert.ok(await page.locator('.log-header code').evaluate((el, id) => {
      const range = document.createRange()
      range.setStart(el.firstChild, 0)
      range.setEnd(el.firstChild, id.length)
      return el.textContent.startsWith(id) && range.getClientRects().length === 1
    }, view.execution_id))
    await shot('mobile-gap')
  }
  await signOut(page)
  assert.deepEqual(result.errors, [])
  writeFileSync(join(evidence, 'browser.json'), JSON.stringify(result, null, 2))
}
try {
  await verify()
} catch (error) {
  console.error('运行页检查失败', result.screenshots.map(s => s.name), result.errors)
  if (await page.locator('.workspace').count()) await shot('diagnostic')
  throw error
} finally {
  await browser.close()
}

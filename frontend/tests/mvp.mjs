// SC-211：所有页面、故障和对账共用一个从空库启动的 Compose 项目。
import assert from 'node:assert/strict'
import { readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import {
  api, batch, browser, button, credentials, dc, desktop, dialog, evidence, page,
  probe, result, shot, signIn, signOut,
} from './browser.mjs'
import { confirm, register } from './publication.mjs'

const marker = process.env.SC211_INVALID
const read = name => JSON.parse(readFileSync(join(evidence, name + '.json'), 'utf8'))
const click = name => button(page, name).click()
const modal = dialog(page)
const verdicts = page.locator('.verdicts')
const row = id => page.locator('button[title="' + id + '"]')
const mirror = page.locator('.sinks tr').filter({ hasText: 'catalog.mirror' })
const login = username => api('auth/login', { body: { username, password: credentials[username] } })
const passed = d => d.exit_status === 'VERIFIED' && d.settled && d.acceptance_status === 'PASSED'
const details = result.details = {}
result.logs = {}

async function submit(name, path, status = 200) {
  const pending = page.waitForResponse(r => r.url().endsWith('/api/v1/' + path))
  await click(name)
  const response = await pending
  assert.equal(response.status(), status, path + ' HTTP ' + response.status())
  return response.json()
}

// 保存页面真正消费的详情响应；单独的 API 复查不能代替页面轮询。
async function detail(id, name, ready) {
  const response = await page.waitForResponse(async r =>
    r.url().endsWith('/runs/' + id) && r.ok() && ready(await r.json()), { timeout: 50000 })
  const view = await response.json()
  assert.equal(view.crawl_run_id, id)
  assert.doesNotMatch(JSON.stringify(view), /"(bindings|control_ref|namespace|registry|manifest|password|access_token)":/)
  details[name] = view
  return view
}

async function publish(token) {
  await page.setExtraHTTPHeaders({ 'X-Caller': marker })
  await signIn(page, 'operator')
  assert.equal(await page.locator('.project-list button').count(), 1)
  await click('catalog')
  await register('local')
  await confirm(page, 200, { deployment_id: 'local', revision: 1, updated_jobs: 0 })
  await register('next')
  await button(modal, '关闭').click()
  const current = await api('projects/catalog?environment=test', { token })
  assert.equal(current.default_deployment_id, 'local')
  assert.equal(current.default_revision, 1)
  await shot('project')
}

async function create(entry) {
  await click('作业')
  await click('创建作业')
  await modal.getByLabel('爬虫入口').selectOption(entry)
  await modal.getByLabel('threads').fill('1')
  if (entry === 'catalog_list') {
    await modal.locator('summary').click()
    await modal.getByLabel('default:catalog.products').fill('10')
    await shot('create')
  }
  const job = await submit('创建', 'jobs', 201)
  await page.locator('.job-list .selected').getByText(entry).waitFor()
  return job.job_id
}

async function start(job) {
  const reply = await submit('手动启动', `jobs/${job}/runs`, 202)
  assert.equal(reply.decision, 'ACCEPTED')
  await button(page, reply.crawl_run_id).waitFor()
  return reply.crawl_run_id
}

async function logs(view, name, token) {
  const path = 'runs/' + view.crawl_run_id + '/logs?'
  const pending = page.waitForResponse(r => r.url().includes('/' + path))
  await click('实例日志')
  const data = await (await pending).json()
  assert.equal(data.execution_id, view.execution_id)
  assert.equal(data.owner_epoch, 1)
  assert.ok(data.closed && data.events.at(-1).type === 'end')
  await page.getByText('日志已封口').waitFor()
  const lines = page.locator('.log-lines')
  assert.equal(await lines.locator('[data-type=log]').filter({ hasText: 'catalog.product' }).count(), 10)
  assert.match(await lines.innerText(), /catalog.finished/)
  const events = data.events.map(({ type, cursor, sample, count, reason }) =>
    ({ type, cursor, sample, count, reason }))
  if (name === 'spider') {
    const metrics = await api(`runs/${view.crawl_run_id}/metrics?execution_id=${view.execution_id}&owner_epoch=1`, { token })
    assert.deepEqual(metrics.events, data.events.filter(e => e.type !== 'log'))
    const gap = metrics.events.findIndex(e => e.reason === 'metrics_missing' && e.count >= 4)
    assert.ok(gap > 0 && metrics.events.slice(0, gap).some(e => e.type === 'metric'))
    assert.ok(metrics.events.slice(gap + 1).some(e => e.type === 'metric'))
    await lines.getByText(/指标缺样/).first().scrollIntoViewIfNeeded()
  }
  result.logs[name] = { execution_id: data.execution_id, closed: data.closed, events }
  await shot(name + '-logs')
}

async function air(token) {
  const job = await create('catalog_air')
  let id
  dc(['pause', 'dispatcher'])
  try {
    probe('calendar', { job, password: credentials.operator })
    id = await start(job)
    probe('ambiguous', await api('runs/' + id, { token }))
  } finally {
    dc(['unpause', 'dispatcher'])
  }
  const pending = detail(id, 'air', passed)
  await click(id)
  const view = await pending
  await verdicts.getByText('已通过').waitFor()
  assert.match(await mirror.innerText(), /不可区分/)
  await click('查看 default:catalog.mirror')
  await page.getByText(/无法区分新增与更新/).waitFor()
  await page.locator('.commit-ids').getByText(read('ambiguous').commit_id).waitFor()
  probe('air', view)
  await shot('air')
  await click('已结束，查看依据')
  const fields = await page.locator('.run-fields').innerText()
  for (const value of [id, view.execution_id, view.runtime_run_id, view.release.git_sha]) {
    assert.ok(fields.includes(value))
  }
  await logs(view, 'air', token)
}

async function schedule() {
  const job = await create('catalog_list')
  const path = 'jobs/' + job + '/schedule'
  await click('配置计划')
  await modal.getByLabel('Cron').fill('* * * * *')
  await modal.getByLabel('时区').fill('Asia/Shanghai')
  await modal.getByLabel('补跑窗口').fill('5')
  dc(['pause', 'dispatcher'])
  try {
    let preview = await submit('预览五次', path + '/preview')
    const left = Date.parse(preview.times[0].utc) - Date.parse(preview.as_of)
    if (left < 9000) {
      await delay(left + 100)
      preview = await submit('预览五次', path + '/preview')
    }
    const times = preview.times
    assert.equal(times.length, 5)
    for (const t of times) {
      assert.equal(Date.parse(t.utc), Date.parse(t.local))
      assert.ok(t.local.endsWith('+08:00'))
    }
    await modal.locator('time').nth(9).waitFor()
    assert.deepEqual(await modal.locator('time').evaluateAll(nodes => nodes.map(n => n.dateTime)),
      times.flatMap(t => [t.local, t.utc]))
    result.preview = preview
    await shot('preview')
    const plan = await submit('保存计划', path)
    assert.equal(plan.next_at, times[0].utc)
    await button(page, '暂停计划').waitFor()
    probe('race', times.map(t => t.utc))
    const { id, skipped } = read('race')
    result.pause = await submit('暂停计划', path)
    assert.equal(result.pause.enabled, false)
    for (const d of skipped) {
      await page.locator('tr[title="' + d.trigger_id + '"]').getByText('上次运行尚未结束').waitFor()
    }
    // 一个受理行和四个跳过行都应指向同一条未结束的运行。
    assert.equal(await button(page, id).count(), 5)
    await shot('skipped')
    probe('paused', new Date(Date.parse(times[4].utc) + 60000).toISOString().replace('.000Z', 'Z'))
    probe('hold')
    return id
  } finally {
    dc(['unpause', 'dispatcher'])
  }
}

async function disconnect(id, token) {
  const { runtime_run_id: run } = await api('runs/' + id, { token })
  probe('barrier', { case: 'sample', runtime_run_id: run })
  dc(['exec', '-T', 'supervisor', 'python', '-c',
    readFileSync('tests/integration/sc211_worker.py', 'utf8')], { run, marker })
  // 保留上次观测，等 Worker 已由父进程回收后才停监管与控制库。
  dc(['pause', 'dispatcher'])
  try {
    probe('barrier', { case: 'gap', runtime_run_id: run })
    probe('finished')
    dc(['stop', '-t', '12', 'supervisor', 'next'])
    dc(['stop', '-t', '10', 'control'])
  } finally {
    dc(['unpause', 'dispatcher'])
  }
  await signOut(page)
  await signIn(page, 'operator')
  await click('运行')
  await row(id).waitFor()
  await row(details.air.crawl_run_id).waitFor()
  await shot('list')
  const historical = detail(details.air.crawl_run_id, 'history', passed)
  await row(details.air.crawl_run_id).click()
  assert.deepEqual(await historical, details.air)
  delete details.history
  await click('返回运行列表')
  const offline = detail(id, 'offline', d => d.freshness === 'stale' && d.observation_failed_at)
  await row(id).click()
  const stale = await offline
  assert.ok(stale.observed_at && stale.observation_failed_at > stale.observed_at)
  const timestamp = stale.observed_at.slice(0, 19).replace('T', ' ')
  await page.getByText('上次观测：' + timestamp + ' UTC', { exact: false }).waitFor()
  await shot('offline')
  dc(['start', '--wait', '--wait-timeout', '60', 'control'])
  dc(['start', '--wait', '--wait-timeout', '60', 'supervisor', 'next'])
}

async function recover(id, token) {
  const gap = await detail(id, 'gap', d => d.exit_status === 'VERIFIED' && d.acceptance_status === 'UNKNOWN')
  assert.ok(gap.observed_at > details.offline.observation_failed_at)
  await verdicts.getByText('待核对').waitFor()
  assert.match(await mirror.innerText(), /9\/10\s*有缺口/)
  await click('查看 default:catalog.mirror')
  const missing = read('moved').commit_id
  assert.equal(await page.locator('.commit-ids code').count(), 9)
  assert.ok(!(await page.locator('.commit-ids').innerText()).includes(missing))
  await shot('gap')
  await click('异常处置')
  await page.locator('.risk').getByText('sink.default:catalog.mirror.coverage', { exact: true }).waitFor()
  await click('核对交付与收据')
  const again = await detail(id, 'repeat', d => d.observed_at > gap.observed_at)
  assert.equal(again.acceptance_status, 'UNKNOWN')
  result.second_check = again.observed_at
  delete details.repeat
  probe('restore')
  const view = await detail(id, 'spider', passed)
  await verdicts.getByText('已通过').waitFor()
  assert.equal(await page.locator('.sinks tr').filter({ hasText: '10/10' }).count(), 2)
  assert.ok(view.delivery_summaries.find(s => s.sink_id.endsWith('.mirror')).commit_ids.includes(missing))
  probe('spider', view)
  await shot('spider')
  await page.setViewportSize({ width: 390, height: 844 })
  await shot('mobile-spider')
  await page.setViewportSize(desktop)
  await logs(view, 'spider', token)
  probe('notify')
}

async function activate(target, revision) {
  await click('版本')
  const row = page.getByRole('row').filter({ hasText: batch + '-' + target })
  await button(row, '设为默认').click()
  await confirm(page, 200, { deployment_id: target, revision, updated_jobs: 2 })
}

async function versions(token) {
  await activate('next', 2)
  await shot('next')
  await click('作业')
  await page.locator('.job-list').getByText('catalog_air').click()
  const id = await start(details.air.job_id)
  const pending = detail(id, 'next', passed)
  await click(id)
  probe('next', await pending)
  for (const view of [details.air, details.spider]) {
    assert.deepEqual(await api('runs/' + view.crawl_run_id, { token }), view)
  }
  await activate('local', 3)
}

async function permissions() {
  const view = details.spider
  const path = 'runs/' + view.crawl_run_id
  const logs = path + '/logs?execution_id=' + view.execution_id + '&owner_epoch=1'
  const release = { environment: 'test', artifact_id: batch + '-local' }
  await signOut(page)
  await signIn(page, 'reader')
  await click('运行')
  await row(view.crawl_run_id).click()
  await click('无停止权限，查看依据')
  assert.ok(await button(page, '停止运行').isDisabled())
  await shot('reader')
  await signOut(page)
  const outsider = (await login('outside')).access_token
  assert.deepEqual((await api('projects', { token: outsider })).projects,
    [{ project_id: 'private', environments: ['test'] }])
  const reader = await login('reader')
  const token = reader.access_token
  for (const endpoint of ['projects/catalog?environment=test', path, logs]) {
    await api(endpoint, { token: outsider, expected: 404 })
  }
  for (const [actor, expected] of [[outsider, 404], [token, 403]]) {
    await api(path + '/stop', { token: actor, body: {}, expected })
    await api('projects/catalog/releases', { token: actor, body: release, expected })
  }
  await api('jobs/' + view.job_id + '/runs', { token, body: {}, key: 'reader-' + batch, expected: 403 })
  const original = await api(logs + '&limit=2', { token })
  assert.equal(original.events.length, 2)
  const cursor = original.next_cursor
  assert.ok(cursor && !original.closed)
  await api('projects/catalog/environments/test/members/' + reader.account_id, {
    token: (await login('owner')).access_token, method: 'DELETE', expected: 204,
  })
  await api(logs + '&cursor=' + encodeURIComponent(cursor), { token, expected: 404 })
  const denied = await fetch(result.url + 'api/v1/' + logs, {
    headers: { Authorization: 'Bearer ' + token, Accept: 'text/event-stream', 'Last-Event-ID': cursor },
    signal: AbortSignal.timeout(8000),
  })
  assert.equal(denied.status, 404)
  const audit = denied.headers.get('X-Audit-ID')
  assert.ok(audit)
  result.denials.push({ path: logs, expected: 404, type: 'SSE', cursor, audit })
  await signIn(page, 'operator')
}

async function slowStop(token) {
  await click('作业')
  await page.locator('.job-list').getByText('catalog_list').click()
  probe('hold')
  const id = await start(details.spider.job_id)
  const first = await api('runs/' + id, { token })
  await click(id)
  probe('barrier', { case: 'stop', runtime_run_id: first.runtime_run_id })
  await click('停止运行')
  await modal.getByText(id, { exact: true }).waitFor()
  const stopped = detail(id, 'stop', d => d.exit_status === 'VERIFIED' && d.control_status === 'stopped')
  result.stop_receipt = await submit('确认停止', 'runs/' + id + '/stop', 202)
  assert.equal(result.stop_receipt.desired_state, 'STOP')
  probe('release-stop')
  await stopped
  await verdicts.getByText('交付未完成').waitFor()
  await shot('stop')
}

try {
  assert.ok(marker)
  await api('auth/login', { body: { username: 'reader', password: marker }, expected: 401 })
  const { access_token: token } = await login('operator')
  await publish(token)
  await air(token)
  const id = await schedule()
  await disconnect(id, token)
  await recover(id, token)
  await versions(token)
  await permissions()
  await slowStop(token)
  assert.deepEqual(result.errors, [])
  const output = JSON.stringify(result, null, 2)
  assert.ok(!output.includes(marker) && !Object.values(credentials).some(s => output.includes(s)))
  writeFileSync(join(evidence, 'browser.json'), output)
} catch (error) {
  console.error('MVP 检查失败', result.screenshots.map(s => s.name), result.errors)
  if (await page.locator('.workspace').count()) await shot('diagnostic')
  throw error
} finally {
  await browser.close()
}

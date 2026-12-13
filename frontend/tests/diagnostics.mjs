import assert from 'node:assert/strict'
import { writeFileSync } from 'node:fs'
import { join } from 'node:path'
import {
  api, batch, browser, button, credentials, dc, evidence, page,
  probe, result, shot, signIn,
} from './browser.mjs'

const click = name => button(page, name).click()
const panel = page.getByRole('region', { name: '诊断与补偿' })
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))
let token, path, last
const login = async username => (await api('auth/login', {
  body: { username, password: credentials[username] },
})).access_token
async function poll(fn, ready, count = 45) {
  for (let n = 0; n < count; n++) {
    last = await fn()
    if (ready(last)) return last
    await sleep(400)
  }
  throw Error('等待结果超时')
}
const read = async op => poll(() => api(path + '/' + op.id, { token }),
  data => !['PENDING', 'SENDING'].includes(data.state))
async function scan(kind) {
  const data = await read(await api(path, { token, body: { kind }, expected: 202 }))
  assert.equal(data.state, 'DONE')
  console.log(kind, data.report.items.map(i => [i.label, i.blocked]))
  return data
}
function apply(scan, ticket, action, expected = 202, actor = token) {
  return api(path + '/' + scan.id, { token: actor, body: { ticket, action }, expected })
}
async function checkRejected(job, reason) {
  const row = await read(job)
  assert.equal(row.state, 'REJECTED')
  assert.equal(row.reason, reason)
}
async function confirm(kind, key, label) {
  await button(panel, kind).click()
  const row = panel.locator('.finding').filter({has: page.getByText(key, {exact:true})})
  await button(row, label).first().click({ timeout:12000 })
  await shot('confirm-' + key)
  await click('确认' + label)
  await panel.getByText(/已交回原队列|已标记完成/).waitFor({ timeout:12000 })
}

async function verify() {
  const operator = await api('auth/login', { body:{ username:'operator', password:credentials.operator } })
  token = operator.access_token
  const admin = await login('owner')
  const changeRole = role => api('projects/catalog/environments/test/members/' + operator.account_id, {
    token:admin, body:{role}, method:'PUT', expected:204,
  })
  const viewer = await login('reader')
  const release = batch + '-local'
  await api('projects/catalog/releases', { token, body: { environment: 'test', artifact_id: release }, expected: 201 })
  await api('deployments', { token, body: { environment: 'test', release_id: release, target_id: 'local' }, expected: 201 })
  result.activations.push(await api('deployments/local/activate', { token, body: { expected_revision: 0 } }))
  const launch = async entry => {
    const job = await api('jobs', { token, expected: 201, body: {
      project_id: 'catalog', environment: 'test', expected_default_revision: 1, entry, parameters: { threads: 1 },
    } })
    const run = await api('jobs/' + job.job_id + '/runs', { token, expected:202, key:entry, body:{} })
    assert.equal(run.decision,'ACCEPTED')
    return run.crawl_run_id
  }
  const other = await launch('catalog_air')
  await poll(() => api('runs/' + other, { token }), d => d.settled, 90)
  await signIn(page, 'operator')
  probe('hold')
  result.run = await launch('catalog_list')
  path = 'runs/' + result.run + '/diagnostics'
  const view = () => api('runs/' + result.run, {token})
  const queued = await poll(view, d => d.control_status === 'queued')
  probe('commands', { runtime_run_id: queued.runtime_run_id })
  const commands = await scan('command')
  const [start, stop] = commands.report.items
  assert.equal(start.label,'START')
  assert.equal(start.blocked,null)
  assert.equal(stop.blocked,'command_obsolete')
  await api('runs/' + other + '/diagnostics/' + commands.id, { token, expected:404 })
  await apply(commands, start.ticket, 'command.replay', 403, viewer)
  await apply(commands, stop.ticket, 'command.replay', 409)
  const stale = await login('operator')
  dc(['pause','dispatcher'])
  let pending
  try {
    pending = await apply(commands, start.ticket, 'command.replay', 202, stale)
    await api('auth/logout', {token:stale, body:{}, expected:204})
  } finally { dc(['unpause','dispatcher']) }
  await checkRejected(pending,'unauthenticated')
  dc(['pause','dispatcher'])
  try {
    pending = await apply(commands, start.ticket, 'command.replay')
    await changeRole('viewer')
  } finally { dc(['unpause','dispatcher']) }
  await checkRejected(pending,'role_forbidden')
  await changeRole('operator')
  await click('运行')
  await page.locator('button[title="' + result.run + '"]').click()
  await click('异常处置')
  await confirm('命令死信','START','回放命令')
  await apply(commands, start.ticket, 'command.replay', 409)
  probe('requests')
  await poll(view, d => d.owner_epoch === 1 && d.control_status === 'running')
  const requests = await scan('request')
  const events = await scan('event')
  const expiring = requests.report.items.find(i => i.label === 'P08')
  const p07 = requests.report.items.find(i => i.label === 'P07')
  assert.equal(expiring.blocked, null)
  assert.equal(p07.blocked, null)
  await apply(requests, events.report.items[0].ticket, 'request.requeue', 404)
  await apply(events, events.report.items.find(i => i.label === 'P02').ticket, 'event.replay', 409)
  probe('advance')
  await checkRejected(await apply(requests, p07.ticket, 'request.requeue'), 'ownership_changed')
  probe('restore')
  await confirm('请求死信','P07','重新入队')
  probe('expire')
  await checkRejected(await apply(requests, expiring.ticket, 'request.requeue'), 'missing_or_changed')
  const afterExpiry = await scan('request')
  assert.equal(afterExpiry.report.items[0].blocked, 'body_expired')
  await apply(afterExpiry,afterExpiry.report.items[0].ticket,'request.requeue',409)
  await confirm('事件死信','P01','回放事件')
  const writes = await scan('uncertain')
  const [p09] = writes.report.items
  assert.equal(p09.blocked,'write_unverified')
  await apply(writes,p09.ticket,'request.requeue',400)
  await apply(writes,p09.ticket,'write.mark_completed',409)
  await button(panel,'写入待核对').click()
  await panel.getByText(/禁止重试和标记完成/).waitFor()
  await shot('pending')
  probe('deliver')
  const matched = await scan('uncertain')
  const [reviewed] = matched.report.items
  assert.deepEqual(reviewed.targets, {products:'matched',product_mirror:'matched'})
  await apply(matched, reviewed.ticket, 'request.requeue', 400)
  probe('hide_commit')
  try {
    await checkRejected(await apply(matched, reviewed.ticket, 'write.mark_completed'), 'write_unverified')
    const changed = await scan('uncertain')
    assert.deepEqual(changed.report.items[0].targets, {products:'matched', product_mirror:'conflict'})
  } finally { probe('restore_commit') }
  await page.setViewportSize({width:390,height:844})
  await confirm('写入待核对','P09','标记完成')
  await shot('marked-mobile')
  const late = await scan('event')
  const retained = late.report.items.find(i => i.label === 'P01')
  assert.ok(retained.native_id && !retained.blocked)
  probe('finish', {token, path:path + '/' + late.id, event_id:retained.native_id, ticket:retained.ticket})
  const final = await poll(view,d => d.exit_status === 'VERIFIED', 80)
  assert.notEqual(final.acceptance_status,'PASSED')
  assert.deepEqual(final.business.diff.missing,['P08'])
  result.terminal = { acceptance:final.acceptance_status, risks:final.risks, exit:final.exit_status }
  assert.deepEqual(result.errors, [])
  delete result.url
  writeFileSync(join(evidence,'browser.json'),JSON.stringify(result,null,2))
}
try {
  await verify()
} catch (error) {
  console.error('诊断演练失败', result.screenshots.map(s=>s.name), result.errors, last?.state, last?.reason, last?.control_status)
  if (await page.locator('.workspace').count()) await shot('diagnostic')
  dc(['logs','--tail','15','dispatcher','supervisor'])
  throw error
} finally { await browser.close() }

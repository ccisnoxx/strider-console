import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { api, batch, browser, button, credentials, dc, evidence, page, probe, result, shot, signIn } from './browser.mjs'

let token, last
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))
const click = name => button(page, name).click()
async function poll(read, ready) {
  for (let n = 0; n < 115; n++) {
    last = await read()
    if (ready(last)) return last
    await sleep(400)
  }
  throw Error('等待运行或准入决定超时')
}
const view = id => api('runs/' + id, { token })
const path = d => 'runs/' + d.crawl_run_id
const submit = (d, kind='recover', key=randomUUID(), expected=202, actor=token) =>
  api(path(d) + '/' + kind, { body:{execution_id:d.execution_id}, token:actor, expected, key })
const decide = (d, op) => poll(() => api(path(d) + '/operations/' + op.id,{token}), r => r.state !== 'PENDING')

async function deny(d, reason, kind='recover') {
  const op = await decide(d, await submit(d, kind))
  assert.equal(op.state, 'REJECTED')
  assert.equal(op.reason, reason)
  result.blocks.push(reason)
}
async function deploy(id, revision) {
  const release = batch + '-' + id
  await api('projects/catalog/releases',{token,body:{environment:'test',artifact_id:release},expected:201})
  await api('deployments',{token,body:{environment:'test',release_id:release,target_id:id},expected:201})
  result.activations.push(await api('deployments/' + id + '/activate', {token,body:{expected_revision:revision}}))
}
const body = {project_id:'catalog',environment:'test',entry:'catalog_list',expected_default_revision:1,parameters:{threads:1}}
async function verify() {
  const login = async username => (await api('auth/login',{body:{username,password:credentials[username]}})).access_token
  token = await login('operator')
  const reader = await login('reader')
  await deploy('local',0)
  const checks = (await api('deployments/local',{token})).checks
  assert.deepEqual(checks.recovery_modes,['checkpoint','consume_only','deterministic_reseed'])
  result.verifiedModes = checks.recovery_modes
  const jobs = {}
  for (const mode of ['deterministic_reseed','consume_only','none']) {
    jobs[mode] = (await api('jobs',{token,expected:201,body:{...body,recovery_mode:mode}})).job_id
  }
  for (const invalid of [{...body,entry:'catalog_air',recovery_mode:'checkpoint'},{...body,recovery_mode:'guess'}]) {
    assert.equal((await api('jobs',{token,expected:400,body:invalid})).error,'unsupported_recovery')
  }
  await signIn(page,'operator')
  await click('作业')
  await click('创建作业')
  const dialog = page.getByRole('dialog')
  const select = dialog.getByLabel('中断恢复方式')
  assert.equal(await select.inputValue(),'none')
  await select.selectOption('checkpoint')
  await dialog.getByLabel('threads').fill('1')
  await shot('checkpoint-job')
  const created = page.waitForResponse(r=>r.url().endsWith('/api/v1/jobs') && r.status()===201)
  await click('创建')
  jobs.checkpoint = (await (await created).json()).job_id
  await dialog.waitFor({state:'hidden'})
  const open = async id => page.locator('button[title="' + id + '"]').click()
  const launch = async mode => {
    const response = await api('jobs/'+jobs[mode]+'/runs',{token,body:{},key:randomUUID(),expected:202})
    assert.equal(response.decision,'ACCEPTED')
    return response.crawl_run_id
  }
  result.blocks = []
  result.cases = []
  let parent
  for (const [mode,cut] of [['checkpoint','before'],['checkpoint','after'],
      ['deterministic_reseed','before'],['deterministic_reseed','after'],['consume_only','complete']]) {
    console.log('演练',mode,cut)
    probe('cut',cut)
    const id = await launch(mode)
    const live = await poll(() => view(id), d => d.control_status === 'running')
    if (!parent) {
      await deny(live,'exit_unverified')
      dc(['pause','dispatcher'])
      try {
        for (const order of ['logout','dispatch']) {
          const session = await login('operator')
          const op = await submit(live,'recover',randomUUID(),202,session)
          probe('interleave',[order,op.id])
        }
      } finally { dc(['unpause','dispatcher']) }
      await submit(live,'recover',randomUUID(),403,reader)
    }
    probe('barrier',live.runtime_run_id)
    const old = await poll(() => view(id), d => d.exit_status==='VERIFIED')
    assert.equal(old.exit_code,86)
    assert.equal(old.control_status,'failed')
    assert.ok(old.held.length >= 4)
    console.log('已退出',old.seeds,old.held.length,old.risks)
    if (!parent) {
      await deny(old,'resource_busy','rerun')
      probe('generation',[id,1])
      try { await deny(old,'resource_changed') } finally { probe('generation',[id,-1]) }
      probe('price',[old.runtime_run_id,-1])
      try { await deny(old,'target_unverified') } finally { probe('price',[old.runtime_run_id,300]) }
      await api(path(old)+'/recover',{token,key:randomUUID(),body:{execution_id:old.execution_id, runtime_run_id:'other'},expected:400})
    }
    let source = old
    const cancel = mode === 'checkpoint' && cut === 'after'
    if (cancel) {
      dc(['pause','dispatcher'])
      try {
        const op = await submit(old)
        dc(['run','--rm','-T','--no-deps','dispatcher','python','-m','execution','dispatch','--once'])
        assert.equal((await decide(old,op)).state,'ACCEPTED')
        assert.equal((await view(id)).dispatch_phase,'PENDING')
        await api(path(old)+'/stop',{token,body:{},expected:202})
        source = await view(id)
        assert.equal(source.dispatch_phase,'CANCELLED')
        assert.equal(source.exit_status,'NOT_STARTED')
        assert.equal(source.held.length,4)
      } finally { dc(['unpause','dispatcher']) }
    }
    if (!parent) {
      await click('运行')
      await open(id)
      await click('恢复运行')
      await shot('confirm-recovery')
      await click('确认恢复运行')
      await dialog.waitFor({state:'hidden',timeout:15000})
    } else {
      const key = randomUUID()
      const [a,b] = await Promise.all([submit(source,'recover',key),submit(source)])
      const decisions = await Promise.all([decide(old,a),decide(old,b)])
      assert.equal(decisions.filter(x=>x.state==='ACCEPTED').length,1)
      assert.equal(decisions.find(x=>x.state==='REJECTED').reason,'stale_execution')
      assert.equal((await submit(source,'recover',key,200)).id,a.id)
      await submit(source,'rerun',key,409)
    }
    const d = await poll(() => view(id), d => d.instance.attempt===(cancel ? 3 : 2) && d.exit_status==='VERIFIED')
    console.log('接续结果',d.acceptance_status,d.run_result?.succeeded,d.risks)
    for (const k of ['trigger_id','crawl_run_id','runtime_run_id','release','deployment_id','parameters'])
      assert.deepEqual(d[k],old[k])
    for (const k of ['execution_id','control_run_id']) assert.notEqual(d[k],old[k])
    assert.equal(d.acceptance_status,'PASSED')
    assert.equal(d.held.length,0)
    assert.equal(d.attempts.length,cancel ? 3 : 2)
    if (!parent) {
      await page.locator('.verdicts [data-state=PASSED]').waitFor({timeout:12000})
      await click('执行与事件')
      await page.getByText('执行沿革').waitFor()
      await shot('recovered')
      await click('返回运行列表')
    }
    assert.ok(d.delivery_summaries.every(s=>s.coverage.complete && s.committed_count===10))
    result.cases.push({mode,cut,id,runtime:d.runtime_run_id,attempts:d.attempts,succeeded:d.run_result.succeeded})
    parent ??= d
  }
  const plainId = await launch('none')
  const plain = await poll(async()=>view(plainId), d=>d.settled)
  await deny(plain,'unsupported_recovery')
  // 受理后、发送前才出现的冲突，必须再次检查，不能让 UPSERT 覆盖它。
  dc(['pause','dispatcher'])
  try {
    const pending = await submit(parent,'rerun')
    dc(['run','--rm','-T','--no-deps','dispatcher','python','-m','execution','dispatch','--once'])
    const decision = await decide(parent,pending)
    assert.equal(decision.state,'ACCEPTED')
    result.collision = decision.result
    probe('occupy',result.collision.runtime_run_id)
  } finally { dc(['unpause','dispatcher']) }
  const blocked = await poll(()=>view(result.collision.crawl_run_id), d=>d.exit_status==='NOT_STARTED')
  assert.equal(blocked.dispatch_phase,'REJECTED')
  assert.ok(blocked.events.some(e=>e.reason==='target_occupied'))
  assert.equal(blocked.held.length,0)
  await deploy('next',1)
  await open(parent.crawl_run_id)
  await click('独立重跑')
  await shot('confirm-rerun')
  const decided = page.waitForResponse(async r=>r.url().includes('/operations/') && (await r.json()).state==='ACCEPTED', {timeout:15000})
  await click('确认独立重跑')
  const op = await (await decided).json()
  const child = await poll(()=>view(op.result.crawl_run_id),d=>d.settled)
  const parentButton = button(page,'父运行 ' + parent.crawl_run_id.slice(0,12))
  await parentButton.waitFor()
  await page.locator('.verdicts [data-state=PASSED]').waitFor({timeout:12000})
  await shot('rerun')
  await parentButton.click()
  await page.getByText('第 2 次执行').waitFor()
  await click('返回运行列表')
  assert.equal(child.parent_run_id,parent.crawl_run_id)
  assert.equal(child.acceptance_status,'PASSED')
  assert.equal(child.trigger.source,'rerun')
  for (const key of ['release','deployment_id','parameters','job_revision']) assert.deepEqual(child[key],parent[key])
  for (const key of ['execution_id','control_run_id','trigger_id','crawl_run_id','runtime_run_id']) assert.notEqual(child[key],parent[key])
  result.child={id:child.crawl_run_id,parent:child.parent_run_id,runtime:child.runtime_run_id}
  result.activations.push(await api('deployments/local/activate',{token,body:{expected_revision:2}}))
  probe('cut','after')
  const brokenId = await launch('consume_only')
  const broken = await poll(()=>view(brokenId),d=>d.control_status==='running')
  probe('barrier',broken.runtime_run_id)
  const incomplete = await poll(()=>view(brokenId),d=>d.exit_status==='VERIFIED')
  await deny(incomplete,'seed_incomplete')
  result.incomplete=incomplete.crawl_run_id
  probe('lose_cursor',incomplete.runtime_run_id)
  await deny(incomplete,'seed_unknown')
  await click('作业')
  await click('运行')
  await open(brokenId)
  assert.ok(await button(page,'恢复运行').isDisabled())
  await shot('incomplete')
  assert.deepEqual(result.errors,[])
  delete result.url
  writeFileSync(join(evidence,'browser.json'),JSON.stringify(result,null,2))
}
try {
  await verify()
} catch(e) {
  console.error('恢复演练失败',last?.state,last?.reason,last?.control_status,last?.risks,last?.seeds,last?.dispatch_phase)
  await shot('diagnostic')
  dc(['logs','--tail','25','dispatcher','supervisor','web'])
  throw e
} finally { await browser.close() }

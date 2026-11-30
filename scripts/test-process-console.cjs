const assert = require('node:assert/strict')
const { execFile } = require('node:child_process')
const { promisify } = require('node:util')
const { readFileSync } = require('node:fs')
const { join } = require('node:path')

const runCLI = promisify(execFile)
const config = JSON.parse(readFileSync(0, 'utf8').replace(/^\uFEFF/, ''))
const { chromium } = require(config.playwright)

const approvals = {
  start: 'credit-review',
  steps: [
    { key: 'credit-review', kind: 'approval', role: 'purchasing', after_seconds: 3600, next: 'purchase-review', on_failure: 'rejected', on_timeout: 'credit-overdue' },
    { key: 'purchase-review', kind: 'approval', role: 'purchasing', after_seconds: 7200, next: 'approved', on_failure: 'rejected', on_timeout: 'purchase-overdue' },
    { key: 'approved', kind: 'end', result: 'succeeded' },
    { key: 'rejected', kind: 'end', result: 'failed' },
    { key: 'credit-overdue', kind: 'end', result: 'failed' },
    { key: 'purchase-overdue', kind: 'end', result: 'failed' },
  ],
}

const raceDefinition = {
  start: 'release',
  steps: [
    { key: 'release', kind: 'approval', role: 'purchasing', after_seconds: 3600, next: 'cleared', on_failure: 'rejected', on_timeout: 'timed-out' },
    { key: 'cleared', kind: 'end', result: 'succeeded' },
    { key: 'rejected', kind: 'end', result: 'failed' },
    { key: 'timed-out', kind: 'end', result: 'failed' },
  ],
}

async function signIn(browser, credential) {
  const context = await browser.newContext({ baseURL: config.origin, viewport: { width: 1440, height: 900 } })
  const page = await context.newPage()
  await page.goto('/login')
  await page.getByLabel('登录凭据').fill(credential)
  const [response] = await Promise.all([
    page.waitForResponse(res => res.request().method() === 'POST' && res.url().endsWith('/login')),
    page.getByRole('button', { name: '登录', exact: true }).click(),
  ])
  assert.equal(response.status(), 303, 'process console sign-in')
  await page.waitForURL(config.origin + '/')
  return page
}

async function tabTo(page, control, key) {
  await control.waitFor()
  for (let index = 0; index < 120; index++) {
    if (await control.evaluate(element => element === document.activeElement)) {
      if (key) await page.keyboard.press(key)
      return
    }
    await page.keyboard.press('Tab')
  }
  assert.fail('The action could not be reached by Tab.')
}

async function capture(page, name) {
  if (config.evidenceDirectory) await page.screenshot({ path: join(config.evidenceDirectory, name + '.png'), fullPage: true })
}

async function checkDependenciesAndCapacity(page) {
  const waitingPath = `/runs/${config.waitingRun}`
  const completedPath = `/runs/${config.failoverRun}`
  const report = await page.request.get(waitingPath + '/report.json')
  assert.equal(report.status(), 200)
  const { detail } = await report.json()
  const blocked = detail.nodes.find(node => node.key === 'report')
  assert.equal(blocked.state, 'waiting')
  assert.deepEqual(blocked.dependencies.map(edge => [edge.node, edge.upstream_state, edge.status]).sort(),
    [['aggregate', 'running', 'waiting'], ['inspect', 'ready', 'waiting']])
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 900 })
    await page.goto('/capacity?queue=failover')
    for (const [title, maximum] of [['工作空间配额', '2'], ['队列配额', '1']]) {
      const panel = page.locator('section').filter({ has: page.getByRole('heading', {name: title, exact: true}) })
      assert.deepEqual(await panel.locator('dd').allTextContents().then(values => values.slice(0, 2)), ['1', maximum])
    }
    await capture(page, `live-capacity-${width}`)
    await page.goto(waitingPath)
    const reportNode = page.locator('#node-report')
    assert.equal(await reportNode.locator('summary .status').textContent(), '等待依赖')
    await tabTo(page, reportNode.locator(':scope > summary'), 'Enter')
    const aggregate = reportNode.getByRole('row').filter({has: page.getByRole('link', {name: 'aggregate', exact: true})})
    assert.equal(await aggregate.locator('.status').textContent(), '运行中')
    assert.equal(await aggregate.getByText('等待上游完成', {exact: true}).count(), 1)
    await capture(page, `blocked-upstream-${width}`)
    await tabTo(page, aggregate.getByRole('link'), 'Enter')
    assert.equal(new URL(page.url()).hash, '#graph-aggregate')
    assert.equal(await page.locator('#graph-aggregate').evaluate(link => link === document.activeElement), true)
    assert.equal(await page.locator('[data-graph-from="aggregate"][data-graph-to="report"].related.waiting').count(), 1)
    await page.goto(completedPath)
    const node = page.locator('#node-aggregate')
    await tabTo(page, node.locator(':scope > summary'), 'Enter')
    assert.deepEqual(await node.locator('.attempt h3').allTextContents(), ['租约代数 1', '租约代数 2'])
    assert.deepEqual(await node.locator('.attempt .status').allTextContents(), ['租约过期', '成功'])
    assert.equal(await node.getByText('lease_expired', {exact: true}).count(), 1)
    assert.equal(await node.getByText('worker-a', {exact: true}).count(), 1)
    assert.equal(await node.getByText('worker-b', {exact: true}).count(), 1)
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true)
    await capture(page, `lease-takeover-${width}`)
  }
  return { waitingRun: config.waitingRun, completedRun: config.failoverRun, widths: [1440, 390],
    capacity: {workspace: [1, 2], queue: [1, 1]}, upstream: blocked.dependencies, epochs: [1, 2] }
}

async function checkRerun(page) {
  const parent = `/runs/${config.rerunParent}`
  const child = `/runs/${config.rerunChild}`
  const affected = ['aggregate', 'cleanup', 'inspect', 'report']
  for (const width of [1440, 390, 320]) {
    await page.setViewportSize({width, height: 900})
    await page.goto(parent)
    const form = page.locator(`form[action="${parent}/rerun-preview"]`)
    await tabTo(page, form.getByRole('checkbox', {name: 'extract'}), 'Space')
    await form.getByLabel('请求键').fill(config.rerunKey)
    await tabTo(page, form.getByRole('button', {name: '预览受影响节点'}), 'Enter')
    const preview = page.getByRole('region', {name: '重跑预览'})
    await preview.waitFor()
    assert.equal(await preview.locator('.rerun-start .mono').textContent(), 'extract')
    assert.equal(await preview.getByText('选定起点', {exact: true}).count(), 1)
    assert.equal(await preview.getByText('受影响后继', {exact: true}).count(), affected.length)
    assert.deepEqual((await preview.locator('.rerun-affected .mono').allTextContents()).sort(), affected)
    const affectedRow = preview.locator('.rerun-affected').first()
    const background = await affectedRow.evaluate(row => getComputedStyle(row).backgroundColor)
    assert.equal(background, 'rgb(237, 244, 253)')
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true)
    if (config.evidenceDirectory && width !== 320) {
      await preview.screenshot({path: join(config.evidenceDirectory, `rerun-preview-${width}.png`)})
    }
    await tabTo(page, preview.getByRole('button', {name: '创建子运行'}), 'Enter')
    await page.waitForURL(url => url.pathname === child)
    await tabTo(page, page.getByRole('link', {name: '父子运行对照'}), 'Enter')
    await page.waitForURL(config.origin + child + '/compare')
    const comparison = page.locator('.compare-grid')
    assert.equal(await comparison.getByRole('link', {name: `#${config.rerunParent}`, exact: true}).getAttribute('href'), parent)
    assert.equal(await comparison.getByRole('link', {name: `#${config.rerunChild}`, exact: true}).getAttribute('href'), child)
    assert.equal(await comparison.locator('.digest').first().textContent(), await comparison.locator('.digest').last().textContent())
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true)
    if (config.evidenceDirectory && width !== 320) {
      await comparison.screenshot({path: join(config.evidenceDirectory, `rerun-comparison-${width}.png`)})
    }
  }
  await page.setViewportSize({width: 1440, height: 900})
  return {parent: config.rerunParent, child: config.rerunChild, affected, widths: [1440, 390, 320]}
}

async function checkWorkflowEditor(page) {
  const definition = JSON.parse(readFileSync(join(__dirname, '../examples/diamond.json'), 'utf8'))
  const checks = []
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 900 })
    await page.goto('/editor')
    const source = page.getByLabel('定义 JSON', { exact: true })
    const validate = page.getByRole('button', { name: '校验并预览' })
    const nodeKey = page.getByLabel('节点键', { exact: true })
    const selectedNode = key => page.locator(`#graph-${key}[aria-current="true"]`)
    await source.fill(JSON.stringify(definition))
    await tabTo(page, validate, 'Enter')
    await page.getByRole('heading', { name: '已校验的 DAG' }).waitFor()

    const graphControl = width === 390 ? page.locator('#graph-report') : page.locator('svg [data-graph-select="report"]')
    await tabTo(page, graphControl, 'Enter')
    assert.equal(await nodeKey.inputValue(), 'report')
    await selectedNode('report').waitFor()

    await source.fill(JSON.stringify({ ...definition, nodes: [...definition.nodes].reverse() }))
    await page.keyboard.press('Tab')
    assert.equal(await nodeKey.inputValue(), 'report')
    await selectedNode('report').waitFor()

    await page.getByLabel('节点', { exact: true }).selectOption({ label: 'extract' })
    await selectedNode('extract').waitFor()
    await tabTo(page, validate, 'Enter')
    await page.waitForURL(url => url.pathname === '/editor' && url.hash === '#graph-extract')
    await selectedNode('extract').waitFor()
    assert.equal(await nodeKey.inputValue(), 'extract')
    await capture(page, `workflow-editor-selection-${width}`)
    checks.push({ width, graph_node: 'report', retained_after_reordering: true, revalidated_node: 'extract' })
  }
  return checks
}

async function checkDesigner(page) {
  await page.setViewportSize({ width: 1440, height: 900 })
  await page.goto('/process-designer')
  await page.getByLabel('流程键').fill('browser-purchasing')
  await page.getByLabel('导入 JSON 文件').setInputFiles({
    name: 'purchasing.json', mimeType: 'application/json', buffer: Buffer.from(JSON.stringify(approvals)),
  })
  await page.locator('[data-process-message]').waitFor({ state: 'visible' })
  await page.getByRole('button', { name: '检查并预览' }).click()
  await page.locator('svg.dag').waitFor()
  const table = await page.getByRole('row').allTextContents()
  assert.ok(table.some(row => row.includes('credit-review') && row.includes('credit-overdue')))
  assert.ok(table.some(row => row.includes('purchase-review') && row.includes('purchase-overdue')))
  const designer = []
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 900 })
    await page.goto('/process-designer')
    const key = `browser-purchasing-${width}`
    const missingExit = structuredClone(approvals)
    missingExit.steps[0].on_timeout = 'missing-node'
    await tabTo(page, page.getByLabel('流程键'))
    await page.keyboard.insertText(key)
    await tabTo(page, page.getByLabel('流程定义 JSON'))
    await page.keyboard.insertText(JSON.stringify(missingExit))
    await tabTo(page, page.getByRole('button', { name: '检查并预览' }), 'Enter')
    const diagnostic = page.getByRole('link', { name: /steps\[0\]\.on_timeout.*unknown_exit/ })
    await tabTo(page, diagnostic, 'Enter')
    assert.equal(await page.evaluate(() => document.activeElement.dataset.stepField), 'on_timeout')
    await capture(page, `designer-diagnostic-${width}`)
    await page.keyboard.press('ControlOrMeta+A')
    await page.keyboard.insertText('credit-overdue')
    await tabTo(page, page.getByRole('button', { name: '发布版本' }), 'Enter')
    await page.waitForURL(url => url.pathname === `/processes/${key}` && url.searchParams.get('revision') === '1')
    await page.getByText(/版本 1 ·/).waitFor()
    await capture(page, `designer-release-${width}`)
    designer.push({ width, key, revision: 1, corrected: 'on_timeout' })
  }
  await page.setViewportSize({ width: 1440, height: 900 })
  const unbound = {
    start: 'create-order', operations: ['create'],
    steps: [
      { key: 'create-order', kind: 'action', operation: 'create', compensation: 'missing', next: 'done', on_failure: 'failed' },
      { key: 'done', kind: 'end', result: 'succeeded' }, { key: 'failed', kind: 'end', result: 'failed' },
    ],
  }
  await page.goto('/process-designer')
  await page.getByLabel('流程键').fill('browser-unbound')
  await page.getByLabel('流程定义 JSON').fill(JSON.stringify(unbound))
  const [bad] = await Promise.all([
    page.waitForResponse(res => res.request().method() === 'POST' && res.url().endsWith('/process-designer')),
    page.getByRole('button', { name: '发布版本' }).click(),
  ])
  assert.equal(bad.status(), 422)
  await page.getByText('unbound_compensation', { exact: false }).waitFor()
  await page.getByLabel('流程键').fill('browser-race')
  await page.getByLabel('流程定义 JSON').fill(JSON.stringify(raceDefinition))
  await page.getByRole('button', { name: '发布版本' }).click()
  await page.waitForURL(url => url.pathname === '/processes/browser-race' && url.searchParams.get('revision') === '1')
  return designer
}

async function publishProcess(page, key, definition, baseline = 0) {
  await page.goto('/process-designer')
  await page.getByLabel('流程键').fill(key)
  await page.getByLabel('基线版本').fill(String(baseline))
  await page.getByLabel('流程定义 JSON').fill(JSON.stringify(definition))
  await page.getByRole('button', { name: '发布版本' }).click()
  await page.waitForURL(url => url.pathname === `/processes/${key}` && url.searchParams.get('revision') === String(baseline + 1))
}

async function publishAndStart(page, key, definition, businessKey) {
  await publishProcess(page, key, definition)
  await page.getByLabel('业务键').fill(businessKey)
  await page.getByRole('button', { name: '启动实例' }).click()
  await page.waitForURL(/\/process-instances\/\d+$/)
  return Number(new URL(page.url()).pathname.split('/').pop())
}

async function getConnector(processKey, actor, operation) {
  const args = ['process-connector-grant', 'demo', processKey, actor]
  if (operation) args.push(operation)
  const result = await runCLI(config.binary, args, { windowsHide: true })
  return JSON.parse(result.stdout).token
}

async function postConnector(path, token, body, key) {
  const headers = { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' }
  if (key) headers['Idempotency-Key'] = key
  const response = await fetch(config.workerOrigin + path, { method: 'POST', headers, body: JSON.stringify(body) })
  assert.equal(response.status, 200, path)
  return response.json()
}

async function checkProcessMigration(page) {
  const key = 'browser-migration'
  const definition = step => ({ start: step, steps: [
    { key: step, kind: 'signal', signal_kind: 'goods_received', after_seconds: 3600, next: 'accepted', on_timeout: 'timed-out' },
    { key: 'accepted', kind: 'end', result: 'succeeded' }, { key: 'timed-out', kind: 'end', result: 'failed' },
  ] })
  async function start(revision, business) {
    await page.goto(`/processes/${key}?revision=${revision}`)
    await page.getByLabel('业务键').fill(business)
    await tabTo(page, page.getByRole('button', {name: '启动实例'}), 'Enter')
    await page.waitForURL(/\/process-instances\/\d+$/)
    return Number(new URL(page.url()).pathname.split('/').pop())
  }
  await publishProcess(page, key, definition('receipt'))
  const waiting = await start(1, 'MIGRATE-WAITING')
  const stale = await start(1, 'MIGRATE-STALE')
  const original = await getDetail(page, waiting)
  await publishProcess(page, key, definition('mapped-receipt'), 1)
  const different = await start(2, 'MIGRATE-ALREADY-NEW')
  await page.setViewportSize({width: 1440, height: 900})
  await page.goto('/process-migrations')
  await page.getByLabel('流程键').fill(key)
  await page.getByLabel('原版本').fill('1')
  await page.getByLabel('目标版本').fill('2')
  await page.getByLabel('实例编号').fill(`${waiting}\n${stale}, ${different}`)
  await page.getByLabel('等待点映射 JSON').fill(JSON.stringify({receipt: 'mapped-receipt'}))
  await tabTo(page, page.getByRole('button', {name: '预演迁移'}), 'Enter')
  await page.waitForURL(/\/process-migrations\/\d+$/)
  const batch = Number(new URL(page.url()).pathname.split('/').pop())
  const row = id => page.locator(`[data-migration-run="${id}"]`)
  const versions = page.locator('.migration-versions')
  for (const version of [1, 2]) {
    assert.equal(await versions.getByRole('link', {name: `v${version}`, exact: true}).getAttribute('href'), `/processes/${key}?revision=${version}`)
  }
  assert.equal(await row(waiting).locator('.status').textContent(), '可迁移')
  assert.equal(await row(stale).locator('.status').textContent(), '可迁移')
  assert.equal(await row(different).locator('.status').textContent(), '已跳过')
  assert.equal(await row(different).getByText('实例不在原版本的可迁移等待状态', {exact: true}).count(), 1)
  assert.equal((await getDetail(page, waiting)).run.definition_rev, 1)
  await capture(page, 'process-migration-preview-1440')
  const grant = await getConnector(key, 'browser-migration-adapter')
  const consumed = await postConnector(`/process-runs/${stale}/signals`, grant,
    {event_id: 'migration-state-changed', correlation_key: 'MIGRATE-STALE', kind: 'goods_received', payload: {}}, 'migration-state-changed')
  assert.equal(consumed.outcome, 'consumed')
  await page.setViewportSize({width: 390, height: 900})
  const sourceBox = await versions.getByRole('link', {name: 'v1', exact: true}).boundingBox()
  const targetBox = await versions.getByRole('link', {name: 'v2', exact: true}).boundingBox()
  assert.equal(sourceBox.y, targetBox.y)
  assert.ok(sourceBox.x < targetBox.x)
  const apply = page.getByRole('button', {name: '执行本批迁移'})
  await tabTo(page, apply, 'Enter')
  await row(waiting).getByText('已迁移', {exact: true}).waitFor()
  assert.equal(await row(stale).getByText('实例状态已变化', {exact: true}).count(), 1)
  assert.equal(await apply.count(), 0)
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 390)
  assert.equal(await page.locator('.migration-items').evaluate(node => node.parentElement.scrollWidth <= node.parentElement.clientWidth), true)
  await capture(page, 'process-migration-applied-390')
  await tabTo(page, row(waiting).getByRole('link'), 'Enter')
  await page.waitForURL(`**/process-instances/${waiting}`)
  const final = await getDetail(page, waiting)
  assert.equal(final.run.definition_rev, 2)
  assert.equal(final.run.step_key, 'mapped-receipt')
  assert.equal(final.waits.find(wait => wait.step_key === 'mapped-receipt').deadline, original.waits[0].deadline)
  const result = JSON.parse((await runCLI(config.binary, ['process-migration-apply', 'demo', String(batch)], {windowsHide: true})).stdout)
  assert.deepEqual(result.skipped_instances, [stale, different])
  assert.equal(result.instances.find(instance => instance.run_id === waiting).status, 'migrated')
  await page.setViewportSize({width: 1440, height: 900})
  return {batch, migrated: waiting, skipped: result.skipped_instances, widths: [1440, 390]}
}

async function checkSignal(page) {
  const key = 'browser-signals'
  const business = 'PO-SIGNAL-BROWSER'
  const id = await publishAndStart(page, key, {
    start: 'receipt',
    steps: [{ key: 'receipt', kind: 'signal', signal_kind: 'goods_received', after_seconds: 3600, next: 'accepted', on_timeout: 'timed-out' },
      { key: 'accepted', kind: 'end', result: 'succeeded' }, { key: 'timed-out', kind: 'end', result: 'failed' }],
  }, business)
  const connector = await getConnector(key, 'browser-signal-adapter')
  const body = { event_id: 'browser-receipt-1', correlation_key: business, kind: 'goods_received', payload: { units: 2 } }
  const posted = await postConnector(`/process-runs/${id}/signals`, connector, body, 'browser-receipt-request')
  assert.equal(posted.outcome, 'consumed')
  const initial = await getDetail(page, id)
  const replay = await postConnector(`/process-runs/${id}/signals`, connector, body, 'browser-receipt-request')
  assert.equal(replay.receipt_id, posted.receipt_id)
  const instances = []
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 800 })
    await page.goto(`/process-instances/${id}`)
    assert.equal(await page.locator('svg.dag').isVisible(), width === 1440)
    await page.locator(width === 1440 ? 'svg [data-graph-select="receipt"]' : '#graph-receipt').click()
    await page.getByRole('link', { name: /等待记录 #/ }).waitFor()
    await page.getByRole('link', { name: body.event_id, exact: true }).click()
    const receipt = page.locator('[data-process-signal-receipt]')
    await receipt.getByText('consumed', { exact: true }).waitFor()
    assert.equal(await receipt.getByText('尚未发生', { exact: true }).count(), 0)
    const counts = []
    for (let reload = 0; reload < 2; reload++) {
      const [response] = await Promise.all([
        page.waitForResponse(res => res.request().resourceType() === 'document' &&
          new URL(res.url()).pathname === `/process-instances/${id}`),
        page.getByRole('link', { name: '刷新实例' }).click(),
      ])
      assert.equal(response.status(), 200)
      await page.waitForFunction(() => document.activeElement.id === 'graph-receipt')
      await receipt.getByText('consumed', { exact: true }).waitFor()
      assert.equal(await page.evaluate(() => document.activeElement.id), 'graph-receipt')
      assert.equal(new URL(page.url()).hash, '#graph-receipt')
      assert.equal(await page.locator('#graph-receipt').getAttribute('aria-current'), 'true')
      assert.equal(await page.locator('#timeline tbody tr').count(), initial.events.length)
      const persisted = await getDetail(page, id)
      assert.deepEqual(persisted.events, initial.events)
      assert.deepEqual(persisted.run, initial.run)
      counts.push(persisted.events.length)
    }
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width)
    await capture(page, `signal-after-two-refreshes-${width}`)
    instances.push({ width, counts, focus: 'graph-receipt' })
  }
  await page.setViewportSize({ width: 1440, height: 900 })
  return { id, receipt: posted.receipt_id, events: initial.events.length, status: initial.run.status, instances }
}

async function checkCompensation(page) {
  const key = 'browser-compensation'
  const id = await publishAndStart(page, key, {
    start: 'reserve',
    operations: ['reserve', 'release'],
    steps: [
      { key: 'reserve', kind: 'action', operation: 'reserve', compensation: 'release', next: 'approval', on_failure: 'failed' },
      { key: 'approval', kind: 'approval', role: 'purchasing', after_seconds: 3600, next: 'done', on_timeout: 'failed', on_failure: 'failed' },
      { key: 'done', kind: 'end', result: 'succeeded' }, { key: 'failed', kind: 'end', result: 'failed' },
    ],
  }, 'PO-COMPENSATE-BROWSER')
  const [forward, reverse] = await Promise.all([getConnector(key, 'browser-reserve', 'reserve'), getConnector(key, 'browser-release', 'release')])
  const reserved = await postConnector('/process-actions/claim', forward, { lease_seconds: 60 })
  const original = 'original-reservation-browser'
  await postConnector(`/process-actions/${reserved.action_id}/receipt`, forward,
    { lease_epoch: reserved.lease_epoch, outcome: 'succeeded', external_receipt: original, evidence: {} }, 'reserve-browser')
  await page.reload()
  await page.getByRole('button', { name: '取消并执行补偿' }).click()
  await page.locator('[data-process-state]').waitFor()
  await runCLI(config.binary, ['scheduler', '--once'], { windowsHide: true })
  const release = await postConnector('/process-actions/claim', reverse, { lease_seconds: 60 })
  await postConnector(`/process-actions/${release.action_id}/receipt`, reverse,
    { lease_epoch: release.lease_epoch, outcome: 'unknown', evidence: {} }, 'release-browser')
  await page.reload()
  for (const width of [1440, 390, 320]) {
    await page.setViewportSize({ width, height: 760 })
    await page.locator(width === 1440 ? 'svg [data-graph-select="reserve"]' : '#graph-reserve').click()
    await page.getByRole('link', { name: `补偿 #${release.action_id} · unknown`, exact: true }).click()
    const action = page.locator(`#action-${release.action_id}`)
    await action.getByText(original, { exact: false }).waitFor()
    assert.equal(await action.evaluate(element => element === document.activeElement), true)
    assert.equal(new URL(page.url()).pathname, `/process-instances/${id}`)
    const source = action.getByRole('link', { name: `原操作 #${reserved.action_id}` })
    assert.equal(await source.getAttribute('href'), `#action-${reserved.action_id}`)
    await capture(page, `cancelled-compensation-${width}`)
    await source.click()
    await page.locator(`#action-${reserved.action_id}`).getByText(original, { exact: true }).waitFor()
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width)
  }
  await page.setViewportSize({ width: 390, height: 760 })
  const action = page.locator(`#action-${release.action_id}`)
  const receipt = 'confirmed-release-browser'
  const reason = 'The supplier verified the reservation was released.'
  await action.getByLabel('核对结果').selectOption('applied')
  await action.getByLabel('外部回执').fill(receipt)
  await action.getByLabel('查证依据').fill(reason)
  await action.getByLabel('证据 JSON').fill(JSON.stringify({supplier_ticket: 'T18'}))
  const submitted = page.waitForResponse(response => response.request().method() === 'POST' &&
    new URL(response.url()).pathname === `/process-actions/${release.action_id}/resolve`)
  await tabTo(page, action.getByRole('button', { name: '登记处置', exact: true }), 'Enter')
  assert.equal((await submitted).status(), 303)
  await action.getByText(receipt, {exact: true}).waitFor()
  await capture(page, 'resolved-compensation-390')
  const detail = await getDetail(page, id)
  const resolution = detail.actions.find(item => item.action_id === release.action_id)
  const event = detail.events.find(item => item.kind === 'action_reconciled' && item.details.action_id === release.action_id)
  assert.equal(resolution.status, 'succeeded')
  assert.equal(resolution.original_receipt, original)
  assert.equal(resolution.external_receipt, receipt)
  assert.equal(resolution.operation_key, release.operation_key)
  assert.equal(resolution.resolution, 'applied')
  assert.equal(event.actor, 'purchasing-operator')
  assert.equal(event.details.reason, reason)
  assert.deepEqual(event.details.evidence, {supplier_ticket: 'T18'})
  await page.setViewportSize({ width: 1440, height: 900 })
  return { id, action: release.action_id, original_action: reserved.action_id, original_receipt: original,
    receipt, resolution: resolution.resolution, actor: event.actor }
}

async function getDetail(page, id) {
  const response = await page.request.get(`/process-instances/${id}/report.json`)
  assert.equal(response.status(), 200)
  return response.json()
}

async function checkProcessChildren(page, viewer) {
  const supplier = 'browser-supplier'
  const step = 'collect-bids'
  const scan = () => runCLI(config.binary, ['scheduler', '--once'], { windowsHide: true })
  await publishProcess(page, supplier, {
    start: 'respond', steps: [
      {key: 'respond', kind: 'signal', signal_kind: 'bid', after_seconds: 3600, next: 'done', on_timeout: 'failed'},
      {key: 'done', kind: 'end', result: 'succeeded'}, {key: 'failed', kind: 'end', result: 'failed'},
    ],
  })
  const parent = await publishAndStart(page, 'browser-bid-quorum', {
    start: step, steps: [
      {key: step, kind: 'children', children: Array.from({length: 3}, () => ({process: supplier, revision: 1})),
        successes: 2, cancel_waiting_children: true, next: 'approved', on_failure: 'failed'},
      {key: 'approved', kind: 'end', result: 'succeeded'}, {key: 'failed', kind: 'end', result: 'failed'},
    ],
  }, 'PO-BID-QUORUM')
  await scan()
  const original = await getDetail(page, parent)
  assert.equal(original.parent, undefined)
  const [first, second, cancelled] = original.children
  assert.deepEqual(original.children.map(({pinned_revision, join_state}) => [pinned_revision, join_state]),
    [[1, 'waiting'], [1, 'waiting'], [1, 'waiting']])
  const connector = await getConnector(supplier, 'browser-bid-adapter')
  for (const {child_id} of [first, second]) {
    const child = await getDetail(page, child_id)
    await postConnector(`/process-runs/${child_id}/signals`, connector, {
      event_id: `reply-${child_id}`, correlation_key: child.run.business_key, kind: 'bid', payload: {amount: 981},
    }, `bid-request-${child_id}`)
    await scan()
    assert.equal((await getDetail(page, parent)).run.status, child_id === first.child_id ? 'waiting' : 'succeeded')
  }
  await scan()
  const joined = await getDetail(page, parent)
  assert.equal(joined.run.step_key, 'approved')
  assert.equal(joined.events.filter(event => event.kind === 'children_joined').length, 1)
  assert.deepEqual(joined.children.map(({child_status, join_state}) => [child_status, join_state]),
    [['succeeded', 'succeeded'], ['succeeded', 'succeeded'], ['cancelled', 'succeeded']])
  const child = cancelled.child_id
  assert.deepEqual((await getDetail(page, child)).parent,
    {parent_id: parent, parent_step: step, iteration: cancelled.iteration, join_state: 'succeeded'})
  assert.equal((await viewer.request.get(`/process-instances/${child}/report.json`)).status(), 404)
  const widths = [1440, 390]
  for (const width of widths) {
    await page.setViewportSize({width, height: 800})
    await page.goto(`/process-instances/${parent}`)
    const node = page.locator(`#graph-${step}`)
    await tabTo(page, node, 'Enter')
    const open = page.getByRole('link', {name: `子实例 #${child} · succeeded`, exact: true})
    await tabTo(page, open, 'Enter')
    await page.waitForURL(config.origin + `/process-instances/${child}`)
    const back = page.getByRole('link', {name: `返回父实例 #${parent} 的节点 ${step}`, exact: true})
    await page.getByText('汇合 succeeded', {exact: false}).waitFor()
    await capture(page, `child-parent-link-${width}`)
    await tabTo(page, back, 'Enter')
    await page.waitForURL(config.origin + `/process-instances/${parent}#graph-${step}`)
    assert.equal(await node.getAttribute('aria-current'), 'true')
    assert.equal(await node.evaluate(element => element === document.activeElement), true)
    assert.equal(await node.locator('..').locator('[data-graph-records] a').count(), 3)
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width)
    await capture(page, `child-return-node-${width}`)
  }
  await page.setViewportSize({width: 1440, height: 900})
  return {parent, opened: child, step, widths, children: joined.children}
}

async function browserApprovalRace(operator, buyer, order) {
  await operator.goto('/processes/browser-race')
  await operator.getByLabel('业务键').fill(order)
  await operator.getByRole('button', { name: '启动实例' }).click()
  await operator.waitForURL('**/process-instances/*')
  const id = Number(operator.url().split('/').pop())
  assert.ok(id > 0)
  await operator.locator('[data-process-countdown]').filter({ hasText: '剩余' }).waitFor()
  const initial = await getDetail(operator, id)
  const task = initial.tasks[0]
  const wait = initial.waits[0]
  await buyer.goto('/process-tasks')
  const box = buyer.locator(`[data-task-id="${task.task_id}"]`)
  await box.getByRole('button', { name: '领取任务' }).click()
  const decision = box.locator('form').filter({ has: buyer.getByRole('button', { name: '同意', exact: true }) })
  const form = { action: 'approve', note: `acceptance-${order}` }
  for (const field of ['csrf', 'request', 'revision']) form[field] = await decision.locator(`[name="${field}"]`).inputValue()
  const approve = () => buyer.request.post(`/process-tasks/${task.task_id}`, { form, maxRedirects: 0 })
  const timer = () => runCLI(config.binary, ['scheduler', '--once', '--at', wait.deadline], { windowsHide: true })
  let response
  if (order === 'approval-first') {
    response = await approve()
    await timer()
  } else if (order === 'timer-first') {
    await timer()
    response = await approve()
  } else {
    [response] = await Promise.all([approve(), timer()])
  }
  const status = response.status()
  assert.ok([303, 409].includes(status), `approval status ${status}`)
  assert.equal(order === 'approval-first' ? status : order === 'timer-first' ? status : 303, order === 'timer-first' ? 409 : 303)
  await timer()
  await operator.reload()
  await operator.locator('[data-process-state]').filter({ hasText: status === 303 ? 'succeeded' : 'failed' }).waitFor()
  const final = await getDetail(operator, id)
  const persisted = JSON.parse((await runCLI(config.binary, ['process-show', 'demo', `${id}`], { windowsHide: true })).stdout)
  assert.equal(final.run.transition_rev, 2)
  assert.equal(final.run.step_key, status === 303 ? 'cleared' : 'timed-out')
  assert.equal(final.events.filter(event => event.kind === 'run_finished').length, 1)
  assert.equal(final.events.filter(event => event.kind === 'wait_resolved').length, 1)
  assert.deepEqual(final, persisted)
  const timerKey = `timer:${wait.wait_id}`
  assert.equal(final.events.filter(event => event.request_key === timerKey && event.kind === (status === 303 ? 'timer_late' : 'wait_resolved')).length, 1)
  assert.equal(final.events.filter(event => event.request_key === form.request && event.kind === (status === 303 ? 'task_approve' : 'task_input_rejected')).length, 1)
  return {
    order, id, task: task.task_id,
    approval_input: { action: form.action, note: form.note, revision: Number(form.revision), request: form.request },
    timer_input: { deadline: wait.deadline, wait_id: wait.wait_id, request: timerKey },
    approval_http: status, wait_winner: final.waits[0].winner_key, result: final.run.status, step: final.run.step_key,
    audit: final.events.filter(event => event.request_key === timerKey || event.request_key === form.request),
  }
}

async function checkDelegation(operator, buyer, manager) {
  const receipts = []
  for (const width of [1440, 390]) {
    await operator.goto('/processes/browser-race')
    await operator.getByLabel('业务键').fill(`delegate-${width}`)
    await operator.getByRole('button', { name: '启动实例' }).click()
    await operator.waitForURL('**/process-instances/*')
    const id = Number(operator.url().split('/').pop())
    const [task] = (await getDetail(operator, id)).tasks
    const taskPath = `/process-tasks/${task.task_id}`
    const taskSelector = `[data-task-id="${task.task_id}"]`
    await buyer.setViewportSize({width, height: 900})
    await manager.setViewportSize({width, height: 900})
    await buyer.goto('/process-tasks')
    const source = buyer.locator(taskSelector)
    await source.getByText('待认领', {exact: true}).waitFor()
    await tabTo(buyer, source.getByRole('button', {name: '领取任务'}), 'Enter')
    await source.getByText('已认领', {exact: true}).waitFor()
    await source.getByText('purchasing-buyer', {exact: true}).waitFor()
    const oldDecision = source.locator('form').filter({has: buyer.getByRole('button', {name: '同意', exact: true})})
    const stale = {action: 'approve', note: 'stale approval'}
    for (const field of ['csrf', 'request', 'revision']) stale[field] = await oldDecision.locator(`[name="${field}"]`).inputValue()
    assert.equal(Number(stale.revision), 2)
    await source.getByLabel('委派给').fill('purchasing-manager')
    await tabTo(buyer, source.getByRole('button', {name: '委派任务'}), 'Enter')
    await source.getByText('purchasing-manager', {exact: true}).waitFor()
    assert.equal(await source.getByRole('button', {name: '同意', exact: true}).count(), 0)
    const rejected = await buyer.request.post(taskPath, {form: stale, maxRedirects: 0})
    assert.equal(rejected.status(), 409)

    await manager.goto('/process-tasks')
    const target = manager.locator(taskSelector)
    await target.getByText('已认领', {exact: true}).waitFor()
    await target.getByText('purchasing-manager', {exact: true}).waitFor()
    const revision = target.locator('dl > div').filter({hasText: '认领版本'}).locator('dd')
    assert.equal(await revision.textContent(), '3')
    assert.equal(Date.parse(await target.locator('time').getAttribute('datetime')), Date.parse(task.deadline))
    if (config.evidenceDirectory) {
      await target.screenshot({path: join(config.evidenceDirectory, `task-delegated-${width}.png`)})
    }
    assert.equal(await manager.evaluate(() => document.documentElement.scrollWidth), width)
    await target.getByLabel('决定备注').fill(`Delegated review ${width}`)
    await tabTo(manager, target.getByRole('button', {name: '同意', exact: true}), 'Enter')
    await target.waitFor({state: 'detached'})
    const final = await getDetail(operator, id)
    const completed = final.tasks[0]
    assert.equal(completed.task_id, task.task_id)
    assert.equal(completed.claim_rev, 4)
    assert.equal(completed.completed_by, 'purchasing-manager')
    assert.equal(final.run.status, 'succeeded')
    const actions = final.events.filter(event => ['task_claim', 'task_delegate', 'task_input_rejected', 'task_approve'].includes(event.kind))
    assert.deepEqual(Object.fromEntries(actions.map(({kind, actor}) => [kind, actor])), {
      task_claim: 'purchasing-buyer', task_delegate: 'purchasing-buyer', task_input_rejected: 'purchasing-buyer', task_approve: 'purchasing-manager',
    })
    receipts.push({width, id, task: completed.task_id, deadline: task.deadline, revision: completed.claim_rev, rejected_http: rejected.status(), actions})
  }
  return receipts
}

async function main() {
  const browser = await chromium.launch({ executablePath: config.chrome || undefined, headless: true })
  try {
    const failoverViewer = await signIn(browser, config.failoverViewer)
    const runtime = await checkDependenciesAndCapacity(failoverViewer)
    await failoverViewer.context().close()
    const operator = await signIn(browser, config.operator)
    const buyer = await signIn(browser, config.buyer)
    const manager = await signIn(browser, config.manager)
    const viewer = await signIn(browser, config.viewer)
    const workflowEditor = await checkWorkflowEditor(operator)
    const designer = await checkDesigner(operator)
    const records = []
    for (const order of ['approval-first', 'timer-first', 'parallel']) records.push(await browserApprovalRace(operator, buyer, order))
    const delegation = await checkDelegation(operator, buyer, manager)
    const signal = await checkSignal(operator)
    const migration = await checkProcessMigration(operator)
    const compensation = await checkCompensation(operator)
    const processChildren = await checkProcessChildren(operator, viewer)
    const forbidden = await viewer.request.get(`/process-instances/${records[0].id}/report.json`)
    assert.equal(forbidden.status(), 404)
    await viewer.goto('/processes')
    assert.equal(await viewer.getByRole('link', { name: 'browser-race', exact: true }).count(), 0)
    const rerun = await checkRerun(operator)
    if (process.env.V3_QA_DIR && process.env.WORKFLOW_QA_EVIDENCE) {
      const {checkWorkbench} = require(join(process.env.V3_QA_DIR, 'workbench-qa.cjs'))
      const target = new URL('/process-designer', config.origin).href
      await checkWorkbench(chromium, browser, {
        project: 'workflow-runtime', target, executablePath: config.chrome,
        output: process.env.WORKFLOW_QA_EVIDENCE, storageState: await operator.context().storageState(),
        content: 'main', coldSelector: 'main h1', control: '#process-source',
      })
    }
    process.stdout.write(JSON.stringify({ browser: browser.version(), runtime, workflowEditor, designer, a2_http: 422, scope_http: 404,
      signal, migration, compensation, processChildren, rerun, records, delegation }) + '\n')
  } finally {
    await browser.close()
  }
}

main().catch(error => {
  process.stderr.write(error.stack + '\n')
  process.exitCode = 1
})

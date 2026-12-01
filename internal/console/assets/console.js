const processEditor = document.querySelector('[data-process-editor]')
if (processEditor) {
  const source = processEditor.elements.definition
  const nodePanel = processEditor.querySelector('[data-process-node-editor]')
  const nodePicker = processEditor.querySelector('[data-process-step]')
  const nodeFields = processEditor.querySelector('[data-process-step-fields]')
  const nodeMessage = processEditor.querySelector('[data-process-step-message]')
  const fields = {
    next: '继续出口', on_timeout: '超时出口', on_failure: '失败或驳回出口',
    after_seconds: '等待时长（秒）', signal_kind: '信号类型', role: '办理岗位',
    operation: '外部操作', compensation: '补偿操作', result: '结束结果',
  }
  let selectedKey = ''

  function revealStep(index, field, focus = false) {
    let definition
    try {
      definition = JSON.parse(source.value)
    } catch {
      nodePanel.hidden = true
      if (focus) source.focus()
      return
    }
    const steps = definition?.steps
    if (!Array.isArray(steps) || !steps.length) {
      nodePanel.hidden = true
      if (focus) source.focus()
      return
    }
    const existing = steps.findIndex(step => step?.key === selectedKey)
    const choice = index ?? (existing === -1 ? 0 : existing)
    const step = steps[choice]
    if (!step || typeof step !== 'object') {
      nodePanel.hidden = true
      if (focus) source.focus()
      return
    }
    selectedKey = step.key
    nodePanel.hidden = false
    nodePicker.replaceChildren(...steps.map((node, position) => new Option(
      `${node?.key || '未命名节点'} · ${node?.kind || '未设置类型'}`, String(position),
    )))
    nodePicker.value = String(choice)
    const editable = new Set(['next', 'on_timeout', 'on_failure'])
    const relevant = {
      approval: ['after_seconds', 'role'], signal: ['after_seconds', 'signal_kind'], timer: ['after_seconds'],
      action: ['operation', 'compensation'], end: ['result'],
    }
    for (const name of relevant[step.kind] || []) editable.add(name)
    if (Object.hasOwn(fields, field)) editable.add(field)
    nodeFields.replaceChildren()
    for (const name of editable) {
      const label = document.createElement('label')
      const input = document.createElement('input')
      label.textContent = fields[name]
      input.dataset.stepField = name
      if (name === 'after_seconds') {
        input.type = 'number'
        input.min = '0'
      } else input.maxLength = 128
      input.value = step[name] ?? ''
      label.append(input)
      nodeFields.append(label)
      input.addEventListener('input', () => {
        step[name] = name === 'after_seconds' ? Number(input.value) : input.value.trim()
        source.value = JSON.stringify(definition, null, 2)
        nodeMessage.textContent = '定义已更新，提交检查后可读到新的诊断。'
      })
    }
    if (focus) (nodeFields.querySelector(`[data-step-field="${field || 'next'}"]`) || nodePicker).focus()
  }

  function locateStep(index, field) {
    revealStep(index, field, true)
  }

  nodePicker.addEventListener('change', () => revealStep(Number(nodePicker.value)))
  source.addEventListener('change', () => revealStep())
  for (const link of document.querySelectorAll('[data-process-diagnostic]')) {
    link.addEventListener('click', event => {
      event.preventDefault()
      const match = /^steps\[(\d+)\](?:\.([a-z_]+))?$/.exec(link.dataset.processDiagnostic)
      if (match) locateStep(Number(match[1]), match[2])
      else source.focus()
    })
  }
  for (const link of document.querySelectorAll('[data-process-pick]')) {
    link.addEventListener('click', event => {
      event.preventDefault()
      selectedKey = link.dataset.processPick
      revealStep(undefined, 'next', true)
    })
  }
  revealStep()
  processEditor.querySelector('[data-process-import]').addEventListener('change', async event => {
    const file = event.target.files[0]
    if (!file) return
    const notice = processEditor.querySelector('[data-process-message]')
    notice.hidden = false
    if (file.size > 262144) {
      notice.textContent = '流程定义不能超过 256 KiB。'
      return
    }
    try {
      processEditor.elements.definition.value = await file.text()
      revealStep()
      notice.textContent = '已导入，提交后检查定义。'
    } catch {
      notice.textContent = '无法读取流程定义。'
    }
  })
}

for (const graph of document.querySelectorAll('[data-graph-workbench]')) {
  const editorPreview = graph.closest('[data-editor-preview]')
  const nodes = Array.from(graph.querySelectorAll('[data-graph-node]'))
  const controls = graph.querySelectorAll('[data-graph-select]')
  const edges = graph.querySelectorAll('[data-graph-from]')
  const svg = graph.querySelector('svg')
  const width = Number(svg.getAttribute('width'))
  const height = Number(svg.getAttribute('height'))
  let selected = ''
  let zoom = 1
  for (const record of document.querySelectorAll('[data-graph-ref]')) {
    const list = nodes.find(node => node.dataset.graphNode === record.dataset.graphRef)?.querySelector('[data-graph-records]')
    if (!list) continue
    const link = document.createElement('a')
    link.textContent = record.dataset.graphDescription
    const child = record.querySelector('[data-graph-child]')
    link.href = child?.href || '#' + record.id
    const item = document.createElement('li')
    item.append(link)
    list.append(item)
    if (!child) link.addEventListener('click', () => record.focus({ preventScroll: true }))
  }

  function selectNode(key, focus = false) {
    const item = nodes.find(node => node.dataset.graphNode === key)
    if (!item && !editorPreview) return
    selected = item ? key : ''
    for (const node of nodes) {
      const current = node === item
      node.querySelector('[data-graph-info]').hidden = !current
      node.querySelector('.graph-node-link').setAttribute('aria-current', String(current))
    }
    for (const control of svg.querySelectorAll('[data-graph-select]')) {
      control.setAttribute('aria-current', String(control.dataset.graphSelect === selected))
    }
    for (const edge of edges) {
      edge.classList.toggle('related', edge.dataset.graphFrom === selected || edge.dataset.graphTo === selected)
    }
    if (focus && item) {
      const target = item.querySelector('.graph-node-link')
      history.replaceState(null, '', '#' + target.id)
      target.focus({ preventScroll: true })
      target.scrollIntoView({ block: 'nearest' })
    }
  }

  for (const control of controls) {
    control.addEventListener('click', event => {
      event.preventDefault()
      selectNode(control.dataset.graphSelect, true)
      editorPreview?.dispatchEvent(new CustomEvent('preview-node-selected', { detail: selected }))
    })
  }
  for (const link of document.querySelectorAll('[data-run-upstream]')) {
    link.addEventListener('click', event => {
      if (event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) return
      event.preventDefault()
      selectNode(link.dataset.runUpstream, true)
    })
  }
  editorPreview?.addEventListener('editor-node-selected', event => selectNode(event.detail))
  for (const link of graph.querySelectorAll('[data-graph-open-attempt]')) {
    link.addEventListener('click', () => {
      const detail = document.getElementById(link.hash.slice(1))
      if (detail instanceof HTMLDetailsElement) detail.open = true
    })
  }
  for (const control of graph.querySelectorAll('[data-graph-zoom]')) {
    control.addEventListener('click', () => {
      const change = Number(control.dataset.graphZoom)
      zoom = change ? Math.min(1.8, Math.max(.4, zoom + change)) : 1
      svg.setAttribute('width', String(width * zoom))
      svg.setAttribute('height', String(height * zoom))
      if (!change) graph.querySelector('.graph-scroll').scrollTo(0, 0)
    })
  }
  const fragment = location.hash
  if (fragment.startsWith('#graph-')) selectNode(fragment.slice(7), true)
  else {
    const child = fragment.startsWith('#child-') ? document.getElementById(fragment.slice(1)) : null
    const parentStep = child?.dataset.graphRef
    if (nodes.some(node => node.dataset.graphNode === parentStep)) selectNode(parentStep, true)
    else {
      if (graph.dataset.graphActive) selectNode(graph.dataset.graphActive)
      child?.focus()
    }
  }
  const refresh = document.querySelector('[data-process-refresh]')
  refresh?.addEventListener('click', event => {
    if (!selected || event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) return
    event.preventDefault()
    history.replaceState(null, '', '#graph-' + selected)
    location.reload()
  })
}

const signalSection = document.querySelector('[data-process-signals]')
if (signalSection) {
  const form = signalSection.querySelector('[data-process-signal-search]')
  const notice = signalSection.querySelector('[data-process-signal-status]')
  const receipt = signalSection.querySelector('[data-process-signal-receipt]')
  const values = receipt.querySelector('[data-process-signal-fields]')
  const currentURL = new URL(location.href)
  let controller
  const formatTime = new Intl.DateTimeFormat('zh-CN', { dateStyle: 'medium', timeStyle: 'medium', timeZone: 'UTC' })
  const dateValue = value => value ? formatTime.format(new Date(value)) : '尚未发生'

  function showReceipt(data, focus) {
    values.replaceChildren()
    const entries = [
      ['回执号', data.receipt_id], ['原事件号', data.event_id], ['关联键', data.correlation_key], ['状态', data.outcome],
      ['接收 UTC', dateValue(data.received_at)], ['匹配 UTC', dateValue(data.matched_at)], ['消费 UTC', dateValue(data.consumed_at)],
    ]
    for (const [name, value] of entries) {
      const group = document.createElement('div')
      const term = document.createElement('dt')
      const description = document.createElement('dd')
      term.textContent = name
      description.textContent = value
      group.append(term, description)
      values.append(group)
    }
    receipt.hidden = false
    if (focus) receipt.querySelector('h3').focus({ preventScroll: true })
  }

  async function readSignal(focus = true) {
    controller?.abort()
    controller = new AbortController()
    const { signal } = controller
    receipt.hidden = true
    notice.hidden = false
    const event = form.elements.event.value.trim()
    const correlation = form.elements.correlation.value.trim()
    const page = new URL(location.href)
    if (event) page.searchParams.set('event', event)
    else page.searchParams.delete('event')
    if (correlation) page.searchParams.set('correlation', correlation)
    else page.searchParams.delete('correlation')
    history.replaceState(null, '', page)
    let matches = 0
    for (const row of signalSection.querySelectorAll('[data-correlation]')) {
      row.hidden = Boolean(correlation && row.dataset.correlation !== correlation)
      if (!row.hidden) matches++
    }
    if (!event) {
      notice.textContent = `本实例已显示的记录中有 ${matches} 条匹配。`
      return
    }
    notice.textContent = '正在读取信号回执…'
    try {
      const url = new URL(form.action)
      url.searchParams.set('event', event)
      const response = await fetch(url, { signal, cache: 'no-store' })
      if (response.status === 404) {
        notice.textContent = '此实例没有该事件的可见回执。'
        return
      }
      if (!response.ok) throw new Error('receipt unavailable')
      const data = await response.json()
      if (signal.aborted) return
      if (correlation && data.correlation_key !== correlation) {
        notice.textContent = '回执的关联键与筛选值不符。'
        return
      }
      notice.hidden = true
      showReceipt(data, focus)
    } catch {
      if (!signal.aborted) notice.textContent = '暂时无法读取回执，请重试。'
    }
  }

  form.addEventListener('submit', event => {
    event.preventDefault()
    readSignal()
  })
  for (const link of signalSection.querySelectorAll('[data-process-signal-event]')) {
    link.addEventListener('click', event => {
      event.preventDefault()
      form.elements.event.value = link.dataset.processSignalEvent
      readSignal()
    })
  }
  form.elements.event.value = currentURL.searchParams.get('event') || ''
  form.elements.correlation.value = currentURL.searchParams.get('correlation') || ''
  if (form.elements.event.value || form.elements.correlation.value) readSignal(!currentURL.hash.startsWith('#graph-'))
}

const processDeadlines = document.querySelectorAll('[data-process-countdown]')
if (processDeadlines.length) {
  function updateProcessDeadlines() {
    const now = Date.now()
    for (const deadline of processDeadlines) {
      const remaining = Math.max(0, Math.ceil((Date.parse(deadline.dataset.processCountdown) - now) / 1000))
      const hours = Math.floor(remaining / 3600)
      const minutes = String(Math.floor((remaining % 3600) / 60)).padStart(2, '0')
      const seconds = String(remaining % 60).padStart(2, '0')
      deadline.textContent = remaining ? `剩余 ${hours}:${minutes}:${seconds}` : '截止时间已过'
    }
  }
  updateProcessDeadlines()
  window.setInterval(updateProcessDeadlines, 1000)
}

const editor = document.querySelector('[data-editor]')
if (editor) {
  const source = editor.querySelector('[data-source]')
  const form = source.form
  const preview = document.querySelector('[data-editor-preview]')
  const message = editor.querySelector('[data-editor-message]')
  const graphEditor = editor.querySelector('[data-graph-editor]')
  const workflowKey = editor.querySelector('[data-workflow-key]')
  const nodeList = editor.querySelector('[data-node-list]')
  const nodeKey = editor.querySelector('[data-node-key]')
  const task = editor.querySelector('[data-node-task]')
  const queue = editor.querySelector('[data-node-queue]')
  const timeout = editor.querySelector('[data-node-timeout]')
  const depends = editor.querySelector('[data-depends]')
  const maxBytes = 1024 * 1024
  let selectedKey = location.hash.startsWith('#graph-') ? location.hash.slice(7) : ''

  function readDefinition() {
    if (!source.value.trim()) return { key: '', nodes: [] }
    const definition = JSON.parse(source.value)
    if (typeof definition?.key !== 'string' || !Array.isArray(definition?.nodes) ||
        definition.nodes.some(node => typeof node?.key !== 'string' || (node.depends_on && !Array.isArray(node.depends_on)))) {
      throw new Error('定义须包含工作流键和节点数组。')
    }
    return definition
  }

  function fillNode(definition, selected) {
    const node = definition.nodes[selected]
    workflowKey.value = definition.key
    nodeKey.value = node?.key ?? ''
    task.value = node?.task ?? ''
    queue.value = node?.queue ?? 'default'
    timeout.value = node?.timeout_seconds ?? 60
    const edges = new Map((node?.depends_on ?? []).map(edge => [edge.node, edge]))
    const options = []
    for (const [index, dependency] of definition.nodes.entries()) {
      if (index === selected) continue
      const edge = edges.get(dependency.key)
      const caption = edge?.branch ?? edge?.when
      options.push(new Option(caption ? `${dependency.key} · ${caption}` : dependency.key, dependency.key, false, Boolean(edge)))
    }
    depends.replaceChildren(...options)
  }

  function chooseNode(definition, selected) {
    selectedKey = definition.nodes[selected]?.key ?? ''
    nodeList.value = String(selected)
    fillNode(definition, selected)
    preview?.dispatchEvent(new CustomEvent('editor-node-selected', { detail: selectedKey }))
  }

  function refresh(preferredKey = selectedKey) {
    try {
      const definition = readDefinition()
      nodeList.replaceChildren(new Option('新增节点', '-1'), ...definition.nodes.map((node, index) => new Option(node.key, String(index))))
      chooseNode(definition, definition.nodes.findIndex(node => node.key === preferredKey))
      graphEditor.hidden = false
    } catch {
      graphEditor.hidden = true
    }
  }

  source.addEventListener('change', () => refresh())
  nodeList.addEventListener('change', () => chooseNode(readDefinition(), Number(nodeList.value)))
  preview?.addEventListener('preview-node-selected', event => refresh(event.detail))
  form.addEventListener('submit', event => {
    const base = form.getAttribute('action').split('#')[0]
    form.setAttribute('action', event.submitter?.value === 'validate' && selectedKey
      ? base + '#graph-' + selectedKey : base)
  })
  editor.querySelector('[data-import]').addEventListener('change', async event => {
    const file = event.target.files[0]
    if (!file) return
    if (file.size > maxBytes) {
      message.textContent = '定义文件不能超过 1 MiB。'
      return
    }
    try {
      source.value = await file.text()
      refresh('')
      message.textContent = '定义已导入，请提交校验。'
    } catch {
      message.textContent = '无法读取定义文件。'
    }
  })

  editor.querySelector('[data-download]').addEventListener('click', () => {
    try {
      const definition = readDefinition()
      if (!source.value.trim()) throw new Error('请先创建或导入定义。')
      const file = new Blob([source.value], { type: 'application/json' })
      const url = URL.createObjectURL(file)
      const link = document.createElement('a')
      link.href = url
      link.download = /^[a-z][a-z0-9_-]{0,63}$/.test(definition.key) ? `${definition.key}.json` : 'workflow.json'
      link.click()
      setTimeout(() => URL.revokeObjectURL(url), 1000)
    } catch (error) {
      message.textContent = error.message
    }
  })

  editor.querySelector('[data-apply-node]').addEventListener('click', () => {
    try {
      const definition = readDefinition()
      const selected = Number(nodeList.value)
      const old = definition.nodes[selected]
      const key = nodeKey.value.trim()
      const identifiers = [workflowKey.value.trim(), key, task.value.trim(), queue.value.trim()]
      const seconds = Number(timeout.value)
      if (identifiers.some(value => !/^[a-z][a-z0-9_-]{0,63}$/.test(value)) || !Number.isInteger(seconds) || seconds < 1) {
        throw new Error('请输入有效的工作流键、节点键、任务类型、队列和超时秒数。')
      }
      if (definition.nodes.some((node, index) => node.key === key && selected !== index)) {
        throw new Error('节点键已存在。')
      }
      const edges = new Map((old?.depends_on ?? []).map(edge => [edge.node, edge]))
      const node = { retry: { max_attempts: 1 }, effect: 'none', ...old,
        key, task: identifiers[2], queue: identifiers[3], timeout_seconds: seconds,
        depends_on: Array.from(depends.selectedOptions, option => edges.get(option.value) ?? { node: option.value, when: 'succeeded' }) }
      definition.key = identifiers[0]
      if (old) {
        definition.nodes[selected] = node
        for (const next of definition.nodes) {
          for (const edge of next.depends_on ?? []) if (edge.node === old.key) edge.node = key
          for (const input of Object.values(next.input ?? {})) if (input.node === old.key) input.node = key
        }
      } else {
        definition.nodes.push(node)
      }
      source.value = JSON.stringify(definition, null, 2)
      refresh(key)
      message.textContent = '定义已更新，请校验并预览。'
    } catch (error) {
      message.textContent = error.message
    }
  })
  refresh()
}

function openLinkedRunNode() {
  if (!location.hash.startsWith('#node-')) return
  const node = document.getElementById(location.hash.slice(1))
  if (!(node instanceof HTMLDetailsElement)) return
  node.open = true
  node.querySelector(':scope > summary')?.focus({ preventScroll: true })
}
window.addEventListener('hashchange', openLinkedRunNode)
openLinkedRunNode()

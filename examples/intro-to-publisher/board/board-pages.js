// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// The board's own pages, beside the framed Publisher page:
//   - How it works: five boxes from the raw data files to the app, filled from the person's own
//     package, read from the data up or from the app down.
//   - Malloy and SQL: one query as Malloy (editable), as the SQL Publisher writes from it, and as
//     the answer. From the progress file's `query`, or a first query on the model.
//   - How an agent answers: the progress file's `trace`, one step at a time.
//   - All steps: every task, its goal, and each page the agent showed in it.
// Each page reads only Publisher's REST routes and the progress file. It fills itself when it is
// opened, and again when what it shows changes.

import { TOUR } from './board-steps.js'
import { $, consoleUrl, ctx, getJson, h, pkgApi, postJson, str } from './board-util.js'

const ROW_LIMIT = 20
const fmt = (n) => (typeof n === 'number' ? n.toLocaleString(undefined, { maximumFractionDigits: 2 }) : String(n))
const plural = (n, one, many = `${one}s`) => `${fmt(n)} ${n === 1 ? one : many}`
const encodePath = (p) => String(p).split('/').map(encodeURIComponent).join('/')

/** Wired by board.js: open a Publisher page in the frame, or another board page. */
let nav = { openInFrame: () => {}, openPage: () => {} }
export function connectPages(handlers) { nav = handlers }

function frameLink(url, text, cls = 'link') {
  return h('a', {
    class: cls, href: url, text,
    onclick: (e) => { if (e.metaKey || e.ctrlKey || e.shiftKey) return; e.preventDefault(); nav.openInFrame(url) },
  })
}
const pageLink = (page, text) => h('a', {
  class: 'link', href: `#${page}`, text,
  onclick: (e) => { e.preventDefault(); nav.openPage(page) },
})

// ---- the package, read once and again after each save ----

let pkgCache = null
export function forgetPackage() { pkgCache = null }

/** The package as the board needs it: data files, the model in front, its sources, reports and
 *  whether the package has an app. */
function loadPackage(preferredModel) {
  if (pkgCache && pkgCache.preferred === preferredModel) return pkgCache.promise
  const promise = (async () => {
    const [models, databases, reports, app] = await Promise.all([
      getJson(`${pkgApi}/models`), getJson(`${pkgApi}/databases`), getJson(`${pkgApi}/reports`),
      fetch(consoleUrl.app(), { method: 'HEAD', credentials: 'include', cache: 'no-store' })
        .then((r) => r.ok && (r.headers.get('content-type') || '').includes('html')).catch(() => false),
    ])
    const paths = (Array.isArray(models) ? models : []).filter((m) => !m.isHidden).map((m) => m.path)
    const model = [preferredModel, 'index.malloy', paths[0]].find((p) => p && paths.includes(p)) || preferredModel || null
    const page = model ? await getJson(`${pkgApi}/models/${encodePath(model)}`) : null
    const sources = []
    for (const raw of page?.sourceInfos || []) {
      let info
      try { info = typeof raw === 'string' ? JSON.parse(raw) : raw } catch { continue }
      const fields = info?.schema?.fields || []
      sources.push({
        name: info.name,
        dimensions: fields.filter((f) => f.kind === 'dimension').map((f) => f.name),
        measures: fields.filter((f) => f.kind === 'measure').map((f) => f.name),
        joins: fields.filter((f) => f.kind === 'join').map((f) => f.name),
      })
    }
    return {
      model, modelLoaded: !!page, sources,
      files: (Array.isArray(databases) ? databases : []).map((d) => ({ path: d.path, rows: d.info?.rowCount })),
      reports: (Array.isArray(reports) ? reports : []).map((r) => r.path).filter(Boolean),
      app,
    }
  })()
  pkgCache = { preferred: preferredModel, promise }
  return promise
}

// ---- run ----

const modelApi = (model) => `${pkgApi}/models/${encodePath(model)}`

/** One Malloy result cell as a plain value; a record by its schema's field names. */
function cellValue(c, type) {
  switch (c?.kind) {
    case 'string_cell': return c.string_value
    case 'number_cell': return c.number_value ?? Number(c.string_value)
    case 'boolean_cell': return c.boolean_value
    case 'date_cell': return c.date_value
    case 'timestamp_cell': return c.timestamp_value
    case 'json_cell': return c.json_value
    case 'sql_native_cell': return c.sql_native_value
    case 'record_cell': return recordValue(c, type?.fields || [])
    case 'array_cell': return (c.array_value || []).map((v) => cellValue(v, type?.element_type))
    default: return null
  }
}
function recordValue(c, fields) {
  const row = {}
  ;(c.record_value || []).forEach((v, i) => { row[fields[i]?.name ?? `column ${i + 1}`] = cellValue(v, fields[i]?.type) })
  return row
}

/**
 * Runs `malloy` once and answers the SQL it ran and its rows, or the problems that stopped it.
 * The SQL is the run's own, read from its full result (a compact one carries none): it has the
 * source's access rules in it, which the compile route's SQL leaves out, so it is the query the
 * data actually answered.
 */
async function run(model, malloy) {
  const r = await postJson(`${modelApi(model)}/query`, { query: malloy })
  if (r.ok && typeof r.body?.result === 'string') {
    let result
    try { result = JSON.parse(r.body.result) } catch { return { error: 'The answer could not be read.' } }
    const fields = result?.schema?.fields || []
    const data = result?.data
    const rows = data?.kind === 'array_cell' ? data.array_value.map((c) => recordValue(c, fields))
      : data?.kind === 'record_cell' ? [recordValue(data, fields)] : []
    return { sql: typeof result?.sql === 'string' ? result.sql.trim() : '', rows }
  }
  const problems = (r.body?.problems || []).filter((p) => p?.severity === 'error').map((p) => p.message)
  if (problems.length) return { problems }
  return { error: r.body?.message || (r.status ? `Publisher answered ${r.status}.` : 'Publisher did not answer.') }
}

function cell(v) {
  if (v === null || v === undefined) return h('td', { class: 'none', text: 'none' })
  if (typeof v === 'number') return h('td', { class: 'num', text: fmt(v) })
  if (typeof v === 'object') return h('td', { text: JSON.stringify(v).slice(0, 120) })
  return h('td', { text: String(v) })
}

function table(rows) {
  if (!Array.isArray(rows) || !rows.length) return h('p', { class: 'mute', text: 'The query ran and found no rows.' })
  const shown = rows.slice(0, ROW_LIMIT)
  const cols = [...new Set(shown.flatMap((r) => Object.keys(r || {})))]
  return h('div', { class: 'answer-table' },
    h('table', {},
      h('thead', {}, h('tr', {}, cols.map((c) => h('th', { text: c })))),
      h('tbody', {}, shown.map((r) => h('tr', {}, cols.map((c) => cell(r?.[c])))))),
    rows.length > ROW_LIMIT ? h('p', { class: 'mute', text: `The first ${ROW_LIMIT} of ${fmt(rows.length)} rows.` }) : null)
}

const problemsBox = (problems) => h('div', { class: 'problems', role: 'alert' },
  h('strong', { text: 'Publisher could not turn this Malloy into SQL:' }),
  h('ul', {}, problems.map((m) => h('li', { text: m }))))

// ---- How it works ----

const DIRECTION_KEY = 'tour-board:direction'
let direction = (() => {
  const q = new URLSearchParams(location.search).get('from')
  if (q === 'app' || q === 'data') return q
  try { return localStorage.getItem(DIRECTION_KEY) === 'app' ? 'app' : 'data' } catch { return 'data' }
})()

export async function renderHowItWorks(progress) {
  const root = $('page-how-it-works')
  const preferred = str(progress?.query?.model) || null
  if (!root.childElementCount) root.append(h('p', { class: 'mute', text: 'Reading your package…' }))
  const p = await loadPackage(preferred)
  const rows = p.files.reduce((n, f) => n + (typeof f.rows === 'number' ? f.rows : 0), 0)
  const count = (k) => p.sources.reduce((n, s) => n + s[k].length, 0)
  const [dims, measures, joins] = [count('dimensions'), count('measures'), count('joins')]
  const fileWords = p.files.length ? `${plural(p.files.length, 'file')}${rows ? `, ${fmt(rows)} rows` : ''}` : 'no data files yet'
  const modelWords = `${plural(dims, 'dimension')}, ${plural(measures, 'measure')}, ${plural(joins, 'join')}`
  const appWords = [p.app ? 'an app' : null, p.reports.length ? plural(p.reports.length, 'report') : null].filter(Boolean).join(' and ')

  const boxes = [
    {
      title: 'Raw data',
      up: p.files.length ? `${fileWords}, as they arrived.` : 'No data files yet.',
      down: p.files.length ? `Each name comes down to columns in ${fileWords}.` : 'No data files yet.',
      links: [frameLink(consoleUrl.package(), 'See the files'), ...p.files.slice(0, 4).map((f) => h('span', { class: 'chip', text: f.path.replace(/^data\//, '') }))],
    },
    {
      title: 'Model',
      up: !p.modelLoaded ? 'The model did not load. See the red banner.'
        : `${plural(p.sources.length, 'source')} name what the columns mean: ${modelWords}.`,
      down: !p.modelLoaded ? 'The model did not load. See the red banner.'
        : `Those names are defined once, in the model: ${modelWords}.`,
      links: p.sources.map((s) => frameLink(consoleUrl.model(p.model, s.name), s.name, 'chip link')),
      note: 'A dimension is something to group or filter by. A measure is a number worked out over many rows. A join links two tables.',
    },
    {
      title: 'Query in Malloy',
      up: 'A question, asked in a few lines by the model\'s names.',
      down: 'The question is a few lines of Malloy that use those names.',
      links: [pageLink('query', 'See one, and edit it')],
    },
    {
      title: 'SQL and answer',
      up: 'Publisher writes the SQL, runs it on the data, and sends back rows.',
      down: 'Publisher wrote the SQL for it, ran it, and sent back rows.',
      links: [pageLink('query', 'See the SQL and the rows')],
    },
    {
      title: 'Report or data app',
      up: appWords ? `Pages built on those queries: ${appWords}.` : 'No app or report yet.',
      down: appWords ? 'Start at a tile in the app: each chart asks the model one question.' : 'No app or report yet.',
      links: [p.app ? frameLink(consoleUrl.app(), 'Open the app') : null,
        ...p.reports.map((r) => frameLink(consoleUrl.report(r), r.replace(/\.malloy$/, ''), 'chip link'))],
    },
  ]

  const fromApp = direction === 'app'
  const order = fromApp ? [...boxes.keys()].reverse() : [...boxes.keys()]
  const items = []
  boxes.forEach((b, i) => {
    if (i) items.push(h('li', { class: 'arrow', 'aria-hidden': 'true', text: fromApp ? '←' : '→' }))
    const n = order.indexOf(i) + 1
    items.push(h('li', { class: `box${n === 1 ? ' is-start' : ''}` },
      h('div', { class: 'box-head' }, h('span', { class: 'num', text: String(n) }), h('h3', { text: b.title })),
      h('p', { text: fromApp ? b.down : b.up }),
      b.links.filter(Boolean).length ? h('div', { class: 'box-links' }, b.links.filter(Boolean)) : null,
      b.note ? h('p', { class: 'box-note', text: b.note }) : null))
  })
  const switchBtn = (value, text) => h('button', {
    type: 'button', 'aria-pressed': String(direction === value), text,
    onclick: () => { direction = value; try { localStorage.setItem(DIRECTION_KEY, value) } catch {} ; renderHowItWorks(progress) },
  })
  root.replaceChildren(
    h('div', { class: 'page-head' },
      h('h2', { text: 'How it works' }),
      h('div', { class: 'switch', role: 'group', 'aria-label': 'Read it' },
        switchBtn('data', 'From the data up'), switchBtn('app', 'From the app down'))),
    h('p', { class: 'lede', text: fromApp
      ? 'Read right to left: from a chart in the app back down to the raw files. The links open the real pages.'
      : 'Read left to right: from the raw files up to the app. The links open the real pages.' }),
    h('ol', { class: `flow${fromApp ? ' is-reversed' : ''}` }, items))
}

// ---- Malloy and SQL: the query card ----

const qs = { key: null, title: '', model: null, malloy: '', original: '', seeded: false, runId: 0 }

/** The query to show: the progress file's, or a first query on the model. */
async function querySpec(progress) {
  const q = progress?.query
  if (q && str(q.malloy)) {
    return { key: `file\n${q.rev ?? ''}\n${q.malloy}\n${q.model ?? ''}`, title: str(q.title), model: str(q.model) || null, malloy: q.malloy }
  }
  const p = await loadPackage(null)
  const s = [...p.sources].sort((a, b) => (b.joins.length + b.measures.length) - (a.joins.length + a.measures.length))[0]
  if (!s || !s.measures.length) return { key: 'none', title: '', model: p.model, malloy: '' }
  const malloy = `run: ${s.name} -> {\n  aggregate: ${s.measures.slice(0, 2).join(', ')}\n}`
  return { key: `seed\n${p.model}\n${malloy}`, title: '', model: p.model, malloy, seeded: true }
}

export async function renderQuery(progress, { force = false } = {}) {
  const root = $('page-query')
  const spec = await querySpec(progress)
  if (!force && spec.key === qs.key && root.childElementCount) return
  Object.assign(qs, spec, { original: spec.malloy, seeded: !!spec.seeded })
  if (!qs.model) qs.model = (await loadPackage(null)).model || 'index.malloy'
  if (!spec.malloy) {
    root.replaceChildren(h('h2', { text: 'Malloy and SQL' }),
      h('p', { class: 'lede', text: 'Your model has no measure to query yet. Once the agent builds one, a query appears here.' }))
    return
  }
  const editor = h('textarea', { class: 'malloy', spellcheck: 'false', 'aria-label': 'Malloy query', rows: '9' })
  editor.value = qs.malloy
  const sqlPane = h('pre', { class: 'sql' })
  const answerPane = h('div', { class: 'answer' })
  const problems = h('div', { class: 'problems-slot' })
  const reset = h('button', { type: 'button', class: 'quiet', text: 'Undo my changes', hidden: true,
    onclick: () => { editor.value = qs.original; reset.hidden = true; go() } })
  const go = async () => {
    const id = ++qs.runId
    const malloy = editor.value
    qs.malloy = malloy
    problems.replaceChildren()
    sqlPane.textContent = 'Running it on the data…'
    answerPane.replaceChildren(h('p', { class: 'mute', text: 'Running it on the data…' }))
    const r = await run(qs.model, malloy)
    if (id !== qs.runId) return
    if (r.problems) {
      problems.replaceChildren(problemsBox(r.problems))
      sqlPane.textContent = 'No SQL: fix the Malloy first.'
      answerPane.replaceChildren(h('p', { class: 'mute', text: 'No answer: the query did not compile.' }))
      return
    }
    if (r.error) {
      sqlPane.textContent = 'No SQL: the query did not run.'
      answerPane.replaceChildren(h('div', { class: 'problems', role: 'alert' },
        h('strong', { text: 'The query did not run:' }), h('p', { text: r.error })))
      return
    }
    sqlPane.textContent = r.sql || 'Publisher sent no SQL for this query.'
    answerPane.replaceChildren(table(r.rows))
  }
  editor.addEventListener('input', () => { reset.hidden = editor.value === qs.original })
  editor.addEventListener('keydown', (e) => { if (e.key === 'Enter' && (e.metaKey || e.ctrlKey)) { e.preventDefault(); go() } })
  root.replaceChildren(
    h('div', { class: 'page-head' }, h('h2', { text: qs.title || (qs.seeded ? 'A first query on your model' : 'A query on your model') })),
    h('p', { class: 'lede', text: 'One question three ways: the Malloy the agent wrote, the SQL Publisher writes from it, and the rows the data gives back. Change the Malloy and press Run to try your own.' }),
    h('div', { class: 'panes' },
      h('div', { class: 'pane' },
        h('div', { class: 'pane-head' }, h('strong', { text: 'Malloy' }), h('span', { class: 'mute', text: `asks ${qs.model}` })),
        editor,
        h('div', { class: 'pane-actions' },
          h('button', { type: 'button', class: 'run', text: 'Run', title: 'Run (Cmd or Ctrl + Enter)', onclick: go }), reset),
        problems),
      h('div', { class: 'pane' },
        h('div', { class: 'pane-head' }, h('strong', { text: 'SQL' }), h('span', { class: 'mute', text: 'written by Publisher' })),
        sqlPane),
      h('div', { class: 'pane' },
        h('div', { class: 'pane-head' }, h('strong', { text: 'Answer' }), h('span', { class: 'mute', text: `up to ${ROW_LIMIT} rows` })),
        answerPane)))
  go()
}

// ---- How an agent answers ----

const KIND_WORDS = {
  source: 'a source (one table, as the model describes it)',
  dimension: 'a dimension (something to group or filter by)',
  measure: 'a measure (a number worked out over many rows)',
  view: 'a view (a saved query)',
  join: 'a join (a link to another table)',
  dimensional_value: 'a value in the data',
  value: 'a value in the data',
}
const TARGET_WORDS = { dimensional_value: 'value' }

let traceKey = null
let revealTimer = null

export function hasTrace(progress) {
  const t = progress?.trace
  return !!(t && typeof t === 'object' && (str(t.question) || str(t.malloy)))
}

export async function renderTrace(progress, { replay = false } = {}) {
  const root = $('page-trace')
  const t = progress?.trace
  if (!hasTrace(progress)) {
    root.replaceChildren(h('h2', { text: 'How an agent answers' }),
      h('p', { class: 'lede', text: 'When the agent answers a question in step 4, each step it took shows here.' }))
    traceKey = null
    return
  }
  const key = JSON.stringify([t.rev ?? null, t.question, t.malloy, t.answer, t.targets, t.matches])
  if (key === traceKey && !replay) return
  traceKey = key
  const model = str(t.model) || str(progress?.query?.model) || (await loadPackage(null)).model || 'index.malloy'
  const targets = Array.isArray(t.targets) ? t.targets : []
  const matches = Array.isArray(t.matches) ? t.matches : []
  const sqlPane = h('pre', { class: 'sql', text: str(t.malloy) ? 'Running it on the data…' : 'No query was recorded.' })
  const rowsSlot = h('div', {})

  const step = (title, ...body) => h('li', { class: 'tstep' }, h('h3', { text: title }), ...body)
  const steps = [
    step('The question', h('p', { class: 'question', text: str(t.question) || '(not recorded)' })),
    step('What it searched your model for', targets.length
      ? h('ul', { class: 'chips' }, targets.map((x) => h('li', { class: 'chip' },
        h('span', { class: 'mute', text: `${TARGET_WORDS[x?.type] || str(x?.type) || 'anything'}: ` }),
        str(x?.text) || '(every one)',
        Array.isArray(x?.values) && x.values.length ? h('span', { class: 'mute', text: ` = ${x.values.join(', ')}` }) : null)))
      : h('p', { class: 'mute', text: 'Not recorded.' })),
    step('What it found', matches.length
      ? h('ul', { class: 'matches' }, matches.map((m) => {
        const name = str(m?.name)
        const src = str(m?.source)
        const label = src && name && src !== name ? `${src}.${name}` : name || src
        const nameEl = src ? frameLink(consoleUrl.model(model, src), label, 'link code') : h('code', { text: label })
        return h('li', {},
          nameEl, h('span', { class: 'mute', text: `, ${KIND_WORDS[str(m?.kind)] || str(m?.kind) || 'a field'}` }),
          str(m?.value) ? h('p', { text: `Holds the value ${m.value}.` }) : null,
          str(m?.doc) ? h('p', { class: 'doc', text: m.doc }) : null)
      }))
      : h('p', { class: 'mute', text: 'Not recorded.' })),
    step('The query it wrote, in Malloy', h('pre', { class: 'malloy-read', text: str(t.malloy) || 'Not recorded.' })),
    step('The SQL Publisher ran for it', sqlPane),
    step('The answer', str(t.answer) ? h('p', { class: 'answer-line', text: t.answer }) : null, rowsSlot),
  ]
  root.replaceChildren(
    h('div', { class: 'page-head' }, h('h2', { text: 'How an agent answers' }),
      h('button', { type: 'button', class: 'quiet', text: 'Play again', onclick: () => renderTrace(progress, { replay: true }) })),
    h('p', { class: 'lede', text: 'The agent never sees the raw tables first. It searches the model for the names a question needs, writes a query with them, and Publisher turns that into SQL.' }),
    h('ol', { class: 'trace' }, steps))

  clearInterval(revealTimer)
  let shown = 0
  const reveal = () => {
    if (shown < steps.length) steps[shown++].classList.add('is-shown')
    if (shown >= steps.length) clearInterval(revealTimer)
  }
  reveal()
  revealTimer = setInterval(reveal, 900)

  if (str(t.malloy)) {
    const r = await run(model, t.malloy)
    if (key !== traceKey) return
    if (r.problems) { sqlPane.replaceWith(problemsBox(r.problems)); return }
    if (r.error) {
      sqlPane.textContent = 'No SQL: the query did not run here.'
      rowsSlot.replaceChildren(h('p', { class: 'mute', text: `The query did not run here: ${r.error}` }))
      return
    }
    sqlPane.textContent = r.sql || 'Publisher sent no SQL for this query.'
    rowsSlot.replaceChildren(table(r.rows))
  }
}

// ---- All steps: the overview ----

const pagesKey = `tour-board:pages:${ctx.environment}/${ctx.package}`

function seenPages() {
  try {
    const list = JSON.parse(localStorage.getItem(pagesKey) || '[]')
    return Array.isArray(list) ? list : []
  } catch { return [] }
}

/** Remember a page the agent showed, under the task it showed it in. */
export function recordShown(task, url, why) {
  const list = seenPages()
  const at = list.findIndex((p) => p.url === url && p.task === task)
  if (at >= 0) { if (why) list[at].why = why } else list.push({ task, url, why })
  try { localStorage.setItem(pagesKey, JSON.stringify(list.slice(-200))) } catch { /* storage full or off */ }
}

/** A name for a page the agent showed, from its address. */
function pageName(url) {
  let u
  try { u = new URL(url) } catch { return url }
  const parts = u.pathname.split('/').filter(Boolean).map(decodeURIComponent)
  const env = ctx.environment
  const pkg = ctx.package
  if (parts[0] === 'environments' && parts[1] === env && parts[2] === 'packages' && parts[3] === pkg) {
    return parts.length === 4 || parts[4] === 'index.html' ? 'Your app' : `Your app: ${parts.slice(4).join('/')}`
  }
  if (parts[0] === env && parts[1] === pkg) {
    if (parts.length === 2) return 'The package page'
    const file = parts.slice(2).join('/')
    const source = u.searchParams.get('source')
    if (source) return `The model page for ${source}`
    return file.endsWith('.malloy') ? `${file.replace(/\.malloy$/, '')}, in the Console` : file
  }
  return decodeURIComponent(u.pathname + u.search)
}

export function renderOverview(states) {
  const root = $('page-overview')
  const seen = seenPages()
  const known = new Set(TOUR.tasks.map((t) => t.id))
  const items = states.map((t) => {
    const pages = seen.filter((p) => p.task === t.id)
    return h('li', { class: `ov-task is-${t.state}` },
      h('span', { class: 'dot', 'aria-hidden': 'true', text: t.state === 'done' ? '✓' : String(t.number) }),
      h('div', {},
        h('h3', { text: t.title }),
        h('p', { class: 'goal', text: t.goal || '' }),
        pages.length ? h('ul', { class: 'ov-pages' }, pages.map((p) => h('li', {},
          frameLink(p.url, pageName(p.url)),
          p.why ? h('span', { class: 'mute why', text: p.why }) : null))) : null))
  })
  const loose = seen.filter((p) => !known.has(p.task))
  root.replaceChildren(h('div', {},
    h('div', { class: 'page-head' }, h('h2', { text: 'All steps' })),
    h('p', { class: 'lede', text: 'Every step, and each page shown in it. Click one to open it again.' }),
    h('ol', { class: 'overview' }, items),
    loose.length ? h('div', { class: 'ov-loose' }, h('h3', { text: 'Other pages shown' }),
      h('ul', { class: 'ov-pages' }, loose.map((p) => h('li', {}, frameLink(p.url, pageName(p.url)), p.why ? h('span', { class: 'mute why', text: p.why }) : null)))) : null,
    h('p', { class: 'mute', text: 'Also on the board: ' }, pageLink('how-it-works', 'How it works'), ' and ', pageLink('query', 'Malloy and SQL'), '.')))
}

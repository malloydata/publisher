// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// The tour board. It shows these, from board-steps.js and from Publisher:
//   1. The tour's tasks, each to do, now or done. The skill writes the progress file into public/;
//      Publisher's own model, reports and build plan can also mark a task done.
//   2. "Your model so far": an "Open your app" button once public/index.html answers, then each
//      published source as its name, one line, and its measures' numbers as big tiles, read from
//      Publisher's model API. Everything else is under each source's Details. Nothing is graded:
//      there is no answer key, and the board expects no particular source, field or given name.
//   3. Once the model declares givens, a persona switcher over the personas the progress file
//      lists, so the numbers are asked as each person.
//   4. "How it's built", from the how-built task on, or once the person opens it: a picture of
//      data files -> joined sources -> published sources -> the app, each box a Console link,
//      read from Publisher's model, entities and databases APIs.
// Publisher reloads this page whenever a save to the package compiles, and whenever a file in
// public/ changes. A save that does not compile reloads nothing, so the page also polls
// GET /api/v0/status and shows the compile error from there.
//
// Every value from the server is set with textContent, never innerHTML.

import { TOUR } from './board-steps.js'

const P = window.Publisher
const ctx = {
  environment: P?.context?.environment || TOUR.environment,
  package: P?.context?.package || TOUR.package,
}
const pkgApi = `/api/v0/environments/${encodeURIComponent(ctx.environment)}/packages/${encodeURIComponent(ctx.package)}`

// ---- small helpers ----

function h(tag, props = {}, ...kids) {
  const el = document.createElement(tag)
  for (const [k, v] of Object.entries(props)) {
    if (v === null || v === undefined || v === false) continue
    if (k === 'text') el.textContent = v
    else if (k === 'class') el.className = v
    else if (k.startsWith('on')) el.addEventListener(k.slice(2), v)
    else el.setAttribute(k, v === true ? '' : v)
  }
  el.append(...kids.flat().filter((x) => x !== null && x !== undefined && x !== false))
  return el
}
// Group digits only from 10,000 up, so a season (2023) reads as a year.
const fmt = (v) => (typeof v === 'number' ? v.toLocaleString('en-US', { maximumFractionDigits: 2, useGrouping: Math.abs(v) >= 10000 }) : v === null || v === undefined ? 'null' : String(v))
const taskById = new Map(TOUR.tasks.map((t, i) => [t.id, { ...t, index: i }]))

async function getJson(url) {
  try {
    const res = await fetch(url, { credentials: 'include', cache: 'no-store' })
    return res.ok ? await res.json() : null
  } catch {
    return null
  }
}

/** The description of a field or source: its one-line #(doc), or a #|(doc) ... |# block. */
function docOf(annotations) {
  return (annotations || [])
    .map((a) => String(a.value || ''))
    .filter((v) => /^#\|?\(doc\)/.test(v))
    .map((v) => v.replace(/^#\|?\(doc\)/, '').replace(/\|#\s*$/, '').replace(/\s+/g, ' ').trim())
    .join(' ')
}

// ---- persona ----

// The personas come from the progress file; the agent writes them from the person's decisions.
// With none listed, the board asks with no givens.
const PERSONA_KEY = 'tour.persona'
const NOBODY = { label: 'No givens', givens: {} }
let personas = [NOBODY]
const pickedLabel = () => new URLSearchParams(location.search).get('persona') || localStorage.getItem(PERSONA_KEY)
/** The persona the person picked, else the first one the progress file lists. */
function currentPersona() {
  return personas.find((p) => p.label === pickedLabel()) || personas[0]
}
/** True when the person chose the current persona in the switcher or the address. */
const personaPicked = () => personas.some((p) => p.label === pickedLabel())

// ---- the published model ----

// The first model in TOUR.models that Publisher answers, with its published sources.
const modelP = (async () => {
  for (const path of TOUR.models) {
    try {
      const m = await P.model(path)
      const infos = (m.sourceInfos || []).map((raw) => (typeof raw === 'string' ? JSON.parse(raw) : raw))
      const givens = (m.givens || []).map((g) => g.name)
      return { path, infos, givens, names: new Set(infos.map((i) => i.name)) }
    } catch (err) {
      if (err.status !== 404) return { path, infos: [], givens: [], names: new Set(), error: err }
    }
  }
  return null
})()

const fieldsOf = (info) => info?.schema?.fields || []
const hasGivens = (model) => (model?.givens || []).length > 0

/** True while no published source or field has a description: the starter, or a first look. */
function isStarter(model) {
  if (!model || !model.infos.length) return true
  return model.infos.every((i) => !docOf(i.annotations) && fieldsOf(i).every((f) => !docOf(f.annotations)))
}

// ---- tasks: what Publisher can observe ----

async function observed(task, model) {
  const o = task.observe
  if (!o) return false
  if (o.modelLoaded) return !!model && !model.error
  if (o.givens) return hasGivens(model)
  if (o.file) {
    const res = await fetch(`./${o.file}`, { method: 'HEAD', credentials: 'include' }).catch(() => null)
    return !!res?.ok
  }
  if (o.buildPlan) {
    try {
      const plan = await P.packageResource('build-plan')
      const list = plan?.sources || plan?.entries || plan?.builds || plan?.items || []
      return Array.isArray(list) && list.length > 0
    } catch {
      return false
    }
  }
  return false
}

/** Each task's state, 'todo' | 'now' | 'done'. */
async function taskStates(model, progress) {
  const done = new Set((progress?.done || []).filter((id) => taskById.has(id)))
  const current = taskById.has(progress?.current) ? progress.current : null
  const seen = await Promise.all(TOUR.tasks.map((t) => observed(t, model)))
  // What Publisher shows marks a task done, except the task the tour says it is in.
  seen.forEach((yes, i) => { if (yes && TOUR.tasks[i].id !== current) done.add(TOUR.tasks[i].id) })
  // A task done, or current, means every task before it is done.
  let furthest = -1
  for (const id of done) furthest = Math.max(furthest, taskById.get(id).index)
  if (current) furthest = Math.max(furthest, taskById.get(current).index - 1)
  for (let i = 0; i <= furthest; i++) if (TOUR.tasks[i].id !== current) done.add(TOUR.tasks[i].id)
  const now = current && !done.has(current) ? current : progress ? null : TOUR.tasks.find((t) => !done.has(t.id))?.id
  return TOUR.tasks.map((t) => ({ ...t, state: done.has(t.id) ? 'done' : t.id === now ? 'now' : 'todo' }))
}

const STATE_WORD = { todo: 'To do', now: 'Now', done: 'Done' }

async function renderTasks(model, progress) {
  const states = await taskStates(model, progress)
  document.getElementById('tasks').replaceChildren(h('ol', { class: 'tasks' }, states.map((t) => h('li', { class: `task is-${t.state}`, 'data-task': t.id },
    h('span', { class: 'task-mark', 'aria-hidden': 'true' }),
    h('span', { class: 'task-title', text: t.title }),
    h('span', { class: 'task-state', text: STATE_WORD[t.state] }),
    t.state === 'now' && progress?.note ? h('p', { class: 'task-note', text: progress.note }) : null))))
  document.getElementById('progress-note').textContent = progress
    ? 'The tour updates this list as it goes.'
    : `No ${TOUR.progressFile} yet: tasks are marked from what Publisher shows.`
  return states
}

// ---- how a query was answered ----

/** A short word for where an answer came from: "Live", or the kind of stored table. */
function answeredFrom(meta) {
  const kind = meta?.path?.servedBy?.kind
  if (meta?.servedFrom === 'database') return kind === 'rollup' ? 'Stored rollup' : 'Stored table'
  if (meta?.servedFrom === 'storage') return 'Stored files'
  if (meta?.servedFrom === 'extract') return 'Extract'
  if (meta?.servedFrom === 'live_fallback') return 'Live, a stored read failed'
  return 'Live'
}

/** The full sentence, for Details: where it came from, why a stored table was skipped, how long. */
function howAnswered(meta, roundTripMs) {
  const skip = (meta?.path?.considered || []).find((c) => c.reason)
  const why = !meta?.servedFrom && skip ? ` A stored table was skipped: ${skip.reason}.` : ''
  const ms = meta?.executionTimeMs ?? null
  return `${answeredFrom(meta)}: ${ms === null ? '?' : ms} ms on the server, ${roundTripMs} ms round trip.${why}`
}

/** One plain sentence for a failed query, never a stack trace. */
function explain(err) {
  if (err?.status === 403) return 'The source refused the query for this persona (403).'
  const first = err?.response?.problems?.[0]?.message || err?.response?.message || err?.message || 'The query failed.'
  return `The query did not run: ${String(first).split('\n')[0].replace(/^Publisher\.query: /, '')}`
}

// ---- words and numbers for people who do not read Malloy ----

/** checklist_count -> "Checklists", birds_counted -> "Birds counted", feederwatch_all -> "Feederwatch all". */
function humanize(name) {
  let s = String(name)
  const counted = /_(count|cnt|n)$/i.test(s) || /^(n|num|count_of|number_of)_/i.test(s)
  s = s.replace(/_(count|cnt|n)$/i, '').replace(/^(n|num|count_of|number_of)_/i, '')
  s = s.replace(/([a-z0-9])([A-Z])/g, '$1 $2').replace(/[_\s]+/g, ' ').trim().toLowerCase()
  if (counted && !/s$/.test(s)) s += 's'
  return s.charAt(0).toUpperCase() + s.slice(1)
}

/** The first sentence of a description, at most about 90 characters, cut at a word. */
function firstSentence(doc, max = 90) {
  const m = doc.match(/^.+?[.!?](?=\s|$)/)
  let s = (m ? m[0] : doc).trim()
  if (s.length > max) s = `${s.slice(0, max).replace(/[\s,;:]+\S*$/, '')}…`
  return s
}

/** A number in a tile: 39.3M, 982K, 2,605, 40.0. The exact value goes in the tooltip. */
function compact(v) {
  if (typeof v !== 'number' || !Number.isFinite(v)) return v === null || v === undefined ? '–' : String(v)
  if (Math.abs(v) >= 10000) return v.toLocaleString('en-US', { notation: 'compact', maximumSignificantDigits: 3 })
  if (Number.isInteger(v)) return v.toLocaleString('en-US')
  return v.toLocaleString('en-US', { minimumFractionDigits: 1, maximumFractionDigits: Math.abs(v) < 1 ? 3 : 1 })
}

/** Each description of a source, field or join on its own: a source inherits its base's. */
const docsOf = (annotations) => (annotations || [])
  .map((a) => docOf([a]))
  .filter(Boolean)

// ---- "Your model so far" ----

function fieldItem(f) {
  const doc = docOf(f.annotations)
  return h('li', { class: 'field' },
    h('span', { class: 'field-name', text: humanize(f.name) }),
    h('span', { class: doc ? 'field-doc' : 'field-doc is-empty' },
      doc || 'No description yet.', ' ', h('code', { class: 'field-id', text: f.name })))
}

/** The source's tiles and their footer: one number, or up to tilesPerSource as big tiles. */
function drawTiles(tilesSlot, measures, row, how, foot) {
  const tiles = measures.slice(0, TOUR.tilesPerSource)
  const tip = (m) => `${fmt(row[m.name])}\n${docOf(m.annotations) || m.name}\n${how}`
  tilesSlot.replaceChildren(
    tiles.length === 1
      ? h('p', { class: 'one-number', title: tip(tiles[0]) },
        h('strong', { text: compact(row[tiles[0].name]) }), ` ${humanize(tiles[0].name).toLowerCase()}`)
      : h('div', { class: 'tiles' }, tiles.map((m) => h('div', { class: 'tile', title: tip(m) },
        h('span', { class: 'tile-label', text: humanize(m.name) }),
        h('span', { class: 'tile-value', text: compact(row[m.name]) })))),
    foot)
}

// The last numbers each source answered, so a source refused to a persona nobody picked keeps them.
const LAST_KEY = (source) => `tour.lastNumbers.${ctx.environment}.${ctx.package}.${source}`

/** "Locked for <persona>", or for the persona with no givens, "Locked: no one signed in". */
const lockedFor = (persona) => (persona === NOBODY ? 'Locked: no one signed in' : `Locked for ${persona.label}`)

/** Run the source's measures once, as the current persona, and fill its tiles and its Details. */
async function fillNumbers(model, info, tilesSlot, detailSlot, sendGivens) {
  const measures = fieldsOf(info).filter((f) => f.kind === 'measure').slice(0, TOUR.measuresPerSource)
  if (!measures.length) { tilesSlot.replaceChildren(); return }
  const query = `run: ${info.name} -> { aggregate: ${measures.map((m) => m.name).join(', ')} }`
  const persona = currentPersona()
  const opts = { meta: {} }
  if (sendGivens) opts.givens = persona.givens
  const t0 = performance.now()
  try {
    const rows = await P.query(model.path, query, opts)
    const row = rows[0] || {}
    const roundTrip = Math.round(performance.now() - t0)
    const how = howAnswered(opts.meta, roundTrip)
    const asWho = sendGivens ? ` Asked as ${persona.label}.` : ''
    drawTiles(tilesSlot, measures, row, how + asWho,
      h('p', { class: 'answered', title: how + asWho },
        h('span', { class: `pill${opts.meta?.servedFrom && opts.meta.servedFrom !== 'live_fallback' ? ' is-stored' : ''}`, text: answeredFrom(opts.meta) }),
        ` ${opts.meta?.executionTimeMs ?? roundTrip} ms`))
    try { localStorage.setItem(LAST_KEY(info.name), JSON.stringify({ row, as: sendGivens ? persona.label : null })) } catch { /* storage full or off */ }
    detailSlot.replaceChildren(
      h('h4', { text: 'Numbers' }),
      h('dl', { class: 'numbers' }, measures.flatMap((m) => [h('dt', { text: humanize(m.name) }), h('dd', { text: fmt(row[m.name]) })])),
      h('p', { class: 'foot', text: how + asWho }))
  } catch (err) {
    const locked = err?.status === 403
    detailSlot.replaceChildren(h('p', { class: 'foot', text: explain(err) + (sendGivens ? ` Sent givens ${JSON.stringify(persona.givens)} as ${persona.label}.` : '') }))
    if (locked && personaPicked()) {
      tilesSlot.replaceChildren(h('p', { class: 'locked', text: lockedFor(persona) }))
      return
    }
    if (!locked) {
      tilesSlot.replaceChildren(h('p', { class: 'muted small', text: explain(err) }))
      return
    }
    // Refused to a persona nobody picked: keep the last numbers, never a wall of locks.
    let last = null
    try { last = JSON.parse(localStorage.getItem(LAST_KEY(info.name)) || 'null') } catch { /* unreadable */ }
    const pick = personas.length > 1
      ? 'Pick a persona in “Ask as” to see these numbers.'
      : 'New numbers appear once the people who can ask are set.'
    if (!last?.row) { tilesSlot.replaceChildren(h('p', { class: 'muted small', text: pick })); return }
    const said = last.as ? `Last answered as ${last.as}.` : 'Last answered before the access rules.'
    drawTiles(tilesSlot, measures, last.row, `${said} ${pick}`, h('p', { class: 'answered', text: `${said} ${pick}` }))
  }
}

function sourceCard(model, info, sendGivens) {
  const fields = fieldsOf(info)
  const dims = fields.filter((f) => f.kind === 'dimension')
  const measures = fields.filter((f) => f.kind === 'measure')
  const joins = fields.filter((f) => f.kind === 'join')
  const views = fields.filter((f) => f.kind === 'view')
  const docs = docsOf(info.annotations)
  // A source's own description comes last; the ones before it are inherited from its base.
  const own = docs[docs.length - 1] || ''
  // A long list folds, so Details opens to the descriptions and the numbers first.
  const list = (label, items) => (items.length
    ? h('details', { class: 'group', open: items.length <= 8 },
      h('summary', { text: `${label} (${items.length})` }), h('ul', { class: 'fields' }, items.map(fieldItem)))
    : null)
  const tiles = h('div', { class: 'tiles-slot' }, measures.length ? h('div', { class: 'tiles is-loading' }, measures.slice(0, TOUR.tilesPerSource).map(() => h('div', { class: 'tile' }, h('span', { class: 'tile-label', text: ' ' }), h('span', { class: 'tile-value', text: '·' })))) : null)
  const numbers = h('div')
  fillNumbers(model, info, tiles, numbers, sendGivens)
  return h('article', { class: 'source', 'data-source': info.name },
    h('h3', { text: humanize(info.name) }),
    h('p', { class: own ? 'source-line' : 'source-line is-empty', text: own ? firstSentence(own) : 'No description yet.' }),
    tiles,
    h('details', { class: 'more' },
      h('summary', { text: 'Details' }),
      h('div', { class: 'more-body' },
        h('p', { class: 'small' }, h('code', { text: info.name })),
        ...docs.map((d) => h('p', { class: 'small', text: d })),
        numbers,
        list('Measures', measures),
        list('Dimensions', dims),
        list('Joins', joins),
        list('Views', views))))
}

/** "Open your app", once public/index.html answers. */
async function renderAppLink() {
  const slot = document.getElementById('app-slot')
  const res = await fetch('./index.html', { method: 'HEAD', credentials: 'include', cache: 'no-store' }).catch(() => null)
  slot.replaceChildren(res?.ok ? h('a', { class: 'app-button', href: './index.html', target: '_blank', rel: 'noopener', text: 'Open your app' }) : '')
}

function renderModel(model, sendGivens) {
  const root = document.getElementById('model-panel')
  const head = document.getElementById('model-where')
  head.textContent = model?.error ? `Publisher could not read ${model.path}.` : ''
  if (!model || model.error || isStarter(model)) {
    root.replaceChildren(...[
      h('p', { class: 'empty', text: 'No model yet. It appears here as soon as the agent saves one.' }),
      model && !model.error && model.names.size ? h('p', { class: 'muted small', text: `Published so far, with no descriptions yet: ${[...model.names].map(humanize).join(', ')}.` }) : null].filter(Boolean))
    return
  }
  root.replaceChildren(...model.infos.map((i) => sourceCard(model, i, sendGivens)))
}

// ---- "How it's built" ----

const consoleUrl = (modelPath, source) => {
  const base = `/${encodeURIComponent(ctx.environment)}/${encodeURIComponent(ctx.package)}`
  return modelPath ? `${base}/${modelPath.split('/').map(encodeURIComponent).join('/')}${source ? `?source=${encodeURIComponent(source)}` : ''}` : base
}
const unquote = (t) => String(t || '').replace(/^['"`]|['"`]$/g, '')
const baseName = (p) => unquote(p).split('/').pop()
const fileLabel = (p) => humanize(baseName(p).replace(/\.[^.]+$/, ''))
const rows = (n) => `${compact(n)} row${n === 1 ? '' : 's'}`

/** The pieces of the picture: the data files, the sources joined in, the published sources. */
async function buildFlow(model) {
  const [databases, entities] = await Promise.all([getJson(`${pkgApi}/databases`), getJson(`${pkgApi}/entities`)])
  const mine = (entities || []).find((e) => e.modelPath === model.path) || {}
  const files = new Map()
  for (const d of databases || []) files.set(unquote(d.path), { id: `file:${unquote(d.path)}`, path: unquote(d.path), rowCount: d.info?.rowCount })
  const fileFor = (table) => {
    const p = unquote(table?.name)
    if (!p) return null
    if (!files.has(p)) files.set(p, { id: `file:${p}`, path: p })
    return files.get(p)
  }
  const joined = new Map()
  const published = model.infos.map((info) => {
    const fields = (mine.fields || []).filter((f) => f.source === info.name)
    // The source's own table: the one its undotted fields read most often.
    const counts = new Map()
    for (const f of fields) if (!f.name.includes('.') && f.table?.name) counts.set(f.table.name, (counts.get(f.table.name) || 0) + 1)
    const own = [...counts].sort((a, b) => b[1] - a[1])[0]?.[0]
    const joins = fields.filter((f) => f.kind === 'join').map((j) => {
      const table = fields.find((f) => f.name.startsWith(`${j.name}.`) && f.table?.name)?.table
      const name = j.join?.sourceName || j.name
      const key = `join:${name}:${unquote(table?.name)}`
      if (!joined.has(key)) joined.set(key, { id: key, name, file: fileFor(table), parents: [] })
      joined.get(key).parents.push(info.name)
      return { as: j.name, piece: joined.get(key) }
    })
    return { id: `src:${info.name}`, name: info.name, file: fileFor({ name: own }), joins }
  })
  const fileList = [...files.values()]
  // Joined sources in the order of their files, so the lines between the two columns do not cross.
  const order = (j) => (j.file ? fileList.indexOf(j.file) : fileList.length)
  return { files: fileList, joined: [...joined.values()].sort((a, b) => order(a) - order(b)), published }
}

function flowBox({ id, href, title, sub, kind, tip }) {
  // Only a box with a page of its own is a link; the others say why in a tooltip.
  const attrs = href ? { href, target: '_blank' } : { title: tip || '' }
  return h(href ? 'a' : 'div', { class: `flow-box is-${kind}${href ? '' : ' is-plain'}`, 'data-id': id, ...attrs },
    h('span', { class: 'flow-title', text: title }),
    sub ? h('span', { class: 'flow-sub', text: sub }) : null)
}

function flowCol(label, boxes) {
  return boxes.length ? h('div', { class: 'flow-col' }, h('p', { class: 'flow-label', text: label }), ...boxes) : null
}

async function flowPicture(model, hasApp) {
  const flow = await buildFlow(model)
  const edges = []
  const fileBoxes = flow.files.map((f) => flowBox({
    id: f.id, kind: 'file', title: fileLabel(f.path), tip: 'A data file in your package. The sources to its right read it.',
    sub: f.rowCount !== undefined && f.rowCount !== null ? `${rows(f.rowCount)} · ${baseName(f.path)}` : baseName(f.path),
  }))
  const joinBoxes = flow.joined.map((j) => {
    if (j.file) edges.push([j.file.id, j.id])
    return flowBox({ id: j.id, kind: 'join', tip: `Joined into ${j.parents.map(humanize).join(' and ')}. Not published on its own, so it opens only through them.`, title: humanize(j.name), sub: j.file ? `from ${baseName(j.file.path)}` : null })
  })
  const pubBoxes = flow.published.map((p) => {
    if (p.file) edges.push([p.file.id, p.id])
    for (const j of p.joins) edges.push([j.piece.id, p.id])
    if (hasApp) edges.push([p.id, 'app'])
    const joins = p.joins.map((j) => humanize(j.piece.name))
    return flowBox({ id: p.id, kind: 'pub', href: consoleUrl(model.path, p.name), title: humanize(p.name), sub: joins.length ? `adds ${joins.join(', ')}` : p.file ? `from ${baseName(p.file.path)}` : null })
  })
  const cols = [
    flowCol('Data files', fileBoxes),
    flowCol('Joined in', joinBoxes),
    flowCol('Published', pubBoxes),
    hasApp ? flowCol('Your app', [flowBox({ id: 'app', kind: 'app', href: './index.html', title: 'Your app', sub: 'public/index.html' })]) : null,
  ].filter(Boolean)
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg')
  svg.setAttribute('class', 'flow-lines')
  svg.setAttribute('aria-hidden', 'true')
  const wrap = h('div', { class: 'flow', role: 'img', 'aria-label': describeFlow(flow, hasApp) }, svg, h('div', { class: 'flow-cols', style: `--cols: ${cols.length}` }, cols))
  const draw = () => drawLines(wrap, svg, edges)
  new ResizeObserver(draw).observe(wrap)
  return wrap
}

/** The picture in words, for a screen reader. */
function describeFlow(flow, hasApp) {
  const files = flow.files.map((f) => fileLabel(f.path)).join(', ')
  const pubs = flow.published.map((p) => humanize(p.name)).join(', ')
  return `Data files ${files} feed the model, which publishes ${pubs}${hasApp ? ', which your app reads' : ''}.`
}

/** Curves from each box's right edge to the next box's left edge; none once the columns stack.
 *  A line that skips a column goes over that column's boxes, not behind them. */
function drawLines(wrap, svg, edges) {
  const box = wrap.getBoundingClientRect()
  svg.setAttribute('viewBox', `0 0 ${box.width} ${box.height}`)
  svg.replaceChildren()
  const cols = [...wrap.querySelectorAll('.flow-col')].map((c) => c.getBoundingClientRect())
  if (cols.length > 1 && cols[1].left < cols[0].right) return
  const boxes = [...wrap.querySelectorAll('.flow-box')].map((el) => ({ id: el.dataset.id, r: el.getBoundingClientRect() }))
  const at = (id) => boxes.find((b) => b.id === id)?.r
  const x = (v) => v - box.left
  const y = (v) => v - box.top
  for (const [from, to] of edges) {
    const a = at(from)
    const b = at(to)
    if (!a || !b || b.left <= a.right) continue
    const x1 = x(a.right)
    const y1 = y(a.top + a.height / 2)
    const x2 = x(b.left) - 4
    const y2 = y(b.top + b.height / 2)
    const between = boxes.filter((o) => o.r.left >= a.right && o.r.right <= b.left).map((o) => o.r)
    let d
    if (between.length) {
      const over = y(Math.min(...between.map((r) => r.top))) - 9
      const left = x(Math.min(...between.map((r) => r.left)))
      const right = x(Math.max(...between.map((r) => r.right)))
      d = `M${x1},${y1} C${(x1 + left) / 2},${y1} ${(x1 + left) / 2},${over} ${left},${over} L${right},${over} C${(right + x2) / 2},${over} ${(right + x2) / 2},${y2} ${x2},${y2}`
    } else {
      const mid = (x1 + x2) / 2
      d = `M${x1},${y1} C${mid},${y1} ${mid},${y2} ${x2},${y2}`
    }
    svg.append(svgEl('path', { d, 'marker-end': 'url(#flow-arrow)' }))
  }
  const marker = svgEl('marker', { id: 'flow-arrow', viewBox: '0 0 8 8', refX: 7, refY: 4, markerWidth: 7, markerHeight: 7, orient: 'auto' })
  marker.append(svgEl('path', { d: 'M0,0 L8,4 L0,8 z' }))
  const defs = svgEl('defs', {})
  defs.append(marker)
  svg.prepend(defs)
}

function svgEl(tag, attrs) {
  const el = document.createElementNS('http://www.w3.org/2000/svg', tag)
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, String(v))
  return el
}

const HOW_KEY = 'tour.howBuilt'

/** From the how-built task on, or once the person opens it, the section; before that, a button. */
async function renderHowBuilt(model, states) {
  const slot = document.getElementById('how-slot')
  const reached = states.some((t) => t.id === 'how-built' && t.state !== 'todo')
  const opened = localStorage.getItem(HOW_KEY) === 'open'
  if (!model || model.error || !model.infos.length) { slot.replaceChildren(); return }
  if (!reached && !opened) {
    slot.replaceChildren(h('button', { type: 'button', class: 'how-toggle', text: 'How it’s built', onclick: () => { localStorage.setItem(HOW_KEY, 'open'); location.reload() } }))
    return
  }
  const res = await fetch('./index.html', { method: 'HEAD', credentials: 'include', cache: 'no-store' }).catch(() => null)
  const panel = h('section', { class: 'panel how', 'aria-labelledby': 'how-h' },
    h('div', { class: 'model-head' },
      h('h2', { id: 'how-h', text: 'How it’s built' }),
      reached ? null : h('button', { type: 'button', class: 'how-toggle', text: 'Hide', onclick: () => { localStorage.removeItem(HOW_KEY); location.reload() } })),
    h('p', { class: 'muted small', text: 'Your data files, the model that describes them, and the app that asks the model. Each box opens in the Console.' }),
    await flowPicture(model, !!res?.ok))
  slot.replaceChildren(panel)
}

// ---- the package's reports, linked to the Console ----

async function renderReports() {
  const reports = await getJson(`${pkgApi}/reports`)
  const root = document.getElementById('reports')
  if (!reports?.length) { root.replaceChildren(); return }
  root.replaceChildren(h('h3', { text: 'Reports' }), h('ul', { class: 'reports' }, reports.map((r) => h('li', {},
    h('a', { href: `/${encodeURIComponent(ctx.environment)}/${encodeURIComponent(ctx.package)}/${r.path.replace(/\.malloy$/, '')}`, target: '_blank', text: r.title || r.name }),
    h('span', { class: 'muted small', text: ` ${r.layout}` })))))
}

// ---- persona bar ----

function personaBar(model) {
  const persona = currentPersona()
  const sel = h('select', { id: 'persona-pick', 'aria-label': 'Persona' },
    personas.map((p) => h('option', { value: p.label, selected: p.label === persona.label, text: p.label })))
  sel.addEventListener('change', () => {
    localStorage.setItem(PERSONA_KEY, sel.value)
    const u = new URL(location.href)
    u.searchParams.delete('persona')
    location.replace(u)
  })
  return h('div', { class: 'persona' },
    h('label', { for: 'persona-pick', text: 'Ask as' }), sel,
    h('code', { class: 'sent', text: `givens ${JSON.stringify(persona.givens)}` }),
    h('p', { class: 'muted', text: `Your model reads the givens ${model.givens.join(', ')}. The numbers are asked as this persona. Locally the page sends these givens itself. Behind a gateway, the gateway sets them from the signed-in user.` }))
}

// ---- the compile-error banner ----

async function pollStatus() {
  const banner = document.getElementById('banner')
  const note = document.getElementById('status-note')
  try {
    const res = await fetch('/api/v0/status', { credentials: 'include', cache: 'no-store' })
    if (!res.ok) throw new Error(String(res.status))
    const status = await res.json()
    const mine = (status.loadErrors || []).find((e) => e.environment === ctx.environment && (e.package === ctx.package || !e.package))
    note.textContent = `Server ${status.version || ''} checked ${new Date().toLocaleTimeString()}.`
    if (!mine) { banner.hidden = true; return }
    banner.hidden = false
    banner.querySelector('h2').textContent = mine.stale
      ? 'Your last save did not compile. The board still shows the model from before it.'
      : 'The package did not load.'
    banner.querySelector('pre').textContent = mine.message || mine.lastError || 'No message.'
  } catch {
    note.textContent = 'This page cannot read the server status, so a save that does not compile will not show here.'
  }
}

// ---- the page ----

async function main() {
  document.getElementById('where').textContent = `${ctx.environment} / ${ctx.package}`
  const model = await modelP
  const readProgress = () => getJson(`./${TOUR.progressFile}?t=${Date.now()}`)
  const progress = await readProgress()
  const listed = (progress?.personas || []).filter((p) => p && typeof p.label === 'string' && p.givens && typeof p.givens === 'object')
  if (listed.length) personas = [...listed, NOBODY]
  // The switcher appears only once the model declares givens: before that, there is nothing to send.
  const gated = hasGivens(model)
  if (gated) document.getElementById('persona-slot').replaceChildren(personaBar(model))
  const states = await renderTasks(model, progress)
  renderModel(model, gated)
  renderHowBuilt(model, states)
  renderAppLink()
  renderReports()
  setInterval(async () => { renderTasks(model, await readProgress()); renderAppLink() }, TOUR.progressPollSeconds * 1000)
}

main()
pollStatus()
setInterval(pollStatus, TOUR.statusPollSeconds * 1000)

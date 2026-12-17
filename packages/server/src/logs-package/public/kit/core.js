// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// The kit's plumbing: an element builder, queries (one request per distinct text and givens, at most four in flight,
// cached for the session), what Publisher said about each answer, the model's own docs, d3 loading, and theme and mode.

import { config } from './state.js'

export const $ = (sel, root = document) => root.querySelector(sel)

/** h('div', { class: 'x', text: 'y', onclick }, ...children). Never innerHTML: every value is text. */
export function h(tag, props = {}, ...kids) {
  const el = document.createElement(tag)
  for (const [k, v] of Object.entries(props || {})) {
    if (v === null || v === undefined || v === false) continue
    if (k === 'text') el.textContent = v
    else if (k === 'class') el.className = v
    else if (k === 'style' && typeof v === 'object') for (const [p, x] of Object.entries(v)) p.startsWith('--') ? el.style.setProperty(p, String(x)) : (el.style[p] = x)
    else if (k.startsWith('on')) el.addEventListener(k.slice(2), v)
    else el.setAttribute(k, v === true ? '' : v)
  }
  el.append(...kids.flat().filter((k) => k !== null && k !== undefined && k !== false))
  return el
}
const NS = 'http://www.w3.org/2000/svg'
export function svgEl(tag, attrs = {}, ...kids) {
  const el = document.createElementNS(NS, tag)
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v)
  el.append(...kids)
  return el
}

/** Prose with bold parts: prose(['Revenue rose ', { b: '12%' }, '.']) or a string. */
export const prose = (parts) =>
  !parts ? [] : typeof parts === 'string' ? [parts] : parts.map((p) => (p && typeof p === 'object' ? h('strong', { text: String(p.b ?? '') }) : String(p ?? '')))
export const asText = (parts) => (Array.isArray(parts) ? parts.map((p) => (p && typeof p === 'object' ? p.b : p)).join('') : String(parts ?? ''))

/** The control in `root` that stands where `was` stood before a redraw replaced it: the same data-focus key, else the
 *  same tag and label. Null when there is none or it is disabled. A redraw that removes the focused button calls this
 *  to give the focus back, so a keyboard user is not sent to the top of the page. */
export function sameControl(root, was) {
  const label = (n) => n.dataset?.focus ?? n.getAttribute('aria-label') ?? n.textContent.trim()
  const want = label(was)
  const hit = [...root.querySelectorAll(was.tagName)].find((n) => label(n) === want)
  return hit && !hit.disabled ? hit : null
}

/** What a failed query says: the server's reason when it gave one. */
export const reason = (err) => err?.response?.message ?? err?.message ?? String(err)

// ---- What Publisher says about each answer ----
// A query's response carries where it was answered from (a table built ahead of time, or the raw data just now), how
// long it took, and the path report. The runtime hands it back through Publisher.query's `meta`.
// Kept by the same key as the answer cache (the givens and the query text), so one caller's answer never describes
// another's. Read it through answeredFor().
const answered = new Map() // answerKey -> { servedFrom, ms, path }

/** The model's own words: each source's and field's #(doc), fetched once, when a reader first turns a card over; null
 *  when the model could not be read, so a block never says the model is silent when it was not asked. */
let docsP = null
export function modelDocs() {
  if (!docsP) {
    docsP = (typeof Publisher.model === 'function' ? Publisher.model(config.model) : Promise.resolve(null))
      .then((m) => {
        if (!m) return null
        const docs = new Map()
        const infos = (m?.sourceInfos || []).map((raw) => (typeof raw === 'string' ? JSON.parse(raw) : raw))
        // A doc note in every spelling Malloy routes: #(doc), #[doc], a block #|(doc) … |#, and #". Also the legacy
        // #(doc)Orders and #"Orders, glued to their text, which Publisher's doc readers have always read.
        const DOC = /^#(?:\|?[([{<]doc[)\]}>](?:\s+|$)|\(doc\)(?=\S)|"(?:\s+|$|(?=[^\s"])))/
        const lines = (anns) => (anns || []).map((a) => a.value.trim()).filter((v) => DOC.test(v)).map((v) => v.replace(DOC, ''))
        // A doc can run over several #(doc) lines. A source that extends another lists the parent's lines first, and
        // nothing marks them: drop a leading run equal to another source's whole doc (or the same field's in another
        // source), then join what is left.
        const own = (ls, others) => {
          let cut = 0
          for (const o of others) if (o.length > cut && o.length < ls.length && o.every((x, i) => ls[i] === x)) cut = o.length
          return ls.slice(cut).join(' ').trim() || undefined
        }
        const srcLines = infos.map((si) => lines(si.annotations))
        const fieldLines = new Map()
        const walk = (fs, prefix, out) => {
          for (const f of fs || []) {
            out.push([prefix + f.name, lines(f.annotations)])
            if (f.schema?.fields && prefix.split('.').length < 3) walk(f.schema.fields, `${prefix}${f.name}.`, out)
          }
          return out
        }
        const perSource = infos.map((si) => walk(si.schema?.fields, '', []))
        for (const list of perSource) for (const [name, ls] of list) (fieldLines.get(name) || fieldLines.set(name, []).get(name)).push(ls)
        infos.forEach((si, i) => {
          const fields = new Map(perSource[i].map(([name, ls]) => [name, own(ls, fieldLines.get(name).filter((o) => o !== ls))]))
          docs.set(si.name, { doc: own(srcLines[i], srcLines.filter((o) => o !== srcLines[i])), fields })
        })
        return docs
      })
      .catch(() => null)
  }
  return docsP
}

/**
 * What Publisher builds for this package, for the back of a block: each table by its id (a stored source, or a
 * rollup with its base source, grain and measures), from the package's build plan at the page's version. Fetched
 * once, when a reader first turns a block over; null where the server does not answer, and the back then says less.
 * How fresh a table is comes with each answer (its path report's `servedBy.dataAsOf`), not from here.
 */
let servedP = null
export function servedTables() {
  if (!servedP) {
    servedP = (typeof Publisher.packageResource === 'function' ? Publisher.packageResource('build-plan') : Promise.resolve(null))
      .then((plan) => (plan?.sources ? { tables: new Map(Object.values(plan.sources).map((src) => [src.sourceEntityId, { name: src.name, origin: src.origin, rollup: src.preaggregate || null }])) } : null))
      .catch(() => null)
  }
  return servedP
}

/** When each stored table was last built, by its id, from the package's 20 newest runs: for an answer whose path
 *  report carries no data-as-of, which Publisher sets only when the table declares how fresh it must be. A table no
 *  recent run built gets no date. */
let builtP = null
export function builtTables() {
  if (!builtP) {
    builtP = (typeof Publisher.packageResource === 'function' ? Publisher.packageResource('materializations', { limit: 20 }) : Promise.resolve(null))
      .then((runs) => {
        const built = new Map()
        // Only a run Publisher finished and serves from; a failed one, or one still loading, built nothing a reader sees.
        for (const run of (Array.isArray(runs) ? runs : []).filter((r) => r?.status === 'MANIFEST_FILE_READY')) {
          for (const [id, e] of Object.entries(run?.manifest?.entries || {})) {
            if (e && !e.error && e.builtAt && !(built.get(id) > e.builtAt)) built.set(id, e.builtAt)
          }
        }
        return built
      })
      .catch(() => null)
  }
  return builtP
}

// ---- Queries ----

const cache = new Map()
const queue = []
let inFlight = 0
function pump() {
  while (inFlight < 4 && queue.length) {
    const job = queue.shift()
    inFlight++
    job().finally(() => {
      inFlight--
      pump()
    })
  }
}
/** The givens every query sends: the config's `givens`, an object or a function returning one. A gated source reads
 *  them; the kit's own filters stay literals. Answers are cached per givens, so a page that changes them draws again
 *  rather than reusing another caller's rows. A copy, taken once per query: the cache key and the request both read
 *  it, so a page that changes its givens object while the query waits its turn cannot file one caller's rows under
 *  another's key. */
function givensNow() {
  const g = typeof config?.givens === 'function' ? config.givens() : config?.givens
  return g && Object.keys(g).length ? JSON.parse(JSON.stringify(g)) : null
}
const answerKey = (q, givens = givensNow()) => (givens ? `${JSON.stringify(givens)}\n${q}` : q)
/** What Publisher said about the answer to `q` under the givens now: { servedFrom, ms, path }, or undefined. */
export const answeredFor = (q) => answered.get(answerKey(q))
export function query(q) {
  const givens = givensNow()
  const key = answerKey(q, givens)
  if (!cache.has(key)) {
    const p = new Promise((resolve, reject) => {
      const meta = {}
      // Called inside then(), so a call that throws (no Publisher runtime on the page) rejects this query and frees
      // its slot, rather than holding the slot and leaving every later query waiting.
      queue.push(() =>
        Promise.resolve().then(() => Publisher.query(config.model, q, givens ? { meta, givens } : { meta })).then((rows) => {
          // A runtime older than `meta` leaves it empty: then nothing is known about where the answer came from.
          if (Object.keys(meta).length) answered.set(key, { servedFrom: meta.servedFrom ?? null, ms: meta.executionTimeMs ?? null, path: meta.path ?? null })
          resolve(rows)
        }, reject),
      )
      pump()
    })
    p.catch(() => cache.delete(key))
    cache.set(key, p)
  }
  return cache.get(key)
}

/**
 * The SQL Publisher ran for `q` under the givens now, with where that run was answered from: { sql, servedFrom, path },
 * sql null when the answer carried none. Asked only when a reader opens a query's SQL, and once per query and givens.
 * It is read from the query route's full result (query() asks for compact rows, which leave the SQL out), so it is the
 * SQL that ran: with the givens, the source's access filter and the table that answered. Never the compile route,
 * which leaves the access filter out. It is a second run of the query, so a stored table built or dropped between the
 * two can answer it from somewhere else than the rows on screen: sameServing() says whether it did.
 */
const sqlCache = new Map()
export function sqlFor(q) {
  const givens = givensNow()
  const key = answerKey(q, givens)
  if (!sqlCache.has(key)) {
    const p = new Promise((resolve, reject) => {
      const meta = {}
      queue.push(() =>
        Promise.resolve()
          .then(() => Publisher.queryFull(config.model, q, givens ? { meta, givens } : { meta }))
          .then((full) => resolve({ sql: typeof full?.sql === 'string' && full.sql.trim() ? full.sql.trim() : null, servedFrom: meta.servedFrom ?? null, path: meta.path ?? null }), reject),
      )
      pump()
    })
    p.catch(() => sqlCache.delete(key))
    sqlCache.set(key, p)
  }
  return sqlCache.get(key)
}

/** Whether two runs of a query were answered from the same place: live, or the same stored table. Either unknown
 *  (a runtime older than `meta`) counts as the same, since nothing says otherwise. */
export function sameServing(a, b) {
  if (!a || !b) return true
  const at = (x) => [x.servedFrom ?? null, x.path?.servedBy?.kind ?? null, x.path?.servedBy?.tableId ?? null].join('|')
  return at(a) === at(b)
}

/** d3, loaded once beside the first queries rather than ahead of them; nothing draws before it is in. */
export const d3Ready = window.d3
  ? Promise.resolve()
  : new Promise((resolve, reject) => {
      const s = document.createElement('script')
      s.src = new URL('./vendor/d3.min.js', import.meta.url).href
      s.onload = resolve
      s.onerror = () => reject(Object.assign(new Error('Could not load the chart library (kit/vendor/d3.min.js).'), { whole: true }))
      document.head.append(s)
    })

// ---- Theme and mode: data-theme on <html> is the app's theme; data-mode fixes light or dark, else the reader's
// system setting decides. ?theme= and ?mode= override both, for a preview or a screenshot. ----
{
  const p = new URLSearchParams(location.search)
  if (p.get('theme')) document.documentElement.dataset.theme = p.get('theme')
  if (['light', 'dark'].includes(p.get('mode'))) document.documentElement.dataset.mode = p.get('mode')
}
// The host's mode. A host that frames the app tells it which mode its reader chose ("publisher:color-scheme", through
// the page runtime). The kit follows it unless the address fixes one (?mode=), and answers once it has drawn it, so
// a host holding the frame light can let it go.
{
  const fixed = ['light', 'dark'].includes(new URLSearchParams(location.search).get('mode'))
  window.Publisher?.onColorScheme?.((mode) => {
    if (!fixed) document.documentElement.dataset.mode = mode
    // recolour() runs from the attribute change; the answer goes once the new colours are in.
    requestAnimationFrame(() => window.Publisher.colorSchemeApplied?.(document.documentElement.dataset.mode || mode))
  })
}

/** Charts read their colours when they draw, so a new theme or mode draws every loaded card again, in place. */
function recolour() {
  for (const c of document.querySelectorAll('#main .block')) if (c.__loaded && c.__spec) c.__update?.(c.__spec)
}
matchMedia('(prefers-color-scheme: dark)').addEventListener('change', recolour)
new MutationObserver(recolour).observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme', 'data-mode'] })

// ---- The host: whatever frames the app may take a reader's question about a block ----
// The app registers it with setHost({ name, ask(prompt, context) }), when it knows it runs inside such a host; every
// block's back then offers "Ask <name> about this". The kit knows no host of its own.
let theHost = null
/** Register the host that takes a reader's question: `name` labels the button, `ask(prompt, context)` sends it. */
export function setHost(host) {
  theHost = host && typeof host.ask === 'function' && host.name ? { name: String(host.name), ask: host.ask } : null
}
/** The registered host, or null. */
export const host = () => theHost

// Code a page shows (a query, a model's source: `is not null`) is not a value the page failed to draw.
const CODE = 'pre, code, kbd, samp, textarea, [data-code]'
/** The words a page shows a reader, without the code it shows: what ?check=1 reads for "null", "NaN" and the like.
 *  Code is left out by where it sits, not by deleting its text from the page's: a value that happens to match some
 *  code's text ("undefined" beside a hidden "defined") is still read. A part that is not drawn (display: none) says
 *  nothing, as innerText would have it. `quoted` is text a person wrote that the page shows wherever it names a
 *  thing (a title: "say best is undefined"), and so cannot sit in code: each is taken out of the words whole. */
export function pageWords(root, quoted = []) {
  const drawn = (el) => !el.isConnected || typeof el.checkVisibility !== 'function' || el.checkVisibility()
  const words = (el) => {
    if (el.matches(CODE) || !drawn(el)) return ''
    if (!el.querySelector(CODE)) return el.innerText ?? el.textContent ?? ''
    // An element with code inside: its own text and each child's words, the code children saying nothing.
    return [...el.childNodes].map((n) => (n.nodeType === 3 ? n.data : n.nodeType === 1 ? words(n) : '')).join(' ')
  }
  return quoted.filter((q) => typeof q === 'string' && q.trim()).reduce((text, q) => text.split(q).join(' '), words(root))
}

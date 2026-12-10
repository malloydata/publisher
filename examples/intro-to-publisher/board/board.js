// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// The tour board: a presenter the agent drives by writing tour-progress.json into the package's
// public/ folder (board-steps.js describes the file). It shows:
//   1. The tour's tasks in the left column, each to do, now or done.
//   2. The Publisher page the agent is showing (`show.url`), in a same-origin frame, under a
//      one-line caption that says why it matters (`show.why`).
//   3. The step's checkpoint or the lab's summary (`summary`), as a card above the frame.
//   4. "Earlier": the pages shown before, with their captions, to look at again.
//   5. A banner when the last save to the package did not compile.
// The board does not rebuild any Publisher page; it only frames them.
//
// It does not load /sdk/publisher.js, which reloads the whole page on every save. Instead it
// listens to the package's events route and re-reads the progress file on each `changed` event,
// so the framed page keeps its place. A 3-second poll covers a server without watch mode.
//
// The frame is moved with location.replace, so the browser's Back button never walks the pages
// the agent showed. Every value from the server is set with textContent, never innerHTML.

import { TOUR } from './board-steps.js'

const fromPath = location.pathname.match(/\/environments\/([^/]+)\/packages\/([^/]+)\//)
const ctx = {
  environment: fromPath ? decodeURIComponent(fromPath[1]) : TOUR.environment,
  package: fromPath ? decodeURIComponent(fromPath[2]) : TOUR.package,
}
const pkgApi = `/api/v0/environments/${encodeURIComponent(ctx.environment)}/packages/${encodeURIComponent(ctx.package)}`
const $ = (id) => document.getElementById(id)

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

async function getJson(url) {
  try {
    const res = await fetch(url, { credentials: 'include', cache: 'no-store' })
    return res.ok ? await res.json() : null
  } catch {
    return null
  }
}

// ---- the tasks ----

const taskById = new Map(TOUR.tasks.map((t, i) => [t.id, { ...t, index: i }]))

/** Each task's state, 'todo' | 'now' | 'done'. A task done, or current, marks every task
 *  before it done. */
function taskStates(progress) {
  const done = new Set((progress?.done || []).filter((id) => taskById.has(id)))
  const current = taskById.has(progress?.current) ? progress.current : null
  let furthest = -1
  for (const id of done) furthest = Math.max(furthest, taskById.get(id).index)
  if (current) furthest = Math.max(furthest, taskById.get(current).index - 1)
  for (let i = 0; i <= furthest; i++) if (TOUR.tasks[i].id !== current) done.add(TOUR.tasks[i].id)
  return TOUR.tasks.map((t) => ({ ...t, state: done.has(t.id) ? 'done' : t.id === current ? 'now' : 'todo' }))
}

function renderTasks(progress) {
  $('tasks').replaceChildren(h('ol', { class: 'tasks' }, taskStates(progress).map((t) => h('li', {
    class: `task is-${t.state}`, 'data-task': t.id, 'aria-current': t.state === 'now' ? 'step' : null,
  },
  h('span', { class: 'task-mark', 'aria-hidden': 'true' }),
  h('span', { class: 'task-title', text: t.title }),
  t.state === 'now' && progress?.note ? h('p', { class: 'task-note', text: progress.note }) : null))))
}

// ---- the summary card ----

function renderSummary(progress) {
  const text = typeof progress?.summary === 'string' ? progress.summary.trim() : ''
  $('summary').hidden = !text
  $('summary-text').textContent = text
}

// ---- the framed page ----

const LOOPBACK = new Set(['localhost', '127.0.0.1', '[::1]'])

/** The URL to frame, or null when it is not on this server. A loopback address on this port
 *  counts as this server, so a page opened at 127.0.0.1 still frames localhost links. */
function onThisServer(raw) {
  let u
  try { u = new URL(raw, location.href) } catch { return null }
  if (u.origin === location.origin) return u.href
  const sameLoopback = LOOPBACK.has(u.hostname) && LOOPBACK.has(location.hostname)
    && u.port === location.port && u.protocol === location.protocol
  return sameLoopback ? new URL(u.pathname + u.search + u.hash, location.origin).href : null
}

const frame = $('frame')
const shown = { key: null, url: null, why: '' } // what the agent asked for last
// The frame's address once it settled on the shown page, taken at the person's first click
// inside it. Until then the frame counts as on the step's page, whatever redirects it made.
let home = null

const frameHref = () => { try { return frame.contentWindow.location.href } catch { return null } }

/** Point the frame at `url` without adding a history entry. */
function frameTo(url, { reload = false } = {}) {
  frame.hidden = false
  home = null
  if (reload && frameHref() === url) frame.contentWindow.location.reload()
  else frame.contentWindow.location.replace(url)
}

frame.addEventListener('load', () => {
  try {
    frame.contentDocument.addEventListener('click', () => { if (!home) home = frameHref() }, true)
  } catch { /* not same origin: nothing to watch */ }
  syncControls()
})

/** "Back to this step's page" when the person has moved the frame off it; "Open in new tab"
 *  for whatever the frame shows. */
function syncControls() {
  const href = frameHref()
  // An address the board cannot read means the frame left this server: that is off the page too.
  const away = !!(shown.url && home && href !== home)
  $('back-to-step').hidden = !away
  const open = $('open-tab')
  const target = href && href !== 'about:blank' ? href : shown.url
  open.hidden = !target
  if (target) open.href = target
}
setInterval(syncControls, 500)
$('back-to-step').addEventListener('click', () => { if (shown.url) frameTo(shown.url) })

// ---- "Earlier": the pages shown before ----

const earlierKey = `tour-earlier:${ctx.environment}/${ctx.package}`
let earlier = (() => { try { return JSON.parse(sessionStorage.getItem(earlierKey)) || [] } catch { return [] } })()

function remember(url, why) {
  earlier = earlier.filter((e) => e.url !== url)
  earlier.push({ url, why })
  earlier = earlier.slice(-20)
  try { sessionStorage.setItem(earlierKey, JSON.stringify(earlier)) } catch { /* private mode */ }
}

function renderEarlier() {
  const past = earlier.filter((e) => e.url !== shown.url).reverse()
  $('earlier').hidden = past.length === 0
  $('earlier-list').replaceChildren(...past.map((e) => {
    const u = new URL(e.url)
    return h('li', {}, h('button', { type: 'button', onclick: () => { frameTo(e.url); home = shown.url } },
      e.why || u.pathname, h('span', { class: 'path', text: decodeURI(u.pathname + u.search + u.hash) })))
  }))
}

function renderShow(progress) {
  const show = progress?.show && typeof progress.show === 'object' ? progress.show : null
  const raw = typeof show?.url === 'string' ? show.url : ''
  // The board never frames itself (its own address, or the Console's page for it): show the
  // package page instead.
  const own = (u) => { try { return new URL(u).pathname.endsWith('/board.html') } catch { return false } }
  let url = raw ? onThisServer(raw) : null
  if (url && own(url)) url = new URL(`/${encodeURIComponent(ctx.environment)}/${encodeURIComponent(ctx.package)}`, location.origin).href
  const why = typeof show?.why === 'string' ? show.why : ''
  const offsite = $('offsite')
  offsite.hidden = !(raw && !url)
  if (raw && !url) {
    offsite.replaceChildren('This page is not on this Publisher, so it opens only in a new tab: ',
      h('a', { href: raw, target: '_blank', rel: 'noopener', text: raw }))
  }
  if (why) $('why').textContent = why
  if (!url) return
  const key = `${url}\n${show.rev ?? ''}`
  if (key === shown.key) return
  const sameUrl = url === shown.url
  Object.assign(shown, { key, url, why })
  remember(url, why)
  frameTo(url, { reload: sameUrl })
  renderEarlier()
}

// ---- the progress file ----

let lastText = null
async function readProgress() {
  let text = null
  try {
    const res = await fetch(`./${TOUR.progressFile}?t=${Date.now()}`, { credentials: 'include', cache: 'no-store' })
    text = res.ok ? await res.text() : ''
  } catch { return }
  if (text === lastText) return
  lastText = text
  let progress = null
  try { progress = text ? JSON.parse(text) : null } catch { return } // a half-written file: wait for the next read
  renderTasks(progress)
  renderSummary(progress)
  renderShow(progress)
}

// A hidden page closes its stream and opens a new one when shown again. Each open
// stream holds one of the browser's six connections to this server, across every
// tab, so a few background tabs would otherwise freeze any new page. On return the
// board re-reads the progress file, which catches a save made while it was hidden.
function listen() {
  if (typeof EventSource === 'undefined') return
  let es = null
  let pending = null
  const open = () => {
    if (es) return
    try {
      es = new EventSource(`${pkgApi}/events`, { withCredentials: true })
      es.addEventListener('changed', () => {
        clearTimeout(pending)
        pending = setTimeout(readProgress, 100)
      })
    } catch { es = null } // the poll still runs
  }
  const close = () => {
    if (!es) return
    es.close()
    es = null
  }
  const sync = () => {
    if (document.visibilityState === 'hidden') { close(); return }
    const reopening = !es
    open()
    if (reopening && lastText !== null) readProgress()
  }
  document.addEventListener('visibilitychange', sync)
  window.addEventListener('pagehide', close)
  window.addEventListener('pageshow', sync)
  sync()
}

// ---- the compile-error banner ----

async function pollStatus() {
  const banner = $('banner')
  const note = $('status-note')
  const status = await getJson('/api/v0/status')
  if (!status) {
    note.textContent = 'This page cannot read the server status, so a save that does not compile will not show here.'
    return
  }
  const mine = (status.loadErrors || []).find((e) => e.environment === ctx.environment && (e.package === ctx.package || !e.package))
  note.textContent = `Publisher ${status.version || ''}`
  if (!mine) { banner.hidden = true; return }
  banner.hidden = false
  banner.querySelector('h2').textContent = mine.stale
    ? 'Your last save did not compile. Publisher still serves the model from before it.'
    : 'The package did not load.'
  banner.querySelector('pre').textContent = mine.message || mine.lastError || 'No message.'
}

// ---- the page ----

// Inside another page's frame (the Console's app viewer, or the board itself), the board does not
// try to fit: it is meant to have its own tab. It shows one line and a button, and reports its
// height the way a data app does, so the host sizes the frame to it.
let framed = false
try { framed = window.self !== window.top } catch { framed = true }
if (framed) {
  document.body.replaceChildren(h('p', { class: 'framed-note' },
    'The tour board opens in its own tab. ',
    h('a', { href: location.href, target: '_blank', rel: 'noopener', text: 'Open the tour board' })))
  document.body.classList.add('is-framed')
  const post = () => { try { window.parent.postMessage({ type: 'publisher:resize', height: Math.ceil(document.body.scrollHeight) + 24 }, '*') } catch {} }
  post(); setTimeout(post, 200)
}

if (!framed) {
  $('where').textContent = `${ctx.environment} / ${ctx.package}`
  renderTasks(null)
  renderEarlier()
  readProgress()
  listen()
  setInterval(readProgress, TOUR.progressPollSeconds * 1000)
  pollStatus()
  setInterval(pollStatus, TOUR.statusPollSeconds * 1000)
}

// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// The tour board: a presenter the agent drives by writing tour-progress.json into the package's
// public/ folder (board-steps.js describes the file). It shows:
//   1. The tour's steps in a thin bar across the top: done steps as a checked dot, the current
//      and next steps with their titles, later steps as their number.
//   2. Under it, what the agent just said: up to three short lines (`show.summary`, or
//      `show.why` without one) and what the person does now (`show.do`).
//   3. Tabs for the board's pages. The first is the Publisher page the agent is showing
//      (`show.url`), in a same-origin frame. The others are the board's own pages
//      (board-pages.js): how it works, a query as Malloy, SQL and answer, how an agent answered,
//      and every step. The progress file's `page` picks the one in front.
//   4. A one-line banner when the package's last save did not compile and is still failing
//      a few seconds later.
//
// It does not load /sdk/publisher.js, which reloads the whole page on every save. Instead it
// listens to the package's events route and re-reads the progress file on each `changed` event,
// so the framed page keeps its place. A 3-second poll covers a server without watch mode.
//
// The frame is moved with location.replace, so the browser's Back button never walks the pages
// the agent showed. Every value from the server is set with textContent, never innerHTML.

import { TOUR } from './board-steps.js'
import { $, ctx, getJson, h, pkgApi, str } from './board-util.js'
import {
  connectPages, forgetPackage, hasTrace, recordShown, renderHowItWorks, renderOverview, renderQuery, renderTrace,
} from './board-pages.js'

// ---- the step bar ----

const taskById = new Map(TOUR.tasks.map((t, i) => [t.id, { ...t, index: i }]))

/** Each task's state, 'done' | 'now' | 'next' | 'later'. A task done, or current, marks every
 *  task before it done. The next step is the first one after the current step that is not done,
 *  or with no current step, the first one not done. */
function taskStates(progress) {
  const done = new Set((progress?.done || []).filter((id) => taskById.has(id)))
  const current = taskById.has(progress?.current) ? progress.current : null
  let furthest = -1
  for (const id of done) furthest = Math.max(furthest, taskById.get(id).index)
  if (current) furthest = Math.max(furthest, taskById.get(current).index - 1)
  for (let i = 0; i <= furthest; i++) if (TOUR.tasks[i].id !== current) done.add(TOUR.tasks[i].id)
  const from = current ? taskById.get(current).index + 1 : 0
  const next = TOUR.tasks.find((t, i) => i >= from && !done.has(t.id) && t.id !== current)?.id
  return TOUR.tasks.map((t, i) => ({
    ...t,
    number: i + 1,
    state: done.has(t.id) ? 'done' : t.id === current ? 'now' : t.id === next ? 'next' : 'later',
  }))
}

const STATE_WORDS = { done: 'done', now: 'current step', next: 'next step', later: 'to come' }

function renderSteps(progress) {
  const items = []
  let lab = null
  for (const t of taskStates(progress)) {
    if (lab !== null && t.lab !== lab) {
      items.push(h('li', { class: 'lab-split', 'aria-hidden': 'true' },
        h('span', { class: 'label', text: `Lab ${lab}` }), h('span', { class: 'rule' }),
        h('span', { class: 'label', text: `Lab ${t.lab}` })))
    }
    lab = t.lab
    const withTitle = t.state === 'now' || t.state === 'next'
    items.push(h('li', {
      class: `step is-${t.state}`, 'data-task': t.id, title: `${t.number}. ${t.title} (${STATE_WORDS[t.state]})`,
      'aria-current': t.state === 'now' ? 'step' : null,
    },
    h('span', { class: 'dot', 'aria-hidden': 'true', text: t.state === 'done' ? '\u2713' : String(t.number) }),
    h('span', { class: withTitle ? 'step-title' : 'sr-only', text: `${withTitle ? '' : `${t.number}. `}${t.title}` }),
    withTitle ? null : h('span', { class: 'sr-only', text: ` (${STATE_WORDS[t.state]})` })))
  }
  $('steps').replaceChildren(...items)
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
const shown = { key: null, url: null } // what the agent asked for last
// The frame's address once it settled on the shown page, taken at the person's first click
// inside it. Until then the frame counts as on the step's page, whatever redirects it made.
let home = null
// The page the board last pointed the frame at: the step's page, or one reopened from a board
// page (a box in "How it works", a link in "All steps").
let framedUrl = null

const frameHref = () => { try { return frame.contentWindow.location.href } catch { return null } }

/** Point the frame at `url` without adding a history entry. */
function frameTo(url, { reload = false } = {}) {
  home = null
  framedUrl = url
  if (page === 'frame') frame.hidden = false
  if (reload && frameHref() === url) frame.contentWindow.location.reload()
  else frame.contentWindow.location.replace(url)
}

frame.addEventListener('load', () => {
  try {
    frame.contentDocument.addEventListener('click', () => { if (!home) home = frameHref() }, true)
  } catch { /* not same origin: nothing to watch */ }
  syncControls()
})

/** "Back to this step's page" when the frame is off it; "Open in new tab" for whatever the
 *  frame shows. Both only while the frame is in front. */
function syncControls() {
  if (!$('back-to-step')) return // inside another page's frame: the board shows one line only
  const inFront = page === 'frame'
  const href = frameHref()
  // An address the board cannot read means the frame left this server: that is off the page too.
  const away = !!(shown.url && ((framedUrl && framedUrl !== shown.url) || (home && href !== home)))
  $('back-to-step').hidden = !(inFront && away)
  const open = $('open-tab')
  const target = href && href !== 'about:blank' ? href : shown.url
  open.hidden = !(inFront && target)
  if (target) open.href = target
}
setInterval(syncControls, 500)
$('back-to-step').addEventListener('click', () => { if (shown.url) frameTo(shown.url) })

/** The page a progress file asks for, as a URL this board may frame, or null. */
function showUrl(progress) {
  const show = progress?.show && typeof progress.show === 'object' ? progress.show : null
  const raw = str(show?.url)
  // The board never frames itself (its own address, or the Console's page for it): show the
  // package page instead.
  const own = (u) => { try { return new URL(u).pathname.endsWith('/board.html') } catch { return false } }
  let url = raw ? onThisServer(raw) : null
  if (url && own(url)) url = new URL(`/${encodeURIComponent(ctx.environment)}/${encodeURIComponent(ctx.package)}`, location.origin).href
  return { show, raw, url }
}

function renderShow(progress) {
  const { show, raw, url } = showUrl(progress)
  const offsite = $('offsite')
  offsite.hidden = !(raw && !url)
  if (raw && !url) {
    offsite.replaceChildren('This page is on another server, so it can only open in a new tab: ',
      h('a', { href: raw, target: '_blank', rel: 'noopener', text: raw }))
  }
  if (!url) return
  const why = str(show?.why)
  recordShown(str(progress?.current) || 'other', url, why)
  const key = `${url}\n${show.rev ?? ''}`
  if (key === shown.key) return
  const sameUrl = url === shown.url
  Object.assign(shown, { key, url })
  frameTo(url, { reload: sameUrl })
}

// ---- what the agent just said ----

/** Up to three short lines (`show.summary`, else `show.why`), and the person's next move. */
function renderBrief(progress) {
  const show = progress?.show && typeof progress.show === 'object' ? progress.show : null
  const summary = (Array.isArray(show?.summary) ? show.summary : []).map(str).filter(Boolean).slice(0, 3)
  const why = str(show?.why)
  const list = $('summary')
  list.replaceChildren(...summary.map((line) => h('li', { text: line })))
  list.hidden = !summary.length
  if (!summary.length && why) $('why').textContent = why
  $('why').hidden = summary.length > 0
  const doLine = str(show?.do).trim()
  const doEl = $('do')
  doEl.hidden = !doLine
  if (doLine) {
    const rest = doLine.replace(/^your turn\s*:\s*/i, '')
    doEl.replaceChildren(h('strong', { text: 'Your turn: ' }), rest)
  }
}

// ---- the board's pages ----

const PAGES = ['frame', 'how-it-works', 'query', 'trace', 'overview']
let page = 'frame'
let progressNow = null

function allDone(progress) {
  const done = new Set(Array.isArray(progress?.done) ? progress.done : [])
  return TOUR.tasks.every((t) => done.has(t.id))
}

/** Bring `next` to the front and fill it from the progress file. */
function openPage(next) {
  if (!PAGES.includes(next)) next = 'frame'
  if (next === 'trace' && !hasTrace(progressNow)) next = 'frame'
  page = next
  frame.hidden = page !== 'frame' || !framedUrl
  for (const p of PAGES.slice(1)) $(`page-${p}`).hidden = p !== page
  for (const b of document.querySelectorAll('#tabs button')) {
    b.setAttribute('aria-current', b.dataset.page === page ? 'page' : 'false')
  }
  fillPage()
  syncControls()
}

function fillPage() {
  if (page === 'how-it-works') renderHowItWorks(progressNow)
  else if (page === 'query') renderQuery(progressNow)
  else if (page === 'trace') renderTrace(progressNow)
  else if (page === 'overview') renderOverview(taskStates(progressNow))
}

for (const b of document.querySelectorAll('#tabs button')) {
  b.addEventListener('click', () => {
    if (b.dataset.page === 'frame' && page === 'frame' && shown.url && framedUrl !== shown.url) frameTo(shown.url)
    openPage(b.dataset.page)
  })
}

connectPages({
  openPage,
  openInFrame: (url) => {
    openPage('frame')
    frameTo(url)
  },
})

// What the progress file last asked to be in front. The board moves only when this changes, so
// a person who opened another tab stays there until the agent shows something new.
let lastAsk = null

function applyPages(progress) {
  $('tabs').querySelector('[data-page="trace"]').hidden = !hasTrace(progress)
  const asked = PAGES.includes(progress?.page) ? progress.page : (allDone(progress) ? 'overview' : 'frame')
  const ask = JSON.stringify([asked, shown.key, progress?.query?.rev ?? null, progress?.trace?.rev ?? null])
  if (ask !== lastAsk) {
    lastAsk = ask
    openPage(asked)
  } else {
    fillPage() // the page in front picks up a change it shows (a new query, a step done)
  }
}

// ---- the progress file ----

let lastText = null
async function readProgress({ force = false } = {}) {
  let text = null
  try {
    const res = await fetch(`./${TOUR.progressFile}?t=${Date.now()}`, { credentials: 'include', cache: 'no-store' })
    text = res.ok ? await res.text() : ''
  } catch { return }
  if (text === lastText && !force) return
  lastText = text
  let progress = null
  try { progress = text ? JSON.parse(text) : null } catch { return } // a half-written file: wait for the next read
  if (progress !== null && typeof progress !== 'object') progress = null
  progressNow = progress
  renderSteps(progress)
  renderBrief(progress)
  renderShow(progress)
  applyPages(progress)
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
        pending = setTimeout(() => {
          // A save may have changed the model: "How it works" reads it again.
          forgetPackage()
          if (page === 'how-it-works') renderHowItWorks(progressNow)
          readProgress()
        }, 100)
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

// A watch-mode save that fails to compile is usually fixed by the next save a few seconds later,
// so the banner waits: it shows only when the status reports a failure for this package on a read
// at least TOUR.statusFailureSeconds after the read that first reported it, with no clean read
// between. A status read that fails carries no evidence either way and changes nothing.
let failingSince = null

async function pollStatus() {
  const status = await getJson('/api/v0/status')
  if (!status) return
  const mine = (status.loadErrors || []).find((e) => e.environment === ctx.environment && (e.package === ctx.package || !e.package))
  const now = Date.now()
  if (!mine) failingSince = null
  else if (failingSince === null) failingSince = now
  const banner = $('banner')
  if (!banner) return // inside another page's frame: no banner
  if (!mine || now - failingSince < TOUR.statusFailureSeconds * 1000) {
    banner.hidden = true
    return
  }
  $('banner-title').textContent = mine.stale
    ? 'The last save of the model has an error, so Publisher is still using the version before it.'
    : 'Publisher could not load your package.'
  $('banner-detail').textContent = mine.message || mine.lastError || 'No message.'
  banner.hidden = false
}

$('banner-toggle').addEventListener('click', () => {
  const detail = $('banner-detail')
  detail.hidden = !detail.hidden
  $('banner-toggle').setAttribute('aria-expanded', String(!detail.hidden))
  $('banner-toggle').textContent = detail.hidden ? 'Details' : 'Hide details'
})

// ---- the page ----

// Inside another page's frame (the Console's app viewer, or the board itself), the board does not
// try to fit: it is meant to have its own tab. It shows one line and a button, and reports its
// height the way a data app does, so the host sizes the frame to it.
let framed = false
try { framed = window.self !== window.top } catch { framed = true }
if (framed) {
  document.body.replaceChildren(h('p', { class: 'framed-note' },
    'The board works only in its own tab. ',
    h('a', { href: location.href, target: '_blank', rel: 'noopener', text: 'Open the board' })))
  document.body.classList.add('is-framed')
  const post = () => { try { window.parent.postMessage({ type: 'publisher:resize', height: Math.ceil(document.body.scrollHeight) + 24 }, '*') } catch {} }
  post(); setTimeout(post, 200)
}

if (!framed) {
  renderSteps(null)
  openPage('frame')
  readProgress()
  listen()
  setInterval(readProgress, TOUR.progressPollSeconds * 1000)
  pollStatus()
  setInterval(pollStatus, TOUR.statusPollSeconds * 1000)
}

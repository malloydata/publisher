// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// The tour bar: a light bar along the top of Publisher's own pages, which the agent drives by
// writing tour-progress.json into the package's public/ folder (board-steps.js describes the
// file). It shows:
//   1. The tour's steps in a strip: done steps as a checked dot, the current and next steps with
//      their titles, later steps as their number. Each step's goal is its tooltip.
//   2. Under it, the current step and its goal, what the agent just said (`show.summary`, up to
//      two lines, or `show.why` without one), and "Your turn": the person's numbered actions
//      (`show.do`, a list, or one string). While the agent works (`show.working`), a quiet
//      Working line with the time since it began takes Your turn's place.
//   3. Two tabs. This step is the Publisher page the agent is showing (`show.url`), in a
//      same-origin frame under the bar. All steps is every step, its goal and the pages shown in
//      it (board-pages.js); it is in front once every step is done, and at the stop between the
//      labs (`"current": "lab-break"`, TOUR.labBreak).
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
import { $, ctx, getJson, h, packagePageUrl, pkgApi, str } from './board-util.js'
import { connectPages, recordShown, renderOverview } from './board-pages.js'

// ---- the step strip ----

const taskById = new Map(TOUR.tasks.map((t, i) => [t.id, { ...t, index: i }]))
const labBreak = TOUR.labBreak

/** True when the progress file says the person is at the stop between the labs. */
const atBreak = (progress) => !!labBreak && progress?.current === labBreak.id

/** Each step's state, 'done' | 'now' | 'next' | 'later'. A step done, or current, marks every
 *  step before it done. The next step is the first one after the current step that is not done,
 *  or with no current step, the first one not done. Ids the list does not hold are ignored. */
function taskStates(progress) {
  const done = new Set((Array.isArray(progress?.done) ? progress.done : []).filter((id) => taskById.has(id)))
  const current = taskById.has(progress?.current) ? progress.current : null
  // At the break, every step of the lab before it is done, whatever `done` lists.
  if (atBreak(progress)) for (const t of TOUR.tasks) if (t.lab === labBreak.lab) done.add(t.id)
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

function renderSteps(states) {
  const items = []
  let lab = null
  for (const t of states) {
    if (lab !== null && t.lab !== lab) {
      items.push(h('li', { class: 'lab-split', 'aria-hidden': 'true' },
        h('span', { class: 'rule' }), h('span', { class: 'label', text: `Lab ${t.lab}` })))
    }
    lab = t.lab
    const withTitle = t.state === 'now' || t.state === 'next'
    items.push(h('li', {
      class: `step is-${t.state}`, 'data-task': t.id,
      title: `${t.number}. ${t.title} (${STATE_WORDS[t.state]}): ${t.goal}`,
      'aria-current': t.state === 'now' ? 'step' : null,
    },
    h('span', { class: 'dot', 'aria-hidden': 'true', text: t.state === 'done' ? '✓' : String(t.number) }),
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
// The page the tour bar last pointed the frame at: the step's page, or one reopened from All
// steps.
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

/** "Back to this step" when the frame is off the step's page; "Open in new tab" for whatever
 *  the frame shows. Both only while This step is in front. */
function syncControls() {
  const inFront = page === 'frame'
  const href = frameHref()
  // An address the tour bar cannot read means the frame left this server: that is off the page too.
  const away = !!(shown.url && ((framedUrl && framedUrl !== shown.url) || (home && href !== home)))
  $('back-to-step').hidden = !(inFront && away)
  const open = $('open-tab')
  const target = href && href !== 'about:blank' ? href : shown.url
  open.hidden = !(inFront && target)
  if (target) open.href = target
}

/** The page a progress file asks for, as a URL the tour bar may frame, or null. */
function showUrl(show) {
  const raw = str(show?.url)
  // The tour bar never frames itself: show the package page instead.
  const own = (u) => { try { return new URL(u).pathname.endsWith('/board.html') } catch { return false } }
  let url = raw ? onThisServer(raw) : null
  if (url && own(url)) url = packagePageUrl()
  return { raw, url }
}

function renderShow(progress, show, note) {
  const { raw, url } = showUrl(show)
  const offsite = $('offsite')
  offsite.hidden = !(raw && !url)
  if (raw && !url) {
    offsite.replaceChildren('This page is on another server, so it can only open in a new tab: ',
      h('a', { href: raw, target: '_blank', rel: 'noopener', text: raw }))
  }
  if (!url) return
  // A page shown at the break is filed under the lab's last step.
  const task = atBreak(progress) ? [...TOUR.tasks].reverse().find((t) => t.lab === labBreak.lab)?.id : str(progress?.current)
  recordShown(task || 'other', url, note)
  const key = `${url}\n${show.rev ?? ''}`
  if (key === shown.key) return
  const sameUrl = url === shown.url
  Object.assign(shown, { key, url })
  frameTo(url, { reload: sameUrl })
}

// ---- this step: what the agent just said, and the person's turn ----

const clean = (lines) => lines.map(str).map((s) => s.trim()).filter(Boolean)

/** One line, with the chat's inline marks drawn as the chat draws them: `code`, **bold** and
 *  *emphasis*. Built from text nodes, so nothing in the line is read as HTML. */
function marked(line) {
  const out = []
  const re = /`([^`]+)`|\*\*([^*]+)\*\*|\*([^*]+)\*/g
  let at = 0
  for (const m of line.matchAll(re)) {
    if (m.index > at) out.push(line.slice(at, m.index))
    if (m[1] !== undefined) out.push(h('code', { text: m[1] }))
    else if (m[2] !== undefined) out.push(h('strong', { text: m[2] }))
    else out.push(h('em', { text: m[3] }))
    at = m.index + m[0].length
  }
  if (at < line.length) out.push(line.slice(at))
  return out
}

/** The person's actions: `show.do` as a list, or one string. A string that numbers its own
 *  actions ("1. Click X. 2. Click Y.") is split on the numbers. */
function actions(raw) {
  if (Array.isArray(raw)) return clean(raw).map((s) => s.replace(/^\d+[.)]\s+/, '')).slice(0, 3)
  const one = str(raw).trim().replace(/^your turn\s*:\s*/i, '')
  if (!one) return []
  if (/^1[.)]\s/.test(one)) return clean(one.split(/(?:^|\s)\d+[.)]\s+/)).slice(0, 3)
  return [one]
}

function renderBrief(progress, show, states) {
  const now = states.find((t) => t.state === 'now')
  const allDone = states.every((t) => t.state === 'done')
  const line = $('step-line')
  if (atBreak(progress)) {
    line.replaceChildren(
      h('span', { class: 'step-num is-break', text: labBreak.title }),
      h('span', { class: 'goal', text: labBreak.goal }))
  } else if (now) {
    line.replaceChildren(
      h('span', { class: 'step-num', text: `Step ${now.number} of ${states.length}` }),
      h('strong', { text: now.title }),
      h('span', { class: 'goal', text: now.goal }))
  } else {
    line.replaceChildren(h('strong', { text: allDone ? 'Every step is done.' : 'Intro to Publisher' }),
      h('span', { class: 'goal', text: allDone
        ? 'All steps lists each page you saw. Click one to open it again.'
        : 'This bar says which step you are on and what to do next. Keep it open beside Claude Code.' }))
  }
  const summary = clean(Array.isArray(show?.summary) ? show.summary : []).slice(0, 2)
  const why = str(show?.why).trim()
  const lines = summary.length ? summary : why ? [why] : []
  const list = $('summary')
  list.replaceChildren(...lines.map((s) => h('li', {}, marked(s))))
  list.hidden = !lines.length
  const work = working(show)
  renderWorking(work)
  const todo = work ? [] : actions(show?.do)
  $('do').replaceChildren(...todo.map((s) => h('li', {}, marked(s))))
  $('turn').hidden = !todo.length
  return (lines[0] || '').replace(/\*\*|[`*]/g, '')
}

// ---- while the agent works ----

/** `show.working`, as { label, meanwhile, since }, or null without a label. `since` is a time in
 *  milliseconds, or null when it is missing or does not parse. */
function working(show) {
  const w = show?.working && typeof show.working === 'object' ? show.working : null
  const label = str(w?.label).trim()
  if (!label) return null
  const since = Date.parse(str(w.since))
  return { label, meanwhile: str(w.meanwhile).trim(), since: Number.isFinite(since) ? since : null }
}

let workingSince = null

/** m:ss since `since`; an hour or more reads h:mm:ss. A clock a little ahead reads 0:00. */
function elapsed(since) {
  const s = Math.max(0, Math.floor((Date.now() - since) / 1000))
  const mm = Math.floor(s / 60) % 60
  const ss = String(s % 60).padStart(2, '0')
  return s >= 3600 ? `${Math.floor(s / 3600)}:${String(mm).padStart(2, '0')}:${ss}` : `${mm}:${ss}`
}

function tickWorking() {
  const el = $('working-time')
  if (workingSince === null) { el.hidden = true; return }
  el.hidden = false
  el.textContent = elapsed(workingSince)
}

/** The Working line in place of Your turn, or nothing when the agent is not working. */
function renderWorking(work) {
  $('working').hidden = !work
  workingSince = work ? work.since : null
  if (!work) return
  $('working-label').replaceChildren(...marked(work.label))
  const meanwhile = $('working-meanwhile')
  meanwhile.replaceChildren(...marked(work.meanwhile))
  meanwhile.hidden = !work.meanwhile
  tickWorking()
}

// ---- the two tabs ----

let page = 'frame'
let progressNow = null

/** Bring `next` ('frame' or 'overview') to the front. */
function openPage(next) {
  page = next === 'overview' ? 'overview' : 'frame'
  frame.hidden = page !== 'frame' || !framedUrl
  $('page-overview').hidden = page !== 'overview'
  document.body.dataset.page = page
  for (const b of document.querySelectorAll('#tabs button')) {
    b.setAttribute('aria-current', b.dataset.page === page ? 'page' : 'false')
  }
  if (page === 'overview') renderOverview(taskStates(progressNow), { atBreak: atBreak(progressNow) })
  syncControls()
}

for (const b of document.querySelectorAll('#tabs button')) {
  b.addEventListener('click', () => openPage(b.dataset.page))
}
$('back-to-step').addEventListener('click', () => { if (shown.url) frameTo(shown.url) })

connectPages({
  openInFrame: (url) => {
    openPage('frame')
    frameTo(url)
  },
})

// What the progress file last asked to be in front. The tour bar moves only when this changes, so
// a person who opened the other tab stays there until the agent shows something new.
let lastAsk = null

function applyPage(states, progress) {
  const pause = atBreak(progress)
  const asked = pause || states.every((t) => t.state === 'done') ? 'overview' : 'frame'
  const ask = JSON.stringify([asked, shown.key])
  if (ask !== lastAsk) {
    lastAsk = ask
    openPage(asked)
  } else if (page === 'overview') {
    renderOverview(states, { atBreak: pause }) // a step done, or a page shown, while All steps is in front
  }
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
  if (progress === null || typeof progress !== 'object' || Array.isArray(progress)) progress = null
  progressNow = progress
  const show = progress?.show && typeof progress.show === 'object' ? progress.show : null
  const states = taskStates(progress)
  renderSteps(states)
  const note = renderBrief(progress, show, states)
  renderShow(progress, show, note)
  applyPage(states, progress)
}

// A hidden page closes its stream and opens a new one when shown again. Each open
// stream holds one of the browser's six connections to this server, across every
// tab, so a few background tabs would otherwise freeze any new page. On return the
// tour bar re-reads the progress file, which catches a save made while it was hidden.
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

// ---- the page ----

// Inside another page's frame (the Console's app viewer, or the tour bar's own frame), the tour
// bar does not try to fit: it is meant to have its own tab. It shows one line and a link, and
// reports its height the way a data app does, so the host sizes the frame to it.
let framed = false
try { framed = window.self !== window.top } catch { framed = true }
if (framed) {
  document.body.replaceChildren(h('p', { class: 'framed-note' },
    'The tour bar works only in its own tab. ',
    h('a', { href: location.href, target: '_blank', rel: 'noopener', text: 'Open it in a new tab' })))
  document.body.classList.add('is-framed')
  const post = () => { try { window.parent.postMessage({ type: 'publisher:resize', height: Math.ceil(document.body.scrollHeight) + 24 }, '*') } catch {} }
  post(); setTimeout(post, 200)
} else {
  $('banner-toggle').addEventListener('click', () => {
    const detail = $('banner-detail')
    detail.hidden = !detail.hidden
    $('banner-toggle').setAttribute('aria-expanded', String(!detail.hidden))
    $('banner-toggle').textContent = detail.hidden ? 'Details' : 'Hide details'
  })
  const states = taskStates(null)
  renderSteps(states)
  renderBrief(null, null, states)
  openPage('frame')
  readProgress()
  listen()
  setInterval(syncControls, 500)
  setInterval(tickWorking, 1000)
  setInterval(readProgress, TOUR.progressPollSeconds * 1000)
  pollStatus()
  setInterval(pollStatus, TOUR.statusPollSeconds * 1000)
}

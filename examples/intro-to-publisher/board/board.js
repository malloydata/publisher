// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// The tour board. It shows these, from board-steps.js and from Publisher:
//   1. The tour's tasks, each to do, now or done. The skill writes the progress file into public/;
//      Publisher's own model, reports and build plan can also mark a task done. Below them, links
//      to the package's reports.
//   2. "Your package": links that open the Console on the published model and on the package, and
//      "Open your app" once public/index.html answers. The Console's model page shows each
//      source's fields, descriptions, givens and access, so the board does not repeat them.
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
const taskById = new Map(TOUR.tasks.map((t, i) => [t.id, { ...t, index: i }]))

async function getJson(url) {
  try {
    const res = await fetch(url, { credentials: 'include', cache: 'no-store' })
    return res.ok ? await res.json() : null
  } catch {
    return null
  }
}

// ---- the published model ----

// The first model in TOUR.models that Publisher answers, with the givens it declares.
const modelP = (async () => {
  for (const path of TOUR.models) {
    try {
      const m = await P.model(path)
      return { path, givens: (m.givens || []).map((g) => g.name) }
    } catch (err) {
      if (err.status !== 404) return { path, givens: [], error: err }
    }
  }
  return null
})()

const hasGivens = (model) => (model?.givens || []).length > 0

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

// ---- "Your package" ----

const consoleUrl = (modelPath) => {
  const base = `/${encodeURIComponent(ctx.environment)}/${encodeURIComponent(ctx.package)}`
  return modelPath ? `${base}/${modelPath.split('/').map(encodeURIComponent).join('/')}` : base
}
const link = (href, text, cls) => h('a', { href, class: cls, target: '_blank', rel: 'noopener', text })

/** "Open your model" once Publisher answers one, "Open the package", and "Open your app" once
 *  public/index.html answers. */
async function renderPackage(model) {
  const res = await fetch('./index.html', { method: 'HEAD', credentials: 'include', cache: 'no-store' }).catch(() => null)
  const ok = model && !model.error
  document.getElementById('package-links').replaceChildren(...[
    ok ? h('li', {}, link(consoleUrl(model.path), 'Open your model')) : null,
    h('li', {}, link(consoleUrl(), 'Open the package')),
    res?.ok ? h('li', {}, link('./index.html', 'Open your app', 'app-button')) : null].filter(Boolean))
  document.getElementById('package-note').textContent = model?.error
    ? `Publisher could not read ${model.path}.`
    : ok ? '' : 'No model yet. "Open your model" appears as soon as the agent saves one.'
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
      ? 'Your last save did not compile. Publisher still serves the model from before it.'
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
  await renderTasks(model, progress)
  renderPackage(model)
  renderReports()
  setInterval(async () => { renderTasks(model, await readProgress()); renderPackage(model) }, TOUR.progressPollSeconds * 1000)
}

main()
pollStatus()
setInterval(pollStatus, TOUR.statusPollSeconds * 1000)

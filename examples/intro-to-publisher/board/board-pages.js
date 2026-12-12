// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// The tour bar's one page of its own, All steps: every step, its goal, and each Publisher page
// the agent showed in it, so a person can click back through the tour. The pages shown are kept
// in this browser's localStorage, one list per package.

import { TOUR } from './board-steps.js'
import { $, ctx, h } from './board-util.js'

/** Wired by board.js: open a Publisher page under the bar. */
let openInFrame = () => {}
export function connectPages(handlers) { openInFrame = handlers.openInFrame }

function frameLink(url, text) {
  return h('a', {
    class: 'link', href: url, text,
    onclick: (e) => { if (e.metaKey || e.ctrlKey || e.shiftKey) return; e.preventDefault(); openInFrame(url) },
  })
}

// The key keeps its old name so pages recorded by an earlier copy still show.
const pagesKey = `tour-board:pages:${ctx.environment}/${ctx.package}`

function seenPages() {
  try {
    const list = JSON.parse(localStorage.getItem(pagesKey) || '[]')
    return Array.isArray(list) ? list.filter((p) => p && typeof p.url === 'string') : []
  } catch { return [] }
}

/** Remember a page the agent showed, under the step it showed it in, with one line about it. */
export function recordShown(task, url, note) {
  const list = seenPages()
  const at = list.findIndex((p) => p.url === url && p.task === task)
  if (at >= 0) { if (note) list[at].why = note } else list.push({ task, url, why: note })
  try { localStorage.setItem(pagesKey, JSON.stringify(list.slice(-200))) } catch { /* storage full or off */ }
}

/** A name for a page the agent showed, from its address. */
function pageName(url) {
  let u
  try { u = new URL(url) } catch { return url }
  const parts = u.pathname.split('/').filter(Boolean).map(decodeURIComponent)
  const env = ctx.environment
  const pkg = ctx.package
  if (parts[0] === 'environments' && parts[2] === 'packages') {
    const where = parts[1] === env && parts[3] === pkg ? 'Your app' : `The ${parts[3]} app`
    return parts.length === 4 || parts[4] === 'index.html' ? where : `${where}: ${parts.slice(4).join('/')}`
  }
  if (parts[0] === env && parts[1] === pkg) {
    if (parts.length === 2) return 'The package page'
    const file = parts.slice(2).join('/')
    const source = u.searchParams.get('source')
    if (source) return `${file}: ${source}`
    return file
  }
  return decodeURIComponent(u.pathname + u.search)
}

const pageItem = (p) => h('li', {},
  frameLink(p.url, pageName(p.url)),
  typeof p.why === 'string' && p.why ? h('span', { class: 'note', text: p.why }) : null)

/** `atBreak`: the person is at the stop between the labs, so the page says the lab is done. */
export function renderOverview(states, { atBreak = false } = {}) {
  const root = $('page-overview')
  const seen = seenPages()
  const known = new Set(TOUR.tasks.map((t) => t.id))
  let lab = null
  const items = []
  for (const t of states) {
    if (t.lab !== lab) {
      lab = t.lab
      items.push(h('li', { class: 'ov-lab', text: `Lab ${lab}` }))
    }
    const pages = seen.filter((p) => p.task === t.id)
    items.push(h('li', { class: `ov-task is-${t.state}` },
      h('span', { class: 'dot', 'aria-hidden': 'true', text: t.state === 'done' ? '✓' : String(t.number) }),
      h('div', { class: 'ov-body' },
        h('h3', { text: `${t.number}. ${t.title}` }),
        h('p', { class: 'goal', text: t.goal || '' }),
        pages.length ? h('ul', { class: 'ov-pages' }, pages.map(pageItem)) : null)))
  }
  const loose = seen.filter((p) => !known.has(p.task))
  root.replaceChildren(h('div', { class: 'ov' },
    h('h2', { text: 'All steps' }),
    h('p', { class: 'lede', text: atBreak && TOUR.labBreak
      ? `${TOUR.labBreak.title}. Every step so far, and each page shown in it. Click a page to open it again.`
      : 'Every step of the tour, and each page shown in it. Click a page to open it again.' }),
    h('ol', { class: 'overview' }, items),
    loose.length ? h('div', { class: 'ov-loose' }, h('h3', { text: 'Other pages shown' }),
      h('ul', { class: 'ov-pages' }, loose.map(pageItem))) : null))
}

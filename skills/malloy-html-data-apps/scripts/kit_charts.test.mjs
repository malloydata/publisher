// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
// node --test kit_charts.test.mjs : the kit's charts, drawn against happy-dom with the kit's own d3.
import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { Window } from 'happy-dom'

const KIT = fileURLToPath(new URL('../assets/data-app/kit/', import.meta.url))
const window = new Window({ url: 'http://localhost/' })
for (const k of ['window', 'document', 'getComputedStyle', 'Node', 'Element', 'HTMLElement', 'SVGElement', 'CSS', 'navigator', 'matchMedia', 'location', 'MutationObserver', 'history']) {
  if (!(k in globalThis) || k === 'navigator') Object.defineProperty(globalThis, k, { value: k === 'window' ? window : window[k], configurable: true, writable: true })
}
for (const k of ['addEventListener', 'scrollX', 'scrollY', 'innerWidth']) globalThis[k] ??= typeof window[k] === 'function' ? window[k].bind(window) : window[k]
globalThis.ResizeObserver = class { observe() {} disconnect() {} }
globalThis.IntersectionObserver = class { observe() {} unobserve() {} disconnect() {} }
globalThis.requestAnimationFrame = (fn) => setTimeout(fn, 0)
// The kit's d3 is a UMD script the page loads before the modules: run it the same way.
new Function(readFileSync(`${KIT}vendor/d3.min.js`, 'utf8')).call(globalThis)
assert.ok(globalThis.d3, 'd3 loaded')
window.d3 = globalThis.d3 // core.js loads it only when the page has not
const C = await import(`${KIT}charts.js`)

function box() {
  const el = document.createElement('div')
  Object.defineProperty(el, 'clientWidth', { value: 600 })
  document.body.append(el)
  return el
}
const tip = () => [...document.querySelectorAll('.fx-tip')].find((t) => t.style.display === 'block')

test('a line chart with onPick shows the tooltip when the keyboard reaches a period', () => {
  const el = box()
  C.lines(el, ['2019', '2020', '2021'], [{ name: 'Birds', values: [3, 5, 8] }], { onPick: () => {}, tip: (i) => [`row ${i}`], pickHint: 'Pick it.' })
  const keys = [...el.querySelectorAll('.fx-keys [role="button"]')]
  assert.equal(keys.length, 3)
  keys[1].dispatchEvent(new window.FocusEvent('focus'))
  const shown = tip()
  assert.ok(shown, 'a tooltip is shown on focus')
  assert.deepEqual([...shown.children].map((c) => c.textContent), ['2020', 'row 1', 'Pick it.'])
  keys[1].dispatchEvent(new window.FocusEvent('blur'))
  assert.equal(tip(), undefined, 'blur hides it')
})

test("the model's docs read every doc spelling, the glued #(doc)Orders too", async () => {
  const { configure } = await import(`${KIT}state.js`)
  const { modelDocs } = await import(`${KIT}core.js`)
  configure({ model: 'm.malloy', pages: [{ id: 'p' }] })
  const note = (value) => ({ value })
  const field = (name, ...values) => ({ name, annotations: values.map(note) })
  globalThis.Publisher = {
    model: async () => ({
      sourceInfos: [{
        name: 'orders',
        annotations: [note('#(doc)Orders')],
        schema: { fields: [field('a', '#(doc) Spaced'), field('b', '#[doc] Square'), field('c', '#" Quoted'), field('d', '#"Glued'), field('e', '#(docs) Not a doc'), field('f', '# label=x')] },
      }],
    }),
  }
  const docs = await modelDocs()
  const o = docs.get('orders')
  assert.equal(o.doc, 'Orders')
  assert.deepEqual(Object.fromEntries(o.fields), { a: 'Spaced', b: 'Square', c: 'Quoted', d: 'Glued', e: undefined, f: undefined })
})

// A pointer event at (x, y) in the chart's own coordinates: happy-dom gives an SVG no screen offset, and with no
// createSVGPoint d3.pointer reads clientX and clientY less the (zero) bounding box and border.
window.SVGSVGElement.prototype.createSVGPoint = undefined
for (const k of ['clientLeft', 'clientTop']) Object.defineProperty(window.SVGElement.prototype, k, { get: () => 0, configurable: true })
const at = (type, x, y) => new window.MouseEvent(type, { clientX: x, clientY: y, bubbles: true })

test('a point chart opens the nearest point from 10px away, lights it first, and keeps each point a button', () => {
  const el = box()
  const picked = []
  C.scatterChange(el, [{ id: 'a', label: 'A', x: 10, y: 20 }, { id: 'b', label: 'B', x: 30, y: 5 }], { onPick: (id) => picked.push(id) })
  const dot = [...el.querySelectorAll('circle.fx-pt')].find((c) => c.__data__.id === 'a')
  const [cx, cy] = [Number(dot.getAttribute('cx')), Number(dot.getAttribute('cy'))]
  const surface = el.querySelector('rect.fx-near')
  assert.ok(surface, 'an invisible surface under the points')
  surface.dispatchEvent(at('mousemove', cx + 10, cy))
  assert.ok(dot.hasAttribute('data-near'), 'the nearest point is lit as the pointer approaches')
  assert.equal(surface.style.cursor, 'pointer')
  surface.dispatchEvent(at('click', cx + 10, cy))
  assert.deepEqual(picked, ['a'])
  surface.dispatchEvent(at('mousemove', cx + 40, cy + 40))
  assert.ok(!dot.hasAttribute('data-near'), 'too far: nothing is lit')
  surface.dispatchEvent(at('click', cx + 40, cy + 40))
  assert.deepEqual(picked, ['a'], 'and a click there opens nothing')
  assert.equal(dot.getAttribute('tabindex'), '0', 'the keyboard still reaches each point')
})

test('a line chart point under a marker line opens the point from 10px away, not the marker', () => {
  const el = box()
  const picked = []
  const marker = []
  C.lines(el, ['a', 'b', 'c'], [{ name: 'Right', values: [3, 5, 8] }], { onPick: (l) => picked.push(l), refs: [{ x: 'b', label: 'Change 1', onPick: () => marker.push('b') }] })
  const strip = el.querySelector('.fx-ref-hit')
  const cx = Number(strip.getAttribute('x')) + 5
  const dot = [...el.querySelectorAll('.fx-series circle')].find((c) => Math.abs(Number(c.getAttribute('cx')) - cx) < 0.5)
  const cy = Number(dot.getAttribute('cy'))
  strip.dispatchEvent(at('click', cx, cy - 10))
  assert.deepEqual([picked, marker], [['b'], []])
  strip.dispatchEvent(at('click', cx, cy - 40))
  assert.deepEqual([picked, marker], [['b'], ['b']], 'away from the point the marker opens')
})

test('?check=1 reads null in code as code, and still catches a null value', async () => {
  const { pageWords } = await import(`${KIT}core.js`)
  const main = document.createElement('main')
  main.innerHTML = '<p>Right: 81 of 88</p><pre>where: site_id is not null</pre><p>A view <code>x is null</code>.</p>'
  assert.ok(!/\bnull\b/.test(pageWords(main)), 'code text is left out')
  main.innerHTML += '<p>Typical query null</p>'
  assert.ok(/\bnull\b/.test(pageWords(main)), 'a value drawn as null is still caught')
})

test('?check=1 leaves code out by where it sits, so a value matching code text is still read', async () => {
  const { pageWords } = await import(`${KIT}core.js`)
  const main = document.createElement('main')
  document.body.append(main)
  main.innerHTML = '<p>Value: undefined.</p><code>defined</code>'
  assert.ok(/\bundefined\b/.test(pageWords(main)), 'undefined beside the code "defined" is still caught')
  main.innerHTML = '<p>Value: null</p><pre hidden>null</pre>'
  assert.ok(/\bnull\b/.test(pageWords(main)), 'a hidden code block does not hide a visible null')
  main.innerHTML = '<div><p>Fine</p><pre>x is null</pre><p style="display: none">NaN</p></div>'
  assert.ok(!/\bnull\b|NaN/.test(pageWords(main)), 'code and parts not drawn say nothing')
  main.remove()
})

test('?check=1 takes text a person wrote out whole, and still reads the same word drawn as a value', async () => {
  const { pageWords } = await import(`${KIT}core.js`)
  const main = document.createElement('main')
  document.body.append(main)
  const title = 'Say names repeat and best is undefined'
  main.innerHTML = `<p>Kept ${title}: 12 of 15 before.</p><a>${title}</a>`
  assert.ok(/\bundefined\b/.test(pageWords(main)), 'unquoted, the title reads as a value the page failed to draw')
  assert.ok(!/\bundefined\b/.test(pageWords(main, [title])), 'quoted, the title says nothing, wherever it sits')
  main.innerHTML += '<p>Typical query undefined</p>'
  assert.ok(/\bundefined\b/.test(pageWords(main, [title])), 'a value drawn as undefined is still caught')
  assert.equal(pageWords(main, ['', null, '  ']), pageWords(main), 'an empty quote takes nothing out')
  main.remove()
})

test("a card's SQL says so when its run was answered from somewhere else than the rows on screen", async () => {
  const { configure } = await import(`${KIT}state.js`)
  const { query } = await import(`${KIT}core.js`)
  const { queryList } = await import(`${KIT}blocks.js`)
  configure({ model: 'm.malloy', pages: [{ id: 'p' }] })
  // The rows came live; by the time the reader opens the SQL a stored table answers the same query.
  const servedBy = { kind: 'materialized', tableId: 'abcdef0123456789' }
  globalThis.Publisher = {
    query: async (_m, _q, o) => (Object.assign(o.meta, { servedFrom: null, path: null, executionTimeMs: 5 }), [{ n: 1 }]),
    queryFull: async (_m, q, o) => (Object.assign(o.meta, q.includes('moved') ? { servedFrom: 'database', path: { servedBy } } : { servedFrom: null, path: null }), { sql: 'SELECT 1' }),
  }
  const open = async (q) => {
    const rows = await query(q)
    const [card] = queryList([q], [rows])
    document.body.append(card)
    card.querySelector('.back__tab[data-lang="sql"]').click()
    await new Promise((r) => setTimeout(r, 20))
    const note = card.querySelector('.back__differs')
    const out = { sql: card.querySelector('.back__code').textContent, note: note.hidden ? null : note.textContent }
    card.remove()
    return out
  }
  assert.deepEqual(await open('run: s -> same'), { sql: 'SELECT 1', note: null }, 'the same place: no note')
  const moved = await open('run: s -> moved')
  assert.equal(moved.sql, 'SELECT 1')
  assert.equal(moved.note, 'This SQL is from a new run of the query, answered from materialized abcdef012345. The rows here were answered from live, so this is not the SQL that produced them.')
})

test('a block whose queries() throws on an update settles as an error, not still updating', async () => {
  const { configure } = await import(`${KIT}state.js`)
  const { block } = await import(`${KIT}blocks.js`)
  configure({ model: 'm.malloy', pages: [{ id: 'p' }] })
  globalThis.Publisher = { query: async () => [{ n: 1 }] }
  const main = document.createElement('main')
  main.id = 'main'
  document.body.append(main)
  const spec = { kicker: 'K', queries: () => ['run: s -> v'], draw: () => {}, headline: null }
  const el = block(spec)
  main.append(el)
  await el.__load()
  await el.__update({ ...spec, queries: () => { throw new Error('no such filter') } })
  assert.ok(!el.classList.contains('is-updating'), 'no longer updating')
  assert.match(el.querySelector('.state--error').textContent, /no such filter/)
  assert.equal(document.body.dataset.ready, 'true', 'markReady counts it')
  main.remove()
  delete document.body.dataset.ready
})

test('a point chart picks the point where it is drawn now, not where it was first placed', () => {
  const el = box()
  const picked = []
  C.scatterChange(el, [{ id: 'a', label: 'A', x: 10, y: 20 }, { id: 'b', label: 'B', x: 30, y: 5 }], { onPick: (id) => picked.push(id) })
  const dot = [...el.querySelectorAll('circle.fx-pt')].find((c) => c.__data__.id === 'a')
  // As a redraw's animation does, the point moves after the surface was set up.
  dot.setAttribute('cx', '300')
  dot.setAttribute('cy', '40')
  el.querySelector('rect.fx-near').dispatchEvent(at('click', 305, 40))
  assert.deepEqual(picked, ['a'])
})

test('a preset wholly before the data is an empty period, not a reversed one', async () => {
  const { resolve } = await import(`${KIT}period.js`)
  const span = { first: '2026-12-10', last: '2026-12-11' }
  assert.deepEqual(resolve({ preset: 'last_month' }, span), { from: '2026-11-01', to: '2026-12-01' })
  assert.deepEqual(resolve({ preset: 'last_28' }, span), { from: '2026-12-10', to: '2026-12-12' }, 'an overlapping preset is still held to the data')
})

test('a link to an entity page notes the page it left, as a click that calls open() does', async () => {
  const S = await import(`${KIT}state.js`)
  S.configure({ model: 'm.malloy', entities: { call: { key: 'call_id' } }, pages: [{ id: 'summary' }, { id: 'calls', lists: 'call' }, { id: 'call', entity: 'call' }] })
  const store = await import(`${KIT}store.js`)
  window.location.hash = ''
  store.init(S.fromHash('#/summary'), () => {})
  // An <a href={linkTo(...)}>: the browser writes the address and fires popstate; go() is never called.
  window.history.pushState(null, '', store.linkTo('call', 'c1'))
  window.dispatchEvent(new window.PopStateEvent('popstate'))
  assert.equal(store.state.page, 'call')
  assert.equal(store.cameFrom, 'summary')
})

test('a filter values menu stays open, with the focus on the value, while each tick redraws the controls', async () => {
  const S = await import(`${KIT}state.js`)
  const store = await import(`${KIT}store.js`)
  const { renderControls } = await import(`${KIT}controls.js`)
  S.configure({ model: 'm.malloy', filters: [{ key: 'tool', field: 'tool', label: 'Tool' }], pages: [{ id: 'summary', render: () => [] }] })
  S.setKnown({ tool: ['get_context', 'execute_query'] })
  const bar = document.createElement('div')
  document.body.append(bar)
  store.init(S.fromHash('#/summary'), () => renderControls(bar, store.state))
  renderControls(bar, store.state)
  ;[...bar.querySelectorAll('button')].find((b) => b.textContent === 'Filter').click()
  document.querySelector('.menu .menu__row--next').click()
  const value = (name) => [...document.querySelectorAll('.menu .menu__row')].find((b) => b.textContent.includes(name))
  value('get_context').focus()
  value('get_context').click()
  assert.deepEqual(store.state.filters.tool, ['get_context'])
  assert.ok(document.querySelector('.menu'), 'the menu is still open after the redraw')
  assert.equal(document.activeElement, value('get_context'), 'and the focus is where it was')
  value('execute_query').click()
  assert.deepEqual(store.state.filters.tool, ['get_context', 'execute_query'])
  const filterBtn = [...bar.querySelectorAll('button')].find((b) => b.textContent === 'Filter')
  assert.equal(filterBtn.getAttribute('aria-expanded'), 'true')
  ;[...document.querySelectorAll('.menu button')].find((b) => b.textContent === 'Done').click()
  assert.equal(document.querySelector('.menu'), null, 'Done closes it')
  bar.remove()
})

test('a block drawn again in place gives the focus back: to the same row, and inside an open drawer', async () => {
  const { configure } = await import(`${KIT}state.js`)
  const { block } = await import(`${KIT}blocks.js`)
  configure({ model: 'm.malloy', pages: [{ id: 'p' }] })
  globalThis.Publisher = { query: async (_m, q) => [{ n: q.length }] }
  const main = document.createElement('main')
  main.id = 'main'
  document.body.append(main)
  const draw = (rs, body) => body.append(Object.assign(document.createElement('table'), { innerHTML: `<tbody><tr tabindex="0" data-focus="row:a" aria-label="a: ${rs[0][0].n}"><td>a</td></tr><tr tabindex="0" data-focus="row:b"><td>b</td></tr></tbody>` }))
  const spec = { kicker: 'K', queries: () => ['run: s -> v'], draw, headline: null }
  const el = block(spec)
  main.append(el)
  await el.__load()
  el.querySelector('tr[data-focus="row:a"]').focus()
  await el.__update({ ...spec, queries: () => ['run: s -> v + filter'] })
  assert.equal(document.activeElement?.dataset.focus, 'row:a', 'the redrawn row has the focus')
  el.querySelector('.how').click()
  assert.ok(el.querySelector('.back').contains(document.activeElement), 'opening the drawer focuses inside it')
  await el.__update({ ...spec, queries: () => ['run: s -> v + another'] })
  assert.ok(el.classList.contains('is-open'))
  assert.equal(document.activeElement, el.querySelector('.back__close'), 'the focus stays inside the open drawer')
  main.remove()
})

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
for (const k of ['window', 'document', 'getComputedStyle', 'Node', 'Element', 'HTMLElement', 'SVGElement', 'CSS', 'navigator', 'matchMedia', 'location', 'MutationObserver']) {
  if (!(k in globalThis) || k === 'navigator') Object.defineProperty(globalThis, k, { value: k === 'window' ? window : window[k], configurable: true, writable: true })
}
globalThis.ResizeObserver = class { observe() {} disconnect() {} }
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

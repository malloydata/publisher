// What every page uses: asking the model, building the page, and writing a value as a person reads it.
// The page is built with DOM calls only: no value from the model passes through innerHTML.

export const MODEL = 'index.malloy'

/** A value as a Malloy string, safe inside a query. */
export const lit = (v) => `'${String(v).replace(/\\/g, '\\\\').replace(/'/g, "\\'").replace(/[\r\n]+/g, ' ')}'`

// The same question is asked of the server once a visit; one that failed may be asked again.
const asked = new Map()
export function ask(query) {
  if (!asked.has(query)) {
    const rows = window.Publisher.query(MODEL, query)
    asked.set(query, rows)
    rows.catch(() => asked.delete(query))
  }
  return asked.get(query)
}

/** An element: h('a', { href }, 'text', otherElement). null and false children are left out. */
export function h(tag, props, ...kids) {
  const el = document.createElement(tag)
  for (const [k, v] of Object.entries(props || {})) {
    if (v == null || v === false) continue
    if (k.startsWith('on')) el.addEventListener(k.slice(2), v)
    else el.setAttribute(k === 'cls' ? 'class' : k, v === true ? '' : v)
  }
  el.append(...kids.flat(9).filter((k) => k != null && k !== false).map((k) => (k instanceof Node ? k : String(k))))
  return el
}

/** A part of a page. It asks for its own rows, so one part that fails leaves the others standing. */
export function section(title, about, load, draw) {
  const body = h('div', { cls: 'body' })
  const run = async () => {
    body.replaceChildren(h('p', { cls: 'wait' }, 'Loading'))
    body.setAttribute('aria-busy', 'true')
    try {
      const rows = await load()
      body.replaceChildren(...[draw(rows)].flat(9).filter(Boolean))
    } catch (e) {
      body.replaceChildren(failed(e, run))
    }
    body.removeAttribute('aria-busy')
  }
  run()
  return h('section', { cls: !title && 'plain' }, title && h('h2', {}, title), about && h('p', { cls: 'muted' }, about), body)
}

export const failed = (e, again) => h('div', { cls: 'failed', role: 'alert' }, 'This part could not be read.',
  h('pre', {}, String(e?.message || e).slice(0, 600)), h('button', { type: 'button', onclick: again }, 'Try again'))

/** A table. Each column is { h: heading, get: (row) => value or element, n: a number column, fit: its values stay on one line }. */
export const table = (cols, rows) => h('div', { cls: 'scroll', tabindex: 0, role: 'group' }, h('table', { cls: 'stack' },
  h('thead', {}, h('tr', {}, cols.map((c) => h('th', { scope: 'col', cls: (c.n && 'n') || (c.fit && 'fit') }, c.h)))),
  h('tbody', {}, rows.map((r) => h('tr', {}, cols.map((c) => h('td', { cls: (c.n && 'n') || (c.fit && 'fit'), 'data-h': c.h }, h('span', {}, c.get(r)))))))))

/** Label and value pairs. A pair with no value is left out. */
export const facts = (pairs) => h('dl', { cls: 'facts' }, pairs.filter(([, v]) => v != null && v !== '')
  .map(([k, v]) => h('div', {}, h('dt', {}, k), h('dd', {}, v))))

/** The headline numbers: { label, now, was, tone, more }. */
export const numbers = (cards) => h('div', { cls: 'nums' }, cards.map((c) => h('div', { cls: 'num' },
  h('div', { cls: 'num__label' }, c.label), h('div', { cls: 'num__now' }, c.now),
  c.was && h('div', { cls: `num__was ${c.tone || ''}` }, c.was), c.more && h('div', { cls: 'small muted' }, c.more))))

/** "4 of 6" over a bar of that share. */
export const share = (n, of, tone) => (of ? h('span', { cls: 'share' }, h('span', { cls: 'share__bar', 'aria-hidden': 'true' },
  h('span', { cls: tone, style: `width:${(100 * n) / of}%` })), `${n} of ${of}`) : h('span', { cls: 'muted' }, 'not measured'))

export const tag = (text, tone) => h('span', { cls: `tag ${tone || ''}` }, text)
export const code = (text) => h('pre', { cls: 'code' }, text)
/** Words with the marks around code taken off. */
export const plainCode = (s) => (typeof s === 'string' ? s.replace(/`([^`\n]+)`/g, '$1') : s)
export const text = (value) => h('div', { cls: 'text' }, plainCode(value))

/** What an agent wrote. Its bold words and its tables are drawn, and everything else stays as it was typed. */
export function prose(value) {
  const inline = (s) => s.split(/\*\*(.+?)\*\*/g).map((x, i) => (i % 2 ? h('strong', {}, plainCode(x)) : plainCode(x)))
  const cells = (l) => l.trim().replace(/^\||\|$/g, '').split('|').map((x) => x.trim())
  // A query in a fence is drawn as code. A cut answer may have lost the end of the last one.
  const blocks = value.split(/```\w*\n([\s\S]*?)(?:```|$)/g)
  if (blocks.length > 1) return h('div', {}, blocks.map((b, i) => (i % 2 ? code(b.trimEnd()) : b.trim() && prose(b.trim()))))
  const parts = []
  for (const line of value.split('\n')) {
    const isRow = /^\s*\|/.test(line), last = parts.at(-1)
    if (last?.isRow === isRow) last.lines.push(line)
    else parts.push({ isRow, lines: [line] })
  }
  return h('div', { cls: 'narrow' }, parts.map(({ isRow, lines }) => { const rows = lines.map(cells)
    return isRow && rows.length > 2 && rows[1].every((c) => /^:?-+:?$/.test(c)) ? table(rows[0].map((n, i) => ({ h: inline(n), get: (r) => inline(r[i] ?? '') })), rows.slice(2)) : text(inline(lines.join('\n').trim())) }))
}

/** Long text, cut, with a way to see all of it. */
export function long(value, draw = code, max = 700) {
  const all = String(value ?? '')
  const some = all.slice(0, max).split('\n').slice(0, max / 50).join('\n')
  if (some === all) return draw(all)
  const box = h('div', {}, draw(`${some} ...`))
  box.append(h('button', { type: 'button', cls: 'small', onclick: () => box.replaceChildren(draw(all)) }, `Show all ${count(all.length)} characters`))
  return box
}

/** A list to choose from, which opens the chosen one's address. */
export const picker = (label, options, current) => h('label', { cls: 'pick' }, label, h('select', { onchange: (e) => { location.hash = e.target.value } },
  options.map(([href, name]) => h('option', { value: href, selected: href === current }, name))))

// ---- queries, as the speed pages sort and group them

/** The ones that failed first, so a short list never hides one, then the slowest. */
export const worstFirst = (rows, failed, time) => [...rows].sort((a, b) => failed(b) - failed(a) || time(b) - time(a) || (a.query_id < b.query_id ? -1 : 1))

/** What is known of a measured query: 'changed' (its time or its answer), 'same' (both seen to be the same), or else 'unknown'. */
export const compares = (r) => (['faster', 'slower'].includes(r.move) || r.same_rows === false ? 'changed' : r.move === 'same' && r.same_rows === true ? 'same' : 'unknown')

// An edit kept on search is tested again on answers, as a second row: the same model of the same run. With several, the row stands for all of them.
const isEdit = (c, stage) => c.stage === stage && c.model_version !== c.base_model_version      // a row that only says something made no model
export const testedAgain = (c, changes) => (isEdit(c, 'search') ? changes.find((x) => isEdit(x, 'answer') && x.run_id === c.run_id && x.model_version === c.model_version) : undefined)
/** The changes with each edit once, as answers settled it. */
export function oncePerEdit(changes) {
  const settled = new Map(changes.filter((c) => c.result === 'kept' && testedAgain(c, changes)).map((c) => [c.run_id, testedAgain(c, changes).result]))
  return changes.filter((c) => !testedAgain(c, changes)).map((c) => (c.stage === 'search' && c.result === 'kept' && settled.has(c.run_id) ? { ...c, result: settled.get(c.run_id) } : c))
}

// ---- values

export const count = (n) => Number(n).toLocaleString('en-US')
export const plural = (n, one, many = `${one}s`) => `${count(n)} ${n === 1 ? one : many}`
// The rows hold UTC. A reader sees their own time.
const at = (v, o) => new Intl.DateTimeFormat('en-US', { month: 'short', day: 'numeric', ...o }).format(new Date(v))
export const day = (v) => (v ? at(v, { year: 'numeric' }) : null)
const toMinute = (v) => at(v, { year: 'numeric', hour: 'numeric', minute: '2-digit' })
let twins = new Set()
/** Takes the times the runs started. Those that share a minute are written with their seconds, wherever they stand. */
export function tellApart(times) { const seen = times.map(toMinute); twins = new Set(times.filter((v) => seen.filter((m) => m === toMinute(v)).length > 1)) }
export const when = (v) => (v ? at(v, { hour: 'numeric', minute: '2-digit', ...(twins.has(v) && { second: '2-digit' }) }) : null)
const short = (n) => (n >= 100 ? count(Math.round(n)) : String(Number(n.toPrecision(2))))
export const ms = (v) => (v == null ? null : v < 995 ? `${Math.round(v)} ms` : v < 120000 ? `${Number((v / 1000).toFixed(v < 9950 ? 2 : 1))} s` : `${Math.round(v / 60000)} min`)
export function bytes(v) {
  if (v == null) return null
  const i = v < 1 ? 0 : Math.min(5, Math.floor(Math.log10(v) / 3))
  return `${short(v / 1000 ** i)} ${['bytes', 'KB', 'MB', 'GB', 'TB', 'PB'][i]}`
}
/** Dollars. An unknown cost is said to be unknown, never shown as 0. */
export const usd = (v) => (v == null ? 'cost not known' : v === 0 ? '$0' : v < 0 ? `-${usd(-v)}` : v < 0.0001 ? 'under $0.0001' : v < 0.1 ? `$${Number(v.toPrecision(2))}` : `$${v.toFixed(2)}`)
export const percent = (v) => (v == null ? 'not known' : `${Math.round(v * 100)}%`)
export const sum = (rows, f) => rows.reduce((a, r) => a + f(r), 0)
export const json = (v) => { try { return JSON.parse(v) } catch { return null } }

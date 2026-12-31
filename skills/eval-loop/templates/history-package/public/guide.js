// The guided walk-throughs: "Show me around". A guide is a list of steps; each names a page of the app, a thing on it
// and a short bubble of text. The thing is ringed, the rest of the page dimmed a little, and the bubble points at it,
// with Back, Next and End. A step can ask for a click on the ringed thing: the click opens the next page and the guide
// follows. The guide's name is in the address (?guide=quality) and its step in sessionStorage, so it survives a page
// change and a reload. A step whose thing is not on its page is skipped.
//
// The two guides follow one real case from the rows, never a fixed id: the quality guide one question that was wrong
// at the measurement the latest is compared with and right at the latest, after a kept change aimed at it; the latency guide the query that
// took the most time at the first replay and is answered from a stored table at the latest. The pickers and the step
// lists are plain functions (tested in words.test.mjs); the engine at the end is the only part that touches the page.
import { countText, secs, isTrue, verdictKey, diffFiles } from './words.js'

const arr = (x) => (Array.isArray(x) ? x : [])
const num = (v) => (v === null || v === undefined || v === '' ? null : Number(v))
const rate = (failed, attempts) => (num(attempts) > 0 ? num(failed) / num(attempts) : null)
const short = (name) => String(name || '').split(':')[0].trim() || 'A change'

export const GUIDES = {
  quality: { title: 'One question, from wrong to right', say: 'Follow one question an earlier measurement got wrong, to the change that fixed it.' },
  latency: { title: 'One slow query, made fast', say: 'Follow the slowest query of the first replay, to the stored table that made it fast.' },
}

// ---- Which question, which query ----
/** How many lines a change's diff adds: a small change is easy to read when the guide rings it. */
const addedLines = (diff) => diffFiles(diff).reduce((n, f) => n + f.lines.filter((l) => l.kind === 'add').length, 0)
/**
 * The question the quality guide follows, or null when none qualifies (the guide is then hidden). A good example is
 * one the loop itself would call fixed:
 *
 * 1. It was wrong on every try of the earlier measurement and right on every try of the latest. A question right on
 *    some tries and wrong on others is unstable, and is never picked. (`firstTries` and `latestTries` are every
 *    try's answers; with neither given, only the try each measurement opens is read.)
 * 2. A kept quality change aimed at it and made it wrong less often, and the change was kept between the two
 *    measurements: the first one's model did not have it and the latest one's does (state_n, change_n). A change both
 *    models have explains nothing of what moved between them.
 * 3. That change added a field the later answer's query uses and the earlier one does not (`usedAddition`), so the
 *    guide has a line of the change to ring and a query that uses it. When no question passes this, the ones that
 *    pass 1 and 2 are taken instead, and the guide says only what is true of them (qualitySteps).
 *
 * Preferred, in order: at first, search missed a field it needed, or had nothing to find because the model lacked
 * the definition; then the change that adds the fewest lines; then the newest change; then the question id, so the
 * pick is stable.
 * `first` and `latest` are quality_history rows, the latest and the one it is compared with (words.js comparedPair); the answers are answers -> by_question rows; `evidence` is
 * candidate_evidence -> by_question; `markers` is kept_changes -> markers; `edits` are the kept changes' model_edits
 * rows (candidate_id, diff).
 */
export function pickQuestion({ first, latest, firstAnswers, latestAnswers, evidence, markers, firstTries = null, latestTries = null, edits = [] }) {
  if (!first || !latest || !first.open_run_id || first.open_run_id === latest.open_run_id) return null
  if (!isTrue(latest.edit_between)) return null
  const between = (m) => num(m.change_n) > (num(first.state_n) || 0) && num(m.change_n) <= (num(latest.state_n) || 0)
  const kept = new Map(arr(markers).filter((m) => m.kind === 'quality' && between(m)).map((m) => [m.candidate_id, m]))
  const after = new Map(arr(latestAnswers).map((a) => [a.qid, a]))
  // Every try of a measurement gave this verdict for the question. With no tries given, the opening try stands alone.
  const every = (tries, qid, want) => !tries || arr(tries).every((t) => { const a = arr(t).find((x) => x.qid === qid); return a && !a.no_golden && verdictKey(a) === want })
  const options = []
  for (const a of arr(firstAnswers)) {
    if (a.no_golden || ['right', 'none'].includes(verdictKey(a))) continue
    const later = after.get(a.qid)
    if (!later || verdictKey(later) !== 'right') continue
    if (!every(firstTries, a.qid, 'wrong') || !every(latestTries, a.qid, 'right')) continue
    const aims = arr(evidence).filter((e) => e.qid === a.qid && isTrue(e.is_target) && kept.has(e.candidate_id) && rate(e.candidate_failed, e.candidate_attempts) < rate(e.base_failed, e.base_attempts))
      .map((e) => ({ e, m: kept.get(e.candidate_id), gain: rate(e.base_failed, e.base_attempts) - rate(e.candidate_failed, e.candidate_attempts) }))
      .sort((x, y) => num(y.m.change_n) - num(x.m.change_n))
    if (!aims.length) continue
    const { e, m, gain } = aims[0]
    const diff = arr(edits).find((x) => x.candidate_id === e.candidate_id)?.diff
    options.push({ qid: a.qid, question: a.question || later.question || e.question || a.qid, firstKey: a.key, latestKey: later.key, firstVerdict: verdictKey(a),
      candidateId: e.candidate_id, change: short(m.candidate_name), changeN: num(m.change_n), gain, missed: String(a.retrieval_group || '').startsWith('missed'),
      nothing: a.retrieval_state === 'nothing_to_find', addition: diff ? usedAddition(diff, later.final_query, a.final_query) : null, added: diff ? addedLines(diff) : null })
  }
  const used = options.filter((o) => o.addition)
  const pool = used.length ? used : options
  const big = 1e9
  pool.sort((x, y) => Number(y.missed || y.nothing) - Number(x.missed || x.nothing) || (x.added ?? big) - (y.added ?? big) || y.changeN - x.changeN || String(x.qid).localeCompare(String(y.qid)))
  return pool[0] || null
}

/** The first field the answer needed that search did not return: { need, name, kind, source }, or null. */
export function missedField(needs) {
  const n = arr(needs).find((x) => x.found === false || x.found === 'false')
  if (!n) return null
  const [kind, source, ...rest] = String(n.need).split('|')[0].trim().split(':')
  return { need: n.need, name: rest.join(':') || source, kind: n.kind || kind, source }
}

const usesName = (query, name) => new RegExp(`(^|[^\\w.])${name}\\b`).test(String(query || ''))
/** The added lines around line `i` of a file's diff lines: the run of added lines it is in, less blank ones at its ends. */
function addedRun(lines, i) {
  let from = i
  let to = i
  while (from > 0 && lines[from - 1].kind === 'add') from -= 1
  while (to < lines.length - 1 && lines[to + 1].kind === 'add') to += 1
  while (from < i && !lines[from].text.slice(1).trim()) from += 1
  while (to > i && !lines[to].text.slice(1).trim()) to -= 1
  return { from, to }
}
/**
 * The part of a change's diff the later answer used: the first field the change added (`+  name is …`) that the later
 * query names and the earlier one does not. { name, file, from, to }: `from` and `to` index the file's diffFiles lines,
 * so the app can ring them. Null when the later query uses nothing the change added.
 */
export function usedAddition(diff, laterQuery, earlierQuery = '') {
  for (const f of diffFiles(diff)) {
    for (let i = 0; i < f.lines.length; i += 1) {
      const l = f.lines[i]
      const m = l.kind === 'add' && /^\+\s*(?:(?:dimension|measure):\s*)?(\w+)\s+is\b/.exec(l.text)
      if (m && usesName(laterQuery, m[1]) && !usesName(earlierQuery, m[1])) {
        const run = addedRun(f.lines, i)
        // Whether it came with a description (#(doc)), and whether it is a measure (the nearest field kind above it).
        const doc = f.lines.slice(run.from, i + 1).some((x) => /#\(doc\)/.test(x.text))
        const kind = /measure:/.test(l.text) ? 'measure' : /dimension:/.test(l.text) ? 'dimension'
          : (f.lines.slice(0, i).reverse().map((x) => /^\S?\s*(measure|dimension):/.exec(x.text)?.[1]).find(Boolean) || null)
        return { name: m[1], file: f.path, doc, kind, ...run }
      }
    }
  }
  return null
}

/**
 * The query the latency guide follows, or null. It took the most of the first replay's time (its time times how often
 * it runs), and at the latest replay a stored table answers it, faster. The change is the first kept latency change
 * whose replay answered it from a table where the replay before had none, with the same rows. `firstTimings` and
 * `latestTimings` are timings -> by_query of the two replays; `pairs` is query_pairs -> by_query.
 */
export function pickSlowQuery({ first, latest, firstTimings, latestTimings, pairs, markers }) {
  if (!first || !latest || first.open_run_id === latest.open_run_id) return null
  const kept = new Map(arr(markers).filter((m) => m.kind === 'latency').map((m) => [m.candidate_id, m]))
  const now = new Map(arr(latestTimings).map((t) => [t.query_id, t]))
  const cost = (t) => num(t.weighted_ms) ?? (num(t.median_ms) ?? 0) * (num(t.times_run) ?? 1)
  const options = []
  for (const t of arr(firstTimings)) {
    const l = now.get(t.query_id)
    if (t.error || !(num(t.median_ms) > 0) || !l || l.error || !l.stored_table || !(num(l.median_ms) < num(t.median_ms))) continue
    const p = arr(pairs).filter((x) => x.query_id === t.query_id && kept.has(x.candidate_id) && !x.base_table_id && x.candidate_table_id && isTrue(x.same_rows))
      .sort((x, y) => num(kept.get(x.candidate_id).change_n) - num(kept.get(y.candidate_id).change_n))[0]
    if (!p) continue
    const m = kept.get(p.candidate_id)
    options.push({ queryId: t.query_id, text: String(t.query_text || p.query_text || t.query_id).trim(), firstMs: num(t.median_ms), latestMs: num(l.median_ms), timesRun: num(t.times_run),
      changeMs: num(p.candidate_ms), candidateId: p.candidate_id, candidateRunId: p.candidate_run_id, change: short(m.candidate_name), cost: cost(t) })
  }
  options.sort((x, y) => y.cost - x.cost || String(x.queryId).localeCompare(String(y.queryId)))
  return options[0] || null
}

/** Whether every query of a change's replay gave the same rows as the replay without it. Null when none was compared. */
export function allSameRows(pairs, candidateId, runId) {
  const mine = arr(pairs).filter((p) => p.candidate_id === candidateId && (!runId || p.candidate_run_id === runId) && !p.candidate_error && !p.base_error)
  return mine.length ? mine.every((p) => isTrue(p.same_rows)) : null
}

/**
 * The table annotation in a change's diff that built the table answering a query: { line, on, file, from, to }, or
 * null. `builds` are the change's built_tables rows: the one whose query_ids name the query says which table. A
 * `#(materialize)` sits on a source (`source: x`) or a view (built as `<source>__<view>__view`); a `#(rollup)` on a
 * measure (built as `<source>__rollup__…`). `from` and `to` index the file's diffFiles lines: the note to the line
 * that declares what it sits on.
 */
export function annotationFor(diff, builds, queryId) {
  const b = arr(builds).find((x) => String(x.query_ids || '').split(',').map((s) => s.trim()).includes(queryId))
  if (!b) return null
  for (const f of diffFiles(diff)) {
    let inside = null
    const lines = f.lines
    for (let i = 0; i < lines.length; i += 1) {
      const l = lines[i]
      const text = l.kind === 'hunk' ? (/^@@.*?@@\s?(.*)$/.exec(l.text)?.[1] ?? '') : l.kind === 'del' ? '' : l.text.slice(1)
      const src = /^\s*source:\s*(\w+)/.exec(text)
      if (src) inside = src[1]
      const tag = l.kind === 'add' && /^\s*#\((materialize|rollup)\)/.exec(text)
      if (!tag) continue
      let j = i + 1
      while (j < lines.length && (lines[j].kind === 'del' || lines[j].kind === 'hunk' || /^\s*(#|\/\/|$)/.test(lines[j].text.slice(1)))) j += 1
      const next = j < lines.length ? lines[j].text.slice(1) : ''
      const s = /^\s*source:\s*(\w+)/.exec(next)?.[1]
      const v = /^\s*view:\s*(\w+)/.exec(next)?.[1]
      const target = s || (v && inside ? `${inside}__${v}__view` : null)
      const hit = tag[1] === 'materialize' ? target && b.source === target : inside && String(b.source).startsWith(`${inside}__rollup__`)
      if (hit) return { line: text.trim(), on: s ? `the ${s} source` : v ? `the ${v} view` : `a measure on ${inside}`, file: f.path, from: i, to: j < lines.length ? j : i }
    }
  }
  return null
}

// ---- The steps ----
// A step: { at: [page, id], find: what to ring, say: the bubble, click: true when a click on it opens the next step }.
// `find` is { guide: name } (an element with data-guide="name"), with `qid`, `need`, `candidate` or `measurement` to
// pick one of several (`query` too), `title: true` for its block's headline; or { diff: { file, from, to } } for lines
// of a change's diff.
const ofN = (p) => `${countText(p.right_every)} of ${p.answers}`
const VERDICT = { wrong: 'wrong', human: 'left for a person to decide, so neither right nor wrong yet' }

/**
 * The quality guide's steps. `p` is pickQuestion's pick plus { first, latest, missed, addition, lacks }: `missed`
 * the first field search did not return (missedField), `addition` the field the change added that the later query
 * uses (null when it used none: the two bubbles about it then say only what the change did and that the answer was
 * right), `lacks` the terms the model did not define when the first answer had nothing to find.
 */
/**
 * What became, at the later answer, of the field search missed at the first: search returned it this time, still did
 * not, or the ways to answer the question on the changed model no longer read it. From the later answer's needs
 * (`p.lateNeeds`, retrieval_needs rows), so the guide claims only what the record holds. Empty with no missed field, and when the later answer's needs were not recorded.
 */
export function missedLater(p) {
  if (!p?.missed || !arr(p.lateNeeds).length) return ''
  const id = (x) => String(x ?? '').split('|')[0].trim()
  const name = `\`${p.missed.name}\``
  const n = arr(p.lateNeeds).find((x) => id(x.need) === id(p.missed.need))
  if (!n) return ` The ways to answer it on the changed model do not read ${name}.`
  return n.found === true || n.found === 'true' ? ` Search returned ${name} this time.` : ` Search still did not return ${name}: the agent got there with other fields.`
}
export function qualitySteps(p) {
  const tries = String(p.first.right_tries || '').split(',').filter(Boolean).length
  const steps = [
    { at: ['overview'], find: { guide: 'quality-first-point' }, click: true,
      say: `This is the measurement before the change: ${ofN(p.first)} ${tries > 1 ? `questions right on ${tries === 2 ? 'both of its two' : `every one of its ${tries}`} tries` : 'answers right'}. Click the point to open it.` },
    { at: ['measurement', p.first.open_run_id], find: { guide: 'not-right', qid: p.qid }, click: true,
      say: 'These are the answers it did not get right. We will follow this one. Click it to open the answer.' },
    { at: ['answer', p.firstKey], find: { guide: 'answer-pair' },
      say: `The agent’s answer is on the left, the right answer on the right. The verdict: ${VERDICT[p.firstVerdict] || 'not right'}.` },
    // What search did for the first answer, in what is true of it: the model lacked the definition (there was
    // nothing to find), search missed a field that exists, or search returned everything.
    p.nothing
      ? { at: ['answer', p.firstKey], find: { guide: 'answer-needs' },
        say: `The model did not define ${arr(p.lacks).length ? arr(p.lacks).map((t) => `\`${t}\``).join(' or ') : 'a term the question rests on'}, so there was no field for search to return, and the agent worked from other fields.` }
      : p.missed
        ? { at: ['answer', p.firstKey], find: { guide: 'answer-needs', need: p.missed.need },
          say: `The answer needed \`${p.missed.name}\`, a ${p.missed.kind || 'field'} on ${p.missed.source}. Search did not return it, so the agent worked from other fields.` }
        : { at: ['answer', p.firstKey], find: { guide: 'answer-needs' },
          say: 'Search returned everything this answer needed. The agent still built the answer wrong.' },
    { at: ['answer', p.firstKey], find: { guide: 'answer-over-time', candidate: p.candidateId }, click: true,
      say: `${p.change} aimed to fix this question, and the loop kept it. Click it to see what it changed in the model.` },
    p.addition
      ? { at: ['candidate', p.candidateId], find: { diff: p.addition },
        // The field search missed and the field the change added can be two fields: say so, or the
        // reader expects the change to have made search return the first.
        say: `${p.missed && p.missed.name !== p.addition.name ? `The field search missed was \`${p.missed.name}\`. This change added another one` : 'This change added a new field'}, \`${p.addition.name}\`${p.addition.doc ? `, with a description that says what it ${p.addition.kind === 'measure' ? 'counts' : 'means'}` : ''}. The later answer used ${p.missed && p.missed.name !== p.addition.name ? 'the new one' : 'it'}.` }
      : { at: ['candidate', p.candidateId], find: { guide: 'change-lead', title: true },
        say: `This is what ${p.change} did. What it changed in the model’s files is below.` },
    { at: ['answer', p.latestKey], find: { guide: 'answer-verdict', title: true },
      say: `Asked again at the latest measurement: right.${p.addition ? ` The agent’s query used \`${p.addition.name}\`.` : ''}${missedLater(p)}` },
    { at: ['overview'], find: { guide: 'quality-latest-number' },
      say: `The loop does this for every question, and keeps a change only when more answers come out right: ${countText(p.first.right_every)} → ${ofN(p.latest)} here.` },
  ]
  return steps
}

/** The latency guide's steps. `q` is pickSlowQuery's pick plus { first, latest, annotation, same }. */
export function latencySteps(q) {
  return [
    { at: ['overview'], find: { guide: 'latency-first-point' }, click: true,
      say: `This is the first replay of the workload: a typical query took ${secs(q.first.p50_ms)}. Click the point to open it.` },
    { at: ['measurement', q.first.open_run_id], find: { guide: 'replay-queries', query: q.queryId },
      say: `This query took the most time: ${secs(q.firstMs)} each time${q.timesRun ? `, ${q.timesRun} times a day` : ''}. Next, the change that made it fast.` },
    { at: ['candidate', q.candidateId], find: { guide: 'change-bars', query: q.queryId },
      say: `${q.change} stored its result as a table. With it, the query took ${secs(q.changeMs)}.` },
    q.annotation
      ? { at: ['candidate', q.candidateId], find: { diff: q.annotation },
        say: `This is what it added to the model: \`${q.annotation.line.split(/\s/)[0]}\` on ${q.annotation.on}. Publisher builds a table from it and answers the query from that table.` }
      : { at: ['candidate', q.candidateId], find: { guide: 'change-lead', title: true }, say: `This is what ${q.change} did. What it changed in the model’s files is below.` },
    { at: ['query', q.queryId], find: { guide: 'query-story', title: true },
      say: `At the latest replay it takes ${secs(q.latestMs)}, answered from the stored table. ${q.same ? 'Every query in the replay gave the same rows as before, so the change was kept.' : 'Its rows were the same as before.'}` },
    { at: ['overview'], find: { guide: 'latency-latest-number' },
      say: `The loop does this for the whole workload: the typical query went from ${secs(q.first.p50_ms)} to ${secs(q.latest.p50_ms)}.` },
  ]
}

// ---- The engine: the ring, the bubble, the keys ----
const KEY = 'history-app-guide'
const WAIT_MS = 10000
/** The guide named in the address, or null. */
export const guideInAddress = () => (typeof location === 'undefined' ? null : new URLSearchParams(location.search).get('guide'))
function setAddress(name) {
  const u = new URL(location.href)
  if (name) u.searchParams.set('guide', name)
  else u.searchParams.delete('guide')
  history.replaceState(history.state, '', u.href)
}
const saved = () => { try { return JSON.parse(sessionStorage.getItem(KEY) || 'null') } catch { return null } }
const save = (v) => (v ? sessionStorage.setItem(KEY, JSON.stringify(v)) : sessionStorage.removeItem(KEY))
/** A bubble's text as nodes: a name between backticks reads as a name (bold, on one line), never as code marks. */
const sayParts = (text) => String(text).split('`').map((t, i) => (i % 2 ? Object.assign(document.createElement('strong'), { className: 'guide__name', textContent: t }) : document.createTextNode(t)))
const reduced = () => (typeof matchMedia === 'function' && matchMedia('(prefers-reduced-motion: reduce)').matches) || /[?&]motion=0\b/.test(location.search)

/**
 * The guide on the page. `env` gives { open(page, id), here() -> [page, id], pageName([page, id]) }. `plans()` returns
 * a promise of { quality, latency }, each { title, steps, pick } or null when the rows cannot support it. It is asked
 * for only when a guide is offered or started, so a page that offers none sends no extra query.
 */
export function createGuide(env, plans) {
  let plan = null
  let name = null
  let at = 0
  let dir = 1
  let shown = null // the elements ringed now
  let looking = 0 // which step the page is being searched for: a newer one stops an older search
  let opener = null
  let jump = false // the step's page was just opened: scroll to its thing at once
  let placedOn = null // the page the last ring was placed on
  const ring = el('div', 'guide-ring')
  const bubble = el('div', 'guide')
  bubble.setAttribute('role', 'dialog')
  bubble.setAttribute('aria-modal', 'false')
  const count = el('p', 'guide__count')
  count.id = 'guide-count'
  const say = el('p', 'guide__say')
  say.id = 'guide-say'
  say.setAttribute('aria-live', 'polite')
  bubble.setAttribute('aria-labelledby', 'guide-count')
  bubble.setAttribute('aria-describedby', 'guide-say')
  const back = button('Back', () => go(at - 1, -1))
  const next = button('Next', () => go(at + 1, 1))
  const there = button('Take me there', () => show())
  const end = button('End', () => stop())
  end.classList.add('guide__end')
  const tip = el('span', 'guide__tip')
  tip.setAttribute('aria-hidden', 'true')
  bubble.append(tip, count, say, el('div', 'guide__btns', [back, there, next, end]))
  bubble.tabIndex = -1

  function el(tag, cls, kids = []) { const e = document.createElement(tag); e.className = cls; e.append(...kids); return e }
  function button(text, onclick) { const b = el('button', 'guide__btn'); b.type = 'button'; b.textContent = text; b.onclick = onclick; return b }

  function start(which, from = 0) {
    return plans().then((ps) => {
      const p = ps && ps[which]
      if (!p || !p.steps.length) { if (guideInAddress() === which) setAddress(null); return false }
      if (!plan) opener = document.activeElement
      plan = p
      name = which
      setAddress(which)
      document.body.dataset.guide = which
      go(Math.min(Math.max(0, from), p.steps.length - 1), 1)
      return true
    })
  }
  function stop() {
    looking += 1
    plan = null
    name = null
    shown = null
    placedOn = null
    bubble.style.visibility = ''
    save(null)
    setAddress(null)
    delete document.body.dataset.guide
    ring.remove()
    bubble.remove()
    if (opener && opener.isConnected) opener.focus({ preventScroll: true })
    else document.querySelector('#main')?.focus({ preventScroll: true })
    opener = null
  }
  function go(i, d) {
    if (!plan) return
    if (i >= plan.steps.length) return stop()
    if (i < 0) i = 0
    at = i
    dir = d
    save({ name, at })
    show()
  }
  const onPage = (s) => { const [p, id] = env.here(); return p === s.at[0] && String(id ?? '') === String(s.at[1] ?? '') }
  /** Open the step's page, then wait for its thing: ring it when it is there, skip the step when it never comes. */
  function show() {
    const s = plan.steps[at]
    const mine = ++looking
    shown = null
    ring.remove()
    // A step on another page: open it, keep the bubble out of sight while it draws, then go straight to the thing
    // (no smooth scroll from the top of the new page).
    const moved = !onPage(s)
    if (moved) { env.open(...s.at); bubble.style.visibility = 'hidden' }
    // A page that changed since the last ring (opened here, or by a click on the ringed thing) is gone to at once too.
    const hereKey = env.here().join('|')
    jump = moved || placedOn !== hereKey
    if (jump) bubble.style.visibility = 'hidden'
    const began = Date.now()
    const look = () => {
      if (mine !== looking || !plan) return
      // Wait for the page to settle (every block drawn, or a few seconds), so a block that loads above it cannot move
      // the thing after the bubble is placed.
      const settled = document.body.dataset.ready === 'true' || Date.now() - began > 5000
      const els = onPage(s) && settled ? find(s.find) : null
      if (els) return place(s, els, true)
      if (Date.now() - began > WAIT_MS) {
        const k = at + dir
        if (k < 0 || k >= plan.steps.length) return stop()
        return go(k, dir)
      }
      setTimeout(look, 150)
    }
    look()
  }
  function find(f) {
    const root = f.guide ? document.querySelector(`#main [data-guide="${CSS.escape(f.guide)}"]`) : null
    let els = []
    if (f.diff) {
      const box = document.querySelector('#main [data-guide="change-diff"]')
      const file = box && [...box.querySelectorAll('details.diff')].find((d) => d.querySelector('.diff__path')?.textContent === f.diff.file)
      if (!file) return null
      if (!file.open) file.open = true
      const lines = file.querySelectorAll('.diff__line')
      for (let i = f.diff.from; i <= f.diff.to; i += 1) if (lines[i]) els.push(lines[i])
    } else if (!root) {
      return null
    } else if (f.qid || f.need || f.candidate || f.measurement || f.query) {
      const [k, v] = [['qid', f.qid], ['need', f.need], ['candidate', f.candidate], ['measurement', f.measurement], ['query', f.query]].find(([, x]) => x)
      const hit = root.querySelector(`[data-${k}="${CSS.escape(v)}"]`)
      if (hit) els = [hit]
    } else if (f.title) {
      const t = root.querySelector('.block__title')
      if (t && !t.matches('.is-loading')) els = [t]
    } else {
      els = [root]
    }
    return els.length && els.every((e) => e.getClientRects().length) ? els : null
  }
  const box = (els) => {
    const rs = els.map((e) => e.getBoundingClientRect())
    const left = Math.min(...rs.map((r) => r.left)), top = Math.min(...rs.map((r) => r.top))
    const right = Math.max(...rs.map((r) => r.right)), bottom = Math.max(...rs.map((r) => r.bottom))
    return { left, top, right, bottom, width: right - left, height: bottom - top }
  }
  /** Ring the thing and put the bubble beside it, never over it, inside the window. */
  function place(s, els, fresh) {
    shown = els
    count.textContent = `Step ${at + 1} of ${plan.steps.length} · ${plan.title}`
    if (fresh) say.replaceChildren(...sayParts(s.say))
    back.disabled = at === 0
    next.textContent = at === plan.steps.length - 1 ? 'Done' : 'Next'
    next.hidden = false
    there.hidden = true
    bubble.classList.remove('guide--docked')
    if (!bubble.isConnected) document.body.append(bubble)
    if (!ring.isConnected) document.body.append(ring)
    const pad = 6
    if (fresh) {
      const vh = innerHeight
      // Scroll so the thing and the bubble below it share the window, the pair centred; a thing too tall for that sits
      // just under the bubble, which then goes above it.
      // A thing inside its own scrolling box (a long diff) is brought into that box's view first.
      els[0].scrollIntoView({ block: 'center', inline: 'nearest' })
      const r = box(els)
      const bh = bubble.offsetHeight
      const need = r.height + bh + 28
      const y = need <= vh - 16 ? r.top - (vh - need) / 2 : r.top - bh - 28
      const instant = reduced() || jump
      jump = false
      placedOn = env.here().join('|')
      scrollBy({ top: y, behavior: instant ? 'auto' : 'smooth' })
      bubble.style.visibility = ''
      setTimeout(() => plan && shown === els && position(), instant ? 0 : 450)
      bubble.focus({ preventScroll: true })
    }
    position()

    function position() {
      if (!shown) return
      const vw = document.documentElement.clientWidth, vh = innerHeight
      const r = box(shown)
      ring.style.left = `${r.left - pad}px`
      ring.style.top = `${r.top - pad}px`
      ring.style.width = `${r.width + pad * 2}px`
      ring.style.height = `${r.height + pad * 2}px`
      const bw = bubble.offsetWidth, bh = bubble.offsetHeight, gap = 16, m = 8
      const clampX = (x) => Math.min(Math.max(m, x), vw - bw - m)
      const clampY = (y) => Math.min(Math.max(m, y), vh - bh - m)
      const tries = [
        ['below', clampX(r.left + r.width / 2 - bw / 2), r.bottom + pad + gap, r.bottom + pad + gap + bh <= vh - m],
        ['above', clampX(r.left + r.width / 2 - bw / 2), r.top - pad - gap - bh, r.top - pad - gap - bh >= m],
        ['right', r.right + pad + gap, clampY(r.top + r.height / 2 - bh / 2), r.right + pad + gap + bw <= vw - m],
        ['left', r.left - pad - gap - bw, clampY(r.top + r.height / 2 - bh / 2), r.left - pad - gap - bw >= m],
      ]
      // Off the screen altogether: the bubble waits at the window's edge nearest the thing.
      const [side, x, y] = tries.find((t) => t[3]) || (r.top > vh / 2 ? ['above', clampX(r.left), m, true] : ['below', clampX(r.left), vh - bh - m, true])
      bubble.dataset.side = side
      bubble.style.left = `${x}px`
      bubble.style.top = `${y}px`
      // The tip points at the middle of the thing, along the bubble's edge.
      const along = side === 'below' || side === 'above' ? Math.min(Math.max(16, r.left + r.width / 2 - x), bw - 16) : Math.min(Math.max(16, r.top + r.height / 2 - y), bh - 16)
      tip.style.setProperty('--along', `${along}px`)
    }
    place.position = position
  }
  /** The step's page is not the one open: the bubble waits in the corner with a way back. */
  function dock() {
    const s = plan.steps[at]
    shown = null
    ring.remove()
    bubble.style.visibility = ''
    count.textContent = `Step ${at + 1} of ${plan.steps.length} · ${plan.title}`
    say.textContent = `This step is on another page: ${env.pageName(s.at)}.`
    there.hidden = false
    next.hidden = true
    bubble.classList.add('guide--docked')
    bubble.style.left = ''
    bubble.style.top = ''
    if (!bubble.isConnected) document.body.append(bubble)
  }

  // A click on the ringed thing of a click step: the page it opens is the next step's.
  document.addEventListener('click', (e) => {
    if (!plan || !shown || !plan.steps[at].click) return
    if (shown.some((x) => x.contains(e.target))) { at += 1; dir = 1; save({ name, at }); looking += 1; shown = null; setTimeout(() => plan && show(), 60) }
  }, true)
  // Each tick: follow a page change, ring the thing again when the page drew it anew, keep the bubble beside it.
  const tick = () => {
    if (!plan) return
    const s = plan.steps[at]
    if (!onPage(s)) {
      // The ringed thing opened its page another way (a key press, a click beside a chart point): go on with the guide.
      const n = plan.steps[at + 1]
      if (s.click && n && onPage(n)) return go(at + 1, 1)
      if (shown || !bubble.classList.contains('guide--docked')) { looking += 1; dock() }
      return
    }
    if (bubble.classList.contains('guide--docked')) return show()
    if (shown && !shown.every((x) => x.isConnected)) { const els = find(s.find); if (els) place(s, els, false) }
    else if (shown && place.position) place.position()
  }
  setInterval(tick, 300)
  addEventListener('scroll', () => plan && shown && place.position && requestAnimationFrame(() => place.position && shown && place.position()), { passive: true })
  addEventListener('resize', () => plan && shown && place.position && place.position())
  addEventListener('popstate', () => setTimeout(tick, 50))
  document.addEventListener('keydown', (e) => {
    if (!plan) return
    if (e.key === 'Escape') { e.preventDefault(); return stop() }
    if (!bubble.contains(document.activeElement)) return
    if (e.key === 'ArrowRight' && !next.hidden) { e.preventDefault(); go(at + 1, 1) } else if (e.key === 'ArrowLeft' && at > 0) { e.preventDefault(); go(at - 1, -1) } else if (e.key === 'Tab') {
      // Focus stays in the bubble while it is open.
      const all = [...bubble.querySelectorAll('button')].filter((b) => !b.hidden && !b.disabled)
      const i = all.indexOf(document.activeElement)
      e.preventDefault()
      all[i < 0 ? (e.shiftKey ? all.length - 1 : 0) : (i + (e.shiftKey ? -1 : 1) + all.length) % all.length]?.focus()
    }
  })

  /** Pick up the guide the address names: at its saved step after a reload, else at its first. */
  function resume() {
    const g = guideInAddress()
    if (!g) return
    const s = saved()
    start(g, s && s.name === g ? s.at : 0)
  }
  return { start, stop, resume, active: () => name, plans }
}

// ---- Where a guide starts ----
function mk(tag, cls, props = {}, kids = []) {
  const e = document.createElement(tag)
  if (cls) e.className = cls
  Object.assign(e, props)
  e.append(...kids)
  return e
}
/**
 * The two guides as buttons: a title and a line each. Hidden until the rows say which guide they can support; a guide
 * they cannot is left out, and with neither the whole thing stays hidden. `only` offers one guide.
 */
export function guideChoices(guide, { only = null, className = 'guide-choices' } = {}) {
  const box = mk('div', className)
  box.hidden = true
  guide.plans().then((ps) => {
    for (const k of only ? [only] : Object.keys(GUIDES)) {
      if (!ps || !ps[k]) continue
      box.append(mk('button', 'guide-choice', { type: 'button', onclick: () => guide.start(k) }, [mk('strong', '', { textContent: GUIDES[k].title }), mk('span', '', { textContent: GUIDES[k].say })]))
    }
    box.hidden = !box.children.length
  }, () => {})
  return box
}
/** "Show me around" for the masthead: a button that opens a short menu of the guides. */
export function navButton(guide) {
  const menu = mk('div', 'guide-menu', { id: 'guide-menu' })
  menu.hidden = true
  const btn = mk('button', 'guide-nav', { type: 'button', textContent: 'Show me around' })
  btn.setAttribute('aria-expanded', 'false')
  btn.setAttribute('aria-controls', 'guide-menu')
  const close = () => { menu.hidden = true; btn.setAttribute('aria-expanded', 'false') }
  btn.onclick = () => {
    if (!menu.hidden) return close()
    menu.replaceChildren(mk('p', 'guide-menu__wait', { textContent: 'Finding an example in this record…' }))
    menu.hidden = false
    btn.setAttribute('aria-expanded', 'true')
    guide.plans().then((ps) => {
      const ks = Object.keys(GUIDES).filter((k) => ps && ps[k])
      menu.replaceChildren(...(ks.length ? ks.map((k) => mk('button', 'guide-menu__item', { type: 'button', onclick: () => { close(); guide.start(k) } }, [mk('strong', '', { textContent: GUIDES[k].title }), mk('span', '', { textContent: GUIDES[k].say })]))
        : [mk('p', 'guide-menu__wait', { textContent: 'This record has no example a guide can follow yet.' })]))
      menu.querySelector('button')?.focus()
    }, () => menu.replaceChildren(mk('p', 'guide-menu__wait', { textContent: 'The record could not be read.' })))
  }
  menu.addEventListener('keydown', (e) => { if (e.key === 'Escape') { e.stopPropagation(); close(); btn.focus() } })
  document.addEventListener('click', (e) => { if (!menu.hidden && !menu.contains(e.target) && e.target !== btn) close() })
  return mk('div', 'guide-navwrap', {}, [btn, menu])
}

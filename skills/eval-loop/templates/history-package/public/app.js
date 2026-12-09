// The optimize history app, on the data app kit (malloy-html-data-apps). Written into the history package's public/
// (one package per environment, holding every target's history) by eval-loop/scripts/history_model.py; fix it in the
// template, never in a copy. It shows one target at a time: ?target=<package> in the address.
//
// Who opens it: the modeler who asked for an optimize run, when it ends and when they review its pull request.
// What it answers: what ran, what improved, what the questions and answers are, what the latency is, and why a pull
// request holds what it does or a run failed. Whether search found what each answer needed leads: if retrieval returns
// the right data, most of the work is done. Then quality on the test split, beside the latest latency total.
//
// Pages, by address (every one a hash route in index.html, so a link stays inside the frame a console puts it in).
// There is one .html file: a console lists each one under public/ as a data app of its own. When index.html's
// <html data-run> names a workflow run, the Overview leads with a link to that run's page.
//   #/                    Overview: what search found for the answers (and its trend beside the pass rate's),
//                         the two numbers and their trends, work in the last 30 days, what changed,
//                         what needs a person, recent runs
//   #/use                 what people use: what they ask, the queries they run by source, and the sources,
//                         dimensions, measures and views the set's questions need -> question, query
//   #/runs                every workflow run                 -> #/run/<id>
//   #/run/<id>            one run: what search found, its story, timeline, checks, candidates, measurements, flips
//                                                             -> measurement, candidate, question
//   #/measurement/<id>    one eval run or replay: rates per split, every answer or query, issues
//                                                             -> answer, query, question
//   #/answer/<key>        one answer: verdict, the judge's reason, the answer, the final query, the key it was
//                         scored against, what it cost, entities delivered
//                                                             -> question, measurement, another answer
//   #/set                 the set: how many questions per split, how many can be scored, how it did, how it changed
//   #/questions           every question and its key status (starts at Needs review)   -> #/question/<qid>
//   #/question/<qid>      one question over time: its key (value, both queries, each revision), its answers,
//                         flips, issues, candidates
//   #/candidates          every candidate once, filtered by status                     -> #/candidate/<id>
//   #/candidate/<id>      one candidate: what and why, the keep rule's evidence, its measurements, its life
//   #/latency             replays over time, bytes read, options simulated, latency candidates
//                                                             -> measurement, query, option, candidate
//   #/query/<id>          one replayed query: its time in every replay, and whether it can get faster (its
//                         predicted time under each option)                            -> option
//   #/option/<key>        one simulated option: what it builds, what a refresh costs, each query with it
//   #/domains             each domain's targets against what the picked option delivers, its cost a day and
//                         where it serves from; every option of the newest simulation per domain
//   #/glossary            every word the app uses
//
// Every number, status and label comes from a named view of history.malloy; this file lays them out and writes
// sentences from them. It shows answer keys: the app is for the people optimizing, and only modelers can open the
// package. (The scripts an agent runs never print one.) DOM calls only: no model value passes through innerHTML.
import { dataApp, block as kitBlock, dataTable, pageHead, blocks, h as kitH, query as kitQuery, S, C, store } from './kit/kit.js'
import { GLOSSARY, when, clock, day, dur, secs, secsRange, secsChange, pairWords, CALL_ROLE, passedOver, MISS_REASON, SEARCH_MODE, targetLine, listedOf, count, bytes, tokenWords, pct, of, range, outcomeText, plural, effectText, effectWithTokens, tokenChangeText, answerKey, changeLine, stabilityLine, errorText, sourceWords,
  queryLine, histogram, parse, notScored, delta, isTrue, selectionText, recentLine, rangesOverlap, METRIC_WORDS, MIN_HEADLINE, qualityHeadline, requestSummary, runOutcome, stoppedEarly, rejectedWhy, keptWhy, TRIGGER_WORDS,
  groupTries, tryWords, wasCut, withoutMoney, searchHead, searchRest, entitiesFound, SEARCH_GROUPS, SEARCH_WORDS, gateWords } from './words.js'

const MODEL = 'history.malloy'
// The target this page shows: ?target=<package> in the address, kept as links move between pages (they change only
// the part after #). The model holds every target's history, so every query is scoped to it. With no target named,
// start() asks the model which targets there are and opens the most recently run one.
const TARGET = new URLSearchParams(location.search).get('target') || document.documentElement.dataset.target || ''
const scope = (more) => `+ { where: ${[`target = ${S.lit(TARGET)}`, more].filter(Boolean).join(', ')} }`
const all = (source, view) => `run: ${source} -> ${view} ${scope()}`
const one = (source, view, field, id) => `run: ${source} -> ${view} ${scope(`${field} = ${S.lit(id)}`)}`
/** The address of this page for another target, at its Overview. */
const targetHref = (t) => { const q = new URLSearchParams(location.search); q.set('target', t); return `?${q}#/` }
// Every query the app runs. An id reaches a query only through S.lit, which escapes it.
const Q = {
  targets: 'run: targets -> picker',
  names: all('names', 'every'),
  quality: all('quality_points', 'trend'),
  search: all('retrieval_points', 'trend'),
  stability: all('question_stability', 'totals'),
  recent: all('recently_asked', 'by_check'),
  windows: all('log_samples', 'by_window'),
  latency: all('measurements', 'latency_trend'),
  work: all('workflows', 'work_by_kind'),
  attention: all('attention', 'needs_person'),
  runs: all('workflows', 'run_row'),
  runTotal: all('workflows', 'run_total'),
  candidates: all('candidates', 'candidate_row'),
  candidateCounts: all('candidates', 'status_counts'),
  questions: all('questions', 'by_question'),
  options: all('options', 'by_option'),
  setEvents: all('set_events', 'by_day'),
  setMeasured: all('set_measured', 'by_run'),
  story: all('candidate_evidence', 'story'),
  trafficSources: all('timings', 'traffic_by_source'),
  trafficQueries: all('timings', 'traffic_by_query'),
  needTotals: all('needs', 'totals'),
  needSources: all('needs', 'by_source'),
  needEntities: all('needs', 'by_entity'),
  mostAsked: all('questions', 'most_asked'),
  // One run, a part at a time: one query joining every table of a run at once took half a minute on a large run.
  run: (id) => [one('workflows', 'run_row', 'workflow_run_id', id), one('measurements', 'in_run', 'workflow_run_id', id), one('checks', 'in_run', 'workflow_run_id', id), one('check_splits', 'in_run', 'workflow_run_id', id),
    one('log_samples', 'in_run', 'workflow_run_id', id), one('flips', 'in_run', 'workflow_run_id', id)],
  timeline: (id) => one('timeline', 'by_time', 'workflow_run_id', id),
  runSearch: (id) => one('retrieval_points', 'in_run', 'workflow_run_id', id),
  measurement: (id) => one('measurements', 'one', 'run_id', id),
  splits: (id) => one('measurement_splits', 'by_split', 'run_id', id),
  answers: (id) => one('answers', 'by_question', 'run_id', id),
  timings: (id) => one('timings', 'by_query', 'run_id', id),
  latestTimings: all('timings', 'latest_replay'),
  candidateRuns: (id) => one('candidate_runs', 'of_candidate', 'candidate_id', id),
  optionRows: (id) => one('option_rows', 'for_row', 'query_id', id),
  option: (key) => one('options', 'by_option', '`key`', key),
  optionQueries: (key) => one('option_rows', 'for_option', 'option_key', key),
  issues: (id) => one('issues', 'by_issue', 'run_id', id),
  answer: (key) => one('answers', 'one', '`key`', key),
  questionAnswers: (qid) => one('answers', 'by_run', 'qid', qid),
  question: (qid) => one('questions', 'one', 'qid', qid),
  keyHistory: (qid) => one('key_history', 'revisions', 'qid', qid),
  questionFlips: (qid) => one('flips', 'by_question', 'qid', qid),
  questionIssues: (qid) => one('issues', 'by_question', 'qid', qid),
  questionCandidates: (qid) => one('candidate_evidence', 'by_candidate', 'qid', qid),
  candidate: (id) => one('candidates', 'candidate_row', 'candidate_id', id),
  evidence: (id) => one('candidate_evidence', 'by_question', 'candidate_id', id),
  life: (id) => one('candidate_events', 'life', 'candidate_id', id),
  decisions: (id) => one('decisions', 'by_round', 'candidate_id', id),
  changes: (id) => one('candidate_evidence', 'by_change', 'candidate_id', id),
  query: (id) => one('timings', 'query_history', 'query_id', id),
  calls: (id) => one('timing_calls', 'of_query', 'query_id', id),
  toolCalls: (key) => one('tool_calls', 'of_answer', 'answer_key', key),
  searchTargets: (key) => one('search_targets', 'of_answer', 'answer_key', key),
  searchHits: (key) => one('search_hits', 'of_answer', 'answer_key', key),
  needs: (key) => one('retrieval_needs', 'of_answer', 'answer_key', key),
  messages: (key) => one('messages', 'of_answer', 'answer_key', key),
  hostBuilds: (id) => one('host_builds', 'by_run', 'run_id', id),
  hostBuildUnits: (id) => one('host_build_units', 'by_build', 'run_id', id),
  queryPairs: (id) => one('query_pairs', 'by_query', 'query_id', id),
  candidatePairs: (id) => one('query_pairs', 'by_query', 'candidate_id', id),
  forecastMeasured: (id) => one('forecast_measured', 'by_query', 'candidate_id', id),
  domains: all('domain_results', 'by_domain'),
  domainOptions: all('domain_results', 'by_option'),
}

// ---- What the app calls each thing: one query, so every id is shown as a label ----
// The names are asked for beside a page's first queries, never ahead of them: every block lists Q.names among its
// queries (the kit sends one request for a query text, however many blocks ask), and fills the maps from the answer
// before it draws. A page's own title is written again once they are in.
const names = { run: new Map(), measurement: new Map(), question: new Map(), candidate: new Map() }
let named = false
function useNames(rows) {
  if (named || !Array.isArray(rows)) return
  named = true
  for (const r of rows) {
    if (r.what === 'run') names.run.set(r.id, { workflow_run_id: r.id, title: r.label, started_at: r.at, target: r.target })
    else if (r.what === 'measurement') names.measurement.set(r.id, { run_id: r.id, label: r.label, workflow_run_id: r.workflow_run_id, kind: r.kind, started_at: r.at })
    else if (r.what === 'question') names.question.set(r.id, { qid: r.id, question: r.label })
    else if (r.what === 'candidate') names.candidate.set(r.id, { candidate_id: r.id, title: r.label, workflow_run_id: r.workflow_run_id })
  }
}
/** The names, once the app has started: for a title drawn before any block's queries came back. */
const whenNamed = () => kitQuery(Q.names).then(useNames, () => {})
/**
 * The kit's block, with the names asked for beside its own queries. `spec.queries`, `draw`, `headline` and `of` see
 * only the block's own results.
 */
function block(spec) {
  const own = (rs) => { useNames(rs.at(-1)); return rs.slice(0, -1) }
  return kitBlock({
    ...spec,
    queries: (st) => [...spec.queries(st), Q.names],
    draw: (rs, ...rest) => spec.draw(own(rs), ...rest),
    headline: spec.headline ? (rs, ...rest) => spec.headline(own(rs), ...rest) : spec.headline,
    of: spec.of ? (rs, ...rest) => spec.of(own(rs), ...rest) : undefined,
  })
}
const runName = (id) => (names.run.has(id) ? `${names.run.get(id).title} · ${when(names.run.get(id).started_at)}` : String(id))
// A measurement is named by when it ran and which model it measured: "Dec 3, 05:45 · published 1.0.1 (before any
// edit) · try 1 of 2". The storage words (check, run a, the slice) show only on the measurement's own page.
const stamp = (at, label) => [when(at), label].filter(Boolean).join(' · ')
const measurementName = (id) => { const m = names.measurement.get(id); return m ? stamp(m.started_at, m.label) : String(id) }
const questionText = (qid) => names.question.get(qid)?.question || String(qid)
const candidateName = (id) => names.candidate.get(id)?.title || String(id)
const answerName = (key) => questionText(answerKey(key).qid)

// ---- Small parts ----
// The kit's element builder, with children flattened all the way: a list of links inside a list must be appended
// node by node, or it is printed as text.
const h = (tag, props, ...kids) => kitH(tag, props, ...kids.flat(Infinity))
const arr = (x) => (Array.isArray(x) ? x : [])
const cap = (t) => String(t ?? '').replace(/^./, (c) => c.toUpperCase())
// Append children, skipping the empty ones: a bare append would print a null as text.
const put = (el, ...kids) => el.append(...kids.flat(Infinity).filter((k) => k !== null && k !== undefined && k !== false && k !== ''))
const link = (page, id, text) => h('a', { href: store.linkTo(page, id) }, text)
const ext = (url, text) => h('a', { href: url, target: '_blank', rel: 'noopener', text })
const b = (text) => ({ b: String(text) })
const tone = (text, t) => h('span', { class: `tone-${t}`, text })
// A candidate's status, with why its run stopped when the run left it undecided.
const candidateStatus = (c) => (c.undecided ? `${c.status_label}${c.stop_reason_label ? `: ${c.stop_reason_label}` : ' (its run recorded no reason)'}` : c.status_label)
const STATUS_TONE = { done: 'quiet', retried: 'quiet', stopped: 'bad', lost: 'bad', running: 'watch', skipped: 'quiet', open: 'watch', kept: 'good', rejected: 'bad',
  inconclusive: 'watch', predicted: 'watch', pr_opened: 'watch', merged: 'good', published: 'good', confirmed: 'good', answers_changed: 'bad', undecided: 'watch', VALID: 'good', INVALID: 'bad', unverified: 'watch' }
const status = (code, label) => tone(label || code || '', STATUS_TONE[code] || 'quiet')
const state = (text) => h('div', { class: 'state', style: { '--reserve': '72px' }, text })
const hide = (body) => { body.closest('.block').hidden = true }
// A column old runs never stored: say so instead of showing a blank.
const NOT_STORED = 'Not stored: this was recorded before optimize-agents 0.0.32.'
const missing = (text = NOT_STORED) => h('p', { class: 'missing', text })
const facts = (pairs) => h('dl', { class: 'facts' }, pairs.filter(([, v]) => v !== null && v !== undefined && v !== '').map(([k, v]) => h('div', {}, h('dt', { text: k }), h('dd', {}, v))))
const part = (title, ...kids) => h('section', { class: 'part' }, h('h3', { text: title }), ...kids)
// More, behind a toggle a reader opens.
const more = (summary, ...kids) => h('details', { class: 'more' }, h('summary', { text: summary }), ...kids)
// What an eval run took, said without money: its tokens, or that an older run stored none.
const NO_TOKENS = 'Not recorded (stored from optimize-agents 0.0.37 on)'
const sum = (rows, key) => { const have = rows.map((r) => r[key]).filter((v) => v !== null && v !== undefined); return have.length ? have.reduce((n, v) => n + Number(v), 0) : null }
// Text an agent or a person wrote, in full: it wraps, and the block grows with it.
const fullText = (text) => h('p', { class: 'text text--prose text--full', text })
/**
 * A plain table: `columns` are { key, label, cell(row) -> text or node, num, optional }; an optional column is left
 * out when no row has a value for it. `open: (row) -> [page, id]` makes the
 * first cell a link. `limit` shows that many rows with a button for the rest. For a list the kit's table (search,
 * sort, download) is too much for, or one whose cells hold a bar.
 */
function plainTable(rows, columns, { open = null, limit = null } = {}) {
  const value = (c, r) => { const v = c.cell ? c.cell(r) : r[c.key]; return v === null || v === undefined ? '' : v }
  const cols = columns.filter(Boolean).filter((c) => !c.optional || rows.some((r) => value(c, r) !== ''))
  const body = h('tbody')
  const row = (r) => h('tr', {}, cols.map((c, i) => {
    const shown = value(c, r)
    return h('td', { class: c.num ? 'num' : null }, i === 0 && open && open(r) ? link(...open(r), shown) : shown)
  }))
  const wrap = h('div', { class: 'dt__scroll' }, h('table', { class: 'dt dt--plain' }, h('thead', {}, h('tr', {}, cols.map((c) => h('th', { class: c.num ? 'num' : null }, h('span', { text: c.label }))))), body))
  const shown = limit && rows.length > limit ? rows.slice(0, limit) : rows
  put(body, shown.map(row))
  if (shown.length === rows.length) return wrap
  const all = h('button', { type: 'button', class: 'ghost ghost--small', text: `Show all ${rows.length}`, onclick: () => { body.replaceChildren(...rows.map(row)); all.remove() } })
  return h('div', {}, wrap, h('p', { class: 'more-rows' }, all))
}
// A pull request, with its address written out: a frame may refuse to open a new tab, and text can be copied.
const prLink = (c) => (c.pr_url ? [ext(c.pr_url, `Pull request ${c.pr_number ?? ''}`.trim()), ` (${c.pr_url})`] : c.pr_number ? [`Pull request ${c.pr_number}`] : [])
// The top of a page that is one thing: where it sits (each part a link up), its name, and a line under it.
// `crumbs` and `title` are functions of nothing: they are written at once from the names the app has, and again
// when the names arrive, for a page opened by its address before any name was read.
function head({ crumbs, title, sub }) {
  const trail = h('p', { class: 'crumbs' })
  const name = h('h1', { class: 'entity__name' })
  const write = () => {
    trail.replaceChildren(...crumbs().flatMap(([page, id, text]) => [link(page, id, text), h('span', { 'aria-hidden': 'true', text: ' / ' })]))
    name.textContent = title()
    // The tab's title too: the kit wrote it from the id when the names were not in yet.
    if (document.title.includes(' · ')) document.title = `${title()} · ${document.title.split(' · ').at(-1)}`
  }
  write()
  if (!named) whenNamed().then(write)
  return h('header', { class: 'entity' }, trail, name, sub ? h('p', { class: 'entity__facts', text: sub }) : null)
}
// A pass rate with its 95% range, drawn on a 0 to 100% track.
function rate(name, s) {
  const r = s.scored ? s.passed / s.scored : null
  return h('div', { class: 'rate' }, h('div', { class: 'rate__name', text: name }),
    h('div', { class: 'rate__value' }, r === null ? 'none scored' : `${pct(r)} `, r === null ? null : h('span', { text: `${of(s.passed, s.scored)}${s.low == null ? '' : `, ${range(s.low, s.high)}`}` })),
    r === null ? null : h('div', { class: 'rate__track', role: 'img', 'aria-label': `${pct(r)}, 95% range ${range(s.low, s.high)}` },
      s.low == null ? null : h('i', { class: 'rate__range', style: { left: `${s.low * 100}%`, width: `${Math.max(0.5, (s.high - s.low) * 100)}%` } }),
      h('i', { class: 'rate__mark', style: { left: `${r * 100}%` } })))
}
const SPLIT_NAME = { all: 'Every question', dev: 'Dev', holdout: 'Holdout', test: 'Test', none: 'No split' }
const SPLIT_FOR = { dev: 'Read to choose an edit: an improve run looks at the dev questions that fail.', holdout: 'Scored, its keys never read: it guards the keep rule against an edit that breaks something else.',
  test: 'The reported number. Never used to choose or keep an edit.', none: 'No split was chosen for these.' }
const RANGE_NOTE = 'Each pass rate has a 95% range: where the true rate plausibly lies, given how few questions were scored. Two rates whose ranges overlap are not shown to differ.'

const picked = new Map()   // each filtered table's chosen chip, kept while the app is open
/**
 * A table in a block. `rows(results)` picks its rows; `open: { entity, key }` makes a row open that page.
 * `filter: { label, initial, options: [{ key, label, test }], none(option) }` puts chips over it.
 * `hideEmpty` drops the whole block when there are no rows; else `empty` says, in a full sentence, what is missing
 * and what would put it there. `note(option)` is a line under the chips for the chosen one.
 * `fold: { test(row), summary(n) }` keeps the rows that pass `test` out of the table, under a toggle that says how
 * many there are. `cut(results)` is the line that says the model listed only the newest rows, or null.
 */
function tableBlock({ kicker, what, queries, rows, columns, open, sort = null, filter, note = null, empty, hideEmpty = false, span = 12, pageSize = 25, fold = null, cut = null }) {
  // The rows as a table, with the folded ones under a toggle after it.
  const table = (into, list) => {
    const shown = fold ? list.filter((r) => !fold.test(r)) : list
    const folded = fold ? list.filter(fold.test) : []
    if (shown.length) dataTable(into.appendChild(h('div')), shown, { columns, open, sort, pageSize })
    if (folded.length) {
      const inside = h('div')
      into.append(more(fold.summary(folded.length), inside))
      dataTable(inside, folded, { columns, open, sort, pageSize })
    }
  }
  return block({
    kicker, what, span, period: false, allowEmpty: true, headline: null, reserve: 180, queries,
    of: (rs) => (rows(rs).length ? ` · ${rows(rs).length}` : ''),
    draw: (rs, body) => {
      const all = rows(rs)
      if (!all.length) return hideEmpty ? hide(body) : put(body, state(empty))
      const said = cut && cut(rs)
      if (said) put(body, h('p', { class: 'asked', text: said }))
      if (!filter) return table(body, all)
      const holder = h('div')
      const bar = h('div', { class: 'chips' }, h('span', { class: 'chips__label', text: filter.label }))
      const paint = () => {
        const on = filter.options.find((o) => o.key === (picked.get(kicker) ?? filter.initial)) || filter.options[0]
        bar.querySelectorAll('button').forEach((x) => x.setAttribute('aria-pressed', String(x.dataset.key === on.key)))
        const list = all.filter(on.test)
        holder.replaceChildren()
        const say = note && note(on)
        if (say && list.length) holder.append(h('p', { class: 'asked', text: say }))
        if (list.length) table(holder, list)
        else holder.append(state(filter.none(on)))
      }
      for (const o of filter.options) bar.append(h('button', { type: 'button', class: 'chip', 'data-key': o.key, onclick: () => (picked.set(kicker, o.key), paint()) }, o.label, h('span', { text: String(all.filter(o.test).length) })))
      put(body, bar, holder)
      paint()
    },
  })
}
// A trend over runs: the value at each point, a click opening that point's page. `also` adds a second line.
function trendChart(body, points, { label, value, name = 'Value', also = null, low, high, format, page, what = 'measurement' }) {
  if (points.length < 2) return put(body, h('p', { class: 'missing', text: `No trend yet: there is one ${what} so far, and a trend line needs two.` }))
  const seen = new Map()
  const labels = points.map((p) => { const t = label(p); const n = (seen.get(t) || 0) + 1; seen.set(t, n); return n > 1 ? `${t} (${n})` : t })
  const series = [{ name, values: points.map(value), color: '--accent' }]
  if (also) series.push({ name: also.name, values: points.map(also.value), color: '--text-soft' })
  if (low) series.push({ name: 'Low end of the range', values: points.map(low), color: '--text-soft', dashed: true }, { name: 'High end of the range', values: points.map(high), color: '--text-soft', dashed: true })
  C.lines(body.appendChild(h('div')), labels, series, { format, height: 190, endLabels: Boolean(also), beginAtZero: !low, label: 'Trend over runs',
    onPick: (l) => { const p = points[labels.indexOf(l)]; if (p) store.open(page(p)[0], page(p)[1]) } })
}

// ---- Overview ----
// A replay in the numbers a person feels: per query, each counted as often as the workload runs it.
// A replay that measured something: not aborted, and fewer than half its queries failed (history_model.py USABLE_REPLAY).
const usable = (m) => isTrue(m.usable_replay)
const notMeasured = (m) => (m.queries ? `${m.failed ?? 0} of ${m.queries} queries errored; not a measurement` : 'No query time recorded; not a measurement')
const latencyWords = (m) => (m && m.p50_ms != null ? `typical query ${secs(m.p50_ms)}, slowest 5% ${secs(m.p95_ms)} or more` : null)
const NO_REPLAY = 'Latency: no replay has been measured for this package yet. A measure-latency or improve-latency run records one.'
const NO_CHECK = 'Quality: no check has come out valid yet, so there is no quality number. A run’s page says why each of its checks failed.'
// What the set holds now: the questions being measured, by split, and how many of them can be scored.
// Every question a run measured is in the set: R stores the set version a run measured (set_version, set_member).
function setCounts(qs) {
  const live = qs.filter((q) => q.state === 'selected')
  const scorable = (list) => list.filter((q) => q.key_status === 'verified').length
  const splits = ['dev', 'holdout', 'test', 'none'].map((split) => { const list = live.filter((q) => (q.split || 'none') === split); return { split, n: list.length, scorable: scorable(list) } }).filter((x) => x.n)
  const why = {}
  for (const q of live.filter((x) => x.key_status !== 'verified')) why[q.key_status_label] = (why[q.key_status_label] || 0) + 1
  return { all: qs.length, live: live.length, retired: qs.length - live.length, splits, scorable: scorable(live), why }
}
const setLine = (c) => [b(plural(c.live, 'question')), `: ${c.splits.map((x) => `${x.n} ${SPLIT_NAME[x.split].toLowerCase()}`).join(', ')}. `, c.scorable === c.live ? 'Every one can be scored.' : `${c.scorable} can be scored; ${c.live - c.scorable} cannot.`]
// The run this version of the app was built after, named by index.html's <html data-run>. Its name is written
// once the names are in.
function builtAfter() {
  const run = document.documentElement.dataset.run
  if (!run) return null
  const el = h('p', { class: 'built' })
  // replaceChildren returns nothing: say whether the name was in, or the line stays hidden.
  const write = () => {
    if (!names.run.has(run)) return false
    el.replaceChildren('This version of the app was built after the run ', link('run', run, runName(run)), '. Open it for what that run did.')
    return true
  }
  el.hidden = !write()
  if (!named) whenNamed().then(() => { el.hidden = !write() })
  return el
}
const RULE_OF_TEN = `A rate over fewer than ${MIN_HEADLINE} questions is never the headline: one right out of one is not 100%.`
// The split a quality number is over, in words.
const SPLIT_WORDS = { all: 'every split together (dev, holdout and test)', test: 'the test split', dev: 'the dev split', holdout: 'the holdout split', none: 'questions with no split' }
// The quality trend's points: one split's row of each valid check, oldest first.
const seriesOf = (rows, split) => rows.filter((r) => r.split === split && r.scored > 0)
// The rows of one valid check, a split each, in the order a person reads them.
const checkSplits = (rows, p) => ['test', 'holdout', 'dev', 'all'].map((s) => rows.find((r) => r.workflow_run_id === p.workflow_run_id && r.check_n === p.check_n && r.split === s && r.scored > 0)).filter(Boolean)
// How many questions one try of a check scored on a split.
const questionsOf = (p) => p.questions ?? Math.round(p.scored / 2)
/** The quality headline in a sentence, for the top of the Overview and of the Set page. */
function qualityWords(H) {
  const p = H.p
  if (H.from === 'recent') return [b(recentLine(H.r)), ` (holdout and test, ${range(H.r.low, H.r.high)}), at the latest valid check.`]
  if (H.from === 'test' || H.from === 'all') return [b(`${pct(p.rate)} of answers right on ${H.from === 'all' ? 'every split together' : 'the test split'}`), `: ${of(p.passed, p.scored)} over both tries of the latest valid check, on ${plural(H.n, 'question')} (${range(p.low, p.high)}).`]
  if (H.from === 'few') return [b('Too few questions for a rate'), `: ${of(p.passed, p.scored)} answers right over both tries of the latest valid check, on ${plural(H.n, 'question')}.`]
  return 'Quality: no valid check yet.'
}
// ---- What search found ----
// Each scored answer is in one of four groups (score_retrieval.SPLIT, history_model.py RETRIEVAL_POINTS): whether
// search returned every model entity its key names, and whether it was right. It leads the Overview and a run's page.
const ANSWERS = 'Every answer'
const NEEDED = 'Dimensions, measures and views the questions need'
const SEARCH_KICKER = 'Did search find what the answers needed'
const SEARCH_WHAT = 'The share of the model entities the answers needed that search (get_context) returned to the answerer: entities found out of entities needed, over every checked answer. Each answer’s key names the entities it needs; where it names two alternatives, one is enough. If search returns the right data, most of the work is done. The table splits the answers into four groups with different owners. Search missed something and the answer was wrong: a gap in the model’s docs that the model owner can fix. Search found everything and the answer was wrong: the answerer built or read the answer wrong, the last part of the work. Right although search missed something: the answerer reached the data another way, or the key names more than the answer needs. A key that names no entity cannot be checked; it is counted apart, never as found. The pass rate is over the same answers.'
/** One try's split: the four groups with what each means, a way into the two that need work, then the pass rate. */
function searchFigure(p) {
  const into = { found_wrong: () => h('a', { href: store.linkTo('measurement', p.run_id), text: p.parts > 1 ? 'Open these answers (its first part)' : 'Open these answers', onclick: () => picked.set(ANSWERS, 'found_wrong') }),
    missed_wrong: () => h('a', { href: store.linkTo('use'), text: 'What search missed most', onclick: () => picked.set(NEEDED, 'all') }) }
  const rows = SEARCH_GROUPS.map((g) => ({ ...g, n: p[g.key] ?? 0 }))
  return h('div', {},
    plainTable(rows, [{ label: 'Answers', cell: (r) => r.label }, { label: 'How many', cell: (r) => String(r.n), num: true }, { label: 'What it means', cell: (r) => r.who },
      { label: 'Look', optional: true, cell: (r) => (r.n && into[r.key] ? into[r.key]() : '') }]),
    h('p', { class: 'lead2__say' }, searchRest(p) ? `${searchRest(p)} ` : '', p.scored ? [h('strong', { text: `Pass rate: ${of(p.passed, p.scored)} answers right (${pct(p.pass_rate)})` }), ', over the same scored answers.'] : 'No answer was scored.',
      p.not_scored ? ` ${plural(p.not_scored, 'answer')} had no verdict, and are in neither number.` : ''))
}
/** A run's try the run page leads with: its last try of a model people use, else its last try. */
const runSearchPoint = (rows) => arr(rows).filter((r) => isTrue(r.in_use)).at(-1) || arr(rows).at(-1)
const searchFrom = (p) => h('p', { class: 'asked' }, 'From ', link('measurement', p.run_id, measurementName(p.run_id)), p.parts > 1 ? `, measured in ${p.parts} parts` : '', '.')

/** Which target the app shows, and a choice of the others: every target with history or on the list. */
function targetPicker() {
  const el = h('p', { class: 'built' }, 'Target: ', h('strong', { text: TARGET || 'none yet' }))
  kitQuery(Q.targets).then((rows) => {
    const others = (rows || []).map((r) => r.target).filter((t) => t && t !== TARGET)
    if (!others.length) return
    const pick = h('select', { 'aria-label': 'Show another target' }, h('option', { value: '' }, 'Show another target…'),
      ...others.map((t) => h('option', { value: t }, t)))
    pick.addEventListener('change', () => { if (pick.value) location.assign(targetHref(pick.value)) })
    el.append(' · ', pick)
  }, () => {})
  return el
}
function overview() {
  return [targetPicker(), builtAfter(), blocks(
    block({
      kicker: SEARCH_KICKER, span: 12, period: false, allowEmpty: true, reserve: 420, queries: () => [Q.search],
      what: `${SEARCH_WHAT} The numbers are from the newest scored try of a model people use (never a candidate’s draft, a rerun, or focus questions). The trend has every such try, oldest first: the share of entities found beside answers right, so an edit’s effect on each shows apart.`,
      headline: ([rows]) => { const p = rows.at(-1); return p ? [b(searchHead(p))] : 'Nothing says yet whether search found what the answers needed: no quality measurement of a model people use has been scored.' },
      draw: ([rows], body) => {
        const p = rows.at(-1)
        if (!p) return put(body, state('No quality measurement of a model people use has been recorded yet. A measure-quality run records one, with what search returned for each answer.'))
        put(body, searchFrom(p), searchFigure(p), h('p', { class: 'kicker', text: 'Over time · entities found, and answers right' }))
        trendChart(body, rows.filter((r) => r.entities_needed > 0), { label: (x) => when(x.started_at), value: (x) => x.entity_share, name: 'Entities found', also: { name: 'Answers right', value: (x) => x.pass_rate },
          format: pct, page: (x) => ['measurement', x.run_id], what: 'scored try' })
      },
    }),
    block({
      kicker: 'What people use', span: 12, period: false, allowEmpty: true, reserve: 120, queries: () => [Q.trafficSources, Q.windows, Q.needTotals],
      what: USE_WHAT,
      headline: ([src, win, nt]) => useHeadline(src, win, nt),
      draw: ([src, win, nt], body) => put(body, h('p', { class: 'lead2__say' }, ...useSentences(src, win, nt), ' The two numbers below measure this use: quality on the questions, latency on the queries. ', link('use', null, 'What people use'), ' has each source, query and field.')),
    }),
    block({
      kicker: 'Quality and latency now', span: 12, period: false, allowEmpty: true, reserve: 380, queries: () => [Q.quality, Q.latency, Q.recent, Q.stability],
      what: `The quality number comes from the latest valid check of a model people use (never a candidate’s draft). ${RULE_OF_TEN} So the app picks, in this order: the questions people asked in the ${RECENT_DAYS} days before the check, on the holdout and test questions only (a question passes when both tries answered it right), when the check scored ${MIN_HEADLINE} or more of them; else the test split, when it has ${MIN_HEADLINE} or more questions; else every split together. It says which it used and why, with the count and the 95% range. The latency numbers are per query, from the latest replay: the typical query is the time half the queries finish within, and the slowest 5% is the time one query in twenty takes or exceeds. A query the workload runs ten times counts ten times.`,
      // Quality leads with each question's stability over every run of the model people use now; the pass rate and
      // its range stay in the figure below. With no stability yet, the rate leads as before.
      headline: ([q, l, rc, sb]) => {
        const t = l.filter(usable).at(-1)
        const stable = stabilityLine(arr(sb)[0])
        return [stable ? [b(stable), ` over every run of the model people use now.`] : qualityWords(qualityHeadline(q, recentPoints(rc))), ' ', t ? [b(`Typical query ${secs(t.p50_ms)}`), `; the slowest 5% take ${secs(t.p95_ms)} or more.`] : 'Latency: no replay has been measured yet.'].flat()
      },
      draw: ([q, l, rc], body) => {
        const recent = recentPoints(rc)
        const H = qualityHeadline(q, recent)
        const left = h('div', {}, h('p', { class: 'kicker', text: { recent: 'Quality · recently asked questions answered right', test: 'Quality · test questions answered right', all: 'Quality · answers right, every split together', few: 'Quality · too few questions for a rate', none: 'Quality' }[H.from] }))
        if (H.from === 'none') left.append(h('p', { class: 'lead2__none', text: NO_CHECK }))
        else if (H.from === 'recent') recentFigure(left, H.r, recent.filter((x) => x.n >= MIN_HEADLINE).at(-2), seriesOf(q, q.some((x) => x.split === 'test') ? 'test' : 'all'))
        else splitFigure(left, H, q)
        const reps = l.filter(usable)
        const t = reps.at(-1)
        const right = h('div', {}, h('p', { class: 'kicker', text: 'Latency · the typical query' }))
        if (!t) right.append(h('p', { class: 'lead2__none', text: NO_REPLAY }))
        else {
          put(right, h('span', { class: 'figure', text: secs(t.p50_ms) }),
            h('p', { class: 'lead2__say' }, `Half of the workload’s queries finish within ${secs(t.p50_ms)}; the slowest 5% take ${secs(t.p95_ms)} or more. ${pct(t.share_instant ?? 0)} finish in under a second and ${pct(t.share_slow ?? 0)} take over 5 seconds`, t.failed ? `; ${t.failed} of ${t.queries} failed` : '', '. ',
              bytesSentence(t), ' From the latest replay (', link('measurement', t.run_id, measurementName(t.run_id)), '). ', link('latency', null, 'The Latency page'), ' shows where the time goes.'))
          trendChart(right, reps, { label: (x) => when(x.started_at), value: (x) => x.p50_ms, name: 'Typical query', also: { name: 'Slowest 5%', value: (x) => x.p95_ms }, format: secs, page: (x) => ['measurement', x.run_id], what: 'replay' })
        }
        put(body, h('div', { class: 'lead2' }, left, right))
      },
    }),
    block({
      kicker: 'The set', span: 12, period: false, allowEmpty: true, reserve: 90, queries: () => [Q.questions],
      what: 'The questions every quality run measures, and how many of them have a key that can be scored. Each question belongs to one split, chosen once: dev, holdout or test. The Set page says what each is for, how the set did and how it changed.',
      headline: ([qs]) => (qs.length ? setLine(setCounts(qs)) : 'This package has no questions yet.'),
      draw: ([qs], body) => {
        if (!qs.length) return put(body, state('The set is empty: no question has been stored for this package. A sample-logs run adds the questions people asked; R set-rows stores a set written by hand.'))
        put(body, h('p', { class: 'lead2__say' }, 'Every quality run uses this same set. ', link('set', null, 'The set'), ' describes it; ', link('questions', null, 'Questions'), ' lists each one with its key.'))
      },
    }),
    block({
      kicker: 'Work in the last 30 days', span: 6, period: false, allowEmpty: true, reserve: 150, queries: () => [Q.work],
      what: 'Workflow runs started in the last 30 days, counted once for each kind of work they did. A run that sampled the logs, measured and then improved counts under each.',
      headline: ([rows]) => (rows.length ? [b(rows[0].kind_label), ` is what ran most: ${plural(rows[0].runs, 'run')}.`] : 'No workflow run started in the last 30 days.'),
      draw: ([rows], body) => (rows.length ? put(body, h('ul', { class: 'rows' }, rows.map((r) => h('li', {}, h('a', { href: store.linkTo('runs'), text: r.kind_label, onclick: () => picked.set(RUNS, r.kind) }), h('span', { text: plural(r.runs, 'run') }))))) : put(body, state('No optimize workflow has run on this package in the last 30 days. The Runs page lists the earlier ones.'))),
    }),
    block({
      kicker: 'What needs a person', span: 6, period: false, allowEmpty: true, reserve: 150, queries: () => [Q.attention],
      what: 'Things the workflows cannot settle on their own: keys waiting for review, selected questions with no usable key, checks that came out invalid, workflows that stopped or never recorded an end, and candidates a run stopped before deciding. A command that failed and passed when it was run again is not one of them.',
      headline: ([rows]) => (rows.some((r) => r.n > 0) ? [b(plural(rows.filter((r) => r.n > 0).length, 'thing')), ' to look at.'] : 'Nothing is waiting for a person.'),
      draw: ([rows], body) => {
        const open = rows.filter((r) => r.n > 0)
        if (!open.length) return put(body, state('Nothing to do: no key is waiting for review, every selected question can be scored, no check came out invalid, and no workflow stopped.'))
        const pick = { no_key: [QUESTIONS, 'unusable'], keys: [QUESTIONS, 'needs_review'], open_candidates: [CANDIDATES, 'undecided'] }
        put(body, h('ul', { class: 'rows' }, open.map((r) => h('li', {}, h('a', { href: store.linkTo(r.opens), text: r.label, onclick: () => pick[r.what] && picked.set(...pick[r.what]) }), h('span', { text: String(r.n) })))))
      },
    }),
    block({
      kicker: 'What changed', span: 12, period: false, allowEmpty: true, reserve: 150, queries: () => [Q.candidates, Q.candidateCounts],
      what: 'Every candidate that was kept or went further (a pull request, merged, published, confirmed), newest first, with its effect and its pull request. Proposed, rejected, inconclusive and undecided candidates are counted; the Candidates page lists them with why.',
      // The counts are measures over every candidate; the list is of the newest ones candidate_row returns.
      headline: ([rows, counts]) => {
        const t = arr(counts)[0] || {}
        if (!Number(t.candidate_total)) return 'No candidate has been tried yet.'
        return [b(plural(Number(t.kept_total), 'candidate')), ` kept or in a pull request; ${t.proposed_total} proposed and waiting for a person, ${t.rejected_total} rejected, ${t.inconclusive_total} inconclusive, ${t.undecided_total} left undecided.`]
      },
      draw: ([rows, counts], body) => {
        const kept = rows.filter(isKept)
        if (!kept.length) return put(body, state(rows.length ? 'No candidate was kept, so nothing changed in the package. The Candidates page says why each one was not kept.' : 'No edit to the package has been tried yet. An improve-quality or improve-latency run records each candidate it tries here.'))
        const said = listedOf(rows.length, arr(counts)[0]?.candidate_total, 'candidate')
        if (said) put(body, h('p', { class: 'asked', text: `${said} Only the kept ones among them are below.` }))
        put(body, h('ul', { class: 'story' }, kept.map((c) => h('li', {}, link('candidate', c.candidate_id, c.title), ' · ', status(c.status, c.status_label), effectWithTokens(c) ? ` · ${effectWithTokens(c)}` : '', c.pr_url ? [' · ', prLink(c)] : ''))))
      },
    }),
    runsTable({ kicker: 'Recent runs', limit: 8 }),
  )]
}
// Kept, or further along. A `predicted` candidate is only proposed: a person has not published it yet.
const isKept = (c) => ['kept', 'pr_opened', 'merged', 'published', 'confirmed'].includes(c.status)
const RECENT_DAYS = 7  // history_model.RECENT_DAYS: the window the recently_asked view reads; each row carries it too
// The recently-asked rows of the checks a quality number counts from: valid, of a model people use.
const recentPoints = (rows) => arr(rows).filter((r) => r.verdict === 'VALID' && r.role !== 'candidate')
// What a replay cost the warehouse, in a sentence: bytes, never money.
const bytesSentence = (t) => (t.bytes_recorded ? `The warehouse read ${bytes(t.bytes_weighted)} for a day of the workload.` : 'How much data the warehouse read was not recorded for this replay.')
// The recently-asked figure: k of N with its range, what it covers, the figures beside it, and how it compares.
function recentFigure(left, r, prev, pts) {
  const rate_ = { passed: r.passed, scored: r.n, low: r.low, high: r.high }
  const also = [r.share_of_window_asks != null ? `They hold ${pct(r.share_of_window_asks)} of the ${plural(r.window_asks, 'ask')} the logs held in that window.` : 'No log sample covered that window, so the share of its asks is not known.',
    ` Over every split: ${of(r.all_passed, r.all_n)} (${range(r.all_low, r.all_high)}).`, r.test_n ? ` On test alone: ${of(r.test_passed, r.test_n)} (${range(r.test_low, r.test_high)}).` : ' No test question was asked.',
    r.users_rate != null ? ` Weighted by how many people asked each: ${pct(r.users_rate)} (a point estimate, with no range).` : '']
  put(left, h('span', { class: 'figure', text: pct(r.passed / r.n) }),
    h('p', { class: 'lead2__say' }, `Of the ${r.n} holdout and test questions people asked from ${day(r.window_start)} to ${day(r.window_end)}, ${of(r.passed, r.n)} passed both tries of the latest valid check (`, link('run', r.workflow_run_id, runName(r.workflow_run_id)), `). The true rate plausibly lies between ${pct(r.low)} and ${pct(r.high)}. `, ...also,
      prev ? ` The check before it read ${of(prev.passed, prev.n)} on its own window. Each window holds different questions, so the two are compared only by their ranges, which ${rangesOverlap(r, prev) ? 'overlap: no change is shown' : 'do not overlap: the rate moved'}.` : ''),
    rate(`Recently asked, holdout and test, latest valid check`, rate_))
  if (pts.length) trendChart(left, pts, { label: (x) => when(x.at), value: (x) => x.rate, name: `${SPLIT_NAME[pts.at(-1).split]} split answered right`, low: (x) => x.low, high: (x) => x.high, format: pct, page: (x) => ['run', x.workflow_run_id], what: 'valid check' })
}
// The figure over a split (test, or every split together), or no figure when too few questions were scored:
// always with the count, the range, each split beside it, and why this number leads.
function splitFigure(left, H, rows) {
  const p = H.p
  const each = checkSplits(rows, p)
  const beside = h('div', { class: 'rates' }, each.map((x) => rate(`${SPLIT_NAME[x.split]} · ${plural(questionsOf(x), 'question')}, both tries`, x)))
  const run = ['the latest valid check (', link('run', p.workflow_run_id, runName(p.workflow_run_id)), ')']
  if (H.from === 'few') {
    return put(left, h('p', { class: 'lead2__none' }, `No rate is shown: the latest valid check scored ${plural(H.n, 'question')}. ${RULE_OF_TEN}`),
      h('p', { class: 'lead2__say' }, `${of(p.passed, p.scored)} answers were right over both tries of `, run, `. Why not another number: ${H.why}.`), beside)
  }
  const pts = seriesOf(rows, p.split)
  const prev = pts.at(-2)
  put(left, h('span', { class: 'figure', text: pct(p.rate) }),
    h('p', { class: 'lead2__say' }, `${of(p.passed, p.scored)} answers right over both tries of `, run, `, on ${plural(H.n, 'question')}: ${SPLIT_WORDS[p.split]}. The true rate plausibly lies between ${pct(p.low)} and ${pct(p.high)}.`,
      prev ? ` The valid check before it read ${pct(prev.rate)}; the two ranges ${rangesOverlap(p, prev) ? 'overlap, so no change is shown' : 'do not overlap, so the rate moved'}.` : ''),
    h('p', { class: 'asked', text: `Why this number: ${H.why}. ${H.from === 'all' ? `${RULE_OF_TEN} Dev questions are read to choose edits, so this number flatters an improve run; the test split leads once it holds ${MIN_HEADLINE} or more questions.` : RULE_OF_TEN}` }),
    beside)
  trendChart(left, pts, { label: (x) => when(x.at), value: (x) => x.rate, name: 'Answered right', low: (x) => x.low, high: (x) => x.high, format: pct, page: (x) => ['run', x.workflow_run_id], what: 'valid check' })
}

// ---- What people use ----
const USE_WHAT = 'What the package is used for, before how well it does. The questions come from the logs (each read of them is a window); with none read, the set’s questions stand in for them. The queries are the latest replay’s workload: the queries the logs held, each with how often it ran. The sources, dimensions, measures and views are the ones the set’s questions need: each question’s key names them, so this is what the quality number tests. Field-level use of the logged queries is not recorded: a query that runs a named view uses the fields that view defines.'
const total = (rows, k) => sum(rows, k) ?? 0
function useHeadline(src, win, nt) {
  const t = nt[0] || {}
  const asks = total(win, 'asks')
  const runs = total(src, 'runs')
  if (!src.length && !asks && !t.questions) return 'Nothing recorded yet: no log sample, no replay, no answered question.'
  return [src.length ? [b(plural(runs, 'query run')), ` over ${plural(src.length, 'source')}`] : 'No queries replayed',
    asks ? [', ', b(plural(asks, 'question')), ' asked in the logs'] : ', no questions read from the logs', t.questions ? `; the set’s ${plural(t.questions, 'question')} need ${plural(t.sources, 'source')}.` : '.'].flat()
}
function useSentences(src, win, nt) {
  const t = nt[0] || {}
  const runs = total(src, 'runs')
  const top = src[0]
  const asks = total(win, 'asks')
  return [
    top ? `The latest replay’s workload ran ${plural(runs, 'query', 'queries')} on ${plural(src.length, 'source')}; ${top.source_name} took ${pct(top.runs / (runs || 1))} of them. ` : 'No replay has recorded a workload yet. ',
    asks ? `The logs held ${plural(asks, 'ask')} of ${plural(total(win, 'question_groups'), 'distinct question')} over ${plural(win.length, 'window')}. ` : 'No questions have been read from the logs, so the set’s questions stand in for what people ask. ',
    t.questions ? `The set’s ${plural(t.questions, 'question')} need ${plural(t.sources, 'source')}, ${plural(t.dimensions, 'dimension')}, ${plural(t.measures, 'measure')} and ${plural(t.views, 'view')}.` : 'No answered question has recorded what it needs from the model.',
  ]
}
function usePage() {
  return [pageHead('What people use', `What this package is used for: what people ask, which queries they run on which sources, and which sources, dimensions, measures and views the questions need. Quality is measured on the questions and latency on the queries, so this is what both numbers stand for.`),
    blocks(
      block({
        kicker: 'In short', span: 12, period: false, allowEmpty: true, reserve: 100, queries: () => [Q.trafficSources, Q.windows, Q.needTotals], what: USE_WHAT,
        headline: ([src, win, nt]) => useHeadline(src, win, nt),
        draw: ([src, win, nt], body) => put(body, h('p', { class: 'lead2__say' }, ...useSentences(src, win, nt))),
      }),
      tableBlock({
        kicker: 'Queries people run, by source', queries: () => [Q.trafficSources], span: 6,
        what: 'From the latest replay’s workload: the queries the logs held, each counted as often as it ran. Runs is that count; views is how many named views those queries ran.',
        rows: ([rows]) => { const all = total(rows, 'runs') || 1; return rows.map((r) => ({ ...r, share: pct(r.runs / all) })) },
        empty: 'No replay has recorded a workload yet. A measure-latency run replays the queries the logs hold.',
        columns: [{ key: 'source_name', label: 'Source' }, { key: 'runs', label: 'Runs', align: 'right' }, { key: 'share', label: 'Share of runs', align: 'right' }, { key: 'queries', label: 'Distinct queries', align: 'right' }, { key: 'views', label: 'Views', align: 'right' }],
      }),
      tableBlock({
        kicker: 'What the questions need, by source', queries: () => [Q.needSources], span: 6,
        what: 'For each source, how many of the set’s questions need it, and how many of its dimensions, measures and views their keys name. Delivered is how often retrieval handed those to the answerer when it answered: a low share points at docs the search does not find.',
        rows: ([rows]) => rows.map((r) => ({ ...r, delivered: r.delivered_share == null ? '' : pct(r.delivered_share) })),
        empty: 'No answered question has recorded what it needs. A quality run records it for each question whose key names its fields.',
        columns: [{ key: 'source_name', label: 'Source' }, { key: 'questions', label: 'Questions', align: 'right' }, { key: 'dimensions', label: 'Dimensions', align: 'right' }, { key: 'measures', label: 'Measures', align: 'right' }, { key: 'views', label: 'Views', align: 'right' }, { key: 'delivered', label: 'Delivered', align: 'right' }],
      }),
      tableBlock({
        kicker: 'The queries people run', queries: () => [Q.trafficQueries], open: { entity: 'query', key: 'query_id' },
        what: 'Each query of the latest replay’s workload, the most run first, with its typical time cold and the stored table that answered it, if any. Open one for its time in every replay.',
        rows: ([rows]) => rows.map((r) => ({ ...r, view: r.view_name || 'Written out in full', time: secs(r.median_ms), from: r.stored_table || 'Live' })),
        empty: 'No replay has recorded a workload yet.',
        columns: [{ key: 'source_name', label: 'Source' }, { key: 'view', label: 'View' }, { key: 'times_run', label: 'Runs', align: 'right' }, { key: 'time', label: 'Typical time', align: 'right' }, { key: 'from', label: 'Answered from' }],
      }),
      tableBlock({
        kicker: NEEDED, queries: () => [Q.needEntities],
        what: 'Each field or view a question’s key names, with how many questions need it, how often retrieval delivered it to the answerer, and how many answers it was missing from: what search missed most comes first, over every measurement. A field search keeps missing is one whose docs do not say what people ask.',
        rows: ([rows]) => rows.map((r) => ({ ...r, name: r.field || r.source_name, delivered: r.delivered_share == null ? '' : pct(r.delivered_share) })),
        empty: 'No answered question has recorded what it needs.',
        filter: { label: 'Show', initial: 'all', none: (o) => `No ${o.label.toLowerCase()} is needed by a question.`,
          options: [{ key: 'all', label: 'All', test: () => true }, { key: 'dimension', label: 'Dimensions', test: (r) => r.kind === 'dimension' }, { key: 'measure', label: 'Measures', test: (r) => r.kind === 'measure' }, { key: 'view', label: 'Views', test: (r) => r.kind === 'view' }] },
        columns: [{ key: 'kind_label', label: 'Kind' }, { key: 'source_name', label: 'Source' }, { key: 'name', label: 'Name' }, { key: 'questions', label: 'Questions', align: 'right' }, { key: 'delivered', label: 'Delivered', align: 'right' },
          { key: 'times_missed', label: 'Answers missing it', align: 'right' }],
      }),
      tableBlock({
        kicker: 'What people ask', queries: () => [Q.mostAsked], open: { entity: 'question', key: 'qid' },
        what: 'The set’s questions people asked, from the logs, the most asked first: how often, by how many people, and how often the question was answered right over every measurement.',
        rows: ([rows]) => rows.map((q) => ({ ...q, right: q.answers_scored ? `${q.answers_right} of ${q.answers_scored}` : 'Never scored', last: q.last_seen ? day(q.last_seen) : '' })),
        empty: 'No question in the set has asks from the logs: no log sample has been read for this package. The set’s questions stand in for what people ask (The set page lists them).',
        columns: [{ key: 'qid', label: 'Question', format: questionText }, { key: 'asks', label: 'Asks', align: 'right' }, { key: 'users', label: 'People', align: 'right' }, { key: 'last', label: 'Last asked' }, { key: 'right', label: 'Right, of scored answers' }],
      }),
    )]
}

// ---- Runs ----
const RUNS = 'Every workflow run'
const QUESTIONS = 'Every question and its key'
const CANDIDATES = 'Every candidate'
// Why a kind of work stopped, in words: "stopped: the logs could not be read".
const stopWords = (k) => `${k.status === 'lost' ? 'no end was recorded' : k.status_label}${k.reason_label ? `: ${k.reason_label}` : ''}`
function runsTable({ kicker, limit = null }) {
  return tableBlock({
    kicker, queries: () => [Q.runs, Q.runTotal], open: { entity: 'run', key: 'workflow_run_id' }, sort: { key: 'started_at', desc: true },
    cut: limit ? null : ([rows, total]) => listedOf(rows.length, arr(total)[0]?.runs, 'run'),
    what: 'One row for each workflow run: what it ran, when, on which version of the package, and what it found, in one sentence. A quality number is counted only from a valid check, as the lower to the higher of its two tries; an improve run says its baseline. A latency number is its replay’s typical query and slowest 5%. A run that ended without doing anything (it was cut off, or stopped before it measured) is kept under a toggle, below the others.',
    rows: ([rows]) => rows.slice(0, limit ?? rows.length).map((w) => ({ ...w, result: runOutcome(w), where: runPlaces(w), kinds_run: arr(w.kinds).map((k) => k.kind) })),
    empty: 'No workflow run has been recorded for this package yet. Each optimize workflow records its run here as it starts.',
    fold: { test: stoppedEarly, summary: (n) => `Show ${plural(n, 'run')} that stopped early` },
    filter: limit ? null : { label: 'Show runs that', initial: 'all', none: (o) => `No run ${o.label.toLowerCase()} yet.`, options: [{ key: 'all', label: 'Did anything', test: () => true },
      ...['measure_quality', 'improve_quality', 'measure_latency', 'improve_latency'].map((k) => ({ key: k, label: KIND_WORDS[k], test: (w) => w.kinds_run.includes(k) }))] },
    columns: [
      { key: 'workflow_run_id', label: 'Run, and when it started (UTC)', format: runName },
      { key: 'where', label: 'Where it ran' }, { key: 'base_version', label: 'Package version' }, { key: 'result', label: 'What it found' },
    ],
  })
}
const KIND_WORDS = { measure_quality: 'Measured quality', improve_quality: 'Improved quality', measure_latency: 'Measured latency', improve_latency: 'Improved latency' }
const runsPage = () => [pageHead('Runs', 'Every workflow run on this package, newest first. A run is one request, start to finish. Open one for its story: what it was asked, what it measured, what it tried, and why it ended as it did.'), blocks(runsTable({ kicker: RUNS }))]

// ---- One run ----
// Which model a pair of tries measured, in words.
// What a quality measurement answered, in the runs table's few words; the measurement's page says more.
const measuredWhat = (m) => (isTrue(m.confirms_kept) ? 'The whole set: the confirm check' : m.selection === 'focus' ? `Focus questions${m.selection_members != null ? ` (${m.selection_members})` : ''}`
  : m.selection_reason_label ? `The whole set (focus fell back: ${m.selection_reason_label})` : 'The whole set')
// The confirm check is a candidate check of every question; its first measurement says so.
const isConfirmCheck = (k, ms) => arr(ms).some((m) => isTrue(m.confirms_kept) && m.run_id === String(k.run_a || '').split(',')[0])
const triedModel = (k, ms = []) => (isConfirmCheck(k, ms) ? 'Every kept edit, on every question: the confirm check' : k.role === 'candidate' ? candidateName(k.candidate_id) : k.role === 'confirm' ? 'The published version, after the candidate was merged' : k.role === 'baseline' ? 'The published model, before any edit' : 'The published model')
const TRY = { a: 'try 1', b: 'try 2' }
// One measurement's result in a few words.
const measurementResult = (m) => (m.kind === 'quality' ? (m.passed == null ? 'Not scored' : `${of(m.passed, m.questions)} right`) : !usable(m) ? cap(notMeasured(m)) : `${cap(latencyWords(m) ?? 'no time recorded')}${m.failed ? `; ${m.failed} of ${m.queries} failed` : ''}`)
/**
 * A row of the run's measurements table: one measurement, or one try that was measured in parts, shown as one
 * measurement ("72 of 82 right, measured in 2 parts") with its parts inside it.
 */
function measurementItem(item) {
  if (item.row) {
    const m = item.row
    return { name: stamp(m.started_at, m.label), open: ['measurement', m.run_id], what: m.rerun != null ? 'Chosen questions' : m.kind === 'latency' ? 'The workload' : measuredWhat(m), result: measurementResult(m),
      seconds: m.seconds, turns: m.turns_total, tokens: tokenWords(m.input_tokens, m.output_tokens) }
  }
  const ps = item.parts
  const inside = more(`Its ${ps.length} parts`, h('ul', { class: 'rows' }, ps.map((m) => h('li', {}, link('measurement', m.run_id, `Part ${m.part} of ${m.parts} · ${when(m.started_at)}`), h('span', { text: measurementResult(m) })))))
  return { name: h('div', {}, stamp(ps[0].started_at, ps[0].label), inside), open: null, what: `The whole set, in ${ps.length} parts`, result: tryWords(item), seconds: sum(ps, 'seconds'), turns: sum(ps, 'turns_total'),
    tokens: tokenWords(sum(ps, 'input_tokens'), sum(ps, 'output_tokens')) }
}
function runPage(s) {
  const id = s.id
  const detail = (rs) => ({ run: rs[0], measurements: rs[1], checks: rs[2], check_splits: rs[3], samples: rs[4], flips: rs[5] })
  const mine = () => Q.run(id)
  return [
    head({ crumbs: () => [['runs', null, 'Runs']], title: () => runName(id) }),
    blocks(
      block({
        kicker: SEARCH_KICKER, period: false, allowEmpty: true, reserve: 300, queries: () => [Q.runSearch(id)],
        what: `${SEARCH_WHAT} The numbers are from this run’s last scored try of a model people use, else its last try (a candidate’s draft, say). Every try of the run is under the toggle.`,
        headline: ([rows]) => { const p = runSearchPoint(rows); return p ? [b(searchHead(p))] : null },
        draw: ([rows], body) => {
          const p = runSearchPoint(rows)
          if (!p) return hide(body)
          put(body, searchFrom(p), searchFigure(p))
          if (rows.length > 1) {
            put(body, more(`Every try of this run (${rows.length})`, plainTable(rows, [{ label: 'Try', cell: (r) => measurementName(r.run_id) },
              ...SEARCH_GROUPS.map((g) => ({ label: g.label, cell: (r) => String(r[g.key] ?? 0), num: true })),
              { label: 'Not checkable', cell: (r) => String(r.not_checkable ?? 0), num: true }, { label: 'Entities found', cell: (r) => (r.entities_needed ? `${pct(r.entity_share)} (${r.entities_found} of ${r.entities_needed})` : ''), num: true },
              { label: 'Pass rate', cell: (r) => (r.scored ? `${of(r.passed, r.scored)} (${pct(r.pass_rate)})` : 'Not scored') }], { open: (r) => ['measurement', r.run_id] })))
          }
        },
      }),
      block({
        kicker: 'What this run did', period: false, allowEmpty: true, reserve: 220, queries: () => [...Q.run(id), Q.story],
        what: 'The run’s story, written from its rows: what it was asked (in one line, with the full text behind a toggle), what it measured, what it tried, and what became of each candidate, with the reason written from the keep rule’s evidence. What it took is in time, turns and tokens.',
        headline: (rs) => { const w = arr(detail(rs).run)[0]; return w ? [b(w.title), `. ${runOutcome(w)}`] : 'This run is not in the history.' },
        draw: (rs, body) => {
          const d = detail(rs)
          const w = arr(d.run)[0]
          if (!w) return put(body, state('This run is not in the history this version of the app reads. It may have been recorded after this version was built: open the newest version of the app.'))
          const ms = arr(d.measurements).filter((m) => m.run_id)
          const evals = ms.filter((m) => m.kind === 'quality')
          put(body, w.request ? [h('p', { class: 'asked', text: `Asked: ${requestSummary(w)}` }), more('The full text of what it was asked', fullText(withoutMoney(w.request)), w.request !== withoutMoney(w.request) ? missing('An amount of money in the text is left out: this app shows cost in time, tokens and bytes.') : null)] : missing('What it was asked was not stored with this run.'),
            facts([['Started (UTC)', when(w.started_at)], ['Last activity', when(w.ended_at)], ['Where it ran', runPlaces(w)], ['Package version it started from', w.base_version], ['optimize-agents version', w.agents_version],
              ['Time spent measuring', dur(sum(ms, 'seconds'))], ['Answerer turns', sum(evals, 'turns_total')], ['Answerer tokens', evals.length ? tokenWords(sum(evals, 'input_tokens'), sum(evals, 'output_tokens')) ?? NO_TOKENS : null]]),
            h('ul', { class: 'story' }, runStory(d, w, rs[6])))
        },
      }),
      block({
        kicker: 'Timeline', period: false, allowEmpty: true, reserve: 320, headline: null, queries: () => [Q.timeline(id), Q.run(id)[0], Q.story],
        what: 'Everything the run did, oldest first, in plain words: each workflow as it started, each measurement and command, each pair of tries as it was compared, and each move of a candidate. A row with a link opens the measurement or candidate it is about. A try that was measured in parts is one row, with its parts inside it. A command that failed and passed when it was run again says so; it is not a stop. A step that stopped says why, when the run recorded a reason. Commands an older run did not name are under a toggle at the end. Times are UTC.',
        of: ([rows]) => { const n = rows.filter((r) => !isTrue(r.unnamed)).length; return n ? ` · ${plural(n, 'row')}` : '' },
        draw: ([rows, run, story], body) => (rows.length ? put(body, timeline(rows, arr(run)[0], story)) : put(body, state('This run recorded no steps: it started and did nothing more that was stored.'))),
      }),
      block({
        kicker: 'Each model, measured twice', period: false, allowEmpty: true, reserve: 200, queries: mine,
        what: `A check is two measurements (tries) of one model, compared. It is VALID unless the harness failed: too many answers with no verdict, too many doubted keys, or a flip from a failed run. A try that measured the set in parts is one try: its parts are listed inside it. ${RANGE_NOTE}`,
        headline: (rs) => { const ks = arr(detail(rs).checks).filter((k) => k.check_n != null); return ks.length ? [b(plural(ks.filter((k) => k.verdict === 'VALID').length, 'check')), ` of ${ks.length} came out valid.`] : null },
        draw: (rs, body) => {
          const d = detail(rs)
          const ks = arr(d.checks).filter((k) => k.check_n != null)
          if (!ks.length) return hide(body)
          for (const k of ks) {
            const sp = arr(d.check_splits).filter((x) => x.check_n === k.check_n)
            const ids = (v) => String(v || '').split(',').filter(Boolean)
            const behind = new Set([...ids(k.run_a), ...ids(k.run_b)])
            const tries = groupTries(arr(d.measurements).filter((m) => behind.has(m.run_id)))
            put(body, part(triedModel(k, d.measurements),
              h('p', { class: 'lead2__say' }, status(k.verdict, k.verdict), k.failed_test_words ? `: ${k.failed_test_words}. Not a quality number.` : '.', ` ${of(k.passed_a, k.cases) ?? '?'} right on try 1 and ${of(k.passed_b, k.cases) ?? '?'} on try 2`,
                k.flips != null ? `; ${k.flips} of ${k.compared} questions flipped between them${k.flip_low == null ? '' : ` (${range(k.flip_low, k.flip_high)})`}` : '', k.unscored ? `; ${k.unscored} with no verdict` : '', k.no_golden ? `; ${k.no_golden} with no usable key` : '', k.doubted ? `; ${k.doubted} keys doubted` : '', '.'),
              more('The measurements behind it', h('ul', { class: 'rows rows--nested' }, tries.map((t) => (t.row ? h('li', {}, link('measurement', t.row.run_id, measurementName(t.row.run_id)), h('span', { text: measurementResult(t.row) }))
                : h('li', {}, h('div', {}, `${cap(TRY[t.parts[0].side] || 'A try')}: ${tryWords(t)}`, h('ul', { class: 'rows' }, t.parts.map((m) => h('li', {}, link('measurement', m.run_id, `Part ${m.part} of ${m.parts} · ${when(m.started_at)}`), h('span', { text: measurementResult(m) }))))), h('span')))))),
              sp.length ? h('div', { class: 'rates' }, sp.map((x) => rate(`${SPLIT_NAME[x.split] || x.split} · ${TRY[x.side] || x.side}`, x))) : null))
          }
        },
      }),
      tableBlock({
        kicker: 'Candidates of this run', queries: () => [...Q.run(id), Q.story], hideEmpty: true, open: { entity: 'candidate', key: 'candidate_id' },
        what: 'Each attempt this run made to improve the package, in the order it tried them, with where it got to, its effect over the whole set on each try, and why, written from the keep rule’s evidence.',
        rows: (rs) => arr(arr(detail(rs).run)[0]?.candidates).filter((c) => c.candidate_id).map((c) => candidateRow(c, rs[6])),
        columns: CANDIDATE_COLUMNS,
      }),
      block({
        kicker: 'Measurements of this run', period: false, allowEmpty: true, reserve: 200, headline: null, queries: mine,
        what: 'Every eval run and replay this run made, named by when it ran and which model it measured. A try that measured the set in parts is one row, with the whole try’s result and its parts inside it. A rerun answers only the questions the keep rule asked for; it is evidence for one candidate, never a number for the set. What each took is in time, the answerer’s turns and its tokens (everything it read, cache included, and everything it wrote).',
        of: (rs) => { const n = groupTries(arr(detail(rs).measurements).filter((m) => m.run_id)).length; return n ? ` · ${n}` : '' },
        draw: (rs, body) => {
          const ms = arr(detail(rs).measurements).filter((m) => m.run_id)
          if (!ms.length) return hide(body)
          put(body, plainTable(groupTries(ms).map(measurementItem), [{ label: 'Measurement', cell: (x) => x.name }, { label: 'What it measured', cell: (x) => x.what }, { label: 'Result', cell: (x) => x.result },
            { label: 'Took', cell: (x) => dur(x.seconds) ?? '', num: true }, { label: 'Answerer turns', optional: true, cell: (x) => x.turns ?? '', num: true }, { label: 'Answerer tokens', optional: true, cell: (x) => x.tokens ?? '' }],
          { open: (x) => x.open, limit: 40 }))
        },
      }),
      tableBlock({
        kicker: 'Questions that flipped', queries: mine, hideEmpty: true, open: { entity: 'question', key: 'qid' },
        what: 'Questions the two tries on the same model disagreed about. The class says who fixes it: the model (it allows two readings), a person in the set (the question, rubric or key), the harness (a failed run), or nobody (the answerer slipped).',
        rows: (rs) => { const ks = arr(detail(rs).checks); return arr(detail(rs).flips).filter((f) => f.qid).map((f) => ({ ...f, on: triedModel(ks.find((k) => k.check_n === f.check_n) || {}, detail(rs).measurements), verdicts: `${verdictWord(f.verdict_a)} → ${verdictWord(f.verdict_b)}`, why: `${cap(f.cause_label || 'not classified')}${f.dimension ? ` (${f.dimension})` : ''}`, who: OWNER[f.owner] || f.owner || '' })) },
        columns: [{ key: 'qid', label: 'Question', format: questionText }, { key: 'on', label: 'Measured on' }, { key: 'split', label: 'Split' }, { key: 'verdicts', label: 'Try 1 → try 2' }, { key: 'why', label: 'Why' }, { key: 'who', label: 'Who fixes it' }],
      }),
    ),
  ]
}
const verdictWord = (v) => ({ match: 'right', no_match: 'wrong', near_match: 'near match' }[v] || (v ? String(v).replace(/_/g, ' ') : 'no verdict'))
const OWNER = { model: 'The model', set: 'A person, in the set', harness: 'The harness', skills: 'Nobody: noise', agent: 'The answerer' }
/**
 * One row of a timeline. `why` replaces the detail of a row that has a better sentence (a rejected candidate's,
 * written from the evidence); `inside` is put under the label (the parts of a try).
 */
function timelineRow(r, { why = null, inside = null } = {}) {
  const label = r.opens && r.opens_id ? link(r.opens, r.opens_id, r.label) : r.label
  const took = r.what === 'step' ? dur(r.ended_at && r.at ? (new Date(r.ended_at) - new Date(r.at)) / 1000 : null) : null
  const detail = why || r.detail || (r.p50_ms != null ? `${latencyWords(r)}, over ${plural(r.queries, 'query', 'queries')}${r.failed ? `, ${r.failed} failed` : ''}` : null)
  const quiet = (r.what === 'stage' || r.what === 'step') && r.status === 'done'
  return h('li', { class: r.what === 'stage' ? 'is-stage' : null },
    h('span', { class: 'timeline__at', text: clock(r.at) || '' }),
    h('span', { class: 'timeline__label' }, label, detail ? h('span', { class: 'timeline__detail', text: ` · ${detail}` }) : null, inside),
    h('span', { class: 'timeline__status' }, quiet ? null : status(r.status, `${r.status_label}${r.reason && r.status !== 'retried' ? `: ${r.reason}` : ''}`), took ? tone(`${quiet ? '' : ' · '}${took}`, 'quiet') : null))
}
/**
 * A run's timeline: its rows oldest first, a try measured in parts as one row with the parts inside it, a rejected
 * candidate with the reason its evidence gives, and the commands an older run did not name under a toggle.
 */
function timeline(rows, run, story) {
  const cands = new Map(arr(run?.candidates).filter((c) => c.candidate_id).map((c) => [c.candidate_id, c]))
  const why = (r) => (r.what === 'candidate' && r.status === 'rejected' && cands.has(r.opens_id) ? rejectedWhy(cands.get(r.opens_id), candidateStory(r.opens_id, story), regressed).replace(/^Rejected: /, '').replace(/\.$/, '') : null)
  const unnamed = rows.filter((r) => isTrue(r.unnamed))
  const items = groupTries(rows.filter((r) => !isTrue(r.unnamed))).map((x) => {
    if (x.row) return timelineRow(x.row, { why: why(x.row) })
    const first = x.parts[0]
    const worst = x.parts.find((p) => p.status !== 'done') || first
    return timelineRow({ ...first, label: `Measured ${first.measurement_label}`, opens: null, detail: tryWords(x), ended_at: null, status: worst.status, status_label: worst.status_label, reason: worst.reason, what: 'step' },
      { inside: more(`Its ${x.parts.length} parts`, h('ol', { class: 'timeline timeline--inner' }, x.parts.map((p) => timelineRow({ ...p, label: `Part ${p.part} of ${p.parts}`, detail: String(p.detail || '').replace(/ \(part \d+ of \d+ of the set\)$/, '') })))) })
  })
  return [h('ol', { class: 'timeline' }, items),
    unnamed.length ? more(`Show ${plural(unnamed.length, 'command')} this run did not name`, h('p', { class: 'missing', text: 'An older version of the workflows stored that a command ran, and not which. From optimize-agents 0.0.32 on, every command has a label.' }), h('ol', { class: 'timeline' }, unnamed.map((r) => timelineRow(r)))) : null]
}
// The story of a run, as sentences from its rows.
function runStory(d, w, story) {
  const out = []
  for (const s of arr(d.samples).filter((x) => x.log_kind)) {
    out.push(h('li', {}, 'It read the logs from ', b2(day(s.window_start)), ' to ', b2(day(s.window_end)), `: ${s.asks ?? '?'} asks in ${s.question_groups ?? '?'} distinct questions`, s.share_covered_by_set != null ? `, ${pct(s.share_covered_by_set)} of the asks already covered by the set` : '', `. It picked ${s.sampled ?? 0} new ${s.log_kind}.`))
  }
  for (const k of arr(d.checks).filter((x) => x.check_n != null && isConfirmCheck(x, d.measurements))) {
    out.push(h('li', {}, 'Before the pull request it measured every kept edit on every question, the confirm check: ', b2(`${of(k.passed_a, k.cases) ?? '?'} and ${of(k.passed_b, k.cases) ?? '?'} right`), '. The check is ', status(k.verdict, k.verdict), '.'))
  }
  for (const k of arr(d.checks).filter((x) => x.check_n != null && x.role !== 'candidate')) {
    const test = arr(d.check_splits).filter((x) => x.check_n === k.check_n && x.split === 'test')
    const inParts = arr(d.measurements).some((m) => m.check_n === k.check_n && m.parts > 1)
    out.push(h('li', {}, `It measured ${k.role === 'baseline' ? 'the model it started from' : k.role === 'confirm' ? 'the published version' : 'the model'} twice${inParts ? ', each try in parts' : ''}: `, b2(`${of(k.passed_a, k.cases) ?? '?'} and ${of(k.passed_b, k.cases) ?? '?'} right`), '. The check is ', status(k.verdict, k.verdict),
      k.failed_test_words ? `, because ${k.failed_test_words}, so this is not a quality number` : '', '.', test.length ? ` On the test questions: ${test.map((x) => `${of(x.passed, x.scored)} (${range(x.low, x.high)})`).join(' and ')}.` : ''))
  }
  for (const m of arr(d.measurements).filter((x) => x.kind === 'latency')) out.push(h('li', {}, m.role === 'confirm' ? 'Confirm replay' : m.role === 'baseline' ? 'Baseline replay' : 'Replay', ' (', link('measurement', m.run_id, measurementName(m.run_id)), `): ${latencyWords(m) ?? 'no time recorded'}${m.failed ? `, ${m.failed} of ${m.queries} failed` : ''}. ${bytesSentence(m)}`))
  if (arr(w.kinds).some((k) => k.kind === 'improve_latency')) {
    out.push(h('li', {}, LATENCY_GOAL))
    if (w.options_scored) out.push(h('li', {}, `It scored ${plural(w.options_scored, 'option')}: ${w.options_faster} predicted to make at least one query faster${w.options_over_budget ? `, ${w.options_over_budget} over the build budget` : ''}. `, link('latency', null, 'The Latency page'), ' lists each with its build time and why it was chosen or not.'))
  }
  const cands = arr(w.candidates).filter((c) => c.candidate_id)
  for (const c of cands) {
    const why = candidateWhy(c, candidateStory(c.candidate_id, story))
    out.push(h('li', {}, link('candidate', c.candidate_id, c.title), ': ', why || [status(c.status, candidateStatus(c)), '.'], effectWithTokens(c) ? ` ${c.kind === 'latency' ? 'Predicted or measured, before and with it' : 'Questions right before and with it'}: ${effectWithTokens(c)}.` : '', c.pr_url ? [' ', prLink(c), '.'] : ''))
  }
  const improved = arr(w.kinds).some((k) => String(k.kind).startsWith('improve_'))
  if (improved && !cands.length) out.push(h('li', {}, 'It was an improve run, and it ', b2('tried no candidate'), '. The timeline below shows how far it got.'))
  for (const k of arr(w.kinds).filter((x) => x.status === 'stopped' || x.status === 'lost' || (x.status === 'skipped' && x.reason_label))) {
    out.push(h('li', {}, `${k.kind_label}: `, status(k.status, stopWords(k)), '.', k.status === 'lost' ? ' The run never said this workflow ended: its computer was lost or the run was cut off.' : k.reason_label ? '' : ' The run recorded no reason; its reply or pull request may say.'))
  }
  if (!out.length) out.push(h('li', { text: 'It recorded no measurement, no check and no candidate.' }))
  return out
}
const b2 = (text) => h('strong', { text })

// ---- Candidates ----
// A candidate's story from the keep rule's evidence: its targets' failures out of tries on the base and with it
// (pooled), and each question that regressed.
function candidateStory(id, evidence) {
  const mine = arr(evidence).filter((e) => !e.candidate_id || e.candidate_id === id)
  const t = mine.filter((e) => e.is_target)
  const sum = (k) => t.reduce((n, e) => n + (e[k] || 0), 0)
  const targets = t.length ? { n: t.length, bf: sum('base_failed'), ba: sum('base_attempts'), cf: sum('candidate_failed'), ca: sum('candidate_attempts') } : null
  const d = mine[0]
  const score = d && d.decision_net != null ? { gained: d.decision_gained, lost: d.decision_lost, net: d.decision_net, triggers: d.decision_triggers, explanation: d.decision_explanation } : null
  return { targets, regressions: mine.filter((e) => e.regression), lost: mine.filter((e) => isTrue(e.lost)), score }
}
const targetsLine = (t) => (t && t.ca ? `its ${plural(t.n, 'target')} failed ${t.bf} of ${t.ba} tries before and ${t.cf} of ${t.ca} with it` : '')
// "Helped: +5 and +5 of 80": how many more questions each try got right over the whole set.
function helped(c) {
  const ds = [[c.base_a, c.cand_a], [c.base_b, c.cand_b]].filter(([x, y]) => x != null && y != null).map(([x, y]) => y - x)
  if (!ds.length) return null
  const word = ds.every((d) => d > 0) ? 'Helped' : ds.every((d) => d < 0) ? 'Hurt' : ds.every((d) => d === 0) ? 'No change' : 'Mixed'
  const on = isTrue(c.screened_on_focus) ? ' focus questions' : ''
  return ds.every((d) => d === 0) ? `No change ${on ? 'on its focus questions' : 'over the whole set'}${c.out_of == null ? '' : ` of ${c.out_of}`}` : `${word}: ${ds.map(delta).join(' and ')}${c.out_of == null ? '' : ` of ${c.out_of}${on}`} on its two tries`
}
// The part a question played in the keep rule (record.DECISION_ROLES), and what a round decided (DECISION_RESULTS).
const ROLE_WORDS = { target: 'Target', unstable: 'Unstable target (an earlier keep rule)', regression: 'Regression', held: 'Held for repair', set_aside: 'Set aside: its question or key changed', other: 'Failed with the candidate' }
const MOVED_WORDS = { gained: 'Gained', lost: 'Lost', same: 'Same' }
const RESULT_WORDS = { kept: 'Kept', rejected: 'Rejected', more_runs: 'More runs needed', inconclusive: 'Inconclusive' }
const regressed = (r) => `“${r.question || r.qid}” (passed ${r.base_attempts - r.base_failed} of ${r.base_attempts} before, failed ${r.candidate_failed} of ${r.candidate_attempts} with it)`
// Why a candidate ended as it did, in one sentence.
function candidateWhy(c, st) {
  if (c.undecided) return `Its run stopped before the keep rule decided it${c.stop_reason_label ? `: ${c.stop_reason_label}` : '; the run recorded no reason'}.`
  // Rejected: said from the stored reason codes and the evidence behind each (words.js, rejectedWhy).
  if (c.status === 'rejected') return rejectedWhy(c, st, regressed)
  if (c.status === 'inconclusive') return 'Inconclusive: its targets passed more often with it, but had fewer tries than the keep rule needs.'
  if (c.status === 'open') return 'Its run is still measuring it.'
  if (c.status === 'predicted') return 'Proposed, with the simulator’s prediction. Its annotations are in the package’s draft (or its pull request) for a person to publish; a replay measures it once it is published.'
  if (c.status === 'answers_changed') return 'Refused: the replay of the published version returned different rows for a query, on the same data. A faster wrong answer is never kept.'
  if (c.status === 'undecided') return `${cap(c.status_label)}. Its latest confirm replay settled nothing, so it is neither confirmed nor refused until a replay that a stored table answers.`
  if (c.kind === 'quality') return keptWhy(st)
  return ''
}
const candidateRow = (c, evidence) => ({ ...c, state: candidateStatus(c), why: candidateWhy(c, candidateStory(c.candidate_id, evidence)), effect: effectWithTokens(c) || '', pr: c.pr_number ? `Pull request ${c.pr_number}` : '', run: runName(c.workflow_run_id) })
const CANDIDATE_COLUMNS = [{ key: 'candidate_id', label: 'Candidate', format: candidateName }, { key: 'state', label: 'Status' }, { key: 'effect', label: 'Effect (quality: right before → with it, try 1 and try 2, on the questions its tries answered)' }, { key: 'why', label: 'Why' }, { key: 'pr', label: 'Pull request' }]
function candidatesPage() {
  const is = (...ss) => (c) => ss.includes(c.status)
  return [pageHead('Candidates', 'Every attempt to improve this package, each listed once. A quality candidate is kept only by the keep rule. A latency candidate is proposed with its prediction, then confirmed by a replay once a person publishes it, refused if that replay changed an answer, or left undecided if the replay settled nothing (the latest replay decides). Open one for what it changed and the evidence.'),
    blocks(tableBlock({
      kicker: CANDIDATES, queries: () => [Q.candidates, Q.story, Q.candidateCounts], open: { entity: 'candidate', key: 'candidate_id' },
      cut: ([rows, , counts]) => listedOf(rows.length, arr(counts)[0]?.candidate_total, 'candidate'),
      what: 'One row for each candidate, newest first: what it is, where it got to, its effect, why it ended that way, and its pull request. A quality candidate’s effect is how many questions it got right over the whole set, before → with it, for each of its two tries. Why is written from the keep rule’s evidence.',
      rows: ([rows, story]) => rows.map((c) => candidateRow(c, story)), empty: 'No edit to the package has been tried yet. An improve-quality or improve-latency run records each candidate it tries here.',
      filter: { label: 'Show', initial: 'all', none: (o) => `No candidate is ${o.label.toLowerCase()}.`, options: [{ key: 'all', label: 'All', test: () => true }, { key: 'kept', label: 'Kept or further', test: isKept }, { key: 'proposed', label: 'Proposed', test: is('predicted') }, { key: 'rejected', label: 'Rejected', test: is('rejected') },
        { key: 'inconclusive', label: 'Inconclusive', test: is('inconclusive') }, { key: 'undecided', label: 'Left undecided', test: (c) => c.undecided || c.status === 'undecided' }] },
      columns: [...CANDIDATE_COLUMNS, { key: 'run', label: 'Run' }],
    }))]
}
function candidatePage(s) {
  const id = s.id
  const row = (rs) => rs[0][0]
  return [
    head({ crumbs: () => { const wf = names.candidate.get(id)?.workflow_run_id; return [['candidates', null, 'Candidates'], ...(wf ? [['run', wf, runName(wf)]] : [])] }, title: () => candidateName(id) }),
    blocks(
      block({
        kicker: 'What happened', period: false, allowEmpty: true, reserve: 260, queries: () => [Q.candidate(id), Q.life(id), Q.options, Q.evidence(id)],
        what: 'The candidate’s story in one line, then the detail. Helped or hurt is how many more questions each of its two tries got right over the whole set than the same try on the model it started from. The targets line pools every try: how often its target questions failed before and with it, with 3 tries a side (5 for a single target). The keep rule decides on every dev question: a question is gained when it passes more of its tries with the candidate, lost when fewer, and net is gained minus lost. A candidate is kept when net is above 0 and no holdout question that always passed fails with it. Every lost question is listed. A lot of movement (lost at least as many as net), a lost question that passed every try before, a lost question tagged critical, or undoing an earlier kept edit asks the conductor to explain the trade, and that explanation is shown here. Why it ended as it did is written from that evidence, not from the name of the rule.',
        headline: (rs) => {
          const c = row(rs)
          if (!c) return 'This candidate is not in the history.'
          const st = candidateStory(id, rs[3])
          // A rejection's reason already carries the targets' numbers: they are said once.
          return [helped(c) ? [b(helped(c)), c.status !== 'rejected' && targetsLine(st.targets) ? `; ${targetsLine(st.targets)}` : '', '. '] : effectText(c) ? [b(cap(effectText(c))), '. '] : '', candidateWhy(c, st)].flat()
        },
        draw: (rs, body) => {
          const c = row(rs)
          if (!c) return put(body, state('This candidate is not in the history this version of the app reads. It may have been recorded after this version was built.'))
          const targets = String(c.target_qids || '').split(',').filter(Boolean)
          const opt = rs[2].find((o) => o.candidate_id === id)
          const st = candidateStory(id, rs[3])
          put(body,
            st.score && st.score.explanation ? part('The conductor’s explanation of the trade', h('p', { class: 'text text--prose', text: st.score.explanation })) : null,
            st.lost.length ? part(st.lost.length === 1 ? 'The question it lost' : `The ${st.lost.length} questions it lost`, h('ul', { class: 'story' }, st.lost.map((r) => h('li', {}, link('question', r.qid, r.question || r.qid), `: failed ${r.base_failed} of ${r.base_attempts} tries before, ${r.candidate_failed} of ${r.candidate_attempts} with this candidate.`, r.flip ? [' It undoes ', link('candidate', r.flip, candidateName(r.flip)), '.'] : '')))) : null,
            st.regressions.length ? part(st.regressions.length === 1 ? 'The question that regressed' : `The ${st.regressions.length} questions that regressed`, h('ul', { class: 'story' }, st.regressions.map((r) => h('li', {}, link('question', r.qid, r.question || r.qid), `: passed ${r.base_attempts - r.base_failed} of ${r.base_attempts} tries before, failed ${r.candidate_failed} of ${r.candidate_attempts} with this candidate. `,
              r.failed_answer_key ? link('answer', r.failed_answer_key, 'Open a failing answer') : null, r.failed_judge_reason ? [' The judge said: “', r.failed_judge_reason, '”', wasCut(r.failed_judge_reason) ? ` ${CUT_NOTE}` : ''] : '')))) : null,
            c.why ? part('Why it went past a gate', h('p', { class: 'text text--prose', text: `${gateWords(c.gates)}. The conductor’s reason: “${c.why}”` })) : null,
            part('What it changed, and why', c.summary ? h('p', { class: 'text text--prose', text: c.summary }) : missing(c.titled ? 'No summary was recorded with it. Its pull request describes the edit.' : 'Its title and summary were not stored: it was recorded before optimize-agents 0.0.32. The run’s reply or pull request describes the edit.')),
            facts([['Kind', c.kind_label], ['Status', status(c.status, candidateStatus(c))], ['Run', link('run', c.workflow_run_id, runName(c.workflow_run_id))],
              ['Built on', c.base_candidate_id ? link('candidate', c.base_candidate_id, `Kept candidate: ${candidateName(c.base_candidate_id)}`) : `The published model${c.base_version ? `, version ${c.base_version}` : ''}`],
              [isTrue(c.screened_on_focus) ? 'Right on its focus questions, try 1 and try 2' : 'Right over the whole set, try 1 and try 2', c.kind === 'quality' ? effectText(c) : null], ['Tokens per answer, before and with it', tokenChangeText(c)], ['Pull request', c.pr_url || c.pr_number ? h('span', {}, prLink(c)) : null], ['Published as', c.version]]),
            targets.length ? part(targets.length === 1 ? 'The question it aimed to fix' : `The ${targets.length} questions it aimed to fix`, h('ul', { class: 'rows' }, targets.map((q) => h('li', {}, link('question', q, questionText(q)))))) : null,
            opt ? part('The option it wrote', h('p', { text: LATENCY_GOAL }), optionFacts(opt), h('p', { class: 'lead2__say' }, link('option', opt.key, 'Open the option'), ' for each query’s predicted time with it.')) : null,
            part('Its life', h('ol', { class: 'timeline timeline--dated' }, rs[1].map((e) => h('li', {}, h('span', { class: 'timeline__at', text: when(e.at) }),
              h('span', { class: 'timeline__label' }, EVENT_WORDS[e.event] || e.event, e.event === 'predicted' && METRIC_WORDS[e.metric] && secsChange(e.before, e.after) ? h('span', { class: 'timeline__detail', text: ` · ${METRIC_WORDS[e.metric] || ''}${secsChange(e.before, e.after)} (${BASIS_WORDS[e.basis] || e.basis})` }) : null,
                e.event === 'undecided' && e.undecided_words ? h('span', { class: 'timeline__detail', text: `: ${e.undecided_words}` }) : null,
                e.event === 'rejected' ? h('span', { class: 'timeline__detail', text: ` · ${rejectedWhy(c, st, regressed).replace(/^Rejected[:;] /, '').replace(/\.$/, '')}` }) : null, e.pr_url ? [' · ', ext(e.pr_url, e.pr_url)] : null, e.version ? ` · version ${e.version}` : ''),
              h('span', { class: 'timeline__status' }))), c.undecided ? h('li', {}, h('span', { class: 'timeline__at' }), h('span', { class: 'timeline__label', text: cap(candidateStatus(c)) }), h('span', { class: 'timeline__status' })) : null)))
        },
      }),
      tableBlock({
        kicker: 'The keep rule’s evidence', queries: () => [Q.evidence(id)], hideEmpty: true, open: { entity: 'question', key: 'qid' },
        what: 'For each target, each regression and each question that failed with the candidate: failures out of tries on the model it started from and with the candidate, pooled over every measurement of each, reruns included. A failure is an answer with a verdict that did not pass. Gained or lost is what the question did in the score: passed more, or fewer, of its tries with the candidate.',
        rows: ([rows]) => rows.map((e) => ({ ...e, part: ROLE_WORDS[e.role] || 'Failed with the candidate', base: `${e.base_failed} of ${e.base_attempts} failed`, cand: `${e.candidate_failed} of ${e.candidate_attempts} failed`, score: MOVED_WORDS[e.moved] || '' })),
        columns: [{ key: 'qid', label: 'Question', format: questionText }, { key: 'part', label: 'It is a' }, { key: 'split', label: 'Split' }, { key: 'score', label: 'In the score' }, { key: 'base', label: 'Before' }, { key: 'cand', label: 'With the candidate' }],
      }),
      tableBlock({
        kicker: 'Each query, before and with it', queries: () => [Q.candidatePairs(id), Q.names], hideEmpty: true, open: { entity: 'query', key: 'query_id' },
        what: 'A latency candidate, query by query: each confirm replay against the base replayed beside it on the same host (else the candidate’s own baseline). The time is the typical (median) of the timed repeats, and its noise band runs from the fastest to the slowest. A change whose two bands overlap is within the noise. Rows changed means the two sides returned different rows: the data moved between them, or the edit changed an answer. What answered it is the tier of the table that answered the candidate’s last timed call; none means the warehouse, live. Most time lost first, counted as often as the workload runs each query.',
        rows: ([rows]) => rows.map((p) => ({ ...p, replay: measurementName(p.candidate_run_id), moved: pairWords(p) ?? (p.candidate_error ? `Failed: ${errorText(p.candidate_error)}` : p.base_error ? `The base failed: ${errorText(p.base_error)}` : ''),
          bands: [secsRange(p.base_min_ms, p.base_max_ms), secsRange(p.candidate_min_ms, p.candidate_max_ms)].map((x) => x ?? '–').join(' → '), rowsSame: p.base_ms == null || p.candidate_ms == null ? '' : isTrue(p.same_rows) ? 'Same' : 'Changed',
          answered: p.candidate_tier ? `${p.candidate_tier}${p.candidate_measured_on === 'live' ? ', timed live' : ''}` : 'Warehouse (live)', passedOver: passedOver(p.candidate_skipped) })),
        columns: [{ key: 'query_id', label: 'Query' }, { key: 'replay', label: 'Confirm replay' }, { key: 'moved', label: 'Before → with it' }, { key: 'bands', label: 'Noise bands' }, { key: 'times_run', label: 'Runs in the workload', align: 'right' },
          { key: 'rowsSame', label: 'Rows' }, { key: 'answered', label: 'What answered it' }, { key: 'passedOver', label: 'Tables passed over, and why' }],
      }),
      tableBlock({
        kicker: 'The forecast against what was measured', queries: () => [Q.forecastMeasured(id)], hideEmpty: true, open: { entity: 'query', key: 'query_id' },
        what: 'For the option this candidate wrote: the simulator’s forecast for each query beside what its confirm replay measured. Missed by is the measured time less the forecast; a large miss on a query a table answered means the forecast’s price of reading that table is wrong for this host. Covered is the forecast’s word that a stored table answers it; answered is whether one did. Largest miss first.',
        rows: ([rows]) => rows.map((f) => ({ ...f, replay: measurementName(f.candidate_run_id), forecast: secsChange(f.forecast_before_ms, f.forecast_ms) ?? '', measured: secsChange(f.base_ms, f.candidate_ms) ?? '',
          missed: f.miss_ms == null ? '' : `${Number(f.miss_ms) >= 0 ? '+' : '−'}${secs(Math.abs(f.miss_ms))}`, coverage: `${isTrue(f.forecast_covered) ? 'Covered' : 'Not covered'} · ${isTrue(f.answered_by_table) ? 'a table answered' : 'the warehouse answered'}` })),
        columns: [{ key: 'query_id', label: 'Query' }, { key: 'option', label: 'Option' }, { key: 'replay', label: 'Confirm replay' }, { key: 'forecast', label: 'Forecast, before → with it' }, { key: 'measured', label: 'Measured, before → with it' },
          { key: 'missed', label: 'Missed by' }, { key: 'coverage', label: 'Forecast · what happened' }],
      }),
      block({
        kicker: 'Question by question', period: false, allowEmpty: true, reserve: 80, queries: () => [Q.changes(id)],
        what: 'Every question the keep rule read, on the model it started from and with the candidate, pooled over every try: fixed (failed every try before, passed every try with it), unchanged, unstable (passed some tries and failed others, on either side) or regressed. Counted by question, not by answer, because both sides answered the same questions.',
        headline: ([rows]) => changeLine(rows, questionText) || null,
        draw: ([rows], body) => (arr(rows).length ? put(body) : hide(body)),
      }),
      tableBlock({
        kicker: 'Each time the keep rule read it', queries: () => [Q.decisions(id)], hideEmpty: true,
        what: 'Each round, as the keep rule stored it. A round that asked for more runs named questions to rerun; the last round is the decision. The targets line pools every try of every target. Gained, lost and net count dev questions; the keep rule needs net above 0. Judgement names what asked the conductor to explain the trade.',
        rows: ([rows]) => rows.map((d) => ({ ...d, outcome: RESULT_WORDS[d.result] || d.result, targets: `${d.base_failed} of ${d.base_attempts} failed before, ${d.candidate_failed} of ${d.candidate_attempts} with it`,
          churn: d.net == null ? '' : `+${d.gained} / −${d.lost}, net ${d.net > 0 ? '+' : ''}${d.net}`, judged: String(d.explain_triggers || '').split(',').filter(Boolean).map((k) => TRIGGER_WORDS[k] || k).join('; ') })),
        columns: [{ key: 'round', label: 'Round' }, { key: 'at', label: 'When', format: when }, { key: 'outcome', label: 'Result' }, { key: 'churn', label: 'Gained / lost, net' }, { key: 'targets', label: 'Its targets' }, { key: 'regressions', label: 'Regressions' }, { key: 'judged', label: 'Judgement asked for' }, { key: 'explanation', label: 'Explanation' }],
      }),
      block({
        kicker: 'Its measurements', period: false, allowEmpty: true, reserve: 160, headline: null, queries: () => [Q.candidateRuns(id)],
        what: 'Every measurement the keep rule read for this candidate: the tries on the model it started from, its own tries, its reruns of chosen questions, a confirm check of every kept edit on every question, each confirm replay of it once published, and the baseline replayed beside each confirm on the same host, which that confirm is compared with.',
        draw: (rs, body) => {
          const runs = arr(rs[0]).filter((r) => r.run_id)
          if (!runs.length) return hide(body)
          const at = new Map(runs.map((r) => [r.run_id, r.started_at]))
          const what = (r) => (r.role === 'beside_confirm' ? `The baseline replayed beside the confirm of ${clock(at.get(r.paired_with)) || r.paired_with}` : r.role === 'confirm' ? 'A confirm replay' : r.role === 'baseline' ? 'The baseline it opened with' : r.role === 'candidate' ? 'Its own try' : '')
          put(body, plainTable(runs, [{ label: 'Measurement', cell: (r) => stamp(r.started_at, r.label) }, { label: 'What it is', cell: what }, { label: 'Result', cell: (r) => (r.kind === 'latency' ? (usable(r) ? latencyWords(r) : notMeasured(r)) : `${of(r.passed, r.questions) ?? 'Not scored'}${r.passed == null ? '' : ' right'}`) }], { open: (r) => ['measurement', r.run_id] }))
        },
      }),
    ),
  ]
}
// Where a run ran: each place its measurements say they ran (this machine, a host), else where the run says it ran.
const isLocalHost = (host) => /^(localhost|127\.0\.0\.1|\[::1\])(:|$)/.test(host)
function runPlaces(w) {
  const hosts = String(w?.measured_hosts || '').split('|').filter(Boolean)
  if (!hosts.length) return w?.origin === 'hosted' ? 'Hosted' : 'Local'
  const named = [...new Set(hosts.map((x) => (isLocalHost(x) ? 'This machine' : x)))]
  return named.length > 1 ? `${named.slice(0, -1).join(', ')} and ${named.at(-1)}` : named[0]
}
// Where a replay ran: this machine, or a host and its environment. A replay recorded before the host was says so.
const hostWords = (t) => (!t.measured_host ? 'Not recorded' : isLocalHost(t.measured_host) ? `This machine${t.measured_environment ? ` (${t.measured_environment})` : ''}`
  : `${t.measured_host}${t.measured_environment ? `, ${t.measured_environment}` : ''}`)
const spaced = (list) => String(list || '').split(',').filter(Boolean).join(', ')
const EVENT_WORDS = { open: 'Opened', kept: 'Kept by the keep rule', rejected: 'Rejected', inconclusive: 'Inconclusive: its targets never failed, but the tries allowed could not show a fix', predicted: 'Proposed, with its prediction',
  pr_opened: 'Pull request opened', merged: 'Merged', published: 'Published', confirmed: 'Confirmed by a replay of the published version', answers_changed: 'Refused: the replay of the published version changed an answer',
  undecided: 'Undecided by a replay of the published version' }
const BASIS_WORDS = { exact: 'measured', predicted: 'the simulator’s prediction', not_knowable: 'not knowable before it is built' }
// A judge's reason an older run stored only the start of.
const CUT_NOTE = '(Only the first 300 characters were stored: this ran before optimize-agents 0.0.37, which stores the whole reason.)'

// ---- One measurement ----
function measurementPage(s) {
  const id = s.id
  return [
    head({ crumbs: () => { const wf = names.measurement.get(id)?.workflow_run_id; return [['runs', null, 'Runs'], ...(wf ? [['run', wf, runName(wf)]] : [])] }, title: () => measurementName(id) }),
    blocks(
      block({
        kicker: 'What was measured, and how', period: false, allowEmpty: true, reserve: 200, queries: () => [Q.measurement(id), Q.splits(id), Q.answers(id)],
        what: `One eval run or one replay: the model it ran on, the answerer and judge, the turn limit, and what it took in time, turns and tokens. For an eval run, the pass rate on each split. For a replay, the typical query and the slowest 5%, each query counted as often as the workload runs it, and the bytes the warehouse read. ${RANGE_NOTE}`,
        headline: ([[m], sp, ans]) => {
          if (!m) return 'This measurement is not in the history.'
          // A replay where most queries failed timed the few that ran: no number (history_model.py USABLE_REPLAY).
          if (m.kind === 'latency' && !usable(m)) return [b(notMeasured(m)), '. Its times, if any, are of the few queries that ran, so no run takes its number. The errors below say why.']
          if (m.kind === 'latency') return m.p50_ms == null ? 'This replay recorded no query time.' : [b(`Typical query ${secs(m.p50_ms)}`), `; the slowest 5% take ${secs(m.p95_ms)} or more. ${plural(m.queries ?? 0, 'query', 'queries')}${m.failed ? `, ${m.failed} failed` : ''}.`]
          const all = sp.find((x) => x.split === 'all')
          const found = measurementSearch(ans)
          return [b(`${of(m.passed, m.questions) ?? 'None'} right`), all?.low != null ? ` (${range(all.low, all.high)})` : '', m.not_scored ? `; ${m.not_scored} with no verdict` : '', '.', found ? ` ${found}` : '']
        },
        draw: ([[m], sp], body) => {
          if (!m) return put(body, state('This measurement is not in the history this version of the app reads. It may have been recorded after this version was built.'))
          put(body, facts([['Kind', m.kind === 'latency' ? 'Replay (latency)' : m.rerun != null ? `Rerun of chosen questions, round ${m.rerun}` : 'Eval run (quality)'],
            ['Model', m.draft ? `An editable copy of ${m.base_version || 'the published model'}, with the candidate’s edits` : m.test_package_words ? cap(m.test_package_words)
              : m.published != null && !isTrue(m.published) ? `Local ${m.base_version || 'model'}, not published` : m.base_version ? `${m.published == null ? 'Version' : 'Published version'} ${m.base_version}` : 'The published model'], ['Candidate', m.candidate_id ? link('candidate', m.candidate_id, candidateName(m.candidate_id)) : null],
            ['Which try', m.side ? `${cap(TRY[m.side] || m.side)} of the two on this model` : null], ['Questions it answered', m.kind === 'quality' ? selectionText(m) : null],
            ['Part of the set', m.parts > 1 ? `Part ${m.part} of ${m.parts}: this try measured the set in ${m.parts} parts, ${of(m.try_passed, m.try_questions) ?? 'not scored'}${m.try_passed == null ? '' : ' right'} over the whole try` : null],
            ['Started (UTC)', when(m.started_at)], ['Took', dur(m.seconds)], ['Answerer turns', m.kind === 'quality' ? m.turns_total : null], ['Answerer tokens', m.kind === 'quality' && m.answerer_model != null ? tokenWords(m.input_tokens, m.output_tokens) ?? NO_TOKENS : null],
            ['Answerer', m.answerer_model], ['Judge', m.judge_model], ['Turn limit', m.max_turns], ['Retrieval', m.retrieval_mode], ['Ended as', m.status],
            ['In storage', [m.check_n != null ? `check ${m.check_n}, run ${m.side}` : null, m.slice ? `slice ${m.slice}` : null, m.role ? `role ${m.role}` : null].filter(Boolean).join('; ') || null]]))
          if (m.kind === 'quality' && m.answerer_model == null) put(body, missing('The answerer, judge, turn limit and time were not stored: this was recorded before optimize-agents 0.0.32.'))
          if (m.kind === 'latency' && usable(m)) put(body, part('Query times', facts([['Typical query', secs(m.p50_ms)], ['Slowest 5% take', `${secs(m.p95_ms)} or more`], ['Under 1 second', pct(m.share_instant ?? 0)], ['Over 5 seconds', pct(m.share_slow ?? 0)], ['Failed', m.failed ? `${m.failed} of ${m.queries}` : 'None']])),
            part('What it cost the warehouse', replayBytes(m)))
          if (sp.length) put(body, part('Pass rate by split', h('div', { class: 'rates' }, sp.map((x) => rate(SPLIT_NAME[x.split] || x.split, x))),
            h('p', { class: 'missing', text: 'Dev questions are read, keys included, to choose an edit. Holdout questions are scored and their keys never read. Test questions are never used to decide: theirs is the honest number.' })))
        },
      }),
      tableBlock({
        kicker: ANSWERS, queries: () => [Q.answers(id)], hideEmpty: true, open: { entity: 'answer', key: 'key' },
        what: 'Each question answered once in this measurement, with the judge’s verdict, whether search found everything its key names, how long the answerer took, its turns, and the tokens it read (cache included; empty for a run before optimize-agents 0.0.37, which did not store them). Flipped means the other try on the same model got a different verdict. Open a row for the answer itself and the key it was scored against.',
        rows: ([rows]) => rows.map((a) => ({ ...a, tokens: a.input_tokens, result: a.no_golden ? '– Not scored: no usable key' : outcomeText(a.outcome), flip: a.flip_cause ? `Flipped: ${a.flip_cause_label || 'not classified'}` : '', search: searchShort(a) })),
        filter: { label: 'Show', initial: 'all', none: (o) => `No answer in this measurement is ${o.label.toLowerCase()}.`, options: [{ key: 'all', label: 'All', test: () => true }, { key: 'wrong', label: 'Wrong', test: (a) => a.outcome === 'wrong' },
          { key: 'found_wrong', label: 'Wrong, search found everything', test: (a) => a.retrieval_group === 'found_wrong' }, { key: 'missed_wrong', label: 'Wrong, search missed something', test: (a) => a.retrieval_group === 'missed_wrong' },
          { key: 'missed', label: 'Search missed something', test: (a) => String(a.retrieval_group).startsWith('missed') }, { key: 'missed_right', label: 'Right, search missed something', test: (a) => a.retrieval_group === 'missed_right' }, { key: 'none', label: 'No verdict', test: (a) => a.outcome === 'no verdict' },
          { key: 'near', label: 'Near match', test: (a) => a.outcome === 'near match' }, { key: 'flipped', label: 'Flipped', test: (a) => Boolean(a.flip_cause) }, { key: 'right', label: 'Right', test: (a) => a.outcome === 'right' }] },
        columns: [{ key: 'key', label: 'Question', format: answerName }, { key: 'split', label: 'Split' }, { key: 'result', label: 'Verdict' }, { key: 'search', label: 'Search' }, { key: 'flip', label: 'Flip' },
          { key: 'seconds', label: 'Took', format: (v) => dur(v) ?? '', align: 'right' }, { key: 'turns', label: 'Turns', format: (v) => v ?? '', align: 'right' }, { key: 'tokens', label: 'Tokens read', format: (v) => count(v) ?? '', align: 'right' }],
      }),
      queryTimes(id, { hideEmpty: true }),
      tableBlock({
        kicker: 'Builds on the host', queries: () => [Q.hostBuilds(id), Q.hostBuildUnits(id)], hideEmpty: true,
        what: 'The builds the hosted package ran: its stored tables and its value indexes, newest first. A build that ran while this replay did may have slowed it. Counts are what each build made, kept from earlier, or could not make; what it could not make, and why, is listed under it. Empty counts mean the host listed the build without its plan.',
        headline: ([bs]) => { const n = bs.filter((x) => isTrue(x.overlaps_replay)).length; return n ? `${plural(n, 'build')} ran while this replay did.` : null },
        rows: ([bs, us]) => bs.map((x) => {
          const not = us.filter((u) => u.build_id === x.build_id && Number(u.settled) === 1)
          const n = (v) => (v == null ? '–' : v)
          return { ...x, during: isTrue(x.overlaps_replay) ? 'Yes' : x.overlaps_replay == null ? '' : 'No',
            took: x.build_ms != null ? dur(x.build_ms / 1000) : x.ended_at ? '' : 'Still running when listed',
            tables: `${n(x.sources_built)} built, ${n(x.sources_reused)} kept, ${n(x.sources_failed)} failed, ${n(x.sources_refused)} refused`,
            indexes: `${n(x.indexes_built)} built, ${n(x.indexes_reused)} kept, ${n(x.indexes_failed)} failed, ${n(x.indexes_skipped)} skipped`,
            notMade: not.map((u) => `${u.unit_kind === 'index' ? 'Index' : 'Table'} ${u.name}: ${u.outcome}${u.reason ? ` (${u.reason})` : ''}`).join('; ') || (x.error ? errorText(x.error) : '') }
        }),
        columns: [{ key: 'build_number', label: 'Build', align: 'right' }, { key: 'status', label: 'Status' }, { key: 'version', label: 'Started by version' },
          { key: 'started_at', label: 'Started', format: when }, { key: 'took', label: 'Took' }, { key: 'during', label: 'During this replay' },
          { key: 'tables', label: 'Tables' }, { key: 'indexes', label: 'Indexes' }, { key: 'notMade', label: 'Not made, and why' }],
      }),
      tableBlock({
        kicker: 'Diagnosed issues', queries: () => [Q.issues(id)], hideEmpty: true, open: { entity: 'question', key: 'qid' },
        what: 'What the diagnosis of this measurement’s failures found: each issue, the kind of gap, who owns the fix, and the questions it explains. The diagnosis prose is not stored; the run’s pull request or reply carries it.',
        rows: ([rows]) => rows,
        columns: [{ key: 'qid', label: 'Question', format: questionText }, { key: 'issue_id', label: 'Issue' }, { key: 'code', label: 'Kind of gap' }, { key: 'owner', label: 'Who fixes it' }, { key: 'component', label: 'Where' }],
      }),
    ),
  ]
}

// How many of the entities an answer's key names search found: "2 of 3 entities found".
const searchShort = (a) => (a.retrieval_group === 'not_checkable' ? 'Not checkable' : a.retrieval_group === 'not_scored' || !a.retrieval_group ? ''
  : entitiesFound(a.entities_found, a.entities_needed) ?? (a.retrieval_group.startsWith('found') ? 'Found everything' : 'Missed something'))
// The search line of one measurement, pooled over its checked answers: "search found 84% of the entities the
// answers needed (210 of 250)". Null when no answer was checked.
function measurementSearch(rows) {
  const checked = arr(rows).filter((a) => SEARCH_GROUPS.some((g) => g.key === a.retrieval_group) && a.entities_needed)
  const needed = checked.reduce((t, a) => t + Number(a.entities_needed), 0)
  const found = checked.reduce((t, a) => t + Number(a.entities_found || 0), 0)
  return needed ? `Search found ${pct(found / needed)} of the entities the answers needed (${found} of ${needed}).` : null
}

// ---- A key, shown to the person ----
const show = (v) => (v === null || v === undefined ? '(empty)' : typeof v === 'object' ? JSON.stringify(v) : String(v))
// A key's value or a derivation's rows: one row as label and value pairs, several as a table, anything else as text.
function valueView(value) {
  if (value === null || value === undefined) return missing('No value is stored.')
  const isRow = (r) => r && typeof r === 'object' && !Array.isArray(r)
  if (Array.isArray(value) && value.length && value.every(isRow)) {
    if (value.length === 1) return facts(Object.entries(value[0]).map(([k, v]) => [k, show(v)]))
    return plainTable(value, Object.keys(value[0]).map((k) => ({ label: k, cell: (r) => show(r[k]), num: value.every((r) => typeof r[k] === 'number') })), { limit: 20 })
  }
  if (Array.isArray(value) && !value.length) return missing('No rows.')
  if (isRow(value)) return facts(Object.entries(value).map(([k, v]) => [k, show(v)]))
  return h('pre', { class: 'text', text: typeof value === 'string' ? value : JSON.stringify(value, null, 2) })
}
const KEY_STATUS_WORDS = { verified: 'verified', needs_review: 'needs review', provisional: 'provisional: nobody has checked it' }
/** One revision of a key: its value (or the refusal that is right), its rubric, and both derivations. */
function keyView(r) {
  const g = parse(r.golden_json) || {}
  const rec = parse(r.record_json) || {}
  const refusal = ['unanswerable', 'refusal'].includes(r.kind)
  const rest = Object.fromEntries(Object.entries(g).filter(([k]) => !['verification', 'verifiedBy', 'evidence', 'rubric'].includes(k)))
  const derivation = (title, text, rows, how) => h('div', {}, h('h4', { text: title }), how ? h('p', { class: 'missing', text: how }) : null, text ? h('pre', { class: 'text', text }) : missing('No query is stored.'),
    rows === undefined ? null : [h('p', { class: 'missing', text: 'It returned:' }), valueView(rows)])
  const showRows = r.agree !== true
  return h('div', { class: 'key' },
    h('p', { class: 'lead2__say' }, b2(`Revision ${r.revision}`), ` · ${r.kind || 'no kind'} · stored as ${KEY_STATUS_WORDS[r.status] || r.status || 'no status'}`, r.derived_at ? ` · derived ${day(r.derived_at)}` : '', r.data_as_of && r.data_as_of !== r.derived_at ? ` · true of the data as of ${day(r.data_as_of)}` : '',
      r.review_decision ? ` · a person ${r.review_decision}ed it${r.reviewer ? ` (${r.reviewer})` : ''}${r.reviewed_at ? ` on ${day(r.reviewed_at)}` : ''}` : ''),
    refusal ? part('The right answer', h('p', { class: 'text text--prose', text: 'To say that the data cannot answer this question, and why. An answer that gives a number is wrong.' })) : part('The right answer', valueView(parse(r.value_json))),
    g.rubric ? part('What the judge is told counts as right', h('p', { class: 'text text--prose', text: String(g.rubric) })) : null,
    arr(g.evidence).length ? part('Why the data cannot answer it', h('ul', { class: 'story' }, arr(g.evidence).map((e) => h('li', {}, h('pre', { class: 'text', text: String(e.query || '') }), h('p', { class: 'missing', text: `It returned: ${e.result ?? ''}` }))))) : null,
    r.canonical_query || r.verify_query ? part(r.agree === true ? 'How it was derived: two queries that returned the same rows' : r.agree === false ? 'How it was derived: two queries that disagreed' : 'How it was derived',
      r.agreement_note ? h('p', { class: 'missing', text: `The comparison says: ${r.agreement_note}.` }) : null,
      h('div', { class: 'pair' }, derivation('Canonical query', r.canonical_query, showRows ? rec.truthRows ?? null : undefined, g.verification?.primaryAxis), derivation('Verify query', r.verify_query, showRows ? rec.verifyRows ?? null : undefined, g.verification?.variesAxis))) : null,
    Object.keys(rest).length ? more('The rest of the stored key', h('pre', { class: 'text', text: JSON.stringify(rest, null, 2) })) : null)
}

// ---- One answer ----
// Answers under the run each belongs to, so the run is said once and a row says when and which model.
function answersByRun(rows) {
  const groups = new Map()
  for (const a of rows) groups.set(a.workflow_run_id, [...(groups.get(a.workflow_run_id) || []), a])
  return [...groups].map(([wf, list]) => h('section', { class: 'part' }, h('h3', {}, link('run', wf, runName(wf))),
    plainTable(list, [{ label: 'When it ran, and on which model', cell: (a) => stamp(a.measured_at, a.measurement_label) }, { label: 'Verdict', cell: (a) => (a.no_golden ? '– Not scored: no usable key' : outcomeText(a.outcome)) },
      { label: 'The other try disagreed', optional: true, cell: (a) => (a.flip_cause ? `Flipped: ${a.flip_cause_label || 'not classified'}` : '') }], { open: (a) => ['answer', a.key] })))
}
// What each transcript step is, as its summary line.
const TRANSCRIPT_KIND = {
  init: () => 'The session started: its model and tools',
  text: (m) => (m.role === 'user' ? 'Asked' : 'Wrote'),
  thinking: () => 'Reasoned',
  tool_use: (m) => `Called ${String(m.tool || 'a tool').replace(/^mcp__[^_]+__/, '')}`,
  tool_result: (m) => `${isTrue(m.is_error) ? 'Failed' : 'Got back'}${m.tool ? ` from ${String(m.tool).replace(/^mcp__[^_]+__/, '')}` : ''}`,
  result: () => 'Its final answer',
}
function answerPage(s) {
  const key = String(s.id)
  const { run, qid } = answerKey(key)
  return [
    head({ crumbs: () => { const wf = names.measurement.get(run)?.workflow_run_id; return [['runs', null, 'Runs'], ...(wf ? [['run', wf, runName(wf)]] : []), ['measurement', run, measurementName(run)]] }, title: () => questionText(qid) }),
    blocks(
      block({
        kicker: 'This answer', period: false, allowEmpty: true, reserve: 420, queries: () => [Q.answer(key), Q.keyHistory(qid)],
        what: 'One question answered once: the judge’s verdict and its reason in full, the answer the answerer gave (cut at 2,000 characters), the last Malloy query it ran, the key it was scored against, what it took in time, turns and tokens, and which of the model’s entities the key depends on retrieval returned to it.',
        headline: ([[a]]) => (a ? [b(a.no_golden ? 'Not scored: the question had no usable key' : outcomeText(a.outcome)), a.verdict ? ` (the judge said ${verdictWord(a.verdict)})` : '', a.flip_cause ? `. The other try on the same model disagreed: ${a.flip_cause_label || 'not classified'}.` : '.'] : 'This answer is not in the history.'),
        draw: ([[a], revs], body) => {
          if (!a) return put(body, state('This answer is not in the history this version of the app reads. It may have been recorded after this version was built.'))
          const req = String(a.entities_required || '').split(',').filter(Boolean)
          const got = new Set(String(a.entities_delivered || '').split(',').filter(Boolean))
          const old = a.final_query == null && a.answer_text == null && a.judge_reason == null && a.turns == null
          const scoredOn = revs.find((r) => String(r.revision) === String(a.golden_revision)) || revs[0]
          put(body,
            facts([['Question', link('question', a.qid, 'Its page, with every answer to it')], ['Measurement', link('measurement', a.run_id, stamp(a.measured_at, a.measurement_label))], ['Split', a.split],
              ['Took', dur(a.seconds)], ['Turns', a.turns], ['Tool calls', a.tool_calls], ['Answerer tokens', old ? null : tokenWords(a.input_tokens, a.output_tokens) ?? NO_TOKENS], ['The judge doubted the key', a.doubted ? 'Yes' : null]]),
            old ? missing('The answer’s text, final query, the judge’s reason, turns and time were not stored: this measurement was recorded before optimize-agents 0.0.32. Runs from 0.0.32 on show them here.') : null,
            old ? null : part('Why the judge gave this verdict', a.judge_reason ? [fullText(a.judge_reason), wasCut(a.judge_reason) ? missing(CUT_NOTE) : null] : missing(a.no_golden ? 'The judge was not asked: the question had no usable key.' : 'The judge recorded no reason.')),
            old ? null : part('The answer', a.answer_text ? h('pre', { class: 'text text--prose', text: a.answer_text }) : missing('The answerer gave no answer: it was cut off or it errored.')),
            old ? null : part('The final query', a.final_query ? h('pre', { class: 'text', text: a.final_query }) : missing('The answerer ran no query that succeeded.')),
            part(`The key it was scored against${scoredOn && String(scoredOn.revision) !== String(a.golden_revision ?? scoredOn.revision) ? ' (its newest revision; the one scored is no longer stored)' : ''}`, scoredOn ? keyView(scoredOn) : missing('This question has no key, so the answer could not be scored.')),
            old ? null : part('What search found', req.length ? [h('p', { class: 'lead2__say', text: `${SEARCH_WORDS[a.retrieval_group] || 'Not scored'}. ${a.entities_needed ? `${cap(entitiesFound(a.entities_found, a.entities_needed))}: ${req.filter((e) => got.has(e)).length} of the ${req.length} entities the key lists were returned to the answerer.` : `${req.filter((e) => got.has(e)).length} of the ${req.length} entities the key depends on were returned to the answerer.`}${String(a.retrieval_group).startsWith('found') && req.some((e) => !got.has(e)) ? ' The key names alternatives here, and one of each is enough.' : ''}` }),
              h('ul', { class: 'entities' }, req.map((e) => h('li', {}, tone(got.has(e) ? '✓ ' : '✗ ', got.has(e) ? 'good' : 'bad'), e, got.has(e) ? '' : tone('  not delivered', 'bad'))))] : missing('The key names no entity of the model it depends on, so retrieval was not scored for this question.')))
        },
      }),
      block({
        kicker: 'What search missed, and why', period: false, allowEmpty: true, reserve: 160, queries: () => [Q.needs(key), Q.searchTargets(key)],
        what: 'Each entity the key needs (alternatives count once), whether search returned it to the answerer, and for each one it missed, why. Never asked: no search of that kind was sent. Asked, not returned: one was, and the entity did not come back; the model’s docs or the search wording is at fault, and a person decides which. The searches of the same kind that were sent are listed beside it.',
        headline: ([needs]) => { const miss = needs.filter((n) => n.found === false); return needs.length ? (miss.length ? [b(plural(miss.length, 'need')), ` of ${needs.length} missed: ${miss.filter((n) => n.miss_reason === 'never_asked').length} never asked, ${miss.filter((n) => n.miss_reason === 'undecided').length} asked and not returned.`] : `Search returned every one of the ${plural(needs.length, 'need')} the key names.`) : null },
        draw: ([needs, targets], body) => {
          if (!needs.length) return hide(body)
          const sent = (kind) => targets.filter((t) => kind.split(',').some((k) => t.target_type === k || (k === 'dimension' && t.target_type === 'dimensional_value') || (k === 'query' && t.target_type === 'view'))).map((t) => targetLine(t))
          put(body,
            needs.some((n) => n.unmeasured) ? missing('A search response of this answer was not recorded, so what it returned is unknown, and no need is called missed.') : null,
            plainTable(needs, [{ label: 'Needed', cell: (n) => n.need }, { label: 'Returned', cell: (n) => (n.found === true ? tone('✓ yes', 'good') : n.found === false ? tone('✗ no', 'bad') : 'unknown') },
              { label: 'Why not', optional: true, cell: (n) => MISS_REASON[n.miss_reason] || '' },
              { label: 'Searches of its kind that were sent', optional: true, cell: (n) => (n.found === false ? (sent(n.kind).join('; ') || 'none') : '') }]))
        },
      }),
      block({
        kicker: 'Every call it made', period: false, allowEmpty: true, reserve: 200, queries: () => [Q.toolCalls(key), Q.searchTargets(key), Q.searchHits(key)],
        what: 'Each tool call the answerer made, in order. Under each search, each search target, then what came back for it: the sources in the order they arrived and, within each, that target’s entities best first. ✓ marks an entity the key needs. The order is the ranking: search sends no score. Sources that matched no target are listed after the targets.',
        headline: ([calls]) => (calls.length ? [b(plural(calls.length, 'call')), `: ${plural(calls.filter((c) => c.tool === 'get_context').length, 'search', 'searches')}, ${plural(calls.filter((c) => c.tool === 'execute_query').length, 'query', 'queries')}${calls.some((c) => c.error) ? `, ${plural(calls.filter((c) => c.error).length, 'error')}` : ''}.`] : null),
        draw: ([calls, targets, hits], body) => {
          if (!calls.length) return put(body, missing('No call of this answer is stored: it was measured before search and tool calls were recorded, and its run folder was not loaded again.'))
          const ents = (seq, i) => {
            const mine = hits.filter((x) => Number(x.seq) === Number(seq) && Number(x.target_index) === i)
            const bySource = new Map()
            for (const x of mine) { if (!bySource.has(x.source)) bySource.set(x.source, []); bySource.get(x.source).push(x) }
            return [...bySource.entries()].map(([src, xs]) => h('li', {}, h('b', { text: src }), ': ', ...xs.flatMap((x, k) => [k ? ', ' : '', x.is_required ? tone(`✓ ${x.entity_id.split(':').slice(2).join(':')}`, 'good') : x.entity_id.split(':').slice(2).join(':') || x.entity_kind])))
          }
          put(body, h('ol', { class: 'calls' }, calls.map((c) => {
            let args = {}
            try { args = JSON.parse(c.arguments || '{}') } catch { args = {} }
            if (c.tool !== 'get_context') {
              return h('li', {}, h('b', { text: c.tool }), c.error ? [' · ', tone(`failed: ${c.error}`, 'bad')] : '',
                args.query ? more('The query', h('pre', { class: 'text', text: args.query })) : null)
            }
            const ts = targets.filter((t) => Number(t.seq) === Number(c.seq))
            const loose = hits.filter((x) => Number(x.seq) === Number(c.seq) && Number(x.target_index) === 0 && x.entity_kind === 'source')
            return h('li', {}, h('b', { text: 'get_context' }), ` · ${SEARCH_MODE[c.mode] || 'searched'}`, c.entities_returned != null ? ` · ${plural(Number(c.entities_returned), 'entity', 'entities')} back` : '',
              c.error ? [' · ', tone(`failed: ${c.error}`, 'bad')] : '',
              c.unmeasured ? missing('Its response was not recorded, so what came back is unknown.') : null,
              ts.length ? h('ul', {}, ts.map((t) => h('li', {}, targetLine(t), h('ul', {}, ents(c.seq, Number(t.target_index)))))) : null,
              loose.length ? h('p', { class: 'lead2__say', text: `Sources that came back for no target, in order: ${loose.map((x) => x.source).join(', ')}.` }) : null)
          })))
        },
      }),
      block({
        kicker: 'The transcript', period: false, allowEmpty: true, reserve: 120, queries: () => [Q.messages(key)],
        what: 'Everything the answerer wrote, called and was shown, in order. Each call is under its tool’s name with what it sent; each result is what the answerer saw, so a result too large to show it is the note it got instead. Open a step to read it.',
        headline: ([ms]) => { const n = new Set(ms.map((m) => m.seq)).size; return n ? `${plural(n, 'step')}.` : null },
        draw: ([ms], body) => {
          if (!ms.length) return put(body, missing('No transcript of this answer is stored: it was measured before transcripts were recorded, and its run folder was not loaded again.'))
          const steps = new Map()
          for (const m of ms) { if (!steps.has(m.seq)) steps.set(m.seq, { ...m, text: '' }); steps.get(m.seq).text += m.text || '' }
          put(body, h('ol', { class: 'transcript' }, [...steps.values()].map((m) => {
            const say = TRANSCRIPT_KIND[m.kind] ? TRANSCRIPT_KIND[m.kind](m) : m.kind
            const short = m.kind === 'text' || m.kind === 'result'
            // The transcript keeps a reasoning step's place, and usually not its text.
            if (!m.text) return h('li', {}, h('b', { text: say }), m.kind === 'thinking' ? ' (its text is not in the transcript)' : ' (empty)')
            return h('li', {}, short ? [h('b', { text: say }), h('pre', { class: 'text text--prose', text: m.text })]
              : more(say, h('pre', { class: 'text', text: m.text })))
          })))
        },
      }),
      block({
        kicker: 'The same question in other measurements', period: false, allowEmpty: true, reserve: 160, headline: null, queries: () => [Q.questionAnswers(qid)],
        what: 'Every other answer to this question, newest first, under the run it belongs to. Open one to compare what the answerer did.',
        draw: ([rows], body) => { const others = rows.filter((a) => a.key !== key); return others.length ? put(body, answersByRun(others)) : hide(body) },
      }),
    ),
  ]
}

// ---- The set ----
const SET_EVENT = { added: (e) => `${plural(e.n, 'question')} added${sourceWords(e.source) ? `: ${sourceWords(e.source).replace(/^The logs/, 'from the logs').replace(/^Written/, 'written')}` : ''}`, retired: (e) => `${plural(e.n, 'question')} retired (kept, no longer measured)`,
  selected_again: (e) => `${plural(e.n, 'question')} selected again`, key_revised: (e) => `${plural(e.n, 'key')} derived again (a new revision)`, key_accepted: (e) => `${plural(e.n, 'key')} accepted in review`, key_rejected: (e) => `${plural(e.n, 'key')} rejected in review` }
function setPage() {
  return [pageHead('The set', 'The questions every quality run measures on this package, and their answer keys: how many there are, what each split is for, how many can be scored, how they did, and how the set changed over time.'),
    blocks(
      block({
        kicker: 'What is in it now', period: false, allowEmpty: true, reserve: 300, queries: () => [Q.questions],
        what: 'Counted from the questions whose state is selected: only those are measured. A question can be scored when its key is verified. The split of a question is chosen once, by a hash of its id, and never moved.',
        headline: ([qs]) => (qs.length ? setLine(setCounts(qs)) : 'This package has no questions yet.'),
        draw: ([qs], body) => {
          if (!qs.length) return put(body, state('The set is empty: no question has been stored for this package. A sample-logs run adds the questions people asked; R set-rows stores a set written by hand.'))
          const c = setCounts(qs)
          put(body,
            plainTable(c.splits, [{ label: 'Split', cell: (x) => SPLIT_NAME[x.split] }, { label: 'Questions', cell: (x) => x.n, num: true }, { label: 'Can be scored', cell: (x) => x.scorable, num: true }, { label: 'What it is for', cell: (x) => SPLIT_FOR[x.split] }]),
            c.live - c.scorable ? h('p', { class: 'lead2__say' }, `${plural(c.live - c.scorable, 'selected question')} cannot be scored: ${Object.entries(c.why).map(([k, n]) => `${n} ${k.toLowerCase()}`).join(', ')}. A run does not answer them. `,
              h('a', { href: store.linkTo('questions'), text: 'See them, and what to do about each', onclick: () => picked.set(QUESTIONS, 'unusable') }), '.') : null,
            c.retired ? h('p', { class: 'lead2__say', text: `${plural(c.retired, 'more question')} ${c.retired === 1 ? 'is' : 'are'} retired: kept, and not measured.` }) : null,
            part('Which workflow uses which questions', h('p', { class: 'text text--prose', text: 'Every quality workflow (measure-quality, improve-quality, optimize-quality) uses this same set, pulled at the start of the run: every selected question that can be scored. An improve run reads only the dev questions that fail to choose an edit, checks dev and holdout questions for regressions, and reports the test questions. One exception: a rerun answers only the few questions the keep rule asked about, as evidence for one candidate, and is never a number for the set.' })))
        },
      }),
      block({
        kicker: 'How it did at the latest valid check', period: false, allowEmpty: true, reserve: 200, queries: () => [Q.quality],
        what: `The share of each split’s questions answered right at the latest valid check of a model people use, both tries counted together, with how many questions each split scored. ${RULE_OF_TEN} ${RANGE_NOTE}`,
        headline: ([rows]) => { const H = qualityHeadline(rows, []); return H.from === 'none' ? 'No valid check yet.' : qualityWords(H) },
        draw: ([rows], body) => {
          const last = qualityHeadline(rows, []).p
          if (!last) return put(body, state(NO_CHECK))
          put(body, h('div', { class: 'rates' }, checkSplits(rows, last).map((x) => rate(`${SPLIT_NAME[x.split]} · ${plural(questionsOf(x), 'question')}, ${of(x.passed, x.scored)} answers over both tries`, x))),
            h('p', { class: 'lead2__say' }, 'From the run ', link('run', last.workflow_run_id, runName(last.workflow_run_id)), '. ', link('questions', null, 'Questions'), ' shows how often each question was answered right.'))
        },
      }),
      block({
        kicker: 'How the set changed', period: false, allowEmpty: true, reserve: 160, queries: () => [Q.setEvents],
        what: 'Each change to the set, newest first: questions added (by a log sample, or written with the package), questions retired or selected again, keys derived again, and keys a person accepted or rejected. A stored row is never edited: a change is a new revision.',
        headline: ([rows]) => (rows.length ? [b(plural(rows.filter((e) => e.what === 'added').reduce((n, e) => n + e.n, 0), 'question')), ` added over ${plural(new Set(rows.filter((e) => e.what === 'added').map((e) => String(e.on_day))).size, 'day')}.`] : 'No change to the set is recorded.'),
        draw: ([rows], body) => (rows.length ? put(body, h('ol', { class: 'timeline timeline--dated' }, rows.map((e) => h('li', {}, h('span', { class: 'timeline__at', text: day(e.on_day) }),
          h('span', { class: 'timeline__label' }, (SET_EVENT[e.what] || (() => e.what))(e), e.workflow_run_id && names.run.has(e.workflow_run_id) ? [' · ', link('run', e.workflow_run_id, runName(e.workflow_run_id))] : ''), h('span', { class: 'timeline__status' })))))
          : put(body, state('No change is recorded: the set’s rows carry no date. Questions and keys stored from now on are listed here as they are added, retired or revised.'))),
      }),
      tableBlock({
        kicker: 'What people asked, window by window', queries: () => [Q.windows], hideEmpty: false, open: { entity: 'run', key: 'workflow_run_id' },
        what: `Each read of the logs for questions, newest first: the asks it read, how many distinct questions they were, how many of those asks the set already held, the new questions it picked, and the asks it stored for questions in the set. Those stored asks are what “recently asked” reads: a check counts a question as recently asked when it was asked in the ${RECENT_DAYS} days before the check. A window read before optimize-agents 0.0.34 stored the asks of its new questions only.`,
        rows: ([rows]) => rows.map((w) => ({ ...w, window: `${day(w.window_start)} to ${day(w.window_end)}`, covered: w.asks ? `${of(w.asks_covered_by_set, w.asks)} (${pct(w.share_covered_by_set ?? 0)})` : '', stored: `${plural(w.stored_asks ?? 0, 'ask')} of ${plural(w.stored_questions_asked ?? 0, 'question')}` })),
        empty: 'No log sample has been read for this package yet. A sample-logs run reads the questions people asked and stores their asks here.',
        columns: [{ key: 'window', label: 'Window' }, { key: 'asks', label: 'Asks read', align: 'right' }, { key: 'question_groups', label: 'Distinct questions', align: 'right' },
          { key: 'covered', label: 'Asks the set already held' }, { key: 'sampled', label: 'New questions picked', align: 'right' }, { key: 'stored', label: 'Asks stored for questions in the set' },
          { key: 'workflow_run_id', label: 'Run', format: runName }],
      }),
      block({
        kicker: 'How many questions each run measured', period: false, allowEmpty: true, reserve: 160, headline: null, queries: () => [Q.setMeasured],
        what: 'For each run that measured quality: how many questions it measured and how many of them could be scored. When this number changes between two runs, the set changed, so a change in the score is not only the model’s.',
        draw: ([rows], body) => (rows.length ? put(body, plainTable(rows, [{ label: 'Run', cell: (r) => runName(r.workflow_run_id) }, { label: 'Questions measured', cell: (r) => r.questions, num: true }, { label: 'Could be scored', cell: (r) => r.scorable, num: true }], { open: (r) => ['run', r.workflow_run_id] }))
          : put(body, state('No run has measured quality on this package yet, so there is nothing to compare.'))),
      }),
    )]
}

// ---- Questions ----
function questionsPage() {
  const is = (...ss) => (q) => ss.includes(q.key_status)
  const unusable = (q) => q.state === 'selected' && q.key_status !== 'verified'
  return [pageHead('Questions and keys', 'Every question in this package’s set and the status of its answer key. The list starts at the keys that need a person; choose All to see every question. Open a question to see its key: the right answer, and the two queries it was derived by.'),
    blocks(tableBlock({
      kicker: QUESTIONS, queries: () => [Q.questions], open: { entity: 'question', key: 'qid' },
      what: 'One row for each question: its text, its split, whether it is measured (selected) or retired, its key’s status and kind, the key’s revision, whether the two queries that derived the key agreed, and how many of its scored answers were right over every measurement.',
      rows: ([rows]) => rows.map((q) => ({ ...q, right: q.answers_scored ? `${q.answers_right} of ${q.answers_scored}` : 'Never scored', kind: q.golden_kind || '', agreed: q.golden_agree == null ? '' : q.golden_agree ? 'Yes' : 'No', measured: q.state === 'selected' ? 'Yes' : 'No: retired' })),
      empty: 'This package has no questions yet. A sample-logs run adds the questions people asked; R set-rows stores a set written by hand.',
      note: (on) => (on.key === 'unusable' ? 'These questions are selected, but their key is not verified, so no answer to them gets a verdict and a run does not answer them. Open one to see its key and both derivations. To score it: accept a key that needs review with the review-set workflow (R review --accept), or ask for the key to be derived again. To stop listing it: retire it (R review --retire).' : null),
      filter: { label: 'Show', initial: 'needs_review', none: (o) => (o.key === 'needs_review' ? 'No key is waiting for a person’s review. Choose All to see every question and its key’s status.' : `No question is in “${o.label}”.`),
        options: [{ key: 'needs_review', label: 'Key needs review', test: is('needs_review') }, { key: 'all', label: 'All', test: () => true }, { key: 'verified', label: 'Key verified', test: is('verified') }, { key: 'unusable', label: 'Selected, not scored', test: unusable },
          { key: 'unanswerable', label: 'Right answer is a refusal', test: (q) => ['refusal', 'unanswerable'].includes(q.golden_kind) }, { key: 'retired', label: 'Retired', test: (q) => q.state === 'retired' }] },
      columns: [{ key: 'qid', label: 'Question', format: questionText }, { key: 'split', label: 'Split' }, { key: 'measured', label: 'Measured' }, { key: 'key_status_label', label: 'Key status' }, { key: 'kind', label: 'Key kind' },
        { key: 'golden_revision', label: 'Key revision', format: (v) => v ?? '', align: 'left' }, { key: 'agreed', label: 'Derivations agreed' }, { key: 'right', label: 'Right, of scored answers' }],
    }))]
}
function questionPage(s) {
  const qid = String(s.id)
  return [
    head({ crumbs: () => [['questions', null, 'Questions']], title: () => questionText(qid) }),
    blocks(
      block({
        kicker: 'The question and its key', period: false, allowEmpty: true, reserve: 320, queries: () => [Q.question(qid), Q.keyHistory(qid)],
        what: 'Where the question came from, how it is used, and its answer key: the right answer (or, for a question the data cannot answer, the refusal that is right), the canonical query and the verify query that derived it, and each earlier revision. A key is scored only once it is verified. Only modelers can open this app; the agent that edits the model reads the dev keys and never a holdout or test key.',
        headline: ([[q], revs]) => {
          if (!q) return 'This question is not in the set.'
          const no = notScored(q, revs[0])
          return no ? [b(`Not scored: ${no.why}`), '.'] : [b(q.answers_scored ? `Right in ${q.answers_right} of ${q.answers_scored} scored answers` : 'Not answered yet'), '. Its key is verified.']
        },
        draw: ([[q], revs], body) => {
          if (!q) return put(body, state('This question is not in the set this version of the app reads. It may have been added after this version was built.'))
          const no = notScored(q, revs[0])
          put(body, no ? h('p', { class: 'asked', text: `What to do: ${no.todo}` }) : null,
            facts([['Split', q.split ? `${SPLIT_NAME[q.split] || q.split}: ${String(SPLIT_FOR[q.split] || '').split(':')[0].toLowerCase()}` : null], ['Measured', q.state === 'selected' ? 'Yes' : 'No: retired'], ['Came from', sourceWords(q.source)],
              ['Asked in the logs', q.asks ? `${plural(q.asks, 'time')}${q.users ? ` by ${plural(q.users, 'user')}` : ''}` : null], ['First and last asked', q.first_seen ? `${day(q.first_seen)} to ${day(q.last_seen)}` : null],
              ['Key status', q.key_status_label], ['Id in storage', q.qid]]),
            revs.length ? [part('Its key', keyView(revs[0])), revs.length > 1 ? more(`${plural(revs.length - 1, 'earlier revision')} of the key`, revs.slice(1).map(keyView)) : null] : part('Its key', missing('This question has no key: nothing says what the right answer is, so it cannot be scored.')))
        },
      }),
      block({
        kicker: 'Its answer in every measurement', period: false, allowEmpty: true, reserve: 200, queries: () => [Q.questionAnswers(qid)],
        what: 'Every time this question was answered, newest first, under the run each answer belongs to. A row says when it was answered and on which model. Open one for the answer, the query behind it and the judge’s reason.',
        headline: ([rows]) => { const scored = rows.filter((a) => a.passed != null); return rows.length ? [b(`Answered ${plural(rows.length, 'time')}`), scored.length ? `: right in ${scored.filter((a) => a.passed).length} of the ${scored.length} that were scored.` : ', never scored.'] : 'No measurement has answered this question yet.' },
        draw: ([rows], body) => {
          if (!rows.length) return put(body, state('No measurement has answered this question yet. The next quality run that measures the set answers it, if its key can be scored.'))
          if (!rows.some((a) => a.passed != null || a.verdict)) return put(body, h('p', { class: 'lead2__say', text: 'None of these answers got a verdict, because the question had no key that could be scored. From optimize-agents 0.0.33 on, a run does not answer such a question.' }), more(rows.length === 1 ? 'The answer' : `The ${rows.length} answers`, answersByRun(rows)))
          put(body, answersByRun(rows))
        },
      }),
      tableBlock({
        kicker: 'Candidates that aimed to fix it', queries: () => [Q.questionCandidates(qid)], hideEmpty: true, open: { entity: 'candidate', key: 'candidate_id' },
        what: 'Each candidate that named this question as a target, with how often the question failed before and with the candidate, out of every try.',
        rows: ([rows]) => rows.map((e) => ({ ...e, base: `${e.base_failed} of ${e.base_attempts} failed`, cand: `${e.candidate_failed} of ${e.candidate_attempts} failed` })),
        columns: [{ key: 'candidate_id', label: 'Candidate', format: candidateName }, { key: 'base', label: 'Before' }, { key: 'cand', label: 'With the candidate' }],
      }),
      tableBlock({
        kicker: 'Runs where the two tries disagreed on it', queries: () => [Q.questionFlips(qid)], hideEmpty: true, open: { entity: 'run', key: 'workflow_run_id' },
        what: 'Each time the two tries on one model gave this question different verdicts (a flip), with the class the flip classifier gave it and who fixes that.',
        rows: ([rows]) => rows.map((f) => ({ ...f, verdicts: `${verdictWord(f.verdict_a)} → ${verdictWord(f.verdict_b)}`, why: `${cap(f.cause_label || 'not classified')}${f.dimension ? ` (${f.dimension})` : ''}`, who: OWNER[f.owner] || f.owner || '' })),
        columns: [{ key: 'workflow_run_id', label: 'Run', format: runName }, { key: 'verdicts', label: 'Try 1 → try 2' }, { key: 'why', label: 'Why' }, { key: 'who', label: 'Who fixes it' }],
      }),
      tableBlock({
        kicker: 'Diagnosed issues that name it', queries: () => [Q.questionIssues(qid)], hideEmpty: true, open: { entity: 'measurement', key: 'run_id' },
        what: 'Each issue a diagnosis attached to this question: the kind of gap and who owns the fix.',
        rows: ([rows]) => rows,
        columns: [{ key: 'run_id', label: 'Measurement', format: measurementName }, { key: 'issue_id', label: 'Issue' }, { key: 'code', label: 'Kind of gap' }, { key: 'owner', label: 'Who fixes it' }, { key: 'component', label: 'Where' }],
      }),
    ),
  ]
}

// ---- Latency ----
const answeredBy = (t) => (t.error ? '' : t.stored_table ? `Stored table ${t.stored_table}` : 'Warehouse (live)')
// A bar from `from` to `to` on a track that ends at `max`: a share of time, or a noise band.
const bar = (from, to, max, cls = '') => h('span', { class: `bar ${cls}`, 'aria-hidden': 'true' }, h('i', { style: { left: `${max ? (from / max) * 100 : 0}%`, width: `${max && to > from ? Math.max(1.5, ((to - from) / max) * 100) : 0}%` } }))
// The goal of the latency loop, in the words every latency page and run story uses.
const LATENCY_GOAL = 'The goal is lower latency for each query a person runs, with every answer unchanged: the query’s typical time (p50), its slow tail (p95), and the share of runs that take over 1 second. Publisher builds a table ahead of time so that the queries people run all day are answered from it, fast. So build time is a limit, not a cost weighed against the time saved: a day of refreshes must fit the build budget (one hour of builds a day unless the run was told otherwise). How often the tables are refreshed (once a day unless told otherwise) sets how old the data a query reads can be. How often a query ran in the measured workload only orders what to fix first.'
const COST_NOTE = 'Cost is shown in what the warehouse does, never in money: the time it works and the bytes it reads.'
const NO_BYTES = 'Not recorded'
const slowWords = (o) => secs(o.slow_query_ms ?? 1000)
const shareChange = (before, after) => (before == null || after == null ? null : `${pct(before)} → ${pct(after)}`)
const cadence = (o) => (o.refreshes_per_day == null ? null : o.refreshes_per_day === 1 ? 'Once a day' : o.refreshes_per_day === 24 ? 'Every hour' : o.refreshes_per_day > 1 ? `${Math.round(o.refreshes_per_day * 10) / 10} times a day` : `Every ${Math.round(1 / o.refreshes_per_day)} days`)
const sizeWords = (n) => bytes(n)
// A short time: "0.34 s" under a minute, "3 min 22 s" over it.
const span = (ms) => (ms == null ? null : ms < 60000 ? secs(ms) : dur(ms / 1000))
/** An option's build time for one refresh, and its day's total against the budget. */
function buildWords(o) {
  if (o.build_ms_per_day == null) return null
  if (!o.build_ms_per_day && !o.build_ms) return 'Nothing to build'
  const one = o.build_ms == null ? '' : `${span(o.build_ms)} a refresh; `
  const budget = o.max_build_ms_per_day == null ? '' : ` of the ${dur(o.max_build_ms_per_day / 1000)} a day budget`
  return `${one}${span(o.build_ms_per_day)} a day${budget}`
}
/** What one refresh of an option's tables costs the warehouse: its time and the bytes it reads. */
function buildCost(o) {
  if (o.build_ms == null || (!o.build_ms && !o.build_bytes)) return null
  return `${span(o.build_ms)}, ${o.build_bytes == null ? 'bytes not recorded' : `${bytes(o.build_bytes)} read`}`
}
/** What a replay cost the warehouse: the bytes it read, or that none was recorded; and the time. */
function replayBytes(m) {
  const time = ['Warehouse time, one run of each query', span(m.total_ms)]
  if (!m.bytes_recorded) return [facts([time]), missing('Bytes read: not recorded. The warehouse reported no bytes for any query of this replay, so its cost is shown in time only. A replay stores each query’s bytes whenever the warehouse reports them; it never shows a missing number as zero.')]
  return [facts([['Bytes read, one run of each query', bytes(m.bytes_once)], ['Bytes read a day (each query as often as the workload runs it)', bytes(m.bytes_weighted)], ['Queries with bytes recorded', `${m.bytes_recorded} of ${m.queries}`], time]), missing(COST_NOTE)]
}
/** What became of a simulated option, and why it was or was not chosen. */
function optionOutcome(o) {
  if (isTrue(o.chosen)) return `Chosen: ${o.candidate_status_label || 'a candidate wrote it'}.`
  if (o.why_not) return `Not chosen: ${o.why_not}.`
  if (o.feasible === 'false' || o.feasible === 'no') return 'Not chosen: it could not be built.'
  if (o.option === 'baseline') return 'The model as it is, with no table: what every option is compared with.'
  if (o.faster_queries === 0) return 'Not chosen: it is not predicted to make any query faster by more than the noise.'
  return 'Not chosen: another option was predicted faster, or as fast with fewer tables.'
}
const optionName = (key) => String(key ?? '').split('|').slice(1).join('|') || String(key ?? '')
const optionRow = (o) => ({ ...o, builds: spaced(o.kind), over: spaced(o.source), p50: secsChange(o.p50_before_ms, o.p50_after_ms) || '', p95: secsChange(o.p95_before_ms, o.p95_after_ms) || '',
  slow: shareChange(o.slow_share_before, o.slow_share_after) || '', build: buildWords(o) || '', cost: buildCost(o) || '', refreshed: o.option === 'baseline' ? '' : cadence(o) || '', size: sizeWords(o.stored_bytes) || '', outcome: optionOutcome(o) })
const OPTION_COLUMNS = [{ key: 'key', label: 'Option', format: optionName }, { key: 'builds', label: 'What it stores or builds' }, { key: 'over', label: 'Over these sources' }, { key: 'covered', label: 'Queries a table answers', align: 'right' },
  { key: 'p50', label: 'Typical query (p50), before → after' }, { key: 'p95', label: 'Slowest 5% (p95), before → after' }, { key: 'slow', label: 'Runs over 1 second, before → after' },
  { key: 'build', label: 'Build time, against the budget' }, { key: 'cost', label: 'Build cost, one refresh (time, bytes read)' }, { key: 'refreshed', label: 'Refreshed' }, { key: 'size', label: 'Stored size' }, { key: 'outcome', label: 'Chosen or not, and why' }]
const OPTION_WHAT = `${LATENCY_GOAL} Each row is one set of tables the simulator scored. A stored copy of a source keeps the model as it is (the same sources, dimensions and measures) and only changes where the data is read from; a rollup keeps a measure added up at a grain. The times are predictions for each query, each counted as often as the workload runs it: the typical query (half finish within it) and the slowest 5%, before and after. Build time is one refresh of the option’s tables, and the day’s total against the budget; build cost is that refresh in warehouse time and bytes read (bytes are stored from optimize-agents 0.0.37 on). ${COST_NOTE} An option simulated before optimize-agents 0.0.35 stored no per-query times, so its time columns are empty. Chosen means a candidate wrote it. Open an option for each query’s predicted time with it.`
/** Every fact of one option: what it builds, what it is predicted to do, and what a refresh costs. */
const optionFacts = (o) => facts([['Option', o.option], ['What it stores or builds', spaced(o.kind)], ['Over these sources', spaced(o.source)], ['Rolled up by', spaced(o.grain)], ['Measures kept', spaced(o.measures)],
  ['Queries a table answers', o.covered], ['Queries predicted faster', o.faster_queries],
  ['Typical query (p50), before → after', secsChange(o.p50_before_ms, o.p50_after_ms)], ['Slowest 5% (p95), before → after', secsChange(o.p95_before_ms, o.p95_after_ms)], [`Runs over ${slowWords(o)}, before → after`, shareChange(o.slow_share_before, o.slow_share_after)],
  ['Build time, against the budget', buildWords(o)], ['Refreshed', o.option === 'baseline' ? null : cadence(o)], ['One refresh reads', o.build_ms ? bytes(o.build_bytes) ?? `${NO_BYTES} (stored from optimize-agents 0.0.37 on)` : null],
  ['Warehouse time a day with it (its queries and its builds)', o.warehouse_ms_per_day == null ? null : span(o.warehouse_ms_per_day)], ['Bytes read a day with it (its queries and its builds)', bytes(o.warehouse_bytes_per_day)], ['Stored size', sizeWords(o.stored_bytes)]])
const LATEST = Symbol('the newest replay')
/** One replay's queries, the one that takes the largest share of its time first. `id` is a replay, or LATEST. */
function queryTimes(id, { hideEmpty = false } = {}) {
  const KICKER = 'Where the time goes, query by query'
  return block({
    kicker: KICKER, period: false, allowEmpty: true, reserve: 420, queries: () => (id === LATEST ? [Q.latestTimings] : id ? [Q.timings(id)] : []),
    what: `Each workload query, replayed cold (no result cache), one at a time, three times. Its time is the median of the three; the noise band is the fastest to the slowest of them, and a change smaller than the band is noise. Share of time is the query’s time, multiplied by how often the workload runs it, out of the replay’s total. Bytes read is what the warehouse read to answer it once, and a day’s bytes count it as often as the workload runs it; both are empty when the warehouse reported none. ${COST_NOTE} Answered by names the stored table that answered it, or says the warehouse did, live. Open a query for its text, its time in every replay and whether it can get faster.`,
    headline: (rs) => {
      const rows = rs[0] || []
      if (!rows.length) return null
      const top = rows.slice(0, 10).reduce((n, t) => n + (t.share || 0), 0)
      const stored = rows.filter((t) => t.stored_table).length
      const failed = rows.filter((t) => t.error).length
      return [b(plural(rows.length, 'query', 'queries')), rows.length > 10 ? `; the 10 that take the most time take ${pct(top)} of it. ` : '. ', stored ? `${stored} answered from a stored table` : 'None was answered from a stored table', failed ? `; ${failed} failed.` : '.']
    },
    draw: (rs, body) => {
      const rows = rs[0] || []
      if (!rows.length) return hideEmpty ? hide(body) : put(body, state('No replay has been measured for this package yet, so there is no query to list. A measure-latency or improve-latency run records one.'))
      const counted = rows.some((t) => t.times_run != null)
      const weighed = rows.some((t) => t.bytes != null)
      const maxBand = Math.max(...rows.map((t) => t.max_ms ?? t.median_ms ?? 0), 1)
      const maxShare = Math.max(...rows.map((t) => t.share || 0), 1e-9)
      const filters = [{ key: 'all', label: 'All', test: () => true }, { key: 'slow', label: 'Slowest 10', pick: (list) => [...list].filter((t) => t.median_ms != null).sort((a, z) => z.median_ms - a.median_ms).slice(0, 10) },
        { key: 'errored', label: 'Failed', test: (t) => Boolean(t.error) }, { key: 'stored', label: 'Answered from a stored table', test: (t) => Boolean(t.stored_table) }]
      const holder = h('div')
      const chips = h('div', { class: 'chips' }, h('span', { class: 'chips__label', text: 'Show' }))
      const choose = (f) => (f.pick ? f.pick(rows) : rows.filter(f.test))
      const paint = () => {
        const on = filters.find((f) => f.key === (picked.get(KICKER) ?? 'all')) || filters[0]
        chips.querySelectorAll('button').forEach((x) => x.setAttribute('aria-pressed', String(x.dataset.key === on.key)))
        const list = choose(on)
        holder.replaceChildren(list.length ? plainTable(list, [
          { label: 'Query', cell: queryLine },
          counted ? { label: 'Runs in the workload', cell: (t) => t.times_run ?? '', num: true } : null,
          { label: 'Median time', cell: (t) => secs(t.median_ms) ?? '', num: true },
          { label: 'Noise band (fastest to slowest repeat)', cell: (t) => (t.max_ms == null && t.min_ms == null ? '' : t.min_ms == null ? secsRange(null, t.max_ms) : h('span', { class: 'withbar' }, bar(t.min_ms, t.max_ms ?? t.median_ms, maxBand, 'bar--band'), secsRange(t.min_ms, t.max_ms))) },
          { label: 'Share of the replay’s time', cell: (t) => (t.share == null ? '' : h('span', { class: 'withbar' }, bar(0, t.share, maxShare), pct(t.share < 0.005 ? 0 : t.share) === '0%' ? 'under 1%' : pct(t.share))) },
          weighed ? { label: 'Bytes read, one run', cell: (t) => bytes(t.bytes) ?? '', num: true } : null,
          weighed ? { label: 'Bytes read a day', cell: (t) => bytes(t.weighted_bytes) ?? '', num: true } : null,
          { label: 'Answered by', cell: answeredBy },
          { label: 'Error', optional: true, cell: (t) => errorText(t.error) },
        ], { open: (t) => ['query', t.query_id], limit: 25 }) : state(on.key === 'stored' ? 'No query in this replay was answered from a stored table: the warehouse answered every one, live.' : on.key === 'errored' ? 'No query failed in this replay.' : 'No query to show.'))
      }
      for (const f of filters) chips.append(h('button', { type: 'button', class: 'chip', 'data-key': f.key, onclick: () => (picked.set(KICKER, f.key), paint()) }, f.label, h('span', { text: String(choose(f).length) })))
      put(body, counted ? null : h('p', { class: 'missing', text: 'How often the workload runs each query was not stored with this replay (it was recorded before optimize-agents 0.0.32), so each query counts once.' }),
        weighed ? null : h('p', { class: 'missing', text: 'Bytes read: not recorded for this replay. The warehouse reported none, so each query’s cost is shown in time only.' }), chips, holder)
      paint()
    },
  })
}
const OPTIONS = 'Options the simulator scored'
function latencyPage() {
  return [pageHead('Latency', `How long this package’s queries take, replayed cold: the typical query, the slow ones, where the time goes and what the workload costs the warehouse. Then what was tried to make them faster: the options the simulator scored with what each costs to build, the one each candidate wrote, and the replay that confirmed it. ${LATENCY_GOAL}`),
    blocks(
      block({
        kicker: 'Query time now', period: false, allowEmpty: true, reserve: 300, queries: () => [Q.latency],
        what: `Per-query numbers from each replay, each query counted as often as the workload runs it. The typical query is the time half of them finish within (the median). The slowest 5% is the time one query in twenty takes or exceeds. A replay runs each query cold (no result cache) three times and takes the median. What the workload costs the warehouse is beside it, in bytes read and in time. ${COST_NOTE}`,
        headline: ([rows]) => { const t = rows.filter(usable).at(-1); return t ? [b(`Typical query ${secs(t.p50_ms)}`), `; the slowest 5% take ${secs(t.p95_ms)} or more.`] : 'No replay has been measured yet.' },
        draw: ([rows], body) => {
          const pts = rows.filter(usable)
          const t = pts.at(-1)
          if (!t) return put(body, state(NO_REPLAY))
          put(body, facts([['Typical query', secs(t.p50_ms)], ['Slowest 5% take', `${secs(t.p95_ms)} or more`], ['Feel instant (under 1 second)', pct(t.share_instant ?? 0)], ['Take over 5 seconds', pct(t.share_slow ?? 0)], ['Queries replayed', t.queries], ['Failed', t.failed ? `${t.failed} of ${t.queries}` : 'None'],
            ['Latest replay', link('measurement', t.run_id, measurementName(t.run_id))]]), part('What the workload costs the warehouse', replayBytes(t)))
          trendChart(body, pts, { label: (x) => when(x.started_at), value: (x) => x.p50_ms, name: 'Typical query', also: { name: 'Slowest 5%', value: (x) => x.p95_ms }, format: secs, page: (x) => ['measurement', x.run_id], what: 'replay' })
        },
      }),
      block({
        kicker: 'How query times spread', period: false, allowEmpty: true, reserve: 260, queries: () => [Q.latestTimings],
        what: 'The latest replay’s queries, counted by how long each took (its median time). The bins widen as times grow (a log scale), so the fast queries and the slow ones are both visible. A query the workload runs ten times counts ten times. A query that failed has no time and is left out.',
        headline: (rs) => { const rows = (rs[0] || []).filter((t) => t.median_ms != null); if (!rows.length) return null; const top = histogram(rows.map((t) => t.median_ms), rows.map((t) => t.times_run ?? 1)).reduce((a, z) => (z.n > a.n ? z : a)); return [b(`Most queries take ${top.label}`), `: ${pct(top.share)} of them.`] },
        draw: (rs, body) => {
          const rows = (rs[0] || []).filter((t) => t.median_ms != null)
          if (!rows.length) return hide(body)
          const bins = histogram(rows.map((t) => t.median_ms), rows.map((t) => t.times_run ?? 1))
          const max = Math.max(...bins.map((x) => x.share), 1e-9)
          put(body, h('ul', { class: 'hist', role: 'img', 'aria-label': `Queries by median time: ${bins.map((x) => `${x.label}, ${pct(x.share)}`).join('; ')}` }, bins.map((x) => h('li', {}, h('span', { class: 'hist__label', text: x.label }), bar(0, x.share, max), h('span', { class: 'hist__n', text: x.n ? `${Math.round(x.n)} (${pct(x.share)})` : 'none' })))))
        },
      }),
      queryTimes(LATEST),
      block({
        kicker: 'Every replay', period: false, allowEmpty: true, reserve: 140, headline: null, queries: () => [Q.latency],
        what: 'One row for each replay, newest first, named by when it ran and which model it measured, with its per-query times and the bytes the warehouse read for a day of the workload. Open one for each query’s time.',
        draw: ([rows], body) => (rows.length ? put(body, plainTable([...rows].reverse(), [{ label: 'Replay', cell: (m) => stamp(m.started_at, m.label) }, { label: 'Typical query', cell: (m) => (usable(m) ? secs(m.p50_ms) ?? '' : 'Not a measurement'), num: true }, { label: 'Slowest 5%', cell: (m) => secs(m.p95_ms) ?? '', num: true },
          { label: 'Under 1 second', cell: (m) => (m.share_instant == null ? '' : pct(m.share_instant)), num: true }, { label: 'Queries', cell: (m) => m.queries, num: true }, { label: 'Failed', cell: (m) => m.failed || 0, num: true },
          { label: 'Bytes read a day', cell: (m) => (m.bytes_recorded ? bytes(m.bytes_weighted) : NO_BYTES) }, { label: 'Run', cell: (m) => runName(m.workflow_run_id) }], { open: (m) => ['measurement', m.run_id] })) : hide(body)),
      }),
      tableBlock({
        kicker: OPTIONS, queries: () => [Q.options], open: { entity: 'option', key: 'key' },
        empty: 'No option has been simulated for this package yet. An improve-latency run scores sets of tables here before it writes one as a candidate.',
        what: OPTION_WHAT, rows: ([rows]) => rows.map((o) => ({ ...optionRow(o), newest: o.simulation_id === rows[0]?.simulation_id })),
        note: (on) => (on.key === 'latest' ? 'The newest simulation’s options. Each is compared with the baseline: the model as it is, with no table.' : null),
        filter: { label: 'Show', initial: 'latest', none: (o) => (o.key === 'chosen' ? 'No option was chosen: no candidate wrote one. Each row under “Latest simulation” says why.' : 'No option to show.'),
          options: [{ key: 'latest', label: 'Latest simulation', test: (o) => o.newest }, { key: 'chosen', label: 'Chosen', test: (o) => isTrue(o.chosen) }, { key: 'not', label: 'Not chosen', test: (o) => !isTrue(o.chosen) && o.option !== 'baseline' }, { key: 'all', label: 'Every simulation', test: () => true }] },
        columns: OPTION_COLUMNS,
      }),
      tableBlock({
        kicker: 'Latency candidates', queries: () => [Q.candidates, Q.candidateCounts], hideEmpty: true, open: { entity: 'candidate', key: 'candidate_id' },
        cut: ([rows, counts]) => listedOf(rows.length, arr(counts)[0]?.candidate_total, 'candidate'),
        what: 'Each candidate that wrote an option: proposed with its prediction, then confirmed by a replay once a person publishes it. A replay that returns different rows on the same data refuses it.',
        rows: ([rows]) => rows.filter((c) => c.kind === 'latency').map((c) => candidateRow(c, [])), columns: CANDIDATE_COLUMNS,
      }),
    )]
}
// Why no table of an option answers a query, in a few words.
const notCovered = (o) => o.why_not || 'its tables are over another source, or keep other fields than this query reads'
function queryPage(s) {
  const id = String(s.id)
  const latest = (rows) => rows.at(-1)
  // The newest simulation that forecast this query: its options, the baseline left out.
  const forecast = (rows) => rows.filter((o) => o.simulation_id === rows[0]?.simulation_id && o.option !== 'baseline')
  return [
    head({ crumbs: () => [['latency', null, 'Latency']], title: () => `Query ${id}` }),
    blocks(
      block({
        kicker: 'The query', period: false, allowEmpty: true, reserve: 200, queries: () => [Q.query(id)],
        what: `The workload query as it was replayed, the source it reads, how long it took at the latest replay, what answered it and what it cost the warehouse in bytes read. ${COST_NOTE} Its text is stored from optimize-agents 0.0.32 on.`,
        headline: ([rows]) => { const t = latest(rows); return t ? (t.error ? [b('It failed'), ` at the latest replay: ${errorText(t.error)}`] : [b(`${secs(t.median_ms)} at the latest replay`), `${secsRange(t.min_ms, t.max_ms) ? ` (noise band ${secsRange(t.min_ms, t.max_ms)})` : ''}, answered by ${t.stored_table ? `the stored table ${t.stored_table}` : 'the warehouse, live'}.`]) : 'No replay has run this query.' },
        draw: ([rows], body) => {
          const t = latest(rows)
          if (!t) return put(body, state('No replay in the history ran this query. It may belong to a workload that was replaced.'))
          const text = rows.findLast((r) => r.query_text)?.query_text
          put(body, facts([['Reads the source', t.source_name], ['Runs in the workload', t.times_run], ['Share of the latest replay’s time', t.share == null ? null : pct(t.share)],
            ['Bytes read, one run', bytes(t.bytes) ?? `${NO_BYTES}: the warehouse reported none`], ['Bytes read a day', bytes(t.weighted_bytes)], ['Rows changed between repeats', t.stable === false ? 'Yes: its answer is not stable' : null], ['Id in storage', t.query_id]]),
            part('Its text', text ? h('pre', { class: 'text', text }) : missing('Its text was not stored: these replays were recorded before optimize-agents 0.0.32. The next replay stores it.')))
        },
      }),
      block({
        kicker: 'Can this query get faster?', period: false, allowEmpty: true, reserve: 220, queries: () => [Q.query(id), Q.optionRows(id), Q.options],
        what: `For this one query: its predicted time under each option the newest simulation scored. An option covers a query when one of its tables can answer it; the others leave it to the warehouse, and the row says why. The option a candidate wrote is marked as chosen. ${LATENCY_GOAL} A simulation before optimize-agents 0.0.37 stored how many queries an option covers and not which ones: for it, the options over this query’s source are listed instead, and one of them may not cover it.`,
        headline: ([rows, pred]) => {
          if (!rows.length) return null
          const mine = forecast(pred)
          if (!mine.length) return 'The simulations so far did not store each query’s predicted time.'
          const covering = mine.filter((o) => isTrue(o.covered))
          const chosen = mine.find((o) => isTrue(o.chosen))
          const best = [...covering].sort((a, z) => a.predicted_ms - z.predicted_ms)[0]
          const faster = (o) => o && isTrue(o.covered) && o.saves_ms > 0
          if (faster(chosen)) return [b(`Yes: ${secsChange(chosen.before_ms, chosen.predicted_ms)} predicted`), ` with the chosen option, ${chosen.option}.`]
          if (chosen && faster(best)) return [b('Not with the chosen option'), `: no table of ${chosen.option} makes it faster. ${best.option} is predicted to take it from ${secs(best.before_ms)} to ${secs(best.predicted_ms)}.`]
          if (faster(best)) return [b(`It could: ${secsChange(best.before_ms, best.predicted_ms)} predicted`), ` with ${best.option}, which no candidate wrote.`]
          return [b('Not with any option simulated'), covering.length ? ': the tables that could answer it are not predicted faster than the warehouse.' : `: none of the ${plural(mine.length, 'option')} builds a table that answers it.`]
        },
        draw: ([rows, pred, opts], body) => {
          if (!rows.length) return hide(body)
          const mine = forecast(pred)
          if (!mine.length) {
            const src = latest(rows)?.source_name
            const over = opts.filter((o) => o.simulation_id === opts[0]?.simulation_id && src && String(o.source || '').split(',').includes(src)).map(optionRow)
            put(body, missing('Each query’s predicted time under each option is stored from optimize-agents 0.0.37 on. The simulations of this package ran before that: they stored how many queries an option covers, not which ones.'))
            if (!over.length) return put(body, state(opts.length ? `No option of the newest simulation builds a table over ${src || 'this query’s source'}, so nothing was predicted to make this query faster.` : 'No option has been simulated for this package yet. An improve-latency run scores sets of tables before it writes one.'))
            return put(body, h('div', { class: 'options' }, part(`Options over ${src}, the source it reads (one of them may not cover this query)`, plainTable(over, [{ label: 'Option', cell: (o) => o.option }, { label: 'What it builds', cell: (o) => o.builds }, { label: 'Queries it covers', cell: (o) => o.covered, num: true },
              { label: 'Typical query of the workload (p50), before → after', cell: (o) => o.p50 }, { label: 'Build time, against the budget', cell: (o) => o.build }, { label: 'Refreshed', cell: (o) => o.refreshed }, { label: 'Chosen or not, and why', cell: (o) => o.outcome }], { open: (o) => ['option', o.key], limit: 10 }))))
          }
          const mark = (o) => (isTrue(o.chosen) ? [o.option, ' ', tone('✓ chosen', 'good')] : o.option)
          const outcome = (o) => optionOutcome({ ...o, why_not: o.option_why_not })
          const covering = mine.filter((o) => isTrue(o.covered)).sort((a, z) => a.predicted_ms - z.predicted_ms)
          const not = mine.filter((o) => !isTrue(o.covered))
          const builds = (o) => `${spaced(o.option_kind)}${o.option_source ? ` over ${spaced(o.option_source)}` : ''}`
          body.classList.add('options')
          put(body, h('p', { class: 'lead2__say', text: `From the simulation of ${when(mine[0].simulated_at)}: ${plural(mine.length, 'option')}, ${covering.length} with a table that answers this query.` }),
            part('Options that cover it: its predicted time with each', covering.length ? plainTable(covering, [{ label: 'Option', cell: mark }, { label: 'What it builds', cell: builds }, { label: 'This query, now → predicted', cell: (o) => secsChange(o.before_ms, o.predicted_ms) ?? '' },
              { label: 'Answered by', cell: (o) => (o.stored_table ? `Stored table ${o.stored_table}` : 'A table of the option') }, { label: 'Build time, against the budget', cell: (o) => buildWords(o) ?? '' }, { label: 'Refreshed', cell: (o) => cadence(o) ?? '' }, { label: 'Chosen or not, and why', cell: outcome }],
            { open: (o) => ['option', o.option_key], limit: 12 }) : missing('No option builds a table that can answer this query.')),
            not.length ? part('Options that do not cover it, and why', plainTable(not, [{ label: 'Option', cell: mark }, { label: 'What it builds', cell: builds }, { label: 'Why no table of it answers this query', cell: notCovered }], { open: (o) => ['option', o.option_key], limit: 8 })) : null)
        },
      }),
      block({
        kicker: 'Its time in every replay', period: false, allowEmpty: true, reserve: 140, headline: null, queries: () => [Q.query(id)],
        what: 'The query’s median time, noise band and bytes read in each replay that ran it, oldest first, and where each ran: a replay on this machine and one on a host read different data and hardware, so compare like with like. A later time inside an earlier band is noise, not a change.',
        draw: ([rows], body) => (rows.length ? put(body, plainTable(rows, [{ label: 'Replay', cell: (t) => stamp(t.measured_at, t.measurement_label) || t.run_id }, { label: 'Where it ran', cell: hostWords }, { label: 'Median time', cell: (t) => secs(t.median_ms) ?? '', num: true }, { label: 'Noise band', cell: (t) => secsRange(t.min_ms, t.max_ms) ?? '' },
          { label: 'Share of that replay’s time', cell: (t) => (t.share == null ? '' : pct(t.share)), num: true }, { label: 'Bytes read, one run', cell: (t) => bytes(t.bytes) ?? NO_BYTES }, { label: 'Answered by', cell: answeredBy }, { label: 'Error', optional: true, cell: (t) => errorText(t.error) }], { open: (t) => ['measurement', t.run_id] })) : hide(body)),
      }),
      tableBlock({
        kicker: 'With each candidate, against its base', queries: () => [Q.queryPairs(id), Q.names], hideEmpty: true, open: { entity: 'candidate', key: 'candidate_id' },
        what: 'Each latency candidate’s confirm replay of this query against the base replayed beside it. A change whose two noise bands overlap is within the noise.',
        rows: ([rows]) => rows.map((p) => ({ ...p, cand: candidateName(p.candidate_id), replay: measurementName(p.candidate_run_id), moved: pairWords(p) ?? errorText(p.candidate_error || p.base_error) ?? '',
          rowsSame: p.base_ms == null || p.candidate_ms == null ? '' : isTrue(p.same_rows) ? 'Same' : 'Changed', answered: p.candidate_tier || 'Warehouse (live)', passedOver: passedOver(p.candidate_skipped) })),
        columns: [{ key: 'cand', label: 'Candidate' }, { key: 'replay', label: 'Confirm replay' }, { key: 'moved', label: 'Before → with it' }, { key: 'rowsSame', label: 'Rows' }, { key: 'answered', label: 'What answered it' }, { key: 'passedOver', label: 'Tables passed over, and why' }],
      }),
      tableBlock({
        kicker: 'Each call a replay sent', queries: () => [Q.calls(id), Q.names], hideEmpty: true, open: { entity: 'measurement', key: 'run_id' },
        what: 'Every call each replay sent for this query, in order: a warm-up that is not timed, then the timed repeats, and any call sent again. Server time is what the server reports it took; a replay from before it was kept per call leaves it empty. Round trip is the whole call, network included. The id is the one the warehouse job carries, to find it in the warehouse’s own history.',
        rows: ([rows]) => rows.map((c) => ({ ...c, replay: measurementName(c.run_id), what: CALL_ROLE[c.role] || c.role, server: secs(c.ms) ?? '', trip: secs(c.round_trip_ms) ?? '', failed: errorText(c.error) ?? '' })),
        columns: [{ key: 'replay', label: 'Replay' }, { key: 'seq', label: 'Call', align: 'right' }, { key: 'what', label: 'What it was' }, { key: 'server', label: 'Server time' }, { key: 'trip', label: 'Round trip' }, { key: 'tier', label: 'Answered by' }, { key: 'failed', label: 'Error' }, { key: 'correlation_id', label: 'Id' }],
      }),
    ),
  ]
}
function optionPage(s) {
  const key = String(s.id)
  return [
    head({ crumbs: () => [['latency', null, 'Latency']], title: () => `Option ${optionName(key)}` }),
    blocks(
      block({
        kicker: 'The option', period: false, allowEmpty: true, reserve: 260, queries: () => [Q.option(key)],
        what: `One set of tables the simulator scored: what it stores or builds, each query’s latency before and with it (the typical query and the slowest 5%), its build time against the budget, how often it is refreshed, and what a refresh costs the warehouse in time and bytes read. ${COST_NOTE} ${LATENCY_GOAL}`,
        headline: ([[o]]) => (o ? optionOutcome(o) : 'This option is not in the history.'),
        draw: ([[o]], body) => {
          if (!o) return put(body, state('This option is not in the history this version of the app reads. It may have been simulated after this version was built.'))
          put(body, optionFacts(o), h('p', { class: 'lead2__say' }, 'Simulated in the run ', link('run', o.workflow_run_id, runName(o.workflow_run_id)), o.run_id ? [', on the replay ', link('measurement', o.run_id, measurementName(o.run_id))] : '', '.',
            o.candidate_id ? [' The candidate that wrote it: ', link('candidate', o.candidate_id, candidateName(o.candidate_id)), '.'] : ''))
        },
      }),
      block({
        kicker: 'Each query with this option', period: false, allowEmpty: true, reserve: 240, queries: () => [Q.optionQueries(key)],
        what: 'Every workload query: its time now, its predicted time with this option, and whether one of the option’s tables answers it. A query no table answers stays with the warehouse, at the time it has now, and the row says why. The query the option saves the most time on is first.',
        headline: ([rows]) => (rows.length ? [b(`${rows.filter((r) => isTrue(r.covered)).length} of ${plural(rows.length, 'query', 'queries')}`), ` answered by its tables; ${rows.filter((r) => r.saves_ms > 0).length} predicted faster.`] : 'Each query’s predicted time was not stored for this option.'),
        draw: ([rows], body) => {
          if (!rows.length) return put(body, state('Each query’s predicted time with an option is stored from optimize-agents 0.0.37 on. This option was simulated before that, so only its totals above are known.'))
          put(body, plainTable(rows, [{ label: 'Query', cell: (r) => `Query ${r.query_id}` }, { label: 'Reads the source', cell: (r) => r.source_name ?? '' }, { label: 'Runs in the workload', cell: (r) => r.times_run ?? '', num: true },
            { label: 'Now → predicted', cell: (r) => secsChange(r.before_ms, r.predicted_ms) ?? '' }, { label: 'Answered by', cell: (r) => (isTrue(r.covered) ? (r.stored_table ? `Stored table ${r.stored_table}` : 'A table of the option') : `The warehouse, live: ${notCovered(r)}`) }],
          { open: (r) => ['query', r.query_id], limit: 40 }))
        },
      }),
    ),
  ]
}

// ---- Domains ----
// A domain's cost a day is in what the warehouse does, like every cost here: the time its builds take and the bytes
// a day of the workload reads with the option. The pick is the cheapest in money; cost.malloy's domain_costs has it.
const costWords = (r) => [r.build_ms_per_day ? `builds ${span(r.build_ms_per_day)} a day` : 'nothing to build',
  r.warehouse_bytes_per_day == null ? 'bytes read not reported' : `reads ${bytes(r.warehouse_bytes_per_day)} a day`].join('; ')
const freshWords = (r) => `at most ${r.freshness_hours} h old; ${r.staleness_hours == null ? 'answered live, so always current' : `refreshed every ${r.staleness_hours} h (${r.refreshes_per_day} a day)`}`
const tailWords = (r) => `${secs(r.p95_ms) ?? 'no runs'} (${r.p95_basis === 'measured' ? 'measured' : 'forecast'}) against ${secs(r.tail_ms)}`
const reportWords = (r) => (r.slowest_report ? `${r.slowest_report}: ${r.report_tiles} tiles, about ${secs(r.report_load_ms)} to load (an estimate); slowest tile ${secs(r.slowest_tile_ms)}` : 'No report tiles')
const meetsWords = (r) => (isTrue(r.meets) ? tone('Meets its targets', 'good') : [tone('Misses', 'bad'), `: ${r.why_not || 'no reason recorded'}`])
// After the build, a replay measured the domain again: it meets, it misses where the forecast said it would meet
// (the forecast was wrong), or it still misses as forecast.
const measuredVerdict = (r) => (isTrue(r.measured_meets) ? tone('Meets', 'good') : isTrue(r.meets) ? tone('Forecast wrong', 'bad') : tone('Still misses', 'bad'))
const measuredWords = (r) => (r.measured_p95_ms == null ? '' : [measuredVerdict(r), `: measured ${secs(r.measured_p95_ms)} slowest 5%${r.measured_report_load_ms == null ? '' : `, report about ${secs(r.measured_report_load_ms)}`}`])
const DOMAIN_WHAT = `A domain is a source the package publishes. Each has two targets: how old its data may be (freshness), and a time its slowest 5% of runs, every report tile on its slowest repeat, and every report’s load must stay under (the tail target). The simulator picks the cheapest option that meets every domain’s targets. When none does, it picks the one that misses by least and says what misses. A report’s tiles load together, so its load time is an estimate: the tiles share a few parallel slots and load in waves, each as long as its slowest tile. Cost is the whole option’s a day, shared by its domains, not split between them. ${COST_NOTE} The simulator picks on price; cost.malloy has that price per domain.`
function domainsPage() {
  return [pageHead('Domains', 'Each domain’s targets against what the option the newest simulation picked delivers: how fresh the data is, how slow the slowest runs and reports are, what it costs a day, and where stored tables serve from.'),
    blocks(
      block({
        kicker: 'Each domain against its targets', period: false, allowEmpty: true, reserve: 300, queries: () => [Q.domains],
        what: DOMAIN_WHAT,
        headline: ([rows]) => {
          if (!rows.length) return 'No simulation has scored this package’s domains yet. An improve-latency run does, before it writes a candidate.'
          const met = rows.filter((r) => isTrue(r.meets)).length
          const o = rows[0]
          const pick = isTrue(o.closest) ? `No option meets every target, so the simulator picked the one that misses by least, option “${o.option}”` : `The simulator picked option “${o.option}”, the cheapest that meets them`
          return [b(`${met} of ${plural(rows.length, 'domain')} meet their targets`), `. ${pick}, serving from ${o.serving || 'an unrecorded place'}. Its cost to the warehouse: ${costWords(o)}.`]
        },
        draw: ([rows], body) => {
          if (!rows.length) return put(body, state('No simulation has scored this package’s domains yet.'))
          put(body,
            h('p', { text: `From the simulation of ${when(rows[0].simulated_at)} (${rows[0].simulation_id}).` }),
            plainTable(rows, [{ label: 'Domain', cell: (r) => r.domain }, { label: 'Meets?', cell: meetsWords }, { label: 'Freshness: target, then delivered', cell: freshWords },
              { label: 'Slowest 5% of runs', cell: tailWords }, { label: 'Slowest report', cell: reportWords }, { label: 'Cost a day (the whole option)', cell: costWords },
              { label: 'Serves from', cell: (r) => r.serving ?? '' }, { label: 'After the build', optional: true, cell: measuredWords }]))
        },
      }),
      block({
        kicker: 'Every option, per domain', period: false, allowEmpty: true, reserve: 260, queries: () => [Q.domainOptions], headline: null,
        what: 'Every option the newest simulation scored, and what each would deliver per domain. The picked option is marked. An option that misses one domain’s target is not picked, however cheap.',
        draw: ([rows], body) => (rows.length ? put(body, plainTable(rows, [{ label: 'Domain', cell: (r) => r.domain }, { label: 'Option', cell: (r) => (isTrue(r.chosen) ? [r.option, ' ', tone('picked', 'good')] : r.option) },
          { label: 'Slowest 5%', cell: (r) => secs(r.p95_ms) ?? '', num: true }, { label: 'Report load (estimate)', cell: (r) => secs(r.report_load_ms) ?? '', num: true }, { label: 'Refreshed every', cell: (r) => (r.staleness_hours == null ? 'live' : `${r.staleness_hours} h`) },
          { label: 'Cost a day', cell: costWords }, { label: 'Meets?', cell: meetsWords }], { limit: 40 })) : hide(body)),
      }),
    ),
  ]
}

// ---- Glossary ----
const glossaryPage = () => [pageHead('Glossary', 'Every word this app uses, in one place. The workflows use the same words (eval-loop/workflows/concepts.md).'),
  h('dl', { class: 'glossary' }, GLOSSARY.map((g) => h('div', {}, h('dt', { text: g.term }), h('dd', { text: g.plain }))))]

// ---- Start ----
// An entity is a thing with a page. Its filter's values are given empty, so the kit asks the model for nothing at
// load; an id from the address reaches a query only as an escaped literal.
const ENTITIES = { run: ['workflow_run_id', 'Run', runName], measurement: ['run_id', 'Measurement', measurementName], answer: ['answer_key', 'Answer', answerName], question: ['qid', 'Question', questionText],
  candidate: ['candidate_id', 'Candidate', candidateName], query: ['query_id', 'Query', (id) => `Query ${id}`], option: ['option_key', 'Option', (id) => `Option ${optionName(id)}`] }
// The app starts at once: nothing is asked of the model before the first page is drawn. The names every page uses
// are one query, sent beside the page's first ones. With no target in the address, one query first asks which
// targets there are, and the page opens on the most recently run one.
function start() {
  if (!TARGET) {
    Publisher.query(MODEL, Q.targets).then((rows) => {
      const first = (rows || []).map((r) => r.target).find(Boolean)
      if (first) location.replace(targetHref(first) + location.hash.replace(/^#\/?/, ''))
      else draw()
    }, draw)
    return
  }
  draw()
}
function draw() {
  const page = (id, title, render, more = {}) => ({ id, title, render, period: false, filters: false, ...more })
  dataApp({
    title: 'Optimize history', sub: TARGET, theme: 'terminal', model: MODEL, source: 'workflows', date: null, recordNoun: 'runs', metrics: {},
    filters: Object.entries(ENTITIES).map(([key, [field, label]]) => ({ key, field, label, hidden: true, values: [] })),
    entities: Object.fromEntries(Object.entries(ENTITIES).map(([key, [field, label, name]]) => [key, { field, label, name }])),
    defaults: { period: 'all', compare: 'none' },
    glossary: GLOSSARY.map((g) => ({ term: g.term, match: [g.term.toLowerCase(), ...(g.match || [])], plain: g.plain })),
    sources: { history: { name: 'Optimize history', by: 'The optimize workflows', what: 'What each workflow run recorded with record.py, in this environment’s storage, read through this package’s history.malloy.' } },
    pages: [
      page('overview', 'Overview', overview), page('use', 'What people use', usePage), page('runs', 'Runs', runsPage, { lists: 'run' }), page('set', 'The set', setPage), page('questions', 'Questions', questionsPage, { lists: 'question' }),
      page('candidates', 'Candidates', candidatesPage, { lists: 'candidate' }), page('latency', 'Latency', latencyPage, { lists: 'query' }), page('domains', 'Domains', domainsPage), page('glossary', 'Glossary', glossaryPage),
      page('run', 'Run', runPage, { entity: 'run' }), page('measurement', 'Measurement', measurementPage, { entity: 'measurement' }), page('answer', 'Answer', answerPage, { entity: 'answer' }),
      page('question', 'Question', questionPage, { entity: 'question' }), page('candidate', 'Candidate', candidatePage, { entity: 'candidate' }), page('query', 'Query', queryPage, { entity: 'query' }),
      page('option', 'Option', optionPage, { entity: 'option' }),
    ],
    footer: 'Times are UTC. Readable by modelers only: this app shows every answer key.',
  })
  drawTheRest()
}

// The kit draws a block only as it nears the screen (kit/blocks.js), which is right for a dashboard but left a page
// here saying Loading below the fold on a first visit, and kept ?check=1 waiting a minute for blocks nobody scrolled
// to. These pages are read whole, by a person or by an agent reading the text. So once every block that started has
// drawn, the rest start too, through the kit's own queue of four queries at a time; the page in view still goes first.
function drawTheRest() {
  const main = document.querySelector('#main')
  if (!main) return requestAnimationFrame(drawTheRest)
  let timer = null
  const later = () => { clearTimeout(timer); timer = setTimeout(tick, 150) }
  function tick() {
    const all = [...main.querySelectorAll('.block')]
    if (all.some((c) => c.__loaded && !c.dataset.loaded && !c.querySelector('.state--error'))) return later()
    for (const c of all) {
      if (!c.__load || c.__loaded) continue
      const load = c.__load
      c.__load = () => {} // the kit's observer calls it once more when the block scrolls in: drawn already
      load()
    }
  }
  new MutationObserver(later).observe(main, { childList: true })
  later()
}
start()

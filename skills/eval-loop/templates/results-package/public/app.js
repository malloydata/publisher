// The pages. Each asks only the published sources of index.malloy, in an order that ends on a unique key, so the same
// rows always draw the same page. Goldens are shown: this package is for the people who optimize, and is never served
// to an agent that is being measured.
//
//   #/                               Overview: search then answers, before and now; what waits for a person; each change
//   #/set                            the questions, their goldens and who approved them
//   #/run/<run>                      one run: its score on each model, and each question on each model
//   #/question/<id>/<run>/<model>    one question: its golden, and each try with its searches, verdict and transcript
//   #/change/<run>/<n>               one change: what it changed, gained and lost, and why it was kept or dropped
//   #/latency                        each query's time, data read and cost: before, predicted, measured
// ?target=<package> in the address chooses the package; with none, the one with the newest run.
import { ask, bytes, code, compares, count, day, facts, failed, h, json, lit, long, ms, numbers, picker, percent, plural, section, share, sum,
  table, tag, text, usd, when, worstFirst } from './lib.js'

// ---- the queries

const RUNS = `run: runs -> {
  select: run_id, kind, loop, target, status, stop_reason, started_at, run_minutes, base_model_version, final_model_version,
    set_version, answerer, judge, search_mode, server_version, loop_version, query_ids, served_version, usd_per_tib, usd_per_compute_hour, is_newest_finished, goldens_to_approve
  order_by: started_at desc, run_id }`
const SCORES = 'run: question_results -> score_by_run'
const SEARCHES = 'run: searches -> search_positions_by_run'
const CHANGES = `run: changes -> {
  select: is_proposal, run_id, candidate_n, target, run_started_at, kind, stage, title, result, gained, lost, holdout_lost, base_model_version, model_version, table_source,
    stored_bytes, build_bytes, est_build_usd, refreshes_per_day, est_usd_per_day_saved, predicted_query_count, predicted_faster_count, is_best_proposed, measured_query_count, answered_query_count, predicted_ms_saved_per_day, decided_in_run, decided_by, decided_at,
    reason, written_reason, table_spec
  order_by: run_started_at desc, run_id, candidate_n desc }`
const rowsOf = (source, where, fields, order) => `run: ${source} -> { where: ${where}; select: ${fields}; order_by: ${order} }`
const inTarget = (t) => `target = ${lit(t)}`
const ofTry = (run, model, q) => `run_id = ${lit(run)}, model_version = ${lit(model)}, question_id = ${lit(q)}`
/** The text of one change. Only its own page reads it, and it is the longest thing here. */
const diffOf = (c) => rowsOf('changes', `run_id = ${lit(c.run_id)}, candidate_n = ${Number(c.candidate_n)}`, 'candidate_n, diff', 'candidate_n')
const goldenOf = (q) => rowsOf('goldens', `question_id = ${lit(q)}, is_current`, `question_id, version, golden_value, golden_query,
  scoring_notes, needs, status, approved_by, approved_at`, 'version desc')
const queryChangesOf = (c) => rowsOf('query_changes', `run_id = ${lit(c.run_id)}, candidate_n = ${Number(c.candidate_n)}`, `query_id, query_text, runs_per_day, base_ms,
  predicted_ms, candidate_ms, base_bytes, predicted_bytes, candidate_bytes, est_base_usd, est_predicted_usd, est_candidate_usd,
  est_base_compute_usd, est_predicted_compute_usd, est_candidate_compute_usd, same_rows, move, base_at_least_ms, answers_only_with_change, calls_with_change, failed_calls_with_change, error_before, error_with_change, is_predicted_faster`, 'query_id')
const timingsOf = (where) => `run: query_timings -> { where: ${where}; group_by: model_version, query_id, query_text, runs_per_day
  aggregate: median_ms, median_bytes, median_est_usd, median_est_compute_usd, timing_count, failed_count, an_error, stored_table_count, answering_table; order_by: median_ms desc, query_id, model_version }`

// ---- words

const KIND = { measure_quality: 'Measure quality', improve_quality: 'Improve quality', measure_latency: 'Measure latency', improve_latency: 'Improve latency' }
const STATUS = { running: 'still going', ended: 'finished', waiting_for_person: 'waiting for a person', failed: 'failed' }
const RESULT = { waits: 'waits for a person', undecided: 'not decided yet' }
const MOVE = { same: 'no change', not_compared: 'not compared', noisy: 'too noisy to tell', not_measured: 'not measured yet' }
const SEARCHED = { found: 'found every field', sometimes: 'found them on some tries', missed: 'did not find them all', 'no field named': 'not measured: the golden names no field to look for', 'search failed': 'not measured: a search failed, or was ranked in another way than the others', 'no search': 'not measured: the agent sent no search' }
/** The questions a search score leaves out, counted by why. */
const NOT_SEARCHED = { no_field_named_count: 'the golden names no field to look for', search_failed_count: 'a search failed, or was ranked in another way than the others', no_search_count: 'the agent sent no search' }
const leftOut = (score) => Object.entries(NOT_SEARCHED).filter(([k]) => score?.[k]).map(([k, why]) => ` ${plural(score[k], 'question')} not measured: ${why}.`).join('')
const TRY = { cut_off: 'cut off before it answered', error: 'failed', not_counted: 'not counted: it used something it may not', ok: 'not judged yet' }
const WHO = { script: 'the keep rule', agent: 'the agent', person: 'a person' }
const ORIGIN = { log: 'the logs', person: 'a person', import: 'an import' }
const GOOD = ['kept', 'right', 'gained', 'faster', 'approved'], BAD = ['wrong', 'lost', 'slower', 'failed']
const PLAIN = ['dropped', 'proposed', 'same', 'not_compared', 'ended', 'retired']
/** A stored word as a coloured tag, in plain words. */
const word = (v, words = {}) => v != null && tag(words[v] ?? v, GOOD.includes(v) ? 'good' : BAD.includes(v) ? 'bad' : PLAIN.includes(v) ? '' : 'watch')

const href = (...parts) => `#/${parts.map((p) => encodeURIComponent(p)).join('/')}`
const link = (label, ...parts) => h('a', { href: href(...parts) }, label)
const runName = (r) => `${KIND[r.kind] || r.kind}, ${when(r.started_at)}`
const version = (v) => v?.slice(0, 12)
/** A title cut to a line or so for a list. The change's own page has all of it. */
const brief = (s) => (s?.length > 90 ? `${s.slice(0, 88).replace(/\s+\S*$/, '')} ...` : s)
const queryName = (r) => r.query_text?.replace(/^run:\s*/, '') ?? r.query_id
const namesOf = (rows) => new Map(rows.map((q) => [q.query_id, `"${brief(queryName(q))}"`]))
const namedIn = (said, rows) => { const names = namesOf(rows); return said.replace(/\bq[0-9a-f]{10}\b/g, (id) => names.get(id) ?? id) }
/** The loop's reason, cut after a sentence when it is long. It names queries by id: rows that hold their text turn the ids
 *  into it, and a list of three or more, or one with no text at hand, is counted. */
function reasonOf(said, rows = []) {
  if (!said) return ''
  const names = namesOf(rows), all = namedIn(said, rows)
  const parts = said.replace(/(queries): q[0-9a-f]{10}(, q[0-9a-f]{10})*/g, '$1').replace(/\bq[0-9a-f]{10}(, q[0-9a-f]{10})*/g, (list) => { const ids = list.split(', ')
    return ids.length > 2 || ids.some((id) => !names.has(id)) ? plural(ids.length, 'query', 'queries') : ids.map((id) => names.get(id)).join(', ') }).split(/(?<=\.)\s+/)
  let n = 1
  while (n < parts.length && parts.slice(0, n + 1).join(' ').length <= 400) n++
  const start = parts.slice(0, n).join(' ')
  return [start, start !== all && h('details', {}, h('summary', {}, 'Read the whole reason'), h('p', {}, all))]
}

/** What a latency run says when tables would help and none has a place to be stored, or null for any other run. The loop writes one
 *  text: how many would help, why none can be picked, what a person has to do, and each table with its queries and their times. */
function noPlace(run) {
  const said = run?.stop_reason ?? '', [, n] = said.match(/^(\d+) tables? would help, and none can be picked/) ?? []
  if (!n) return null
  const why = said.match(/Not checked by the server: (.+?)(?=\. |: |$)/)?.[1], todo = said.match(/A person has to .*?Then start a new run/)?.[0]
  const list = said.split('The tables: ')[1] ?? ''
  const helped = [...list.matchAll(/(?:^|; )([^;]+?): ((?:q[0-9a-f]{10} \([^)]*\)(?:, )?)+)/g)].flatMap(([, title, queries]) =>
    [...queries.matchAll(/(q[0-9a-f]{10}) \((.*?) now, (.*?) predicted\b/g)].map(([, query_id, now, predicted]) => ({ title, query_id, now, predicted })))
  return { words: `${plural(Number(n), 'table')} would help. None can be picked yet${why ? `, because ${why}` : ''}. ${todo ? `${todo.replaceAll('`', '')}.` : ''}`, helped, more: list.match(/; and (\d+) more/)?.[1], note: said.match(/Then start a new run\. (.+?) The tables: /)?.[1] }
}
/** The tables of such a run, a line for each query one would make faster. */
const helpedTable = ({ helped, more, note }, rows) => helped.length > 0 && [table([
  { h: 'Query', get: (x) => queryLine(rows.find((q) => q.query_id === x.query_id) ?? x) }, { h: 'Table that would help', get: (x) => h('div', { cls: 'tabled' }, x.title) },
  { h: 'Now', n: true, get: (x) => x.now }, { h: 'Predicted', n: true, get: (x) => x.predicted }], helped), (more || note) && h('p', { cls: 'small muted' }, [more && `${plural(Number(more), 'more table')} would help.`, note].filter(Boolean).join(' '))]

const changeLink = (c) => link(brief(c.title) || `Change ${c.candidate_n}`, 'change', c.run_id, c.candidate_n)
const modelName = (r) => (r.side === 'base' ? 'The model it started from' : `Change ${r.candidate_n ?? ''}: ${brief(r.change_title) ?? r.model_version}`)
const whyNot = (r) => r.cause && `${r.cause.toLowerCase().replaceAll('-', ' ')}${r.fix_owner ? ` (${{ model: 'fix the model', set: 'fix the question or golden', agent: 'the agent', engine: 'the engine' }[r.fix_owner] ?? r.fix_owner})` : ''}`
/** What a run's warehouse bills by, and so which of the two costs is shown, with how far to trust it. */
const DATA_READ = 'A cost is an estimate: the data read times the price of reading it. Free tiers and minimum charges are not counted.'
const RUNNING_TIME = 'A cost is rough: the query\'s time times the price of an hour. It takes the query to have had the warehouse to itself, and leaves out idle time, minimum charges and sharing. Use it to compare before with after, not as a bill.'
const costNote = (r) => (r?.usd_per_tib != null ? DATA_READ : r?.usd_per_compute_hour != null ? RUNNING_TIME : 'The run had no price to work from, so no cost is known.')
const buildNote = (r) => (r?.usd_per_tib == null && r?.usd_per_compute_hour != null ? ' This warehouse bills by running time, and how long a build runs is not predicted, so what a build costs and what the table saves are not known.' : '')
const none = (words) => h('p', { cls: 'muted' }, words)
const cmp = (a, b) => (a < b ? -1 : a > b ? 1 : 0)
const byModel = (a, b) => (a.candidate_n ?? 0) - (b.candidate_n ?? 0) || cmp(a.model_version, b.model_version)

// ---- what more than one page reads

const newestOf = (runs, loop) => runs.find((r) => r.loop === loop && r.is_newest_finished)
const answerScore = (rows, run, model) => rows.find((r) => r.run_id === run && r.model_version === model)
/** The search score of one model in one run: the agents' own searches when there are any, else the ones sent again. */
const searchScore = (rows, run, model) => rows.filter((r) => r.run_id === run && r.model_version === model).sort((a, b) => cmp(a.sent_by, b.sent_by))[0]

/** What to compare: the newest finished quality run's model now, and the one before it that it may be compared with. */
function beforeAndNow(runs) {
  const run = newestOf(runs, 'quality')
  if (!run) return null
  const now = [run.run_id, run.final_model_version]
  if (run.final_model_version !== run.base_model_version) return { run, now, was: [run.run_id, run.base_model_version], since: 'before this run' }
  const last = runs.slice(runs.indexOf(run) + 1).find((r) => r.loop === 'quality' && r.final_model_version && ['ended', 'waiting_for_person'].includes(r.status))
  if (!last) return { run, now }
  const pinned = { set_version: 'the questions or goldens', answerer: 'the answering model', judge: 'the judging model', search_mode: 'how search runs', server_version: 'the server' }
  const changed = Object.keys(pinned).filter((k) => last[k] !== run[k]).map((k) => pinned[k])
  if (changed.length) return { run, now, why: `Not compared with the run before it, because these changed: ${changed.join(', ')}.` }
  return { run, now, was: [last.run_id, last.final_model_version], since: 'in the run before' }
}

function headline(now, was) {
  if (!now) return 'The newest quality run has no answers yet'
  const right = `${now.right_count} of ${plural(now.question_count, 'question')} right`
  if (!was || was.question_count !== now.question_count) return right
  const d = now.right_count - was.right_count
  return d > 0 ? `Quality improved: ${right}, up from ${was.right_count}` : d < 0 ? `Quality fell: ${right}, down from ${was.right_count}` : `Quality has not changed: ${right}`
}

function scoreCard(label, now, was, since, key, of, more) {
  // A score over no questions measured nothing: no golden names a field, say.
  if (!now?.[of]) return { label, more, now: 'not measured' }
  const same = was && was[of] === now[of]
  return { label, more, now: `${now[key]} of ${now[of]}`, was: was && `${was[key]} of ${was[of]} ${since}`,
    tone: same ? (now[key] > was[key] ? 'good' : now[key] < was[key] ? 'bad' : '') : '' }
}

/** Search and answers side by side, for each model of a run. */
function scoreTable(search, answers, runs) {
  const models = new Map([...search, ...answers].map((r) => [`${r.run_id}\n${r.model_version}`, r]))
  const rows = [...models.values()].sort((a, b) => cmp(a.run_started_at, b.run_started_at) || cmp(a.run_id, b.run_id) || byModel(a, b))
  if (!rows.length) return none('Nothing has been measured yet.')
  // A run that is still going has judged only some tries of the model it is on: a score out of every question would mislead.
  const going = (r) => runs.some((x) => x.run_id === r.run_id && x.status === 'running') && (r.candidate_n == null ? !rows.some((x) => x.run_id === r.run_id && x.candidate_n != null) : r.change_result === 'undecided')
  const bar = (r, s, key) => (s && going(r) ? h('span', { cls: 'muted' }, `${s[key]} so far`) : s ? share(s[key], s.question_count) : h('span', { cls: 'muted' }, 'not measured'))
  return table([
    { h: 'Model', get: (r) => (r.candidate_n == null ? modelName(r) : changeLink({ ...r, title: modelName(r) })) },
    { h: 'Search', get: (r) => bar(r, searchScore(search, r.run_id, r.model_version), 'found_count') },
    { h: 'Answers', get: (r) => bar(r, answerScore(answers, r.run_id, r.model_version), 'right_count') },
    { h: 'Result', get: (r) => word(r.change_result, RESULT) }], rows)
}

/** Each run on one line: its scores on the model it started from and on the one it ended on, and what became of its changes. */
function runTable(runs, scores, changes) {
  const fromTo = (r, key, of) => {
    if (r.loop !== 'quality') return ''
    const [was, now] = [r.base_model_version, r.final_model_version].map((m) => m && answerScore(scores, r.run_id, m))
    if (!(was?.[of] || now?.[of])) return h('span', { cls: 'muted' }, 'not measured')
    if (!was) return `${now[key]} of ${now[of]}`
    return !now || r.base_model_version === r.final_model_version ? `${was[key]} of ${was[of]}${r.status === 'running' ? ' so far' : ''}` : `${was[key]} to ${now[key]}, of ${now[of]}`
  }
  const counted = (r, from) => ['kept', 'dropped', 'waits', 'undecided', 'proposed'].map((x) => [changes.filter((c) => c[from] === r.run_id && c.result === x).length, { waits: 'waiting', undecided: 'not decided' }[x] ?? x]).filter(([n]) => n).map((x) => x.join(' ')).join(', ')
  const measured = (r) => { const list = changes.filter((c) => c.decided_in_run === r.run_id && c.run_id !== r.run_id); return list.length > 0 && `measured change ${list.map((c) => c.candidate_n).join(', ')}: ${counted(r, 'decided_in_run')}` }
  return table([
    { h: 'Run', get: (r) => [link(runName(r), 'run', r.run_id), r.loop === 'quality' && h('div', { cls: 'small muted' }, [r.search_mode && `${r.search_mode} search`, r.answerer && `answered by ${r.answerer}`].filter(Boolean).join(', '))] },
    { h: 'Search', get: (r) => fromTo(r, 'searched_right_count', 'search_known_count') },
    { h: 'Answers', get: (r) => fromTo(r, 'right_count', 'question_count') },
    { h: 'Changes', get: (r) => [counted(r, 'run_id'), measured(r)].filter(Boolean).join('; ') || 'none' }, { h: 'Status', get: (r) => word(r.status, STATUS) }], runs)
}

/** How high in the results the needed fields came back, for each model. */
const positions = (load, name = (r) => (r.candidate_n == null ? modelName(r) : changeLink({ ...r, title: modelName(r) }))) => section('How high the needed fields came back', 'Search returns a list, best first. An agent reads the top of it most.', load, (all) => { const rows = all.filter((r) => searchScore(all, r.run_id, r.model_version) === r && (r.share_at_top != null || r.median_position != null)); return rows.length ? table([
  { h: 'Model', get: name },
  { h: 'First', n: true, get: (r) => percent(r.share_at_top) }, { h: 'In the top five', n: true, get: (r) => percent(r.share_in_top_5) },
  { h: 'Middle position', n: true, get: (r) => r.median_position ?? 'not known' },
  { h: 'Place not known', n: true, get: (r) => percent(r.share_position_unknown) }], rows) : none(!all.length ? 'No search was saved.' : sum(all, (r) => r.failed_searches) ? `Not measured: for ${plural(sum(all, (r) => r.failed_searches), 'search', 'searches')}, the search failed, or was ranked in another way than the others. No other search here was for a golden that names a field.` : 'Not measured: no golden here names a field to look for.') })

const changeTable = (list) => (list.length ? table([
  { h: 'Change', get: changeLink },
  { h: 'What it is', get: (c) => (c.kind === 'table' ? 'a stored table' : `an edit, decided on ${c.stage === 'search' ? 'search' : 'answers'}`) },
  { h: 'Result', get: (c) => word(c.result, RESULT) },
  { h: 'Better', n: true, get: (c) => c.gained ?? '' }, { h: 'Worse', n: true, get: (c) => [c.lost ?? '', c.holdout_lost > 0 && `, and ${c.holdout_lost} held out`] },
  { h: 'Run', get: (c) => link(when(c.run_started_at), 'run', c.run_id) }], list) : none('No change has been proposed yet.'))

/** A closed line that asks for its rows only when it is opened, once. */
function later(label, load, draw, cls) {
  const open = (e) => { if (e.target.open && e.target.children.length === 1) e.target.append(section(null, null, load, draw)) }
  return h('details', { ontoggle: open }, h('summary', { cls }, label))
}

/** The tries judged right, and how many got no verdict. */
const triesRight = (x) => [x.tries_scored > 0 && `${x.tries_right} of ${x.tries_scored}`, x.tries_asked > x.tries_scored && `${x.tries_asked - x.tries_scored} not scored`].filter(Boolean).join(', ')

/** Rows behind a closed line that counts them. */
const folded = (rows, words, list) => rows.length > 0 && h('details', {}, h('summary', {}, words(rows.length)), list(rows))

// ---- Overview

async function overview(page, { target, runs }) {
  const mine = (query) => ask(query).then((rows) => rows.filter((r) => r.target === target && r.is_proposal !== false))
  const scores = () => mine(SCORES)
  const pair = beforeAndNow(runs)
  const title = h('h1', {}, pair ? 'Did quality improve?' : 'No quality run has finished yet')
  page.append(title, ...runs.filter((r) => r.status === 'running').map((r) => h('p', { cls: 'note' }, link(runName(r), 'run', r.run_id), ` is still going.${pair ? ' The headline and the two numbers under it are from the last finished run.' : ''}`)))
  if (pair) {
    page.append(section(null, null, scores, (rows) => {
      const [now, was] = [pair.now, pair.was].map((at) => at && answerScore(rows, ...at))
      title.textContent = headline(now, was)
      return [numbers([
        scoreCard('1. Search returned every needed field', now, was, pair.since, 'searched_right_count', 'search_known_count', `Questions, on every try. Checked first: a right answer needs the right fields.${leftOut(now)}`),
        scoreCard('2. The agent answered right', now, was, pair.since, 'right_count', 'question_count', `Questions, on every try.${now?.not_fully_scored_count ? ` ${plural(now.not_fully_scored_count, 'question')} not scored on every try.` : ''}`)]),
      h('p', { cls: 'small' }, 'From ', link(runName(pair.run), 'run', pair.run.run_id), '. ', pair.why)]
    }))
  }
  page.append(
    section('Waiting for a person', null, () => Promise.all([mine(CHANGES), ask(rowsOf('question_results', `${inTarget(target)}, golden_waits`, 'question_id, question_text, run_id, model_version, tries_doubted_current, tries_scored', 'question_id'))]), ([changes, doubted]) => {
      const held = changes.filter((c) => c.result === 'waits')
      const list = runs.filter((r) => r.status === 'waiting_for_person' && !held.some((c) => c.run_id === r.run_id)).map((r) => [link(runName(r), 'run', r.run_id), ': ', reasonOf(r.stop_reason) || 'waiting'])
      const speed = newestOf(runs, 'latency'), homeless = speed?.status === 'ended' && noPlace(speed)
      if (homeless) list.push([link(runName(speed), 'run', speed.run_id), ': ', homeless.words])
      if (runs[0].goldens_to_approve) list.push([link(`${plural(runs[0].goldens_to_approve, 'golden')} to approve`, 'set')])
      for (const q of doubted) list.push([link(q.question_text || q.question_id, 'question', q.question_id, q.run_id, q.model_version), ` The judge doubted its golden on ${q.tries_doubted_current} of ${plural(q.tries_scored, 'try', 'tries')}. Is the golden right?`])
      const going = (c) => runs.some((r) => r.run_id === c.run_id && r.status === 'running')
      // A change that needs a business meaning has the same words as title and reason. What to decide is in the written reason.
      for (const c of held) list.push([changeLink(c), ', in ', link(when(c.run_started_at), 'run', c.run_id), ': waits for your decision. ', reasonOf((c.kind === 'table' && runs.find((r) => r.run_id === c.run_id && r.status === 'waiting_for_person')?.stop_reason) || (c.reason === c.title && c.written_reason) || c.reason)])
      for (const c of changes) {
        if (c.result === 'undecided' && !going(c)) list.push([changeLink(c), ': not decided'])
      }
      return list.length ? h('ul', { cls: 'plain' }, list.map((x) => h('li', {}, x))) : none('Nothing.')
    }),
    section('Each run', 'Newest first. Questions right on every try, on the model the run started from and on the one it ended on. Open a run for the score of each change.', () => Promise.all([scores(), mine(CHANGES)]), ([rows, changes]) => runTable(runs, rows, changes)),
    section('Changes', 'Newest first. An edit changes the model. A stored table makes queries faster.', () => mine(CHANGES), changeTable))
}

// ---- Set

async function set(page, { target }) {
  const title = h('h1', {}, 'The questions and their goldens')
  page.append(title, h('p', { cls: 'lead' }, 'A golden is the right answer to a question. A person approves it, and only then is an answer scored against it.'),
    section('Questions', 'The ones that need attention first. Working questions are used to improve the model. Holdout ones are kept back, to check that an improvement is real.', () => Promise.all([
      ask(rowsOf('questions', inTarget(target), 'question_id, question_text, split, status, origin, times_asked, golden_status, golden_approved_by, golden_approved_at', 'question_id')),
      ask(rowsOf('question_results', `${inTarget(target)}, is_now`, 'question_id, result, run_id, model_version, tries_scored, tries_doubted_current', 'question_id'))]),
    ([questions, results]) => {
      if (!questions.length) return none('This package has no questions yet.')
      const now = new Map(results.map((r) => [r.question_id, r]))
      const used = questions.filter((q) => q.status !== 'retired'), approved = used.filter((q) => q.golden_status === 'approved').length
      const doubted = (q) => now.get(q.question_id)?.tries_doubted_current > 0, check = used.filter(doubted).length
      title.textContent = [plural(used.length, 'question'), approved < used.length ? `${approved} with an approved golden` : !check && 'every golden approved', check > 0 && `${plural(check, 'golden')} to check`].filter(Boolean).join(', ')
      const list = (some) => table([
        { h: 'Question', get: (q) => { const r = now.get(q.question_id)
          return [link(q.question_text || q.question_id, 'question', q.question_id, ...(r ? [r.run_id, r.model_version] : [])),
            (q.golden_status === 'proposed' || doubted(q)) && later('Show the golden', () => ask(goldenOf(q.question_id)), ([g]) => goldenBody(g), 'small')] } },
        { h: 'Part', get: (q) => (q.status === 'retired' ? 'retired' : q.split) },
        { h: 'Came from', get: (q) => [ORIGIN[q.origin] ?? q.origin, q.times_asked != null && `, asked ${plural(q.times_asked, 'time')}`] },
        { h: 'Golden', get: (q) => (doubted(q) ? tag(`${q.golden_status}, doubted by the judge on ${now.get(q.question_id).tries_doubted_current} of ${plural(now.get(q.question_id).tries_scored, 'try', 'tries')}`, 'watch') : word(q.golden_status ?? 'none')) },
        { h: 'Approved by', get: (q) => q.golden_approved_by && `${q.golden_approved_by}, ${day(q.golden_approved_at)}` },
        { h: 'Now', get: (q) => word(now.get(q.question_id)?.result) || 'not measured' }], some)
      // What a person may have to act on: a golden the judge doubts or nobody approved, or a question that is not right now. The rest is counted.
      const right = (q) => now.get(q.question_id)?.result === 'right', act = used.filter((q) => doubted(q) || q.golden_status !== 'approved' || (now.has(q.question_id) && !right(q))).sort((a, b) => doubted(b) - doubted(a)), fine = used.filter((q) => !act.includes(q))
      return [act.length ? list(act) : h('p', {}, 'No question needs attention: every golden is approved, the judge doubts none, and no measured question is wrong or flaky.'),
        folded(fine.filter(right), (n) => `${plural(n, 'question')} answered right, golden approved`, list), folded(fine.filter((q) => !right(q)), (n) => `${plural(n, 'question')} not measured yet, golden approved`, list),
        folded(questions.filter((q) => q.status === 'retired'), (n) => `${plural(n, 'retired question')}`, list)]
    }))
}

const labelled = (label, value) => value && [h('p', { cls: 'label' }, label), value]
/** What counts as right, in words. The loop stores it as JSON, with the parts below; anything else is shown as it is. */
function scoring(notes) {
  const n = json(notes)
  if (!n || typeof n !== 'object') return text(notes)
  const r = n.rubric && typeof n.rubric === 'object' ? n.rubric : { notes: n.rubric }, value = (v) => (v == null ? '' : `: ${typeof v === 'string' ? v : JSON.stringify(v)}`)
  const must = r.mustState ?? n.mustState
  const lines = [must && `The answer must state ${typeof must === 'string' ? must : JSON.stringify(must)}.`, r.notes,
    ...(r.readings ?? []).map((x) => `Right: ${x.reading ?? 'the answer'}${value(x.value)}`), ...(r.traps ?? []).map((x) => `Wrong: ${x.name ?? 'a trap'}${value(x.value)}${x.why ? `. ${x.why}` : ''}`)]
  return [text(lines.filter(Boolean).join('\n')), h('details', {}, h('summary', { cls: 'small' }, 'As it is stored'), code(JSON.stringify(n, null, 2)))]
}
/** The fields a right answer reads. The first set is the usual one; any other does as well. */
function fields(needs) {
  const ways = needs.split('|').map((w) => w.trim()).filter(Boolean)
  return [text(ways[0]), ways.length > 1 && h('details', {}, h('summary', { cls: 'small' }, `Or any of ${plural(ways.length - 1, 'other set')}`), text(ways.slice(1).join('\n')))]
}
const goldenBody = (g) => [labelled('The right answer', g.golden_value && g.golden_value !== 'null' && long(g.golden_value, text)), labelled('What counts as right', g.scoring_notes && scoring(g.scoring_notes)),
  labelled('The query that gives it', g.golden_query && code(g.golden_query)), labelled('The fields it needs', g.needs && fields(g.needs))]

// ---- Run

async function run(page, { target, runs }, id) {
  const r = id ? runs.find((x) => x.run_id === id) : runs[0]
  page.append(picker('Run', runs.map((x) => [href('run', x.run_id), `${when(x.started_at)}: ${KIND[x.kind] || x.kind}`]), r && href('run', r.run_id)))
  if (!r) return page.append(h('h1', {}, 'Runs'), none(`There is no run ${id} for ${target}.`))
  const why = h('div', { cls: 'lead' }), say = (rows) => why.replaceChildren(...[word(r.status, STATUS), ' ', reasonOf(r.stop_reason, rows)].flat(9).filter(Boolean))
  say()
  page.append(h('h1', {}, runName(r)), why,
    ...(r.status === 'running' ? [h('p', { cls: 'note' }, 'This run is still going. What it has saved so far is below, and may be part of a measurement.')] : []),
    facts([['Started', when(r.started_at)], ['Took', r.run_minutes == null ? null : `${Math.round(r.run_minutes)} min`], ['Started from model', version(r.base_model_version)], ['Ended on model', version(r.final_model_version)],
      ['Answered by', r.answerer], ['Judged by', r.judge], ['Search', r.search_mode], ['Server', r.server_version], ['Published version timed', r.served_version], ['Loop', version(r.loop_version)],
      ['Price', r.loop !== 'latency' ? null : r.usd_per_tib != null ? `${usd(r.usd_per_tib)} per TiB read` : r.usd_per_compute_hour != null ? `${usd(r.usd_per_compute_hour)} an hour of running` : 'not known']]))
  if (r.loop === 'latency') {
    page.append(section('Queries', ['Queries that failed come first, then the slowest. A time is the middle of 3 tries. ', costNote(r)], () => ask(timingsOf(`run_id = ${lit(r.run_id)}`)), (rows) => { say(rows); return [timings(rows, r), notTimed(r, rows)] }))
  } else {
    const searched = () => ask(SEARCHES).then((rows) => rows.filter((x) => x.run_id === r.run_id))
    // Each model with its score, and under it its questions: one query for the two tables.
    const models = () => ask(`run: question_results -> { where: run_id = ${lit(r.run_id)}; group_by: run_started_at, run_id, side, candidate_n, change_title, change_result, model_version
      aggregate: right_count, question_count; order_by: side, candidate_n, model_version
      nest: questions is { select: question_id, question_text, split, result, search_result, tries_asked, tries_right, tries_scored, cause, fix_owner; order_by: question_id } }`)
    page.append(
      section('Score', 'Search: every needed field came back, on every try. Answers: right on every try.', () => Promise.all([searched(), models()]), ([s, a]) => scoreTable(s, a, runs)),
      section('Each question', 'Tries right, of the tries judged, on each model. The ones that were ever not right come first. Open one to read its tries.', () => models().then((all) => all.flatMap(({ questions, ...m }) => questions.map((q) => ({ ...m, ...q }))).sort((a, b) => cmp(a.question_id, b.question_id))), questionGrid(r)),
      positions(searched),
      later('What the run cost', () => ask(`run: tries -> { where: run_id = ${lit(r.run_id)}; aggregate: try_count, unscored_tries, answer_usd, judge_usd, total_usd, avg_seconds }`), ([c]) => (c?.try_count
        ? facts([['Tries', count(c.try_count)], ['With no verdict', c.unscored_tries || null], ['Answering', usd(c.answer_usd)], ['Judging', usd(c.judge_usd)], ['Together', usd(c.total_usd)], ['Average try', c.avg_seconds == null ? null : ms(c.avg_seconds * 1000)]])
        : none('No question has been asked yet.'))))
  }
  page.append(section('Changes it proposed or decided', null, () => ask(CHANGES).then((all) => all.filter((c) => c.run_id === r.run_id || c.decided_in_run === r.run_id)), (list) => [changeTable(list.filter((c) => c.is_proposal)),
    // Where the agent found no edit to make, its reason is worth reading, and it is not a change.
    list.filter((c) => !c.is_proposal && c.written_reason).map((c) => h('p', {}, `No edit was found to make on ${c.stage === 'search' ? 'search' : 'answers'}. In the agent's words: ${c.written_reason}`))]))
}

const questionGrid = (r) => (rows) => {
  if (!rows.length) return none('No answer has been saved yet.')
  const models = [...new Map(rows.map((x) => [x.model_version, x])).values()].sort(byModel)
  const questions = [...new Map(rows.map((x) => [x.question_id, x])).values()]
  const cell = (q, m) => rows.find((x) => x.question_id === q.question_id && x.model_version === m.model_version)
  const list = (some) => table([{ h: 'Question', get: (q) => q.question_text || q.question_id }, { h: 'Part', get: (q) => q.split },
    ...models.map((m) => ({ h: m.side === 'base' ? 'Before' : `Change ${m.candidate_n ?? ''}`, get: (q) => {
      const x = cell(q, m)
      return x && link(word(x.result, { [x.result]: triesRight(x) }), 'question', q.question_id, r.run_id, m.model_version)
    } })),
    { h: 'Why it was last not right', get: (q) => whyNot(models.map((m) => cell(q, m)).filter((x) => x?.cause).at(-1) ?? {}) }], some)
  const steady = questions.filter((q) => models.every((m) => (cell(q, m)?.result ?? 'right') === 'right')), others = questions.filter((q) => !steady.includes(q))
  return [others.length > 0 && list(others), folded(steady, (n) => (others.length ? `${plural(n, 'question')} right every time` : `All ${plural(n, 'question')} right every time`), list)]
}

/** The queries the run pinned to time and has no time for. */
function notTimed(r, rows) {
  const left = (json(r.query_ids) ?? []).filter((q) => !rows.some((x) => x.query_id === q))
  return left.length > 0 && h('p', { cls: 'note' }, `The run set out to time ${plural(json(r.query_ids).length, 'query', 'queries')}. ${left.length} not timed: ${left.join(', ')}.`)
}

/** What answered a query: the database, or a stored table by what it holds. */
function answeredBy(q) {
  if (q.median_ms == null) return ''
  if (!q.stored_table_count) return 'the database'
  const t = json(q.answering_table) ?? {}, some = q.stored_table_count + q.failed_count < q.timing_count && ', on some runs'
  return ['a stored table', t.source && ` of ${t.source}`, t.grain?.length > 0 && ` by ${t.grain.join(', ')}`, some]
}

/** A query on one line, cut to fit. Opened, it has its full text and what the line had no room for. */
const queryLine = (q, ...more) => h('details', { cls: 'query' }, h('summary', {}, h('code', {}, queryName(q).replace(/\s+/g, ' '))),
  code(q.query_text || q.query_id), [q.runs_per_day != null && `${plural(q.runs_per_day, 'run')} a day`, ...more].filter(Boolean).map((x) => h('p', { cls: 'small muted' }, x)))
const TOP = 10
/** Why a timing failed, as the run saved it: the server's own message when it sent one, without the address, cut to a line. */
function errorOf(said) {
  if (!said) return null
  const cut = said.match(/"message"\s*:\s*"((?:[^"\\]|\\.)*)/)?.[1]
  const message = json(said.replace(/^HTTP \d+: /, ''))?.message ?? (cut && (json(`"${cut}"`) ?? cut.replaceAll('\\"', '"')))
  return brief((message ?? said).replace(/: https?:\/\/.*$/s, '').replace(/^Query execution failed: /, ''))
}
const failure = (said) => [tag('failed', 'bad'), said && h('div', { cls: 'small muted' }, errorOf(said))]

/** Each query a run timed, failed ones first and then the slowest: ten, and the rest behind a line. The run after a publish times both versions, so
 *  a query has a time before and a time now, with the new table: the version that run started from is the one now. */
function timings(rows, r) {
  if (!rows.length) return none('No query has been timed yet.')
  const both = new Set(rows.map((x) => x.model_version)).size > 1, byId = new Map()
  for (const x of rows) byId.set(x.query_id, { ...byId.get(x.query_id), query_id: x.query_id, [both && x.model_version !== r.base_model_version ? 'was' : 'now']: x })
  const slower = (q) => Math.max(q.was?.median_ms ?? 0, q.now?.median_ms ?? 0)
  const list = worstFirst([...byId.values()], (q) => [q.was, q.now].some((x) => x?.failed_count > 0), slower)
  const time = (x) => (x ? ms(x.median_ms) ?? (x.failed_count ? failure(x.an_error) : 'not timed') : 'not timed'), of = (q) => q.now ?? q.was, known = (f) => rows.some((x) => f(x) != null)
  const cost = (x) => x.median_est_usd ?? x.median_est_compute_usd, failures = (q) => [q.was, q.now].filter((x) => x?.failed_count).map((x) => `${x.failed_count} of ${x.timing_count}`).join(', ')
  const cols = [{ h: 'Query', get: (q) => queryLine(of(q), ['Answered by ', answeredBy(of(q)) || (of(q).failed_count ? 'nothing: it failed' : 'the warehouse\'s cache, so it was not timed')], both && q.was && q.now && known((x) => x.median_bytes) && `Data read: ${bytes(q.was.median_bytes) ?? 'not known'} before, ${bytes(q.now.median_bytes) ?? 'not known'} now`) },
    both && { h: 'Before', n: true, get: (q) => time(q.was) }, { h: both ? 'Now' : 'Time', n: true, get: (q) => time(q.now) },
    { h: 'Answered by', get: (q) => (of(q).median_ms == null ? '' : of(q).stored_table_count ? 'a stored table' : 'the database') },
    known((x) => x.median_bytes) && { h: 'Data read', n: true, get: (q) => bytes(of(q).median_bytes) ?? 'not known' },
    known(cost) && { h: 'Est. cost a run', n: true, get: (q) => usd(cost(of(q))) },
    rows.some((x) => x.failed_count) && { h: 'Failed', n: true, get: (q) => failures(q) || 'none' }].filter(Boolean)
  return [table(cols, list.slice(0, TOP)), list.length > TOP && h('details', {}, h('summary', {}, `The other ${plural(list.length - TOP, 'query', 'queries')}, ${failures(list[TOP]) ? 'some of them failed' : slower(list[TOP]) ? `each ${ms(slower(list[TOP]))} or less` : 'not timed'}`), table(cols, list.slice(TOP)))]
}

// ---- Question

async function question(page, { target, runs }, id, runId, model) {
  // The list names the questions. The golden of the one shown is asked for alone: it can be long.
  const all = await ask(rowsOf('questions', `${inTarget(target)}, golden_status is not null`, 'question_id, question_text', 'question_id'))
  const listed = id ? all.find((x) => x.question_id === id) : all[0], q = listed?.question_id ?? id
  const golden = () => ask(goldenOf(q)).then(([g]) => g)
  if (!q) return page.append(h('h1', {}, 'Questions'), none('This package has no questions with a golden yet.'))
  const newest = newestOf(runs, 'quality')
  runId ??= newest?.run_id
  model ??= newest?.final_model_version
  const at = runs.find((r) => r.run_id === runId)
  const history = () => ask(rowsOf('question_results', `question_id = ${lit(q)}, ${inTarget(target)}`, `run_started_at, run_id, model_version, side, candidate_n, change_title,
    result, search_result, tries_asked, tries_right, tries_scored, cause, fix_owner, evidence`, 'run_started_at desc, run_id, candidate_n desc, model_version'))
  page.append(picker('Question', all.map((x) => [href('question', x.question_id), x.question_text || x.question_id]), href('question', q)), h('h1', {}, listed?.question_text ?? q),
    section('Golden', null, golden, (g) => (g ? [h('p', { cls: 'small muted' }, `Version ${g.version}, ${g.status}${g.approved_by ? ` by ${g.approved_by}, ${day(g.approved_at)}` : ''}`), goldenBody(g)] : none('This question has no golden.'))),
    section('Its result each time', 'Newest first. Open one to read its tries below.', history, (rows) => (rows.length ? table([
      { h: 'Model', get: (r) => (r.run_id === runId && r.model_version === model ? h('strong', {}, `${modelName(r)} (shown below)`) : link(modelName(r), 'question', q, r.run_id, r.model_version)) },
      { h: 'Run', get: (r) => link(when(r.run_started_at), 'run', r.run_id) }, { h: 'Search', get: (r) => SEARCHED[r.search_result] },
      { h: 'Answer', get: (r) => [word(r.result), ` ${triesRight(r)}`] },
      { h: 'Why it is not right', get: (r) => [whyNot(r), r.evidence && h('div', { cls: 'small muted' }, r.evidence)] }], rows) : none('It has not been asked yet.'))))
  if (!runId || !model) return
  const where = ofTry(runId, model, q)
  const searches = () => ask(rowsOf('searches', where, 'try_n, search_n, sent_by, targets, returned, found, missing', 'sent_by, try_n, search_n'))
  page.append(section('Each try', `On model ${version(model)}${at ? `, in the run of ${when(at.started_at)}` : ''}.`, async () => {
    const [tries, g] = await Promise.all([ask(rowsOf('tries', where, 'try_n, status, search_outcome, missing_fields, answer_text, final_query, answer_seconds, usd, outcome, judge_reason, golden_doubted, doubt_reason, golden_version, golden_value', 'try_n')), golden()])
    // A try says what its searches came to, so the searches are asked for only when opened, or when they are all there is.
    return [tries, tries.length ? [] : await searches(), g]
  }, ([tries, alone, g]) => {
    if (tries.length) return [...tries.map((t) => tryCard(t, searches, g, `${where}, try_n = ${Number(t.try_n)}`)),
      later('Searches of earlier tries, sent again on this model before any agent answered', searches, (all) => { const again = all.filter((s) => s.sent_by === 'loop'); return again.length ? searchTable(again) : none('None.') })]
    return alone.length ? [none('No agent answered on this model. The searches of earlier tries were sent again, to see what came back.'), searchTable(alone)] : none('No try was saved for this question on this model.')
  }))
}

const SEARCH_CAME_TO = { first_search: 'The first search returned every needed field.', later_search: 'A later search returned every needed field.', never: 'Search never returned every needed field.', no_search: 'The agent sent no search.', no_field_named: 'Not measured: the golden names no field to look for.', search_failed: 'Not measured: a search failed, or was ranked in another way than the others.' }
const tryCard = (t, searches, g, where) => h('article', { cls: 'try' },
  h('div', { cls: 'try__head' }, h('h3', {}, `Try ${t.try_n}`), t.outcome ? word(t.outcome, { not_sure: 'the judge is not sure' }) : tag(TRY[t.status] ?? t.status, 'watch'),
    h('span', { cls: 'small muted' }, [t.answer_seconds != null && ms(t.answer_seconds * 1000), t.usd != null && usd(t.usd)].filter(Boolean).join(', '))),
  labelled("The judge's reason", t.judge_reason && text(t.judge_reason)),
  t.golden_doubted && h('p', { cls: 'note' }, 'The judge doubts the golden. The verdict still stands. ', t.doubt_reason),
  g && t.golden_version != null && t.golden_version !== g.version && labelled(`Judged against version ${t.golden_version} of the golden, which has changed since`, text(t.golden_value ?? 'That version was not kept.')),
  labelled('The answer', t.answer_text ? long(t.answer_text, text) : none('None.')),
  labelled('Its last query', t.final_query && long(t.final_query)),
  labelled('Search', h('p', {}, SEARCH_CAME_TO[t.search_outcome], t.search_outcome !== 'search_failed' && t.missing_fields && [' Still missing: ', h('span', { cls: 'bad' }, t.missing_fields), '.'])),
  t.search_outcome !== 'no_search' && later('What it searched for', searches, (all) => { const mine = all.filter((s) => s.sent_by === 'agent' && s.try_n === t.try_n); return mine.length ? searchTable(mine) : none('No search was saved for this try.') }),
  transcript(where))

const askedFor = (s) => { const all = json(s.targets), list = Array.isArray(all) ? all : all?.search_targets
  return Array.isArray(list) ? list.map((t) => h('div', {}, t.search_text ?? 'everything', t.target_type && h('span', { cls: 'muted' }, ` (${t.target_type})`))) : long(s.targets) }
function cameBack(s) {
  if (s.returned == null) return tag('failed, or ranked another way', 'watch')
  const names = (json(s.returned) ?? []).map((x) => (typeof x === 'string' ? x : [x.source, x.name].filter(Boolean).join('.')))
  const needed = (s.found ?? '').split(/,\s*/), item = (n) => h('li', { cls: needed.includes(n) && 'good' }, n, needed.includes(n) && ' (needed)')
  const list = h('ol', { cls: 'names' }, names.slice(0, 8).map(item))
  return names.length ? [list, names.length > 8 && h('button', { type: 'button', cls: 'small', onclick: (e) => { list.append(...names.slice(8).map(item)); e.target.remove() } }, `Show all ${names.length}`)] : 'nothing'
}
const searchTable = (searches) => table([
  { h: 'Search', get: (s) => (s.sent_by === 'loop' ? `Try ${s.try_n}, search ${s.search_n}` : `Search ${s.search_n}`) }, { h: 'Asked for', get: askedFor }, { h: 'Came back, best first', get: cameBack },
  { h: 'Still missing', get: (s) => (s.missing ? h('span', { cls: 'bad' }, s.missing) : s.returned == null || !searches.some((x) => x.found || x.missing) ? 'not known' : 'nothing') }], searches)

/** The transcript is asked for only when it is opened: one query, for this try alone. */
function transcript(where) {
  const tool = (s) => s.tool?.split('__').at(-1)
  const step = (s) => h('li', {}, h('div', { cls: 'small muted' }, { said: 'The agent said', tool_call: `Called ${tool(s) || 'a tool'}` }[s.kind] ?? `${tool(s) || 'The tool'} returned`, s.is_error && [' ', tag('error', 'bad')]),
    s.kind === 'said' ? long(s.text, text, 2000) : long(s.text))
  return later('Read the transcript', () => ask(rowsOf('transcript_steps', where, 'step_n, kind, tool, is_error, text', 'step_n')),
    (steps) => (steps.length ? h('ol', { cls: 'steps' }, steps.map(step)) : none('No transcript was saved for this try.')))
}

// ---- Change

async function change(page, { target, runs }, runId, n) {
  const list = (await ask(CHANGES)).filter((c) => c.target === target && c.is_proposal)
  const c = runId ? list.find((x) => x.run_id === runId && String(x.candidate_n) === n) : list[0]
  if (list.length) page.append(picker('Change', list.map((x) => [href('change', x.run_id, x.candidate_n), `${when(x.run_started_at)}, change ${x.candidate_n}: ${brief(x.title)}`]), c && href('change', c.run_id, c.candidate_n)))
  if (!c) return page.append(h('h1', {}, 'Changes'), none(list.length ? 'There is no such change.' : 'No change has been proposed yet.'))
  const where = `run_id = ${lit(c.run_id)}, candidate_n = ${Number(c.candidate_n)}`, stored = c.kind === 'table'
  const from = runs.find((r) => r.run_id === c.run_id)
  const next = c.model_version && runs.filter((r) => r.base_model_version === c.model_version && r.started_at > from.started_at).at(-1)
  const tally = (right, of) => (of ? `${right} of ${of}` : '')
  page.append(h('h1', {}, c.title), h('p', { cls: 'lead' }, word(c.result, RESULT), stored ? ' A stored table.' : ' An edit to the model. ',
    !stored && (c.stage === 'search' ? 'It was tested on search alone: did every needed field come back. No agent answered.' : 'It was tested on answers: did the agent get them right.')),
  // A table's reason names queries by id. The rows that hold their text are asked for below in any case.
  section('Why', null, () => (stored ? ask(queryChangesOf(c)).catch(() => []) : []), (rows) => [
    h('div', {}, c.reason ? reasonOf(c.reason, rows) : c.result === 'proposed' ? 'It is only proposed: nobody has picked it, and nothing was built. To act on it, start a run that improves latency. That run asks a person to pick a table.' : c.result === 'undecided' ? 'It has not been decided yet.' : 'No reason was recorded.'),
    c.written_reason && h('p', {}, `In their own words: ${c.written_reason}`),
    c.result === 'dropped' && !stored && h('p', { cls: 'muted' }, 'The model was put back as it was before this change.'),
    next && h('p', {}, 'A later run started from the model with this change: ', link(runName(next), 'run', next.run_id), '.'),
    facts([['Proposed in', link(when(c.run_started_at), 'run', c.run_id)], ['Decided', c.decided_at && link(when(c.decided_at), 'run', c.decided_in_run || c.run_id)], ['Decided by', WHO[c.decided_by] ?? c.decided_by],
      ['Changes model', version(c.base_model_version)], ['Makes model', version(c.model_version)]])]))
  if (stored) {
    page.append(section('What it stores and costs', `Predicted. Costs are estimates.${buildNote(from)}`, async () => c, () => facts([['Stores', c.table_source], ...holds(c.table_spec), ['Size', bytes(c.stored_bytes)], ['One build reads', bytes(c.build_bytes)],
      ['One build costs', usd(c.est_build_usd)], ['Predicted to save', c.predicted_ms_saved_per_day == null ? 'not known' : `${saved(c.predicted_ms_saved_per_day)} of query time a day`], ['Built again', c.refreshes_per_day == null ? 'not known' : `${plural(c.refreshes_per_day, 'time')} a day`], ['Saves a day, after builds', usd(c.est_usd_per_day_saved)]])),
    section(c.measured_query_count > 0 ? 'What it did to each query' : 'What it is predicted to do to each query', null, () => ask(queryChangesOf(c)), (rows) => [compared(rows), h('p', { cls: 'small muted' }, costNote(from))]))
  } else {
    page.append(section('What it gained and lost', `The tries ${c.stage === 'search' ? 'where search returned every needed field' : 'answered right'}, before the change and with it.`,
      () => ask(rowsOf('question_changes', where, 'question_id, question_text, split, base_right, base_tries, candidate_right, candidate_tries, move, aimed, doubted', 'question_id')), (rows) => {
        if (!rows.length) return none('It has not been compared yet.')
        const rank = { gained: 0, lost: 1 }, moved = (m) => rows.filter((r) => r.move === m).length
        return [h('p', {}, `${plural(moved('gained'), 'question')} gained and ${moved('lost')} lost, of ${rows.filter((r) => r.move !== 'not_compared').length} compared.${moved('gained') + moved('lost') > (c.gained ?? 0) + (c.lost ?? 0) ? ' The held-out ones among them are not in the keep rule\'s count.' : ''}`), table([
          { h: 'Question', get: (r) => link(r.question_text || r.question_id, 'question', r.question_id, c.run_id, c.model_version ?? '') },
          { h: 'Before', n: true, get: (r) => tally(r.base_right, r.base_tries) }, { h: 'With it', n: true, get: (r) => tally(r.candidate_right, r.candidate_tries) },
          { h: 'Move', get: (r) => word(r.move, MOVE) }, { h: 'Notes', get: (r) => [r.split === 'holdout' && 'held out', r.aimed && 'aimed at', r.doubted && 'golden doubted'].filter(Boolean).join(', ') }],
        [...rows].sort((a, b) => (rank[a.move] ?? 2) - (rank[b.move] ?? 2) || (c.result === 'waits') * (Number(b.doubted ?? false) - Number(a.doubted ?? false)) || cmp(a.question_id, b.question_id)))]
      }),
    // Its own before and after. A change decided on search is measured by searches sent again, not by an agent's.
    positions(() => ask(SEARCHES).then((rows) => [c.base_model_version, c.model_version].map((m) => { const of = rows.filter((r) => r.run_id === c.run_id && r.model_version === m)
      return (c.stage === 'search' && of.find((r) => r.sent_by === 'loop')) || of.find((r) => r.sent_by === 'agent') || of[0] }).filter(Boolean)), (r) => (r.model_version === c.model_version ? 'With it' : 'Before')))
  }
  if (c.result !== 'proposed') page.append(section('What changed', null, () => ask(diffOf(c)), ([{ diff: all }]) => (all ? long(all, diff, 6000) : none('No text of the change was saved.'))))
}

/** What a stored table holds, a line for each part of its plan. */
/** Parts not listed under what the table holds: the page says the first two elsewhere, and the others are for the loop. */
const LEFT_OUT = ['source', 'at_least_ms', 'move', 'changes']
const PART = { kind: 'Kind', view: 'View or query', stored_as: 'Stored as', name: 'Name', form: 'Form', grain: 'One row for each', measures: 'Adds up', filters: 'Only rows where', may: 'May also answer' }
const holds = (spec) => { const parts = json(spec)
  return parts ? Object.entries(parts).filter(([k, v]) => !LEFT_OUT.includes(k) && v != null && v.length !== 0).map(([k, v]) => [PART[k] ?? k, k === 'may' ? plural([].concat(v).length, 'other query', 'other queries') : [].concat(v).map((x) => (typeof x === 'string' ? x : JSON.stringify(x))).join(', ')]) : [] }

const diff = (all) => h('pre', { cls: 'code' }, all.split('\n').map((l) => h('span', { cls: /^\+(?!\+\+)/.test(l) ? 'add' : /^-(?!--)/.test(l) ? 'del' : null }, `${l}\n`)))

// ---- Latency

async function latency(page, { target, runs }) {
  const title = h('h1', {}, 'How fast are the queries?'), newest = newestOf(runs, 'latency')
  page.append(title, h('p', { cls: 'lead' }, 'Queries timed on the model as it is, and what a stored table does to them.'))
  if (!newest) return page.append(none('No latency run has finished yet.'))
  const homeless = noPlace(newest)
  const tables = () => ask(CHANGES).then((rows) => rows.filter((c) => c.target === target && c.kind === 'table'))
  page.append(
    section('With a stored table', null, async () => {
      const list = await tables(), offered = list.filter((x) => x.measured_query_count != null)
      // What the newest run proposed. Else the newest table that was measured, or the one that was picked, before any other.
      const c = offered.find((x) => x.run_id === newest.run_id && x.is_best_proposed) ?? offered.find((x) => x.measured_query_count > 0) ?? offered.find((x) => x.result !== 'dropped') ?? offered[0]
      return [list, c, await ask(c ? queryChangesOf(c) : timingsOf(`run_id = ${lit(newest.run_id)}`))]
    }, ([list, c, rows]) => {
      // The newest run may have found no table worth building, or none that has a place to be stored. Its reason is the answer,
      // so it is said here.
      const found = !(homeless || /^nothing to do/.test(newest.stop_reason ?? '')) || list.some((x) => x.run_id === newest.run_id || x.decided_in_run === newest.run_id)
      const why = !found && newest.stop_reason && (homeless ? h('div', {}, h('p', {}, link(runName(newest), 'run', newest.run_id), ': ', homeless.helped.length ? homeless.words : reasonOf(newest.stop_reason, rows)), helpedTable(homeless, rows))
        : h('div', {}, link(runName(newest), 'run', newest.run_id), ' proposed no table: ', `${newest.stop_reason.split('. ')[0]}.`))
      if (!c) return [why || none('No stored table has been proposed yet, so there is nothing to compare.'), h('p', { cls: 'muted apart' }, 'Every query now, slowest first, from ', link(runName(newest), 'run', newest.run_id), '. A time is the middle of 3 tries.'), timings(rows, newest)]
      const timed = rows.filter((r) => r.candidate_ms != null), untimed = rows.filter((r) => r.base_ms == null || (timed.length && r.candidate_ms == null)).length
      const moved = (m) => timed.filter((r) => r.move === m).length, changed = timed.filter((r) => r.same_rows === false).length, answers = timed.filter((r) => r.answers_only_with_change).length
      if (timed.length) title.textContent = `${moved('faster')} of ${plural(rows.length, 'query', 'queries')} got faster${answers ? `, ${answers} more ${answers === 1 ? 'answers' : 'answer'} now` : ''}${moved('slower') ? `, ${moved('slower')} slower` : ''}${c.result === 'kept' ? '' : c.result === 'dropped' ? ', but the table was dropped' : ', not decided yet'}`
      else if (c.result === 'proposed') title.textContent = c.predicted_faster_count ? `One stored table would make ${c.predicted_faster_count} of ${plural(rows.length, 'query', 'queries')} faster, predicted` : 'No proposed table is sure to make a query faster'
      return [why, h('p', {}, c.result === 'proposed' ? 'The best table proposed: ' : 'With ', changeLink(c), ' ', word(c.result, RESULT), ` It ${timed.length ? 'was' : 'is'} predicted to serve ${c.predicted_query_count} of ${plural(rows.length, 'query', 'queries')}${c.answered_query_count != null ? `, and served ${c.answered_query_count}` : ''}.${changed ? ` ${plural(changed, 'query', 'queries')} gave a different answer with it.` : ''}`), numbers(totals(timed.length ? timed : rows, timed.length > 0)),
        h('p', { cls: 'small muted' }, 'Each time is the middle of 3 tries. ', untimed > 0 && `These numbers leave out ${plural(untimed, 'query', 'queries')} that did not finish, failed or were not timed. `, costNote(runs.find((r) => r.run_id === c.run_id))), compared(rows)]
    }),
    section('Stored tables', `What each would take to build, and save. Predicted. Costs are estimates.${buildNote(newest)}`, tables, (list) => [homeless && !list.length ? none('A table is listed here once it has a place to be stored.') : storedTables(list),
      // The loop ends its reason with the queries that only a change to the model could help. So it is here in full.
      newest.stop_reason && later('What the last run said, in full', () => ask(timingsOf(`run_id = ${lit(newest.run_id)}`)), (rows) => h('p', {}, namedIn(newest.stop_reason, rows)))]))
}

/** The tables proposed: the ones measured, kept or waiting, then by the time each would save. Five, and the rest behind a line. */
function storedTables(list) {
  if (!list.length) return none('None has been proposed.')
  const cols = [
    { h: 'Table', get: changeLink }, { h: 'Result', get: (c) => word(c.result, RESULT) },
    { h: 'Queries it serves', n: true, get: (c) => c.predicted_query_count ?? '' }, { h: 'Time saved a day', n: true, get: (c) => saved(c.predicted_ms_saved_per_day) }, { h: 'Size', n: true, get: (c) => bytes(c.stored_bytes) ?? 'not known' }, { h: 'Builds a day', n: true, get: (c) => c.refreshes_per_day ?? 'not known' },
    list.some((c) => c.build_bytes != null) && { h: 'One build reads', n: true, get: (c) => bytes(c.build_bytes) ?? 'not known' },
    ...(list.some((c) => c.est_build_usd != null) ? [{ h: 'One build costs', n: true, get: (c) => usd(c.est_build_usd) }, { h: 'Saves a day, after builds', n: true, get: (c) => usd(c.est_usd_per_day_saved) }] : [])].filter(Boolean)
  const settled = (c) => c.measured_query_count > 0 || c.result !== 'dropped', order = [...list].sort((a, b) => settled(b) - settled(a) || (b.predicted_ms_saved_per_day ?? 0) - (a.predicted_ms_saved_per_day ?? 0) || cmp(b.run_started_at, a.run_started_at) || a.candidate_n - b.candidate_n)
  return [table(cols, order.slice(0, 5)), order.length > 5 && h('details', {}, h('summary', {}, `${plural(order.length - 5, 'more table')}`), table(cols, order.slice(5)))]
}

/** The three headline numbers over some queries: before, predicted, and measured once the table was built. A query that did not
 *  finish before has no time to add, so the numbers are for the others, and the time card names the ones the table helps. */
function totals(all_, measured) {
  const rows = all_.filter((r) => r.base_ms != null), late = all_.filter((r) => r.base_ms == null && (measured ? r.answers_only_with_change : r.is_predicted_faster))
  const took = late.map((r) => (measured ? r.candidate_ms : r.predicted_ms)).sort((a, b) => a - b), [low, high] = [ms(took[0]), ms(took.at(-1))]
  const helped = late.length > 0 && `${late.length} more ${measured ? (late.length === 1 ? 'answers' : 'answer') + ' now' : 'would answer'} in ${low === high ? low : `${low} to ${high}`}${late.length > 1 ? ' each' : ''}`
  const those = rows.length < all_.length && (!rows.length ? `no query finished${measured ? ' before' : ''}` : `for the ${plural(rows.length, 'query', 'queries')} that finished`)
  // A total is known only when every query's part of it is. A query the table was not predicted to serve is counted as unchanged.
  const total = (f) => (!rows.length || rows.some((r) => f(r) == null) ? null : sum(rows, f))
  return [['Time to run each query once', 'ms', '', () => 1, ms], ['Data read, running each once', 'bytes', '', () => 1, bytes], ['Query cost a day, estimated', 'usd', 'est_', (r) => r.runs_per_day, usd]].map(([label, unit, est, times, show]) => {
    const at = (side, r) => r[`${est}${side}_${unit}`] ?? (est ? r[`est_${side}_compute_usd`] : null), all = (get) => total((r) => { const v = get(r), n = times(r); return v == null || n == null ? null : v * n })
    const was = all((r) => at('base', r)), predicted = all((r) => (r.predicted_ms == null ? at('base', r) : at('predicted', r))), now = measured ? all((r) => at('candidate', r)) : was
    return { label, now: now != null ? show(now) : est ? usd(null) : 'not known', tone: measured && now != null && was != null ? (now < was ? 'good' : now > was ? 'bad' : '') : '',
      was: [measured ? was != null && `${show(was)} before` : 'now, before it is built', those].filter(Boolean).join(', '),
      // A prediction that changes nothing is left out: it would read as if the table did nothing for the queries named beside it.
      more: [predicted != null && (measured || show(predicted) !== show(was)) && `${show(predicted)} predicted`, unit === 'ms' && helped].filter(Boolean).join('. ') }
  })
}

const saved = (v) => (v == null ? 'not known' : v < 0 ? `${ms(-v)} more` : ms(v))

/** Whether a query that did not finish before the table still fails on some of its calls with it. */
const sometimes = (r) => r.base_at_least_ms != null && r.candidate_ms != null && !r.answers_only_with_change

/** What a stored table did to each query, each listed once: the ones that changed, a line each, then the others behind a line
 *  that counts them. Before it is measured, the ones it is predicted to serve come first instead. */
function compared(rows) {
  if (!rows.length) return none('No query has been compared yet.')
  const measured = rows.some((r) => r.candidate_ms != null)
  const change = (label, show, base, now) => (r) => (base(r) == null ? null : `${label}: ${show(base(r)) ?? 'not known'} before, ${now(r) == null ? 'not known' : show(now(r))} ${measured ? 'with it' : 'predicted'}`)
  const side = measured ? 'candidate' : 'predicted', cost = (which) => (r) => r[`est_${which}_usd`] ?? r[`est_${which}_compute_usd`]
  const read = change('Data read', bytes, (r) => r.base_bytes, (r) => r[`${side}_bytes`]), costs = change('Estimated cost of a run', usd, cost('base'), cost(side))
  const list = (some) => table([{ h: 'Query', get: (r) => queryLine(r, read(r), costs(r)) },
    { h: measured ? 'Before' : 'Now', n: true, get: (r) => ms(r.base_ms) ?? (r.base_at_least_ms != null ? `at least ${ms(r.base_at_least_ms)}` : r.error_before ? failure(r.error_before) : 'not timed') }, { h: 'Predicted', n: true, get: (r) => ms(r.predicted_ms) ?? 'no change' }, measured && { h: 'Measured', n: true, get: (r) => ms(r.candidate_ms) ?? (r.error_with_change ? failure(r.error_with_change) : 'not timed') },
    measured && { h: 'Result', get: (r) => (r.answers_only_with_change ? tag('answers now; it did not finish before', 'good')
      : sometimes(r) ? tag(`answers sometimes, ${r.calls_with_change - r.failed_calls_with_change} of ${plural(r.calls_with_change, 'call')}; it did not finish before`, 'watch') : [word(r.move, r.same_rows == null ? { ...MOVE, same: 'same time' } : MOVE), r.same_rows === false && h('span', { cls: 'small bad' }, ' its answer changed'), r.candidate_ms != null && r.same_rows == null && h('span', { cls: 'small muted' }, ' rows not compared')]) }].filter(Boolean), some)
  const noTime = (r) => r.base_ms == null || (measured && r.candidate_ms == null), sorted = (some) => worstFirst(some, noTime, (r) => r.base_ms ?? r.base_at_least_ms ?? 0)
  const first = rows.filter((r) => (measured ? compares(r) === 'changed' || r.answers_only_with_change || sometimes(r) : r.predicted_ms != null)), rest = rows.filter((r) => !first.includes(r))
  const closed = (some, words) => some.length > 0 && h('details', {}, h('summary', {}, `${plural(some.length, 'query', 'queries')} ${words(some.length === 1)}`), some.length > TOP && h('p', { cls: 'small muted' }, `${some.some(noTime) ? 'The ones with no time first, then the slowest' : 'The slowest'}: ${TOP} of them.`), list(sorted(some).slice(0, TOP)))
  return [first.length ? list(sorted(first)) : none(measured ? 'No query got faster or slower.' : 'It is not predicted to serve any of these queries.'),
    closed(rest.filter((r) => !measured || compares(r) === 'same'), (one) => (measured ? 'did not change' : one ? 'is not predicted to change' : 'are not predicted to change')),
    closed(rest.filter((r) => measured && compares(r) === 'unknown'), (one) => `could not be compared: ${one ? 'it' : 'each'} failed, was not timed, its times varied too much, or its rows could not be compared`)]
}

// ---- the frame

const PAGES = { '': overview, set, run, question, change, latency }
const NAV = { '': 'Overview', set: 'Set', run: 'Runs', question: 'Questions', change: 'Changes', latency: 'Latency' }
let drawing = 0

async function show() {
  const [name, ...rest] = location.hash.replace(/^#\/?/, '').split('/').map(decodeURIComponent).map((p) => p || undefined)
  const mine = ++drawing, draw = PAGES[name ?? ''] ?? overview, main = document.getElementById('page')
  document.getElementById('nav').replaceChildren(...Object.entries(NAV).map(([p, label]) => h('a', { href: href(p), 'aria-current': PAGES[p] === draw && 'page' }, label)))
  // What a page asks whatever the runs are goes out beside the question every page needs, not after it.
  for (const q of draw === overview ? [SCORES, CHANGES] : [run, change, latency].includes(draw) ? [CHANGES] : []) ask(q).catch(() => {})
  main.replaceChildren(h('h1', {}, NAV[name ?? ''] ?? NAV['']), h('p', { cls: 'wait' }, 'Loading'))
  const page = h('div', {})
  try {
    const all = await ask(RUNS)
    const target = new URLSearchParams(location.search).get('target') || all[0]?.target
    if (mine !== drawing) return
    showTarget([...new Set(all.map((r) => r.target))].sort(), target)
    const runs = all.filter((r) => r.target === target)
    if (runs.length) await draw(page, { target, runs }, ...rest)
    else page.append(h('h1', {}, 'Nothing has been measured yet'), h('p', { cls: 'lead' }, 'Results show here once a loop has run. Start with a run that measures quality or latency.'))
  } catch (e) {
    page.append(failed(e, show))
  }
  if (mine !== drawing) return
  main.replaceChildren(page)
  window.scrollTo(0, 0)
}

function showTarget(all, target) {
  const open = (e) => { const q = new URLSearchParams(location.search); q.set('target', e.target.value); location.search = q }
  document.getElementById('target').replaceChildren(...(target == null ? [] : ['Package ',
    all.length > 1 ? h('select', { onchange: open, 'aria-label': 'Package' }, all.map((t) => h('option', { value: t, selected: t === target }, t))) : target]))
}

window.Publisher.onColorScheme?.((mode) => { document.documentElement.dataset.mode = mode; window.Publisher.colorSchemeApplied?.(mode) })
window.addEventListener('hashchange', show)
show()

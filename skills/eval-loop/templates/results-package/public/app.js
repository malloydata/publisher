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
import { ask, bytes, code, count, day, facts, failed, h, json, lit, long, ms, numbers, picker, percent, plural, section, share, sum,
  table, tag, text, usd, when } from './lib.js'

// ---- the queries

const RUNS = `run: runs -> {
  select: run_id, kind, loop, target, status, stop_reason, started_at, run_minutes, base_model_version, final_model_version,
    set_version, answerer, judge, search_mode, server_version, loop_version, query_ids, served_version, usd_per_tib, usd_per_compute_hour, is_newest_finished
  order_by: started_at desc, run_id }`
const ANSWER_SCORES = 'run: question_results -> score_by_run'
const SEARCH_SCORES = 'run: searches -> search_score_by_run'
const POSITIONS = 'run: searches -> search_positions_by_run'
const CHANGES = `run: changes -> {
  select: run_id, candidate_n, target, run_started_at, kind, stage, title, result, gained, lost, holdout_lost, base_model_version, model_version, table_source,
    stored_bytes, build_bytes, est_build_usd, refreshes_per_day, est_usd_per_day_saved, predicted_query_count, predicted_ms_saved_per_day, decided_in_run, reason
  order_by: run_started_at desc, run_id, candidate_n desc }`
const APPROVALS = 'run: goldens -> { group_by: target; aggregate: unapproved_count; order_by: target }'
const rowsOf = (source, where, fields, order) => `run: ${source} -> { where: ${where}; select: ${fields}; order_by: ${order} }`
const inTarget = (t) => `target = ${lit(t)}`
const ofTry = (run, model, q) => `run_id = ${lit(run)}, model_version = ${lit(model)}, question_id = ${lit(q)}`
const goldensOf = (t) => rowsOf('goldens', inTarget(t), `question_id, question_text, version, is_current, golden_value, golden_query,
  scoring_notes, needs, status, approved_by, approved_at`, 'question_id, version desc')
const queryChangesOf = (t) => rowsOf('query_changes', inTarget(t), `run_id, candidate_n, query_id, query_text, runs_per_day, base_ms,
  predicted_ms, candidate_ms, base_bytes, predicted_bytes, candidate_bytes, est_base_usd, est_predicted_usd, est_candidate_usd,
  est_base_compute_usd, est_predicted_compute_usd, est_candidate_compute_usd, same_rows, move`, 'run_id desc, candidate_n, query_id')
const timingsOf = (where) => `run: query_timings -> { where: ${where}; group_by: model_version, query_id, query_text, runs_per_day
  aggregate: avg_ms, avg_bytes, avg_est_usd, avg_est_compute_usd, timing_count, failed_count, stored_table_count, answering_table; order_by: avg_ms desc, query_id, model_version }`

// ---- words

const KIND = { measure_quality: 'Measure quality', improve_quality: 'Improve quality', measure_latency: 'Measure latency', improve_latency: 'Improve latency' }
const STATUS = { running: 'still going', ended: 'finished', waiting_for_person: 'waiting for a person', failed: 'failed' }
const RESULT = { waits: 'waits for a person', undecided: 'not decided yet' }
const MOVE = { same: 'no change', not_compared: 'not compared', noisy: 'too noisy to tell', not_measured: 'not measured yet' }
const SEARCHED = { found: 'found every field', sometimes: 'found them on some tries', missed: 'did not find them all' }
const TRY = { cut_off: 'cut off before it answered', error: 'failed', not_counted: 'not counted: it used something it may not', ok: 'not judged yet' }
const WHO = { script: 'the keep rule', agent: 'the agent', person: 'a person' }
const ORIGIN = { log: 'the logs', person: 'a person', import: 'an import' }
const GOOD = ['kept', 'right', 'gained', 'faster', 'approved'], BAD = ['wrong', 'lost', 'slower', 'failed']
const PLAIN = ['dropped', 'same', 'not_compared', 'ended', 'retired']
/** A stored word as a coloured tag, in plain words. */
const word = (v, words = {}) => v != null && tag(words[v] ?? v, GOOD.includes(v) ? 'good' : BAD.includes(v) ? 'bad' : PLAIN.includes(v) ? '' : 'watch')

const href = (...parts) => `#/${parts.map((p) => encodeURIComponent(p)).join('/')}`
const link = (label, ...parts) => h('a', { href: href(...parts) }, label)
const runName = (r) => `${KIND[r.kind] || r.kind}, ${when(r.started_at)}`
const version = (v) => v?.slice(0, 12)
/** A title cut to a line or so for a list. The change's own page has all of it. */
const brief = (s) => (s?.length > 90 ? `${s.slice(0, 88).replace(/\s+\S*$/, '')} ...` : s)
/** The loop's reason with its queries named, not numbered. A long one is cut after a sentence, and a
 * list of three or more is counted there: { start, all }. */
async function reasonOf(said) {
  if (!said) return { start: '' }
  const names = /\bq[0-9a-f]{10}\b/.test(said) ? new Map((await ask('run: queries -> { select: query_id, query_text }')).map((q) => [q.query_id, `"${brief(q.query_text.replace(/^run:\s*/, ''))}"`])) : new Map()
  const all = said.replace(/\bq[0-9a-f]{10}\b/g, (id) => names.get(id) ?? id)
  const parts = said.replace(/(queries): q[0-9a-f]{10}(, q[0-9a-f]{10}){2,}/g, '$1').replace(/\bq[0-9a-f]{10}(, q[0-9a-f]{10}){2,}/g, (ids) => plural(ids.split(', ').length, 'query', 'queries')).replace(/\bq[0-9a-f]{10}\b/g, (id) => names.get(id) ?? id).split(/(?<=\.)\s+/)
  let n = 1
  while (n < parts.length && parts.slice(0, n + 1).join(' ').length <= 400) n++
  const start = parts.slice(0, n).join(' ')
  return { start, all: start !== all && all }
}
const wholeReason = ({ start, all }) => [start, all && h('details', {}, h('summary', {}, 'Read the whole reason'), h('p', {}, all))]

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

function scoreCard(label, now, was, since, key, more) {
  // A score over no questions measured nothing: no golden names a field, say.
  if (!now?.question_count) return { label, more, now: 'not measured' }
  const same = was && was.question_count === now.question_count
  return { label, more, now: `${now[key]} of ${now.question_count}`, was: was && `${was[key]} of ${was.question_count} ${since}`,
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
function runTable(runs, search, answers, changes) {
  const fromTo = (r, score, key) => {
    if (r.loop !== 'quality') return ''
    const [was, now] = [r.base_model_version, r.final_model_version].map((m) => m && score(r.run_id, m))
    if (!(was?.question_count || now?.question_count)) return h('span', { cls: 'muted' }, 'not measured')
    if (!was) return `${now[key]} of ${now.question_count}`
    return !now || r.base_model_version === r.final_model_version ? `${was[key]} of ${was.question_count}${r.status === 'running' ? ' so far' : ''}` : `${was[key]} to ${now[key]}, of ${now.question_count}`
  }
  const counted = (r, from) => ['kept', 'dropped', 'waits', 'undecided'].map((x) => [changes.filter((c) => c[from] === r.run_id && c.result === x).length, { waits: 'waiting', undecided: 'not decided' }[x] ?? x]).filter(([n]) => n).map((x) => x.join(' ')).join(', ')
  const measured = (r) => { const list = changes.filter((c) => c.decided_in_run === r.run_id && c.run_id !== r.run_id); return list.length > 0 && `measured change ${list.map((c) => c.candidate_n).join(', ')}: ${counted(r, 'decided_in_run')}` }
  return table([
    { h: 'Run', get: (r) => [link(runName(r), 'run', r.run_id), r.loop === 'quality' && h('div', { cls: 'small muted' }, [r.search_mode && `${r.search_mode} search`, r.answerer && `answered by ${r.answerer}`].filter(Boolean).join(', '))] },
    { h: 'Search', get: (r) => fromTo(r, (run, m) => searchScore(search, run, m), 'found_count') },
    { h: 'Answers', get: (r) => fromTo(r, (run, m) => answerScore(answers, run, m), 'right_count') },
    { h: 'Changes', get: (r) => [counted(r, 'run_id'), measured(r)].filter(Boolean).join('; ') || 'none' }, { h: 'Status', get: (r) => word(r.status, STATUS) }], runs)
}

/** How high in the results the needed fields came back, for each model. */
const positions = (load, name = (r) => (r.candidate_n == null ? modelName(r) : changeLink({ ...r, title: modelName(r) }))) => section('How high the needed fields came back', 'Search returns a list, best first. An agent reads the top of it most.', load, (all) => { const rows = all.filter((r) => searchScore(all, r.run_id, r.model_version) === r && (r.share_at_top != null || r.median_position != null)); return rows.length ? table([
  { h: 'Model', get: name },
  { h: 'First', n: true, get: (r) => percent(r.share_at_top) }, { h: 'In the top five', n: true, get: (r) => percent(r.share_in_top_5) },
  { h: 'Middle position', n: true, get: (r) => r.median_position ?? 'not known' },
  { h: 'Place not known', n: true, get: (r) => percent(r.share_position_unknown) }], rows) : none(all.length ? 'Not known: no golden here names a field to look for.' : 'No search was saved.') })

const changeTable = (list) => (list.length ? table([
  { h: 'Change', get: changeLink },
  { h: 'What it is', get: (c) => (c.kind === 'table' ? 'a stored table' : `an edit, decided on ${c.stage === 'search' ? 'search' : 'answers'}`) },
  { h: 'Result', get: (c) => word(c.result, RESULT) },
  { h: 'Better', n: true, get: (c) => c.gained ?? '' }, { h: 'Worse', n: true, get: (c) => [c.lost ?? '', c.holdout_lost > 0 && `, and ${c.holdout_lost} held out`] },
  { h: 'Run', get: (c) => link(when(c.run_started_at), 'run', c.run_id) }], list) : none('No change has been proposed yet.'))

// ---- Overview

async function overview(page, { target, runs }) {
  const mine = (query) => ask(query).then((rows) => rows.filter((r) => r.target === target))
  const scores = () => Promise.all([mine(SEARCH_SCORES), mine(ANSWER_SCORES)])
  const pair = beforeAndNow(runs)
  const title = h('h1', {}, pair ? 'Did quality improve?' : 'No quality run has finished yet')
  page.append(title, ...runs.filter((r) => r.status === 'running').map((r) => h('p', { cls: 'note' }, link(runName(r), 'run', r.run_id), ` is still going.${pair ? ' The headline and the two numbers under it are from the last finished run.' : ''}`)))
  if (pair) {
    page.append(section(null, null, scores, ([search, answers]) => {
      const left = (a, b) => (a && b && b.question_count > a.question_count ? ` ${plural(b.question_count - a.question_count, 'question')} not counted: the golden names no field to look for, or a search was not recorded.` : '')
      const [now, was] = [pair.now, pair.was].map((at) => at && { search: searchScore(search, ...at), answers: answerScore(answers, ...at) })
      title.textContent = headline(now.answers, was?.answers)
      return [numbers([
        scoreCard('1. Search returned every needed field', now.search, was?.search, pair.since, 'found_count', `Questions, on every try. Checked first: a right answer needs the right fields.${left(now.search, now.answers)}`),
        scoreCard('2. The agent answered right', now.answers, was?.answers, pair.since, 'right_count', 'Questions, on every try.')]),
      h('p', { cls: 'small' }, 'From ', link(runName(pair.run), 'run', pair.run.run_id), '. ', pair.why)]
    }))
  }
  page.append(
    section('Waiting for a person', null, () => Promise.all([mine(CHANGES), mine(APPROVALS)]).then(async ([changes, approvals]) => {
      const said = new Map()
      for (const x of [...runs.filter((r) => r.status === 'waiting_for_person').map((r) => r.stop_reason), ...changes.filter((c) => c.result === 'waits').map((c) => c.reason)]) said.set(x, (await reasonOf(x)).start)
      return [changes, approvals, said]
    }), ([changes, [goldens], said]) => {
      const held = changes.filter((c) => c.result === 'waits')
      const list = runs.filter((r) => r.status === 'waiting_for_person' && !held.some((c) => c.run_id === r.run_id)).map((r) => [link(runName(r), 'run', r.run_id), `: ${said.get(r.stop_reason) || 'waiting'}`])
      if (goldens?.unapproved_count) list.push([link(`${plural(goldens.unapproved_count, 'golden')} to approve`, 'set')])
      const going = (c) => runs.some((r) => r.run_id === c.run_id && r.status === 'running')
      for (const c of held) list.push([changeLink(c), ', in ', link(when(c.run_started_at), 'run', c.run_id), ': waits for your decision. ', said.get((c.kind === 'table' && runs.find((r) => r.run_id === c.run_id && r.status === 'waiting_for_person')?.stop_reason) || c.reason)])
      for (const c of changes) {
        if (c.result === 'undecided' && !going(c)) list.push([changeLink(c), c.kind === 'table' ? ': publish it to have it measured, or leave it' : ': not decided'])
      }
      return list.length ? h('ul', { cls: 'plain' }, list.map((x) => h('li', {}, x))) : none('Nothing.')
    }),
    section('Each run', 'Newest first. Questions right on every try, on the model the run started from and on the one it ended on. Open a run for the score of each change.', () => Promise.all([scores(), mine(CHANGES)]), ([[search, answers], changes]) => runTable(runs, search, answers, changes)),
    section('Changes', 'Newest first. An edit changes the model. A stored table makes queries faster.', () => mine(CHANGES), changeTable))
}

// ---- Set

async function set(page, { target }) {
  const title = h('h1', {}, 'The questions and their goldens')
  page.append(title, h('p', { cls: 'lead' }, 'A golden is the right answer to a question. A person approves it, and only then is an answer scored against it.'),
    section('Questions', 'Working questions are used to improve the model. Holdout ones are kept back, to check that an improvement is real.', () => Promise.all([
      ask(rowsOf('questions', inTarget(target), 'question_id, question_text, split, status, origin, times_asked', 'question_id')),
      ask(goldensOf(target)),
      ask(rowsOf('question_results', `${inTarget(target)}, is_now`, 'question_id, result, run_id, model_version', 'question_id'))]),
    ([questions, versions, results]) => {
      if (!questions.length) return none('This package has no questions yet.')
      const golden = new Map(versions.filter((g) => g.is_current).map((g) => [g.question_id, g]))
      const now = new Map(results.map((r) => [r.question_id, r]))
      const used = questions.filter((q) => q.status !== 'retired'), approved = used.filter((q) => golden.get(q.question_id)?.status === 'approved').length
      title.textContent = `${plural(used.length, 'question')}, ${approved === used.length ? 'every golden approved' : `${approved} with an approved golden`}`
      return table([
        { h: 'Question', get: (q) => { const g = golden.get(q.question_id), r = now.get(q.question_id)
          return [link(q.question_text || q.question_id, 'question', q.question_id, ...(r ? [r.run_id, r.model_version] : [])), g && h('details', {}, h('summary', { cls: 'small' }, 'Show the golden'), goldenBody(g))] } },
        { h: 'Part', get: (q) => (q.status === 'retired' ? 'retired' : q.split) },
        { h: 'Came from', get: (q) => [ORIGIN[q.origin] ?? q.origin, q.times_asked != null && `, asked ${plural(q.times_asked, 'time')}`] },
        { h: 'Golden', get: (q) => word(golden.get(q.question_id)?.status ?? 'none') },
        { h: 'Approved by', get: (q) => { const g = golden.get(q.question_id); return g?.approved_by && `${g.approved_by}, ${day(g.approved_at)}` } },
        { h: 'Now', get: (q) => word(now.get(q.question_id)?.result) || 'not measured' }], questions)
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
  page.append(h('h1', {}, runName(r)), h('div', { cls: 'lead' }, word(r.status, STATUS), ' ', wholeReason(await reasonOf(r.stop_reason))),
    ...(r.status === 'running' ? [h('p', { cls: 'note' }, 'This run is still going. What it has saved so far is below, and may be part of a measurement.')] : []),
    facts([['Started', when(r.started_at)], ['Took', r.run_minutes == null ? null : `${Math.round(r.run_minutes)} min`], ['Started from model', version(r.base_model_version)], ['Ended on model', version(r.final_model_version)],
      ['Answered by', r.answerer], ['Judged by', r.judge], ['Search', r.search_mode], ['Server', r.server_version], ['Published version timed', r.served_version], ['Loop', version(r.loop_version)],
      ['Price', r.loop !== 'latency' ? null : r.usd_per_tib != null ? `${usd(r.usd_per_tib)} per TiB read` : r.usd_per_compute_hour != null ? `${usd(r.usd_per_compute_hour)} an hour of running` : 'not known']]))
  if (r.loop === 'latency') {
    page.append(section('Queries', ['The average of the timed runs, slowest first. Failed ones are left out and counted. ', costNote(r)], () => ask(timingsOf(`run_id = ${lit(r.run_id)}`)), (rows) => [timingTable(rows, r), notTimed(r, rows)]))
  } else {
    const mine = (query) => ask(query).then((rows) => rows.filter((x) => x.run_id === r.run_id))
    page.append(
      section('Score', 'Search: every needed field came back, on every try. Answers: right on every try.', () => Promise.all([mine(SEARCH_SCORES), mine(ANSWER_SCORES)]), ([s, a]) => scoreTable(s, a, runs)),
      positions(() => mine(POSITIONS)),
      section('Each question', 'Tries right, of the tries judged, on each model. Open one to read its tries.', () => ask(rowsOf('question_results', `run_id = ${lit(r.run_id)}`,
        'question_id, question_text, split, model_version, side, candidate_n, result, search_result, tries_right, tries_scored, cause, fix_owner', 'question_id, side, candidate_n, model_version')), questionGrid(r)),
      section('Cost', null, () => ask(`run: tries -> { where: run_id = ${lit(r.run_id)}; aggregate: try_count, unscored_tries, answer_usd, judge_usd, total_usd, avg_seconds }`), ([c]) => (c?.try_count
        ? facts([['Tries', count(c.try_count)], ['With no verdict', c.unscored_tries || null], ['Answering', usd(c.answer_usd)], ['Judging', usd(c.judge_usd)], ['Together', usd(c.total_usd)], ['Average try', c.avg_seconds == null ? null : ms(c.avg_seconds * 1000)]])
        : none('No question has been asked yet.'))))
  }
  page.append(section('Changes it proposed or decided', null, () => ask(CHANGES), (list) => changeTable(list.filter((c) => c.run_id === r.run_id || c.decided_in_run === r.run_id))))
}

const questionGrid = (r) => (rows) => {
  if (!rows.length) return none('No answer has been saved yet.')
  const models = [...new Map(rows.map((x) => [x.model_version, x])).values()].sort(byModel)
  const questions = [...new Map(rows.map((x) => [x.question_id, x])).values()]
  const cell = (q, m) => rows.find((x) => x.question_id === q.question_id && x.model_version === m.model_version)
  return table([{ h: 'Question', get: (q) => q.question_text || q.question_id }, { h: 'Part', get: (q) => q.split },
    ...models.map((m) => ({ h: m.side === 'base' ? 'Before' : `Change ${m.candidate_n ?? ''}`, get: (q) => {
      const x = cell(q, m)
      return x && link(word(x.result, { [x.result]: x.tries_scored ? `${x.tries_right} of ${x.tries_scored}` : 'no verdict' }), 'question', q.question_id, r.run_id, m.model_version)
    } })),
    { h: 'Why it was last not right', get: (q) => whyNot(models.map((m) => cell(q, m)).filter((x) => x?.cause && x.result !== 'not scored').at(-1) ?? {}) }], questions)
}

/** The queries the run pinned to time and has no time for. */
function notTimed(r, rows) {
  const left = (json(r.query_ids) ?? []).filter((q) => !rows.some((x) => x.query_id === q))
  return left.length > 0 && h('p', { cls: 'note' }, `The run set out to time ${plural(json(r.query_ids).length, 'query', 'queries')}. ${left.length} not timed: ${left.join(', ')}.`)
}

/** What answered a query: the database, or a stored table by what it holds. */
function answeredBy(q) {
  if (q.failed_count === q.timing_count) return ''
  if (!q.stored_table_count) return 'the database'
  const t = json(q.answering_table) ?? {}, some = q.stored_table_count + q.failed_count < q.timing_count && ', on some runs'
  return ['a stored table', t.source && ` of ${t.source}`, t.grain?.length > 0 && ` by ${t.grain.join(', ')}`, some]
}

/** The run after a publish times both versions: the one it started from, which has the new table, and the one before. */
const timingTable = (rows, r) => { const slowest = (q) => Math.max(...rows.filter((x) => x.query_id === q.query_id).map((x) => x.avg_ms ?? 0)); return rows.length ? table([
  { h: 'Query', get: (q) => [h('code', {}, q.query_text || q.query_id), q.runs_per_day != null && h('div', { cls: 'small muted' }, `${plural(q.runs_per_day, 'run')} a day`)] },
  r && new Set(rows.map((q) => q.model_version)).size > 1 && { h: 'Version', get: (q) => (q.model_version === r.base_model_version ? 'now' : 'before') },
  { h: 'Answered by', get: answeredBy },
  { h: 'Time', n: true, get: (q) => ms(q.avg_ms) ?? tag('failed', 'bad') }, { h: 'Data read', n: true, get: (q) => (q.avg_ms == null ? '' : bytes(q.avg_bytes) ?? 'not known') },
  { h: 'Est. cost a run', n: true, get: (q) => (q.avg_ms == null ? '' : usd(q.avg_est_usd ?? q.avg_est_compute_usd)) },
  { h: 'Failed', n: true, get: (q) => (q.failed_count ? `${q.failed_count} of ${q.timing_count}` : 'none') }].filter(Boolean), [...rows].sort((a, b) => slowest(b) - slowest(a) || cmp(a.query_id, b.query_id) || (a.model_version === r?.base_model_version) - (b.model_version === r?.base_model_version))) : none('No query has been timed yet.') }

// ---- Question

async function question(page, { target, runs }, id, runId, model) {
  const versions = await ask(goldensOf(target))
  const all = versions.filter((g) => g.is_current)
  const g = id ? all.find((x) => x.question_id === id) : all[0]
  const q = g?.question_id ?? id
  if (!q) return page.append(h('h1', {}, 'Questions'), none('This package has no questions with a golden yet.'))
  const newest = newestOf(runs, 'quality')
  runId ??= newest?.run_id
  model ??= newest?.final_model_version
  const at = runs.find((r) => r.run_id === runId)
  const history = () => ask(rowsOf('question_results', `question_id = ${lit(q)}, ${inTarget(target)}`, `run_started_at, run_id, model_version, side, candidate_n, change_title,
    result, search_result, tries_right, tries_scored, cause, fix_owner, evidence`, 'run_started_at desc, run_id, candidate_n desc, model_version'))
  page.append(picker('Question', all.map((x) => [href('question', x.question_id), x.question_text || x.question_id]), href('question', q)), h('h1', {}, g?.question_text ?? q),
    section('Golden', null, async () => g, () => (g ? [h('p', { cls: 'small muted' }, `Version ${g.version}, ${g.status}${g.approved_by ? ` by ${g.approved_by}, ${day(g.approved_at)}` : ''}`), goldenBody(g)] : none('This question has no golden.'))),
    section('Its result each time', 'Newest first. Open one to read its tries below.', history, (rows) => (rows.length ? table([
      { h: 'Model', get: (r) => (r.run_id === runId && r.model_version === model ? h('strong', {}, `${modelName(r)} (shown below)`) : link(modelName(r), 'question', q, r.run_id, r.model_version)) },
      { h: 'Run', get: (r) => link(when(r.run_started_at), 'run', r.run_id) }, { h: 'Search', get: (r) => SEARCHED[r.search_result] },
      { h: 'Answer', get: (r) => [word(r.result), r.tries_scored > 0 && ` ${r.tries_right} of ${r.tries_scored}`] },
      { h: 'Why it is not right', get: (r) => [whyNot(r), r.evidence && h('div', { cls: 'small muted' }, r.evidence)] }], rows) : none('It has not been asked yet.'))))
  if (!runId || !model) return
  const where = ofTry(runId, model, q)
  page.append(section('Each try', `On model ${version(model)}${at ? `, in the run of ${when(at.started_at)}` : ''}.`, () => Promise.all([
    ask(rowsOf('tries', where, 'try_n, status, answer_text, final_query, answer_seconds, usd, outcome, judge_reason, golden_doubted, doubt_reason, golden_version, golden_value', 'try_n')),
    ask(rowsOf('searches', where, 'try_n, search_n, sent_by, targets, returned, found, missing', 'sent_by, try_n, search_n'))]),
  ([tries, searches]) => {
    const again = searches.filter((s) => s.sent_by === 'loop')
    if (tries.length) return [...tries.map((t) => tryCard(t, searches.filter((s) => s.sent_by === 'agent' && s.try_n === t.try_n), g, `${where}, try_n = ${Number(t.try_n)}`)),
      again.length > 0 && h('details', {}, h('summary', {}, 'Searches of earlier tries, sent again on this model before any agent answered'), searchTable(again))]
    return searches.length ? [none('No agent answered on this model. The searches of earlier tries were sent again, to see what came back.'), searchTable(searches)] : none('No try was saved for this question on this model.')
  }))
}

const tryCard = (t, searches, g, where) => h('article', { cls: 'try' },
  h('div', { cls: 'try__head' }, h('h3', {}, `Try ${t.try_n}`), t.outcome ? word(t.outcome, { not_sure: 'the judge is not sure' }) : tag(TRY[t.status] ?? t.status, 'watch'),
    h('span', { cls: 'small muted' }, [t.answer_seconds != null && ms(t.answer_seconds * 1000), t.usd != null && usd(t.usd)].filter(Boolean).join(', '))),
  labelled("The judge's reason", t.judge_reason && text(t.judge_reason)),
  t.golden_doubted && h('p', { cls: 'note' }, 'The judge doubts the golden. The verdict still stands. ', t.doubt_reason),
  g && t.golden_version != null && t.golden_version !== g.version && labelled(`Judged against version ${t.golden_version} of the golden, which has changed since`, text(t.golden_value ?? 'That version was not kept.')),
  labelled('The answer', t.answer_text ? long(t.answer_text, text) : none('None.')),
  labelled('Its last query', t.final_query && long(t.final_query)),
  h('p', { cls: 'label' }, 'What it searched for'), searches.length ? searchTable(searches) : none('No search was saved for this try.'),
  transcript(where))

const askedFor = (s) => { const all = json(s.targets), list = Array.isArray(all) ? all : all?.search_targets
  return Array.isArray(list) ? list.map((t) => h('div', {}, t.search_text ?? 'everything', t.target_type && h('span', { cls: 'muted' }, ` (${t.target_type})`))) : long(s.targets) }
function cameBack(s) {
  if (s.returned == null) return tag('not recorded', 'watch')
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
  const open = (e) => { if (e.target.open && e.target.children.length === 1) e.target.append(section(null, null, () => ask(rowsOf('transcript_steps', where, 'step_n, kind, tool, is_error, text', 'step_n')),
    (steps) => (steps.length ? h('ol', { cls: 'steps' }, steps.map(step)) : none('No transcript was saved for this try.')))) }
  return h('details', { ontoggle: open }, h('summary', {}, 'Read the transcript'))
}

// ---- Change

async function change(page, { target, runs }, runId, n) {
  const list = (await ask(CHANGES)).filter((c) => c.target === target)
  const c = runId ? list.find((x) => x.run_id === runId && String(x.candidate_n) === n) : list[0]
  if (list.length) page.append(picker('Change', list.map((x) => [href('change', x.run_id, x.candidate_n), `${when(x.run_started_at)}, change ${x.candidate_n}: ${brief(x.title)}`]), c && href('change', c.run_id, c.candidate_n)))
  if (!c) return page.append(h('h1', {}, 'Changes'), none(list.length ? 'There is no such change.' : 'No change has been proposed yet.'))
  const where = `run_id = ${lit(c.run_id)}, candidate_n = ${Number(c.candidate_n)}`, stored = c.kind === 'table'
  const detail = () => ask(rowsOf('changes', where, 'candidate_n, diff, table_spec, base_model_version, reason, written_reason, decided_by, decided_at, decided_in_run', 'candidate_n'))
  const from = runs.find((r) => r.run_id === c.run_id)
  const later = c.model_version && runs.filter((r) => r.base_model_version === c.model_version && r.started_at > from.started_at).at(-1)
  const tally = (right, of) => (of ? `${right} of ${of}` : '')
  page.append(h('h1', {}, c.title), h('p', { cls: 'lead' }, word(c.result, RESULT), stored ? ' A stored table.' : ' An edit to the model. ',
    !stored && (c.stage === 'search' ? 'It was tested on search alone: did every needed field come back. No agent answered.' : 'It was tested on answers: did the agent get them right.')),
  section('Why', null, () => detail().then(async ([d]) => [d, await reasonOf(d.reason)]), ([d, reason]) => [
    h('div', {}, d.reason ? wholeReason(reason) : (c.result !== 'undecided' ? 'No reason was recorded.' : stored ? 'It is measured once a person publishes it.' : 'It has not been decided yet.')),
    d.written_reason && h('p', {}, `In their own words: ${d.written_reason}`),
    c.result === 'dropped' && !stored && h('p', { cls: 'muted' }, 'The model was put back as it was before this change.'),
    later && h('p', {}, 'A later run started from the model with this change: ', link(runName(later), 'run', later.run_id), '.'),
    facts([['Proposed in', link(when(c.run_started_at), 'run', c.run_id)], ['Decided', d.decided_at && link(when(d.decided_at), 'run', d.decided_in_run || c.run_id)], ['Decided by', WHO[d.decided_by] ?? d.decided_by],
      ['Changes model', version(d.base_model_version)], ['Makes model', version(c.model_version)]])]))
  if (stored) {
    page.append(section('What it stores and costs', `Predicted. Costs are estimates.${buildNote(from)}`, detail, ([d]) => facts([['Stores', c.table_source], ...holds(d.table_spec), ['Size', bytes(c.stored_bytes)], ['One build reads', bytes(c.build_bytes)],
      ['One build costs', usd(c.est_build_usd)], ['Predicted to save', c.predicted_ms_saved_per_day != null && `${saved(c.predicted_ms_saved_per_day)} of query time a day`], ['Built again', c.refreshes_per_day != null && `${plural(c.refreshes_per_day, 'time')} a day`], ['Saves a day, after builds', usd(c.est_usd_per_day_saved)]])),
    section('What it did to each query', null, () => ask(queryChangesOf(target)), (rows) => [queryTable(rows.filter((r) => r.run_id === c.run_id && r.candidate_n === c.candidate_n)), h('p', { cls: 'small muted' }, costNote(from))]))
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
    positions(() => ask(POSITIONS).then((rows) => [c.base_model_version, c.model_version].map((m) => { const of = rows.filter((r) => r.run_id === c.run_id && r.model_version === m)
      return (c.stage === 'search' && of.find((r) => r.sent_by === 'loop')) || of.find((r) => r.sent_by === 'agent') || of[0] }).filter(Boolean)), (r) => (r.model_version === c.model_version ? 'With it' : 'Before')))
  }
  page.append(section('What changed', null, detail, ([d]) => (d.diff ? long(d.diff, diff, 6000) : none('No text of the change was saved.'))))
}

/** What a stored table holds, a line for each part of its plan. */
const PART = { kind: 'Kind', name: 'Name', form: 'Form', grain: 'One row for each', measures: 'Adds up', filters: 'Only rows where', may: 'May also answer' }
const holds = (spec) => { const parts = json(spec)
  return parts ? Object.entries(parts).filter(([k, v]) => k !== 'source' && v != null && v.length !== 0).map(([k, v]) => [PART[k] ?? k, k === 'may' ? plural([].concat(v).length, 'other query', 'other queries') : [].concat(v).map((x) => (typeof x === 'string' ? x : JSON.stringify(x))).join(', ')]) : [] }

const diff = (all) => h('pre', { cls: 'code' }, all.split('\n').map((l) => h('span', { cls: /^\+(?!\+\+)/.test(l) ? 'add' : /^-(?!--)/.test(l) ? 'del' : null }, `${l}\n`)))

// ---- Latency

async function latency(page, { target, runs }) {
  const title = h('h1', {}, 'How fast are the queries?'), newest = newestOf(runs, 'latency')
  page.append(title, h('p', { cls: 'lead' }, 'The logged queries that take the most time, timed on the model as it is and with each stored table.'))
  if (!newest) return page.append(none('No latency run has finished yet.'))
  const tables = () => ask(CHANGES).then((rows) => rows.filter((c) => c.target === target && c.kind === 'table'))
  page.append(
    section('Before, predicted and measured', null, () => Promise.all([tables(), ask(queryChangesOf(target)), ask(timingsOf(`${inTarget(target)}, is_now`))]), ([list, rows, now]) => {
      const of = (c) => ofChange(rows, c)
      // The newest table that was measured, or else the one that was picked, before any that was only offered.
      const c = list.find((x) => of(x).some((r) => r.candidate_ms != null)) ?? list.find((x) => of(x).length && x.result !== 'dropped') ?? list.find((x) => of(x).length)
      // The newest run may have looked and found no table worth building. Its reason is the answer, so it is said here.
      const found = newest.kind !== 'improve_latency' || list.some((x) => x.run_id === newest.run_id || x.decided_in_run === newest.run_id)
      const why = !found && newest.stop_reason && h('p', {}, link(runName(newest), 'run', newest.run_id), ` proposed no table: ${newest.stop_reason.split('. ')[0]}.`)
      if (!c) return why || none('No stored table has been proposed yet, so there is nothing to compare.')
      const mine = of(c), timed = mine.filter((r) => r.candidate_ms != null), use = timed.length ? timed : mine
      // A total is known only when every query's part of it is. A query the table was not predicted to serve is counted as unchanged.
      const total = (f) => (use.some((r) => f(r) == null) ? null : sum(use, f))
      const cards = [['Time to run each query once', 'ms', '', () => 1, ms], ['Data read, running each once', 'bytes', '', () => 1, bytes], ['Query cost a day, estimated', 'usd', 'est_', (r) => r.runs_per_day, usd]].map(([label, unit, est, times, show]) => {
        const at = (side, r) => r[`${est}${side}_${unit}`] ?? (est ? r[`est_${side}_compute_usd`] : null), all = (get) => total((r) => { const v = get(r), n = times(r); return v == null || n == null ? null : v * n })
        const was = all((r) => at('base', r)), predicted = all((r) => (r.predicted_ms == null ? at('base', r) : at('predicted', r))), now = timed.length ? all((r) => at('candidate', r)) : null
        const unknown = unit === 'usd' ? usd(null) : 'not known'
        return { label, now: show(timed.length ? now : was) === null || (timed.length ? now : was) == null ? unknown : show(timed.length ? now : was), tone: now != null && was != null ? (now < was ? 'good' : now > was ? 'bad' : '') : '',
          was: timed.length ? was != null && `${show(was)} before` : 'now, before it is built', more: predicted != null && `${show(predicted)} predicted` }
      })
      const moved = (m) => timed.filter((r) => r.move === m).length, changed = timed.filter((r) => r.same_rows === false).length
      if (timed.length) title.textContent = `${moved('faster')} of ${plural(mine.length, 'query', 'queries')} got faster${moved('slower') ? `, ${moved('slower')} slower` : ''}${c.result === 'kept' ? '' : c.result === 'dropped' ? ', but the table was dropped' : ', not decided yet'}`
      const answered = c.decided_in_run === newest.run_id ? now.filter((q) => q.stored_table_count > 0).length : null
      return [why, h('p', {}, 'With ', changeLink(c), ' ', word(c.result, RESULT), ` It ${timed.length ? 'was' : 'is'} predicted to serve ${servedBy(mine).length} of ${plural(mine.length, 'query', 'queries')}${timed.length && answered != null ? `, and served ${answered}` : ''}.${changed ? ` ${plural(changed, 'query', 'queries')} gave a different answer with it.` : ''}`), numbers(cards),
        h('p', { cls: 'small muted' }, costNote(runs.find((r) => r.run_id === c.run_id))), queryTable(mine)]
    }),
    section('Stored tables', `What each would take to build, and save. Predicted. Costs are estimates.${buildNote(newest)}`, tables, (list) => (list.length ? table([
      { h: 'Table', get: changeLink }, { h: 'Result', get: (c) => word(c.result, RESULT) },
      { h: 'Queries it serves', n: true, get: (c) => c.predicted_query_count ?? '' }, { h: 'Time saved a day', n: true, get: (c) => saved(c.predicted_ms_saved_per_day) }, { h: 'Size', n: true, get: (c) => bytes(c.stored_bytes) ?? 'not known' }, { h: 'Builds a day', n: true, get: (c) => c.refreshes_per_day ?? 'not known' },
      list.some((c) => c.build_bytes != null) && { h: 'One build reads', n: true, get: (c) => bytes(c.build_bytes) ?? 'not known' },
      ...(list.some((c) => c.est_build_usd != null) ? [{ h: 'One build costs', n: true, get: (c) => usd(c.est_build_usd) }, { h: 'Saves a day, after builds', n: true, get: (c) => usd(c.est_usd_per_day_saved) }] : [])].filter(Boolean), list) : none('None has been proposed.'))),
    section('Every query now', ['Slowest first, from ', link(runName(newest), 'run', newest.run_id), '.'], () => ask(timingsOf(`${inTarget(target)}, is_now`)), timingTable))
}

const ofChange = (rows, c) => rows.filter((r) => r.run_id === c.run_id && r.candidate_n === c.candidate_n)
/** The queries a table was predicted to answer. The others are timed too, to see that they did not get worse. */
const servedBy = (rows) => rows.filter((r) => r.predicted_ms != null)
const saved = (v) => (v == null ? 'not known' : v < 0 ? `${ms(-v)} more` : ms(v))

const MEASURED = ['Time', 'Data read', 'Est. cost']
const three = (lines, shown) => lines.map((l, i) => shown[i] && h('span', { cls: 'three', 'data-l': MEASURED[i] }, l))
function queryTable(rows) {
  if (!rows.length) return none('No query has been compared yet.')
  const known = (...units) => rows.some((r) => ['base', 'predicted', 'candidate'].some((side) => units.some((u) => r[u.replace('*', side)] != null)))
  // Data read that is only predicted compares with nothing, so it is left to the table's own page.
  const shown = [true, rows.some((r) => r.base_bytes != null || r.candidate_bytes != null), known('est_*_usd', 'est_*_compute_usd')]
  const cell = (side, missing) => (r) => (r[`${side}_ms`] == null ? h('span', { cls: 'muted' }, missing) : three([ms(r[`${side}_ms`]), bytes(r[`${side}_bytes`]) ?? 'not known', usd(r[`est_${side}_usd`] ?? r[`est_${side}_compute_usd`])], shown))
  return table([{ h: 'Query', get: (r) => [h('code', {}, r.query_text || r.query_id), r.runs_per_day != null && h('div', { cls: 'small muted' }, `${plural(r.runs_per_day, 'run')} a day`)] },
    { h: 'Each run', get: () => h('span', { cls: 'muted' }, three(MEASURED, shown)) },
    { h: 'Before', n: true, get: cell('base', 'not timed') }, { h: 'Predicted', n: true, get: cell('predicted', 'no change') }, { h: 'Measured', n: true, get: cell('candidate', 'not yet') },
    { h: 'Result', get: (r) => [word(r.move, MOVE), r.same_rows === false && h('div', { cls: 'small bad' }, 'its answer changed')] }], [...rows].sort((a, b) => (b.predicted_ms != null) - (a.predicted_ms != null) || (b.base_ms ?? 0) - (a.base_ms ?? 0) || cmp(a.query_id, b.query_id)))
}

// ---- the frame

const PAGES = { '': overview, set, run, question, change, latency }
const NAV = { '': 'Overview', set: 'Set', run: 'Runs', question: 'Questions', change: 'Changes', latency: 'Latency' }
let drawing = 0

async function show() {
  const [name, ...rest] = location.hash.replace(/^#\/?/, '').split('/').map(decodeURIComponent).map((p) => p || undefined)
  const mine = ++drawing, draw = PAGES[name ?? ''] ?? overview, main = document.getElementById('page')
  document.getElementById('nav').replaceChildren(...Object.entries(NAV).map(([p, label]) => h('a', { href: href(p), 'aria-current': PAGES[p] === draw && 'page' }, label)))
  // The Overview's own questions go out beside the one every page needs, not after it.
  if (draw === overview) for (const q of [SEARCH_SCORES, ANSWER_SCORES, CHANGES, APPROVALS]) ask(q).catch(() => {})
  main.replaceChildren(h('p', { cls: 'wait' }, 'Loading'))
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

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
import { ask, bytes, code, compares, count, day, facts, failed, h, json, layOut, lit, long, malloy, ms, numbers, oncePerEdit, picker, percent, plainCode, plural, prose, rate, section, share, sum,
  table, tag, tellApart, text, usd, when, worstFirst } from './lib.js'

// ---- the queries

const RUNS = `run: runs -> {
  select: run_id, kind, loop, target, status, stop_reason, started_at, run_minutes, base_model_version, final_model_version,
    set_version, answerer, judge, search_mode, server_version, loop_version, query_ids, served_version, usd_per_tib, usd_per_compute_hour, goal, is_newest_finished, goldens_to_approve
  order_by: started_at desc, run_id }`
const SCORES = 'run: question_results -> score_by_run'
const SEARCHES = 'run: searches -> search_positions_by_run'
const CHANGES = `run: changes -> {
  select: is_proposal, is_search_edits_together, handed_in_again_as, is_counted, run_id, candidate_n, target, run_started_at, kind, stage, title, result, gained, lost, up_one_try_count, down_one_try_count, holdout_lost, aims, base_model_version, model_version, table_source,
    stored_bytes, build_bytes, build_ms, measured_build_bytes, measured_build_ms, est_build_usd, est_storage_usd_per_day, refreshes_per_day, est_usd_per_day_saved, predicted_query_count, predicted_faster_count, is_best_proposed, measured_query_count, timed_query_count, measured_faster_count, answered_query_count, predicted_ms_saved_per_day, decided_in_run, decided_by, decided_at,
    reason, written_reason, table_spec
  order_by: run_started_at desc, run_id, candidate_n desc }`
const rowsOf = (source, where, fields, order) => `run: ${source} -> { where: ${where}; select: ${fields}; order_by: ${order} }`
const inTarget = (t) => `target = ${lit(t)}`
const ofTry = (run, model, q) => `run_id = ${lit(run)}, model_version = ${lit(model)}, question_id = ${lit(q)}`
/** The text of one change. Only its own page reads it, and it is the longest thing here. */
const diffOf = (c) => rowsOf('changes', `run_id = ${lit(c.run_id)}, candidate_n = ${Number(c.candidate_n)}`, 'candidate_n, diff', 'candidate_n')
const goldenOf = (q) => rowsOf('goldens', `question_id = ${lit(q)}, is_current`, `question_id, version, golden_value, golden_query,
  scoring_notes, own_logic, query_gives, status, approved_by, approved_at`, 'version desc')
/** What each group of goldens is called here, in the order it is shown. The model says which golden is in which (answered_by). */
const ANSWERED = { 'the model alone': 'The query gives the approved value and uses only the model', 'logic in the query': 'The query gives the approved value, with logic it writes itself',
  'another value': 'The query gives another value', 'no query': 'No query runs on the model', 'only a rubric': 'Only a rubric: no value and no query to run' }
const queryChangesOf = (c) => rowsOf('query_changes', `run_id = ${lit(c.run_id)}, candidate_n = ${Number(c.candidate_n)}`, `query_id, query_text, runs_per_day, base_ms,
  predicted_ms, candidate_ms, base_bytes, predicted_bytes, candidate_bytes, est_base_usd, est_predicted_usd, est_candidate_usd,
  est_base_compute_usd, est_predicted_compute_usd, est_candidate_compute_usd, same_rows, move, base_at_least_ms, answers_only_with_change, calls_with_change, failed_calls_with_change, error_before, error_with_change, is_predicted_faster, is_answered_by_table`, 'query_id')
/** A question's text and, when the answer depends on who asks, the givens it was asked with. */
const askedAs = (q) => (q.question_text || q.question_id) + (q.givens ? ` (asked with ${Object.entries(JSON.parse(q.givens)).map(([k, x]) => `${k} = ${JSON.stringify(x)}`).join(', ')})` : '')
const questionChangesOf = (where) => rowsOf('question_changes', where, 'question_id, question_text, givens, split, base_right, base_tries, candidate_right, candidate_tries, move, aimed, doubted', 'question_id')
const timingsOf = (where) => `run: query_timings -> { where: ${where}; group_by: model_version, query_id, query_text, runs_per_day
  aggregate: median_ms, median_bytes, median_est_usd, median_est_compute_usd, timing_count, failed_count, an_error, stored_table_count, answering_table; order_by: median_ms desc, query_id, model_version }`

// ---- words

/** Why a needed field did not come back on a try, as the judge said. The two are mended in different places. */
const MISSED = { 'NEVER-ASKED': 'never asked for', 'NOT-RETURNED': 'asked for, and not returned' }
/** What a reader with no results yet can do about it. */
const TO_START = 'To measure quality, a package needs questions with approved goldens. Run Measure quality: if there are none, it proposes some for you to approve.'
const TO_TIME = 'Run Measure latency: it reads the queries people ran, and times them.'
const KIND = { measure_quality: 'Measure quality', improve_quality: 'Improve quality', measure_latency: 'Measure latency', improve_latency: 'Improve latency' }
const STATUS = { running: 'still going', ended: 'finished', waiting_for_person: 'waiting for a person', failed: 'failed' }
const RESULT = { waits: 'waits for a person', undecided: 'not decided yet', taken_out: 'kept on search, then taken out' }
const MOVE = { same: 'no change', not_compared: 'not compared', noisy: 'too noisy to tell', cached: 'not compared: the database answered from its cache', not_measured: 'not measured yet' }
/** What search did for a question. Why it was not measured is said on each try. */
const SEARCHED = { found: 'every field', sometimes: 'on some tries', missed: 'not every field' }
/** The questions a search score leaves out, counted by why. */
const NOT_SEARCHED = { no_field_named_count: 'the golden named no field to look for at the time', search_failed_count: 'a search failed, or was ranked in another way than the others', no_search_count: 'the agent sent no search' }
const leftOut = (score) => Object.entries(NOT_SEARCHED).filter(([k]) => score?.[k]).map(([k, why]) => ` ${plural(score[k], 'question')} not measured: ${why}.`).join('')
const TRY = { cut_off: 'cut off before it answered', error: 'failed', not_counted: 'not counted: it used something it may not', ok: 'not judged yet' }
const PARTS = { holdout: 'held out' }
const WHO = { script: 'the keep rule', agent: 'the agent', person: 'a person' }
const ORIGIN = { log: 'the logs', person: 'a person', import: 'an import' }
const GOOD = ['kept', 'right', 'gained', 'faster', 'approved'], BAD = ['wrong', 'lost', 'slower', 'failed']
const PLAIN = ['dropped', 'taken_out', 'proposed', 'same', 'not_compared', 'ended', 'retired']
/** A stored word as a coloured tag, in plain words. */
const word = (v, words = {}) => v != null && tag(words[v] ?? v, GOOD.includes(v) ? 'good' : BAD.includes(v) ? 'bad' : PLAIN.includes(v) ? '' : 'watch')

const href = (...parts) => `#/${parts.map((p) => encodeURIComponent(p)).join('/')}`
const link = (label, ...parts) => h('a', { href: href(...parts) }, label)
const runName = (r) => `${KIND[r.kind] || r.kind}, ${when(r.started_at)}`
/** A model version: a long hash is cut to tell it apart by, a release number is shown whole. */
const version = (v) => (/^[0-9a-f]{13,}$/.test(v) ? v.slice(0, 12) : v)
const onDate = (v, ...parts) => h('a', { href: href(...parts), cls: 'date' }, when(v))
/** A sentence's first letter. A name with an underscore or a dot stays as it is written. */
const cap = (s) => s?.replace(/^[a-z]+(?=[\s,:]|$)/, (w) => w[0].toUpperCase() + w.slice(1))
/** A title cut to a line or so for a list. The change's own page has all of it. */
const brief = (s) => (s?.length > 90 ? `${s.slice(0, 88).replace(/\s+\S*$/, '').replace(/([,:;]|\s(and|so|add|with|holding|the|a|an|to|of|in|for|is|that|which))+$/, '')}\u00a0...` : s)
const queryName = (r) => r.query_text?.replace(/^run:\s*/, '') ?? r.query_id
const namesOf = (rows) => new Map(rows.map((q) => [q.query_id, `"${brief(queryName(q))}"`]))
const namedIn = (said, rows) => { const names = namesOf(rows); return said.replace(/\bq[0-9a-f]{10}\b/g, (id) => names.get(id) ?? id) }
/** The loop's words, as a person says them: its own names for things, and its counts, are written out. */
const plain = (said) => cap(said.replace(/\bcandidate (\d+)/g, 'change $1').replace(/\bRun \d{14}_\w+/g, 'A later run').replace(/\.\.(?=\s)/g, '.')
  .replace(/every needed field came back on more tries for no question and on fewer for none, of (\d+) questions/, 'search returned every needed field no more often than before, on the $1 questions')
  .replace(/(\d+) golden\(s\) doubted, and the result is the same without them/, (_, n) => `the judge doubts ${plural(Number(n), 'golden')}, and the result is the same without ${n === '1' ? 'it' : 'them'}`)
  .replace(/(\d+) ([\w-]+ )?(question|golden)\(s\)/g, (_, n, kind = '', noun) => plural(Number(n), kind + noun)))
/** The same, with each question named by its text. A list of them after a count is left out: the page has the table. */
function plainFor(said, questions) {
  const text = new Map(questions.map((q) => [q.question_id, askedAs(q)])), ids = [...text.keys()].sort((a, b) => b.length - a.length)
  if (!ids.length) return plain(said)
  const one = `(?:${ids.map((x) => x.replace(/[^\w-]/g, '\\$&')).join('|')})(?![\\w-])`
  return plain(said.replace(new RegExp(` \\(${one}(?:, ${one})*\\)`, 'g'), '').replace(new RegExp(one, 'g'), (id) => `"${text.get(id)}"`))
}
const TRIED = /^the last \d+ answer edits were not kept(; candidate \d+ waits for a person)?[.;]?\s*/
/** The loop's own count is of edits tested on answers. Every page counts each edit of a run once, as its list of changes does. */
const withoutTried = (said) => (said ?? '').replace(TRIED, '')
/** Not one: a row that only says that a person's word is needed. It made no model. */
const isEdit = (c) => c.kind !== 'table' && (c.model_version ?? c.base_model_version) !== c.base_model_version
/** What such rows are called, wherever they are counted or listed. */
const WORD = "needs a person's word", wordNeeded = (n) => (n === 1 ? `1 fix ${WORD}` : `${n} fixes need a person's word`)
/** What became of a change, as a tag. */
const became = (c) => word(c.result, c.kind !== 'table' && !isEdit(c) ? { ...RESULT, waits: WORD } : RESULT)
function editsTried(changes) {
  const rows = oncePerEdit(changes).filter((c) => c.is_proposal && c.kind !== 'table'), edits = rows.filter(isEdit), n = (x) => edits.filter((c) => c.result === x).length, words = rows.length - edits.length
  return `${[`${plural(edits.length, 'edit')} tried`, `${n('kept')} kept`, n('taken_out') && `${n('taken_out')} kept on search, then taken out`, n('waits') && `${n('waits')} waiting for a person`].filter(Boolean).join(', ')}. ${words ? `${wordNeeded(words)}. ` : ''}`
}
/** The loop's reason, cut after a sentence when it is long. It names queries by id: rows that hold their text turn the ids
 *  into it, and a list of three or more, or one with no text at hand, is counted. */
function reasonOf(said, rows = []) {
  if (!said || said === 'measured') return ''
  said = plain(said)
  const names = namesOf(rows), all = namedIn(said, rows)
  const parts = said.replace(/(queries): q[0-9a-f]{10}(, q[0-9a-f]{10})*/g, '$1').replace(/\bq[0-9a-f]{10}(, q[0-9a-f]{10})*/g, (list) => { const ids = list.split(', ')
    return ids.length > 2 || ids.some((id) => !names.has(id)) ? plural(ids.length, 'query', 'queries') : ids.map((id) => names.get(id)).join(', ') }).split(/(?<=\.)\s+/)
  let n = 1
  while (n < parts.length && parts.slice(0, n + 1).join(' ').length <= 400) n++
  const start = parts.slice(0, n).join(' ')
  return [start, start !== all && h('details', {}, h('summary', {}, 'Read the whole reason'), h('p', {}, all))]
}

/** What a latency run says when tables would help and none has a place to be stored, or null for any other run. The loop writes one
 *  text: how many would help, why none can be built, what a person has to do, and each table with its queries and their times. An older
 *  loop named one table and gave no times. A reader is told what would help and who has to choose; how to set it is behind a line. */
function noPlace(run) {
  const said = run?.stop_reason ?? '', found = said.match(/(?:^|\. )((\d+) tables? would help, and none can be picked.*)/s)
  if (!found) return null
  const rest = found[1], n = Number(found[2]), before = said.slice(0, said.length - rest.length).trim(), refused = /the dataset \S+ cannot be used/.test(rest)
  const list = rest.split('The tables: ')[1] ?? ''
  const helped = [...list.matchAll(/(?:^|; )([^;]+?): ((?:q[0-9a-f]{10} \([^)]*\)(?:, )?)+)/g)].flatMap(([, title, queries]) =>
    [...queries.matchAll(/(q[0-9a-f]{10}) \((.*?) now, (.*?) predicted\b/g)].map(([, query_id, now, predicted]) => ({ title, query_id, now, predicted })))
  const old = [...(rest.match(/no place to store it is set: (.+?)\. /)?.[1] ?? '').matchAll(/(?:^|; )([^;]+?) \((q[0-9a-f]{10}(?:, q[0-9a-f]{10})*)\)/g)].map(([, title, ids]) => ({ title, queries: ids.split(', ').length }))
  const tables = helped.length ? [...Map.groupBy(helped, (x) => x.title)].map(([title, of]) => ({ title, queries: of.length, now: of[0].now, predicted: of[0].predicted })) : old
  const gain = (t) => `${brief(t.title)} would make ${plural(t.queries, 'query', 'queries')} faster${t.now ? `: ${t.queries > 1 ? 'one ' : ''}from ${t.now} to ${t.predicted}, predicted` : ''}`
  return { helped, before, more: list.match(/; and (\d+) more/)?.[1], note: rest.match(/Then start a new run\. (.+?) The tables: /s)?.[1],
    main: `${plural(n, 'stored table')} would make queries faster, but ${n === 1 ? 'it' : 'none'} can${n === 1 ? 'not' : ''} be built yet. ${refused ? 'Stored tables cannot be written to the warehouse dataset chosen for them, so someone has to choose another.' : `Someone has to choose the warehouse dataset where stored tables may be written${n === 1 ? '' : ', one for all of them'}.`}`,
    gains: tables.map(gain), how: rest.split(' The tables: ')[0] }
}
/** The same, for a page. Where the page has no table of the queries, `gains` lists what each table would do. */
const homelessWords = (x, gains = true) => [x.main, gains && x.gains.length > 0 && h('ul', {}, x.gains.map((g) => h('li', {}, cap(g), '.'))), gains && x.more && `${plural(Number(x.more), 'more table')} would help.`,
  h('details', { cls: 'small' }, h('summary', {}, 'How to set it, for whoever runs the loop'), h('p', {}, x.how))]
/** The tables of such a run, a line for each query one would make faster. */
const helpedTable = ({ helped, more, note }, rows) => helped.length > 0 && [table([
  { h: 'Query', get: (x) => queryLine(rows.find((q) => q.query_id === x.query_id) ?? x) }, { h: 'Table that would help', get: (x) => h('div', { cls: 'tabled' }, x.title) },
  { h: 'Now', n: true, get: (x) => x.now }, { h: 'Predicted', n: true, get: (x) => x.predicted }], helped), (more || note) && h('p', { cls: 'small muted' }, [more && `${plural(Number(more), 'more table')} would help.`, note].filter(Boolean).join(' '))]

const changeLink = (c) => link(brief(cap(c.title)) || `Change ${c.candidate_n}`, 'change', c.run_id, c.candidate_n)
const modelName = (r) => (r.side === 'base' ? 'The model it started from' : `Change ${r.candidate_n ?? ''}: ${brief(cap(r.change_title)) ?? r.model_version}`)
const FIX = { model: 'fix the model', set: 'fix the question or golden', agent: 'the agent', engine: 'the engine' }
/** Why a question was not right. A run that only measures looks for no cause, and an improving one leaves held-out questions alone. */
function whyNot(r, run) {
  if (r.cause === 'not diagnosed' && run?.kind === 'measure_quality') return `This run only measures. ${r.split === 'holdout' ? 'No run looks into a held-out question.' : 'Improve quality finds the cause.'}`
  if (r.cause === 'not diagnosed' && r.split === 'holdout') return 'held out: not looked at'
  return r.cause && `${r.cause.toLowerCase().replaceAll('-', ' ')}${r.fix_owner ? ` (${FIX[r.fix_owner] ?? r.fix_owner})` : ''}`
}
/** What a run's warehouse bills by, and so which of the two costs is shown, with how far to trust it. */
const DATA_READ = 'A cost is an estimate, not a bill: the data read, at least 10 MiB a query, times the price of reading it. Free tiers and discounts are not counted, and a repeat that the warehouse answers from its cache is free.'
const RUNNING_TIME = 'A cost is the low figure, not a bill: the query\'s time times the price of an hour, if the warehouse already runs for other work. A warehouse that runs for these queries only costs more.'
/** BigQuery's list price, which a run there takes when nobody set a price. */
const LIST = 6.25
const priceOf = (r) => (r?.usd_per_tib != null ? `${usd(r.usd_per_tib)} per TiB read${r.usd_per_tib === LIST ? ', BigQuery\'s list price' : ''}` : r?.usd_per_compute_hour != null ? `${usd(r.usd_per_compute_hour)} an hour of running` : 'no price is set')
const costNote = (r) => (r?.usd_per_tib != null ? `${DATA_READ} The price: ${priceOf(r)}.` : r?.usd_per_compute_hour != null ? `${RUNNING_TIME} The price: ${priceOf(r)}.` : 'No price is set for this warehouse, so no cost is shown.')
/** What a list of tables adds about its costs on a warehouse billed by running time. */
const lowNote = (r) => (r?.usd_per_tib == null && r?.usd_per_compute_hour != null ? ' They are the low figures, if the warehouse already runs for other work.' : '')
const GOAL = { faster: 'faster queries', cost: 'a lower cost' }
const none = (words) => h('p', { cls: 'muted' }, words)
const cmp = (a, b) => (a < b ? -1 : a > b ? 1 : 0)
const byModel = (a, b) => (a.candidate_n ?? 0) - (b.candidate_n ?? 0) || cmp(a.model_version, b.model_version)

// ---- what more than one page reads

const newestOf = (runs, loop) => runs.find((r) => r.loop === loop && r.is_newest_finished)
const answerScore = (rows, run, model) => rows.find((r) => r.run_id === run && r.model_version === model)
/** The search score of one model in one run: the agents' own searches when there are any, else the ones sent again. */
const searchScore = (rows, run, model) => rows.filter((r) => r.run_id === run && r.model_version === model).sort((a, b) => cmp(a.sent_by, b.sent_by))[0]

/** What to compare: the newest finished quality run's model now, and the one before it that it may be compared with. `between` says what
 *  lies between the two, and so what may be said of a difference: the edits this run kept, another version of the model that this run
 *  did not make, or nothing, when both scored the same model and a difference can be chance. */
function beforeAndNow(runs) {
  const run = newestOf(runs, 'quality')
  if (!run) return null
  const now = [run.run_id, run.final_model_version]
  if (run.final_model_version !== run.base_model_version) return { run, now, was: [run.run_id, run.base_model_version], since: 'before this run', between: 'edits' }
  const last = runs.slice(runs.indexOf(run) + 1).find((r) => r.loop === 'quality' && r.final_model_version && ['ended', 'waiting_for_person'].includes(r.status))
  if (!last) return { run, now }
  const pinned = { set_version: 'the questions or goldens', answerer: 'the answering model', judge: 'the judging model', search_mode: 'how search runs', server_version: 'the server' }
  const changed = Object.keys(pinned).filter((k) => last[k] !== run[k]).map((k) => pinned[k])
  if (changed.length) return { run, now, why: `Not compared with the run before it, because these changed: ${changed.join(', ')}.` }
  const same = last.final_model_version === run.final_model_version
  return { run, now, last, was: [last.run_id, last.final_model_version], between: same ? 'nothing' : 'model', since: `in the run before, on ${same ? 'the same' : 'another version of the'} model` }
}

function headline(now, was, between) {
  if (!now) return 'The newest quality run has no answers yet'
  const right = `${now.right_count} of ${plural(now.question_count, 'question')} right`
  if (!was || was.question_count !== now.question_count) return right
  if (between === 'nothing') return right
  const d = now.right_count - was.right_count
  if (between === 'edits' && !d && was.search_known_count === now.search_known_count && now.searched_right_count > was.searched_right_count) return `Search found more, answers stayed the same: ${right}`
  if (between === 'model') return d ? `${right}, ${d > 0 ? 'up' : 'down'} from ${was.right_count}. The model changed between the two runs` : right
  return d > 0 ? `Quality improved: ${right}, up from ${was.right_count}` : d < 0 ? `Quality fell: ${right}, down from ${was.right_count}` : `Quality has not changed: ${right}`
}

/** What a reader may make of two runs' scores, when no edit of a run lies between them. */
function betweenRuns({ last, between }, now, was) {
  if (!last || !now || !was) return null
  const same = was.question_count === now.question_count && was.right_count === now.right_count
  return [link(runName(last), 'run', last.run_id), between === 'nothing' ? ` gave ${same ? 'the same score' : `${was.right_count} of ${was.question_count}`} on the same model. No edit was kept between the two runs${same ? '' : ', so the difference can be chance'}.`
    : ` scored another version of the model, ${was.right_count} of ${was.question_count}. The model changed between the two runs.`]
}

function scoreCard(label, now, was, { since, between }, key, of, more) {
  // A score over no questions measured nothing: no golden names a field, say.
  if (!now?.[of]) return { label, more, now: 'not measured' }
  const same = between === 'edits' && was && was[of] === now[of]
  return { label, more, now: `${now[key]} of ${now[of]}`, was: was && `${was[key]} of ${was[of]} ${since}`,
    tone: same ? (now[key] > was[key] ? 'good' : now[key] < was[key] ? 'bad' : '') : '' }
}

/** Search and answers side by side, for each model of a run. */
function scoreTable(search, answers, runs, changes) {
  const models = new Map([...search, ...answers].map((r) => [`${r.run_id}\n${r.model_version}`, r]))
  const rows = [...models.values()]
  if (!rows.length) return none('Nothing has been measured yet.')
  // A run that is still going has judged only some tries of the model it is on: a score out of every question would mislead.
  const going = (r) => runs.some((x) => x.run_id === r.run_id && x.status === 'running') && (r.candidate_n == null ? !rows.some((x) => x.run_id === r.run_id && x.candidate_n != null) : r.change_result === 'undecided')
  const bar = (r, s, key) => (s && going(r) ? h('span', { cls: 'muted' }, `${s[key]} so far`) : s ? share(s[key], s.question_count) : h('span', { cls: 'muted' }, 'not measured'))
  // Two changes can make one model: the last search edit and the search edits together, or an edit handed in on search and again on answers. Its line names both.
  const alike = (r) => { const mine = changes.filter((c) => c.run_id === r.run_id && c.model_version === r.model_version && c.model_version !== c.base_model_version).sort((a, b) => a.is_search_edits_together - b.is_search_edits_together || b.candidate_n - a.candidate_n); return r.candidate_n == null ? [] : mine }
  const place = (r) => ({ ...r, candidate_n: alike(r)[0]?.candidate_n ?? r.candidate_n })
  rows.sort((a, b) => cmp(a.run_started_at, b.run_started_at) || cmp(a.run_id, b.run_id) || byModel(place(a), place(b)))
  const named = (r) => { const [c, ...others] = alike(r)
    return [changeLink(c ? { ...c, title: modelName({ ...c, change_title: c.title }) } : { ...r, title: modelName(r) }), others.map((x) => h('div', { cls: 'small muted' }, 'also ', link(`change ${x.candidate_n}`, 'change', x.run_id, x.candidate_n), x.is_search_edits_together ? ', the search edits together' : `, the same edit, tested on ${x.stage === 'search' ? 'search' : 'answers'}`))] }
  return table([
    { h: 'Model', get: (r) => (r.candidate_n == null ? modelName(r) : named(r)) },
    { h: 'Search', get: (r) => bar(r, searchScore(search, r.run_id, r.model_version), 'found_count') },
    { h: 'Answers', get: (r) => bar(r, answerScore(answers, r.run_id, r.model_version), 'right_count') },
    { h: 'Result', get: (r) => word(alike(r)[0]?.result ?? r.change_result, RESULT) }], rows)
}

/** The needed fields that did not come back, those no search asked for apart from those search did not return, for each model of a run. */
function missedTable(rows, models) {
  const at = (r) => models.find((m) => m.model_version === r.model_version) ?? r
  return rows.length ? table([
    { h: 'Model', get: (r) => modelName(at(r)) },
    { h: 'Why', fit: true, get: (r) => MISSED[r.cause] ?? r.cause },
    { h: 'Misses', n: true, get: (r) => r.missing_count },
    { h: 'Fields', get: (r) => r.fields.map((f) => h('div', {}, f.field, h('span', { cls: 'muted' }, ` on ${plural(f.missing_count, 'try', 'tries')}: ${f.right_count} answered right, ${f.wrong_count} wrong`))) }], rows) : none('Every needed field came back, or why one did not is not known.')
}

/** Each run on one line: its scores on the model it started from and on the one it ended on, and what became of its changes. */
function runTable(runs, scores, changes) {
  const fromTo = (r, key, of) => {
    if (r.loop !== 'quality') return ''
    const [was, now] = [r.base_model_version, r.final_model_version].map((m) => m && answerScore(scores, r.run_id, m))
    if (!(was?.[of] || now?.[of])) return h('span', { cls: 'muted' }, 'not measured')
    if (!was) return `${now[key]} of ${now[of]}`
    return !now || r.base_model_version === r.final_model_version ? `${was[key]} of ${was[of]}${r.status === 'running' ? ' so far' : ''}` : was[of] !== now[of] ? `${was[key]} of ${was[of]} to ${now[key]} of ${now[of]}` : `${was[key]} to ${now[key]}, of ${now[of]}`
  }
  const once = oncePerEdit(changes), wordsIn = (r, from) => { const n = once.filter((c) => c[from] === r.run_id && c.result === 'waits' && c.kind !== 'table' && !isEdit(c)).length; return n ? [wordNeeded(n)] : [] }
  const counted = (r, from) => ['kept', 'taken_out', 'dropped', 'waits', 'undecided', 'proposed'].map((x) => [once.filter((c) => c[from] === r.run_id && c.result === x && (x !== 'waits' || c.kind === 'table' || isEdit(c))).length, { waits: 'waiting', undecided: 'not decided', taken_out: RESULT.taken_out }[x] ?? x]).filter(([n]) => n).map((x) => x.join(' ')).concat(wordsIn(r, from)).join(', ')
  const measured = (r) => { const list = changes.filter((c) => c.decided_in_run === r.run_id && c.run_id !== r.run_id); return list.length > 0 && `a stored table measured: ${list.map((c) => ({ waits: 'waits' }[c.result] ?? c.result)).join(', ')}` }
  return table([
    { h: 'Run', get: (r) => [link(runName(r), 'run', r.run_id), r.loop === 'quality' && h('div', { cls: 'small muted' }, [r.search_mode && `${r.search_mode} search`, r.answerer && `answered by ${r.answerer}`].filter(Boolean).join(', '))] },
    { h: 'Search', get: (r) => fromTo(r, 'searched_right_count', 'search_known_count') },
    { h: 'Answers', get: (r) => fromTo(r, 'right_count', 'question_count') },
    { h: 'Changes', get: (r) => [counted(r, 'run_id'), measured(r)].filter(Boolean).join('; ') || 'none' }, { h: 'Status', get: (r) => word(r.status, STATUS) }], runs)
}

/** How high in the results the needed fields came back, for each model. */
const HIGH = 'How high the needed fields came back', HIGH_ABOUT = 'Search returns a list, best first. An agent reads the top of it most.'
const positions = (name = (r) => (r.candidate_n == null ? modelName(r) : changeLink({ ...r, title: modelName(r) }))) => (all) => { const rows = all.filter((r) => searchScore(all, r.run_id, r.model_version) === r && (r.share_at_top != null || r.median_position != null)); return rows.length ? table([
  { h: 'Model', get: name },
  { h: 'First', n: true, get: (r) => percent(r.share_at_top) }, { h: 'In the top five', n: true, get: (r) => percent(r.share_in_top_5) },
  { h: 'Middle position', n: true, get: (r) => r.median_position ?? 'not known' },
  { h: 'Place not known', n: true, get: (r) => percent(r.share_position_unknown) }], rows) : none(!all.length ? 'No search was saved.' : sum(all, (r) => r.failed_searches) ? `Not measured: for ${plural(sum(all, (r) => r.failed_searches), 'search', 'searches')}, the search failed, or was ranked in another way than the others. No other search here was for a golden that names a field.` : 'Not measured: no golden named a field to look for at the time.') }

const things = (c, n) => (n == null ? '' : c.kind === 'table' ? plural(n, 'query', 'queries') : plural(n, 'question'))
/** The questions that moved by one try. The keep rule does not count one try alone as a move, so its own counts leave them out. */
const oneTry = (n, moved) => n > 0 && h('div', { cls: 'small muted' }, `${n} ${moved} by one try`)
/** Changes, a line each. Given a reason, a line says under the title why an edit was not kept. */
const changeTable = (list, why) => (list.length ? table([
  { h: 'Change', get: (c) => [changeLink(c), why && c.kind !== 'table' && ['dropped', 'waits'].includes(c.result) && h('div', { cls: 'small muted' }, why(c))] },
  { h: 'What it is', fit: true, get: (c) => (c.kind === 'table' ? 'a stored table' : !isEdit(c) ? 'a fix with no edit yet' : `an edit, tested on ${c.stage === 'search' || c.on_search_first ? 'search' : 'answers'}${(c.result === 'kept' && c.stage === 'search') || c.on_search_first ? ', then on answers' : ''}`) },
  { h: 'Result', get: became },
  { h: 'Better', n: true, get: (c) => [things(c, c.gained), oneTry(c.up_one_try_count, 'rose')] }, { h: 'Worse', n: true, get: (c) => [things(c, c.lost), c.holdout_lost > 0 && `, and ${c.holdout_lost} held out`, oneTry(c.down_one_try_count, 'slipped')] },
  { h: 'Run', get: (c) => onDate(c.run_started_at, 'run', c.run_id) }], list) : none('No change has been proposed yet.'))

/** A closed line that asks for its rows only when it is opened, once. */
function later(label, load, draw, cls) {
  const open = (e) => { if (e.target.open && e.target.children.length === 1) e.target.append(section(null, null, load, draw)) }
  return h('details', { ontoggle: open }, h('summary', { cls }, label))
}

/** The tries judged right, and how many got no verdict. */
const triesRight = (x) => [x.tries_scored > 0 && `${x.tries_right} of ${x.tries_scored}`, x.tries_asked > x.tries_scored && `${x.tries_asked - x.tries_scored} not scored`].filter(Boolean).join(', ')

/** Rows behind a closed line that counts them. */
const folded = (rows, words, list) => rows.length > 0 && h('details', {}, h('summary', {}, words(rows.length)), list(rows))

/** The stored table that says how speed stands: what the newest run proposed, else the newest table that was measured, or the one that
 *  was picked, before any other. */
function tableToShow(changes, newest) {
  const offered = changes.filter((x) => x.kind === 'table' && x.measured_query_count != null)
  return offered.find((x) => x.run_id === newest.run_id && x.is_best_proposed) ?? offered.find((x) => x.measured_query_count > 0) ?? offered.find((x) => x.result !== 'dropped') ?? offered[0]
}
/** The same in one card, for the Overview, or nothing when no table was measured or would make a query faster. */
function speedCard(changes, runs) {
  const newest = newestOf(runs, 'latency'), c = newest && tableToShow(changes, newest), measured = c?.measured_query_count > 0, n = measured ? c.measured_faster_count : c?.predicted_faster_count
  if (!c || (!measured && !n)) return null
  return { label: 'Queries faster with a stored table', now: `${n} of ${c.timed_query_count}`, was: measured ? c.result === 'kept' ? 'measured, and the table was kept' : `measured. The table ${c.result === 'dropped' ? 'was dropped' : 'is not decided yet'}` : 'predicted. It is not built yet', tone: measured && c.result === 'kept' && n ? 'good' : '',
    more: ['From ', link(runName(runs.find((r) => r.run_id === (measured && c.decided_in_run || c.run_id)) ?? newest), 'run', measured && c.decided_in_run || c.run_id), '. ', link('See each query', 'latency')] }
}

// ---- Overview

async function overview(page, { target, runs }) {
  const mine = (query) => ask(query).then((rows) => rows.filter((r) => r.target === target && r.is_proposal !== false))
  const scores = () => mine(SCORES)
  const pair = beforeAndNow(runs)
  const title = h('h1', {}, pair ? 'Did quality improve?' : 'No quality run has finished yet')
  page.append(title, ...runs.filter((r) => r.status === 'running').map((r) => h('p', { cls: 'note' }, link(runName(r), 'run', r.run_id), ` is still going.${pair ? ' The headline and the two numbers under it are from the last finished run.' : ''}`)))
  // The speed card may fail alone: the quality cards do not wait on what it says.
  const speed = () => mine(CHANGES).then((changes) => speedCard(changes, runs)).catch(() => null)
  if (!pair) page.append(section(null, null, speed, (card) => card && numbers([card])))
  else {
    page.append(section(null, null, () => Promise.all([scores(), speed()]), ([rows, fast]) => {
      const [now, was] = [pair.now, pair.was].map((at) => at && answerScore(rows, ...at))
      title.textContent = headline(now, was, pair.between)
      return [numbers([
        scoreCard('1. Search returned every needed field', now, was, pair, 'searched_right_count', 'search_known_count', `A question counts only when every try did. Checked first: a right answer needs the right fields.${leftOut(now)}`),
        scoreCard('2. The agent answered right', now, was, pair, 'right_count', 'question_count', `A question counts only when every try did.${now?.not_fully_scored_count ? ` ${plural(now.not_fully_scored_count, 'question')} not scored on every try.` : ''}`), fast].filter(Boolean)),
      h('p', { cls: 'small' }, 'Search and answers are from ', link(runName(pair.run), 'run', pair.run.run_id), '. ', pair.why, betweenRuns(pair, now, was))]
    }))
  }
  page.append(
    section('What changed', 'What the last improve run of each kind kept. An edit changes the model. A stored table makes queries faster.', () => mine(CHANGES).then(oncePerEdit), (changes) => {
      const last = ['improve_quality', 'improve_latency'].map((kind) => runs.find((r) => r.kind === kind && ['ended', 'waiting_for_person'].includes(r.status))?.run_id).filter(Boolean), kept = changes.filter((c) => c.result === 'kept' && (last.includes(c.run_id) || last.includes(c.decided_in_run)))
      return changes.length ? [kept.length ? changeTable(kept) : none(last.length ? 'The last improve run of each kind kept no change.' : 'No improve run has finished yet.'), folded(changes.filter((c) => !kept.includes(c)), (n) => `${plural(n, 'other change')}: dropped, not decided, or from an earlier run`, changeTable)] : changeTable([])
    }),
    section('Waiting for a person', null, () => Promise.all([mine(CHANGES), ask(rowsOf('question_results', `${inTarget(target)}, is_now`, 'question_id, question_text, givens, run_id, model_version, result, golden_waits, tries_doubted_current, tries_scored', 'question_id'))]), ([changes, now]) => {
      // Each open matter once, from the newest run that has it. A later run of the same loop settles what it measured again.
      const doubted = now.filter((q) => q.golden_waits), from = (c) => runs.find((r) => r.run_id === c.run_id)
      // The tables a person is asked about are those of the newest run that proposed any: a later run that only measures settles none.
      const asking = runs.find((r) => r.kind === 'improve_latency' && changes.some((c) => c.run_id === r.run_id && c.kind === 'table'))?.run_id
      const asks = (r) => r.run_id === asking && changes.some((c) => c.run_id === asking && ['proposed', 'waits'].includes(c.result))
      const later = (r) => !asks(r) && runs.slice(0, runs.indexOf(r)).some((x) => x.loop === r.loop && ['ended', 'waiting_for_person'].includes(x.status))
      const aims = (c) => (c.aims ?? '').split(/[,\s]+/).filter(Boolean), said = new Set(), right = (q) => now.some((x) => x.question_id === q && x.result === 'right')
      // Search edits wait together, as one.
      const held = changes.filter((c) => c.result === 'waits' && c.stage !== 'search').filter((c) => {
        const about = aims(c), open = c.kind === 'table' ? c.run_id === asking : !later(from(c)) || (!about.length || about.some((q) => !right(q) && !said.has(q) && !doubted.some((x) => x.question_id === q)))
        if (open) about.forEach((q) => said.add(q))
        return open
      })
      const list = runs.filter((r) => r.status === 'waiting_for_person' && !later(r) && ![...held, ...doubted].some((x) => x.run_id === r.run_id)).map((r) => [link(runName(r), 'run', r.run_id), ': ', reasonOf(withoutTried(r.stop_reason)) || 'waits for a person'])
      const speed = newestOf(runs, 'latency'), homeless = speed?.status === 'ended' && noPlace(speed)
      if (homeless) list.push([link(runName(speed), 'run', speed.run_id), ': ', homelessWords(homeless)])
      if (runs[0].goldens_to_approve) list.push([link(`${plural(runs[0].goldens_to_approve, 'golden')} to approve`, 'set')])
      const doubts = (q) => [link(askedAs(q), 'question', q.question_id, q.run_id, q.model_version), ` The judge doubted its golden on ${q.tries_doubted_current} of ${plural(q.tries_scored, 'try', 'tries')}. Is the golden right?`]
      for (const q of doubted) if (!said.has(q.question_id)) list.push(doubts(q))
      const going = (c) => runs.some((r) => r.run_id === c.run_id && r.status === 'running')
      // A change that needs a business meaning has the same words as title and reason. What to decide is in the written reason.
      for (const c of held) list.push([changeLink(c), ', in the run of ', link(when(c.run_started_at), 'run', c.run_id), c.kind === 'table' || isEdit(c) ? ', waits for your decision. ' : `, ${WORD}. `, reasonOf((c.kind === 'table' && runs.find((r) => r.run_id === c.run_id && r.status === 'waiting_for_person')?.stop_reason) || (c.reason === c.title && c.written_reason) || c.reason), doubted.filter((q) => aims(c).includes(q.question_id)).map((q) => h('div', {}, doubts(q)))])
      for (const c of changes) {
        if (c.result === 'undecided' && !going(c) && !later(from(c))) list.push([changeLink(c), ': not decided'])
      }
      return list.length ? h('ul', { cls: 'plain' }, list.map((x) => h('li', {}, x))) : none('Nothing.')
    }),
    section('Each run', 'Newest first. Questions right on every try, on the model the run started from and on the one it ended on. Open a run for the score of each change.', () => Promise.all([scores(), mine(CHANGES)]), ([rows, changes]) => runTable(runs, rows, changes)))
}

// ---- Set

async function set(page, { target }) {
  const title = h('h1', {}, 'The questions and their goldens')
  page.append(title, h('p', { cls: 'lead' }, 'A golden is the right answer to a question. A person approves it, and only then is an answer scored against it.'),
    section('Questions', 'The ones that need attention first. Working questions are used to improve the model. Held-out ones are kept back, to check that an improvement is real.', () => Promise.all([
      ask(rowsOf('questions', inTarget(target), 'question_id, question_text, givens, split, status, origin, times_asked, golden_status, golden_approved_by, golden_approved_at', 'question_id')),
      ask(rowsOf('question_results', `${inTarget(target)}, is_now`, 'question_id, result, run_id, model_version, tries_scored, tries_doubted_current', 'question_id'))]),
    ([questions, results]) => {
      if (!questions.length) return none(`This package has no questions yet. ${TO_START}`)
      const now = new Map(results.map((r) => [r.question_id, r]))
      const used = questions.filter((q) => q.status !== 'retired'), approved = used.filter((q) => q.golden_status === 'approved').length
      const doubted = (q) => now.get(q.question_id)?.tries_doubted_current > 0, check = used.filter(doubted).length
      title.textContent = [plural(used.length, 'question'), approved < used.length ? `${approved} with an approved golden` : !check && 'every golden approved', check > 0 && `${plural(check, 'golden')} to check`].filter(Boolean).join(', ')
      const list = (some) => table([
        { h: 'Question', get: (q) => { const r = now.get(q.question_id)
          return [link(askedAs(q), 'question', q.question_id, ...(r ? [r.run_id, r.model_version] : [])),
            (q.golden_status === 'proposed' || doubted(q)) && later('Show the golden', () => ask(goldenOf(q.question_id)), ([g]) => goldenBody(g), 'small')] } },
        { h: 'Part', fit: true, get: (q) => (q.status === 'retired' ? 'retired' : PARTS[q.split] ?? q.split) },
        { h: 'Came from', fit: true, get: (q) => [ORIGIN[q.origin] ?? q.origin, q.times_asked != null && `, asked ${plural(q.times_asked, 'time')}`] },
        { h: 'Golden', get: (q) => (doubted(q) ? tag(`${q.golden_status}, doubted by the judge on ${now.get(q.question_id).tries_doubted_current} of ${plural(now.get(q.question_id).tries_scored, 'try', 'tries')}`, 'watch') : word(q.golden_status ?? 'none')) },
        { h: 'Approved by', get: (q) => q.golden_approved_by && `${q.golden_approved_by}, ${day(q.golden_approved_at)}` },
        { h: 'Now', get: (q) => word(now.get(q.question_id)?.result) || 'not measured' }], some)
      // What a person may have to act on: a golden the judge doubts or nobody approved, or a question that is not right now. The rest is counted.
      const right = (q) => now.get(q.question_id)?.result === 'right', waits = (q) => doubted(q) || q.golden_status !== 'approved'
      const golden = used.filter(waits).sort((a, b) => doubted(b) - doubted(a)), wrong = used.filter((q) => !waits(q) && now.has(q.question_id) && !right(q)), fine = used.filter((q) => !golden.includes(q) && !wrong.includes(q))
      const shown = (some, words) => some.length > 0 && [h('h3', { cls: 'group' }, `${plural(some.length, 'question')} ${words}`), list(some)]
      return [golden.length + wrong.length ? [shown(golden, 'with a golden that is not approved, or that the judge doubts'), shown(wrong, 'not right on every try yet')] : h('p', {}, 'No question needs attention: every golden is approved, the judge doubts none, and no measured question is wrong or flaky.'),
        folded(fine.filter(right), (n) => `${plural(n, 'question')} answered right, golden approved`, list), folded(fine.filter((q) => !right(q)), (n) => `${plural(n, 'question')} not measured yet, golden approved`, list),
        folded(questions.filter((q) => q.status === 'retired'), (n) => `${plural(n, 'retired question')}`, list)]
    }),
    section('What the model can answer', 'Each golden, held-out ones too, by what its query gave the last time it was run. The approved values stand either way.', () => ask(`run: goldens -> by_answered + { where: ${inTarget(target)} }`),
      (rows) => rows.length > 0 && table([
        { h: 'What the query gives', get: (a) => ANSWERED[a] },
        { h: 'Goldens', fit: true, get: (a) => rows.find((r) => r.answered_by === a)?.golden_count ?? 0 }], Object.keys(ANSWERED))))
}

const labelled = (label, value) => value && [h('p', { cls: 'label' }, label), value]
/** What counts as right, in words. The loop stores it as JSON, with the parts below; anything else is shown as it is. */
function scoring(notes) {
  const n = json(notes)
  if (!n || typeof n !== 'object') return text(notes)
  const shown = (v) => (Array.isArray(v) && v.length === 1 ? shown(v[0]) : v == null ? '' : `: ${typeof v === 'string' ? v : v.constructor === Object && Object.values(v).every((x) => typeof x !== 'object') ? Object.entries(v).map(([k, x]) => `${k} ${x}`).join(', ') : JSON.stringify(v)}`)
  const must = n.mustState
  const lines = [must && `The answer must state ${typeof must === 'string' ? must : JSON.stringify(must)}.`, n.notes,
    ...(n.readings ?? []).map((x) => `Right: ${x.reading ?? 'the answer'}${shown(x.value)}`), ...(n.traps ?? []).map((x) => `Wrong: ${x.name ?? 'a trap'}${shown(x.value)}${x.why ? `. ${x.why}` : ''}`)]
  return [text(lines.filter(Boolean).join('\n')), h('details', {}, h('summary', { cls: 'small' }, 'As it is stored'), code(JSON.stringify(n, null, 2)))]
}
/** A stored result: its rows as a table when it is a few flat rows, else as it is stored. */
function value(stored) {
  const rows = [].concat(json(stored) ?? []), names = Object.keys(rows[0] ?? {})
  const flat = rows.length > 0 && rows.length <= 20 && rows.every((r) => r && typeof r === 'object' && Object.values(r).every((v) => v === null || typeof v !== 'object'))
  return flat ? h('div', { cls: 'narrow' }, table(names.map((n) => ({ h: n, fit: true, get: (r) => (r[n] == null ? '' : String(r[n])) })), rows)) : long(stored, text)
}
const goldenBody = (g) => [labelled('The right answer', g.golden_value && g.golden_value !== 'null' && value(g.golden_value)), labelled('What counts as right', g.scoring_notes && scoring(g.scoring_notes)),
  labelled('The query on the model that gives it', g.golden_query && malloy(g.golden_query)),
  g.query_gives && g.query_gives !== 'the approved value' && h('p', { cls: 'note' }, `On the best model of the last run this query gives ${g.query_gives}. The approved value stands.`),
  labelled('Not defined in the model: custom query logic', g.own_logic && text(g.own_logic))]
/** Whether the answer used the measures of the golden's query. It changes no verdict. */
const USED = (t) => (t.measures === 'all used' ? "It used the measures of the golden's query." : `It did not use ${t.measures}, by search.`)

// ---- Run

/** Each model of a run with its score, and under it its questions: one query for the parts of the page that need either. */
const asked = (r) => ask(`run: question_results -> { where: run_id = ${lit(r.run_id)}; group_by: run_started_at, run_id, side, candidate_n, change_title, change_result, model_version
  aggregate: right_count, question_count; order_by: side, candidate_n, model_version
  nest: questions is { select: question_id, question_text, givens, split, result, search_result, tries_asked, tries_right, tries_scored, cause, fix_owner; order_by: question_id } }`)

async function run(page, { target, runs }, id) {
  const r = id ? runs.find((x) => x.run_id === id) : runs[0]
  page.append(picker('Run', runs.map((x) => [href('run', x.run_id), `${when(x.started_at)}: ${KIND[x.kind] || x.kind}`]), r && href('run', r.run_id)))
  if (!r) return page.append(h('h1', {}, 'Runs'), none(`There is no run ${id} for ${target}.`))
  const why = h('div', { cls: 'lead' }), say = (rows, tried) => why.replaceChildren(...[word(r.status, STATUS), ' ', tried, reasonOf(noPlace(r)?.before ?? (tried ? withoutTried(r.stop_reason) : r.stop_reason), rows), noPlace(r) && homelessWords(noPlace(r))].flat(9).filter(Boolean))
  say([], r.kind === 'improve_quality' && ' ')   // its count of edits comes with the changes
  page.append(h('h1', {}, runName(r)), why,
    ...(r.status === 'running' ? [h('p', { cls: 'note' }, 'This run is still going. What it has saved so far is below, and may be part of a measurement.')] : []),
    facts([['Started', when(r.started_at)], ['Took', r.run_minutes == null ? null : `${Math.round(r.run_minutes)} min`], ['Answered by', r.answerer], ['Judged by', r.judge], ['Search', r.search_mode], ['Price', r.loop === 'latency' ? priceOf(r) : null], ['Goal', r.loop === 'latency' ? GOAL[r.goal] : null]]),
    h('details', { cls: 'small' }, h('summary', {}, 'The versions it ran on'), facts([['Model at the start', version(r.base_model_version)], ['Model at the end', version(r.final_model_version)], ['Published version timed', r.served_version], ['Server', r.server_version], ['Loop', version(r.loop_version)]])))
  if (r.loop === 'latency') {
    page.append(section('Queries', ['Queries that failed come first, then any a stored table answers, then the slowest. A time is the middle of 3 tries. ', costNote(r)], () => ask(timingsOf(`run_id = ${lit(r.run_id)}`)), (rows) => { say(rows); return [timings(rows, r), notTimed(r, rows)] }))
  } else {
    const searched = () => ask(SEARCHES).then((rows) => rows.filter((x) => x.run_id === r.run_id))
    const models = () => asked(r), changes = () => ask(CHANGES).then((rows) => rows.filter((c) => c.run_id === r.run_id))
    page.append(
      section('Score', 'Search: every needed field came back, on every try. Answers: right on every try.', () => Promise.all([searched(), models(), changes()]), ([s, a, c]) => scoreTable(s, a, runs, c)),
      section('Needed fields that did not come back', ['Asked for, and not returned: a matter of names and descriptions in the model. ', 'Never asked for: a matter of what the agent searches for, or of a model that says nothing of the field.'],
        () => Promise.all([ask(`run: missed_fields -> by_cause + { where: run_id = ${lit(r.run_id)} }`), models()]), ([rows, all]) => missedTable(rows, all)),
      section('Each question', 'Tries right, of the tries judged, on each model. The ones that were ever not right come first. Open one to read its tries.', () => models().then((all) => all.flatMap(({ questions, ...m }) => questions.map((q) => ({ ...m, ...q }))).sort((a, b) => cmp(a.question_id, b.question_id))), questionGrid(r)))
  }
  page.append(section('Changes it proposed or decided', null, () => Promise.all([ask(CHANGES), r.loop === 'quality' ? asked(r).catch(() => []) : []]), ([all, models]) => { const list = all.filter((c) => c.run_id === r.run_id || c.decided_in_run === r.run_id), questions = models.flatMap((m) => m.questions); if (r.kind === 'improve_quality') say([], editsTried(list)); return [
    changeTable(oncePerEdit(list).filter((c) => c.is_proposal), (c) => plainFor((c.reason === c.title && c.written_reason) || c.reason || '', questions).split('; ')[0]),
    // Where the agent found no edit to make, its reason is worth reading, and it is not a change.
    list.filter((c) => !c.is_proposal && c.written_reason).map((c) => h('p', {}, `No edit was found to make on ${c.stage === 'search' ? 'search' : 'answers'}. In the agent's words: ${plainFor(c.written_reason, questions)}`))] }))
  if (r.loop === 'quality') page.append(h('section', {},
    later(HIGH, () => ask(SEARCHES).then((rows) => rows.filter((x) => x.run_id === r.run_id)), (all) => [h('p', { cls: 'muted' }, HIGH_ABOUT), positions()(all)]),
    later('What the run cost', () => ask(`run: tries -> { where: run_id = ${lit(r.run_id)}; aggregate: try_count, unscored_tries, answer_usd, judge_usd, total_usd, avg_seconds }`), ([c]) => (c?.try_count
        ? facts([['Tries', count(c.try_count)], ['With no verdict', c.unscored_tries || null], ['Answering', usd(c.answer_usd)], ['Judging', usd(c.judge_usd)], ['Together', usd(c.total_usd)], ['Average try', c.avg_seconds == null ? null : ms(c.avg_seconds * 1000)]])
        : none('No question has been asked yet.')))))
}

const questionGrid = (r) => (rows) => {
  if (!rows.length) return none('No answer has been saved yet.')
  const models = [...new Map(rows.map((x) => [x.model_version, x])).values()].sort(byModel)
  const questions = [...new Map(rows.map((x) => [x.question_id, x])).values()]
  const cell = (q, m) => rows.find((x) => x.question_id === q.question_id && x.model_version === m.model_version)
  const list = (some) => table([{ h: 'Question', get: (q) => link(askedAs(q), 'question', q.question_id, r.run_id, models.filter((m) => cell(q, m)).at(-1).model_version) }, { h: 'Part', fit: true, get: (q) => PARTS[q.split] ?? q.split },
    ...models.map((m) => ({ h: m.side === 'base' ? (r.kind === 'measure_quality' ? 'Right' : 'Before') : `Change ${m.candidate_n ?? ''}`, get: (q) => {
      const x = cell(q, m)
      return x && link(word(x.result, { [x.result]: triesRight(x) }), 'question', q.question_id, r.run_id, m.model_version)
    } })),
    { h: 'Why it was last not right', fit: true, get: (q) => whyNot(models.map((m) => cell(q, m)).filter((x) => x?.cause).at(-1) ?? {}, r) }], some)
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
  malloy(q.query_text || q.query_id), [q.runs_per_day != null && `${plural(q.runs_per_day, 'run')} a day`, ...more].filter(Boolean).map((x) => h('p', { cls: 'small muted' }, x)))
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
  const of = (q) => q.now ?? q.was, slower = (q) => Math.max(q.was?.median_ms ?? 0, q.now?.median_ms ?? 0)
  const list = worstFirst([...byId.values()], (q) => ([q.was, q.now].some((x) => x?.failed_count > 0) ? 2 : of(q).stored_table_count > 0 ? 1 : 0), slower)
  const time = (x) => (x ? ms(x.median_ms) ?? (x.failed_count ? failure(x.an_error) : 'not timed') : 'not timed'), known = (f) => rows.some((x) => f(x) != null)
  // The other version of the same query read data, so a time with none read is the cache's, not the query's.
  const fromCache = (q) => q.was?.median_bytes > 0 && q.now?.median_bytes === 0 && !q.now.stored_table_count
  const cost = (x) => x.median_est_usd ?? x.median_est_compute_usd, failures = (q) => [q.was, q.now].filter((x) => x?.failed_count).map((x) => `${x.failed_count} of ${x.timing_count}`).join(', ')
  const cols = [{ h: 'Query', get: (q) => queryLine(of(q), ['Answered by ', fromCache(q) ? 'the database\'s cache, so this is not how long it takes' : answeredBy(of(q)) || (of(q).failed_count ? 'nothing: it failed' : 'the warehouse\'s cache, so it was not timed')], both && q.was && q.now && known((x) => x.median_bytes) && `Data read: ${bytes(q.was.median_bytes) ?? 'not known'} before, ${bytes(q.now.median_bytes) ?? 'not known'} now`) },
    both && { h: 'Before', n: true, get: (q) => time(q.was) }, { h: both ? 'Now' : 'Time', n: true, get: (q) => time(q.now) },
    { h: 'Answered by', fit: true, get: (q) => (of(q).median_ms == null ? '' : of(q).stored_table_count ? 'a stored table' : fromCache(q) ? 'the database\'s cache' : 'the database') },
    known((x) => x.median_bytes) && { h: 'Data read', n: true, get: (q) => bytes(of(q).median_bytes) ?? 'not known' },
    known(cost) && { h: 'Est. cost a run', n: true, get: (q) => usd(cost(of(q))) },
    rows.some((x) => x.failed_count) && { h: 'Failed', n: true, get: (q) => failures(q) || 'none' }].filter(Boolean)
  const longest = Math.max(...list.slice(TOP).map(slower))
  return [table(cols, list.slice(0, TOP)), list.length > TOP && h('details', {}, h('summary', {}, `The other ${plural(list.length - TOP, 'query', 'queries')}, ${failures(list[TOP]) ? 'some of them failed' : longest ? `each ${ms(longest)} or less` : 'not timed'}`), table(cols, list.slice(TOP)))]
}

// ---- Question

async function question(page, { target, runs }, id, runId, model) {
  // The list names the questions. The golden of the one shown is asked for alone: it can be long.
  const all = await ask(rowsOf('questions', `${inTarget(target)}, golden_status is not null`, 'question_id, question_text, givens', 'question_id'))
  const listed = id ? all.find((x) => x.question_id === id) : all[0], q = listed?.question_id ?? id
  const golden = () => ask(goldenOf(q)).then(([g]) => g)
  if (!q) return page.append(h('h1', {}, 'Questions'), none(`This package has no questions with a golden yet. ${TO_START}`))
  const newest = newestOf(runs, 'quality')
  runId ??= newest?.run_id
  model ??= newest?.final_model_version
  const at = runs.find((r) => r.run_id === runId)
  const history = () => ask(rowsOf('question_results', `question_id = ${lit(q)}, ${inTarget(target)}`, `run_started_at, run_id, model_version, side, candidate_n, change_title, split,
    result, search_result, tries_asked, tries_right, tries_scored, cause, fix_owner, evidence`, 'run_started_at desc, run_id, candidate_n desc, model_version'))
  page.append(picker('Question', all.map((x) => [href('question', x.question_id), askedAs(x)]), href('question', q)), h('h1', {}, listed ? askedAs(listed) : q),
    section('Golden', null, golden, (g) => (g ? [h('p', { cls: 'small muted' }, `Version ${g.version}, ${g.status}${g.approved_by ? ` by ${g.approved_by}, ${day(g.approved_at)}` : ''}`), goldenBody(g)] : none('This question has no golden.'))))
  const results = section('Its result each time', 'Newest first. Open one to read its tries.', history, (rows) => { const some = rows.some((r) => ['found', 'sometimes', 'missed'].includes(r.search_result)); return rows.length ? table([
      { h: 'Model', get: (r) => (r.run_id === runId && r.model_version === model ? h('strong', {}, `${modelName(r)} (shown above)`) : link(modelName(r), 'question', q, r.run_id, r.model_version)) },
      { h: 'Run', get: (r) => onDate(r.run_started_at, 'run', r.run_id) }, some && { h: 'Search found', fit: true, get: (r) => SEARCHED[r.search_result] ?? 'not measured' },
      { h: 'Answer', fit: true, get: (r) => [word(r.result), ` ${triesRight(r)}`] },
      { h: 'Why it is not right', get: (r) => [whyNot(r, runs.find((x) => x.run_id === r.run_id)), r.evidence && h('div', { cls: 'small muted' }, plainCode(r.evidence))] }].filter(Boolean), rows) : none('It has not been asked yet.') })
  if (!runId || !model) return page.append(results)
  const where = ofTry(runId, model, q)
  const searches = () => ask(rowsOf('searches', where, 'try_n, search_n, sent_by, targets, returned, found, missing', 'sent_by, try_n, search_n'))
  page.append(section('Each try', `On ${model === at?.final_model_version && model !== at.base_model_version ? 'the model the run ended on' : model === at?.base_model_version ? 'the model the run started from' : `model ${version(model)}`}${at ? `, in the run of ${when(at.started_at)}` : ''}.`, async () => {
    const [tries, g] = await Promise.all([ask(rowsOf('tries', where, 'try_n, status, search_outcome, missing_fields, missed, answer_text, final_query, measures, answer_seconds, usd, outcome, judge_reason, golden_doubted, doubt_reason, golden_version, golden_value', 'try_n')), golden()])
    // A try says what its searches came to, so the searches are asked for only when opened, or when they are all there is.
    return [tries, tries.length ? [] : await searches(), g]
  }, ([tries, alone, g]) => {
    if (tries.length) return [...tries.map((t) => tryCard(t, searches, g, `${where}, try_n = ${Number(t.try_n)}`)),
      later('Searches of earlier tries, sent again on this model before any agent answered', searches, (all) => { const again = all.filter((s) => s.sent_by === 'loop'); return again.length ? searchTable(again) : none('None.') })]
    return alone.length ? [none('No agent answered on this model. The searches of earlier tries were sent again, to see what came back.'), searchTable(alone)] : none('No try was saved for this question on this model.')
  }), results)
}

const SEARCH_CAME_TO = { first_search: 'The first search returned every needed field.', later_search: 'A later search returned every needed field.', never: 'Search never returned every needed field.', no_search: 'The agent sent no search.', no_field_named: 'Not measured: the golden named no field to look for at the time.', search_failed: 'Not measured: a search failed, or was ranked in another way than the others.' }
/** The golden a try was judged against, to read next to its answer. One with no value is scored by its notes. */
function goldenBeside(t, g) {
  if (t.golden_version != null && t.golden_version !== g.version) return labelled(`Judged against version ${t.golden_version} of the golden, which has changed since`, t.golden_value ? value(t.golden_value) : text('That version was not kept.'))
  return labelled('The golden', g.golden_value && g.golden_value !== 'null' ? value(g.golden_value) : text('It has no single value. See "What counts as right" above.'))
}
/** An answer often repeats its last query. That has its own place below, so the answer leaves it out, with a line above it that only
 *  announces it, such as "Final query (model `orders.malloy`):". A line that says more is part of the answer, and so is any other query. */
const ANNOUNCES = /^[\s*#_-]*(final|last) query(`[^`]*`|[\w-]+\.malloy|\b(run|ran|I|against|on|in|the|model|package|environment|and|from|file)\b|[\s*_(),./:])*$/i
function withoutQuery(t) {
  const bare = (q) => (q ?? '').replace(/[\s;,]+/g, '')
  const words = t.answer_text.replace(/(?:(^|\n)([^\n]+))?\n*```malloy\n([\s\S]*?)(?:```|$)/g, (all, start, above, query) =>
    (bare(query) !== bare(t.final_query) ? all : above && !ANNOUNCES.test(above) ? `${start}${above}\n\n` : '\n\n'))
  return words.replace(/\n{3,}/g, '\n\n').trim() || t.answer_text
}
/** A question that slipped is asked three more times before an edit is kept. Those tries settle the edit and are in no score. */
const tryName = (n) => (n > 3 ? `Extra try ${n - 3}, not in the score` : `Try ${n}`)
const tryCard = (t, searches, g, where) => h('article', { cls: 'try' },
  h('div', { cls: 'try__head' }, h('h3', {}, tryName(t.try_n)), t.outcome ? word(t.outcome, { not_sure: 'the judge is not sure' }) : tag(TRY[t.status] ?? t.status, 'watch'),
    h('span', { cls: 'small muted' }, [t.answer_seconds != null && ms(t.answer_seconds * 1000), t.usd != null && usd(t.usd)].filter(Boolean).join(', '))),
  labelled("The judge's reason", t.judge_reason && prose(t.judge_reason)),
  t.golden_doubted && h('p', { cls: 'note' }, 'The judge doubts the golden. The verdict still stands. ', plainCode(t.doubt_reason)),
  h('div', { cls: 'beside' }, h('div', {}, labelled('The answer', t.answer_text ? long(withoutQuery(t), prose, 1500) : none('None.'))), g && h('div', {}, goldenBeside(t, g))),
  labelled('Its last query', t.final_query && long(layOut(t.final_query))),
  t.measures && h('p', { cls: t.measures === 'all used' ? 'small muted' : 'note' }, USED(t)),
  labelled('Search', h('p', {}, SEARCH_CAME_TO[t.search_outcome], t.search_outcome !== 'search_failed' && t.missing_fields && [' Still missing: ', h('span', { cls: 'bad' }, t.missed ? t.missed.replace(/: ([A-Z-]+)/g, (_, why) => ` (${MISSED[why] ?? why})`) : t.missing_fields), '.'])),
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
  { h: 'Search', get: (s) => (s.sent_by === 'loop' ? `${tryName(s.try_n)}, search ${s.search_n}` : `Search ${s.search_n}`) }, { h: 'Asked for', get: askedFor }, { h: 'Came back, best first', get: cameBack },
  { h: 'Still missing', get: (s) => (s.returned == null ? 'not known' : s.missing ? h('span', { cls: 'bad' }, s.missing) : !searches.some((x) => x.found || x.missing) ? 'not known' : 'nothing') }], searches)

/** The transcript is asked for only when it is opened: one query, for this try alone. */
function transcript(where) {
  const tool = (s) => s.tool?.split('__').at(-1)
  const step = (s) => h('li', {}, h('div', { cls: 'small muted' }, { said: 'The agent said', asked: 'The loop asked once for the final answer', tool_call: `Called ${tool(s) || 'a tool'}` }[s.kind] ?? `${tool(s) || 'The tool'} returned`, s.is_error && [' ', tag('error', 'bad')]),
    s.kind === 'said' ? long(s.text, text, 2000) : long(s.text))
  return later('Read the transcript', () => ask(rowsOf('transcript_steps', where, 'step_n, kind, tool, is_error, text', 'step_n')),
    (steps) => (steps.length ? h('ol', { cls: 'steps' }, steps.map(step)) : none('No transcript was saved for this try.')))
}

// ---- Change

async function change(page, { target, runs }, runId, n) {
  const list = (await ask(CHANGES)).filter((c) => c.target === target && c.is_proposal)
  const c = runId ? list.find((x) => x.run_id === runId && String(x.candidate_n) === n) : list[0]
  if (list.length) page.append(picker('Change', list.map((x) => [href('change', x.run_id, x.candidate_n), `${when(x.run_started_at)}, change ${x.candidate_n}: ${brief(cap(x.title))}`]), c && href('change', c.run_id, c.candidate_n)))
  if (!c) return page.append(h('h1', {}, 'Changes'), none(list.length ? 'There is no such change.' : 'No change has been proposed yet.'))
  const where = `run_id = ${lit(c.run_id)}, candidate_n = ${Number(c.candidate_n)}`, stored = c.kind === 'table'
  const from = runs.find((r) => r.run_id === c.run_id)
  const joint = list.find((x) => x.run_id === c.run_id && x.is_search_edits_together)
  const next = c.model_version && runs.filter((r) => r.base_model_version === c.model_version && r.started_at > from.started_at).at(-1)
  const tally = (right, of) => (of ? `${right} of ${of}` : '')
  const noEdit = !stored && c.result === 'waits' && c.base_model_version === (c.model_version ?? c.base_model_version)
  page.append(h('h1', {}, cap(c.title)), h('p', { cls: 'lead' }, became(c), stored ? ' A stored table.' : noEdit ? ' No edit was made.' : ' An edit to the model. ',
    !stored && !noEdit && (c.stage === 'search' ? 'It was tested on search alone: do more of the needed fields come back. No agent answered.' : c.is_search_edits_together ? 'It is the edits kept on search, tested together on answers. They stay unless the answers got worse.' : 'It was tested on answers: did the agent get them right.')),
  // A table's reason names queries by id. The rows that hold their text are asked for below in any case.
  section('Why', null, () => ask(stored ? queryChangesOf(c) : questionChangesOf(where)).catch(() => []), (rows) => [
    h('div', {}, c.reason ? reasonOf(stored ? c.reason : plainFor(c.reason, rows), rows) : c.result === 'proposed' ? 'It is only proposed: nobody has picked it, and nothing was built. To act on it, start a run that improves latency. That run asks a person to pick a table.' : c.result === 'undecided' ? 'It has not been decided yet.' : 'No reason was recorded.'),
    c.written_reason && h('p', {}, `In their own words: ${stored ? c.written_reason : plainFor(c.written_reason, rows)}`),
    c.stage === 'search' && joint && ['kept', 'taken_out', 'waits'].includes(c.result) && h('p', {}, 'Then the edits kept on search were tested together on answers, as ', link(`change ${joint.candidate_n}`, 'change', joint.run_id, joint.candidate_n), `: ${RESULT[joint.result] ?? joint.result}. `, plain(joint.reason ?? '').split('. ')[0], '.'),
    c.handed_in_again_as && h('p', {}, 'The same edit was handed in again later, as ', link(`change ${c.handed_in_again_as}`, 'change', c.run_id, c.handed_in_again_as), '. That one counts.'),
    c.result === 'taken_out' && !joint && h('p', {}, 'The run ended before the answers were asked, so it was taken out.'),
    ['dropped', 'taken_out'].includes(c.result) && !stored && h('p', { cls: 'muted' }, 'The model was put back as it was before this change.'),
    next && h('p', {}, 'A later run started from the model with this change: ', link(runName(next), 'run', next.run_id), '.'),
    facts([['Proposed in the run of', onDate(c.run_started_at, 'run', c.run_id)], ['Decided', c.decided_at && onDate(c.decided_at, 'run', c.decided_in_run || c.run_id)], ['Decided by', WHO[c.decided_by] ?? c.decided_by],
      ['Changes model', version(c.base_model_version)], ['Makes model', version(c.model_version)]])]))
  if (noEdit) return page.append(section('What changed', null, async () => null, () => none('No edit was made, so there is nothing to compare.')))
  if (c.result !== 'proposed') page.append(section('What changed', null, () => ask(diffOf(c)), ([{ diff: all }]) => (all ? long(all, diff, 6000) : none('No text of the change was saved.'))))
  if (c.result === 'waits' && !stored) page.append(section('To use this edit', 'It is saved here, and is not in the model\'s files. A person decides.', () => ask(diffOf(joint && c.stage === 'search' ? joint : c)), ([{ diff: all }]) => all && [h('ol', {},
    h('li', {}, 'In the model\'s folder, commit the edits this run kept, if it kept any: ', h('code', {}, 'git add -A . && git commit -m "Edits the run kept"'), '.'),
    h('li', {}, h('a', { href: URL.createObjectURL(new Blob([all], { type: 'text/plain' })), download: 'edit.diff' }, 'Save this edit as edit.diff'), ', outside that folder.'),
    h('li', {}, 'Put it in, and commit it on its own: ', h('code', {}, 'git apply --index --directory="$(git rev-parse --show-prefix)" PATH/edit.diff && git commit -m "The edit that waited"'), '. When git says that it does not apply, a later edit changed the same lines: make the change by hand, from the text above, and commit it on its own.'),
    h('li', {}, 'Run Measure quality. If the answers are not better, undo that one commit: ', h('code', {}, 'git revert --no-edit HEAD'), '. The edits the run kept stay.')), h('p', { cls: 'muted' }, 'To leave it out, do nothing.')]))
  if (stored) {
    page.append(section('What it stores and costs', `Predicted, with what a build took once the server has built it. Costs are estimates.${lowNote(from)}`, async () => c, () => facts([['Stores', c.table_source], ...holds(c.table_spec), ['Size', bytes(c.stored_bytes)], ['One build reads', beside(bytes, c.build_bytes, c.measured_build_bytes)], ['One build takes', beside(ms, c.build_ms, c.measured_build_ms)],
      ['One build costs', usd(c.est_build_usd)], ['Keeping it costs', c.est_storage_usd_per_day == null ? null : `${usd(c.est_storage_usd_per_day)} a day`], ['Predicted to save', c.predicted_ms_saved_per_day == null ? 'not known' : `${saved(c.predicted_ms_saved_per_day)} of query time a day`], ['Built again', c.refreshes_per_day == null ? 'not known' : `${plural(c.refreshes_per_day, 'time')} a day`], ['Saves a day, after builds and storage', usd(c.est_usd_per_day_saved)]])),
    section(c.measured_query_count > 0 ? 'What it did to each query' : 'What it is predicted to do to each query', null, () => ask(queryChangesOf(c)), (rows) => [compared(rows), h('p', { cls: 'small muted' }, costNote(from))]))
  } else {
    const shorter = Object.entries(json(c.table_spec) ?? {})
    if (shorter.length) page.append(section('Shorter queries for goldens', 'The model with this change holds logic that these queries wrote themselves. Each gives the approved value. A person puts it in the set, or not.', async () => shorter, (all) => all.map(([q, query]) => labelled(q, malloy(query)))))
    page.append(section('What it gained and lost', c.stage === 'search' ? 'The needed fields that came back, counted on each saved try, before the change and with it. A field no search asked for is not counted.' : 'The tries answered right, before the change and with it.',
      () => ask(questionChangesOf(where)), (rows) => {
        if (!rows.length) return none('It has not been compared yet.')
        // A question that moved, or that says something about the change, has a line. The others are counted.
        const listed = (cols, all) => { const plainly = (r) => r.move === 'same' && r.base_right === r.candidate_right && !r.aimed && !r.doubted, some = all.filter((r) => !plainly(r))
          return [some.length > 0 && table(cols, some), folded(all.filter(plainly), (n) => `${plural(n, 'question')} did not change`, (rest) => table(cols, rest))] }
        const rank = { gained: 0, lost: 1 }, moved = (m) => rows.filter((r) => r.move === m).length
        return [h('p', {}, `${plural(moved('gained'), 'question')} gained and ${moved('lost')} lost, of ${rows.filter((r) => r.move !== 'not_compared').length} compared.${moved('gained') + moved('lost') > (c.gained ?? 0) + (c.lost ?? 0) ? ' The held-out ones among them are not in the keep rule\'s count.' : ''}${c.up_one_try_count + c.down_one_try_count > 0 ? ` ${[c.up_one_try_count > 0 && `${c.up_one_try_count} rose by one try`, c.down_one_try_count > 0 && `${c.down_one_try_count} slipped by one try`].filter(Boolean).join(' and ')}: one try alone is not counted as a move.${c.stage === 'answer' ? ' Before an edit is kept, a question that slipped is asked three more times, and is lost if it is wrong again.' : ''}` : ''}`), ...listed(
          [{ h: 'Question', get: (r) => link(askedAs(r), 'question', r.question_id, c.run_id, c.model_version ?? '') },
          { h: 'Before', n: true, get: (r) => tally(r.base_right, r.base_tries) }, { h: 'With it', n: true, get: (r) => tally(r.candidate_right, r.candidate_tries) },
          { h: 'Move', get: (r) => (r.move === 'same' && r.base_tries === r.candidate_tries && r.base_right !== r.candidate_right ? tag(r.candidate_right < r.base_right ? 'slipped by one try' : 'rose by one try', 'watch') : word(r.move, MOVE)) }, { h: 'Notes', get: (r) => [r.split === 'holdout' && 'held out', r.aimed && 'the change aimed at it', r.doubted && 'golden doubted', c.stage === 'answer' && r.move === 'lost' && r.base_right - r.candidate_right < 2 && 'slipped, and wrong again when asked three more times'].filter(Boolean).join(', ') }],
        [...rows].sort((a, b) => (rank[a.move] ?? 2) - (rank[b.move] ?? 2) || (c.result === 'waits') * (Number(b.doubted ?? false) - Number(a.doubted ?? false)) || cmp(a.question_id, b.question_id)))]
      }),
    // Its own before and after. A change decided on search is measured by searches sent again, not by an agent's.
    section(HIGH, HIGH_ABOUT, () => ask(SEARCHES).then((rows) => [c.base_model_version, c.model_version].map((m) => { const of = rows.filter((r) => r.run_id === c.run_id && r.model_version === m)
      return (c.stage === 'search' && of.find((r) => r.sent_by === 'loop')) || of.find((r) => r.sent_by === 'agent') || of[0] }).filter(Boolean)), positions((r) => (r.model_version === c.model_version ? 'With it' : 'Before'))))
  }
}

/** A number of a build: as the server measured it once the table was built, beside the prediction. */
const beside = (show, predicted, measured) => (measured != null ? `${show(measured)}, ${show(predicted) ?? 'nothing'} predicted` : show(predicted))

/** What a stored table holds, a line for each part of its plan. */
/** Parts not listed under what the table holds: the page says the first two elsewhere, and the others are for the loop. */
const LEFT_OUT = ['source', 'at_least_ms', 'move', 'changes']
const PART = { kind: 'Kind', view: 'View or query', stored_as: 'Stored as', name: 'Name', form: 'Form', grain: 'One row for each', measures: 'Adds up', filters: 'Only rows where', may: 'May also answer' }
const holds = (spec) => { const parts = json(spec)
  return parts ? Object.entries(parts).filter(([k, v]) => !LEFT_OUT.includes(k) && v != null && v.length !== 0).map(([k, v]) => [PART[k] ?? k, k === 'may' ? plural([].concat(v).length, 'other query', 'other queries') : [].concat(v).map((x) => (typeof x === 'string' ? x : JSON.stringify(x))).join(', ')]) : [] }

/** A diff, with the file's name once and a gap where it skips lines, in place of git's own headings. */
const diff = (all) => h('pre', { cls: 'code' }, all.split('\n').filter((l) => !/^(diff --git |index [0-9a-f]+\.\.|--- )/.test(l)).map((l) => l.replace(/^\+\+\+ (b\/)?/, 'In ').replace(/^@@ .*?@@.*/, '...')).map((l) => h('span', { cls: /^\+(?!\+\+)/.test(l) ? 'add' : /^-(?!--)/.test(l) ? 'del' : null }, `${l}\n`)))

// ---- Latency

async function latency(page, { target, runs }) {
  const title = h('h1', {}, 'How fast are the queries?'), newest = newestOf(runs, 'latency')
  page.append(title, h('p', { cls: 'lead' }, 'Queries timed on the model as it is, and what a stored table does to them.'))
  if (!newest) return page.append(none(`No latency run has finished yet. ${TO_TIME}`))
  const homeless = noPlace(newest)
  const tables = () => ask(CHANGES).then((rows) => rows.filter((c) => c.target === target && c.kind === 'table'))
  page.append(
    section('With a stored table', null, async () => {
      const list = await tables()
      const c = tableToShow(list, newest)
      return [list, c, await ask(c ? queryChangesOf(c) : timingsOf(`run_id = ${lit(newest.run_id)}`))]
    }, ([list, c, rows]) => {
      // The newest run may have found no table worth building, or none that has a place to be stored. Its reason is the answer,
      // so it is said here.
      const found = !(homeless || /^nothing to do/.test(newest.stop_reason ?? '')) || list.some((x) => x.run_id === newest.run_id || x.decided_in_run === newest.run_id)
      const why = !found && newest.stop_reason && (homeless ? h('div', {}, h('div', {}, link(runName(newest), 'run', newest.run_id), ': ', homelessWords(homeless, !homeless.helped.length)), helpedTable(homeless, rows))
        : h('div', {}, link(runName(newest), 'run', newest.run_id), ' proposed no table: ', `${newest.stop_reason.split('. ')[0]}.`))
      if (!c) return [why || none('No stored table has been proposed yet, so there is nothing to compare.'), h('p', { cls: 'muted apart' }, 'Every query now, slowest first, from ', link(runName(newest), 'run', newest.run_id), '. A time is the middle of 3 tries.'), timings(rows, newest)]
      const timed = rows.filter((r) => r.candidate_ms != null), untimed = rows.filter((r) => r.base_ms == null || (timed.length && r.candidate_ms == null)).length
      const moved = (m) => timed.filter((r) => r.move === m).length, changed = timed.filter((r) => r.same_rows === false).length, answers = timed.filter((r) => r.answers_only_with_change).length
      if (timed.length) title.textContent = `${moved('faster')} of ${plural(rows.length, 'query', 'queries')} got faster${answers ? `, ${answers} more ${answers === 1 ? 'answers' : 'answer'} now` : ''}${moved('slower') ? `, ${moved('slower')} slower` : ''}${c.result === 'kept' ? '' : c.result === 'dropped' ? ', but the table was dropped' : ', not decided yet'}`
      else if (c.result === 'proposed' && newest.goal === 'cost' && c.est_usd_per_day_saved > 0) title.textContent = `One stored table would save ${usd(c.est_usd_per_day_saved)} a day, predicted`
      else if (c.result === 'proposed') title.textContent = c.predicted_faster_count ? `One stored table would make ${c.predicted_faster_count} of ${plural(rows.length, 'query', 'queries')} faster, predicted` : 'No proposed table is sure to make a query faster'
      return [why, h('p', {}, c.result === 'proposed' ? 'The best table proposed: ' : null, changeLink(c), c.result === 'proposed' ? '.' : [' ', word(c.result, RESULT)], ` It ${timed.length ? 'was' : 'is'} predicted to answer ${c.predicted_query_count} of ${plural(rows.length, 'query', 'queries')}${c.answered_query_count != null ? `, and answered ${c.answered_query_count}` : ''}.${changed ? ` ${plural(changed, 'query', 'queries')} gave a different answer with it.` : ''}`), numbers(totals(timed.length ? timed : rows, timed.length > 0)),
        h('p', { cls: 'small muted' }, 'Each time is the middle of 3 tries. ', timed.some((r) => !r.is_answered_by_table) && 'A query the table did not answer counts with its time before. ', untimed > 0 && `These numbers leave out ${plural(untimed, 'query', 'queries')} that did not finish, failed or were not timed. `, costNote(runs.find((r) => r.run_id === c.run_id))), compared(rows)]
    }),
    section('Stored tables', `What each would take to build, and save. Predicted. Costs are estimates.${lowNote(newest)} What a table saves a day is after its builds and storage.`, tables, (list) => [homeless && !list.length ? none('A table is listed here once it has a place to be stored.') : storedTables(list, newest),
      // The loop ends its reason with the queries that only a change to the model could help. So it is here in full.
      (newest.stop_reason ?? '').match(/(?:Recommended|No set is recommended).*/s) && h('p', {}, link(runName(newest), 'run', newest.run_id), ': ', newest.stop_reason.match(/(?:Recommended|No set is recommended).*/s)[0]),
      newest.stop_reason && later('What the last run said, in full', () => ask(timingsOf(`run_id = ${lit(newest.run_id)}`)), (rows) => h('p', {}, namedIn(newest.stop_reason, rows)))]))
}

/** The tables proposed: the ones measured, kept or waiting, then by what each would save, in time or, when that is the goal, in cost.
 *  Those of the newest run have the numbers its reason uses. Five, and the rest behind a line. */
function storedTables(list, newest) {
  if (!list.length) return none('None has been proposed.')
  const cols = [
    { h: 'Table', get: (c) => [c.run_id === newest.run_id && `${c.candidate_n}. `, changeLink(c)] }, { h: 'Result', get: (c) => word(c.result, RESULT) },
    { h: 'Queries it serves', n: true, get: (c) => c.predicted_query_count ?? '' }, { h: 'Time saved a day', n: true, get: (c) => saved(c.predicted_ms_saved_per_day) }, { h: 'Size', n: true, get: (c) => bytes(c.stored_bytes) ?? 'not known' }, { h: 'Builds a day', n: true, get: (c) => rate(c.refreshes_per_day) },
    list.some((c) => c.build_bytes != null) && { h: 'One build reads', n: true, get: (c) => bytes(c.build_bytes) ?? 'not known' },
    ...(list.some((c) => c.est_build_usd != null) ? [{ h: 'One build costs', n: true, get: (c) => usd(c.est_build_usd) }, { h: 'Saves a day', n: true, get: (c) => usd(c.est_usd_per_day_saved) }] : [])].filter(Boolean)
  const gain = (c) => (newest.goal === 'cost' ? c.est_usd_per_day_saved : null) ?? c.predicted_ms_saved_per_day ?? 0
  const settled = (c) => c.measured_query_count > 0 || c.result !== 'dropped', order = [...list].sort((a, b) => settled(b) - settled(a) || gain(b) - gain(a) || cmp(b.run_started_at, a.run_started_at) || a.candidate_n - b.candidate_n)
  return [table(cols, order.slice(0, 5)), order.length > 5 && h('details', {}, h('summary', {}, `${plural(order.length - 5, 'more table')}`), table(cols, order.slice(5)))]
}

/** The three headline numbers over some queries: before, predicted, and measured once the table was built. A query the
 *  table did not answer counts with its time before: the table did not change it. A query that did not
 *  finish before has no time to add, so the numbers are for the others, and the time card names the ones the table helps. */
function totals(all_, measured) {
  const rows = all_.filter((r) => r.base_ms != null), late = all_.filter((r) => r.base_ms == null && (measured ? r.answers_only_with_change : r.is_predicted_faster))
  const took = late.map((r) => (measured ? r.candidate_ms : r.predicted_ms)).sort((a, b) => a - b), [low, high] = [ms(took[0]), ms(took.at(-1))]
  const helped = late.length > 0 && `${late.length} more ${measured ? (late.length === 1 ? 'answers' : 'answer') + ' now' : 'would answer'} in ${low === high ? low : `${low} to ${high}`}${late.length > 1 ? ' each' : ''}`
  const those = rows.length < all_.length && (!rows.length ? `no query finished${measured ? ' before' : ''}` : `for the ${plural(rows.length, 'query', 'queries')} that finished`)
  // A total is known only when every query's part of it is. A query the table was not predicted to serve is counted as unchanged.
  const said = (card) => card.now !== 'not known' && card.now !== usd(null)
  const total = (f) => (!rows.length || rows.some((r) => f(r) == null) ? null : sum(rows, f))
  return [['Time to run each query once', 'ms', '', () => 1, ms], ['Data read, running each once', 'bytes', '', () => 1, bytes], ['Query cost a day, estimated', 'usd', 'est_', (r) => r.runs_per_day, usd]].map(([label, unit, est, times, show]) => {
    const at = (side, r) => r[`${est}${side}_${unit}`] ?? (est ? r[`est_${side}_compute_usd`] : null), all = (get) => total((r) => { const v = get(r), n = times(r); return v == null || n == null ? null : v * n })
    const was = all((r) => at('base', r)), predicted = all((r) => (r.predicted_ms == null ? at('base', r) : at('predicted', r))), now = measured ? all((r) => at(r.is_answered_by_table ? 'candidate' : 'base', r)) : was
    return { label, now: now != null ? show(now) : est ? usd(null) : 'not known', tone: measured && now != null && was != null ? (now < was ? 'good' : now > was ? 'bad' : '') : '',
      was: [measured ? was != null && `${show(was)} before` : 'now, before it is built', those].filter(Boolean).join(', '),
      // A prediction that changes nothing is left out: it would read as if the table did nothing for the queries named beside it.
      more: [predicted != null && (measured || show(predicted) !== show(was)) && `${show(predicted)} predicted`, unit === 'ms' && helped].filter(Boolean).join('. ') }
    // What nobody measured has no card. The time always has one: it says which queries did not finish.
  }).filter((card, i) => i === 0 || said(card))
}

const saved = (v) => (v == null ? 'not known' : v < 0 ? `${ms(-v)} more` : ms(v))

/** Whether a query that did not finish before the table still fails on some of its calls with it. */
const sometimes = (r) => r.base_at_least_ms != null && r.candidate_ms != null && r.failed_calls_with_change > 0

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
    closed(rest.filter((r) => measured && compares(r) === 'unknown'), (one) => `could not be compared: ${one ? 'it' : 'each'} failed, was not timed, was answered from the database's cache, its times varied too much, or its rows could not be compared`)]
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
    tellApart(all.map((r) => r.started_at))
    const target = new URLSearchParams(location.search).get('target') || all[0]?.target
    if (mine !== drawing) return
    showTarget([...new Set(all.map((r) => r.target))].sort(), target)
    const runs = all.filter((r) => r.target === target)
    if (runs.length) await draw(page, { target, runs }, ...rest)
    else page.append(h('h1', {}, 'Nothing has been measured yet'), h('p', { cls: 'lead' }, draw === latency ? TO_TIME : TO_START))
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

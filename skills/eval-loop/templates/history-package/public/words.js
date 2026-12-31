// The app's words and number formats. No DOM here: `node --test words.test.mjs` covers it.
//
// ---- The rules' numbers and words ----
// Read from rules.json, which the history model writes from the rules' homes (eval-loop/scripts/boxes/decide_rules.py
// app_rules). Never retyped here: app.js calls setRules before it draws, and words.test.mjs before it tests.
let RULES = null
/** Load the rules the app shows (the parsed rules.json). */
export function setRules(r) { RULES = r }
/** One rule number by name, as rules.json says it. Throws when rules.json is not loaded or lacks it. */
export function rule(name) {
  if (!RULES) throw new Error('rules.json is not loaded: call setRules first')
  if (!(name in (RULES.numbers || {}))) throw new Error(`rules.json has no number ${name}`)
  return RULES.numbers[name]
}
/** kept, dropped or undecided for a candidate status (a release step is kept); null when it is not a decision. */
export const resultOf = (status) => (KEPT_STATUSES.includes(status) ? 'kept' : ['dropped', 'undecided'].includes(status) ? status : null)
/** A latency change dropped because a query was slower with its tables. */
export const droppedSlower = (c) => c?.status === 'dropped' && c.reason === 'slower'
/** A latency change dropped because an answer changed or a query failed with its tables. */
export const droppedAnswers = (c) => c?.status === 'dropped' && ['rows_changed', 'query_failed'].includes(c.reason)
/** A change left undecided because the golden audit found a call that names a place a held-out golden is kept: not measured. */
export const voided = (c) => c?.status === 'undecided' && c.reason === 'golden_read'
/** A result in words ("tried, not kept"), and a reason code in words. */
export const resultWords = (result) => RULES?.outcomes?.[result] ?? result
export const reasonWords = (code) => RULES?.reasons?.[code]?.words ?? null
/** A question the base passed only sometimes, set aside by the keep rule's score (rules.json unstable_at_base). */
export const unstableAtBaseWords = () => RULES?.unstable_at_base ?? null
/** Each query a latency confirm left out of its time comparison, with why (rules.json left_out), from its stored
 * Comparison item's `candidate_status`. A status rules.json does not name was compared. */
export const leftOutLines = (items) => (Array.isArray(items) ? items : []).filter((i) => RULES?.left_out?.[i.candidate_status])
  .map((i) => ({ qid: i.qid, why: RULES.left_out[i.candidate_status] }))
/** Why a check is not a quality number, in words: its comma-joined test codes (rules.json check_tests). Null for none. */
export const testWords = (codes) => (codes ? String(codes).split(',').filter(Boolean).map((c) => RULES?.check_tests?.[c] ?? c).join('; ') || null : null)
/** A flip's class in words (rules.json flip_classes); the code itself when rules.json has none. Null for no class. */
export const flipWords = (code) => (code ? RULES?.flip_classes?.[code] ?? code : null)
/** What a kept change of this kind was kept for, in the keep rule's words (rules.json kept_words). */
export function keptWords(kind) {
  if (!RULES) throw new Error('rules.json is not loaded: call setRules first')
  if (!RULES.kept_words?.[kind]) throw new Error(`rules.json has no kept_words for ${kind}`)
  return RULES.kept_words[kind]
}
const share = (x) => `${Math.round(Number(x) * 100)}%`
const latencyKeepWords = () => `A latency change is kept only when a stored table answered the queries it was aimed at, every answer stayed the same and could be checked, every query it was aimed at was measured in both replays, a query it was aimed at got faster by more than ${share(rule('latency_band'))} and ${rule('min_delta_ms')} ms and its own measured noise (with no query named, the typical query the change could touch did), and no query the change could touch got slower by more than ${share(rule('latency_band'))} and ${rule('min_delta_ms')} ms and, for a query answered live, its own measured noise; a query answered live whose SQL did not change cannot have been touched, so its move is the machine’s noise and counts in no number; with the same answers and nothing measurably faster it is undecided, not kept.`

// GLOSSARY: the few words the app cannot avoid, each said in plain words. The workflows use the same words
// (eval-loop/workflows/concepts.md, "The words"). A page explains any other word where it uses it.
export const GLOSSARY = [
  { term: 'Run', match: ['runs'], plain: 'One request to the eval loop, start to finish: for example "improve quality on this package".' },
  { term: 'Measurement', match: ['measurements'], plain: 'One pass over the questions (each answered once and judged) or over the workload queries (each timed).' },
  { term: 'Check', match: ['checks', 'try 1', 'try 2', 'tries'], plain: 'The same model measured twice, try 1 and try 2, so a lucky answer is not taken for a real change. A question counts as right only when both tries got it right.' },
  { term: 'Verdict', plain: 'The judge’s call on one answer: right or wrong, or, when the judges disagreed or were not sure, left for a person to decide. A close answer is wrong, and says how it was wrong. The share right is right answers over right and wrong ones: one left for a person is neither right nor wrong, and is counted on its own.' },
  { term: 'Right answer', match: ['key', 'keys', 'golden', 'golden'], plain: 'The answer a question should get, fixed ahead of time. Who settles it depends on the question: the data (two different queries on the raw data that agree), the model’s own definition (checked against the raw data), a definition or a figure a person gave, or nobody (then a right answer says which reading it took). The judge compares each answer’s result with it.' },
  { term: 'Route', match: ['routes', 'another route'], plain: 'One way to answer a question on one version of the model: the source a query starts from, the joins it goes through and the fields it reads. A right answer lists the routes it expects. An answer that gets the right value another way is still right, and says “by another route”.' },
  { term: 'Awaiting sign-off', match: ['sign-off'], plain: 'A question whose right answer changed during a run. The run leaves it out of its comparisons until a person approves the change, or a review agent that a person turned on does.' },
  { term: 'Split', match: ['test split'], plain: 'Each question’s one use, chosen once: a working question (the loop reads it to choose a change) or a holdout question.' },
  { term: 'Working question', match: ['working questions'], plain: 'A question the loop reads, with its right answer, to choose a change. Every other question is a holdout question.' },
  { term: 'Holdout', match: ['held-out', 'holdout questions'], plain: 'Questions the loop never looks at while choosing a change. They check that a change helps beyond the questions it studied.' },
  { term: 'Search found', match: ['search missed', 'not checkable'], plain: 'How much of what a question needs (the fields, sources and views its right answer uses) the search tool returned to the agent.' },
  { term: 'Search check', match: ['search checks'], plain: 'A check of search alone, for which no answer run is paid. The searches an answer run already sent are sent again, and what comes back is scored against the fields each question needs. It takes seconds and pays for no answer.' },
  { term: 'Phase', match: ['search phase', 'answer phase'], plain: 'A part of an improve-quality run. The search phase comes first: changes search can test, each checked by a search check, with no answer run paid for. The answer phase follows: changes that need the questions asked again, each paid for by an answer check.' },
  { term: 'The bar', match: ['bar reached', 'bar is reached'], plain: 'How much more search must find, with nothing it found before lost, for the gain to be worth paying for an answer check. Reaching the bar does not end the search phase.' },
  { term: 'Dropped with no answer run', match: ['with no answer run'], plain: 'A change the search check dropped. No answer run was paid for it.' },
  { term: 'Outcome of a try', match: ['outcome'], get plain() { return `How one answer came out, one of: ${Object.values(RULES?.framework?.try_outcomes || {}).map((w) => `“${w}”`).join(', ')}. A wrong answer also says how it was wrong.` } },
  { term: 'Who settles it', match: ['authority'], plain: 'Who has the authority over a question’s right answer: the data, the model’s own definition, a definition or a value a person gave, or nobody. A change may not move a right answer that somebody else settles.' },
  { term: 'Kind of edit', match: ['edit kind'], plain: 'What an edit to the model does: describe (say what exists in better words), structure (build a field from defined pieces), define (add business meaning), curate (take a wrong field out of reach) or index (make a field’s values searchable). The kind decides which checks the edit gets.' },
  { term: 'Attested source', match: ['its sources', 'attested'], plain: 'The person or document a define edit takes its business meaning from. An edit that adds a definition with no attested source goes ahead only with a stated reason, and is flagged for a person to check.' },
  { term: 'Set aside', plain: 'A question left out of a comparison: its right answer changed during the run, or the model before the change already passed it only on some tries. It counts as neither gained nor lost.' },
  { term: 'Overfit note', match: ['overfit'], plain: 'A line on each kept change, written when its run ends: whether a sibling question, one that rests on what the change added and that the change did not aim at, was right at the final check. It is a report, not a rule: no change is dropped for it.' },
  { term: 'Flip', match: ['flips', 'flipped'], plain: 'A question that one try got right and the other got wrong.' },
  { term: 'Change', match: ['candidate', 'candidates'], plain: 'One change the loop tried on the model: an edit to its files (quality), or a set of stored tables to build (latency). The app numbers them: Quality change 2, Latency change 1.' },
  { term: 'Keep rule', get plain() { return `A quality change is kept only when the working questions, taken together, come out right more often with it, and no holdout question that passed every try before starts to fail; losing a working question that passed every try before needs a written reason from the agent running the loop. ${latencyKeepWords()}` } },
  { term: 'Focus questions', match: ['focus'], plain: 'A smaller list of questions a change is measured on: its targets, plus a sample of questions that already passed, to catch breakage.' },
  { term: 'Baseline', plain: 'One change’s own before: the measurement of the model without it, that the measurement with it is compared against.' },
  { term: 'Before', plain: 'For answers right: the newest earlier measurement that asked the same questions with the same goldens as the latest, and could score the same ones. For query time: the first replay in this record. Anywhere else it names what it is before: “before Quality change 2” is the model that change started from.' },
  { term: 'After', plain: 'One change’s own after: the measurement taken with it in place, compared against the one before it.' },
  { term: 'Step', match: ['steps'], plain: 'One thing a run did: start a workflow, take a measurement, run a command. “No end recorded” means the run never said the step ended.' },
  { term: 'Workflow', match: ['workflows'], plain: 'A named procedure a run follows, such as measure-quality, improve-quality or review-set. A run may follow several.' },
  { term: 'A voided run', plain: 'Thrown out and not counted: the measurement could not be trusted, for example because answers were cut off.' },
  { term: 'Replay', match: ['replays'], get plain() { return `A latency measurement: each workload query run cold (no result cache) ${numberWord(rule('timed_repeats'))} times. Its time is the middle one.` } },
  { term: 'Typical query', match: ['p50', 'typical'], plain: 'The time half the queries finish within (p50). A query the workload runs ten times counts ten times.' },
  { term: 'Slowest 5%', match: ['p95'], plain: 'The time one query in twenty takes or exceeds (p95).' },
  { term: 'Noise band', match: ['band'], get plain() { return `How far a query’s time must move to count as faster or slower: by more than ${share(rule('latency_band'))} of its old time and by more than ${rule('min_delta_ms')} ms. A smaller change is noise.` } },
  { term: 'Stored table', match: ['stored copy', 'rollup'], plain: 'A table Publisher builds ahead of time, so a query reads it instead of computing its answer in the database. A rollup stores a measure already added up by a few fields.' },
  { term: 'Build budget', plain: 'The most database time a day’s table builds may take. A set of tables over it is not chosen.' },
  { term: 'Materialize', match: ['materialized'], plain: 'Build a stored copy of a source ahead of time, so queries read the copy instead of the raw data.' },
  { term: 'Persist', match: ['persisted'], plain: 'Store the result of a view or a named query as a table, so a later run of it reads the table.' },
]

// ---- First use of a word a newcomer may not know ----
/**
 * Each word the app may show before saying what it means, and the GLOSSARY entry that says it. On every page, the
 * first time one of these appears in the text it gets a dotted underline and its plain meaning on hover or focus
 * (app.js defineTerms). Display only: no data field is renamed. `re` is matched against text, so "After" counts only
 * where it names the measurement ("After:", "(After)", "After replay"), not where it starts a sentence.
 */
export const TERMS = [
  { re: /\b(holdout|held-out)\b/i, term: 'Holdout' },
  { re: /\bkeep rule\b/i, term: 'Keep rule' },
  { re: /\b(goldens?|golden|keys?)\b/i, term: 'Right answer' },
  { re: /\bcandidates?\b/i, term: 'Change' },
  { re: /\broutes?\b/i, term: 'Route' },
  { re: /\bsign-off\b/i, term: 'Awaiting sign-off' },
  { re: /\bAfter(?=:|\)| replay| check)/, term: 'After' },
  { re: /\b(typical query|p50)\b/i, term: 'Typical query' },
  { re: /\b(slowest 5%|p95)/i, term: 'Slowest 5%' },
  { re: /\brollups?\b/i, term: 'Stored table' },
  { re: /\bpersist(ed)?\b/i, term: 'Persist' },
  { re: /\bmateriali[sz](e|ed|ation)\b/i, term: 'Materialize' },
  { re: /\bbaseline\b/i, term: 'Baseline' },
  { re: /\bvoid(ed)?\b/i, term: 'A voided run' },
]
/** The plain meaning of a GLOSSARY term, by its name. */
export const plainOf = (term) => GLOSSARY.find((g) => g.term === term)?.plain ?? null

// ---- How it works: the two loops ----
/**
 * What the app is, before any number: said first on the How it works page, of the record it shows. `target` is the
 * package the record is of; `quality` and `latency` say which it measured; `recording` that the page is a recording
 * (index.html's data-recording), else it is the history of a live install. With neither measurement known yet (the
 * names are not in), only the first line.
 */
export function storyLines({ target = '', quality = null, latency = null, recording = false } = {}) {
  const first = 'In real use, people and agents ask your model questions and run queries. You need the answers to be right (quality) and fast (latency): how long each answer takes.'
  if (quality === null && latency === null) return [first]
  const self = `This ${recording ? 'recording' : 'history'}${target ? ` of ${target}` : ''}`
  const said = quality && latency ? `${self} holds both: whether its answers were right, and how long they took.`
    : quality ? `${self} holds quality only: whether its answers were right. It has no latency measurement, so the latency loop below shows how one would run.`
      : latency ? `${self} holds latency only: how long its queries took. It has no quality measurement, so the quality loop below shows how one would run.`
        : `${self} has no measurement in it yet: the loops below show how one would run.`
  return [first, said]
}
/**
 * The line under the rings that opens each loop's real example from this record: only the loops it measured. Null
 * when it measured neither. `links` names the pages in order: 'question' (Life of a question), 'table' (Life of a
 * stored table).
 */
export function examplesLine({ quality = false, latency = false } = {}) {
  if (!quality && !latency) return null
  return quality && latency ? { say: 'Each loop with a real example from this record: ', links: ['question', 'table'] }
    : { say: `The ${quality ? 'quality' : 'latency'} loop with a real example from this record: `, links: [quality ? 'question' : 'table'] }
}
/**
 * The two loops, one step each. `say` is the step on the ring, `more` what the step does, and `page` the page of this
 * app that shows it, as [page, id]. A step with `from` shows a page that depends on the record (the newest kept
 * candidate, say): app.js fills it from the rows, and keeps `page` when the rows have none. A quality step's `phase`
 * names the part of a run it belongs to (rules.json search.phases): before any change, the search phase or the
 * answer phase.
 */
export const QUALITY_LOOP = [
  { phase: 'start', say: 'Questions with known right answers', page: ['quality-questions'], more: 'A set of questions, each with its right answer, fixed ahead of time: worked out from the raw data by two different queries that agree, or given by the model’s own definition or by a person.' },
  { phase: 'start', say: 'An agent reads the model first', page: ['quality-failures'], more: 'Before any question is asked, an agent reads the whole model, once for each version of it, and reports what a reader would get wrong: two fields that could both answer, a default that is not stated, a description that teaches something that fails. A script checks each claim it can. It is one agent call, far cheaper than asking every question.' },
  { phase: 'start', say: 'An agent answers each one', page: ['life-of-a-question'], more: 'An agent that never sees the right answers answers each question, searching the model the way a person’s agent would.' },
  { phase: 'start', say: 'Each answer is scored', page: ['quality-score'], more: 'A judge compares each answer’s result with the right answer: right or not. The model is measured twice (two tries), so one lucky answer does not count. A question right on one try and wrong on the other counts as not right yet.' },
  { phase: 'search', say: 'Check what search returned, before paying for answers', page: ['quality-search'], more: 'The searches the agent sent are run again and checked against the fields each right answer needs. No answer run is paid for it, it takes seconds, and it shows which questions search let down.' },
  { phase: 'search', say: 'Fix search: edit a description, check again, repeat', page: ['quality-search'], more: 'The loop edits a description so search finds a field it missed, then runs the searches again. An edit that finds more and loses nothing is kept; any other is undone. No answer run is paid for this, so it repeats until search finds what it can.' },
  { phase: 'answer', say: 'Find why the rest were wrong', page: ['quality-failures'], more: 'For each answer still not right: what went wrong after search? A term the model does not define, two fields that could both answer, a rule nobody wrote down.' },
  { phase: 'answer', say: 'Fix those in the model', page: ['candidates-quality'], from: 'quality-candidate', more: 'One change carries the fixes: a new measure or dimension, a clearer description, a line in the package’s guide. It sits on top of the search fixes. A change that adds a field or a definition gets a search check first, with no answer run paid for: when the searches agents already sent do not reach the new field, the loop stops before it pays for answers. Each change is numbered: Quality change 1, 2 and so on.' },
  { phase: 'answer', say: 'Ask again, and keep only what holds up', page: ['quality'], from: 'quality-run', more: 'The same questions are asked again with every change in place, twice over. A search fix stays if no answer got worse. The other fixes stay only when more answers come out right and no holdout question that passed every try before starts to fail (the keep rule). What does not hold up is undone, and the loop goes round again for what is still wrong.' },
]
export const LATENCY_LOOP = [
  // The record does not store where a workload came from, so this never says the logs chose it.
  { say: 'The queries to time', page: ['latency-workload'], more: 'The workload is the list of queries to time, each with how often it runs a day. It is read from Publisher’s logs or written by hand.' },
  { say: 'Pick results worth storing as tables', page: ['latency-options'], more: 'A simulator forecasts which results, stored ahead of time as tables, would save the most time, within a budget for building them.' },
  { say: 'Build the tables', page: ['latency-tables'], more: 'Publisher builds each chosen table, from a line in the model that asks for it.' },
  { say: 'Run the queries again', page: ['latency-replays'], from: 'latency-run', get more() { return `The workload runs again, with and without the tables, on the same server, ${numberWord(rule('timed_repeats'))} times each.` } },
  { say: 'Keep only if every answer is the same, a query it aimed at is faster and nothing is slower', page: ['latency'], from: 'latency-candidate', get more() { return `${latencyKeepWords()} Otherwise the tables are removed, or the change is left undecided when the replay could not show it either way.` } },
]

/** One part of an improve-quality run as rules.json names it (search.phases): { label, words }, or null. */
export const phaseOf = (key) => RULES?.search?.phases?.[key] ?? null
/** "Step 3", "Steps 5 and 6", "Steps 1 to 4". */
export const stepsWords = (from, to) => (from === to ? `Step ${from}` : to === from + 1 ? `Steps ${from} and ${to}` : `Steps ${from} to ${to}`)
/**
 * The parts a ring's steps fall into, in step order: [{ key, label, words, from, to }], steps counted from 1. Empty
 * for a ring whose steps name no part (the latency loop). Steps of one part sit together on the ring.
 */
export function ringPhases(steps) {
  const out = []
  ;(steps || []).forEach((s, i) => {
    const p = s.phase && phaseOf(s.phase)
    if (!p) return
    const last = out.at(-1)
    if (last && last.key === s.phase) last.to = i + 1
    else out.push({ key: s.phase, label: p.label, words: p.words, from: i + 1, to: i + 1 })
  })
  return out
}
/** Said once above both loops. */
export const LOOPS_LINE = 'Each loop has a quick check, which pays for no full run, and a full check. The quick one comes first.'
/** Under each ring, before a reader has touched it. One wording for a mouse, a keyboard and a touch screen. */
export const RING_HINT = 'Point at a step, or tap it, to read it.'
/**
 * The step a ring's middle shows: the one under the pointer while there is one, else the one picked (by a click, a
 * tap, Enter or Space, or keyboard focus). Each ring keeps its own pair, so the two rings never move together.
 */
export const ringShown = (picked, pointed) => (Number.isInteger(pointed) ? pointed : picked)

const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']
const two = (n) => String(n).padStart(2, '0')
/** "Dec 2, 19:08" (UTC), or "" for no time. */
export function when(t) {
  if (!t) return ''
  const d = new Date(t)
  if (Number.isNaN(d.getTime())) return String(t).slice(0, 16)
  return `${MONTHS[d.getUTCMonth()]} ${d.getUTCDate()}, ${two(d.getUTCHours())}:${two(d.getUTCMinutes())}`
}
/** "19:08" (UTC). */
export const clock = (t) => when(t).split(', ')[1] || ''
/** "Dec 2, 2026". */
export function day(t) {
  if (!t) return ''
  const d = new Date(t)
  return Number.isNaN(d.getTime()) ? String(t).slice(0, 10) : `${MONTHS[d.getUTCMonth()]} ${d.getUTCDate()}, ${d.getUTCFullYear()}`
}
/** Seconds as "45 s", "3 min 22 s", "1 h 4 min" or "1 h"; null for none. */
export function dur(s) {
  if (s === null || s === undefined || !Number.isFinite(Number(s))) return null
  const n = Math.round(Number(s))
  if (n < 60) return `${n} s`
  if (n < 3600) return `${Math.floor(n / 60)} min ${n % 60} s`
  return `${Math.floor(n / 3600)} h${n % 3600 >= 60 ? ` ${Math.floor((n % 3600) / 60)} min` : ''}`
}
/**
 * The one way the app writes a time: below one second in milliseconds ("26 ms", "709 ms"), from one second up in
 * seconds ("2.02 s", "11.5 s"). Null for none. A column or sentence never mixes "0.03 s" with "25 ms".
 */
export const secs = (ms) => (ms === null || ms === undefined || !Number.isFinite(Number(ms)) ? null
  : Math.round(Number(ms)) < 1000 ? `${msNumber(ms)} ms` : `${secNumber(Number(ms))} s`)
const msNumber = (ms, digits = 0) => Number(ms).toFixed(digits)
const secNumber = (ms, extra = 0) => (ms / 1000).toFixed((ms < 10000 ? 2 : ms < 100000 ? 1 : 0) + extra)
/**
 * A range of times with its unit once: "5.82–7.60 s". With no low end, "up to 7.60 s"; with neither, null.
 * Every range with a unit goes through here, so a number never runs into the next word.
 */
export function secsRange(lowMs, highMs) {
  const none = (v) => v === null || v === undefined
  if (none(highMs)) return none(lowMs) ? null : `from ${secs(lowMs)}`
  if (none(lowMs)) return `up to ${secs(highMs)}`
  if (lowMs === highMs || secs(lowMs) === secs(highMs)) return secs(lowMs)
  const ms = (x) => Math.round(Number(x)) < 1000
  if (ms(lowMs) && ms(highMs)) return `${msNumber(lowMs)}–${msNumber(highMs)} ms`
  if (!ms(lowMs) && !ms(highMs)) return `${secNumber(lowMs)}–${secNumber(highMs)} s`
  return `${secs(lowMs)} to ${secs(highMs)}`
}
/**
 * Two times as the text shown for each (`secs`), precise enough to tell them apart: "709 ms" and "26 ms"; "25.4 ms"
 * and "25.6 ms", or "2.021 s" and "2.024 s", when the usual digits match. Equal texts mean the shown numbers do not
 * differ, so nothing may call one faster. Null when either is missing.
 */
export function timesShown(beforeMs, afterMs) {
  if (secs(beforeMs) === null || secs(afterMs) === null) return null
  if (secs(beforeMs) !== secs(afterMs)) return [secs(beforeMs), secs(afterMs)]
  const small = Math.round(Number(beforeMs)) < 1000
  for (const digits of [1, 2]) {
    const one = (x) => (small ? `${msNumber(x, digits)} ms` : `${secNumber(Number(x), digits)} s`)
    if (one(beforeMs) !== one(afterMs)) return [one(beforeMs), one(afterMs)]
  }
  return [secs(beforeMs), secs(afterMs)]
}
/** True when two times show as the same text, so neither may be called faster. */
export const sameShown = (beforeMs, afterMs) => { const t = timesShown(beforeMs, afterMs); return !!t && t[0] === t[1] }
/** "0.93 s → 0.61 s", or "12 ms → 7 ms" when seconds would show "0.01 s → 0.01 s"; null when either end is missing. */
export const secsChange = (beforeMs, afterMs) => { const t = timesShown(beforeMs, afterMs); return t && `${t[0]} → ${t[1]}` }
/**
 * One query, before and with a candidate (history.malloy's query_pairs): "Slower, outside the noise: 0.68 s → 2.41 s".
 * Within the noise when the keep rule's band and floor say so (query_pairs' `move`, which the confirm stored). A query
 * the confirm left out of its comparison (rules.json left_out, by its stored `candidate_status`) has no move, and says
 * so. Null when either side has no time.
 */
export function pairWords(p) {
  const change = secsChange(p.base_ms, p.candidate_ms)
  if (change === null) return null
  if (RULES?.left_out?.[p.candidate_status]) return `Left out of the comparison: ${change}`
  if (p.move === 'within') return `Within the noise: ${change}`
  if (sameShown(p.base_ms, p.candidate_ms)) return `The same: ${change}`
  return `${Number(p.saved_ms) > 0 ? 'Faster' : Number(p.saved_ms) < 0 ? 'Slower' : 'The same'}, outside the noise: ${change}`
}
/**
 * The tables the router passed over for a query, and why (history.malloy's timing.skipped, a JSON list of the path
 * report's considered[]): "materialized, STALE." with its codes and the server's sentence when it sent them, one
 * sentence a table. Empty for none, and for text that is not that list.
 */
export function passedOver(v) {
  let list
  try { list = JSON.parse(v || '[]') } catch { return '' }
  if (!Array.isArray(list)) return ''
  return list.map((x) => {
    const codes = [x.reason || x.outcome, x.code, x.declineCode].filter(Boolean).join(', ')
    const said = x.detail ? `: ${String(x.detail).replace(/\.$/, '')}` : ''
    return `${x.kind || 'A table'}${codes ? `, ${codes}` : ''}${said}.`
  }).join(' ')
}
/** What one call of a replay was for (history.malloy's timing_calls `role`). */
/** Why search did not deliver a need the golden names (search_rows.py). */
export const MISS_REASON = {
  never_asked: 'Never asked: no search of its kind was sent, so it could not come back. The agent’s search wording (phrase detection) is the place to look.',
  undecided: 'Asked, not returned: a search of its kind was sent and it did not come back. Either the model’s docs do not say what the question asks, or the search wording was off.',
}
/** How a get_context call searched. */
export const SEARCH_MODE = { ranked: 'searched', enumerated: 'listed a type', listing: 'listed what is there' }
/** One search target as a line: its type and text, and what came back for it. */
export function targetLine(t) {
  const what = `${t.target_type || 'any'}: ${t.search_text ? `“${t.search_text}”` : '(no text: every one of the type)'}`
  if (t.entities_returned === null || t.entities_returned === undefined) return what
  const n = Number(t.entities_returned)
  if (!n) return `${what} · nothing came back`
  const need = Number(t.required_returned) || 0
  return `${what} · ${plural(n, 'result', 'results')} back${need ? `, ${need} the golden needs` : ''}`
}
export const CALL_ROLE = { warmup: 'Warm-up, not timed', timed: 'Timed', other: 'Sent again: a cache-buster, or an --as-of form that did not run' }
/** A count of tokens as "950", "45k" or "1.2M"; null for none. */
export function count(n) {
  if (n === null || n === undefined || !Number.isFinite(Number(n))) return null
  const v = Number(n)
  if (v < 1000) return String(Math.round(v))
  if (v < 1e6) return `${(v / 1e3).toFixed(v < 1e4 ? 1 : 0)}k`
  return `${(v / 1e6).toFixed(v < 1e7 ? 1 : 0)}M`
}
/** Bytes as "0 bytes", "12 KB", "340 MB", "1.2 GB" or "3.4 TB"; null for none (never "0" for a number not recorded). */
export function bytes(n) {
  if (n === null || n === undefined || n === '' || !Number.isFinite(Number(n))) return null
  const v = Number(n)
  if (v < 1000) return `${Math.round(v)} bytes`
  const units = ['KB', 'MB', 'GB', 'TB', 'PB']
  let x = v / 1000
  let i = 0
  while (x >= 1000 && i < units.length - 1) { x /= 1000; i++ }
  return `${x < 10 ? x.toFixed(1) : Math.round(x)} ${units[i]}`
}
/** An option's predicted bytes a day beside today's: "8.2 GB to 12 GB (predicted), 12% less to 28% more than today; 9.3 GB today (measured)"; null when neither end is known. */
export function bytesDayWords(o) {
  const l = o.warehouse_bytes_per_day_low, u = o.warehouse_bytes_per_day_high, t = o.today_bytes_per_day
  const low = bytes(l), high = bytes(u), today = bytes(t)
  if (low === null && high === null) return null
  const said = high === null ? `at least ${low}` : low === null ? `at most ${high}` : low === high ? low : `${low} to ${high}`
  if (today === null) return `${said} (predicted)`
  // Against today only when both ends are known: one end is no comparison.
  const one = (x) => { const p = Math.round((Number(x) / Number(t) - 1) * 100); return p === 0 ? 'about the same' : `${Math.abs(p)}% ${p > 0 ? 'more' : 'less'}` }
  const a = one(l), z = one(u)
  const share = low === null || high === null || !Number(t) ? '' : `, ${a === z ? a : `${a} to ${z}`}${a === z && a === 'about the same' ? ' as' : ' than'} today`
  return `${said} (predicted)${share}; ${today} today${o.today_bytes_basis ? ` (${o.today_bytes_basis})` : ''}`
}
/** Whether an option's reads pay for its refreshes: "A refresh pays for itself after 1.8 to 5.1 reads; the log shows 3.6 between refreshes: about even". */
export function paysWords(o) {
  if (o.pays_for_builds === 'never') return 'Never, on cost alone: a read of its tables costs no less than the query does today'
  const few = (n) => String(Number(Number(n).toPrecision(2)))
  const low = o.break_even_reads_per_refresh_low, high = o.break_even_reads_per_refresh_high
  if (low === null || low === undefined) return null
  const need = high === null || high === undefined ? `at least ${few(low)}` : few(low) === few(high) ? few(low) : `${few(low)} to ${few(high)}`
  const line = `A refresh pays for itself after ${need} read${need === '1' || need === 'at least 1' ? '' : 's'}`
  if (o.reads_per_refresh === null || o.reads_per_refresh === undefined) return `${line}. How many it gets is not known: no log counted them`
  const so = { yes: 'it pays', no: 'it costs more than it saves', 'about even': 'about even' }[o.pays_for_builds] || 'whether it pays is not known, since the most it needs is not'
  return `${line}; the log shows ${few(o.reads_per_refresh)} between refreshes: ${so}`
}
/** What an answerer read and wrote, in tokens: "1.2M read, 45k written"; null when none was recorded. */
export const tokenWords = (read, written) => (count(read) === null && count(written) === null ? null : [count(read) === null ? null : `${count(read)} read`, count(written) === null ? null : `${count(written)} written`].filter(Boolean).join(', '))
/** A fraction as "88%". */
export const pct = (x) => `${Math.round(Number(x) * 100)}%`
/** "9 of 10"; null when there is no first number. */
export const of = (v, n) => (v === null || v === undefined ? null : n === null || n === undefined ? `${v}` : `${v} of ${n}`)
/** A check's two tries, each "9 of 11": over the questions it could score, as each try's own page counts them. */
export const checkTries = (k) => [k.passed_a, k.passed_b].map((v) => of(v, k.cases == null ? null : k.cases - (k.no_golden || 0)) ?? '?')
/** The questions of a check no try answered, as they have no verified golden; null with none. */
export const checkLeftOut = (k) => (k.no_golden ? `${k.no_golden} of its ${plural(k.cases, 'question')} ${k.no_golden === 1 ? 'is left out: it has' : 'are left out: they have'} no verified golden` : null)
/** "49% to 97%" for a stored range; "" for none. */
export const range = (low, high) => (low === null || low === undefined ? '' : `${pct(low)} to ${pct(high)}`)
/** "70 to 75 of 82" for the two runs of a check, or "70 of 82" when they agree. */
export const between = (lo, hi, n) => (lo === null || lo === undefined ? null : lo === hi ? `${lo} of ${n}` : `${lo} to ${hi} of ${n}`)
/** A verdict in words, with a mark a reader can scan for. */
export function outcomeText(outcome) {
  return { right: '✓ Right', wrong: '✗ Wrong', 'no verdict': '– No verdict', 'not counted: key judged wrong': '– Not counted: the judge says the right answer is wrong' }[outcome] || outcome || ''
}
/** n things, with the word in the singular for one: plural(1, 'run') is "1 run". */
export const plural = (n, word, many = `${word}s`) => `${n} ${n === 1 ? word : many}`
/**
 * The line over a list the model cut to its newest rows: "Showing the newest 500 of 812 runs; the older ones are not
 * listed." `total` is a count measure, never the number of rows. Null when every row is shown.
 */
export const listedOf = (shown, total, word, many) => (total != null && Number(total) > shown
  ? `Showing the newest ${shown} of ${plural(Number(total), word, many)}; the older ones are not listed.` : null)
/** "+5", "−2" or "no change": how many more questions a try got right. */
export const delta = (n) => (n > 0 ? `+${n}` : n < 0 ? `−${-n}` : 'no change')
/**
 * A change's answers right before it and with it: the questions right on EVERY try of each side, whole
 * (history.malloy candidate_right_counts, the loop's own reading of a question's tries). A question right on one
 * try and wrong on another is not right. Null when either side has no count.
 */
export function rightBeforeAndWith(c) {
  const before = num(c?.base_right_every), after = num(c?.cand_right_every)
  return before === null || after === null ? null : { before, after }
}
/**
 * A candidate's effect, as the model decided it: measured, else predicted; null for none. A quality candidate is
 * shown over the whole set, in questions right on every try: "70 → 75 of 80".
 */
export function effectText(c) {
  if (!c || !c.effect_kind) return null
  const right = rightBeforeAndWith(c)
  if (c.effect_kind === 'measured' && c.effect_from === 'candidate' && right) return `${right.before} → ${right.after}${c.out_of == null ? '' : ` of ${c.out_of}`}${isTrue(c.screened_on_focus) ? ' focus questions' : ''}`
  // A prediction kept in money is not shown: the app says what a change costs in time and bytes.
  if (c.effect_unit !== 'ms' && c.effect_unit !== 'questions') return null
  const f = c.effect_unit === 'ms' ? secs : (v) => v
  const t = `${of(f(c.effect_before), c.effect_before_of) ?? '?'} → ${of(f(c.effect_after), c.effect_after_of) ?? '?'}`
  if (c.effect_kind === 'predicted') return `predicted ${METRIC_WORDS[c.predicted_metric] || ''}${t}`
  if (c.effect_unit === 'ms') {
    // A replay of the published version, in the numbers the latency goal is in.
    const per = [secsChange(c.baseline_p50_ms, c.confirm_p50_ms) && `typical query ${secsChange(c.baseline_p50_ms, c.confirm_p50_ms)}`, secsChange(c.baseline_p95_ms, c.confirm_p95_ms) && `slowest 5% ${secsChange(c.baseline_p95_ms, c.confirm_p95_ms)}`].filter(Boolean)
    return `${per.length ? per.join(', ') : `${METRIC_WORDS.total_ms}${t}`}${replayedOn(c)}`
  }
  return c.effect_from === 'confirm' ? `${t} on ${c.confirm_test_package_words || 'the published version'}` : c.effect_from === 'confirm_check' ? `${t} on every question, with every kept candidate` : t
}
/**
 * Where a latency confirm replayed: a test package, the published version once a person published it, else here, with
 * its tables built (a local confirm publishes nothing).
 */
const replayedOn = (c) => (c.confirm_test_package_words ? ` on ${c.confirm_test_package_words}` : c.status === 'published' ? ' on the published version' : ', replayed here with its tables built')
/**
 * What an edit did to the answerer's tokens, beside its effect on answers: "tokens per answer 110 → 210 (+91%, a large
 * rise)". The model decides what is large (changes.malloy, token_rise_large); the keep rule never reads tokens. Null when
 * either side recorded none.
 */
export function tokenChangeText(c) {
  if (!c || c.baseline_tokens_per_answer == null || c.candidate_tokens_per_answer == null) return null
  const n = (v) => Math.round(Number(v)).toLocaleString('en-US')
  const change = c.token_change == null ? '' : `${Number(c.token_change) >= 0 ? '+' : ''}${Math.round(Number(c.token_change) * 100)}%`
  const large = isTrue(c.token_rise_large) ? 'a large rise' : ''
  const note = [change, large].filter(Boolean).join(', ')
  return `tokens per answer ${n(c.baseline_tokens_per_answer)} → ${n(c.candidate_tokens_per_answer)}${note ? ` (${note})` : ''}`
}
/** A candidate's effect on answers, and beside it its change in tokens. */
export const effectWithTokens = (c) => [effectText(c), tokenChangeText(c)].filter(Boolean).join('; ') || null
/** What a stored prediction or replay number measures, said before it. */
export const METRIC_WORDS = { p95_ms: 'slowest 5% of queries ', p50_ms: 'typical query ', total_ms: 'every query’s time added up ' }
/** A stored boolean, which a query may return as text. */
export const isTrue = (v) => v === true || v === 'true'
/** Whether a search hit came back for none of the search's targets: its stored `matched`. */
export const hitUnmatched = (h) => !isTrue(h?.matched)

// The gates R candidate went past (refusals.CANDIDATE_GATES), in words, as rules.json says them (refusals.GATE_WORDS).
export const GATE_WORDS = new Proxy({}, { get: (_, k) => RULES?.gates?.[k] })
/** "1 of 3 tries, 1 neither right nor wrong": the tries a question was wrong, from a decision row's `fails` (wrong) and `failed` (every try
 * that did not pass, an unsure judge included, which is neither right nor wrong). */
export const wrongOfTries = (fails, failed, attempts) => {
  const neither = Number(failed || 0) - Number(fails || 0)
  return `${Number(fails || 0)} of ${plural(Number(attempts || 0), 'try', 'tries')}${neither > 0 ? `, ${neither} neither right nor wrong` : ''}`
}
/** The changes that ended the search phase early, with search findings open, and stored why (record.py's search_first and search_open gates). */
export const searchEndedBy = (cands) => (cands || []).filter((c) => c.why && String(c.gates || '').split(',').some((g) => g === 'search_first' || g === 'search_open'))
export const gateWords = (gates) => cap1(String(gates || '').split(',').filter(Boolean).map((g) => GATE_WORDS[g] || g).join('; ') || 'a check that asks for a reason')
/**
 * What a measurement answered, in words: "Focus: the targets of a candidate, … (17 questions)", "Every question in
 * the set (40 questions); focus was asked for and fell back: the candidate names fewer than 3 targets".
 */
export function selectionText(m) {
  if (!m) return ''
  const what = isTrue(m.confirms_kept) ? 'After: every question, with the kept changes' : cap1(m.selection_label || 'every question in the set')
  const n = m.selection_members != null ? ` (${plural(m.selection_members, 'question')})` : ''
  const fell = m.selection_reason_label ? `; ${m.selection_requested || 'focus'} was asked for and fell back to every question, because ${m.selection_reason_label}` : ''
  return `${what}${n}${fell}`
}
const cap1 = (t) => String(t).replace(/^./, (x) => x.toUpperCase())
/**
 * The recently-asked headline of one check, or null when nobody asked a stored question in its window (the app then
 * falls back to the test split): "5 of 7 recently asked questions passed".
 */
export function recentLine(r) {
  if (!r || !r.n) return null
  return `${of(r.passed, r.n)} recently asked questions passed`
}
/** Whether two rates differ, by the only rule the app uses across windows: their 95% ranges do not overlap. */
export const rangesOverlap = (x, y) => x.low <= y.high && y.low <= x.high
/** The parts of an answer's key: "<measurement>|<question>|<attempt>". A question id never holds a |. */
export function answerKey(key) {
  const [run, qid, attempt] = String(key ?? '').split('|')
  return { run, qid, attempt }
}

/**
 * The question by question comparison of a candidate with the model it started from, from the keep rule's evidence
 * (`change`: fixed, same, unstable or regressed). "Same 15 questions on both. 3 fixed, 9 unchanged, 3 unstable
 * (q8, q9, q10), 0 regressed."
 */
export function changeLine(rows, name = (q) => q) {
  const list = (rows || []).filter((r) => r && r.change)
  if (!list.length) return ''
  const of = (c) => list.filter((r) => r.change === c)
  const unstable = of('unstable')
  return `Same ${list.length} question${list.length === 1 ? '' : 's'} on both. ${of('fixed').length} fixed, ${of('same').length} unchanged, ${unstable.length} unstable${unstable.length ? ` (${unstable.map((r) => name(r.qid)).join(', ')})` : ''}, ${of('regressed').length} regressed.`
}
/**
 * The quality headline from each question's stability over every run of the model people use now (the
 * question_stability source's totals): "15 questions: 11 always pass, 2 always fail, 2 unstable". 100% is every
 * question always passing. Held questions (no scored try, or a doubted golden) are said last, when there are any.
 */
export function stabilityLine(t) {
  if (!t || !t.question_count) return ''
  const held = t.held_count ? `, ${t.held_count} held` : ''
  return `${t.question_count} question${t.question_count === 1 ? '' : 's'}: ${t.always_pass_count} always pass, ${t.always_fail_count} always fail, ${t.unstable_count} unstable${held}`
}
/** A stored error as one line a person reads: the message inside an HTTP error's JSON, else its first line. */
export function errorText(error) {
  if (!error) return ''
  const text = String(error)
  const at = text.indexOf('{')
  if (at >= 0) {
    try {
      const m = JSON.parse(text.slice(at)).message
      if (m) return String(m)
    } catch {
      // A stored error is often cut short, so its JSON never closes: take the message as far as it goes.
      const cut = /"message"\s*:\s*"((?:[^"\\]|\\.)*)/.exec(text.slice(at))
      if (cut) return `${cut[1].replace(/\\(.)/g, (_, ch) => ch).slice(0, 300)}…`
    }
  }
  return text.split('\n')[0].slice(0, 200)
}
/**
 * Which baseline a confirm replay is compared with, in one line. `basis` is the model's `baseline_basis`: 'beside'
 * (replayed beside the confirm) or 'same_run' (replayed in the same workflow run) are on the same server; anything
 * else is the candidate's earlier baseline, from another server session.
 */
export const baselineLine = (basis) => (basis === 'beside' || basis === 'same_run'
  ? 'Compared with the model without it, replayed on the same server, in the same run.'
  : 'Compared with an earlier replay of the model without it, from another server session. Part of the difference may be the server, not the change.')
/**
 * Why a confirm replay refused a change, one line per query: a query that ran on the base and failed with the new
 * tables, or returned different rows. `pairs` are candidate_pairs rows. Empty when no query explains it.
 */
export function refusalLines(pairs) {
  const text = (p) => `“${String(p.query_text || p.query_id || '').replace(/\s+/g, ' ').trim()}”`
  return (pairs || []).flatMap((p) => {
    if (p.candidate_error && !p.base_error) return [`${text(p)} ran on the base and failed with the new tables: ${errorText(p.candidate_error)}`]
    if (p.base_ms != null && p.candidate_ms != null && (p.same_rows === false || p.same_rows === 'false')) return [`${text(p)} returned different rows with the new tables.`]
    return []
  })
}
/** Where a question came from, without a file path or a commit: "The logs, Nov 30 to Dec 3" or "Written with the package". */
export function sourceWords(source) {
  const m = /^logs (\d{4}-\d{2}-\d{2})\.\.(\d{4}-\d{2}-\d{2})/.exec(String(source || ''))
  if (m) return `The logs, ${day(m[1])} to ${day(m[2])}`
  if (/^logs/.test(String(source || ''))) return 'The logs'
  return source ? 'Written with the package' : ''
}
/** A query in one readable line: the first line of its text, else its source and id. */
export function queryLine(t) {
  const text = String(t.query_text || '').split('\n').map((l) => l.trim()).find(Boolean)
  if (text) return text.length > 110 ? `${text.slice(0, 108)}…` : text
  return `${t.source_name || 'A query'} · ${t.query_id}`
}
/** The edges, in milliseconds, of the bins the latency histogram counts query times in: a log scale. */
export const TIME_BINS = [100, 300, 1000, 3000, 10000, 30000]
/** How many queries (each counted `weight` times) fall in each bin: [{ label, n, share }], fastest first. */
export function histogram(times, weights = []) {
  const edges = [0, ...TIME_BINS, Infinity]
  const bins = edges.slice(0, -1).map((lo, i) => ({ lo, hi: edges[i + 1], n: 0 }))
  let total = 0
  times.forEach((ms, i) => {
    if (ms === null || ms === undefined) return
    const w = weights[i] ?? 1
    bins.find((b) => ms >= b.lo && ms < b.hi).n += w
    total += w
  })
  const s = (ms) => (ms < 1000 ? `${ms} ms` : `${ms / 1000} s`)
  return bins.map((b) => ({ ...b, share: total ? b.n / total : 0, label: b.lo === 0 ? `under ${s(b.hi)}` : b.hi === Infinity ? `${s(b.lo)} or more` : `${s(b.lo)} to ${s(b.hi)}` }))
}
/** Parse stored JSON text; null when it is empty or not JSON. */
export function parse(text) {
  if (text === null || text === undefined || text === '') return null
  if (typeof text !== 'string') return text
  try { return JSON.parse(text) } catch { return null }
}
/** Why a question is not scored, and what a person does about it: { why, todo }; null when it is scored. */
/**
 * Whether a question's answers are scored: its golden is verified, or an agent repaired it. A repaired golden is scored
 * from the next run on (reference/repair-agent.md); a person still reviews the repair.
 */
/**
 * Show one chip of a filtered table that is already on the page: press the chip, then scroll the table's block into
 * view. `root` is the document. A plain link to the page would load it again at its top. Returns whether it found the
 * table.
 */
export function showInTable(root, kicker, key) {
  const bar = [...root.querySelectorAll('.chips[data-table]')].find((x) => x.dataset.table === kicker)
  if (!bar) return false
  bar.querySelector(`button[data-key="${key}"]`)?.click()
  const at = (bar.closest && bar.closest('.block')) || bar
  at.scrollIntoView({ behavior: 'smooth', block: 'start' })
  return true
}
/**
 * The latency change the Latency page leads with: the newest kept one (measured over its built tables, every
 * answer unchanged), else the newest change of any status. `cands` are candidate rows; null when there is none.
 */
export function leadChange(cands) {
  const mine = (cands || []).filter((c) => c.kind === 'latency' && c.candidate_id)
  const newest = (list) => list.reduce((a, c) => (!a || new Date(c.last_event_at) > new Date(a.last_event_at) ? c : a), null)
  return newest(mine.filter((c) => ['kept', 'published', 'merged'].includes(c.status))) || newest(mine)
}
/** Kept, or further along: the statuses a change keeps once the keep rule or a confirm check kept it. */
export const KEPT_STATUSES = ['kept', 'pr_opened', 'merged', 'published']
/**
 * The newest kept change of `kind` ('quality' or 'latency') that came after the newest measurement (`at`, a
 * timestamp), or null. A headline leads with it, because the newest measurement is then of the model before it.
 */
export function keptAfter(cands, kind, at) {
  const kept = (cands || []).filter((c) => c.kind === kind && c.candidate_id && KEPT_STATUSES.includes(c.status) && (!at || new Date(c.last_event_at) > new Date(at)))
  return kept.reduce((a, c) => (!a || new Date(c.last_event_at) > new Date(a.last_event_at) ? c : a), null)
}
/**
 * A kept quality edit as a headline, from its own check of every question beside the baseline check it beat:
 * "Kept Candidate 2: 33 of 40 answers right before it, 37 of 40 with it (right on every try)." Null when the
 * candidate carries no such check (one kept on focus questions only).
 */
export function keptQualityLine(c) {
  const right = rightBeforeAndWith(c)
  if (!c || !right || !c.out_of) return null
  return `Kept ${c.title || c.candidate_id}: ${right.before} of ${c.out_of} answers right before it, ${right.after} of ${c.out_of} with it (right on every try).`
}
/**
 * A kept latency change as a headline, against the replay of the model without it: on the same server when the base
 * was replayed beside the confirm or in its run (`baseline_basis`), else the candidate's earlier baseline, which is
 * said as such. "Kept: Candidate 1, built and checked: typical query 0.10 s → 0.01 s, ..." Null without both replays.
 */
export function keptLatencyLine(c) {
  if (!c || c.baseline_p50_ms === null || c.baseline_p50_ms === undefined || c.confirm_p50_ms === null || c.confirm_p50_ms === undefined) return null
  const p95 = secsChange(c.baseline_p95_ms, c.confirm_p95_ms)
  const against = c.baseline_basis === 'beside' || c.baseline_basis === 'same_run' ? 'each against a replay without it on the same server' : 'each against an earlier replay without it, from another server session'
  return `Kept: ${c.title || c.candidate_id}, built and checked: typical query ${secsChange(c.baseline_p50_ms, c.confirm_p50_ms)}${p95 ? `, slowest 5% ${p95}` : ''}, ${against}.`
}
/** A refused change in a table row: how many queries it broke, never their error, which its own page shows. */
export const refusedShort = (n) => (n ? `Not kept: ${n === 1 ? 'one query' : `${n} queries`} broke once its tables existed. Open it for the error.` : null)
/** Whether a run scores a question's key: Golden's rule (golden_rules.SCORED), as rules.json says it. */
export const isScored = (q) => (RULES?.keys?.scored || []).includes(q?.effective_status)
/** Why a golden needs a review, in Golden's words (golden_rules.NEEDS_REVIEW_BECAUSE), by the reason stored with it. */
const reviewBecause = (because) => RULES?.keys?.needs_review_because?.[because] ?? null
/**
 * The line for questions whose golden an agent repaired and no person has reviewed yet. They are scored, and they count
 * in every number. A person approves the repair in the run's pull request; until then, `R check` also prints each
 * run's number without them. Null when there are none.
 */
export function repairedLine(n) {
  if (!n) return null
  const one = n === 1
  return `${one ? '1 question’s right answer was' : `${n} questions’ right answers were`} corrected by an agent during a run. ${one ? 'Its' : 'Their'} answers are scored, and count in the numbers here. A person still reviews the correction, in the run’s pull request; until then, the run’s check also prints each number without ${one ? 'it' : 'them'}.`
}
export function notScored(q, latest) {
  if (!q || isScored(q)) return null
  const disagreed = latest && latest.agree === false
  if (q.effective_status === 'no_golden') return { why: 'it has no golden', todo: 'A golden has to be derived for it. No workflow does that yet for a question already in the set: ask for one, or retire the question with the review-set workflow so runs stop listing it.' }
  if (q.effective_status === 'invalid') return { why: 'a person rejected its golden in review', todo: 'Accept the golden instead with the review-set workflow (`R review --accept`), ask for a new golden to be derived, or retire the question (`R review --retire`).' }
  // Why it needs a review is what Key stored with it (needs_review_because), never worked out here.
  const g = (latest && parse(latest.golden_json)) || {}
  const because = latest?.needs_review_because
  const why = reviewBecause(because) || 'a person has to decide its golden'
  if (q.effective_status === 'needs_review' && because === 'held') return { why, todo: `Read why below${g.repair?.reason ? ` (“${g.repair.reason}”)` : ''}. Then decide it: reword or retire it with the review-set workflow, or let an agent decide (ask your agent to run the repair agent on this question with \`R repair --decide\`; it records that it chose).` }
  if (q.effective_status === 'needs_review') return { why, todo: 'Read the golden below. If it is right, accept it with the review-set workflow (`R review --accept`); if not, reject it (`R review --reject`). An accepted golden is scored from the next run on.' }
  return { why: disagreed ? 'the queries for its answer disagreed, so no golden was trusted' : 'nobody has checked its golden (it is provisional)', todo: 'A provisional golden is scored only once a new revision of it is derived and verified. No workflow does that yet for a question already in the set: ask for it to be derived again, or retire the question with the review-set workflow (`R review --retire`) so runs stop listing it.' }
}

// ---- Did search find what each answer needed (score_rules.SEARCH_SPLIT) ----
/**
 * The six groups of answers with a verdict, in the order a person reads them, with who acts on each. Whether search
 * found what an answer needed does not depend on its verdict, so an unsure answer has groups too.
 * The history model names each answer's group (`retrieval_group`); these are its words.
 */
export const SEARCH_GROUPS = [
  { key: 'found_right', label: 'Right, and its calls returned the fields', who: 'Nothing to fix.' },
  { key: 'found_wrong', label: 'Wrong, though its calls returned the fields', who: 'The agent had the data and built or read the answer wrong.' },
  { key: 'found_neither', label: 'Neither right nor wrong, and its calls returned the fields', who: 'A person reads the answer beside the golden: the judges disagreed, or were not sure.' },
  { key: 'missed_right', label: 'Right, though a field was never returned', who: 'A right answer is read by the fields its own final query read. So this answer read a field no call returned: its name came from a description that came back, or the server sent no report of what the query read.' },
  { key: 'missed_wrong', label: 'Wrong, and a field was never returned', who: 'The model’s docs did not let search find what the question needs. The model owner can fix this.' },
  { key: 'missed_neither', label: 'Neither right nor wrong, and a field was never returned', who: 'The model’s docs may not have let search find what the question needs; a person reads the answer beside the golden.' },
]
export const SEARCH_WORDS = { ...Object.fromEntries(SEARCH_GROUPS.map((g) => [g.key, g.label])), not_checkable: 'Not checked: no route is written for this model version, or no search was recorded', not_scored: 'Not scored' }
/**
 * The answers to a question the model has nothing to find for, by verdict: three more groups, beside the six. The model
 * does not define a term the question rests on, so search could return no field for it: that is its own status, said
 * in the framework's words (score_rules.ANSWER_SEARCH_WORDS, `nothing_to_find`), never "not checked". Read once the
 * rules are in; each has `key` (a retrieval_points count), `label` and `who`.
 */
export function nothingGroups() {
  const said = RULES?.framework?.answer_search?.nothing_to_find
  if (!said) return []
  const why = `${cap1(said.words)}.`
  return [
    { key: 'nothing_right', label: `Right, with ${said.label}`, who: `${why} The answer built the term itself, or handled the unclear question as the set asks.` },
    { key: 'nothing_wrong', label: `Wrong, with ${said.label}`, who: `${why} The model owner defines the term, from a source a person attests, or says in the model that nobody defines it.` },
    { key: 'nothing_neither', label: `Neither right nor wrong, with ${said.label}`, who: `${why} A person reads the answer beside the golden.` },
  ]
}
/** How many of a try's answers the model had nothing to find for (retrieval_points `nothing_*`). */
export const nothingCount = (p) => ['nothing_right', 'nothing_wrong', 'nothing_neither'].reduce((t, k) => t + (Number(p?.[k]) || 0), 0)
/** The answers whose search was not checked at all: no route written for the model version, or no search recorded. */
export const notCheckedCount = (p) => Math.max((Number(p?.not_checkable) || 0) - nothingCount(p), 0)
/** "3 answers had nothing to find: the model does not define a term the question rests on, ..." Empty with none. */
export function nothingLine(p, noun = 'answer') {
  const k = nothingCount(p)
  const said = RULES?.framework?.answer_search?.nothing_to_find
  if (!k || !said) return ''
  const wrong = Number(p.nothing_wrong) || 0
  return `${plural(k, noun)} had ${said.label}: ${said.words}.${wrong ? ` ${wrong} of them ${wrong === 1 ? 'was' : 'were'} wrong.` : ''}`
}
/** "2 answers were not checked: no route is written for this model version, or no search was recorded." Empty with none. */
export function notCheckedLine(p, noun = 'answer') {
  const k = notCheckedCount(p)
  return k ? `${plural(k, noun)} ${k === 1 ? 'was' : 'were'} not checked: no route is written for this model version, or no search was recorded.` : ''
}
/** "k of n entities found", for one answer or pooled over many. Null when nothing was needed. */
export function entitiesFound(found, needed) {
  if (!needed) return null
  return `${found ?? 0} of ${plural(needed, 'thing', 'things')} found`
}
/**
 * What search did, then the split by outcome: the one sentence (searchHead), then "It found every one for 41
 * questions; 37 of those were answered right." `p` is a retrieval_points row.
 * Null for no row.
 */
export function searchLine(p, noun = 'question') {
  const line = searchHead(p, noun)
  if (!p || !p.checked) return line
  return [line, searchRest(p, noun)].filter(Boolean).join(' ')
}
const were = (k) => (k === 1 ? 'was' : 'were')
/**
 * The first sentence of searchLine: the one sentence of the search measure (searchSentence), from the measurement's
 * own search_tries -> sentence row. With none (a record made before the measure), it says only that
 * search was not read: it never counts fields or "things", which is another unit than questions.
 */
export function searchHead(p, noun = 'question', sentence = null) {
  if (!p) return null
  if (sentence) return searchSentence(sentence)
  const unknown = p.not_checkable || 0
  if (!p.checked) return unknown ? `What search returned could be counted for no ${noun}. ${[nothingLine(p, noun), notCheckedLine(p, noun)].filter(Boolean).join(' ')}` : 'Search was not checked: no answer was scored.'
  return `How the agent’s calls got each of ${plural(p.checked, noun)} its fields is under the toggle.`
}
/** Each group of questions in words, in the order a person reads them. */
export const SPLIT_LEAD = { dev: 'Working questions', holdout: 'Holdout questions', test: 'Test questions' }
/**
 * One measurement's groups of questions in one line: "Working questions: 57 of 63 right + Holdout questions: 24 of 25
 * right." A count is right of all asked, as the headline's is; the rate over decided answers is the score line's. Null
 * with fewer than two groups. `splits` are measurement_splits rows.
 */
export function groupsLine(splits) {
  const rows = ['dev', 'holdout', 'test'].map((k) => (splits || []).find((x) => x.split === k)).filter((x) => x && Number(x.questions))
  if (rows.length < 2) return null
  return `${rows.map((x) => `${SPLIT_LEAD[x.split]}: ${of(x.passed, x.questions)} right`).join(' + ')}.`
}
/**
 * Every answer the tries did not get right, each kind named in the words the measurement page adds up with: { n, text },
 * "2 wrong, 1 left for a person". `points` are retrieval_points rows, one per try. A count is right of all asked, so
 * an answer left for a person and one not scored are each not right.
 */
export function notRightWords(points) {
  const sum = (k) => (points || []).reduce((t, p) => t + (Number(p[k]) || 0), 0)
  const answers = sum('answers'), right = sum('passed'), unsure = sum('unsure')
  const wrong = sum('scored') - right
  const none = answers - sum('scored') - unsure
  const text = [wrong ? `${wrong} wrong` : '', unsure ? `${unsure} left for a person` : '',
    none ? `${none} not scored` : ''].filter(Boolean).join(', ')
  return { n: answers - right, text }
}
/** The answers not right whose search was checked, by whether a field was never returned: the search split's wrong and neither groups. */
export function searchNotRightLine(p, tries = 1) {
  const missed = (Number(p.missed_wrong) || 0) + (Number(p.missed_neither) || 0)
  const found = (Number(p.found_wrong) || 0) + (Number(p.found_neither) || 0)
  // An answer to a question the model has nothing to find for is neither of the two: it is named as such.
  const nothing = (Number(p.nothing_wrong) || 0) + (Number(p.nothing_neither) || 0)
  const label = RULES?.framework?.answer_search?.nothing_to_find?.label
  return `${plural(missed + found + nothing, 'answer')} not right at the latest measurement${tries > 1 ? `, over its ${numberWord(tries)} tries` : ''}: ${missed} where a field was never returned, ${found} where its calls returned the fields${nothing && label ? `, ${nothing} where search had ${label}` : ''}.`
}
/** The rest of searchLine: the six groups as a breakdown, and what could not be checked. Empty when nothing. */
export function searchRest(p, noun = 'question') {
  const n = (k) => plural(k, noun)
  const unknown = p.not_checkable || 0
  const missed = p.checked - p.found
  let line = ''
  if (p.checked) {
    line += ` It found every one for ${n(p.found)}; ${p.found_right} of those ${were(p.found_right)} answered right.`
    if (missed) line += ` For the other ${missed} it missed something; ${p.missed_right} of those ${were(p.missed_right)} right anyway.`
  }
  if (unknown) line += ` ${[nothingLine(p, noun), notCheckedLine(p, noun)].filter(Boolean).join(' ')}`
  return line.trim()
}

// ---- The quality headline ----
/** The fewest questions a rate may be headlined from. One right out of one is not "100%". */
export const MIN_HEADLINE = 10
/**
 * Which number the Overview leads with, and why: { from, r | p, why }.
 * `from` is 'recent' (the recently asked questions, when the latest valid check scored MIN_HEADLINE or more of them),
 * 'test' (the test split, when it has that many), 'all' (every split together, with why the others were passed over),
 * 'few' (no rate at all: fewer than MIN_HEADLINE questions were scored) or 'none' (no valid check).
 * `points` are quality_points -> trend rows; `recent` the recently-asked rows of the same checks, oldest first.
 */
export function qualityHeadline(points, recent) {
  const scored = (points || []).filter((x) => x.scored > 0)
  const latest = scored.at(-1)
  const r = (recent || []).at(-1)
  if (!latest) return { from: 'none' }
  const n = (p) => (p ? p.questions ?? Math.round(p.scored / 2) : 0)
  if (r && r.n >= MIN_HEADLINE) return { from: 'recent', r }
  const at = scored.filter((x) => x.workflow_run_id === latest.workflow_run_id && x.check_n === latest.check_n)
  const test = at.find((x) => x.split === 'test')
  const all = at.find((x) => x.split === 'all')
  const why = [!r || r.window_asks == null ? 'no log sample covers the week before the check, so the recently asked questions are not known'
    : r.n ? `people asked only ${plural(r.n, 'holdout or test question')} in the week before the check` : 'nobody asked a holdout or test question in the week before the check']
  if (test && n(test) >= MIN_HEADLINE) return { from: 'test', p: test, n: n(test), why: why[0] }
  why.push(test ? `the test split has only ${plural(n(test), 'question')} that can be scored` : 'the set has no test split')
  if (all && n(all) >= MIN_HEADLINE) return { from: 'all', p: all, n: n(all), why: why.join(', and ') }
  return { from: 'few', p: all || test || latest, n: n(all || test || latest), why: why.join(', and ') }
}

// ---- A run, in a line ----
const lower1 = (t) => String(t).replace(/^./, (x) => x.toLowerCase())
/**
 * What a run was asked, in one line: the workflow, the target and the limits it was given. The full text stays
 * behind a toggle. A limit is a clause of the request that sets one ("never merge a pull request", "the whole set
 * each run"); an amount of money is left to the full text.
 */
export function requestSummary(w) {
  const text = String(w?.request || '').replace(/\s+/g, ' ').trim()
  if (!text) return null
  const named = /\b(optimize-quality|improve-quality|measure-quality|sample-logs|improve-latency|measure-latency|review-set|build-history-app)\b/.exec(text)?.[1]
  const what = named ? cap1(named.replace(/-/g, ' ')) : w.title || 'A run'
  const clauses = text.split(/(?<=[.;!?])\s+|[()]|,\s+|:\s+/).map((c) => c.trim().replace(/[.;!?]+$/, '')).filter(Boolean)
  const LIMIT = /\b(limit|never|at most|no more than|up to|whole|only|budget|no slices|do not|must not)\b/i
  const limits = []
  for (const c of clauses) {
    if (!LIMIT.test(c) || c.length > 90) continue
    const say = c.includes('$') ? 'a spending limit' : lower1(c)
    if (!limits.includes(say)) limits.push(say)
  }
  return `${what} on ${w.target || 'this package'}. ${limits.length ? `Limits: ${limits.slice(0, 5).join('; ')}.` : 'It named no limit.'}`
}
/** Text a person wrote, with each amount of money left out: the app shows cost in time, tokens and bytes only. */
export const withoutMoney = (text) => String(text ?? '').replace(/(?:US)?\$\s?\d[\d,]*(?:\.\d+)?\s?[kKmM]?\b/g, '[an amount of money]')

/** How many candidates ended each way, in words: "one candidate not kept", "2 candidates proposed". */
function candidateCounts(cands) {
  const out = []
  for (const kind of ['quality', 'latency']) {
    const mine = cands.filter((c) => c.kind === kind)
    const word = ['change', 'changes']
    const say = (n, what) => n && out.push(`${n === 1 ? 'one' : n} ${word[n === 1 ? 0 : 1]} ${what}`)
    say(mine.filter((c) => resultOf(c.status) === 'kept').length, 'kept')
    say(mine.filter((c) => c.status === 'predicted').length, 'proposed')
    // A change not kept, or left undecided, says why: its decision's reason, one count per reason.
    for (const result of ['dropped', 'undecided']) {
      const these = mine.filter((c) => resultOf(c.status) === result || (result === 'undecided' && c.undecided && !resultOf(c.status)))
      for (const why of [...new Set(these.map((c) => reasonWords(c.reason)))]) say(these.filter((c) => reasonWords(c.reason) === why).length, why ? `${resultWords(result)}: ${why}` : resultWords(result))
    }
    say(mine.filter((c) => c.status === 'open' && !c.undecided).length, 'still being measured')
  }
  return out
}
const list = (x) => (Array.isArray(x) ? x : [])
/** Whether a run recorded nothing: no check, replay, candidate, log sample or simulated option. */
export const recordedNothing = (w) => !w.checks_total && !w.measurements_taken && !w.samples && !w.options_scored && !list(w.candidates).some((c) => c.candidate_id)
/** Whether a run's kind of work is blocked by an error a person must clear (runs.malloy is_blocked): it still waits,
 * or it was ended with the reason `blocked`. Such a run is never folded away as one that stopped early. */
export const isBlocked = (k) => k?.status === 'blocked' || (k?.status === 'stopped' && k?.reason === 'blocked')
/** A run that ended without doing anything: it recorded nothing, is not running, and no workflow of it ended done. */
/** A run has a step that still reads running: one its facts counted (steps_running), whose stored deadline
 * (running_until, loop_rules.step_deadlines) has not passed. Past it, that step reads lost with no other write. */
export const stillRunning = (w, now = Date.now()) => Number(w?.steps_running) > 0 && !(w?.running_until && new Date(w.running_until).getTime() <= now)
export const stoppedEarly = (w) => recordedNothing(w) && !stillRunning(w) && !list(w.kinds).some(isBlocked) && !(w.workflows_done > 0 && !list(w.kinds).some((k) => ['stopped', 'lost'].includes(k.status)))
/**
 * A run's latest quality measurement in Score's one line, for a run with no check of two tries (a quick one): "one
 * measurement, not a check of two tries, so no number over time: 11 of 12 right; ...". `ms` are its measurement
 * rows (history.malloy measurements -> in_run). Null when it measured no answer.
 */
export function measuredOnce(ms) {
  const m = list(ms).filter((x) => x.kind === 'quality' && x.passed != null).at(-1)
  if (!m) return null
  return `one measurement, not a check of two tries, so no number over time: ${scoreLine({ right: m.passed, asked: m.questions, decided: m.decided, unsure: m.unsure })}`
}
/**
 * What a run found, in one plain sentence: "Answers right 77.5 → 83.5 of 88; one change kept.", "No change: none of
 * the 6 options scored was predicted to make a query faster.", "Stopped early: no end was recorded."
 * `change` gives the run's own start → end when the history has it (runChange): { quality, latency }; it replaces the
 * run row's one number, so a quality run and a latency run are both said start → end.
 */
export function runOutcome(w, change = {}) {
  const kinds = list(w.kinds)
  const cands = list(w.candidates).filter((c) => c.candidate_id)
  const stops = kinds.filter((k) => k.status === 'blocked' || k.status === 'stopped' || k.status === 'lost')
  const blocked = stops.find(isBlocked)
  const blockedBy = blocked ? String(blocked.reason_why || blocked.reason_label || 'it recorded no reason').replace(/\.$/, '') : null
  if (recordedNothing(w)) {
    if (stillRunning(w)) return 'Still running: nothing is recorded yet.'
    if (blocked) return `Blocked: ${blockedBy}.`
    if (stops.length) return stops[0].status === 'lost' ? 'Stopped early: it was cut off before it recorded anything.' : `Stopped early: ${stops[0].reason_label || 'it recorded no reason'}.`
    return w.workflows_done ? 'Finished. It recorded no measurement and tried nothing.' : 'Stopped early: it recorded nothing.'
  }
  const improved = (kind) => kinds.some((k) => k.kind === kind)
  const out = []
  // Two tries of one model are said as its questions right on every try, with the tries beside it.
  const two = (lo, hi) => (lo != null && hi != null && Number(lo) !== Number(hi) ? [lo, hi] : [null, null])
  const base = rightEveryTry(w.baseline_right_every, w.baseline_out_of, ...two(w.baseline_low, w.baseline_high))
  const q = rightEveryTry(w.quality_right_every, w.quality_out_of, ...two(w.quality_low, w.quality_high))
  if (change.quality) out.push(change.quality)
  else if (improved('improve_quality') && base) out.push(`before its change: ${base}${w.baseline_valid ? '' : ' (not a valid check)'}`)
  else if (q) out.push(q)
  else if (w.checks_invalid) out.push('its check was not valid, so it gave no quality number')
  else if (w.checks_unverified) out.push(`its ${w.checks_total > 1 ? 'checks are' : 'only check is'} unverified (one try, or part of the set), so it gives no number over time`)
  if (change.latency) out.push(change.latency)
  else if (w.latency_p50_ms != null) out.push(`typical query ${secs(w.latency_p50_ms)}, slowest 5% ${secs(w.latency_p95_ms)}`)
  out.push(...candidateCounts(cands))
  if (improved('improve_quality') && !cands.some((c) => c.kind === 'quality') && (base || q)) out.push('no change was tried')
  if (improved('improve_latency') && !cands.some((c) => c.kind === 'latency')) {
    out.push(!w.options_scored ? 'no set of tables was scored' : !w.options_faster ? `none of the ${plural(w.options_scored, 'set of tables', 'sets of tables')} scored was predicted to make a query faster${w.options_unknown ? `, and the time of ${w.options_unknown} is not known` : ''}` : `none of the ${plural(w.options_scored, 'set of tables', 'sets of tables')} scored was chosen`)
  }
  if (w.questions_sampled && !out.length) out.push(`picked ${plural(w.questions_sampled, 'new question')} from the logs`)
  else if (w.samples && !out.length) out.push('read the logs and picked no new question')
  const changed = cands.some((c) => resultOf(c.status) === 'kept' || c.status === 'predicted')
  const tried = improved('improve_quality') || improved('improve_latency')
  const tail = stillRunning(w) ? ' Still running.' : blocked ? ` Then it was blocked: ${blockedBy}.` : !stops.length ? '' : stops[0].status === 'lost' ? ` Then it was cut off: ${lower1(stops[0].kind_label)} never recorded an end.` : ` Then it stopped: ${stops[0].reason_label || 'it recorded no reason'}.`
  return `${tried && !changed && !stillRunning(w) ? 'Nothing kept: ' : ''}${cap1(out.join('; ')).replace(/^./, (x) => (tried && !changed && !stillRunning(w) ? x.toLowerCase() : x))}.${tail}`
}

// ---- A change's status in words ----
/** A latency change that held every rule and waits for a person: it changes the model's code, or its gain needs callers to change. */
export const needsApproval = (c) => c?.status === 'undecided' && c.reason === 'needs_approval'
/**
 * The words a change's row reads, from its stored codes (R5: the model stores codes, the app says them): `status`,
 * `reason` (its newest outcome's reason, decide_rules.REASONS), `kind`, `undecided` (still open though its run
 * stopped), `stop_reason` (the code its run's last workflow step ended with) and `confirm_run_id`. Returns
 * `status_words`, `reason_words`, `status_label`, `kind_label` and `stop_reason_label`, in rules.json's words.
 */
export function candidateWords(c) {
  const code = c?.status ?? null
  const status_words = code === null ? null : RULES?.status_words?.[code] ?? code
  const reason_words = c?.reason ? reasonWords(c.reason) ?? c.reason : null
  const undecided = isTrue(c?.undecided)
  const status_label = undecided ? 'stopped before it was decided'
    : needsApproval(c) ? `waiting for a person: ${reason_words}`
    : (code === 'dropped' || code === 'undecided') && reason_words ? `${status_words}: ${reason_words}`
      : c?.kind === 'latency' && code === 'kept' && c?.confirm_run_id ? RULES?.kept_replayed ?? status_words
        : status_words
  const kind_label = c?.kind ? kindWords(`improve_${c.kind}`) : null
  const stop_reason_label = undecided ? stopReasonWords(c?.stop_reason) : null
  return { status_words, reason_words, status_label, kind_label, stop_reason_label }
}

// ---- A step's, a kind's, a run's, a measurement's and a timeline row's words ----
// The model returns codes; these say them in rules.json's words, the lists' one home beside record.py (R5).
/** A step's status, or a candidate event, in words (rules.json status_words). A step a person voided is not counted. */
export const statusWords = (code) => (code === null || code === undefined ? null : code === 'voided' ? 'voided, not counted' : RULES?.status_words?.[code] ?? code)
/** Why a step stopped, in words (rules.json stop_reasons), or a command's exit; null for none. A code rules.json does
 * not name reads with its underscores as spaces. */
export const stopReasonWords = (code) => (!code ? null : /^exit /.test(code) ? `its command failed (${code})` : RULES?.stop_reasons?.[code] ?? String(code).replace(/_/g, ' '))
/** A kind of work in words ("Improve quality", rules.json kinds); the code itself when rules.json has none. */
export const kindWords = (kind) => (kind ? RULES?.kinds?.find((k) => k.kind === kind)?.kind_label ?? kind : null)
/** A workflow's task in words ("Measure quality", rules.json tasks). */
export const taskWords = (task) => (task ? RULES?.tasks?.[task] ?? task : null)
/** What a run is called, from its tasks in order (comma-joined codes): "Improve quality, then measure latency". */
export function runTitle(tasks) {
  const said = String(tasks ?? '').split(',').filter(Boolean).map(taskWords)
  return said.length ? said.map((w, i) => (i ? w.toLowerCase() : w)).join(', then ') : 'Run'
}
/** A run's kind of work (its `kinds` row: kind, status, reason) in words: kind_label, status_label, reason_label. */
export const kindStatusWords = (k) => ({ kind_label: kindWords(k?.kind), status_label: statusWords(k?.status), reason_label: stopReasonWords(k?.reason) })
/** Which questions a measurement answered and why its selection fell back, in words (rules.json selections,
 * fallbacks). */
export const selectionWords = (m) => ({
  selection_label: m?.selection ? RULES?.selections?.[m.selection] ?? m.selection : null,
  selection_reason_label: m?.selection_reason ? RULES?.fallbacks?.[m.selection_reason] ?? m.selection_reason : null,
})
/** A candidate event as a timeline row says it: "Quality change 1 kept by the keep rule", "kept at first; set aside
 * at 16:23 when a later check said ...". `e` carries the event's codes (timeline -> by_time). */
function candidateEventLabel(e) {
  const own = e.reason_code ? reasonWords(e.reason_code) ?? e.reason_code : null
  const said = e.event === 'open' ? 'opened' : e.event === 'predicted' ? 'predicted' : e.event === 'pr_opened' ? 'in a pull request'
    : e.event === 'merged' || e.event === 'published' ? e.event
      : e.event === 'kept' ? (isTrue(e.overturned) ? `kept at first; set aside at ${e.next_hhmm} when a later check said ${e.next_reason ? reasonWords(e.next_reason) ?? e.next_reason : 'not kept'}`
        : e.candidate_kind === 'latency' ? 'kept, built and checked by a replay'
          // What kept it is the reason its decision stored (decide_rules.KEPT_REASON): the search rule at the search
          // check, or an answer check that lost no question of an edit kept at search.
          : e.reason_code === 'search_rule_held' ? 'kept at the search check'
            : e.reason_code === 'search_gain_held' ? 'kept: it was kept at search and its answer check lost no question'
              : 'kept by the keep rule')
        : e.event === 'dropped' ? `${e.prev_outcome === 'kept' ? 'set aside, not kept' : statusWords('dropped')}${own ? `: ${own}` : ''}`
          : e.event === 'undecided' ? `undecided: ${own ?? 'it settled nothing'}`
            : e.event === 'reopened' ? 'reopened: what it was decided on changed' : e.event
  return `${e.name ?? 'A change'} ${said}`
}
/**
 * A timeline row (timeline -> by_time) in words, from its codes: its `label` when the model left it to the app (a
 * workflow step says its task, a candidate event its sentence), `status_label`, `reason` (why a step stopped, or why
 * a person voided it), and a check's `detail` with why it is not a valid number.
 */
export function timelineWords(r) {
  if (r.what === 'check') return { status_label: r.status, reason: null, detail: r.failed_test ? `${r.detail}; not a valid number: ${testWords(r.failed_test)}` : r.detail }
  if (r.what === 'candidate') {
    const set = isTrue(r.overturned) && r.status === 'kept' ? 'kept at first, then set aside' : r.prev_outcome === 'kept' && r.status === 'dropped' ? 'set aside, not kept' : statusWords(r.status)
    return { label: candidateEventLabel({ ...r, event: r.status }), status_label: set, reason: null }
  }
  return { label: r.label ?? (r.what === 'stage' ? taskWords(r.task) : null), status_label: statusWords(r.status),
    reason: r.status === 'voided' ? r.void_why ?? 'no reason was given' : stopReasonWords(r.reason_code) }
}

// ---- Why a candidate was dropped, from the keep rule's evidence ----
/**
 * One sentence for a dropped candidate. `c` carries its stored reason code (`reason`) and its words from the model
 * (`reason_words`); `st` is its evidence: `score` { gained, lost, net } (working questions that passed more often,
 * less often, and the difference) when its decision stored them. A code with stored evidence is said from the
 * evidence; any other takes the model's words.
 */
export function droppedWhy(c, st) {
  const code = c.reason || ''
  // Dropped at the search check: said as the change's own page says it, so it never reads like a drop by an
  // answer check.
  if (settledAt(c) === 'search') return searchStateWords({ state: 'dropped', reason_code: code })
  if (code === 'score_rises' && st?.score) return `Not kept: the working questions did not pass more often with it: it gained ${st.score.gained}, lost ${st.score.lost}, net ${signed(st.score.net)}.`
  const said = c.reason_words || code.replace(/_/g, ' ')
  return said ? `Not kept: ${said}.` : 'Not kept; no reason was recorded.'
}

const signed = (n) => (n > 0 ? `+${n}` : String(n))
/**
 * A change's targets over their tries, before and with it: "its 2 targets were wrong in 6 of 6 tries before and 0 of 6
 * with it (1 more was neither right nor wrong)". `t` is { n, ba, ca } with, for each side, the tries that were wrong (`bw`,
 * `cw`) and the tries that did not pass (`bf`, `cf`: the wrong ones and the ones with no verdict, which are neither
 * right nor wrong). Only a wrong try is called wrong; the others are named apart. A record that stored no count of
 * wrong tries has only the tries that did not pass. '' with no try with the change.
 */
export function targetTries(t) {
  if (!t || !t.ca) return ''
  const side = (wrong, failed, tries, when) => { const neither = Number(failed) - Number(wrong ?? failed); return `${wrong ?? failed} of ${tries}${when}${neither > 0 ? ` (${neither} more ${neither === 1 ? 'was' : 'were'} neither right nor wrong)` : ''}` }
  return `its ${plural(t.n, 'target')} ${t.n === 1 ? 'was' : 'were'} wrong in ${side(t.bw, t.bf, t.ba, ' tries before')} and ${side(t.cw, t.cf, t.ca, ' with it')}`
}
/**
 * Which check settled a quality change: 'search' (the search check kept it, dropped it or could not decide it),
 * 'answer' (an answer check did), or null: a latency change, one not decided yet, or one whose run made no search
 * check (its answers settled it, and there is nothing to tell apart). `searched` says its run made a search check.
 * The reason codes the search check settles a change with are rules.json's (search.settled_at_search).
 */
export function settledAt(c, searched = false) {
  if (!c || c.kind !== 'quality') return null
  if ((RULES?.search?.settled_at_search || []).includes(c.reason)) return 'search'
  return searched && (KEPT_STATUSES.includes(c.status) || c.status === 'dropped') ? 'answer' : null
}
/** Where a change was settled, in rules.json's words (search.settled): "At the search check, with no answer run paid for". '' for none. */
export const settledWords = (at) => (at ? cap1(RULES?.search?.settled?.[at] || '') : '')
/**
 * The reason codes a kept quality change stores (decide_rules.KEPT_REASON, REASONS): kept at its search check and
 * covered by an answer check that lost no question, kept at the search check alone, kept by the confirm check of every
 * kept change, and kept by the keep rule at its own answer check.
 */
export const KEPT_AT_SEARCH = 'search_gain_held'
export const KEPT_BY_KEEP_RULE = 'keep_rule_held'
export const KEPT_NOT_BY_SCORE = [KEPT_AT_SEARCH, 'search_rule_held', 'confirm_held']
// What a trigger of the keep rule asked the conductor to judge (record_schema.EXPLAIN_TRIGGERS).
/** Each trigger that asks for a written reason, in words, as rules.json says them. */
export const TRIGGER_WORDS = new Proxy({}, { get: (_, k) => RULES?.triggers?.[k] })
/**
 * One sentence for a kept quality candidate, from its decision: `st.score` { gained, lost, net, triggers, explanation },
 * `st.lost` (the questions it lost) and `st.targets` as droppedWhy reads them. Every lost question is named, and when
 * the keep rule asked for judgement, so are the triggers and the conductor's explanation.
 */
export function keptWhy(st, name = (r) => `“${r.question || r.qid}”`, c = null) {
  // What kept it is the reason code its decision stored (decide_rules.KEPT_REASON), never a guess. Kept at its search
  // check, or by the confirm check of every kept change: the keep rule's score was not what kept it, so it is said in
  // the stored reason's own words (decide_rules.REASON_WORDS).
  const code = c?.reason || ''
  if (KEPT_NOT_BY_SCORE.includes(code)) { const said = c.reason_words || reasonWords(code) || code.replace(/_/g, ' '); return /^kept\b/i.test(said) ? `${cap1(said)}.` : `Kept: ${said}.` }
  const sc = st?.score
  const t = st?.targets
  const tl = targetTries(t)
  // Said from the evidence rows: a question that got worse is named, whether it was a target or not.
  const lost = (st?.lost || []).map(name)
  const worse = lost.length ? ` ${lost.length === 1 ? 'One question got worse' : `${cap1(numberWord(lost.length))} questions got worse`}: ${lost.join('; ')}.` : ' No question got worse.'
  const triggers = String(sc?.triggers || '').split(',').filter(Boolean).map((k) => TRIGGER_WORDS[k] || k.replace(/_/g, ' '))
  const asked = triggers.length ? ` The keep rule left the call to the agent running the loop, because ${triggers.join(', and ')}; it kept the change. Its reasons are on the change’s page.` : ''
  // An older record stored no reason with a keep: one with the keep rule's own evidence (its score, or its targets'
  // tries) is the keep rule's; with neither, it is only said to be kept.
  if (!sc || sc.net == null) return `${code === KEPT_BY_KEEP_RULE || tl ? 'Kept by the keep rule' : 'Kept'}${tl ? `: ${tl}.` : '.'}${worse}${asked}`
  return `Kept by the keep rule: ${plural(sc.gained, 'question')} came out right more often with it and ${sc.lost} less often (net ${signed(sc.net)})${tl ? `; ${tl}` : ''}.${worse}${asked}`
}

// ---- A try measured in parts ----
/**
 * A list of measurements (or timeline rows) with the parts of one try folded into one item. A row with `parts` over 1
 * belongs to the try named by its check and side; the first part's place in the list is the try's. Each item is
 * { row } for a row on its own, or { parts: [rows], passed, questions } for a try: `passed` of `questions` over the
 * whole try, from the model.
 */
export function groupTries(rows) {
  const out = []
  const tries = new Map()
  for (const r of rows) {
    if (!(r.parts > 1) || r.check_n == null) { out.push({ row: r }); continue }
    const key = `${r.check_n}|${r.side}`
    if (!tries.has(key)) { tries.set(key, { parts: [], passed: r.try_passed ?? null, questions: r.try_questions ?? null }); out.push(tries.get(key)) }
    tries.get(key).parts.push(r)
  }
  return out
}
/** "72 of 82 right, measured in 2 parts". */
export const tryWords = (t) => `${of(t.passed, t.questions) ?? 'Not scored'}${t.passed == null ? '' : ' right'}, measured in ${plural(t.parts.length, 'part')}`
/** Whether stored text was cut when it was stored (record_text.CUT). */
export const wasCut = (text) => / \[…\]$/.test(String(text || ''))

// ---- The three stories: traffic, quality over time, latency over time ----
/** "People ran 18 different queries 104 times, on 3 sources, and asked 12 questions." Null when nothing is recorded. */
export function trafficLine({ queries = 0, runs = 0, sources = 0, asks = 0 } = {}) {
  const parts = []
  if (runs) parts.push(`People ran ${plural(queries, 'different query', 'different queries')} ${runs === 1 ? 'once a day' : `${runs} times a day`}, on ${plural(sources, 'source')}`)
  if (asks) parts.push(`${runs ? 'and asked' : 'People asked'} ${plural(asks, 'question')}`)
  return parts.length ? `${parts.join(', ')}.` : null
}
/** One scored try of the model in use, in Score's one line: "18 of 22 right; the rate is 18 of 20 (90%); left out of the rate: 2 unsure. Search found 84% of what they needed." */
export function qualityNow(p) {
  if (!p || !p.scored) return null
  const found = p.entities_needed ? ` Its searches and listings returned ${pct(p.entities_found / p.entities_needed)} of the things they needed.` : ''
  return `${scoreLine({ right: p.passed, asked: p.answers ?? p.scored, decided: p.scored, unsure: p.unsure })}.${found}`
}
/** The latest replay in a sentence: "Typical query 0.84 s, slowest 5% 3.20 s; 22% of runs take over 1 second." */
export function latencyNow(m) {
  if (!m || m.p50_ms == null) return null
  const over = m.share_instant == null ? '' : `; ${pct(1 - Number(m.share_instant))} of runs take over 1 second`
  return `Typical query ${secs(m.p50_ms)}, slowest 5% ${secs(m.p95_ms)}${over}.`
}
/**
 * A run's caveat (`R caveat`), cut to its first sentence. The whole caveat is shown on the run's page and its
 * candidates' pages. Null when the run has none.
 */
export function caveatHead(caveat) {
  const t = String(caveat ?? '').trim()
  if (!t) return null
  const first = t.match(/^.*?[.!?](?=\s|$)/)?.[0] ?? t
  return first.length > 90 ? `${first.slice(0, 89).trimEnd()}…` : first
}
/**
 * A candidate's mark on a trend: what was tried and whether it was kept, in words a newcomer reads. Never a stored
 * state's name ("refused", "dropped", "void").
 */
export function markWords(c) {
  const s = c?.status
  if (c?.kind === 'latency') {
    if (['kept', 'published', 'merged'].includes(s)) return `Faster tables kept: ${keptWords('latency')}`
    if (droppedAnswers(c)) return 'Faster tables tried, not kept: with them a query failed or an answer changed'
    if (droppedSlower(c)) return 'Faster tables tried, not kept: a query was slower with them'
    if (s === 'predicted' || s === 'pr_opened') return 'Faster tables proposed, not built yet'
    if (s === 'dropped') return 'Faster tables tried, not kept'
    if (needsApproval(c)) return 'Faster tables measured, waiting for a person to approve the change'
    return 'Faster tables tried, not decided'
  }
  if (KEPT_STATUSES.includes(s)) return 'Change kept'
  if (s === 'dropped') return 'Change tried, not kept'
  if (voided(c)) return 'Change not measured: its run was voided'
  if (s === 'undecided') return 'Change tried, undecided'
  return 'Change tried, not decided'
}
/** The mark of a flaw a run planted for a demo (a planted model_edits row). */
export const PLANTED_MARK = 'Flaw planted (demo)'
/**
 * Where each mark goes on a trend: a candidate on the last point measured at or before it (or the first, when it
 * came before every point); a mark with `after` (a planted flaw) on the first point at or after it, the model it
 * changed. `times` are the points' times, oldest first; `changes` are { at, text, after, ... }. Every mark is kept,
 * two on one point included: the chart staggers their labels. Returns [{ index, text, ...rest }], in point order.
 */
export function marksOn(times, changes) {
  const t = (v) => new Date(v).getTime()
  const out = []
  for (const { at, after, ...rest } of changes || []) {
    if (!at || !times.length || Number.isNaN(t(at))) continue
    let i = -1
    if (after) i = times.findIndex((x) => t(x) >= t(at))
    if (i < 0) times.forEach((x, k) => { if (t(x) <= t(at)) i = k })
    out.push({ ...rest, index: Math.max(0, i), at })
  }
  return out.sort((a, z) => a.index - z.index || t(a.at) - t(z.at)).map(({ at, ...m }) => m)
}
/** A small count in words: "one", "two", ... "ten", then digits. */
export const numberWord = (n) => ['no', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten'][n] ?? String(n)
/** "up from 33", "down from 0.10 s", "the same as before". */
const fromWords = (now, before, lower) => (before === now ? 'the same as before' : `${lower ? 'down' : 'up'} from ${before}`)
/**
 * The Overview's "Now" for quality, from a kept candidate's runs: "37 of 40 answers right, up from 33." Null
 * when it has no runs on both sides.
 */
export function overviewQualityLine(c) {
  const right = rightBeforeAndWith(c)
  if (!c || !right || !c.out_of) return null
  return `${right.after} of ${c.out_of} answers right, ${fromWords(right.after, right.before, right.after < right.before)}.`
}
/**
 * The Overview's "Now" for latency, from a kept set of tables: "A typical query takes 0.01 s, down from 0.10 s. The
 * slowest 5%: 0.40 s, down from 1.85 s." Null when it has no replay on both sides.
 */
export function overviewLatencyLine(c) {
  if (!c || c.baseline_p50_ms == null || c.confirm_p50_ms == null) return null
  const said = (now, before) => `${secs(now)}, ${Number(now) <= Number(before) ? 'down' : 'up'} from ${secs(before)}`
  const p95 = c.baseline_p95_ms != null && c.confirm_p95_ms != null ? ` The slowest 5%: ${said(c.confirm_p95_ms, c.baseline_p95_ms)}.` : ''
  return `A typical query takes ${said(c.confirm_p50_ms, c.baseline_p50_ms)}.${p95}`
}
/**
 * What a kept candidate changed, read from its diff (a model_edits row's `diff`): "two summary tables", "a fix to one
 * field's description", "a change of 4 lines to the model". `fix`: it undoes an earlier flaw.
 */
export function keptWhat(diff, fix = false) {
  const lines = String(diff || '').split('\n').filter((l) => /^[+-]/.test(l) && !/^(\+\+\+|---) /.test(l))
  const added = lines.filter((l) => l[0] === '+').map((l) => l.slice(1))
  const tables = added.filter((l) => /^\s*#\((materialize|rollup)\)/.test(l)).length
  if (tables) return `${numberWord(tables)} summary ${tables === 1 ? 'table' : 'tables'}`
  const docs = lines.filter((l) => /^[+-]\s*#\(doc\)/.test(l))
  if (docs.length && docs.length === lines.length) {
    const fields = new Set(docs.filter((l) => l[0] === '+').map((l) => l.slice(1)))
    const n = Math.max(1, fields.size)
    const what = docs.every((l) => /^[+-]\s+#\(doc\)/.test(l)) ? (n === 1 ? 'field’s description' : 'fields’ descriptions') : (n === 1 ? 'source’s description' : 'sources’ descriptions')
    return `${fix ? 'a fix to' : 'a change to'} ${numberWord(n)} ${what}`
  }
  return lines.length ? `a change of ${plural(lines.length, 'line')} to the model` : 'a change to the model'
}
/** The Overview's "Kept" for quality: "A fix to one field's description. (The flaw was planted for the demo.)" */
export function keptQualityWords(edit, undone) {
  if (!edit) return null
  const planted = undone?.kind === 'planted'
  return `${cap1(keptWhat(edit.diff, Boolean(undone)))}.${planted ? ' (The flaw was planted for the demo.)' : ''}`
}
/** The Overview's "Kept" for latency: "Two summary tables. Every answer stayed the same." */
export const keptLatencyWords = (edit) => (edit ? `${cap1(keptWhat(edit.diff))}. Every answer stayed the same.` : null)
/**
 * What quality is measured on: "40 questions with goldens (26 to improve on, 7 holdout, 7 test)". `c` is the
 * app's count of the questions: { scorable, live, splits: [{ split, n, scorable }] }.
 */
export function measuredOnQuality(c) {
  if (!c?.live) return null
  const name = { dev: 'to improve on', holdout: 'holdout', test: 'test', none: 'with no split' }
  const parts = (c.splits || []).filter((x) => x.scorable).map((x) => `${x.scorable} ${name[x.split] || x.split}`)
  const without = c.live - c.scorable
  return `${plural(c.scorable, 'question')} with goldens${parts.length ? ` (${parts.join(', ')})` : ''}${without ? `; ${without} more ${without === 1 ? 'has' : 'have'} no usable golden yet` : ''}`
}
/** What latency is measured on: "the 18 queries people ran, 104 times a day, on 3 sources" (a workload's runs are a day's). */
export function measuredOnLatency({ queries = 0, runs = 0, sources = 0 } = {}) {
  if (!runs) return null
  return `the ${plural(queries, 'query', 'queries')} people ran, ${runs === 1 ? 'once a day' : `${runs} times a day`}, on ${plural(sources, 'source')}`
}
/** The "Why not all of them" block's title: "Why not 40 of 40". */
export const whyNotTitle = () => 'Why not all right'
/** Who fixes a finding, in words, by the owner Diagnose stored, as rules.json says it (boxes/diagnose_rules.py OWNER_WORDS). */
export const OWNER = new Proxy({}, { get: (_, k) => RULES?.owners?.[k] })
/**
 * One question a measurement did not get right, in words: what went wrong (the judge's first sentence), who owns the
 * fix, and whether the loop can act on it. `a` is an answers -> misses row; `issues` the diagnosis's rows for its qid
 * in the same measurement.
 */
export function missWords(a, issues = []) {
  const owners = new Set((issues || []).map((i) => i.owner))
  const owner = isTrue(a.doubted) || owners.has('dataset') ? 'The right answer (suspect)'
    : owners.has('model') ? 'The model’s docs'
    : owners.has('package-skill') ? 'The package’s guide'
    : owners.has('retrieval') ? 'Search'
    : 'The agent’s judgement'
  // The judge's first sentence that says what differs (it often starts with what matched), its "golden" said as "key".
  const reason = String(a.judge_reason || '').trim().replace(/\bgolden(\Ws)?\b/gi, (m, s) => `right answer${s || ''}`)
  const sentences = reason.match(/[^.!?]+[.!?]+(?=\s|$)/g)?.map((x) => x.trim()) ?? (reason ? [reason] : [])
  const first = sentences.find((x) => /\b(not|no|differs?|against|wrong|miss(es|ed)?|instead|rather than|but)\b/i.test(x)) ?? sentences[0] ?? ''
  const what = a.no_golden ? 'It has no right answer to score against.' : first ? (first.length > 220 ? `${first.slice(0, 219).trimEnd()}…` : first) : `The judge marked it ${a.outcome || 'wrong'} and gave no reason.`
  const act = a.split === 'holdout' ? 'No: holdout questions are never targeted, by design.'
    : a.split === 'test' ? 'No: test questions are never targeted, by design.'
    : owner === 'The right answer (suspect)' ? 'Not until a person checks its right answer.'
    : owner === 'The model’s docs' ? 'Yes: a change to the model can aim at it.'
    : owner === 'The package’s guide' ? 'Yes: a change to the guide the package ships, in the model’s repository, can aim at it.'
    : owner === 'Search' ? 'Not by a change to the model alone: search ranked what it needed too low.'
    : 'Not by a change to the model: the agent chose wrong.'
  return { split: a.split, what, owner, act, cause: causeWords(issues, HELD_OUT_SPLITS.includes(a.split)) }
}
/**
 * Why a question failed, as Diagnose found it: its failure group in the framework's words and what the finding is
 * about ("A business definition is missing from the model: summer."), each once. `issues` are the diagnosis's rows for
 * the question in one measurement. A term the judge flagged is left out beside a diagnosed cause: it says the same
 * thing with less. A held-out question's says the group alone. '' with no finding.
 */
export function causeWords(issues, heldOut = false) {
  const all = issues || []
  const found = all.filter((i) => i.code !== 'UNDEFINED-TERM')
  return [...new Set((found.length ? found : all).map((i) => {
    const why = i.code === 'UNDEFINED-TERM' ? GAP_WORDS[i.code] : failureGroupWords(i.failure_group) || GAP_WORDS[i.code]
    const about = heldOut ? '' : String(i.subject || '').trim().replace(/^term:\s*/i, '')
    return why ? `${why}${about ? `: ${about}` : ''}.` : null
  }).filter(Boolean))].join(' ')
}
/**
 * The cause of each question a change aimed at: from the newest measurement diagnosed before the change was tried, as
 * a map qid -> causeWords. `issues` are the run's; `startedAt(run_id)` says when a measurement started.
 */
export function causesBefore(issues, triedAt, startedAt) {
  const at = (r) => String(startedAt(r.run_id) || '')
  const before = (issues || []).filter((i) => at(i) && at(i) < String(triedAt || ''))
  return new Map([...new Set(before.map((i) => i.qid))].map((qid) => {
    const mine = before.filter((i) => i.qid === qid)
    const newest = mine.map(at).sort().at(-1)
    return [qid, causeWords(mine.filter((i) => at(i) === newest))]
  }))
}
/**
 * The rows of a measurement's misses, each with missWords: `parts` is [[misses, issues], ...], one pair per part of a
 * try, so a miss is read with its own part's issues only. Two parts that share a question never lend each other theirs.
 */
export const missRows = (parts) => (parts || []).flatMap(([ms, is]) => (ms || []).map((a) => ({ a, w: missWords(a, (is || []).filter((x) => x.qid === a.qid)) })))
/** What one point of the quality trend measured, for its hover label. `planted`: its run's model had a planted flaw. */
export function qualityPointWhat(p, planted = false) {
  const tryOf = /try \d+ of \d+/.exec(String(p?.label || ''))?.[0]
  const what = p?.role === 'candidate' ? 'with the kept candidate' : planted ? 'the planted model, before any candidate' : 'the model before any candidate'
  return tryOf ? `${what}, ${tryOf}` : what
}
/** One point of the quality trend in counts: ["37 of 40 answers right", "Search found 52 of 60 things they needed"]. */
export const qualityPointCounts = (p) => [p?.scored ? `${of(p.passed, p.scored)} answers right` : 'Not scored', p?.entities_needed ? `Searches and listings returned ${p.entities_found} of ${p.entities_needed} things they needed` : null].filter(Boolean)
/**
 * The x labels of a trend: when each point ran, to the minute, or to the second where two share a minute. Never
 * "(2)".
 */
export function pointTimes(times) {
  const minute = (times || []).map((t) => when(t))
  const seen = minute.reduce((m, l) => m.set(l, (m.get(l) || 0) + 1), new Map())
  return (times || []).map((t, i) => (seen.get(minute[i]) > 1 ? whenSeconds(t) : minute[i]))
}
/** "Dec 9, 19:10:03" (UTC). */
export function whenSeconds(t) {
  if (!t) return ''
  const d = new Date(t)
  if (Number.isNaN(d.getTime())) return String(t).slice(0, 19)
  return `${when(t)}:${two(d.getUTCSeconds())}`
}
/**
 * Words the app never shows, each with the word it uses instead: one word per idea (change, run). Checked over
 * every string the app shows by words.test.mjs.
 */
export const RETIRED_WORDS = [['edit tried', 'change'], ['tried an edit', 'tried a change'], ['kept edit', 'kept change'], ['an edit is kept', 'a change is kept'], ['edit kept', 'change kept'],
  ['edit rejected', 'change tried, not kept'], ['edit void', 'change not measured'], ['tables refused', 'faster tables tried, not kept'], ['tables confirmed', 'faster tables kept'],
  ['workflow run', 'run'], ['workflows that', 'runs that'], ['attempt to improve', 'change']]

// ---- The rules each page is measured by, read from the recorded rows ----
/**
 * The quality rules, one line each: what the questions are, how each model is measured, the keep rule and the
 * smallest rate shown. `c` is the app's count of the questions: { live, scorable, splits: [{ split, n }] }.
 */
export function qualityRules(c) {
  const n = (s) => (c?.splits || []).find((x) => x.split === s)?.n || 0
  const uses = [n('dev') && `${n('dev')} working questions are read, with their right answers, to choose a change`, n('holdout') && `${n('holdout')} holdout questions are never read while choosing a change: they check that a change helps beyond the questions it studied`,
    n('test') && `${n('test')} test questions are never used to decide, so theirs is the honest number`].filter(Boolean)
  return [
    c?.live ? `Questions: ${plural(c.live, 'question')}${c.scorable < c.live ? `, ${c.scorable} with a right answer that can be scored` : ''}. Each right answer says who settles it. Where the data does, it is worked out two ways from the raw data, and the two must agree. Where a definition or a figure a person gave does, its page names that source, and the raw data only checks it.` : null,
    uses.length ? `${cap1(uses.join('. '))}.` : null,
    c?.live && !n('holdout') && !n('test') ? `${NO_HOLDOUT_WORDS} What guards against an edit that only fits these questions: a person reviews each kept change in its pull request, a check refuses a doc that pastes an answer in, and a change is always measured on the whole set.` : null,
    'Every model is measured twice, so a lucky answer is not taken for a real change.',
    'Keep rule: a change is kept only when the working questions, taken together, pass more often with it, and more of them gain than lose. The questions it was aimed at count like any other: they do not decide by themselves.',
    'A change is tried and not kept when a holdout question that passed every try before fails with it. It is left undecided when either of its two measurements was abandoned or never finished, or when a doubted golden decides it.',
    'Losing a question that passed every try before, losing one marked critical, losing at least as many questions as it gains overall (its net), or undoing an earlier kept change needs a written reason from the agent running the loop before the change is kept.',
    `A rate is never shown over fewer than ${MIN_HEADLINE} questions.`,
  ].filter(Boolean)
}
/** What the app says where a holdout check would be, for a set with one group. */
export const NO_HOLDOUT_WORDS = 'No holdout: this set has one group, which is normal for a set of a few dozen questions. Every question is a working question, and the holdout checks do not apply. Whether a kept change holds beyond the questions it was aimed at is its overfit note, written when its run ends: the notes are listed under these rules.'
/** What an overfit note is, said once where the notes are listed. */
export const OVERFIT_NOTE_WORDS = 'A change that adds a definition or builds a field can fit only the question it was aimed at. So when its run ends, the loop looks for a sibling: a question the change did not aim at that shares a pattern with one it did, sits in another family, and rests on a field the change added or on a definition its targets rest on. The note says what the sibling did at the final check, or that no such question was asked. A change that only describes what exists, makes values searchable or hides a wrong way gets no overfit check when it was kept for what search gained. One aimed at a question’s answer and kept at its answer check is looked at like the others: words written beside the question they fix are the easiest change to fit to one question. It is a note, never a rule: no run is invalid for lacking a sibling.'
/** How often tables are rebuilt, in words: "once a day", "every hour", "3 times a day". */
export function cadenceWords(perDay) {
  const n = Number(perDay)
  if (perDay == null || perDay === '' || !Number.isFinite(n) || n <= 0) return null
  if (n === 1) return 'once a day'
  if (n === 24) return 'every hour'
  return n > 1 ? `${Math.round(n * 10) / 10} times a day` : `every ${Math.round(1 / n)} days`
}
/** "1 hour", "2 hours", or "45 min 0 s" for a time that is not whole hours. */
export const hoursWords = (ms) => (Number(ms) % 3600000 === 0 ? plural(Number(ms) / 3600000, 'hour') : dur(Number(ms) / 1000))
/**
 * The latency rules, one line each, with the values the recorded run used. `o` is a simulated option (its budget,
 * refresh rate and slow-query line); `domains` the per-source targets; `row` a latency candidate whose replay recorded
 * its noise allowance (the defaults without one). A line whose value was not recorded is left out.
 */
export function latencyRules(o, domains = [], row = null) {
  const { band, minDelta } = noiseAllowance(row)
  const cadence = cadenceWords(o?.refreshes_per_day)
  const fresh = [...new Set((domains || []).map((d) => d.freshness_hours).filter((v) => v != null).map(Number))]
  const tails = [...new Set((domains || []).map((d) => d.tail_ms).filter((v) => v != null).map(Number))]
  return [
    `Goal: lower ${latencyAimsWords(o?.slow_query_ms ?? null)}, in that order.`,
    'Answers must not change: a change is not kept when any query returns other rows, fails, goes missing, or is cut off so its rows cannot be checked.',
    `Slower queries: a change is not kept when any one query it could touch gets slower by more than ${Math.round(band * 100)}% and ${minDelta} ms and, for a query answered live, its own measured noise. A query answered live whose SQL did not change cannot have been touched: its move is the machine’s noise.`,
    `Faster queries: a change is kept only when a query it was aimed at gets faster by more than ${Math.round(band * 100)}% and ${minDelta} ms and its own measured noise, and every query it was aimed at was measured in both replays. With no query named, the typical query the change could touch must. With the same answers and nothing measurably faster it is undecided, not kept.`,
    o?.max_build_ms_per_day != null ? `Build budget: at most ${hoursWords(o.max_build_ms_per_day)} of table builds a day.` : null,
    cadence ? `Freshness: tables refresh ${cadence}${fresh.length === 1 ? `, so data is at most ${fresh[0]} hours old` : ''}.` : null,
    tails.length === 1 ? `Each source’s target: its slowest 5% of runs under ${secs(tails[0]).replace(/^1\.00 s$/, '1 second')}.` : tails.length > 1 ? 'Each source has its own target for its slowest 5% of runs.' : null,
    'Priority: queries that run more often are fixed first.',
  ].filter(Boolean)
}
/** The workload in one line: "18 different queries, 104 runs a day. Each is timed <timed_repeats> times, cold." Null with no queries. */
export function workloadLine({ queries = 0, runs = null } = {}) {
  if (!queries) return null
  return `${plural(queries, 'different query', 'different queries')}${runs ? `, ${runs} runs a day` : ''}. Each is timed ${rule('timed_repeats')} times, cold (no result cache).`
}

// ---- Bytes read: shown only where the database reported them ----
/** Whether a list of byte counts was recorded: 'none', 'some' or 'all'. An empty list is 'none'. */
export function bytesKnown(values) {
  const have = (values || []).filter((v) => v !== null && v !== undefined && v !== '' && Number.isFinite(Number(v))).length
  return !have ? 'none' : have === values.length ? 'all' : 'some'
}
/** Said once, where cost is shown, when no row has bytes. `db` names the database when the rows record it. */
export const noBytesNote = (db) => `${db || 'This database'} doesn’t report how much data a query reads, so cost here is time only.`
/** Said once under a table where some rows have bytes and some do not. */
export const SOME_BYTES_NOTE = 'A dash means the database reported no bytes for that row.'
/** A byte count in a table cell: its size, or a dash when it was not reported. */
export const bytesCell = (v) => bytes(v) ?? '–'

// ---- What a change did to the model's files (history.malloy's model_edits) ----
/**
 * A unified diff as files of lines, for the app to draw as text: { path, added, removed, lines: [{ kind, text }] }.
 * A line's kind is add, del, same or hunk (the "@@" line that says where a part starts). The header lines of a file
 * (diff --git, index, ---, +++) name it and are not shown. A line counts as added or removed only inside a part, so a
 * removed line that starts with "--" is not read as a header. The text is never parsed as markup.
 */
export function diffFiles(text) {
  const files = []
  let f = null
  let inHunk = false
  for (const line of String(text ?? '').split('\n')) {
    const head = /^diff --git a\/(.*) b\/(.*)$/.exec(line)
    if (head || line.startsWith('diff --git ')) {
      f = { path: head ? head[2] : line.slice('diff --git '.length), added: 0, removed: 0, lines: [] }
      files.push(f)
      inHunk = false
    } else if (!f) {
      continue
    } else if (line.startsWith('@@')) {
      inHunk = true
      f.lines.push({ kind: 'hunk', text: line })
    } else if (!inHunk) {
      if (/^(new|deleted) file mode/.test(line)) f.lines.push({ kind: 'hunk', text: line.startsWith('new') ? 'A new file.' : 'The file was deleted.' })
    } else if (line.startsWith('+')) {
      f.added += 1
      f.lines.push({ kind: 'add', text: line })
    } else if (line.startsWith('-')) {
      f.removed += 1
      f.lines.push({ kind: 'del', text: line })
    } else if (line.startsWith('\\')) {
      f.lines.push({ kind: 'hunk', text: line })
    } else if (line !== '' || f.lines.length) {
      f.lines.push({ kind: 'same', text: line })
    }
  }
  // The split leaves an empty last line after the final newline: not a line of the file.
  for (const x of files) while (x.lines.length && x.lines.at(-1).kind === 'same' && x.lines.at(-1).text === '') x.lines.pop()
  return files
}
/** "1 file: 1 line added, 1 removed." from the stored counts of the whole change. */
export function editCount(e) {
  const files = String(e?.files || '').split(',').filter(Boolean).length
  if (!files) return 'It changed none of the model’s files.'
  return `${plural(files, 'file')}: ${plural(Number(e.added || 0), 'line')} added, ${Number(e.removed || 0)} removed.`
}
/** The note under a change too long to keep whole, or null. */
export const editCut = (e) => (isTrue(e?.truncated) ? `The diff is too long to keep whole. Only its first ${bytes(DIFF_SHOWN(e))} are shown; the counts above are for all of it.` : null)
const DIFF_SHOWN = (e) => new TextEncoder().encode(String(e?.diff ?? '')).length
/** The first 7 characters of a commit, as git shows it. */
export const shortCommit = (sha) => (sha ? String(sha).slice(0, 7) : null)
/** A link's address only when it is a web address: a stored value never becomes a script link. */
/** Every part's run id of a retrieval point: its `run_ids` (comma-joined) when the rows carry it, else its `run_id`. */
export const partRunIds = (p) => { const ids = String(p?.run_ids ?? '').split(',').map((x) => x.trim()).filter(Boolean); return ids.length ? ids : p?.run_id ? [p.run_id] : [] }
export const webUrl = (url) => (/^https?:\/\/[^\s]+$/i.test(String(url ?? '').trim()) ? String(url).trim() : null)
/**
 * What the app calls a change it shows beside a candidate's own: the flaw the candidate undoes, said plainly when it
 * was planted for a demo.
 */
export const undoneTitle = (e) => (e?.kind === 'planted' ? 'The flaw this undoes (planted for the demo)' : 'The candidate this undoes')
/** A run's own change that is not a candidate: a flaw planted for a demo. */
export const plantedTitle = 'The flaw planted for the demo'

// ---- The keep rule's rounds (history.malloy's decisions) ----
/**
 * One round's tally for the questions a candidate aimed at, both halves said the same way, then whether that is
 * better: "Wrong in 9 of 10 tries without the candidate, wrong in 0 of 10 with it. Better."
 */
export function aimedAtLine(d) {
  const [bf, ba, cf, ca] = [d?.base_failed, d?.base_attempts, d?.candidate_failed, d?.candidate_attempts].map((v) => (v == null || v === '' ? null : Number(v)))
  if (!ba || !ca) return 'Not tried on both sides yet.'
  const said = `Wrong in ${bf} of ${ba} tries without the candidate, wrong in ${cf} of ${ca} with it.`
  const before = bf / ba
  const after = cf / ca
  return `${said} ${after < before ? 'Better.' : after > before ? 'Worse.' : 'No better.'}`
}
/**
 * A round whose tallies for those questions are the round before's: its new tries were of other questions, so the
 * line says so instead of reading as the same round twice. Null for a round that tried them again.
 */
export function repeatedRound(d, prev) {
  if (!prev) return null
  const same = ['base_failed', 'base_attempts', 'candidate_failed', 'candidate_attempts'].every((k) => String(d?.[k] ?? '') === String(prev?.[k] ?? ''))
  return same ? 'The same as the round before: this round tried other questions again, not these, and decided again.' : null
}

// ---- What a latency candidate built ----
/**
 * The table annotations a candidate's diff added, each with what follows it: [{ kind: 'persist' | 'rollup', line,
 * source, field, grain: [..] }]. `source` is the `source:` the annotation sits on, or the one it sits inside; `field`
 * the measure a rollup sits on. Read from the diff's lines in file order, context lines included.
 */
export function tableAnnotations(diff) {
  const out = []
  for (const f of diffFiles(diff)) {
    let inside = null
    // A hunk's header ends with the line git found above it, often the `source:` a change sits inside.
    const lines = f.lines.filter((l) => l.kind !== 'del').map((l) => (l.kind === 'hunk' ? { add: false, text: (/^@@.*?@@\s?(.*)$/.exec(l.text)?.[1] ?? '') } : { add: l.kind === 'add', text: l.text.slice(1) }))
    lines.forEach((l, i) => {
      const src = /^\s*source:\s*(\w+)/.exec(l.text)
      if (src) inside = src[1]
      const tag = /^\s*#\((materialize|rollup)\)(.*)$/.exec(l.text)
      if (!l.add || !tag) return
      const next = lines.slice(i + 1).find((x) => !/^\s*#/.test(x.text) && x.text.trim())?.text || ''
      const grain = /grain=\[([^\]]*)\]/.exec(tag[2])?.[1].split(',').map((g) => g.trim().replace(/^"|"$/g, '').trim()).filter(Boolean) || []
      out.push({ kind: tag[1] === 'materialize' ? 'persist' : 'rollup', line: l.text.trim(), source: /^\s*source:\s*(\w+)/.exec(next)?.[1] || inside,
        field: /^\s*(\w+)\s+is\b/.exec(next)?.[1] || null, view: /^\s*(?:view|query):\s*(\w+)\s+is\b/.exec(next)?.[1] || null, grain, file: f.path })
    })
  }
  return out
}
/** A field path in words: "species.species_level_code" -> "species level code", "state_province" -> "state province". */
const fieldWords = (g) => String(g).split('.').at(-1).replace(/_/g, ' ')
const listWords = (xs) => (xs.length < 2 ? xs.join('') : `${xs.slice(0, -1).join(', ')} and ${xs.at(-1)}`)
/**
 * The #(rollup) annotation a rollup build came from. With one rollup in the diff, it is that one. With several, the
 * build's source is matched, named `<source>__rollup__<grain, cut short>_<hash>` in the recorded builds. None that matches
 * gives undefined, and the build is said from its own fields.
 */
function rollupNote(b, notes) {
  const rollups = notes.filter((n) => n.kind === 'rollup')
  if (rollups.length < 2) return rollups[0]
  const [src, rest = ''] = String(b.source ?? '').split('__rollup__')
  const tail = rest.replace(/_+[0-9a-f]{8}$/, '').replace(/_+$/, '')
  // The planner names a rollup from its grain trimmed, without repeats and sorted, whatever order the note wrote.
  const slug = (n) => [...new Set(n.grain.map((g) => g.trim()))].sort().map((g) => g.replace(/\W/g, '_')).join('_')
  return tail ? rollups.find((n) => n.source === src && slug(n).startsWith(tail)) : undefined
}
/** Option rows without those of tables written by hand (`hand_written`, latency.malloy): the run did not propose them. All of them when there is no other. */
export const proposedOptions = (rows) => { const own = (rows || []).filter((r) => !isTrue(r.hand_written)); return own.length ? own : rows || [] }
/**
 * The set of tables a latency change wrote: the option row that names it, else the one its own row names. Two changes
 * can write one option and its row names only one of them, and two simulations can each have an option of one name
 * (`fastest`), so the simulation is matched too. Only a change stored with no simulation is matched by name alone.
 */
export function tablesOf(opts, c) {
  if (!c) return null
  const all = opts || []
  const named = (rows) => rows.find((o) => o.option === c.option_id)
  return all.find((o) => o.candidate_id === c.candidate_id)
    || (!c.option_id ? null : c.simulation_id ? named(all.filter((o) => o.simulation_id === c.simulation_id)) : named(proposedOptions(all)) || named(all)) || null
}
/**
 * One query's forecasts (option_rows for_row, the newest simulation first), without the model as it is. `mine`: the
 * newest simulation of the run's own tables, and any set written by hand that a change wrote. `byHand`: the sets
 * written by hand in the same run that no change wrote and that would answer the query, each as it was last simulated,
 * fastest first, a time not forecast last.
 */
export function queryForecasts(rows) {
  const all = (rows || []).filter((o) => o.option !== 'baseline')
  const own = (rows || []).filter((o) => !isTrue(o.hand_written))
  const run = (own[0] || (rows || [])[0])?.workflow_run_id
  const hand = all.filter((o) => isTrue(o.hand_written) && o.workflow_run_id === run)
  const latest = hand.filter((o, i) => hand.findIndex((x) => x.option === o.option) === i)
  return { mine: all.filter((o) => (isTrue(o.hand_written) ? isTrue(o.chosen) && o.workflow_run_id === run : o.simulation_id === own[0]?.simulation_id)),
    byHand: latest.filter((o) => !isTrue(o.chosen) && isTrue(o.covered)).sort(byForecast) }
}
/** Forecasts of one query, the fastest first, a time not forecast last. */
export const byForecast = (a, z) => (a.predicted_ms ?? Infinity) - (z.predicted_ms ?? Infinity) || 0
/** What one option's forecast says of one query: `faster` (by more than the noise), `same`, `unknown` (a table answers it and its time was not forecast), or null when none of its tables answers it. */
export const forecastState = (o) => (!o || !isTrue(o.covered) ? null : o.predicted_ms == null ? 'unknown' : noForecastGain(o) ? 'same' : 'faster')
/** One query's time now and with an option, or that it is not known. */
export const forecastCell = (o) => secsChange(o.before_ms, o.predicted_ms) ?? (forecastState(o) === 'unknown' ? 'Not known' : '')
/**
 * Whether one query can get faster, as [the answer, the rest of the sentence]. It says that no table helps only after it
 * has read every forecast of `queryForecasts`: the run's own sets and the ones written by hand, and whether each time
 * is known. `rows` are its option_rows, `now` its newest replay's row, `writer(o)` the name of the change that chose
 * an option, `kept(o)` whether that change was kept.
 */
export function canGetFaster(rows, now = null, writer = () => null, kept = () => false) {
  if (!(rows || []).length) return ['The simulations so far did not store each query’s predicted time.', '']
  const { mine, byHand } = queryForecasts(rows)
  const first = (list, state) => list.filter((o) => forecastState(o) === state).sort(byForecast)[0]
  const small = (o) => optionWords(o.option).replace(/^[A-Z]/, (x) => x.toLowerCase())
  const moves = (o) => secsChange(o.before_ms, o.predicted_ms)
  const by = (o) => writer(o) || 'a change'
  const buildIt = 'how fast is not known. Build it and measure.'
  // Two changes may choose the same set: the one that was kept speaks for it.
  const chosen = mine.filter((o) => isTrue(o.chosen)).sort((x, y) => Number(kept(y)) - Number(kept(x)))[0]
  const state = forecastState(chosen)
  const best = first(mine, 'faster'), unknown = first(mine, 'unknown'), hand = first(byHand, 'faster'), handUnknown = first(byHand, 'unknown')
  const over = (o) => {
    const src = now?.source_name
    return `The tables written by hand are over ${String(o.option_source ?? '').split(',').join(', ')}${src && !String(o.option_source || '').split(',').includes(src) ? `, not ${src}, the source this query runs on, so the query would have to be rewritten` : ''}.`
  }
  const proposed = !mine.length ? '' : unknown ? `How fast it would be with ${small(unknown)} is not known. ` : 'None of the sets of tables the simulator proposed is predicted to make it faster. '
  if (state === 'faster') return [`Yes: ${moves(chosen)} predicted`, ` with the tables ${by(chosen)} chose.`]
  if (chosen && best) return state === 'unknown' ? ['Not known with the chosen set of tables', `: the tables ${by(chosen)} chose answer it, and their time was not forecast. ${optionWords(best.option)} is predicted to take it from ${secs(best.before_ms)} to ${secs(best.predicted_ms)}.`]
    : ['Not with the chosen set of tables', `: no table ${by(chosen)} chose is predicted to make it faster. ${optionWords(best.option)} is predicted to take it from ${secs(best.before_ms)} to ${secs(best.predicted_ms)}.`]
  if (best) return [`It could: ${moves(best)} predicted`, ` with ${small(best)}, which no change chose.`]
  if (hand) return [`It could, with tables written by hand: ${moves(hand)} predicted`, `. ${proposed}${over(hand)}`]
  const might = unknown ? `It could be answered with ${small(unknown)}: ${buildIt}` : handUnknown ? `A table written by hand could answer it: ${buildIt} ${over(handUnknown)}` : ''
  // A query a stored table already answers is not "not faster": say what answers it now.
  if (now?.stored_table) return ['It already reads a stored table', `: ${secs(now.median_ms)} at the latest replay. ${might || 'No set of tables of the newest simulation is predicted to make it faster than that by more than the noise.'}`]
  if (unknown) return ['It could, by how much is not known', `: with ${small(unknown)}. Build it and measure.`]
  if (handUnknown) return ['It could, with a table written by hand', `: ${buildIt} ${proposed}${over(handUnknown)}`]
  if (byHand.length || mine.some((o) => isTrue(o.covered))) return ['Not with any set of tables simulated', ': the tables that could answer it are not predicted to make it faster by more than the noise.']
  if (!mine.length) return rows.some((o) => o.option !== 'baseline') ? ['Not with the tables written by hand', ': none of them answers it.'] : ['The newest simulation scored no set of tables.', '']
  return ['Not with any set of tables simulated', `: none of the ${plural(mine.length, 'set of tables', 'sets of tables')} of the newest simulation builds a table that answers it.`]
}
/**
 * The rows of the newest simulation only, one per source: two simulations of one workflow run share its start time, so
 * the simulation's own replay number (`sim-<replay label>`, whose label ends in -<n>) breaks the tie.
 */
export function newestSimulation(rows) {
  const n = (r) => Number(/-(\d+)$/.exec(String(r.simulation_id ?? ''))?.[1] ?? 0)
  const key = (r) => [String(r.simulated_at ?? ''), n(r)]
  const newest = (rows || []).reduce((best, r) => { const [t, k] = key(r); return !best || t > best[0] || (t === best[0] && k > best[1]) ? [t, k, r.simulation_id] : best }, null)
  return newest ? rows.filter((r) => r.simulation_id === newest[2]) : []
}
/**
 * One built table in words, matched to the annotation that asked for it: "A stored copy of checklists", "Species
 * richness, rolled up by season, species level code and state province". `b` is a built_tables row; `notes` is
 * tableAnnotations(diff). A value not recorded is said as "not recorded", never guessed.
 */
export function builtTableWords(b, notes = []) {
  const persist = b.kind === 'persist' || b.kind === 'materialize'
  // A stored view's table is named <source>__<view>__view by the planner.
  const [, ofSource, view] = /^(\w+?)__(\w+)__view$/.exec(String(b.source ?? '')) || []
  const note = !persist ? rollupNote(b, notes) : view ? notes.find((n) => n.kind === 'persist' && n.view === view && (!n.source || n.source === ofSource))
    : notes.find((n) => n.kind === 'persist' && !n.view && n.source === b.source)
  const what = view ? `A stored result of the view ${view} of ${ofSource}` : persist ? `A stored copy of ${b.source}`
    : note?.field ? `${cap1(fieldWords(note.field))}, rolled up by ${listWords([...new Set(note.grain)].map(fieldWords))}`
    : `A rolled-up table${b.grain ? ` by ${b.grain}` : ''}`
  const NR = 'not recorded'
  return {
    what,
    annotation: note ? note.line : NR,
    from: note ? `${note.source || ofSource || NR}${note.field ? `.${note.field}` : ''}${note.view ? `, view ${note.view}` : ''} (${note.file})` : NR,
    rows: b.rows == null || b.rows === '' ? NR : Number(b.rows).toLocaleString('en-US'),
    size: b.stored_bytes == null || b.stored_bytes === '' ? NR : bytes(b.stored_bytes),
    took: b.build_ms == null || b.build_ms === '' ? NR : secs(b.build_ms),
    at: b.ended_at ? when(b.ended_at) : NR,
    answered: !b.queries_answered ? 'No query in its replay was answered from it.' : `${plural(Number(b.queries_answered), 'query', 'queries')} in its replay`,
    queries: String(b.query_ids || '').split(',').filter(Boolean),
  }
}

// ---- Latency: one before-and-after pair per candidate ----
const num = (v) => (v === null || v === undefined || v === '' ? null : Number(v))
/**
 * Each latency candidate whose tables were replayed, oldest first, as a before-and-after pair: the typical query
 * (p50) and the slowest 5% (p95), before and after. `before` is the published model replayed beside it on the same
 * server (`sameServer`), else the earlier baseline. `kept` and `label` say what became of it in the chart's words;
 * `reason` is the first query that explains a candidate not kept. `pairs` are query_pairs rows. A candidate with no
 * replay of its tables has no pair: `waiting` counts them.
 */
export function latencyPairs(cands, pairs = []) {
  const lat = (cands || []).filter((c) => c?.kind === 'latency' && c.candidate_id)
  const measured = lat.filter((c) => num(c.confirm_p50_ms) !== null && num(c.baseline_p50_ms) !== null)
    .sort((x, y) => new Date(x.last_event_at) - new Date(y.last_event_at))
  const list = measured.map((c) => {
    const kept = KEPT_STATUSES.includes(c.status)
    const mine = (pairs || []).filter((p) => p.candidate_id === c.candidate_id && (!c.confirm_run_id || p.candidate_run_id === c.confirm_run_id))
    const refused = mine.find((p) => p.candidate_error && !p.base_error)
    const changed = mine.some((p) => p.same_rows === false || p.same_rows === 'false')
    const lines = refusalLines(mine)
    const label = kept ? `kept: ${keptWords('latency')}`
      : droppedAnswers(c) ? `not kept: ${refused ? 'a query was refused' : changed ? 'an answer changed' : 'an answer could not be checked'}`
      : droppedSlower(c) ? 'not kept: a query was slower'
      : c.status === 'dropped' ? 'tried, not kept' : 'tried, not decided yet'
    return { id: c.candidate_id, title: c.title || c.candidate_id, at: c.last_event_at, kept, label, status: c.status, why: c.reason, reason: kept ? null : lines[0] || null,
      sameServer: c.baseline_basis === 'same_run' || c.baseline_basis === 'beside',
      latency_band: c.latency_band, min_delta_ms: c.min_delta_ms,
      before: { p50: num(c.baseline_p50_ms), p95: num(c.baseline_p95_ms) }, after: { p50: num(c.confirm_p50_ms), p95: num(c.confirm_p95_ms) } }
  })
  return { list, waiting: lat.length - measured.length }
}
/**
 * The replays no pair holds, such as a replay of the unchanged model that measured the noise, or an overnight
 * baseline: their times are compared with nothing here. A pair's confirm, its base (query_pairs' `base_run_id`) and a
 * base replayed beside it are each in a pair. `replays` are latency_trend rows; only usable ones count.
 */
export function unpairedReplays(replays, cands, pairs = []) {
  const paired = new Set([...(cands || []).flatMap((c) => [c.confirm_run_id, c.side_baseline_run_id]),
    ...(pairs || []).flatMap((p) => [p.base_run_id, p.candidate_run_id])].filter(Boolean))
  return (replays || []).filter((m) => isTrue(m.usable_replay) && !paired.has(m.run_id))
}
/** What the replays no pair holds are, after their list. */
export const unpairedLine = '. Each is compared with nothing here. A replay of the unchanged model counts in each query’s noise, which the keep rule allows a query answered live.'


// ---- The two "How it works" pages ----
/** The target question a kept quality candidate fixed most: the most failed tries it took away. Null when none gained. */
export function exampleTarget(evidence) {
  const gain = (r) => (num(r.base_failed) ?? 0) / Math.max(1, num(r.base_attempts) ?? 1) - (num(r.candidate_failed) ?? 0) / Math.max(1, num(r.candidate_attempts) ?? 1)
  return (evidence || []).filter((r) => isTrue(r.is_target) && gain(r) > 0).sort((x, y) => gain(y) - gain(x) || String(x.qid).localeCompare(String(y.qid)))[0] || null
}
/**
 * One wrong answer from before a candidate and one right answer with it, for the same question. `answers` are the
 * question's answers (answers -> by_run); `runs` are the candidate's runs (candidate_runs -> of_candidate). Each is
 * the earliest of its kind. Null where none was recorded.
 */
export function beforeAfter(answers, runs) {
  const at = new Map((runs || []).map((r) => [r.run_id, r]))
  const pick = (role, outcome) => (answers || []).filter((a) => at.get(a.run_id)?.role === role && a.outcome === outcome)
    .sort((x, y) => new Date(at.get(x.run_id).started_at) - new Date(at.get(y.run_id).started_at))[0] || null
  return { before: pick('baseline', 'wrong'), after: pick('candidate', 'right') }
}
/** The `#(doc)` lines a change took out and put in: { removed, added }, each the doc's text without its tag. */
export function docChange(diff) {
  const out = { removed: [], added: [] }
  for (const f of diffFiles(diff)) for (const l of f.lines) {
    const m = /^[+-]\s*#\(doc\)\s*(.*)$/.exec(l.text)
    if (m && l.kind === 'add') out.added.push(m[1])
    else if (m && l.kind === 'del') out.removed.push(m[1])
  }
  return out
}
/** The lines one change adds that another does not: what a kept candidate did that a refused one with the same tables lacked. */
export function linesOnlyIn(diff, other) {
  const added = (d) => diffFiles(d).flatMap((f) => f.lines.filter((l) => l.kind === 'add').map((l) => ({ path: f.path, text: l.text.slice(1) })))
  const theirs = new Set(added(other).map((l) => l.text.trim()))
  return added(diff).filter((l) => l.text.trim() && !theirs.has(l.text.trim()))
}
/** How search matched, said as configuration: the tool call's `retrieval_mode`. */
export function retrievalWords(mode) {
  if (mode === 'semantic') return 'This run had an embedding API key set, so search matched by meaning as well as by words, and a reranker ordered the results.'
  if (mode === 'indexing') return 'This run had an embedding API key set, but its index was still being built, so this search matched words in the docs and names.'
  if (mode === 'lexical') return 'This search matched words in the docs and names.'
  return 'The run did not record that search matched by meaning: with no embedding API key, search matches words in the docs and names.'
}
/** An entity id from search ("measure:observations:species_richness") as a name: "observations.species_richness". */
export const entityName = (id) => { const [, src, name] = String(id || '').split(':'); return name ? (src && !String(name).startsWith(`${src}.`) ? `${src}.${name}` : name) : String(id || '') }
/**
 * How a stored table stays fresh, said only from what was recorded: the `freshness.window` its annotation sets, and
 * the build rows' `refresh`. With no refresh recorded, the tables were built when a person ran a build.
 */
export function freshnessWords(notes, builds) {
  const windows = [...new Set((notes || []).map((n) => /freshness\.window="([^"]+)"/.exec(n.line)?.[1]).filter(Boolean))]
  const refresh = [...new Set((builds || []).map((b) => b.refresh).filter((r) => r && r !== 'none'))]
  return [windows.length ? `Each annotation says how old its table may get: ${windows.join(', ')}.` : 'No annotation set how old its table may get.',
    refresh.length ? `It is rebuilt ${refresh.join(', ')}.` : 'No schedule was recorded here: these tables were built when a build was run on demand, and stay as they are until the next build.']
}

// ---- How searches were ranked, the set audit, and the latency pairs in words ----
/** What each search mode is called: by meaning (embeddings) or by words (lexical). */
export const RANKED_BY = { semantic: 'by meaning (embeddings)', lexical: 'by words (lexical)', unreported: 'with no mode reported', error: 'with an error', indexing: 'while the index was still building' }
/**
 * The "Search:" line for every ranked quality search recorded: "Search: by meaning (embeddings), on all 646 searches."
 * A search that reported no mode is counted apart; one by words (lexical) names its runs. `rows` are tool_calls ->
 * by_mode rows ({ workflow_run_id, run_id, search_mode, searches }); `runName` names a workflow run.
 */
export function searchModeLine(rows, runName = (id) => id) {
  const n = (pick) => (rows || []).filter(pick).reduce((s, r) => s + (Number(r.searches) || 0), 0)
  const total = n(() => true)
  if (!total) return null
  const sem = n((r) => r.search_mode === 'semantic'), lex = n((r) => r.search_mode === 'lexical'), other = total - sem - lex
  if (sem === total || lex === total) return `Search: ${RANKED_BY[sem ? 'semantic' : 'lexical']}, on all ${total} searches.`
  const runs = [...new Set((rows || []).filter((r) => r.search_mode === 'lexical' && Number(r.searches)).map((r) => r.workflow_run_id))]
  return `Search: ${RANKED_BY.semantic} on ${sem} of ${total} searches`
    + (lex ? `; ${RANKED_BY.lexical} on ${lex}, in ${runs.length === 1 ? 'run' : 'runs'} ${runs.map(runName).join(', ')}` : '')
    + (other ? `; ${other} reported no mode` : '') + '.'
}
/** A run page's warning when some of its searches fell back to lexical; null when none did. `rows`: its by_mode rows. */
export function lexicalWarning(rows) {
  const total = (rows || []).reduce((s, r) => s + (Number(r.searches) || 0), 0)
  const lex = (rows || []).filter((r) => r.search_mode === 'lexical').reduce((s, r) => s + (Number(r.searches) || 0), 0)
  if (!lex) return null
  return `${lex} of ${total} searches in this run fell back to search by words (lexical). Its score is not comparable with a run whose every search was ranked by meaning.`
}
const parseJson = (t, fallback) => { try { return t ? JSON.parse(t) : fallback } catch { return fallback } }
/**
 * The newest set audit, in words: { label, result, gaps: [{ what, fix }], skip, noWorking: { qid: [pattern] } }.
 * `a` is a set_audits -> latest row; null when no audit is stored.
 */
export function auditWords(a) {
  if (!a) return null
  const gaps = parseJson(a.gaps_json, [])
  const ok = a.ok === true || a.ok === 'true'
  const result = ok ? 'Set audit: no gaps. Every pattern a holdout question has also has working questions, and no family is in two groups.'
    : `Set audit: ${plural(gaps.length, 'gap')}. Each says how to fix it.`
  return { label: a.label || null, result, gaps, skip: !ok && a.skip_reason ? `The run went ahead anyway, with this reason: ${a.skip_reason}` : null, noWorking: parseJson(a.no_working_json, {}) }
}
/** A held-out miss whose patterns have no working question: what to do about it. Null when every pattern has one. */
export function noWorkingWords(patterns) {
  if (!patterns?.length) return null
  return `No working question has ${patterns.length === 1 ? 'its pattern' : 'its patterns'} (${patterns.join(', ')}), so the loop could not learn it: add working questions on this pattern.`
}
/** A workload query as a short name: "species richness by state province, season = 2023". Falls back to its first line. */
export function queryName(text) {
  const t = String(text || '').replace(/\s+/g, ' ')
  const list = (k) => { const m = new RegExp(`${k}:\\s*([^;}]+)`).exec(t); return m ? m[1].split(',').map((x) => x.trim().split(/\s+is\s+/)[0].split('.').pop().replace(/_/g, ' ')).filter(Boolean) : [] }
  const aggs = list('aggregate'), groups = list('group_by'), where = /where:\s*([^;}]+)/.exec(t)?.[1]?.trim()
  if (!aggs.length) return queryLine({ query_text: text })
  return `${aggs.join(', ')}${groups.length ? ` by ${groups.join(', ')}` : ''}${where ? `, ${where}` : ''}`
}
/** "10 times faster", "1.6 times faster", "no faster", "2 times slower": after against before, in milliseconds. */
export function fasterBy(beforeMs, afterMs) {
  const b = Number(beforeMs), a = Number(afterMs)
  if (!(b > 0) || !(a > 0)) return null
  const r = b / a
  const n = (x) => (x >= 10 ? String(Math.round(x)) : x.toFixed(1).replace(/\.0$/, ''))
  return r >= 1.05 ? `${n(r)} times faster` : r <= 1 / 1.05 ? `${n(1 / r)} times slower` : 'about the same'
}
/** Why a stored-table error refused a query, in one clause; null for an error it does not know. */
export function refusalCause(error) {
  const e = String(error || '')
  if (/where: it inherits/i.test(e) || /unresolved_declaration/.test(e)) return 'Publisher couldn’t check the stored table kept a filter the source inherits'
  if (/\b403\b/.test(e)) return 'Publisher refused it'
  return null
}
/**
 * One plain sentence for a latency candidate that was not kept: which query was refused or changed, and why. `pairs`
 * are its query_pairs rows, whose `move` is the keep rule's; `later` the name of a later kept try of the same kind, if
 * any.
 */
export function notKeptSentence(pairs, later = null, why = null) {
  // The reason the keep rule recorded (`why`, its code) comes first (audit N-17): a change dropped as slower is said
  // as slower, its worst query named, even when another query's rows also differed.
  if (why === 'slower') {
    // The queries the keep rule counted: the stored `move` (its band, floor and each live query's noise), over the
    // queries whose rows held. A query whose rows differ was not timed against the rule.
    const slower = (pairs || []).filter((p) => !p.candidate_error && p.base_ms != null && p.candidate_ms != null && p.move === 'slower'
      && p.same_rows !== false && p.same_rows !== 'false')
      .sort((x, y) => Number(y.candidate_ms) / Number(y.base_ms) - Number(x.candidate_ms) / Number(x.base_ms))
    if (slower.length) {
      const w = slower[0]
      const calls = w.base_min_ms != null && w.candidate_min_ms != null
        ? `; its timed calls took ${secsRange(Number(w.base_min_ms), Number(w.base_max_ms))} before and ${secsRange(Number(w.candidate_min_ms), Number(w.candidate_max_ms))} with the tables` : ''
      const s = `Not kept: with its tables ${slower.length === 1 ? 'one query was' : `${slower.length} queries were`} slower beyond the band, the floor and its own measured noise${slower.length > 1 ? ', the worst' : ':'} ‘${queryName(w.query_text) || w.query_id}’, ${secsChange(Number(w.base_ms), Number(w.candidate_ms))}${calls}.`
      return later ? `${s} A later try, ${later}, was kept.` : s
    }
  }
  const refused = (pairs || []).filter((p) => p.candidate_error && !p.base_error)
  const changed = (pairs || []).filter((p) => p.base_ms != null && p.candidate_ms != null && (p.same_rows === false || p.same_rows === 'false'))
  const name = (p) => `‘${queryName(p.query_text) || p.query_id}’`
  let s
  if (refused.length) {
    const cause = refusalCause(refused[0].candidate_error)
    s = `Not kept: ${refused.length === 1 ? 'one query' : `${refused.length} queries`}, ${refused.map(name).join(', ')}, ${refused.length === 1 ? 'was' : 'were'} refused${cause ? `, because ${cause}` : ''}.`
  } else if (changed.length) {
    s = `Not kept: ${changed.length === 1 ? 'one query' : `${changed.length} queries`}, ${changed.map(name).join(', ')}, returned different rows.`
  } else return null
  return later ? `${s} A later try, ${later}, was kept.` : s
}
/**
 * Under a quality chart with no holdout group: what split the runs were decided on, from the candidate's decision
 * rows (candidate_evidence.splits: each `split` the keep rule ran on, with its `questions`). Runs that were decided
 * with a holdout and later rescored as one group say so; others "had no holdout questions".
 */
export function noHoldoutLine(splits, outOf) {
  const n = (s) => (splits || []).filter((e) => e.split === s).reduce((t, e) => t + Number(e.questions ?? 1), 0)
  const dev = n('dev'), held = n('holdout')
  if (!held) return 'These runs had no holdout questions.'
  const test = Number(outOf) - dev - held
  const parts = [`${dev} working`, `${held} holdout`, ...(test > 0 ? [`${test} test`] : [])]
  return `These runs used a split of ${parts.slice(0, -1).join(', ')} and ${parts.at(-1)} questions when they were decided; the app now shows them rescored as one group.`
}
/** Why "Before" differs between two pairs of the same model: one line, shown under the pairs. */
export const BEFORE_LINE = 'Before is measured again beside the change it is compared with, on the same server. The same model can run faster in one server session than another, so compare each pair only with itself.'

// ---- The lead of each page: one before-and-after chart and one plain sentence ----
/** A lead sentence is at most this many words. */
export const LEAD_MAX_WORDS = 25
export const wordCount = (t) => String(t ?? '').trim().split(/\s+/).filter(Boolean).length
/** What a candidate's tries measured: "of 40", or "of 15 focus questions". */
const outOf = (c) => `of ${c.out_of}${isTrue(c.screened_on_focus) ? ' focus questions' : ''}`
/**
 * A quality candidate's lead: what changed, and whether it helped. `what` is keptWhat's words for its diff ("a fix
 * to one field's description"), or null. "A fix to one field's description took answers right from 33 to 37 of
 * 40." Answers right are the questions right on every try. Null with no candidate.
 */
export function qualitySentence(c, what = null) {
  if (!c) return null
  if (voided(c)) return 'Not counted: its run was voided, because the golden audit found a call that names a place a held-out golden is kept.'
  const right = rightBeforeAndWith(c)
  if (!right || !c.out_of) return 'Not measured yet.'
  const moved = `from ${right.before} to ${right.after} ${outOf(c)}`
  if (KEPT_STATUSES.includes(c.status)) return `${cap1(what || 'This candidate')} took answers right ${moved}.`
  if (c.status === 'dropped') return `Not kept: answers right went ${moved}.`
  return `Not decided yet: answers right went ${moved}.`
}
/**
 * A latency pair's lead (one latencyPairs entry): "Stored tables made queries faster: typical 0.10 s to 0.01 s,
 * slowest 5% 1.85 s to 0.40 s." Null with no pair.
 */
/**
 * How much a time must move to count as faster or slower, not noise: the band and the floor a row's replay recorded
 * (`latency_band`, `min_delta_ms`), each else the rules' own (rules.json). The keep rule reads the same test.
 */
export function noiseAllowance(row) {
  const n = (v) => (v === null || v === undefined || v === '' || !Number.isFinite(Number(v)) ? null : Number(v))
  return { band: n(row?.latency_band) ?? rule('latency_band'), minDelta: n(row?.min_delta_ms) ?? rule('min_delta_ms') }
}
/**
 * Why a simulated option's forecast is no gain, or null when it is one. `o` is the option over the whole workload
 * (`faster_queries`) or its forecast for one query (`before_ms`, `predicted_ms`). The simulator counts a query as
 * faster by more than the band, and so does this.
 */
export function noForecastGain(o) {
  const one = o.predicted_ms !== undefined
  if ((one ? o.predicted_ms : o.faster_queries) == null) return o.covered ? 'how fast its tables are read here is not known. Build it and measure.' : null
  const faster = one ? o.predicted_ms < o.before_ms * (1 - noiseAllowance(o).band) : o.faster_queries > 0
  return faster ? null : `it is not predicted to make ${one ? 'this' : 'any'} query faster by more than the noise.`
}
/**
 * The moves a run's own band called the same though the built-in band and floor would not: said with their numbers and
 * that the keep rule did not count them, never "about the same". "The typical query went from 566 ms to 14 ms: inside
 * this run’s band of 99% of the old time, so the keep rule did not count it as a move." Null when there is none.
 * `m` are {name, b, a, move}; `row` the candidate whose replay recorded its band.
 */
function bandHid(m, row) {
  const hid = m.filter((x) => x.move === 'same' && movedBy(x.b, x.a) !== 'same')
  if (!hid.length) return null
  const to = (x) => { const t = timesShown(x.b, x.a); return `${t[0]} to ${t[1]}` }
  const said = hid.map((x, i) => (i ? `${x.name} from ${to(x)}` : `${x.name} went from ${to(x)}`))
  const { band } = noiseAllowance(row)
  return `${cap1(andList(said))}: inside this run’s band of ${Math.round(band * 100)}% of the old time, so the keep rule did not count ${hid.length > 1 ? 'either' : 'it'} as a move.`
}
/**
 * "faster", "slower" or "same": whether a time moved by more than the band and by more than the floor. `row` is the
 * candidate (or latency pair) whose replay recorded the allowance; with none, the defaults.
 */
export function movedBy(beforeMs, afterMs, row = null) {
  if (beforeMs == null || afterMs == null || beforeMs < 0 || afterMs < 0) return 'same'
  const { band, minDelta } = noiseAllowance(row)
  const delta = afterMs - beforeMs
  // An old time of 0 has no share to move by: the floor decides alone, as the keep rule reads it.
  if (Math.abs(delta) <= minDelta || (beforeMs > 0 && Math.abs(afterMs / beforeMs - 1) <= band)) return 'same'
  return delta < 0 ? 'faster' : 'slower'
}
/** The time a query asked to be made fast must be under at a run's end. */
export const STILL_SLOW_MS = 1000
/**
 * The queries a run was asked to make fast, split by how they ended: `slow` still over STILL_SLOW_MS, `fast` made fast
 * or already fast, and `unmeasured`, failed or not measured. A row with an error, or with no time, is never fast:
 * Number(null) is 0, so a bare compare would have called it fast. `rows` are timings.by_query rows.
 */
export function askedSplit(rows, stillSlowMs = STILL_SLOW_MS) {
  const out = { slow: [], fast: [], unmeasured: [] }
  for (const t of rows || []) {
    const ms = t?.median_ms
    const timed = ms !== null && ms !== undefined && ms !== '' && Number.isFinite(Number(ms))
    if (!timed || (t.error != null && t.error !== '')) out.unmeasured.push(t)
    else if (Number(ms) > stillSlowMs) out.slow.push(t)
    else out.fast.push(t)
  }
  return out
}
/** The keep rule for a latency change, as the loop applies it (boxes/decide_rules.py latency_keep), in words. */
export const latencyKeepRule = () => `${latencyKeepWords()} A query whose source’s data moved since the baseline is set aside, and a change aimed at one is left undecided.`
export function latencySentence(p) {
  if (!p) return null
  const to = (b, a) => { const t = timesShown(b, a); return t ? `${t[0]} to ${t[1]}` : `${secs(b)} to ${secs(a)}` }
  const typical = to(p.before.p50, p.after.p50)
  const hasSlow = p.before.p95 != null && p.after.p95 != null
  const slow = hasSlow ? `, slowest 5% ${to(p.before.p95, p.after.p95)}` : ''
  const typMove = movedBy(p.before.p50, p.after.p50, p), slowMove = hasSlow ? movedBy(p.before.p95, p.after.p95, p) : 'same'
  const noFaster = (sameShown(p.before.p50, p.after.p50) || movedBy(p.before.p50, p.after.p50) === 'same') && (!hasSlow || sameShown(p.before.p95, p.after.p95) || movedBy(p.before.p95, p.after.p95) === 'same')
  if (p.kept && noFaster) return `Stored tables kept the same answers, and query times did not change: typical ${typical}${slow}.`
  // Say faster only of a measure that moved: one inside the noise allowance is "about the same".
  if (p.kept && typMove === 'faster' && (slowMove === 'faster' || !hasSlow)) return `Stored tables made queries faster: typical ${typical}${slow}.`
  if (p.kept) {
    const hidden = bandHid([['the typical query', p.before.p50, p.after.p50, typMove], ...(hasSlow ? [['the slowest 5%', p.before.p95, p.after.p95, slowMove]] : [])]
      .map(([name, b, a, move]) => ({ name, b, a, move })), p)
    if (hidden) return `With the stored tables, ${hidden.charAt(0).toLowerCase()}${hidden.slice(1)}`
    const said = (name, move, b, a) => move === 'same' ? `${name} stayed about the same (${to(b, a)})` : `${name} got ${move}, ${to(b, a)}`
    const parts = [said('the typical query', typMove, p.before.p50, p.after.p50)]
    if (hasSlow) parts.push(said('the slowest 5%', slowMove, p.before.p95, p.after.p95))
    const lead = parts.sort((x, y) => Number(/about the same/.test(x)) - Number(/about the same/.test(y)))
    return `With the stored tables, ${lead.join('; ')}.`
  }
  // The reason comes from the pair's label (latencyPairs): each decided status has its own, and only a candidate with
  // no decision is "not decided yet".
  const why = /refused/.test(p.label) ? 'a query was refused' : /changed/.test(p.label) ? 'an answer changed' : /could not be checked/.test(p.label) ? 'an answer could not be checked' : /slower/.test(p.label) ? 'a query was slower'
    : /not kept/.test(p.label) ? null : 'it is not decided yet'
  return why ? `Not kept because ${why}, though the typical query went from ${typical}.` : `Not kept, though the typical query went from ${typical}.`
}
/**
 * The Overview's lead, from the newest kept quality candidate and the newest kept latency pair: "Answers right went
 * from 33 to 37 of 40, and the typical query from 0.10 s to 0.01 s."
 */
export function overviewSentence(c, p) {
  const right = rightBeforeAndWith(c)
  const q = right && c.out_of ? `answers right went from ${right.before} to ${right.after} ${outOf(c)}` : null
  const t = p ? timesShown(p.before.p50, p.after.p50) || [secs(p.before.p50), secs(p.after.p50)] : null
  const l = !p ? null : t[0] === t[1] ? `the typical query stayed at ${t[0]}`
    : `the typical query ${q ? 'from' : 'went from'} ${t[0]} to ${t[1]}`
  if (!q && !l) return 'No candidate has been kept yet.'
  return `${cap1([q, l].filter(Boolean).join(', and '))}.`
}
/**
 * The banner of a recording, from the days its runs started: "This is a recording of runs on Dec 9; nothing here
 * runs live." Null for a live install, which passes no days.
 */
export function recordingLine(times) {
  const days = [...new Set((times || []).filter(Boolean).map((t) => String(t).slice(0, 10)))].sort()
  if (!days.length) return null
  const short = (d) => { const x = new Date(`${d}T00:00:00Z`); return `${MONTHS[x.getUTCMonth()]} ${x.getUTCDate()}` }
  const on = days.length === 1 ? `on ${short(days[0])}` : `from ${short(days[0])} to ${short(days.at(-1))}`
  return `This is a recording of runs ${on}; nothing here runs live.`
}

// ---- Where an answer came from: Publisher's servedFrom, in one set of words everywhere ----
/** Each servedFrom value's words. The bare word "database" is never shown: it read as live and as stored alike. */
export const SERVED_FROM = { live: 'live (raw data)', database: 'a stored table', storage: 'a stored table (in storage)', live_fallback: 'live, after a stored table failed' }
/**
 * Where an answer came from, from Publisher's `servedFrom` (or a timing row's served tier): null, empty, `none` and
 * `warehouse` (a simulation's word for a source with no table) are live; `database` and `storage` are a stored
 * table; `live_fallback` is live after a stored read failed. A value it does not know is shown as stored.
 */
export function servedFromWords(v) {
  const k = String(v ?? '').trim().toLowerCase()
  if (!k || k === 'none' || k === 'null' || k === 'live' || k === 'warehouse') return SERVED_FROM.live
  return SERVED_FROM[k] || SERVED_FROM.database
}

// ---- A query's short name, and where a workload's time goes ----
/**
 * A query's short, readable name: the named view it runs ("season_summary"), else its first group_by and aggregate
 * fields ("by season: checklists"), else its id. The full text stays on the query's own page.
 */
export function queryShort(r) {
  const text = String(r?.query_text || '').replace(/\s+/g, ' ')
  const view = r?.view_name || /->\s*([A-Za-z_][A-Za-z0-9_]*)\s*$/.exec(text)?.[1]
  if (view) return view
  const first = (k) => { const m = new RegExp(`${k}:\\s*([^;}]+)`).exec(text); return m ? m[1].split(',')[0].split(/\s+is\s+/)[0].trim().split('.').pop() || null : null }
  const g = first('group_by'), a = first('aggregate')
  if (g && a) return `by ${g}: ${a}`
  if (a || g) return a || `by ${g}`
  return String(r?.query_id ?? 'a query')
}
/**
 * Where a workload's time goes: each query's total, its typical time times the runs a day (`times_run`, 1 when not
 * stored), with its share of every query's total and the running share, largest first. `ms` names the time field
 * (median_ms by default). Rows with no time are left out.
 */
export function timeShares(rows, ms = 'median_ms') {
  const list = (rows || []).filter((r) => num(r[ms]) !== null).map((r) => ({ ...r, total_ms: num(r[ms]) * (num(r.times_run) ?? 1) }))
  const all = list.reduce((n, r) => n + r.total_ms, 0)
  list.sort((x, y) => y.total_ms - x.total_ms || String(x.query_id).localeCompare(String(y.query_id)))
  let run = 0
  return list.map((r) => { run += r.total_ms; return { ...r, share: all ? r.total_ms / all : 0, running: all ? run / all : 0 } })
}
/** "The top 5 queries are 71% of the time." from timeShares rows; null when there are no more than `n`. */
export function topShareLine(shares, n = 5) {
  if (!shares || shares.length <= n) return null
  return `The top ${n} queries are ${pct(shares[n - 1].running)} of the time.`
}
/** "12 more, 6% of the time": the rows a chart folds away. */
export const moreShareLine = (rest) => `${rest.length} more, ${pct(rest.reduce((n, r) => n + (r.share || 0), 0))} of the time`

// ---- The Latency page's result: the dashboard before and after, each query on one scale ----
/** A query is one of the dashboard's tiles when its timing row's tags say so (`dashboard`, or `surface:dashboard`). */
export const isTile = (tags) => String(tags || '').split(/[,\s]+/).some((t) => /^(surface:)?dashboard$/i.test(t))
/**
 * A latency candidate's result, from its confirm replay's query_pairs rows. `tabled` is the set of query ids whose
 * confirm-replay calls carry a table_id; `tiles` the set of query ids that are the dashboard's tiles (may be empty);
 * `tabledBefore` the same set for the baseline replay. Before is the baseline replay: a pair whose base is the
 * baseline wins over any other base for the same query.
 * Returns { total: { before, after, n, of: 'tiles' | 'workload' }, stored, live, lost, max }: stored is sorted by time
 * saved; live (live before and after) and lost (a stored table answered it before, and it ran live after) by time
 * before; max is the longest bar of any, so every bar shares one scale.
 */
export function latencyResult(pairs, tabled, tiles = new Set(), tabledBefore = new Set()) {
  const by = new Map()
  for (const p of pairs || []) {
    const had = by.get(p.query_id)
    if (!had || (had.base_kind !== 'baseline' && p.base_kind === 'baseline')) by.set(p.query_id, p)
  }
  const rows = [...by.values()].filter((p) => num(p.base_ms) !== null && num(p.candidate_ms) !== null)
    .map((p) => ({ ...p, before: num(p.base_ms), after: num(p.candidate_ms), saved: num(p.base_ms) - num(p.candidate_ms) }))
  const stored = rows.filter((p) => tabled.has(p.query_id)).map((p) => ({ ...p, already: tabledBefore.has(p.query_id) })).sort((x, y) => y.saved - x.saved || String(x.query_id).localeCompare(String(y.query_id)))
  const byBefore = (x, y) => y.before - x.before || String(x.query_id).localeCompare(String(y.query_id))
  const live = rows.filter((p) => !tabled.has(p.query_id) && !tabledBefore.has(p.query_id)).sort(byBefore)
  const lost = rows.filter((p) => !tabled.has(p.query_id) && tabledBefore.has(p.query_id)).sort(byBefore)
  const tileRows = rows.filter((p) => tiles.has(p.query_id))
  const counted = tileRows.length ? tileRows : rows
  const total = rows.length ? { before: counted.reduce((n, p) => n + p.before, 0), after: counted.reduce((n, p) => n + p.after, 0), n: counted.length, of: tileRows.length ? 'tiles' : 'workload' } : null
  const max = Math.max(0, ...rows.flatMap((p) => [p.before, p.after]))
  return { total, stored, live, lost, max }
}
/**
 * The result's headline: "The dashboard's 10 tiles, added up: 27.1 s → 1.51 s." With no tiles recorded, the whole
 * workload, one run of each query. Null with nothing compared.
 */
export function resultLine(total) {
  if (!total) return null
  const change = secsChange(total.before, total.after)
  return total.of === 'tiles' ? `The dashboard’s ${plural(total.n, 'tile')}, added up: ${change}.`
    : `The ${plural(total.n, 'workload query', 'workload queries')}, each run once, added up: ${change}.`
}
/** One stored query's change: "11.5 s → 51 ms, 11.4 s saved". */
export const savedWords = (p) => `${secsChange(p.before, p.after)}, ${secs(Math.max(0, p.saved))} saved`
/** A query still answered live: its time, labelled unchanged whatever the noise did. */
export const UNCHANGED_LIVE = 'unchanged (still live)'
export const unchangedWords = (p) => `${secs(p.before)} → ${secs(p.after)}, ${UNCHANGED_LIVE}`
/** A query a stored table answered before, that ran live with the candidate: its real change, never "unchanged". */
export const LOST_TABLE = 'answered live, a stored table answered it before'
export const lostWords = (p) => `${secsChange(p.before, p.after)}, ${LOST_TABLE}`
/** Every query a result left answered live: the ones live before too, and the ones that lost their stored table. */
export const liveNow = (r) => [...(r?.live || []), ...(r?.lost || [])]

// ---- What a set of tables left slow, and why ----
/**
 * A reason code the simulator gives for a query no table answers, in one plain line, for each code whose line is true
 * of every query the simulator gives it. Any other code (NOT_MERGEABLE: an average, a distinct count, an aggregate
 * written in the query, and more) shows the simulator's own reason (missed_because) without its code.
 */
export const SLOW_REASON = {
  DISTINCT_NOT_IN_GRAIN: 'A distinct count at a grain that drops the field it counts, which no rollup can add up. A stored copy of the source can answer it, and how fast depends on its size.',
  JOINED_FIELD: 'A named view that groups by a joined field, which Publisher answers live.',
  GRAIN_TOO_COARSE: 'A field the rollup does not keep.',
  NOT_A_VIEW: 'A query written out in full. A stored view answers only a call of that view by name, never the same query written out.',
}
/** The code at the start of a simulator's reason ("DISTINCT_NOT_IN_GRAIN: a distinct count needs …"), or null. */
export const reasonCode = (why) => /^([A-Z][A-Z_]+):/.exec(String(why || ''))?.[1] || null
/**
 * Why the queries still answered live stayed slow: one line per reason, the one costing the most time first.
 * `live` are latencyResult's live rows; `whyNot` maps a query id to the simulator's reason (missed_because) for the chosen tables.
 * A code SLOW_REASON names is one line; any other reason is its own line, in the simulator's words. Queries the
 * simulator stored no reason for are one group with no words (code UNKNOWN): the page lists them and says no reason.
 * Each: { code, words, n, ms } where ms is their time before, added up.
 */
export function slowReasons(live, whyNot) {
  const by = new Map()
  for (const p of live || []) {
    const why = whyNot.get(p.query_id)
    const code = reasonCode(why) || (why ? 'OTHER' : 'UNKNOWN')
    // No stored reason: the queries are listed, with no line about a reason (words '').
    const words = SLOW_REASON[code] || (why ? cap1(String(why).replace(/^[A-Z_]+:\s*/, '').replace(/\.?$/, '.')) : '')
    const g = by.get(words) || { code, words, n: 0, ms: 0, queries: [] }
    g.n += 1; g.ms += p.before; g.queries.push(p.query_id)
    by.set(words, g)
  }
  return [...by.values()].sort((x, y) => y.ms - x.ms)
}
/** "18 queries, 62.0 s before, still 61.8 s: …" is too much; one line is the count, the time and the reason. */
export const slowReasonLine = (g) => `${plural(g.n, 'query', 'queries')}, ${secs(g.ms)} together${g.words ? `: ${g.words}` : '.'}`
/** The one line for queries still answered live when the simulator stored no reason for them. */
export const STILL_LIVE = 'No stored table answers these queries, so they run live, as before.'

// ---- Long text in a table cell: its first sentence, the rest behind "more" ----
/** [first sentence, the rest]; the rest is '' when there is one sentence. */
export function firstSentence(text) {
  const t = String(text ?? '').trim()
  const m = /^(.+?[.!?])(\s+)(?=[A-Z“‘"(0-9])/.exec(t)
  return m ? [m[1], t.slice(m[0].length).trim()] : [t, '']
}

// ---- The detail pages behind a page's summary cards ----
/** Each detail page: its route, the page it belongs to, and its name in the breadcrumb ("Latency › Replays"). */
export const DETAIL_PAGES = [
  { id: 'latency-workload', parent: 'latency', name: 'Workload' },
  { id: 'latency-replays', parent: 'latency', name: 'Replays' },
  { id: 'latency-options', parent: 'latency', name: 'Options simulated' },
  { id: 'latency-tables', parent: 'latency', name: 'Tables built' },
  { id: 'latency-queries', parent: 'latency', name: 'Queries' },
  { id: 'latency-slow', parent: 'latency', name: 'What it left slow' },
  { id: 'quality-questions', parent: 'quality', name: 'Questions' },
  { id: 'quality-score', parent: 'quality', name: 'Score over time' },
  { id: 'quality-failures', parent: 'quality', name: 'Why answers failed' },
  { id: 'quality-search', parent: 'quality', name: 'Search' },
]
const PARENT_NAME = { latency: 'Latency', quality: 'Quality' }
/** "Latency › Replays". */
export const crumbText = (d) => `${PARENT_NAME[d.parent] || cap1(d.parent)} › ${d.name}`
/** "Back to Latency". */
export const backText = (d) => `Back to ${PARENT_NAME[d.parent] || cap1(d.parent)}`
/**
 * The page the glossary's back link opens: the address it was opened from, unless that is the glossary itself or
 * none, when it is the Overview.
 */
export function backFromGlossary(hash) {
  const h = String(hash || '')
  return !h || /^#\/?glossary\b/.test(h) ? '#/' : h
}

// ---- The words on each summary card ----
/** A latency page with no before-and-after pair: a replay of the model alone may be listed beside it, so never "no replay". */
export const NO_PAIR = 'No change has been built and replayed yet, so there is no before and after. A replay of the model on its own is on the Replays page.'
/** Latency › Workload: the workload, and the traffic measured against the traffic it was optimized for. */
export function workloadCard(queries, runs, optimizedRuns) {
  if (!queries) return { numbers: [], say: 'No replay has timed a workload yet.' }
  const same = optimizedRuns == null || optimizedRuns === runs
  return { numbers: [['Queries', String(queries)], ['Runs a day', String(runs)], ...(optimizedRuns == null ? [] : [['Optimized for', `${optimizedRuns} runs a day`]])],
    say: same ? 'The workload’s queries and how often each runs a day; the tables were chosen for this same traffic.' : `The traffic measured now differs from the ${optimizedRuns} runs a day the tables were chosen for.` }
}
/** Latency › Replays: the first replay and the latest, each with its typical query and slowest 5%: the page's own before and after. */
export function replaysCard(first, latest) {
  const t = (m) => (m && m.p50_ms != null ? `${secs(m.p50_ms)} typical, ${secs(m.p95_ms)} slowest 5%` : 'not measured')
  if (!first && !latest) return { numbers: [], say: 'No replay yet.' }
  return { numbers: [['First replay', t(first)], ...(latest ? [['Latest replay', t(latest)]] : [])], say: 'Each replay runs every workload query cold, three times, and times it.' }
}
/**
 * Latency › Options simulated: the newest chosen set, and its forecast against what was measured, both of the number
 * it was chosen on (`k`: 'p95' for the slowest 5%, 'p50' for the typical query). `changeName` names the set by the change
 * that chose it ("Latency change 3"). With no set chosen yet (`o` null), it counts the newest simulation's sets.
 */
export function optionsCard(o, scored, measured, k = 'p50', changeName = null) {
  if (!o) {
    return scored ? { numbers: [['Simulated', plural(scored, 'set of tables', 'sets of tables')], ['Chosen', 'none yet']], say: 'The simulator scored them, and no change has written one yet. Open it for each set and its forecast.' }
      : { numbers: [], say: 'No set of tables has been simulated yet.' }
  }
  const metric = k === 'p95' ? 'slowest 5%' : 'typical query'
  const f = secsChange(o[`${k}_before_ms`], o[`${k}_after_ms`])
  return { numbers: [['Chosen', changeName ? `${changeName}’s tables` : o.option], [`Forecast, ${metric}`, f || 'none'], ['Measured', measured || 'not yet']],
    say: `The simulator scored ${plural(scored, 'set of tables', 'sets of tables')} and chose the one predicted to lower ${latencyAimsWords()}, in that order, within the build budget.` }
}
/** A slow-query line in words: "1 second", else "1.50 s". */
const slowWords = (ms) => secs(ms).replace(/^1\.00 s$/, '1 second')
/**
 * What the simulator's latency objective lowers, in its order (rules.json latency_objective, from simulate.py
 * LATENCY_AIMS). `slowMs` is the slow-query line a simulation used, else rules.json's.
 */
export function latencyAimsWords(slowMs = null) {
  const o = RULES?.latency_objective
  if (!o) throw new Error('rules.json has no latency_objective')
  const aim = { slow_share: `the share of runs over ${slowWords(slowMs ?? o.slow_query_ms)}`, p95: 'the slowest 5% (p95)', p50: 'the typical query (p50)' }
  return o.aims.map((k) => aim[k] || k).join(', then ')
}
/** Latency › Tables built: how many, the build time, and their size (rows when no size was reported). */
export function tablesCard(builds) {
  const list = (builds || []).filter((b) => b.status !== 'failed')
  if (!list.length) return { numbers: [], say: 'No table has been built yet.' }
  const ms = list.reduce((n, b) => n + (num(b.build_ms) ?? 0), 0)
  const size = list.some((b) => num(b.stored_bytes) !== null) ? bytes(list.reduce((n, b) => n + (num(b.stored_bytes) ?? 0), 0)) : null
  const rows = list.reduce((n, b) => n + (num(b.rows) ?? 0), 0)
  return { numbers: [['Tables', String(list.length)], ['Build time', dur(ms / 1000)], size ? ['Size', size] : ['Rows stored', count(rows)]],
    say: 'Every stored table built for the latest kept change’s replay, earlier changes’ tables included. Publisher answers matching queries from them.' }
}
/** Latency › Queries: how many a stored table made faster, against how many stayed live. */
export function queriesCard(r) {
  if (!r || !r.total) return { numbers: [], say: 'No replay with stored tables yet.' }
  return { numbers: [['Faster, from a stored table', String(r.stored.length)], ['Unchanged, still live', String(r.live.length)], ...(r.lost?.length ? [['Live now, from a table before', String(r.lost.length)]] : [])],
    say: 'A query a stored table answers is faster; every other query runs live, as before.' }
}
/** Latency › What it left slow: the live queries over a second, and the biggest reason. */
export function slowCard(r, reasons) {
  if (!r || !r.total) return { numbers: [], say: 'Nothing measured yet.' }
  const slow = liveNow(r).filter((p) => p.after >= 1000)
  return { numbers: [['Still live', String(liveNow(r).length)], ['Over 1 s', String(slow.length)]],
    say: reasons && reasons[0] ? (reasons[0].words || STILL_LIVE) : 'Every slow query is answered from a stored table now.' }
}
/** Quality › Questions: how many, and how many can be scored. */
export function questionsCard(live, scorable) {
  if (!live) return { numbers: [], say: 'No question is stored yet.' }
  return { numbers: [['Questions', String(live)], ['Can be scored', String(scorable)]], say: 'The questions every measurement answers, and where they came from.' }
}
/** Quality › Score over time: the checks (a point each) and the newest score. */
export function scoreCard(points, newest) {
  if (!points) return { numbers: [], say: 'No full measurement yet: a quick one (one try) is not a point over time.' }
  return { numbers: [['Checks', String(points)], ['Latest', newest || 'not scored']], say: 'Each check (two measurements of every question) and each change, in time order, with the number to quote.' }
}
/** When the quality history has no point: a quick measurement may still be listed beside it, so this never says "none". */
export const NO_QUALITY = 'No full measurement yet. A point over time is a valid check of two tries over every question; a quick measurement (one try) is listed, but is not one. A measure-quality run records a check.'
/**
 * Quality › Why answers failed: the answers the latest measurement did not get right, over all its tries, and how many
 * of those search missed a field for. Whole answers: a count is never averaged over tries.
 */
export function failuresCard(notRight, missed, tries = 1) {
  if (notRight == null) return { numbers: [], say: 'Not measured yet.' }
  return { numbers: [[tries > 1 ? `Not right, over ${numberWord(tries)} tries` : 'Not right', String(notRight)], ['Of those, search missed a field', String(missed ?? 0)]],
    say: `Each answer the latest measurement did not get right${tries > 1 ? `, in each of its ${numberWord(tries)} tries` : ''}, why, and who owns the fix.` }
}
/** The Quality page's Changes card, which opens the Changes page at the quality ones: tried and kept. */
export function candidatesCard(tried, kept) {
  if (!tried) return { numbers: [], say: 'No change has been tried yet.' }
  return { numbers: [['Tried', String(tried)], ['Kept', String(kept)]], say: 'Each quality change the loop tried, and whether it was kept and why.' }
}

// ---- Over time: every measurement, in run order ----
/**
 * The answer-key repairs, as marks on a quality chart: "2 keys repaired", at the first measurement after them. A
 * score can move because a golden changed rather than the model, and the chart says so. `events` are set_events.by_day.
 */
export function repairMarks(events) {
  const by = new Map()
  for (const e of events || []) {
    if (e.what !== 'golden_revised') continue
    const k = `${e.on_day}|${e.workflow_run_id || ''}`
    by.set(k, { at: e.on_day, after: true, kind: 'repair', n: (by.get(k)?.n || 0) + (num(e.n) ?? 1), workflow_run_id: e.workflow_run_id || null })
  }
  return [...by.values()].map((m) => ({ ...m, text: `${plural(m.n, 'right answer')} corrected` }))
}
/**
 * Where each repair mark goes on a quality chart: the first point of the workflow run the repair was made in, else
 * the first point on or after its day. A mark on the chart's first point is dropped: every point was scored under
 * that golden, so it explains no change.
 */
export function placeRepairs(points, marks) {
  const byRun = (m) => (m.workflow_run_id ? points.findIndex((p) => p.workflow_run_id === m.workflow_run_id) : -1)
  // Each mark is placed on its own: a repair after the last point, or with no day, has no point and is left off.
  const t = (v) => new Date(v).getTime()
  const byDay = (m) => (m.at && !Number.isNaN(t(m.at)) ? points.findIndex((p) => t(p.at) >= t(m.at)) : -1)
  return marks.map((m) => ({ ...m, index: byRun(m) >= 0 ? byRun(m) : byDay(m) }))
    .filter((m) => m.index > 0).map(({ at, after, ...m }) => m)
}

// ---- One measurement, said plainly ----
/** A measurement's title, from its label: "Before any change · try 1 of 2". Null for no label. */
export const measurementTitle = (label) => (String(label ?? '').trim() ? cap1(String(label).trim()) : null)
/**
 * A voided measurement (`R void --run`), said on its own page: why, and who set it aside. Null when it was not voided.
 * "This measurement does not count: ran on the wrong model (set aside by a person). It is left out of every number,
 * chart and latest measurement."
 */
export const voidedWords = (m) => (isTrue(m?.voided)
  ? `This measurement does not count: ${m.void_why || 'no reason was given'}${m.voided_by ? ` (set aside by ${m.voided_by})` : ''}. It is left out of every number, chart and latest measurement.`
  : null)
/**
 * One measurement's answers, as parts that add up to the whole: right, left for a person, wrong, and no verdict, each part
 * left out when it has none (right is always said). `rows` are answers with `outcome` in words.
 */
export function verdictParts(rows) {
  const list = rows || []
  const n = (k) => list.filter((a) => verdictKey(a) === k).length
  const parts = [
    { key: 'right', n: n('right'), word: () => 'right' },
    { key: 'human', n: n('human'), word: () => 'left for a person' },
    { key: 'wrong', n: n('wrong'), word: () => 'wrong' },
    { key: 'none', n: n('none'), word: () => 'with no verdict' },
  ].filter((p) => p.n || p.key === 'right').map((p) => ({ key: p.key, n: p.n, text: `${p.n} ${p.word(p.n)}` }))
  return { parts, total: list.length }
}
/**
 * Which part of the whole one answer is in: right, human (the judges disagreed, or were not sure
 * enough, and left it to a person: verdict `needs_human`, neither right nor wrong), wrong or none. A person's override
 * (outcome right or wrong) wins over the judges' verdict.
 */
export function verdictKey(a) {
  if (a?.verdict === 'needs_human' && !['right', 'wrong'].includes(a?.outcome)) return 'human'
  return { right: 'right', wrong: 'wrong' }[a?.outcome] || 'none'
}
/**
 * Why one answer was left for a person: `judge_agree` false is a split vote, true is votes that agreed but were
 * not sure. It is null for one vote and on a row stored before it, and then neither is said.
 */
export const humanWhy = (a) => (a?.judge_agree === false ? 'the judges disagreed'
  : a?.judge_agree === true ? 'the judges agreed but were not sure' : 'the judges disagreed, or were not sure')
/** One answer's verdict in words, with a mark a reader can scan for. A try with an outcome says it in the framework's words ("✓ Right, by another route", "✗ Wrong: another population"). */
export const verdictText = (a) => (a?.no_golden ? '– Not scored: no right answer to compare with'
  : tryOutcomeWords(a) && VERDICT_MARK[verdictKey(a)] ? `${VERDICT_MARK[verdictKey(a)]} ${tryOutcomeWords(a)}`
  : { right: '✓ Right', wrong: '✗ Wrong', human: `? Left for a person to decide, because ${humanWhy(a)} (neither right nor wrong)`, none: '– No verdict' }[verdictKey(a)])
const VERDICT_MARK = { right: '✓', wrong: '✗' }

// ---- One try's outcome, and what its page lists (the framework's words: rules.json `framework`, written from the
// boxes' rules files; reference/framework.md states them). Nothing here retypes a label or a rule. ----
const framework = () => {
  if (!RULES?.framework) throw new Error('rules.json has no framework words: build the history package again')
  return RULES.framework
}
const lowerFirst = (s) => String(s ?? '').replace(/^./, (c) => c.toLowerCase())
/**
 * One try's outcome in the framework's words (score_rules.TRY_OUTCOMES): "Right", "Right, by another route", "Handled
 * an unclear question as the set asks", and for a wrong one how it was wrong (WRONG_TAGS): "Wrong: another population".
 * Null when Score gave the try no outcome (the judges were not sure, or it has no verdict).
 */
export function tryOutcomeWords(a) {
  const f = framework()
  const words = a?.try_outcome ? f.try_outcomes?.[a.try_outcome] : null
  if (!words) return null
  const tag = a.wrong_tag ? f.wrong_tags?.[a.wrong_tag] : null
  return tag ? `${words}: ${lowerFirst(tag)}` : words
}
/**
 * Why the keep rule set a question aside, on a change's page. `why` is what Compare stored with it. One whose golden
 * changed since the run began awaits sign-off (compare_rules.AWAITING_SIGNOFF, which the stored words begin with):
 * those words are shown as stored, with the two hashes. Any other is a question or right answer that changed between
 * the tries.
 */
export const setAsideWords = (why) => (why && RULES?.framework?.awaiting_signoff && String(why).startsWith(RULES.framework.awaiting_signoff)
  ? `Set aside, ${why}` : 'Set aside: its question or right answer changed')
/**
 * The kind of edit a change states (propose_rules.KINDS_OF_EDIT, by name) and, for one that adds business meaning, the
 * source that attests it: "Kind of edit: define. Its source: the question list (as-received/questions.md)." Null for a
 * change that states none.
 */
export function editKindLine(c) {
  const words = c?.edit_kind ? framework().kinds_of_edit?.[c.edit_kind] : null
  if (!words) return null
  // A define edit may name several sources, stored joined by "; " (record.py stated_kind).
  const source = String(c.attested_source || '').trim().replace(/[.]$/, '')
  const several = source.split(/;\s+/).filter(Boolean).length > 1
  return `Kind of edit: ${lowerFirst(words)}.${source ? ` Its ${several ? 'sources' : 'source'}: ${source}.` : unattestedWords(c) ? ` ${unattestedWords(c)}.` : ''}`
}
/**
 * What a change that adds business meaning and names no attested source says (propose_rules.UNATTESTED_WORDS): the
 * loop cannot invent what the business means, so the edit is flagged for a person. The flag is the gate its row
 * stores (`gates`, propose_rules.UNATTESTED_GATE). Null for a change that is not flagged.
 */
export function unattestedWords(c) {
  const un = RULES?.framework?.unattested
  if (!un || !c || String(c.attested_source || '').trim()) return null
  return String(c.gates || '').split(',').includes(un.gate) ? un.words : null
}
/**
 * The overfit note of a kept change, as the run's end stored it (`overfit`, a key of compare_rules.OVERFIT_WORDS, and
 * `overfit_siblings`, the sibling questions it read): "Overfit note: a sibling question was right at the final check
 * (How many customers ...)." `name` gives a question's text. A sibling the loop never reads (`heldOut(qid)`: a holdout
 * or test question) is counted, never named beside its result. Null for a change with no note: not kept, or its run
 * has not ended.
 */
export function overfitLine(c, name = (q) => q, heldOut = () => false) {
  const words = c?.overfit ? RULES?.framework?.overfit?.[c.overfit] : null
  if (!words) return null
  const qs = String(c.overfit_siblings || '').split(',').map((q) => q.trim()).filter(Boolean)
  const hidden = qs.filter((q) => heldOut(q)).length
  const said = [...qs.filter((q) => !heldOut(q)).map(name), hidden ? `${hidden} held-out question${hidden === 1 ? '' : 's'}` : ''].filter(Boolean)
  // Why it reads so, as the run's end stored it (`overfit_why`, compare_rules.overfit_reason): said after "not
  // checked", as `R end` says it. The words of an edit that gets no check already hold their reason.
  const why = c.overfit === 'not_checked' ? String(c.overfit_why || '').trim().replace(/[.]$/, '') : ''
  return `Overfit note: ${words}${why ? `: ${why}` : ''}${said.length ? ` (${said.join('; ')})` : ''}.`
}
/** The splits whose questions the loop never reads while choosing a change. */
export const HELD_OUT_SPLITS = ['holdout', 'test']
/** A finding's failure group in words (diagnose_rules.FAILURE_GROUPS, by its id). Null with none. */
export const failureGroupWords = (g) => (g ? RULES?.framework?.failure_groups?.[g] ?? null : null)
/** The instrument of a finding an agent made by reading the model, and of one a script made from an answer run. */
export const MODEL_READER = 'model_reader'
/**
 * One finding made without scoring an answer's value (model_findings), in words: { group, text, fields, checked,
 * questions }. A read of the model says what the agent wrote, the fields it names, and whether a script confirmed its
 * claim. A finding of an answer run (stale routes) says the framework's words for it (score_rules.ANSWER_SEARCH_WORDS)
 * and, in `questions`, each question it names with why its routes are stale ([{ qid, why }], as Diagnose stored it).
 * A held-out question (one the item flags `held_out`, or `heldOut(qid)` says is one) is never in `questions`: `held`
 * counts them, and nothing of its routes or of an answer's query is kept.
 */
export function modelFinding(f, heldOut = () => false) {
  const items = (parse(f.items_json) || []).filter((x) => x && typeof x === 'object')
  const item = items[0] || {}
  const group = failureGroupWords(f.failure_group) || cap1(String(f.code || '').toLowerCase().replace(/[-_]/g, ' '))
  if (f.instrument !== MODEL_READER) {
    const said = RULES?.framework?.answer_search?.stale_routes
    const named = items.filter((x) => x.qid)
    const hidden = (x) => Boolean(x.held_out) || heldOut(String(x.qid))
    return { group, text: said ? `${cap1(said.words)}.` : '', fields: [], checked: '', questions: named.filter((x) => !hidden(x)).map((x) => ({ qid: String(x.qid), why: String(x.why || '').trim() })), held: named.filter(hidden).length }
  }
  const text = String(f.cause || '').trim()
  const fields = String(f.need || '').split(',').map((x) => x.trim()).filter(Boolean).map(entityName)
  const checked = item.checked === 'confirmed' ? `A script checked the claim, and it holds${item.check_why ? `: ${item.check_why}` : ''}.` : 'Not checked by a script: it is the agent’s reading of the model.'
  return { group, text: /[.!?]$/.test(text) ? text : `${text}.`, fields, checked, questions: [], held: 0 }
}
/** After a finding's named questions: "and 2 held-out questions, not shown". Empty with none. */
export const heldOutFindingWords = (n) => (n ? `and ${n} held-out question${n === 1 ? '' : 's'}, not shown` : '')
/**
 * Under the table of each question at a search check: the held-out questions, counted by status and never listed.
 * `rows` is [{ label, questions }], the status in words. "3 held-out questions are not listed: 2 found by the first
 * search, 1 never returned." Empty with none.
 */
export function heldOutSearchWords(rows) {
  const list = (rows || []).filter((r) => r.questions > 0)
  const n = list.reduce((k, r) => k + r.questions, 0)
  if (!n) return ''
  return `${n} held-out question${n === 1 ? ' is' : 's are'} not listed: ${list.map((r) => `${r.questions} ${lower1(r.label)}`).join(', ')}.`
}
/**
 * The search index a measurement ran on, in one line, from the stored measurement's rows (`settings_json`, whose
 * `index` is what the harness kept: pin_rules.index_record). Null when the measurement kept none.
 */
export function searchIndexLine(rows) {
  for (const r of rows || []) {
    const index = parse(r?.settings_json)?.index
    if (index?.line) return `${cap1(String(index.line))}.${index.as_is ? ` Measured as it is: ${index.as_is}.` : ''}`
  }
  return null
}
/** Under the routes that rest on the judges: how many held-out questions have one. Empty with none. `listed` is
 *  how many working questions' routes the page lists above it: with none, the count is not said as "too". */
export const heldOutRoutesRestWords = (n, listed = 1) => (n ? `${n} held-out question${n === 1 ? ' has' : 's have'} such a route${listed ? ' too' : ''}. ${n === 1 ? 'It is' : 'They are'} not shown.` : '')
/** Under a change's written routes: how many held-out questions had theirs written again. Empty with none. */
export const heldOutRoutesWords = (n) => (n ? `The routes of ${n} held-out question${n === 1 ? ' were' : 's were'} written again too. They are not shown.` : '')
/** Who signs a repair off, in words (golden_rules.SIGNERS, by name): the signer its repair note names, else a person. */
export function signerWords(golden) {
  const g = (typeof golden === 'string' ? parse(golden) : golden) || {}
  const said = RULES?.framework?.signers || {}
  return said[g.repair?.signs] || said.person || null
}
/** Whether a set-aside reason is the one that awaits sign-off (compare_rules.AWAITING_SIGNOFF, which it begins with). */
export const awaitsSignoff = (why) => Boolean(why && RULES?.framework?.awaiting_signoff && String(why).startsWith(RULES.framework.awaiting_signoff))
/** Who settles a right answer, in the framework's words (golden_rules.AUTHORITIES, by name). Null for a golden that states none. */
export const authorityWords = (name) => (name ? framework().authorities?.[name] ?? null : null)
/** Whether the try's final query took one of the right answer's routes, as the script decided it (score_rules.ROUTE_CHECKS). Null with none. With no route to check, it names each term the model does not define (`routes`: the answer's route rows). */
export function routeCheckWords(a, routes = []) {
  const words = a?.route_check ? framework().route_checks?.[a.route_check] ?? null : null
  if (!words || a.route_check !== 'no_route') return words
  // The terms the model does not define, as the question's routes list them (route.missing_json, on every row).
  const terms = [...new Set((parse(routes?.[0]?.missing_json) || []).map((m) => m && m.term).filter(Boolean).map(String))]
  return terms.length ? `${words}: ${andList(terms)}` : words
}
/**
 * What search did for one answer: { key, label, words } (score_rules.ANSWER_SEARCH_WORDS), by its search status alone. A
 * question the model has nothing to find for is said as such and never as a miss. Null when the answer has no status.
 */
export function answerSearch(a) {
  const key = a?.retrieval_state
  const said = framework().answer_search?.[key]
  return said ? { key, ...said } : null
}
/**
 * That the routes written for an answer's question on its model version are stale: { label, words }
 * (score_rules.ANSWER_SEARCH_WORDS `stale_routes`). It is not a search status: a route no longer gives the right value,
 * or no longer runs, whatever the answer did, and that is a finding against the set. Null when they are not.
 */
export const staleRoutes = (a) => (isTrue(a?.stale_routes) && framework().answer_search?.stale_routes ? { ...framework().answer_search.stale_routes } : null)
/**
 * A question's reading over its tries (compare_rules.SERIES_READINGS). The rule is compare_rules.series_reading: the
 * app only looks the reading up, by the outcomes the tries had, in the table rules.json holds (`series_of`). A try
 * the judges left for a person is a try (`unsure_try`), neither right nor wrong; one with no verdict at all is not
 * a try. Null with no try, or when every try was left for a person.
 */
export function seriesReading(outcomes) {
  const had = [...new Set((outcomes || []).filter(Boolean))].sort()
  return had.length ? framework().series_of?.[had.join('+')] ?? null : null
}
/**
 * One question's tries on the model version of answer `a`, oldest first, and what they read as: { tries: [{ key,
 * words }], reading, words, failure, unscored }. `rows` are the question's answers (answers -> by_run). Every try on
 * that model version is listed, a rerun too. The reading is the rule's (compare_rules.series_reading): a try the
 * judges left for a person counts as a try that is neither right nor wrong, so beside a right try the question is
 * right on some tries. `unscored` counts the tries with no verdict at all, so the line can say what it left out.
 * Null when `a` names no model version, none of its tries has a verdict, or every one was left for a person.
 */
export function seriesOf(rows, a) {
  if (!a?.model_version) return null
  const all = (rows || []).filter((x) => x.model_version === a.model_version)
    .sort((x, y) => new Date(x.measured_at) - new Date(y.measured_at))
  const f = framework()
  // compare_rules.series_try: the try's outcome, or the rule's word for one the judges left for a person.
  const asTry = (x) => x.try_outcome || (verdictKey(x) === 'human' ? f.unsure_try : null)
  const scored = all.filter(asTry)
  const reading = seriesReading(scored.map(asTry))
  if (!reading) return null
  const words = (x) => (x.try_outcome ? tryOutcomeWords(x) : verdictKey(x) === 'human' ? 'Left for a person to decide' : 'No verdict')
  return { tries: all.map((x) => ({ key: x.key, words: words(x) })), reading, words: f.series?.[reading] ?? reading, failure: (f.series_failures || []).includes(reading), unscored: all.length - scored.length }
}
/** A series' reading as its sentence: "Steady right.", or, when a try had no outcome, "Steady right over the two tries with a verdict." */
export function seriesReadingLine(s) {
  if (!s) return null
  const n = s.tries.length - (s.unscored || 0)
  return `${s.words}${s.unscored ? ` over the ${n === 1 ? 'one try' : `${numberWord(n)} tries`} with a verdict` : ''}.`
}
/** "Tried three times on this model version: right; right, by another route; wrong: another population." */
export function seriesTriesLine(s) {
  if (!s) return null
  const n = s.tries.length
  return `Tried ${n === 1 ? 'once' : n === 2 ? 'twice' : `${numberWord(n)} times`} on this model version: ${s.tries.map((x) => lowerFirst(x.words)).join('; ')}.`
}
/**
 * What the right answer rests on, one row per term: { term, labels, field, detail, text }. `golden` is the golden's stored rest
 * (its `definitions`: term, source, and the field or the set's convention it names), `routes` the answer's route rows
 * (their `missing_json` lists the terms the model does not define, or the data does not hold), `conventions` the set's
 * (set.json). The labels are golden_rules.RESTS_ON_WORDS: a definition by where it comes from; a term the model
 * lacks; a thing the data does not have; and, for a golden of kind `unanswerable` that still has a route, that the
 * data does not cover all that was asked (golden_rules.NOT_ANSWERED_IN_FULL keeps the three apart).
 */
export function restsOn(golden, routes = [], conventions = []) {
  const said = framework().rests_on || {}
  const rows = []
  const row = (term) => { let r = rows.find((x) => x.term === term); if (!r) { r = { term, labels: [], field: '', detail: [] }; rows.push(r) } return r }
  const sentence = (s) => { const x = String(s).trim().replace(/^./, (c) => c.toUpperCase()); return /[.!?]$/.test(x) ? x : `${x}.` }
  for (const d of Array.isArray(golden?.definitions) ? golden.definitions : []) {
    if (!d || !d.term) continue
    const r = row(String(d.term))
    if (said[d.source]) r.labels.push(said[d.source])
    if (d.field) r.field = entityName(d.field)
    const c = d.convention ? (conventions || []).find((x) => x && x.id === d.convention) : null
    if (c?.means) r.detail.push(sentence(c.means))
    const from = c?.source ? [c.source.document, c.source.by, c.source.when].filter(Boolean).join(', ') : ''
    if (from) r.detail.push(`From ${from}.`)
  }
  const missing = parse(routes?.[0]?.missing_json) || []
  for (const m of missing) {
    if (!m || !m.term) continue
    const r = row(String(m.term))
    // What is lacking (golden_rules.MISSING_LACKS): the data has no such thing, or the model lacks a definition.
    const label = m.lacks === 'data' ? said.missing_data : said.missing
    if (label) r.labels.push(label)
    if (m.why) r.detail.push(sentence(m.why))
  }
  // The third case: the data does not cover all that was asked. The golden holds no value (its kind is
  // unanswerable), and the question still has a route, because the fields a right answer reads exist.
  if (golden?.kind === 'unanswerable' && !missing.length && said.data_short && (Array.isArray(routes) ? routes : []).some((x) => x && x.query)) {
    const r = row(sentence(golden.mustState || 'what was asked').replace(/\.$/, ''))
    r.labels.push(said.data_short)
    r.detail.push('The fields a right answer reads exist, so search is judged on them. A right answer says what the data holds.')
  }
  // "Definition from the question list. The model does not define this term. Summer is ..."
  return rows.map((r) => ({ ...r, text: [`${r.labels.join('. ')}${r.field ? ` (${r.field})` : ''}.`, ...r.detail].join(' ') }))
}
/**
 * The right answer's routes on this model version, grouped by the source each starts from: [{ source, routes: [{ fields,
 * joins, view, query, state, stateWords, why }] }]. `stateWords` says a route that no longer gives the value
 * (golden_rules.ROUTE_STATES); null for one that does. A row with no query (a question with no route) is left out.
 */
export function routesBySource(rows) {
  const by = new Map()
  for (const r of rows || []) {
    if (!r.query) continue
    const src = r.route_source || ''
    if (!by.has(src)) by.set(src, [])
    by.get(src).push(routeOf(r))
  }
  return [...by].map(([source, routes]) => ({ source, routes }))
}
/** One stored route row as a page reads it: what it reads, its query, and what to say when it no longer gives the value. */
function routeOf(r) {
  const states = framework().route_states || {}
  // The first state in the order is the one that gives the value (golden_rules.ROUTE_STATE_ORDER): it needs no remark.
  const good = (framework().route_state_order || [])[0]
  return { source: r.route_source || '', fields: parse(r.fields_json) || [], joins: String(r.joins || '').split(',').filter(Boolean), view: r.route_view || '', query: r.query,
    state: r.state || '', stateWords: r.state && r.state !== good ? states[r.state] ?? r.state : null, why: r.why_state || '' }
}
/**
 * The routes written again for a change's edit (`candidate_routes` rows), by question, in the order stored:
 * [{ qid, routes: [{ source, fields, joins, view, query, state, stateWords, why }] }]. A row with no query is left out.
 */
export function routesByQuestion(rows) {
  const by = new Map()
  for (const r of rows || []) {
    if (!r.query || !r.qid) continue
    if (!by.has(r.qid)) by.set(r.qid, [])
    by.get(r.qid).push(routeOf(r))
  }
  return [...by].map(([qid, routes]) => ({ qid, routes }))
}
/** Above a change's written routes: why they were written, and that a script checked each. `n` is how many questions. */
export const routesWrittenLine = (n) => `The edit changed the model’s fields, so the right answer’s ${n === 1 ? 'route for the question below was' : `routes for the ${n} questions below were`} written again on the model with it. A script ran each and kept it only when it gives the right answer’s value.`
/** What one route or query reads, after its source is named: "category and total_sales, through customers, in the view by_category". */
export function readsLine(x) {
  const fields = x.fields?.length ? andList(x.fields) : 'no field of the model'
  return `${fields}${x.joins?.length ? `, through ${andList(x.joins)}` : ''}${x.view ? `, in the view ${x.view}` : ''}`
}
/**
 * One query an answer ran, in a line (`answer_queries` rows, Measure's record of each query): "Query 2, its final
 * query, started from order_items and read category and total_sales." A failed one says its error; one the server could not
 * describe says so.
 */
export function queryRunLine(q) {
  const name = `Query ${q.seq}${isTrue(q.final) ? ', its final query,' : ''}`
  if (isTrue(q.failed)) return `${name} failed${q.error ? `: ${q.error}` : ''}.`
  if (!isTrue(q.known)) return `${name} ran. What it read is not known: the server could not say.`
  const fields = parse(q.fields_json) || []
  const joins = String(q.joins || '').split(',').filter(Boolean)
  return `${name} started from ${q.query_source || 'a source it did not name'} and read ${readsLine({ fields, joins, view: q.query_view })}.`
}
/** What a verdict left to a person means, said wherever one is counted. */
export const NEEDS_HUMAN = 'The judges disagreed, or were not sure enough, so the answer is left for a person to check. Until one does, it is neither right nor wrong: left out of the share right.'
/** "81 right + 1 left for a person + 6 wrong = 88". */
export const addsUpLine = ({ parts, total }) => `${parts.map((p) => p.text).join(' + ')} = ${total}`
/**
 * Why an answer that was not right went wrong: the cause Diagnose found (causeWords), then what search returned for it.
 * With a cause, a question search had no field for says the cause alone: the search line only repeats it.
 */
export function notRightReason(a, cause = '') {
  if (cause) return [cause, searchSide(a) === 'missed' || searchSide(a) === 'found' ? `${notRightReason(a)}.` : ''].filter(Boolean).join(' ')
  const g = String(a?.retrieval_group || '')
  if (g.startsWith('missed')) return 'A field was never returned'
  if (g.startsWith('found')) return 'Its calls returned the fields'
  if (g === 'not_checkable' && a.retrieval_state === 'nothing_to_find' && RULES?.framework?.answer_search?.nothing_to_find) return `Search had ${RULES.framework.answer_search.nothing_to_find.label}: ${RULES.framework.answer_search.nothing_to_find.words}`
  if (g === 'not_checkable') return 'Search was not checked for this question'
  return ''
}
/**
 * Which side of search an answer that was not right falls on, from the search status its verdict stored: 'missed'
 * (search did not return what it needed), 'found' (search returned it, and the answer was still wrong), 'nothing'
 * (the model defines no such term, so there was nothing for search to return: its own case, never a miss) or
 * 'unchecked'. `a` is an answers row (retrieval_group, retrieval_state).
 */
export function searchSide(a) {
  const g = String(a?.retrieval_group || '')
  if (g.startsWith('missed')) return 'missed'
  if (g.startsWith('found')) return 'found'
  return a?.retrieval_state === 'nothing_to_find' ? 'nothing' : 'unchecked'
}
/** The sides in the order the failures page lists them, each with its heading. */
export const SEARCH_SIDES = [
  { key: 'missed', title: 'A field was never returned' },
  { key: 'found', title: 'Its calls returned the fields, and the answer was still wrong' },
  { key: 'nothing', get title() { const n = RULES?.framework?.answer_search?.nothing_to_find; return n ? `${cap1(n.label)}: ${n.words}` : '' } },
  { key: 'unchecked', title: 'Search was not checked for these' },
]
/** A measurement's not-right rows (missRows) by side of search, in SEARCH_SIDES' order, the empty sides left out. */
export const bySearchSide = (rows) => SEARCH_SIDES.map((s) => ({ ...s, title: s.title, rows: (rows || []).filter((r) => searchSide(r.a) === s.key) })).filter((s) => s.rows.length)
/** Holdout questions, defined once in the words every page uses. */
export const HOLDOUT_WORDS = 'Holdout questions are ones the loop never looks at while choosing a change: they check that a change helps beyond the questions it studied.'
/** An issue the diagnosis named, as words: its id's slug after the measurement ("count-measures-…" -> "Count measures …"). */
// A slug this long was cut by the diagnosis mid-word ("…plain-entr"): it ends at the last whole word, with "…".
const SLUG_CUT = 58
export const issueWords = (id) => {
  const slug = String(id ?? '').split(':').at(-1)
  const words = slug.replace(/[-_]+/g, ' ').trim()
  if (!words) return String(id ?? '')
  return cap1(slug.length >= SLUG_CUT && words.includes(' ') ? `${words.replace(/\s+\S*$/, '')}…` : words)
}
/** The kinds of gap a diagnosis names (eval-diagnose's codes), in plain words. */
export const GAP_WORDS = {
  'NEVER-ASKED': 'The agent never searched for it', 'NOT-RETURNED': 'Searched for, not returned', 'UNDEFINED-TERM': 'A word the model does not define',
  ASSUMED: 'The agent assumed something the model does not say', SYNTAX: 'The query was written wrong', RETRIEVAL: 'Search ranked it too low', OTHER: 'Something else',
}

// ---- One answer: what it needed, and what search returned ----
const entityParts = (id) => { const [kind, source, ...rest] = String(id ?? '').trim().split(':'); return { kind, source, name: rest.join(':') || source || String(id ?? '') } }
// A search by its words, or, for one that sent none, what it listed.
const searchName = (t) => (String(t.search_text ?? '').trim() ? `the search “${String(t.search_text).trim()}”` : `listing every ${String(t.target_type || 'thing').replace(/_/g, ' ')}`)
const sameKind = (want, type) => want.some((k) => k === type || (k === 'dimension' && type === 'dimensional_value') || (k === 'query' && type === 'view'))
const andList = (xs) => (xs.length < 2 ? xs.join('') : `${xs.slice(0, -1).join(', ')} and ${xs.at(-1)}`)
/** "site_description_count and described_site_count (on sites)": names grouped by the source they are on, in order. */
export function namesOn(ids, max = 4) {
  const bySource = new Map()
  for (const id of ids) { const p = entityParts(id); if (p.kind === 'source') continue; if (!bySource.has(p.source)) bySource.set(p.source, []); if (!bySource.get(p.source).includes(p.name)) bySource.get(p.source).push(p.name) }
  const groups = [...bySource].map(([src, ns]) => {
    const shown = ns.slice(0, max)
    return `${andList([...shown, ...(ns.length > max ? [`${ns.length - max} more`] : [])])} (on ${src})`
  })
  return groups.join('; ')
}
/**
 * One row per thing the right answer needs (a field, a source, a view; `retrieval_needs` rows), with whether search
 * returned it and the search that did, or, for one it missed, what the searches of its kind returned instead.
 * `targets` and `hits` are the answer's search_targets and search_hits rows. A need with alternatives ("a | b")
 * counts as found when search returned any one of them.
 */
export function neededRows(needs, targets = [], hits = []) {
  return (needs || []).map((n) => {
    const alts = String(n.need ?? '').split('|').map((x) => x.trim()).filter(Boolean)
    const what = alts.map(entityParts)
    const kinds = String(n.kind || what[0]?.kind || '').split(',').filter(Boolean)
    const name = what.map((p) => `${p.name} (${p.kind}, on ${p.source})`).join(' or ')
    if (n.unmeasured) return { name, found: null, text: 'Unknown: what search returned for this answer was not recorded.' }
    const target = (h) => targets.find((t) => Number(t.seq) === Number(h.seq) && Number(t.target_index) === Number(h.target_index))
    if (n.found) {
      const hit = hits.filter((h) => alts.includes(h.entity_id)).sort((x, y) => (target(y) ? 1 : 0) - (target(x) ? 1 : 0))[0]
      const t = hit && target(hit)
      if (t) return { name, found: true, text: `Found by ${searchName(t)}.` }
      // The scorer (score_retrieval.py `delivery`) also counts a field as found when search returned the same name on
      // another source (alias), or when its name is in the description of a source search returned (in_docs).
      if (n.delivery === 'in_docs') {
        const srcs = [...new Set(hits.filter((h) => entityParts(h.entity_id).kind === 'source').map((h) => entityParts(h.entity_id).name))]
        const own = what.map((p) => p.source).find((s) => srcs.includes(s))
        return { name, found: true, docs: true, text: `Not returned as a field. Its name is in the description of ${own ? `the ${own} source` : 'a source'}, which search returned, and that counts as found.` }
      }
      if (n.delivery === 'alias') {
        const twin = hits.find((h) => what.some((p) => { const q = entityParts(h.entity_id); return q.kind === p.kind && q.name === p.name }))
        if (twin) return { name, found: true, text: `Returned on another source: ${twin && entityParts(twin.entity_id).name} (on ${entityParts(twin.entity_id).source}).` }
      }
      return { name, found: true, text: 'Returned by search.' }
    }
    const sent = targets.filter((t) => sameKind(kinds, t.target_type))
    if (!sent.length) return { name, found: false, text: `Not returned: the agent never searched for a ${kinds.join(' or ') || 'field'}.` }
    const said = sent.map((t) => {
      const back = hits.filter((h) => Number(h.seq) === Number(t.seq) && Number(h.target_index) === Number(t.target_index)).map((h) => h.entity_id)
      const on = namesOn(back)
      return on ? `${searchName(t)} returned ${on} instead` : `${searchName(t)} returned nothing`
    })
    return { name, found: false, text: `Not returned: ${andList(said)}.` }
  })
}
/**
 * The headline over `neededRows`: "Search returned all 3 things the answer needed.", or, when one was only named in a
 * source's description, "Search returned 2 of the 3 things the answer needed. The third, site_count, is named in a
 * source's description it returned, which counts as found."
 */
export function neededHeadline(rows) {
  if (!rows.length) return null
  const miss = rows.filter((r) => r.found === false).length
  if (miss) return `Search missed ${miss} of the ${plural(rows.length, 'thing')} the answer needed.`
  const docs = rows.filter((r) => r.docs)
  if (!docs.length) return rows.length === 1 ? 'Search returned the one thing the answer needed.' : `Search returned all ${plural(rows.length, 'thing')} the answer needed.`
  const names = andList(docs.map((r) => r.name.split(' (')[0]))
  return `Search returned ${rows.length - docs.length} of the ${plural(rows.length, 'thing')} the answer needed. ${docs.length === 1 ? 'The other one' : 'The others'}, ${names}, ${docs.length === 1 ? 'is' : 'are'} named in the description of a source it returned, which counts as found.`
}
/**
 * A right answer's value as a person reads it: 5819 -> "5,819", 0.0572 -> "5.7% (0.0572)", {first, last} -> "first:
 * 2020-11-07, last: 2024-04-29". Null for a list of rows, which is shown as a table.
 */
export function readableValue(v) {
  if (v && typeof v === 'object' && !Array.isArray(v) && Object.keys(v).length === 1 && 'value' in v) return readableValue(v.value)
  if (Array.isArray(v)) return v.length === 1 && v[0] && typeof v[0] === 'object' ? readableValue(v[0]) : null
  if (typeof v === 'number') {
    if (Number.isInteger(v)) return v.toLocaleString('en-US')
    if (Math.abs(v) < 1) return `${(v * 100).toLocaleString('en-US', { maximumFractionDigits: 1 })}% (${Number(v.toPrecision(3))})`
    return v.toLocaleString('en-US', { maximumFractionDigits: 2 })
  }
  if (v && typeof v === 'object') return Object.entries(v).map(([k, x]) => `${k}: ${readableValue(x) ?? JSON.stringify(x)}`).join(', ')
  return v === null || v === undefined ? null : String(v)
}
/**
 * A right answer's rubric as a page shows it, in the judge's order (golden_rules.rubric_text): { notes, readings,
 * tolerance, traps }, each reading and trap one line of text. A rubric written as prose is its notes. Null with
 * none. Never the object itself: a value is said with readableValue.
 */
export function rubricParts(rubric) {
  if (rubric === null || rubric === undefined || rubric === '') return null
  if (typeof rubric !== 'object' || Array.isArray(rubric)) return { notes: String(rubric), readings: [], tolerance: null, traps: [] }
  const rows = (xs) => (Array.isArray(xs) ? xs.filter((x) => x && typeof x === 'object') : [])
  const said = (v) => readableValue(v) ?? ''
  const readings = rows(rubric.readings).map((x) => `${x.reading || 'The answer'}${'value' in x ? `: ${said(x.value)}` : ''}${x.mustSay ? ` (it must say ${x.mustSay})` : ''}`)
  const traps = rows(rubric.traps).map((x) => `${x.name || 'A wrong answer'}${'value' in x ? ` (${said(x.value)})` : ''}${x.why ? `: ${x.why}` : ''}`)
  const t = rubric.tolerance && typeof rubric.tolerance === 'object' ? rubric.tolerance : {}
  const num = (v) => (v === null || v === undefined || v === '' || Number.isNaN(Number(v)) ? null : Number(v))
  const how = t.exact ? 'exactly' : num(t.absolute) !== null ? `within ${num(t.absolute).toLocaleString('en-US')} of the value`
    : num(t.relative) !== null ? `within ${Number((num(t.relative) * 100).toPrecision(6))}% of the value` : ''
  const tolerance = [how, String(t.words || '').trim()].filter(Boolean).join('; ')
  const notes = String(rubric.notes || '').trim()
  if (!notes && !readings.length && !traps.length && !tolerance) return null
  return { notes: notes || null, readings, tolerance: tolerance ? `A figure is right ${tolerance}.` : null, traps }
}
/** How an agent that did not write a right answer confirmed it, from `verified_by` (golden_rules.VERIFIED_BY_CONFIRMED). Null when none did. */
const confirmedLine = (r) => (Object.values(RULES?.framework?.confirmed || {}).includes(r?.verified_by) ? `${r.verified_by[0].toUpperCase()}${r.verified_by.slice(1)}.` : null)
/** What gave a verified golden's value, for a table's cell: the model, the raw data, or both. Empty when no query did, or the row does not say. */
export const restsOnWords = (by) => ({ model: 'The model', raw: 'The raw data', both: 'The model and the raw data' })[Object.entries(RULES?.framework?.confirmed || {}).find(([, words]) => words === by)?.[0]] || ''
/** How the right answer was worked out, in one sentence: `agree` is whether the two ways returned the same rows. */
export const workedOutLine = (agree) => (agree === true ? 'Worked out two ways from the raw data, without the model. Both agree.'
  : agree === false ? 'Worked out two ways from the raw data, without the model, and the two disagree.' : 'Worked out with one query.')
/**
 * Whether a golden revision's two ways agreed, as a page may say it: true or false only when the second query is
 * stored with the revision, so "two ways ... Both agree" never stands above a second way with no query. A row that
 * carries no `verify_query` column at all is read as stored.
 */
export const agreeShown = (r) => (!r || r.agree === null || r.agree === undefined ? null
  : 'verify_query' in r && !r.verify_query ? null : r.agree === true || r.agree === 'true')
/** Under a second way with no query, when the record still says the two were compared: what a reader can and cannot see. */
export const SECOND_WAY_NOT_STORED = 'The record says a second query was compared with the first, and its text is not stored with this right answer.'
/**
 * How often the keep rule asked the questions a change aimed to fix, when it asked more than its two full tries:
 * "The keep rule asked it 5 times ..." for one question, "asked each of them 5 times ..." for several. Null when
 * it asked no rerun.
 */
export function askedAgainLine(targets) {
  const list = targets || []
  const t = list[0]
  if (!t || !(t.base_attempts > 2 || t.candidate_attempts > 2)) return null
  const one = list.length === 1
  return `The keep rule asked ${one ? 'it' : 'each of them'} ${plural(t.base_attempts, 'time')} without the change and ${plural(t.candidate_attempts, 'time')} with it: the two full tries, and reruns of just ${one ? 'this question' : 'these questions'}.`
}
// What the two queries on the raw data are to a right answer the data does not settle alone, by who settles it and
// whether they agreed (true, false, or null when that is not stored).
const CHECKED_BY_RAW = { true: 'Two queries on the raw data, without the model, check it. Both agree.', false: 'Two queries on the raw data, without the model, check it, and the two disagree.', null: '' }
const UNDER_A_DEFINITION = { true: 'Under that definition, the value was worked out two ways from the raw data, without the model. Both agree.',
  false: 'Under that definition, the value was worked out two ways from the raw data, without the model, and the two disagree.', null: 'Under that definition, the value was worked out with one query.' }
/**
 * Under a right answer's value: who settles it, each definition it rests on that the model does not hold with where it
 * comes from, and how it was confirmed (confirmedLine), or what a repair's two queries on the raw data did. `r` is a golden revision (golden_history: `authority`, `agree`,
 * `golden_json`); `conventions` are the set's (set.json). The data settles a golden that states no authority, or the
 * data: then how it was checked is the whole story. Any other names its authority
 * (golden_rules.AUTHORITIES) and, for a business definition, its attested source: it never reads as raw data alone.
 */
export function settledLines(r, conventions = []) {
  const who = authorityWords(r?.authority)
  if (!who || r.authority === 'data') return [confirmedLine(r) ?? workedOutLine(agreeShown(r))]
  const golden = (typeof r.golden_json === 'string' ? parse(r.golden_json) : r.golden_json) || {}
  const given = (Array.isArray(golden.definitions) ? golden.definitions : []).filter((d) => d && d.term && d.source !== 'model')
  const terms = restsOn({ definitions: given }, [], conventions).map((t) => `${t.term}: ${t.text}`)
  const agree = String(agreeShown(r))
  const derived = r.authority === 'nobody' ? 'A right answer says which reading it took.' : confirmedLine(r) ?? (r.authority === 'business_definition' ? UNDER_A_DEFINITION[agree] : CHECKED_BY_RAW[agree])
  return [`Who settles it: ${lowerFirst(who)}.`, ...terms, derived].filter(Boolean)
}

// ---- A run, in a sentence ----
/**
 * A measurement's answers right, in words: "74 of 88 right on every try (two tries: 81 and 74)", or "81 of 88 right"
 * for one try. `every` is its questions right on EVERY try; `a` and `b` are each try's own count, said beside it.
 * Null with no count: nothing is made up from the tries.
 */
export function rightEveryTry(every, n, a = null, b = null) {
  if (every === null || every === undefined) return null
  const out = n === null || n === undefined ? `${Number(every)}` : `${Number(every)} of ${n}`
  const two = a !== null && a !== undefined && b !== null && b !== undefined
  return two ? `${out} right on every try (two tries: ${a} and ${b})` : `${out} right`
}
/**
 * What an improve run did, in a sentence or two: the model before its change, how many changes it tried, which it
 * kept and what they did. `cands` are its candidate rows; `name(c)` names one ("Quality change 1").
 */
export function runLead(cands, name = (c) => c.title || c.candidate_id) {
  const list = (cands || []).filter((c) => c.candidate_id)
  if (!list.length) return null
  const kept = list.filter((c) => KEPT_STATUSES.includes(c.status))
  // The base the run is reported from: the kept change's, when one is kept, since its numbers follow. A later
  // candidate's base is replayed again beside it, so the first one's can differ.
  const first = kept.length === 1 && kept[0].kind === list[0].kind ? kept[0] : list[0]
  const out = []
  if (first.kind === 'quality' && first.base_right_every != null) out.push(`Before its change the model got ${rightEveryTry(first.base_right_every, first.out_of, first.base_a, first.base_b)}.`)
  if (first.kind === 'latency' && first.baseline_p50_ms != null) out.push(`Before its change the typical query took ${secs(first.baseline_p50_ms)}${first.baseline_p95_ms != null ? ` and the slowest 5% ${secs(first.baseline_p95_ms)}` : ''}.`)
  const tried = `It tried ${plural(list.length, 'change')}`
  if (!kept.length) out.push(`${tried} and kept none.`)
  else {
    const said = kept.map((c) => (c.kind === 'quality' && c.cand_right_every != null ? `${name(c)}, which got ${rightEveryTry(c.cand_right_every, c.out_of, c.cand_a, c.cand_b)}` : name(c)))
    out.push(`${tried} and kept ${kept.length === list.length ? (list.length > 1 ? 'all of them' : 'it') : kept.length === 1 ? 'one' : kept.length}: ${said.join('; ')}.`)
    // A latency change: what got better first, then what stayed about the same (latencyMoves).
    if (kept.length === 1 && kept[0].kind === 'latency') { const m = latencyMoves(kept[0]); if (m) out.push(m) }
  }
  // A change kept at the search check that no answer check has measured: not kept yet (status `waiting`, set by the app).
  const wait = list.filter((c) => c.status === 'waiting')
  if (wait.length) out.push(`${wait.map(name).join(' and ')} passed the search check and ${wait.length === 1 ? 'waits' : 'wait'} for ${wait.length === 1 ? 'its' : 'their'} answer check.`)
  return out.join(' ')
}

// ---- One change, in a sentence ----
/**
 * What a change did, in one sentence. Quality: the files it changed and answers right before and with it (the
 * questions right on every try). Latency: the tables it built and the typical query before and with them, or, when it was not
 * kept, what got slower and why. `edit` is its model_edits row; `built` how many tables its replay built; `r` its
 * latency result (latencyResult).
 */
export function changeLead(c, { edit = null, built = null, r = null } = {}) {
  if (!c) return null
  if (c.kind === 'quality') {
    const files = String(edit?.files || '').split(',').filter(Boolean).length
    const what = files ? `It changed ${plural(files, 'file')} (${plural(Number(edit.added || 0), 'line')} added, ${Number(edit.removed || 0)} removed)` : 'It changed the model'
    const right = rightBeforeAndWith(c)
    return right ? `${what} and took answers right from ${right.before} to ${right.after}${c.out_of != null ? ` of ${c.out_of}` : ''}.` : `${what}.`
  }
  if (droppedAnswers(c)) return 'It was not kept: with its tables a query failed or returned different rows, or the replay could not check an answer (a query missing, a result cut off, or nothing compared). A faster wrong answer is never kept.'
  if (droppedSlower(c)) {
    // The reason means at least one query was slower beyond the band; the total is said apart, since it can go either way.
    const lost = r?.lost?.length ? `, because ${plural(r.lost.length, 'query', 'queries')} that a stored table answered before ran live with it` : ''
    const total = r?.total ? ` In total, ${r.total.of === 'tiles' ? `the dashboard’s ${plural(r.total.n, 'tile')}` : 'the workload'} went ${secsChange(r.total.before, r.total.after)}${lost}.` : ''
    return `It was not kept: with its tables, at least one query got slower by more than the noise allowance.${total}`
  }
  if (KEPT_STATUSES.includes(c.status)) { const said = latencyMoves(c, r); if (said) return said }
  const tables = built ? `It built ${plural(built, 'stored table')}` : 'It stored tables'
  const p50 = secsChange(c.baseline_p50_ms, c.confirm_p50_ms)
  return p50 ? `${tables}; the typical query went from ${p50.replace(' → ', ' to ')}${KEPT_STATUSES.includes(c.status) ? ', every answer the same' : ''}.` : `${tables}.`
}
/**
 * A kept latency change in two sentences: what got better first, then what stayed about the same. "With it, the
 * slowest 5% went from 2.02 s to 823 ms, and 5 queries that ran live now read a stored table (14.8 s → 252 ms
 * together). The typical query stayed about the same (25 ms → 26 ms)." `r` is latencyResult's (optional): its
 * stored queries a table answered only with this change are the ones it made faster. Null with no times.
 */
export function latencyMoves(c, r = null) {
  const m = [['the typical query', c?.baseline_p50_ms, c?.confirm_p50_ms], ['the slowest 5%', c?.baseline_p95_ms, c?.confirm_p95_ms]]
    .filter(([, b, a]) => b != null && a != null).map(([name, b, a]) => ({ name, b: Number(b), a: Number(a), move: movedBy(Number(b), Number(a), c) }))
  const hidden = bandHid(m, c)
  if (hidden) return hidden
  if (!m.length) return null
  const to = (x) => { const t = timesShown(x.b, x.a); return `${t[0]} to ${t[1]}` }
  const arrow = (x) => { const t = timesShown(x.b, x.a); return `${t[0]} → ${t[1]}` }
  const better = m.filter((x) => x.move === 'faster').reverse().map((x) => `${x.name} went from ${to(x)}`)
  const fresh = (r?.stored || []).filter((p) => !p.already && p.saved > 0)
  if (fresh.length) {
    const b = fresh.reduce((t, p) => t + p.before, 0), a = fresh.reduce((t, p) => t + p.after, 0)
    better.push(`${fresh.length === 1 ? 'a query that ran live now reads' : `${fresh.length} queries that ran live now read`} a stored table (${secsChange(b, a)}${fresh.length > 1 ? ' together' : ''})`)
  }
  const same = m.filter((x) => x.move === 'same').map((x) => `${x.name} stayed about the same (${arrow(x)})`)
  const worse = m.filter((x) => x.move === 'slower').map((x) => `${x.name} went from ${to(x)}`)
  const out = []
  if (better.length) out.push(`With it, ${andList(better)}.`)
  if (same.length) out.push(`${cap1(andList(same))}.`)
  if (worse.length) out.push(`${cap1(andList(worse))}.`)
  return out.join(' ')
}
/**
 * One query a stored table answered: "11.5 s → 51 ms, 11.4 s saved", or "about the same" when the keep rule's band and
 * floor call the change within the noise (query_pairs' `move`).
 */
export function storedWords(p) {
  const within = p.move === 'within'
  if (within || p.saved <= 0) return `${secsChange(p.before, p.after)}, about the same${within ? ' (inside the noise)' : ''}`
  return `${secsChange(p.before, p.after)}, ${secs(p.saved)} saved`
}

// ---- A query, and a set of tables ----
/** A simulator's reason without its code: "DISTINCT_NOT_IN_GRAIN: a distinct count needs …" -> "A distinct count needs …". */
export const plainReason = (why) => (why ? cap1(String(why).replace(/^[A-Z][A-Z_]+:\s*/, '').trim()) : '')
/**
 * A simulator's set of tables, from its id, in words: "rollup-observations-SUB_ID-count_month-season" -> "A rollup of
 * observations by SUB_ID, count_month and season"; "answer-stored-result-of-widespread-species" -> "The stored result of
 * widespread-species"; "materialized-species-all" -> "species, stored whole"; "all" -> "Every table it could build".
 * An id of another shape is given as it is.
 */
export function optionWords(id) {
  const s = String(id ?? '')
  let m
  if (s === 'all') return 'Every table it could build'
  if (s === 'baseline') return 'No new table: the model as it is'
  if ((m = /^answer-stored-result-of-(.+)$/.exec(s))) return `The stored result of ${m[1]}`
  if ((m = /^materialized-([^-]+)-all$/.exec(s))) return `${m[1]}, stored whole`
  if ((m = /^rollup-([^-]+)-(.+)$/.exec(s))) return `A rollup of ${m[1]} by ${andList(m[2].split('-'))}`
  return s
}
/** A set of tables, named by the change that chose it when one did: "The tables Latency change 1 chose". */
export const optionTitle = (o, changeName = null) => (changeName ? `The tables ${changeName} chose` : `A set of tables the simulator scored: ${optionWords(o?.option)}`)
/** The queries a set of tables leaves live, grouped by reason, the largest group first: [{ reason, n }]. */
export function leftLive(rows) {
  const by = new Map()
  for (const r of rows || []) { const k = plainReason(r.missed_because) || 'No reason was recorded'; by.set(k, (by.get(k) || 0) + 1) }
  return [...by].map(([reason, n]) => ({ reason, n })).sort((x, y) => y.n - x.n)
}

// ---- First and latest: the one before and after of the Overview, Quality and Latency pages ----
// Query time: "before" is the first replay in the record, "after" the latest (history.malloy latency_history). Answers
// right: "after" is the latest measurement and "before" the one it may be compared with, the newest earlier one of the
// same questions and goldens, with the same questions scored (quality_history compared_with). The model says which: nothing here works it out. A measurement's answers right are its questions right on
// EVERY try, whole, with each try's own count one line away: a question right on one try and wrong on another is a
// failure the loop fixes, never half a point. One improve run's own before and after is named with the run.
/** A count as it is said: "81"; one decimal for a number that is not whole ("3.5 turns each"). Null for none. */
export function countText(v) {
  const n = num(v)
  if (n === null || !Number.isFinite(n)) return null
  const r = Math.round(n * 10) / 10
  return Number.isInteger(r) ? String(r) : r.toFixed(1)
}
/** A view's tries ("81, 74", try 1 first) as a list of numbers. */
export const triesOf = (tries) => String(tries ?? '').split(',').map((x) => x.trim()).filter(Boolean).map(Number).filter(Number.isFinite)
/** "two tries: 81 and 74"; null for one try, or none. */
export function triesWords(tries) {
  const t = triesOf(tries)
  if (t.length < 2) return null
  return `${numberWord(t.length)} tries: ${t.slice(0, -1).join(', ')} and ${t.at(-1)}`
}
/** The first and the latest of a history's points (is_first / is_latest, else the ends). Null with none. */
export function firstAndLatest(points) {
  const list = points || []
  if (!list.length) return null
  const first = list.find((p) => isTrue(p.is_first)) || list[0]
  const latest = list.find((p) => isTrue(p.is_latest)) || list.at(-1)
  return { first, latest, n: list.length }
}
/**
 * The latest measurement of a quality history and the one it is compared with: { before, latest, n }. `before` is null
 * when no earlier one asked the same questions with the same goldens and could score the same ones (the model's `compared_with` names it). Null
 * with no point.
 */
export function comparedPair(points) {
  const f = firstAndLatest(points)
  if (!f) return null
  return { before: comparedPoint(points, f.latest), latest: f.latest, n: f.n }
}
const comparedPoint = (points, p) => (p?.compared_with ? points.find((x) => x.check_key === p.compared_with) || null : null)
/** How the set, or which of its questions could be scored, changed at a quality point, in a few words: "the set grew from 12 to 16 questions", "3 more questions could be scored". Null when neither did. */
export function setChangeWords(p) {
  if (!p?.set_change) return null
  return { grew: `the set grew from ${p.answers_before} to ${p.answers} questions`, shrank: `the set shrank from ${p.answers_before} to ${p.answers} questions`,
    questions: 'some questions changed', goldens: 'some goldens changed', scored: scoredWords(num(p.scored_more)) }[p.set_change] || 'the record does not say whether the questions and goldens stayed the same'
}
const scoredWords = (n) => (n ? `${Math.abs(n)} ${n > 0 ? 'more' : 'fewer'} ${Math.abs(n) === 1 ? 'question' : 'questions'} could be scored` : 'different questions could be scored')
/** For a change that went back to what an earlier check measured (that check is its compared_with): which check. */
const backTo = (a) => `back to the same questions and goldens as the check of ${when(a.started_at)}`
/**
 * The set's newest change, under the quality headline: which checks are not compared, and why. A change that went back
 * to an earlier check's questions and goldens names that check, the one it is compared with. Null with none.
 */
export function setChangeLine(points) {
  const p = (points || []).filter((x) => x.set_change).at(-1)
  if (!p) return null
  const said = `${cap1(setChangeWords(p))} at the check of ${when(p.started_at)}`, a = comparedPoint(points, p)
  return a ? `${said}, ${backTo(a)}. Those two are compared, and the checks between them are not.` : `${said}, so the checks before it are not compared with it.`
}
/**
 * What the newest kept edit did, and the two checks that show it: "With Quality change 1: 15 of 16 right, against 13 of
 * 16 before it, on the same questions and goldens (the checks of Dec 13, 01:00 and Dec 13, 03:00)." Null with none.
 */
export function keptEditLine(points) {
  const p = (points || []).filter((x) => isTrue(x.edit_between)).at(-1)
  const a = comparedPoint(points, p)
  if (!a) return null
  return `${String(p.state_label).split(':')[0]}: ${countText(p.right_every)} of ${p.answers} right, against ${countText(a.right_every)} of ${a.answers} before it, on the same questions and goldens (the checks of ${when(a.started_at)} and ${when(p.started_at)}).`
}
/**
 * A measurement is all its tries; its number is the questions right on every one of them. These say which runs a measurement's tries are (a
 * quality_history or latency_history row: try_run_ids, else open_run_id), and which one a link to it opens: the
 * first. Every page that says "the first measurement" or "the latest measurement" goes through them.
 */
export const measurementTries = (m) => {
  const ids = String(m?.try_run_ids ?? '').split(',').map((x) => x.trim()).filter(Boolean)
  return ids.length ? ids : m?.open_run_id ? [m.open_run_id] : []
}
const withTries = (m) => (m ? { row: m, tries: measurementTries(m), opens: measurementTries(m)[0] || m.open_run_id || null } : null)
/** The first measurement in a history (oldest first), with its tries: { row, tries, opens }. Null with none. */
export const firstMeasurement = (rows) => withTries(firstAndLatest(rows)?.first)
/** The latest measurement in a history (oldest first), with its tries: { row, tries, opens }. Null with none. */
export const latestMeasurement = (rows) => withTries(firstAndLatest(rows)?.latest)
/** The measurement (history row) one of whose tries is `runId`, with its tries and this try's place: null when none. */
export function measurementOfTry(rows, runId) {
  const m = (rows || []).find((r) => measurementTries(r).includes(runId))
  if (!m) return null
  const w = withTries(m)
  return { ...w, index: w.tries.indexOf(runId) }
}
/**
 * One try's place in its measurement, in a sentence, for its page: "This is try 1 of 2. Try 2 got 86 of 88 right; the
 * measurement counts a question right only when every try got it right: 85 of 88." `links(i)` turns try i (0-based)
 * into a link node or text.
 * Null for a measurement of one try.
 */
export function tryPlace(m, links = (i) => `Try ${i + 1}`) {
  if (!m || m.tries.length < 2) return null
  const right = triesOf(m.row.right_tries)
  const others = m.tries.map((_, i) => i).filter((i) => i !== m.index)
  const out = [`This is try ${m.index + 1} of ${m.tries.length} of one measurement. `]
  others.forEach((i, k) => out.push(k ? ', ' : '', links(i), right[i] != null && m.row.answers != null ? ` got ${right[i]} of ${m.row.answers} right` : ''))
  if (m.row.right_every != null && m.row.answers != null) out.push(`; the measurement counts a question right only when every try got it right: ${countText(m.row.right_every)} of ${m.row.answers}.`)
  else out.push('.')
  return out
}
/**
 * Score's one line, filled from rules.json (`score_line`, written from eval-loop/scripts/boxes/score_rules.py) the way R
 * fills it: "8 of 12 right; the rate is 8 of 10 (80%); left out of the rate: 2 unsure". `p` is { right, asked,
 * decided, unsure }, whole answers of one try. `from` 1 leaves out the first part, for a sentence that already
 * says how many were right. With `tries` above one, `p` holds unsure added up over the tries, and the line is
 * the one a measurement of several tries carries beside its count: "over its two tries, 1 unsure were left out of the rate".
 * A page says what was left out of the rate only when something was: with no unsure answer, the part that counts
 * them is left off, and the line for several tries is null. (R prints the count every time; a page does not.)
 */
export function scoreLine(p, from = 0, tries = 1) {
  const line = RULES?.score_line
  if (!line) throw new Error('rules.json has no score_line: build the history package again')
  const none = !(Number(p.unsure) > 0)
  if (tries > 1) return none ? null : line.tries.replace(/\{(\w+)\}/g, (_, k) => ({ tries: numberWord(tries), unsure: p.unsure })[k])
  const decided = Number(p.decided) || 0
  const said = { right: countText(p.right ?? 0), asked: countText(p.asked ?? 0), decided: countText(decided), unsure: countText(p.unsure ?? 0), rate: decided ? `${Math.round((100 * Number(p.right)) / decided)}%` : '' }
  const parts = line.parts.map((t, i) => (none && /\{unsure\}/.test(t) ? null : i === 1 && !decided ? line.none_decided : t.replace(/\{(\w+)\}/g, (_, k) => said[k])))
  return parts.slice(from).filter(Boolean).join('; ')
}
/**
 * A history point's line after its count right: for one try, "the rate is 8 of 10 (80%); left out of the rate: ..."; for a measurement
 * of several, what it left out of the rate, in whole answers over its tries. Null for a point that does not carry it.
 */
const pointScoreRest = (p) => {
  if (!p || p.decided_total == null) return null
  const tries = Number(p.tries) || 1
  return tries > 1 ? scoreLine({ unsure: p.unsure_total }, 0, tries)
    : scoreLine({ right: p.right_total, decided: p.decided_total, unsure: p.unsure_total }, 1)
}
/** Beside the quality headline: what the latest measurement left out of the rate (and its rate, for one try). Null when it has none. */
export function qualityScoreLine(points) {
  const f = firstAndLatest(points)
  const rest = pointScoreRest(f?.latest)
  if (!rest) return null
  return Number(f.latest.tries) > 1 ? `At the latest measurement, ${rest}.` : `At the latest measurement: ${rest}.`
}
/** One measurement's answers in Score's one line (verdictKey decides each; a person's override wins). */
export function measurementScoreLine(rows) {
  const list = rows || []
  if (!list.length) return null
  const n = (k) => list.filter((a) => verdictKey(a) === k).length
  return `${scoreLine({ right: n('right'), asked: list.length, decided: n('right') + n('wrong'), unsure: n('human') })}.`
}
/**
 * The quality headline's words: { first, latest } each "74 of 88", the questions right on EVERY try of the
 * measurement, and the sentence's other parts. `first` is the measurement the latest may be compared with
 * (comparedPair). With none, `latest` alone: a number on other questions is never set beside it. "Went from" is said
 * only when a kept edit came between the two. Null with none.
 */
export function qualityHeadWords(points) {
  const f = comparedPair(points)
  if (!f) return null
  const said = (p) => `${countText(p.right_every)} of ${p.answers}`
  if (!f.before) return { only: true, latest: said(f.latest), parts: ['Answers right: ', f.n === 1 ? ' at the only measurement so far.' : ' at the latest measurement.'] }
  return { first: said(f.before), latest: said(f.latest), parts: isTrue(f.latest.edit_between) ? ['Answers right went from ', ' to ', ', on the same questions and goldens.']
    : ['Answers right: ', ' at the check before and ', ` at the latest, on the same questions and goldens${f.latest.edit_between == null ? '' : ', with no change kept between them'}.`] }
}
/** The rule the headline counts by, said where each try's own count is shown. */
export const RIGHT_EVERY_TRY = 'A question counts as right only when every try got it right.'
/**
 * The small line under the quality headline: the rule, then each try's own count: "A question counts as right only
 * when every try got it right. Each try on its own: 81 and 74 right before, 87 and 86 at the latest." Null when no
 * measurement had two tries.
 */
export function qualityTriesLine(points) {
  const f = comparedPair(points)
  if (!f) return null
  const a = triesOf(f.before?.right_tries), b = triesOf(f.latest.right_tries)
  const and = (t) => `${t.slice(0, -1).join(', ')} and ${t.at(-1)}`
  if (!f.before) return b.length > 1 ? `${RIGHT_EVERY_TRY} Each try on its own: ${and(b)} right.` : null
  if (a.length < 2 && b.length < 2) return null
  const at = (t, when) => (t.length > 1 ? `${and(t)}${when}` : `${t[0] ?? 'one try'}${when}`)
  return `${RIGHT_EVERY_TRY} Each try on its own: ${at(a, ' right before')}, ${at(b, ' at the latest')}.`
}
/**
 * The questions right on some tries and not all, under the quality headline: "Right on some tries and not all: 7
 * questions before, 1 at the latest. Each is a failure to fix, never half a point." Null when no measurement had one.
 */
export function rightSomeLine(points) {
  const f = comparedPair(points)
  if (!f) return null
  const a = num(f.before?.right_some) ?? 0, b = num(f.latest.right_some) ?? 0
  if (!a && !b) return null
  const said = !f.before ? plural(b, 'question') : `${plural(a, 'question')} before, ${b} at the latest`
  // The reading's own name (rules.json framework.series, compare_rules.SERIES_READINGS), never typed here.
  return `${framework().series.some_tries} and not all: ${said}. Each is a failure to fix, never half a point.`
}
/**
 * One split's line under the headline, before → latest: "Working questions: 53 → 61 of 63", in questions right on
 * every try. Null when the split has no questions. `key` is 'working' or 'holdout' (the views' column prefix).
 */
export function splitLine(points, key) {
  const f = comparedPair(points)
  if (!f) return null
  const n = num(f.latest[`${key}_answers`])
  if (!n) return null
  const name = key === 'working' ? 'Working questions' : 'Holdout questions'
  const a = countText(f.before?.[`${key}_right_every`]), b = countText(f.latest[`${key}_right_every`])
  return a === null ? `${name}: ${b} of ${n}` : `${name}: ${a} → ${b} of ${n}`
}
/** The latency headline's words, the typical query before any kept change → latest. Null with none. */
export function latencyHeadWords(points) {
  const f = firstAndLatest(points)
  if (!f || f.latest.p50_ms == null) return null
  if (f.n === 1 || f.first === f.latest) return { only: true, latest: secs(f.latest.p50_ms), parts: ['The typical query takes ', ' at the only replay so far.'] }
  const t = timesShown(f.first.p50_ms, f.latest.p50_ms)
  if (t[0] === t[1]) return { first: t[0], latest: t[1], parts: ['The typical query stayed at ', ' from before any change (', ') to the latest.'], same: true }
  return { first: t[0], latest: t[1], parts: ['The typical query went from ', ' before any change to ', ' at the latest.'] }
}
/** The small line under it: "The slowest 5% went from 11.5 s to 0.82 s." Null with fewer than two replays. */
export function slowestLine(points) {
  const f = firstAndLatest(points)
  if (!f || f.first === f.latest || f.first.p95_ms == null || f.latest.p95_ms == null) return null
  const t = timesShown(f.first.p95_ms, f.latest.p95_ms)
  return t[0] === t[1] ? `The slowest 5% stayed at ${t[0]}.` : `The slowest 5% went from ${t[0]} to ${t[1]}.`
}
/** A chart's x labels: the time alone when every point is on one day ("05:46"), else the day too; unique. */
export function chartTimes(times) {
  const list = times || []
  const days = new Set(list.map((t) => day(t)))
  if (days.size > 1) return pointTimes(list)
  const minute = list.map((t) => clock(t))
  const seen = minute.reduce((m, l) => m.set(l, (m.get(l) || 0) + 1), new Map())
  return list.map((t, i) => (seen.get(minute[i]) > 1 ? whenSeconds(t).split(', ')[1] : minute[i]))
}
/** A time on a chart's axis: "26 ms", "1.2 s", "11 s". */
export function timeTick(ms) {
  const v = num(ms)
  if (v === null) return ''
  if (v < 1000) return `${Number(v.toPrecision(2))} ms`
  return `${Number((v / 1000).toPrecision(2))} s`
}
/**
 * Where each kept change of `kind` is marked on its chart. `points` are the chart's points, oldest first
 * (quality_history or latency_history rows); `markers` are kept_changes -> markers rows. A change is marked at the
 * first point that measured its own model (the point's state_n is its change_n). A change with no such point (one
 * kept at the search check has no answer check of its own) is marked at the first point that measured the model of a
 * change tried after it, which holds it too: kept changes are numbered in the order they were tried. One mark a
 * point, naming every change marked there; it opens the last of them, the change that point measured. A change no
 * point measured has no mark. Returns [{ index, markers, label, open }].
 */
export function keptMarks(points, markers, kind) {
  const n = (v) => (v === null || v === undefined || v === '' ? null : Number(v))
  const by = new Map()
  const mine = (Array.isArray(markers) ? markers : []).filter((m) => m.kind === kind).sort((x, y) => n(x.change_n) - n(y.change_n))
  for (const m of mine) {
    let i = points.findIndex((p) => n(p.state_n) !== null && n(p.state_n) === n(m.change_n))
    if (i < 0) i = points.findIndex((p) => n(p.state_n) !== null && n(p.state_n) > n(m.change_n))
    if (i >= 0) by.set(i, [...(by.get(i) || []), m])
  }
  return [...by].sort(([a], [b]) => a - b).map(([index, ms]) => ({ index, markers: ms, label: keptMarkLabel(ms), open: ms.at(-1) }))
}
/** "Quality change 4 kept"; "Quality changes 1, 2 and 4 kept" for several of one kind at one point. */
export function keptMarkLabel(ms) {
  const names = ms.map((m) => String(m.candidate_name || '').split(':')[0] || 'A change')
  if (names.length < 2) return `${names[0] || 'A change'} kept`
  const parts = names.map((x) => /^(.*\S)\s+(\d+)$/.exec(x))
  const same = parts.every((p) => p && p[1] === parts[0][1])
  return same ? `${parts[0][1]}s ${andList(parts.map((p) => p[2]))} kept` : `${andList(names)} kept`
}
/**
 * What a change's page says of its commit when its edit names none. `e` is its model_edits row, `c` its candidate
 * row. A change that was dropped is undone and never committed: it will not get one. A kept or open change gets
 * its commit when the next candidate opens or the run ends. Null for an edit that names no commit it started from.
 */
export function editCommitWords(e, c = {}) {
  if (!e?.base_commit) return null
  if (c?.status === 'dropped') return 'None: the change was dropped and undone, so it was never committed'
  return 'Not committed yet: the commit is stored when the next candidate opens or the run ends'
}
/** What a point of the quality chart says on hover, after its time: which model, the number, the splits. */
export function qualityPointTip(p) {
  const n = p.answers
  const right = `${countText(p.right_every)} of ${n} right${triesWords(p.right_tries) ? ` on every try (${triesWords(p.right_tries)})` : ''}`
  const some = num(p.right_some) ? `${num(p.right_some)} ${lowerFirst(framework().series.some_tries)} and not all` : ''
  const splits = [num(p.working_answers) ? `Working ${countText(p.working_right_every)} of ${p.working_answers}` : null, num(p.holdout_answers) ? `Holdout ${countText(p.holdout_right_every)} of ${p.holdout_answers}` : null].filter(Boolean)
  return [p.state_label, right, some, splits.join(' · '), isTrue(p.measured_again) ? 'The same model as the point before, measured again.' : '',
    p.set_change ? `${cap1(setChangeWords(p))}: not compared with the point before.` : ''].filter(Boolean)
}
/** What a point of the latency chart says on hover. */
export function latencyPointTip(p) {
  return [p.state_label, `Typical query ${secs(p.p50_ms)}; slowest 5% ${secs(p.p95_ms)}`, isTrue(p.measured_again) ? 'The same model as the point before, replayed again.' : ''].filter(Boolean)
}
/**
 * One improve run, from its first measurement to its last of the model people use: "Answers right 74 → 82 of 88",
 * or for latency "typical query 0.71 s → 0.03 s, slowest 5% 11.5 s → 2.02 s". Null when the run measured nothing.
 * `points` are the history's over_time rows; a run's own before and after are its first and last of them. For
 * quality, "before" is the run's earliest measurement of the same questions and goldens as its last (sameSetChain), and a
 * run whose set changed says so, and says when it changed back. Another run may have measured between two of this one's
 * checks: which checks may be compared is followed over every point, and this run's are read from it.
 */
export function runChange(points, workflowRunId, kind) {
  const mine = (points || []).filter((p) => p.workflow_run_id === workflowRunId)
  if (!mine.length) return null
  if (kind === 'quality') {
    const a = sameSetChain(points, mine)[0], b = mine.at(-1)
    const n = b.answers
    const p = mine.slice(1).filter((x) => x.set_change).at(-1), moved = setChangeWords(p), back = comparedPoint(points, p)
    const rest = pointScoreRest(b)
    const apart = moved ? `; ${moved} during the run, ${back ? backTo(back) : 'and the checks before that are not compared'}` : ''
    return a === b ? `answers right ${countText(b.right_every)} of ${n}${rest ? `; ${rest}` : ''}${apart}` : `answers right ${countText(a.right_every)} → ${countText(b.right_every)} of ${n}${rest ? `; at the latest, ${rest}` : ''}${apart}`
  }
  const a = mine[0], b = mine.at(-1)
  const pair = (x, y) => { const t = timesShown(x, y); return !t ? null : t[0] === t[1] ? `about the same (${t[0]})` : movedBy(x, y) === 'same' ? `about the same (${t[0]} → ${t[1]})` : `${t[0]} → ${t[1]}` }
  if (a === b) return `typical query ${secs(b.p50_ms)}, slowest 5% ${secs(b.p95_ms)}`
  return `typical query ${pair(a.p50_ms, b.p50_ms)}, slowest 5% ${pair(a.p95_ms, b.p95_ms)}`
}
/** A run's quality points (`mine`) that may be compared with its last one, oldest first: each point names the one before it (compared_with), which may be another run's. */
function sameSetChain(points, mine) {
  const chain = [mine.at(-1)]
  for (let p = comparedPoint(points, chain[0]); p; p = comparedPoint(points, p)) if (mine.includes(p)) chain.unshift(p)
  return chain
}
/** The tries behind runChange's numbers, for its hover: the rule, then each try's own count. Null for latency or one try. */
export function runTries(points, workflowRunId) {
  const mine = (points || []).filter((p) => p.workflow_run_id === workflowRunId)
  const t = (mine.length ? sameSetChain(points, mine) : []).map((p) => triesOf(p.right_tries)).filter((x) => x.length > 1)
  if (!t.length) return null
  return `${RIGHT_EVERY_TRY} Each try on its own: ${t.map((x) => `${x.slice(0, -1).join(', ')} and ${x.at(-1)}`).join(', then ')}.`
}

// ---- An agent's answer, from its markdown ----
/**
 * Inline markdown as runs: [{ t: 'text' | 'code' | 'b' | 'i', v }]. Code first (nothing inside it is read), then
 * **bold** and *italic* or _italic_. Plain text otherwise; never HTML.
 */
export function mdInline(text) {
  const out = []
  const push = (t, v) => { if (v) out.push({ t, v }) }
  const s = String(text ?? '')
  const re = /`([^`]+)`|\*\*([^*]+?)\*\*|__([^_]+?)__|\*([^*\s][^*]*?)\*|(?<![\w])_([^_\s][^_]*?)_(?![\w])/g
  let at = 0
  for (const m of s.matchAll(re)) {
    push('text', s.slice(at, m.index))
    if (m[1] !== undefined) push('code', m[1])
    else if (m[2] !== undefined || m[3] !== undefined) push('b', m[2] ?? m[3])
    else push('i', m[4] ?? m[5])
    at = m.index + m[0].length
  }
  push('text', s.slice(at))
  return out
}
const cells = (line) => line.trim().replace(/^\|/, '').replace(/\|$/, '').split('|').map((c) => c.trim())
/**
 * Markdown as blocks, for the app to draw with DOM nodes: { t: 'p', v } (inline text), { t: 'h', level, v },
 * { t: 'code', lang, v } (a fenced block, kept whole), { t: 'ul' | 'ol', items: [v] }, { t: 'table', head: [v],
 * rows: [[v]] }. A heading, or a lone line ending in a colon ("Final query:"), with nothing after it is dropped.
 */
export function mdBlocks(text) {
  const lines = String(text ?? '').replace(/\r\n?/g, '\n').split('\n')
  const out = []
  let i = 0
  while (i < lines.length) {
    const line = lines[i]
    // The opener's label may be several words ("```malloy example"): the first is the language. A line with a
    // backtick after the opener is inline code, not a fence.
    const fence = /^\s*(```+|~~~+)\s*([\w+#.-]*)[^`]*$/.exec(line)
    if (fence) {
      const body = []
      i++
      while (i < lines.length && !lines[i].trim().startsWith(fence[1])) body.push(lines[i++])
      i++
      out.push({ t: 'code', lang: fence[2] || '', v: body.join('\n') })
      continue
    }
    if (!line.trim()) { i++; continue }
    const head = /^\s*(#{1,6})\s+(.*?)\s*#*\s*$/.exec(line)
    if (head) { out.push({ t: 'h', level: head[1].length, v: head[2] }); i++; continue }
    if (/^\s*\|/.test(line) && i + 1 < lines.length && /^\s*\|?\s*:?-{3,}/.test(lines[i + 1])) {
      const headRow = cells(line)
      i += 2
      const rows = []
      while (i < lines.length && /^\s*\|/.test(lines[i])) rows.push(cells(lines[i++]))
      out.push({ t: 'table', head: headRow, rows })
      continue
    }
    const bullet = /^\s*([-*+]|\d+[.)])\s+/
    if (bullet.test(line)) {
      const ordered = /^\s*\d/.test(line)
      const items = []
      while (i < lines.length && (bullet.test(lines[i]) || (lines[i].trim() && /^\s{2,}/.test(lines[i]) && items.length))) {
        if (bullet.test(lines[i])) items.push(lines[i].replace(bullet, ''))
        else items[items.length - 1] += ` ${lines[i].trim()}`
        i++
      }
      out.push({ t: ordered ? 'ol' : 'ul', items })
      continue
    }
    const para = []
    while (i < lines.length && lines[i].trim() && !/^\s*(```|~~~|#{1,6}\s)/.test(lines[i]) && !(para.length && /^\s*([-*+]|\d+[.)])\s+/.test(lines[i]))) para.push(lines[i++].trim())
    // Always move on: a line no rule above took, and this loop refused, is a paragraph of its own. Without this
    // the parser never ends, and the page hangs.
    if (!para.length) para.push(lines[i++].trim())
    out.push({ t: 'p', v: para.join(' ') })
  }
  // A label with nothing under it: a trailing heading, or a trailing line that ends in a colon.
  while (out.length && (out.at(-1).t === 'h' || (out.at(-1).t === 'p' && /:\s*$/.test(out.at(-1).v) && out.at(-1).v.length < 60))) out.pop()
  return out
}

/**
 * Where some questions came from, from a set's stored `source` text: "13 questions written on Dec 10, 2026 to fill …",
 * "40 questions from as-received/questions.jsonl (…)". A source that starts with a past participle reads after the
 * count; a file or anything else after "from". ISO dates read as days.
 */
export function originWords(n, source) {
  const said = String(source ?? '').trim().replace(/\b(\d{4}-\d{2}-\d{2})\b/g, (d) => day(`${d}T00:00:00Z`))
  const count = plural(n, 'question')
  if (!said) return `${count}, source not recorded`
  const m = /^(written|added|imported|sampled|drawn|taken|generated|copied|made|repaired|split)\b\s*(.*)$/i.exec(said)
  if (m) return `${count} ${m[1].toLowerCase()}${/^[A-Z][a-z]{2} \d/.test(m[2]) ? ' on' : ''} ${m[2]}`.replace(/\s+/g, ' ').trim()
  return `${count} from ${said}`
}

// ---- The search check: the quality loop's check that pays for no answer run, before an answer check is paid for ----
// Its rules (the bar, the limits, what each status means) are rules.json's `search`, from the rules' homes; the counts
// and the decisions are the history model's search_checks and search_items rows.
/** The one line a part of the app shows where a search check would be, when the record has none. */
export const NO_SEARCH_CHECK = 'No search check was recorded for this run.'
/** The Quality page's one line, in place of a Search card, for a record whose runs never checked search. */
export const NO_SEARCH_IN_RECORD = 'No search check is in this record: its runs did not check search first.'
/** A change kept at the search check that no answer check has measured yet, as its status. */
export const WAITING_LABEL = 'passed search, waiting for its answer check'
const searchRules = () => {
  if (!RULES?.search) throw new Error('rules.json has no search rules: call setRules first')
  return RULES.search
}
/** A question's status at the search check in a few words (rules.json search.statuses, the search outcome): found by the first search, needed a second search, needed a listing, never returned, no field to search for, not judged. */
export const searchStatusLabel = (s) => searchRules().statuses[s]?.label ?? String(s ?? '')
/** What that status means, in a sentence. */
export const searchStatusWords = (s) => searchRules().statuses[s]?.words ?? ''
/**
 * A status as one question shows it. No field to search for is two different findings, told apart by `lacks` (a
 * search_items row's lacks): `data`, the data has no such thing, or `definition`, the model lacks one it could have,
 * a gap in the model (rules.json search.statuses.no_route.kinds). A line stored before its entries said which reads
 * as plain "no field to search for", and claims neither. Every other status reads as its own words.
 */
export function searchStatusOf(status, lacks = '') {
  const s = searchRules().statuses[status]
  const kind = status === 'no_route' ? s?.kinds?.[lacks] : null
  return { label: kind?.label ?? s?.label ?? String(status ?? ''), words: kind?.words ?? s?.words ?? '' }
}
/** Whether a status counts as found: the first search of every stored try put everything on one source. */
export const searchFound = (s) => searchRules().found.includes(s)
/** The causes Diagnose named for one question (`search_finding_causes.causes`: cause codes joined by "; "), each in the rules' words (diagnose_rules.SEARCH_CAUSES). A code the rules do not hold is shown as it is. */
export const searchCauseWords = (causes) => String(causes || '').split(';').map((c) => c.trim()).filter(Boolean)
  .map((c) => searchRules().causes?.[c]?.words || c.replace(/_/g, ' ')).join('; ')
/** A status's tone on a page: good when found by the first search, watch when a later search or a listing got it, bad when never, quiet when there was nothing to judge. */
export const searchTone = (s) => (searchFound(s) ? 'good' : s === 'later_search' || s === 'listing' ? 'watch' : s === 'never' ? 'bad' : 'quiet')
/** The statuses in the order a person reads them: the search outcomes, best first, then not judged. */
export const searchStatusOrder = () => [...searchRules().outcome_order, 'undecided']
/** How searches were ranked, in a word: lexical, embeddings, or mixed (rules.json search.ranked). */
export function rankedWords(v) {
  const said = String(v ?? '').split(',').map((x) => x.trim()).filter(Boolean)
  const mode = said.length > 1 ? 'mixed' : said[0] ?? ''
  return searchRules().ranked[mode] ?? mode
}
/** Who picked the fields of the answers (rules.json search.picked): the server's model, nobody, or the model for some answers only. Several values mean it differed. */
export function pickedWords(v) {
  const said = [...new Set(String(v ?? '').split(',').map((x) => x.trim()).filter(Boolean))]
  if (!said.length) return ''
  return searchRules().picked[said.length > 1 ? 'degraded' : said[0]] ?? ''
}
/**
 * THE ONE SENTENCE a search number is said in, in questions (rules.json search.sentence, score_rules.SEARCH_SENTENCE),
 * from one try's counts: a search_tries -> sentence row (`questions`, `by_first_search`, `on_first_source`,
 * `by_later_search`, `by_listing_only`, `never_returned`, `no_route`, `not_judged`, `ranked`). A search check has
 * one per stored try, an answer run one. Never a count of fields, and never beside one.
 */
export function searchSentence(c) {
  const r = searchRules()
  const n = (k) => Number(c?.[k] ?? 0)
  const fill = (text, vals) => Object.entries(vals).reduce((t, [k, v]) => t.replace(`{${k}}`, String(v)), text)
  // A try that never got a field may still have read its name in a description that came back: said, when any did.
  const never = fill(n('named_in_description') ? r.sentence.never_named : r.sentence.never, { never: n('never_returned'), named: n('named_in_description') })
  let out = fill(r.sentence.main, { first_search: n('by_first_search'), of: n('questions'), s: n('questions') === 1 ? '' : 's', rank1: n('on_first_source'),
    later_search: n('by_later_search'), listing: n('by_listing_only'), never_said: never, no_route: n('no_route'), s_no: n('no_route') === 1 ? '' : 's', have: n('no_route') === 1 ? 'has' : 'have' })
  if (n('not_judged')) out += fill(r.sentence.undecided, { undecided: n('not_judged') })
  // Who picked the fields of the answers, after the ranking: the server's model, or nobody (top hits only).
  const who = pickedWords(c?.picked ?? c?.picked_by)
  out += fill(r.sentence.ranked, { ranked: rankedWords(c?.ranked ?? c?.ranked_by), picked: who ? `, ${who}` : '' })
  return out
}
/** What a route that rests on the judges is called (rules.json search.attested): taken from a right answer, value not checked by a script. */
export const attestedLabel = () => searchRules().attested
/** Said on a question's page when the record holds no trace of what the server ranked for it. */
export const NO_TRACE = 'This record holds no trace of what the server ranked for this question: its search check was made before traces were kept, or the model server sent none.'
/** A candidate table's title: the target's type and its words, as the call sent them ("measure: number of sites"). */
export const traceTargetTitle = (t) => `${t.target_type}: ${t.target_text}`
/** Why a candidate was not served, in words (rules.json search.cut, measure_rules.CUT_WORDS). */
export const cutWords = (code) => (code ? searchRules().cut?.[code] ?? String(code) : '')
/** The cuts the server makes after the picking: the field was picked, and the response did not hold it. */
const LEFT_OUT = ['left_out']
/** A candidate's Served cell: served is what the response of that call held, never what was picked. */
export const servedWords = (r) => (isTrueish(r?.served) ? (r?.for_target === false ? 'Yes, for another target' : 'Yes') : LEFT_OUT.includes(r?.cut_by) ? 'No: the response left it out' : 'No')
/**
 * The search checks that hold a trace for a question, newest first, from its candidate rows
 * (search_candidates -> of_target): [{ check_run, started_at, model_version, search_mode, picking }]. A page offers
 * each as a choice, so the same call can be read with no model picking and with the model.
 */
export function traceChecks(rows) {
  const seen = new Map()
  for (const r of Array.isArray(rows) ? rows : []) {
    if (!seen.has(r.check_run)) seen.set(r.check_run, { check_run: r.check_run, started_at: r.started_at, model_version: r.model_version, search_mode: r.search_mode, picking: r.picking })
  }
  return [...seen.values()].sort((a, b) => String(b.started_at).localeCompare(String(a.started_at)) || String(b.check_run).localeCompare(String(a.check_run)))
}
/**
 * A check by how its searches were ranked and who picked the fields: "Embeddings, fields picked by the server's
 * model". From its stored search mode ("semantic+model", measure_rules.search_mode_said); a check stored with none
 * says who picked by its trace alone.
 */
export function traceCheckName(c) {
  const mode = String(c?.search_mode ?? '')
  const picker = mode ? (mode.endsWith('+model-in-part') ? 'degraded' : mode.endsWith('+model') ? 'model' : 'none') : c?.picking === 'judged' ? 'model' : 'none'
  const said = [mode ? rankedWords(mode.split('+')[0]) : '', pickedWords(picker)].filter(Boolean).join(', ')
  return `${said.charAt(0).toUpperCase()}${said.slice(1)}`
}
/**
 * A question's candidate rows (search_candidates -> of_target) of ONE search check, as the tables a page draws:
 * { check_run, picking, tries: [{ attempt, calls: [{ seq, targets: [{ target_index, target_type, target_text, rows }] }] }] }.
 * `check` names the check (a `check_run` of traceChecks); with none, or one the rows do not hold, the newest.
 * Null with no row.
 */
export function traceTables(rows, check = null) {
  const all = Array.isArray(rows) ? rows : []
  if (!all.length) return null
  const checks = traceChecks(all)
  const latest = checks.find((c) => c.check_run === check) ?? checks[0]
  const mine = all.filter((r) => r.check_run === latest.check_run)
  const tries = []
  for (const r of mine) {
    let t = tries.find((x) => x.attempt === r.attempt)
    if (!t) tries.push(t = { attempt: r.attempt, calls: [] })
    let c = t.calls.find((x) => x.seq === r.seq)
    if (!c) t.calls.push(c = { seq: r.seq, targets: [] })
    let g = c.targets.find((x) => x.target_index === r.target_index)
    if (!g) c.targets.push(g = { target_index: r.target_index, target_type: r.target_type, target_text: r.target_text, rows: [] })
    g.rows.push(r)
  }
  const by = (k) => (a, b) => Number(a[k]) - Number(b[k])
  tries.sort(by('attempt'))
  for (const t of tries) { t.calls.sort(by('seq')); for (const c of t.calls) { c.targets.sort(by('target_index')); for (const g of c.targets) g.rows.sort(by('fused_rank')) } }
  return { check_run: latest.check_run, picking: latest.picking, tries }
}
/** The rows of one target a page shows: the first `n` by rank, and every needed field ranked below them. */
export const traceRows = (rows, n = 15) => (Array.isArray(rows) ? rows : []).filter((r) => Number(r.fused_rank) <= n || isTrueish(r.needed))
/**
 * One plain sentence, or two, on what became of the needed field among one target's candidates: where it ranked on
 * each list, whether it was served, what cut it, and any sentence of its doc the index does not hold.
 */
export function traceWhy(target) {
  const rows = target?.rows ?? []
  const needed = rows.filter((r) => isTrueish(r.needed))
  if (!needed.length) return `None of the fields this question needs is among the ${rows.length} fields search ranked for this target.`
  return needed.map((r) => {
    const lists = [r.cosine_rank ? `${r.cosine_rank} by closeness of meaning` : null, r.keyword_rank ? `${r.keyword_rank} by keywords` : null].filter(Boolean).join(', ')
    const where = `${r.field_name} ranked ${r.fused_rank} of the ${target.target_type}s for “${target.target_text}”${lists ? ` (${lists})` : ''}`
    const rule = r.rule_sentences && r.picking !== 'judged' ? ` The index does not hold this sentence of its description, because the word “${r.rule_words}” files it as a rule: “${r.rule_sentences}”` : ''
    if (isTrueish(r.served) && r.for_target === false) return `${where} and is in the response for another target of this call, not for this one.${rule}`
    return isTrueish(r.served) ? `${where} and was served.${rule}` : `${where} and was not served: ${cutWords(r.cut_by)}.${rule}`
  }).join(' ')
}
/**
 * Said of a change kept at the search check on questions it did not aim at (the search rule keeps a change when a
 * question's search outcome got better and no question's got worse): `aimed` is its target_qids, `moves` its
 * comparison's rows. Null when an aimed question is among those that got better, when it aimed at none, or when
 * none got better.
 */
export function keptOffAim(aimed, moves) {
  const mine = String(aimed ?? '').split(',').map((q) => q.trim()).filter(Boolean)
  const up = (Array.isArray(moves) ? moves : []).filter((m) => m.moved === 'gained').map((m) => m.qid)
  if (!mine.length || !up.length || mine.some((q) => up.includes(q))) return null
  return `It was kept on ${plural(up.length, 'question')} it did not aim at. The ${mine.length === 1 ? 'question it aimed at' : `${mine.length} questions it aimed at`} stayed the same.`
}
/** The sentences of one check or run, a line per stored try: `rows` are search_tries -> sentence rows of it, in try order. */
export function searchSentences(rows) {
  const all = (Array.isArray(rows) ? rows : []).slice().sort((a, b) => Number(a.try_n) - Number(b.try_n))
  return all.map((c) => `${all.length > 1 ? `Try ${c.try_n}: ` : ''}${searchSentence(c)}`)
}
/** What the bar says, from its numbers: a gain worth an answer check. It does not end the search phase. */
export function searchBarLine() {
  const b = searchRules().bar
  return `The gain is worth an answer check once the first search finds at least ${b.gain_points} points more of the working questions, and at least ${plural(b.gain_items, 'more question')}, with none it found before lost. Search edits go on while a search finding is open.`
}
/** How far the loop goes at the search check, from its limits. */
export function searchLimitLine() {
  const r = searchRules()
  return `It tries up to ${plural(r.max_candidates, 'change')} this way, and stops after ${r.no_gain_in_a_row} in a row that gave no question a better search outcome.`
}
/** What the search check cannot see. */
export const SEARCH_STALE = 'The searches are the ones the agent sent in its last answer run. After a rename an agent may search differently, so a change is kept for good only when an answer check keeps it.'
/** One search check's questions by search outcome (a search_checks row, or its `base_` side with prefix 'base_'): a question has the worst search outcome of its stored tries. Null with no counts. */
export function searchCountLine(r, prefix = '') {
  const v = (k) => r?.[`${prefix}${k}`]
  if (v('first_search') == null) return null
  const n = (k) => Number(v(k) ?? 0)
  // Every status is counted, so the counts add up to the questions.
  return `Every question, by the worst search outcome of any of its stored tries: ${searchStatusOrder().map((k) => `${n(k)} ${searchStatusLabel(k)}`).join(', ')}.`
}
/** What a search check counts, said wherever its count of questions is shown. */
export const SEARCH_CHECK_COUNTS = 'A search check counts questions. Each stored try made calls: searches, and sometimes a listing of a source’s fields. The check sends each call again, as it was sent, under its own scope, and asks one thing of each try: which call put every field of one right way to answer on one source? The first search, a later search, a listing, or none.'
/** A search status is no limit on right answers, said beside every count of questions search found. */
export const SEARCH_NOT_A_LIMIT = 'It says how much work search saved the agent. It is not a limit on right answers: an agent can still answer a question its first search fell short on, by searching again or listing a source’s fields. A listing is the sign of a search failure worth fixing, because listing does not scale to a large package.'
/** What an answer run's own search sentence is, said wherever it is shown: the same measure as the search check's. */
export const ANSWER_SEARCH_COUNTS = 'This is the same measure the search check reads, in questions: how each answer’s own calls got it every field of one right way to answer, on one source. The search check sends those calls again on a changed model, so its sentence says what an answer run on that model would read if the agent searched the same way.'
/**
 * The headline of "Questions search found", from search_checks rows, oldest first: { title, lines }. It compares like
 * with like: the first and latest check the search rule compares (is_first_compared, is_latest_compared: a base, or a
 * change kept at the search check, and never one a later check replaced). A check made before a change's answer check
 * decides nothing, so it is never "the latest": when it is the newest check of the model in use, a line says what it
 * found and why it is not compared. `name(candidate_id)` gives a change's short name. Null for no rows.
 */
export function searchHeadline(rows, name = () => 'a change', sentences = []) {
  const all = Array.isArray(rows) ? rows : []
  if (!all.length) return null
  const first = all.find((r) => isTrueish(r.is_first_compared)) || null
  const latest = all.find((r) => isTrueish(r.is_latest_compared)) || null
  const now = all.filter((r) => isTrueish(r.is_current)).at(-1) || null
  const one = latest || first || now || all.at(-1)
  // The one sentence, per stored try of a check (search_tries -> sentence rows, by the check's run).
  const rowsOf = (r) => (Array.isArray(sentences) ? sentences : []).filter((x) => x.check_run === r?.run_id)
  const of = (r) => searchSentences(rowsOf(r))
  const lower = (x) => `${x.charAt(0).toLowerCase()}${x.slice(1)}`
  const two = first && latest && first !== latest
  const said = of(one)
  const title = said.length ? `At the ${two ? 'latest ' : ''}search check, ${lower(said[0].replace(/^Try 1: /, 'on the first stored try: '))}` : 'The search check read no try.'
  const lines = [...said.slice(1).map((x) => `At the same check, ${lower(x)}`)]
  if (two) {
    // Two numbers ranked differently are never compared: a page shows them apart, and says so.
    const same = rankedWords(first.ranked_by) === rankedWords(latest.ranked_by)
    lines.push(...of(first).map((x) => `At the first search check, ${lower(x)}`))
    lines.push(same ? `The two checks were made the same way: ${isTrueish(first.is_base) ? 'the model before any change of its run' : name(first.candidate_id)}, then ${isTrueish(latest.is_base) ? 'the base of a later run' : `${name(latest.candidate_id)}, the newest change kept at the search check`}.`
      : `The two checks ranked their searches differently (${rankedWords(first.ranked_by)}, then ${rankedWords(latest.ranked_by)}), so their numbers are not compared.`)
  }
  lines.push(`${SEARCH_CHECK_COUNTS} ${SEARCH_NOT_A_LIMIT}`)
  if (now && now !== one && now.state === 'before_answers') lines.push(...of(now).map((x) => `A later check, made before the answer run of ${name(now.candidate_id)}: ${x} It decides nothing and is not compared with the others: the routes of the questions that change aimed at were written again for it.`))
  return { title, lines, first, latest: one, now }
}
/** Why a search check that a later one replaced is listed: a base measured again, or a change checked again after an edit. Null for one that stands. */
export function replacedWords(r) {
  if (!isTrueish(r?.replaced)) return null
  return isTrueish(r.is_base) ? 'Measured again later in this run (a session that takes a run over measures the base again). The later check stands in every comparison.'
    : 'An earlier check of this change. The change was edited and checked again; the later check stands.'
}
/** How a question's answers came out on the model version a search check read (search_answers answers_right), in words. "Right on some tries" and "Right on no try" are rules.json's own labels (framework.series). Empty when that model version was never answered. */
export const answersRightWords = (v) => ({ every: 'Right on every try', some: framework().series?.some_tries, none: framework().series?.no_try }[v] ?? '')
/**
 * One search check's working questions by status, beside how their answers came out on the same model version
 * (search_answers -> by_status rows of one check): rows in the order a person reads the statuses, each
 * { status, label, questions, answered, every, some, none }, and `answered` over all of them (0: no answer run
 * measured that model version). Nothing to find is a row for each thing lacking (a row's lacks).
 */
export function searchSplit(rows) {
  const n = (r, k) => Number(r?.[k] ?? 0)
  // Nothing to find is two rows when both kinds occur: the model lacks a definition, and the data has no such thing.
  const key = (r) => `${r.status}${r.status === 'no_route' && r.lacks ? `:${r.lacks}` : ''}`
  const by = new Map((Array.isArray(rows) ? rows : []).map((r) => [key(r), r]))
  const out = ['first_search', 'later_search', 'listing', 'never', 'no_route:definition', 'no_route:data', 'no_route', 'undecided'].filter((s) => by.has(s)).map((s) => ({ status: by.get(s).status,
    label: searchStatusOf(by.get(s).status, by.get(s).lacks).label,
    questions: n(by.get(s), 'questions'), answered: n(by.get(s), 'answered'), every: n(by.get(s), 'right_every'), some: n(by.get(s), 'right_some'), none: n(by.get(s), 'right_none') }))
  return { rows: out, answered: out.reduce((a, r) => a + r.answered, 0), questions: out.reduce((a, r) => a + r.questions, 0) }
}
/** The answer checks the search check saved: a change dropped there cost no answer run. */
export function avoidedLine(n) {
  if (n == null) return null
  if (!Number(n)) return 'No change was dropped at the search check.'
  const one = Number(n) === 1
  return `${plural(n, 'change')} ${one ? 'was' : 'were'} dropped at the search check, so ${plural(n, 'answer check')} ${one ? 'was' : 'were'} not paid for.`
}
/**
 * A search check made before a change's answer check (a search_checks row whose `state` is before_answers): the
 * searches the agent had already sent, sent again with the change in place. No search rule decides it, so it reads by
 * what became of the change: { label, tone, words }. It is a check of the model in use (`in_use`) once the change's
 * answer check kept it; one for a change that was not kept, or is still open, is not.
 */
export function beforeAnswers(r) {
  const what = 'This search check was made before the change’s answer check, with the searches the agent had already sent. It decides nothing: it shows whether those searches reach what the change added.'
  if (isTrueish(r?.in_use)) return { label: 'Decides nothing; the change was kept at its answer check', tone: 'good', words: `${what} The answer check kept the change, so this is a search check of the model in use.` }
  if (r?.last_event === 'dropped') return { label: 'Decides nothing; the change was not kept', tone: 'bad', words: `${what} The change was not kept, so the model in use is not the one this check read.` }
  return { label: 'Decides nothing; the answer check is still to come', tone: 'watch', words: `${what} Its answer check decides whether the change is kept.` }
}
/** Whether a search check is a point on the line of the model in use: the base's, a change kept at search, or a check made before the answer check that then kept its change. */
export const searchOnLine = (r) => !isTrueish(r?.replaced) && (isTrueish(r?.is_base) || ['waiting', 'answer_checked'].includes(r?.state) || (r?.state === 'before_answers' && isTrueish(r?.in_use)))
/** Where a change stands after its search check (a search_checks row's `state`), in a sentence or two. Why it was
 * dropped or undecided is its decision's reason code in the rules' words (`reasonWords`). */
export function searchStateWords(r) {
  const why = reasonWords(r?.reason_code) || ''
  if (r?.state === 'before_answers') return beforeAnswers(r).words
  if (r?.state === 'dropped') return `Dropped at the search check, with no answer run paid for${why ? `: ${why}` : ''}. No answer run was paid for it.`
  if (r?.state === 'waiting') return 'Passed the search check. Waiting for its answer check: it is not kept for good until the answer check keeps it.'
  if (r?.state === 'answer_checked') return 'Passed the search check, so it went on to its answer check, which decides whether it is kept.'
  if (r?.state === 'answer_dropped') {
    const after = reasonWords(r.answer_reason_code)
    return `Passed the search check, then its answer check dropped it${after ? `: ${after}` : ''}. It is not kept.`
  }
  return `The search check could not decide it${why ? `: ${why}` : ''}.`
}
/**
 * How a quality run's search phase went, for its line on the Runs page: "search: 2 changes checked, 1 dropped with
 * no answer run; the bar was reached". `r` is its search_checks -> by_run row. Null for a run that made no search check.
 */
export function runSearchLine(r) {
  if (!r || !(Number(r.checks) > 0)) return null
  const n = Number(r.decided) || 0
  if (!n) return 'search: checked on the model as it was, and no change was tried at the search check'
  return `search: ${plural(n, 'change')} checked, ${Number(r.dropped_free) || 0} dropped with no answer run; the bar was ${Number(r.bar_reached) > 0 ? 'reached' : 'not reached'}`
}
/**
 * A run's timeline by the part of the run each row belongs to, or null for a run that made no search check (its
 * timeline is one list). `rows` are timeline -> by_time rows; `checks` the run's search_checks -> over_time rows,
 * which become rows of the timeline too ({ what: 'search', at, check }).
 *
 * The record stores no phase, so each row is placed by what the record does store. The search phase opens at the
 * run's first search check. The answer phase opens at the first thing after it that the search phase never does: a
 * step that took a measurement or read one (an answer run, the paid diagnose), a check of two tries, or a change
 * opened that the search rule did not decide. Everything from then on is the answer phase, and everything before
 * the first search check is the start: the model as it was.
 * Each part: { key, label, words, rows }, in order, the empty ones left out.
 */
export function timelinePhases(rows, checks) {
  const cs = (checks || []).filter((c) => c.started_at)
  if (!cs.length) return null
  const t = (x) => new Date(x).getTime()
  const searchFrom = Math.min(...cs.map((c) => t(c.started_at)))
  const bySearch = new Set(cs.filter((c) => c.candidate_id && c.state !== 'before_answers').map((c) => c.candidate_id))
  const opensAnswers = (r) => r.what === 'check' || (r.what === 'step' && r.opens_id) || (r.what === 'candidate' && r.status === 'open' && !bySearch.has(r.opens_id))
  const answerFrom = Math.min(Infinity, ...(rows || []).filter((r) => t(r.at) > searchFrom && opensAnswers(r)).map((r) => t(r.at)))
  const all = [...(rows || []), ...cs.map((c) => ({ what: 'search', at: c.started_at, check: c }))].sort((x, y) => t(x.at) - t(y.at))
  const of = (r) => (t(r.at) < searchFrom ? 'start' : t(r.at) < answerFrom ? 'search' : 'answer')
  return ['start', 'search', 'answer'].map((key) => ({ key, label: phaseOf(key)?.label || key, words: phaseOf(key)?.words || '', rows: all.filter((r) => of(r) === key) })).filter((p) => p.rows.length)
}
/**
 * The search checks the chart marks with a change's name: one per change, its newest check on the line. A change
 * whose edit was checked again and again before its answer check has several points and one name.
 * `rows` are search_checks -> over_time rows, oldest first; returns their indexes.
 */
export function searchMarks(rows) {
  const last = new Map()
  ;(rows || []).forEach((r, i) => { if (!isTrueish(r.is_base) && searchOnLine(r)) last.set(r.candidate_id, i) })
  return [...last.values()].sort((x, y) => x - y)
}
/** The Quality page's Search card: the latest check of the model in use, and the answer checks saved. */
export function searchCard(latest, avoided) {
  if (!latest) return { numbers: [], say: NO_SEARCH_CHECK }
  return { numbers: [['Found by the first search, every try', `${latest.working_found} of ${latest.working_items}`], ['Answer checks saved', String(avoided ?? 0)]],
    say: 'Each question at the latest search check: the searches sent, what came back first, and why the ones not found were missed.' }
}
/** Whether a change kept at search brought the loop to its bar (a search_checks row), in a sentence. */
export function searchBarState(r) {
  if (r?.loop_base_found == null) return null
  const now = `The first search now finds ${r.working_found} of ${r.working_items} working questions on every stored try, against ${r.loop_base_found} of ${r.loop_base_items} at the base`
  if (isTrueish(r.bar_reached)) return `${now}, with none lost. That ${r.state === 'answer_checked' ? 'reached the bar: the gain was worth an answer check' : 'reaches the bar: the gain is worth an answer check. Search edits go on while a search finding is open'}.`
  return `${now}${Number(r.loop_lost) ? `, with ${plural(Number(r.loop_lost), 'question')} lost` : ''}. That has not reached the bar yet. ${searchBarLine()}`
}
const isTrueish = (v) => v === true || v === 'true'

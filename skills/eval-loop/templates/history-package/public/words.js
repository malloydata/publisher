// The app's words and number formats. No DOM here: `node --test words.test.mjs` covers it.
//
// GLOSSARY is the same list as "The words" in eval-loop/workflows/concepts.md, in the app's vocabulary.
// A word the app uses that is not here is a bug: add it, or use one that is.
export const GLOSSARY = [
  { term: 'Target', plain: 'The package being optimized. This app covers one target.' },
  { term: 'Domain', plain: 'A source the package publishes: an entry point its index.malloy exposes. Each has a freshness target and a tail target; nothing is set per query.' },
  { term: 'Tail target', plain: 'The time a domain’s slowest 5% of runs, each report tile on its slowest repeat, and each report’s load must stay under. 1 second unless the domain sets its own.' },
  { term: 'Report load time', plain: 'An estimate of how long a report takes to show every tile: its tiles share a few parallel slots and load in waves, each as long as its slowest tile.' },
  { term: 'Set', plain: 'The target’s questions and their keys. Only questions whose state is selected are measured.' },
  { term: 'Question', match: ['questions'], plain: 'One thing a person might ask the model. Storage calls it a case.' },
  { term: 'Key', match: ['keys', 'golden'], plain: 'A question’s answer key, also called a golden: the value or rows that are right, or, for a question the data cannot answer, the refusal that is right. A question’s page and an answer’s page show the key, with the two queries it was derived by. Only modelers can open this app. The agent that edits the model reads the dev keys and never a holdout or test key, and no script prints one.' },
  { term: 'Canonical query, verify query', match: ['canonical query', 'verify query', 'derivations'], plain: 'The two ways a key was derived. The canonical query computes the answer on a frozen copy of the model. The verify query computes it again another way. A key is verified on its own only when both returned the same rows.' },
  { term: 'Key status', plain: 'Verified: the key is scored. Needs review: a person must accept or reject it before it is scored. Provisional: nobody has checked it, so it is not scored. Rejected in review: a person rejected it. No key: the question has none.' },
  { term: 'Scorable', match: ['scored', 'not scored'], plain: 'A question whose key is verified. Only its answers get a verdict. A run does not answer a question that cannot be scored.' },
  { term: 'Split', match: ['dev', 'holdout', 'test split'], plain: 'The use a question has, chosen once. Dev questions are read, keys included, to choose an edit. Holdout questions are scored and their keys never read; they guard the keep rule. Test questions are reported, their keys never read, and never used to decide anything, so theirs is the honest number.' },
  { term: 'Run', match: ['workflow run', 'runs'], plain: 'One request, start to finish: for example "improve quality on this package". Its full name is a workflow run. It can hold several workflows, one after another.' },
  { term: 'Step', match: ['steps'], plain: 'One thing a run did: start a workflow, take a measurement, run a command. A step that stopped says why, when the run recorded a reason. “No end recorded” means the run never said the step ended: its computer was lost, or the run was cut off.' },
  { term: 'Retried', match: ['failed once'], plain: 'A command that failed and then passed when the run ran it again. It is not a stop: the run went on. A run reads as stopped only when its workflow ended stopped, or never recorded an end.' },
  { term: 'Measurement', match: ['measurements'], plain: 'One eval run (every question answered once and judged) or one replay (every workload query timed). The app names one by when it ran and which model it measured.' },
  { term: 'Try', match: ['tries', 'try 1', 'try 2'], plain: 'One of the two measurements of a check. The same model is measured twice, try 1 and try 2, so that chance can be told from a real change.' },
  { term: 'Answer', match: ['answers'], plain: 'One question answered once in one measurement, with its verdict.' },
  { term: 'Verdict', plain: 'The judge’s decision on one answer. Match is right. No match is wrong. Near match is neither: it is scored, and counts as not right. No verdict means the answer was cut off, errored, was set aside, or the question has no usable key.' },
  { term: 'Check', match: ['checks'], plain: 'Two measurements (tries) of the same model, compared. A quality number counts only from a valid check. Storage calls the tries run a and run b.' },
  { term: 'VALID, INVALID, unverified', match: ['valid', 'invalid'], plain: 'A check is INVALID when the harness failed, not the model: too many answers had no verdict, the judge doubted too many keys, or a run failed. One measurement on its own is unverified.' },
  { term: 'Flip', match: ['flips', 'flipped'], plain: 'A question that passed in one measurement of a check and failed in the other. Each flip has a class that says who fixes it: the model, the set, the harness, or nobody.' },
  { term: '95% range', match: ['range'], plain: 'Where the true pass rate plausibly lies, given how few questions were scored. Two ranges that overlap do not show a difference.' },
  { term: 'Candidate', match: ['candidates'], plain: 'One attempt to improve the target: a set of edits, measured against the model it started from.' },
  { term: 'Base', plain: 'The model a candidate started from: the published model, or the last kept candidate of the same run.' },
  { term: 'Targets of a candidate', match: ['targets'], plain: 'The dev questions a candidate is meant to fix, named before it is measured.' },
  { term: 'Keep rule', plain: 'What decides a quality candidate. It is kept only if its targets never fail on it, the evidence is strong enough, and no other question regresses. Otherwise it is rejected, or inconclusive when its targets never failed but the runs allowed could not show a fix.' },
  { term: 'Rerun', match: ['reruns'], plain: 'A measurement of only some questions, which the keep rule asked for.' },
  { term: 'Selection', match: ['focus', 'focus questions'], plain: 'The questions one measurement answers, and the rule that picked them. All is every question in the set. Focus is a candidate’s targets, every holdout question that passed both tries of the baseline check, and a fixed sample of as many dev questions that did: what the keep rule needs, and no more. Rerun is the questions the keep rule asked to rerun. When focus would be too thin to guard the keep rule, the candidate is measured on every question, and the measurement says why.' },
  { term: 'Recently asked', match: ['asked recently'], plain: 'The stored questions people asked in the 7 days before a check, found by the log samples. The quality headline is how many of those passed, on the holdout and test questions only, because no edit was chosen from them. A question counts as passed when every try that scored it passed. Each window holds different questions, so two checks are compared only by whether their ranges overlap.' },
  { term: 'Headline', match: ['too few'], plain: 'The quality number the Overview leads with. It is never a rate over fewer than 10 questions: one question right out of one is not 100%. The app uses the recently asked questions when the latest valid check scored 10 or more of them, else the test split when it has 10 or more, else every split together, and it says which and why.' },
  { term: 'Confirm check', plain: 'A check of every question with every kept edit, made before the pull request when the candidates were measured on focus questions. No question that passed both tries of the baseline check may fail on both of its tries. Its test split is the number the pull request reports.' },
  { term: 'Role', plain: 'What a measurement was for: baseline (the base model), candidate (the edited copy) or confirm (the candidate once a person published it: merged into the package, or published as a test package or a version not made latest). A confirm check of the kept edits is a candidate measurement of every question.' },
  { term: 'Workload', plain: 'The target’s queries for a latency measurement, with how often each ran.' },
  { term: 'Replay', match: ['replays'], plain: 'A latency measurement: each workload query run cold (no result cache) three times. A query’s time is the median of the three.' },
  { term: 'Typical query', match: ['typical'], plain: 'The time half of the workload’s queries finish within (the median, or p50). A query the workload runs ten times counts ten times.' },
  { term: 'Slowest 5%', match: ['p95'], plain: 'The time the slowest one in twenty queries take or exceed (the 95th percentile, or p95), counted the same way.' },
  { term: 'Noise band', match: ['band'], plain: 'The fastest to the slowest of a query’s repeats. A change smaller than the band is noise.' },
  { term: 'Stored table', match: ['served from', 'answered by'], plain: 'A table Publisher built ahead of time so a query does not have to compute its answer in the warehouse. A query not answered by one was answered by the warehouse, live.' },
  { term: 'Option', match: ['options'], plain: 'One set of tables the latency simulator scored: stored copies of sources, rollups, or both, with each query’s predicted time before and after and the time its builds take. A latency candidate writes one.' },
  { term: 'Stored copy', match: ['stored copies', 'stored source'], plain: 'A source kept as a table in storage, rebuilt on a schedule. The model does not change: the same source, dimensions and measures, read from storage instead of the warehouse. Its data is as of its last build.' },
  { term: 'Latency goal', plain: 'What an improve-latency run tries for: lower latency for each query a person runs (the typical query, the slowest 5%, the share over 1 second), with every answer unchanged. Build time is a limit it must stay within, never weighed against the time saved.' },
  { term: 'Build budget', plain: 'The most warehouse time a day’s table builds may take: one hour unless the run was told otherwise. An option over it is not chosen. Build time is a limit, never subtracted from the time the tables save.' },
  { term: 'Refresh', match: ['refreshed', 'cadence'], plain: 'One rebuild of an option’s tables. How often they are rebuilt (once a day unless the run was told otherwise) decides how old the data a query reads can be, and how much build time a day the option takes.' },
  { term: 'Bytes read', match: ['bytes'], plain: 'How much data the warehouse read to answer a query, or to build a table. It is what a warehouse that bills by data read charges for, so the app shows it beside time. A day’s bytes count each query as often as the workload runs it. “Not recorded” means the warehouse reported none for that replay; it is never shown as zero.' },
  { term: 'Build cost', plain: 'What one refresh of an option’s tables takes from the warehouse: its time and the bytes it reads. The app shows cost in time and bytes, never in money.' },
  { term: 'Log sample', plain: 'One read of the logs over a window, to find the questions people ask.' },
  { term: 'Entities found', match: ['search missed', 'search found', 'not checkable', 'recall'], plain: 'The model entities a question’s key names (a source, dimension, measure, view or join) that came back from search (get_context) to the answerer. Where the key names two alternatives, one is enough. The share is pooled: entities found out of entities needed, over every checked answer. A key that names no entity cannot be checked, and is never counted as found.' },
]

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
/** Milliseconds as "0.84 s" or "12.3 s"; null for none. */
export const secs = (ms) => (ms === null || ms === undefined ? null : `${secNumber(ms)} s`)
const secNumber = (ms) => (ms / 1000).toFixed(ms < 10000 ? 2 : 1)
/**
 * A range of times with its unit once: "5.82–7.60 s". With no low end, "up to 7.60 s"; with neither, null.
 * Every range with a unit goes through here, so a number never runs into the next word.
 */
export function secsRange(lowMs, highMs) {
  const none = (v) => v === null || v === undefined
  if (none(highMs)) return none(lowMs) ? null : `from ${secs(lowMs)}`
  if (none(lowMs)) return `up to ${secs(highMs)}`
  return lowMs === highMs ? secs(lowMs) : `${secNumber(lowMs)}–${secNumber(highMs)} s`
}
/** "0.93 s → 0.61 s"; null when either end is missing. */
export const secsChange = (beforeMs, afterMs) => (secs(beforeMs) === null || secs(afterMs) === null ? null : `${secs(beforeMs)} → ${secs(afterMs)}`)
/**
 * One query, before and with a candidate (history.malloy's query_pairs): "Slower, outside the noise: 0.68 s → 2.41 s".
 * Within the noise when the two bands (min to max over the repeats) overlap. Null when either side has no time.
 */
export function pairWords(p) {
  const change = secsChange(p.base_ms, p.candidate_ms)
  if (change === null) return null
  if (p.bands_overlap === true || p.bands_overlap === 'true') return `Within the noise: ${change}`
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
/** Why search did not deliver a need the key names (search_rows.py). */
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
  return `${what} · ${plural(n, 'entity', 'entities')} back${need ? `, ${need} the key needs` : ''}`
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
/** What an answerer read and wrote, in tokens: "1.2M read, 45k written"; null when none was recorded. */
export const tokenWords = (read, written) => (count(read) === null && count(written) === null ? null : [count(read) === null ? null : `${count(read)} read`, count(written) === null ? null : `${count(written)} written`].filter(Boolean).join(', '))
/** A fraction as "88%". */
export const pct = (x) => `${Math.round(Number(x) * 100)}%`
/** "9 of 10"; null when there is no first number. */
export const of = (v, n) => (v === null || v === undefined ? null : n === null || n === undefined ? `${v}` : `${v} of ${n}`)
/** "49% to 97%" for a stored range; "" for none. */
export const range = (low, high) => (low === null || low === undefined ? '' : `${pct(low)} to ${pct(high)}`)
/** "70 to 75 of 82" for the two runs of a check, or "70 of 82" when they agree. */
export const between = (lo, hi, n) => (lo === null || lo === undefined ? null : lo === hi ? `${lo} of ${n}` : `${lo} to ${hi} of ${n}`)
/** A verdict in words, with a mark a reader can scan for. */
export function outcomeText(outcome) {
  return { right: '✓ Right', wrong: '✗ Wrong', 'no verdict': '– No verdict', 'near match': '~ Near match, scored as not right' }[outcome] || outcome || ''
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
 * A candidate's effect, as the model decided it: measured, else predicted; null for none. A quality candidate is
 * shown over the whole set for each try: "72 → 77 and 70 → 75 of 80".
 */
export function effectText(c) {
  if (!c || !c.effect_kind) return null
  const tries = [[c.base_a, c.cand_a], [c.base_b, c.cand_b]].filter(([b, k]) => b != null && k != null)
  if (c.effect_kind === 'measured' && c.effect_from === 'candidate' && tries.length) return `${tries.map(([b, k]) => `${b} → ${k}`).join(' and ')}${c.out_of == null ? '' : ` of ${c.out_of}`}${isTrue(c.screened_on_focus) ? ' focus questions' : ''}`
  // A prediction kept in money is not shown: the app says what a change costs in time and bytes.
  if (c.effect_unit !== 'ms' && c.effect_unit !== 'questions') return null
  const f = c.effect_unit === 'ms' ? secs : (v) => v
  const t = `${of(f(c.effect_before), c.effect_before_of) ?? '?'} → ${of(f(c.effect_after), c.effect_after_of) ?? '?'}`
  if (c.effect_kind === 'predicted') return `predicted ${METRIC_WORDS[c.predicted_metric] || ''}${t}`
  if (c.effect_unit === 'ms') {
    // A replay of the published version, in the numbers the latency goal is in.
    const per = [secsChange(c.baseline_p50_ms, c.confirm_p50_ms) && `typical query ${secsChange(c.baseline_p50_ms, c.confirm_p50_ms)}`, secsChange(c.baseline_p95_ms, c.confirm_p95_ms) && `slowest 5% ${secsChange(c.baseline_p95_ms, c.confirm_p95_ms)}`].filter(Boolean)
    return `${per.length ? per.join(', ') : `${METRIC_WORDS.total_ms}${t}`} on ${c.confirm_test_package_words || 'the published version'}`
  }
  return c.effect_from === 'confirm' ? `${t} on ${c.confirm_test_package_words || 'the published version'}` : c.effect_from === 'confirm_check' ? `${t} on every question, with every kept edit` : t
}
/**
 * What an edit did to the answerer's tokens, beside its effect on answers: "tokens per answer 110 → 210 (+91%, a large
 * rise)". The model decides what is large (history_model.py's TOKEN_RISE); the keep rule never reads tokens. Null when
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
/** An edit's effect on answers, and beside it its change in tokens. */
export const effectWithTokens = (c) => [effectText(c), tokenChangeText(c)].filter(Boolean).join('; ') || null
/** What a stored prediction or replay number measures, said before it. */
export const METRIC_WORDS = { p95_ms: 'slowest 5% of queries ', p50_ms: 'typical query ', total_ms: 'every query’s time added up ' }
/** A stored boolean, which a query may return as text. */
export const isTrue = (v) => v === true || v === 'true'

// The gates R candidate went past (record.py's CANDIDATE_GATES), in words.
export const GATE_WORDS = { no_judge_check: 'no judge check of this set version', judge_mixed: 'more than 10% of answers got mixed verdicts in the judge check', max_tries: 'more than 3 candidates in one run', doubted_target: 'a target whose key the judge doubted', mixed_target: 'a target the judge check gave mixed verdicts' }
export const gateWords = (gates) => cap1(String(gates || '').split(',').filter(Boolean).map((g) => GATE_WORDS[g] || g).join('; ') || 'a gate')
/**
 * What a measurement answered, in words: "Focus: the targets of a candidate, … (17 questions)", "Every question in
 * the set (40 questions); focus was asked for and fell back: the candidate names fewer than 3 targets".
 */
export function selectionText(m) {
  if (!m) return ''
  const what = isTrue(m.confirms_kept) ? 'Every question in the set, with every kept edit: the confirm check' : cap1(m.selection_label || 'every question in the set')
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
 * question always passing. Held questions (no scored try, or a doubted key) are said last, when there are any.
 */
export function stabilityLine(t) {
  if (!t || !t.question_count) return ''
  const held = t.held_count ? `, ${t.held_count} held` : ''
  return `${t.question_count} question${t.question_count === 1 ? '' : 's'}: ${t.stable_pass_count} always pass, ${t.stable_fail_count} always fail, ${t.unstable_count} unstable${held}`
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
    } catch { /* not JSON: fall through */ }
  }
  return text.split('\n')[0].slice(0, 200)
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
  const s = (ms) => `${ms / 1000} s`
  return bins.map((b) => ({ ...b, share: total ? b.n / total : 0, label: b.lo === 0 ? `under ${s(b.hi)}` : b.hi === Infinity ? `${s(b.lo)} or more` : `${s(b.lo)} to ${s(b.hi)}` }))
}
/** Parse stored JSON text; null when it is empty or not JSON. */
export function parse(text) {
  if (text === null || text === undefined || text === '') return null
  if (typeof text !== 'string') return text
  try { return JSON.parse(text) } catch { return null }
}
/** Why a question is not scored, and what a person does about it: { why, todo }; null when it is scored. */
export function notScored(q, latest) {
  if (!q || q.key_status === 'verified') return null
  const disagreed = latest && latest.agree === false
  if (q.key_status === 'no_key') return { why: 'it has no key', todo: 'A key has to be derived for it. No workflow does that yet for a question already in the set: ask for one, or retire the question with the review-set workflow so runs stop listing it.' }
  if (q.key_status === 'invalid') return { why: 'a person rejected its key in review', todo: 'Accept the key instead with the review-set workflow (R review --accept), ask for a new key to be derived, or retire the question (R review --retire).' }
  const held = latest && (parse(latest.golden_json) || {}).repair
  if (q.key_status === 'needs_review' && held && held.held) return { why: 'the repair agent could not settle it, so the run that held it ended incomplete', todo: `Read why below${held.reason ? ` (“${held.reason}”)` : ''}. Then decide it: reword or retire it with the review-set workflow, or let an agent decide (ask your agent to run the repair agent on this question with R repair --decide; it records that it chose).` }
  if (q.key_status === 'needs_review') return { why: disagreed ? 'the two ways of deriving its answer disagreed, so no key was trusted' : 'its key was derived, and nothing has confirmed it', todo: 'Read the key below. If it is right, accept it with the review-set workflow (R review --accept); if not, reject it (R review --reject). An accepted key is scored from the next run on.' }
  return { why: disagreed ? 'the two ways of deriving its answer disagreed, so no key was trusted' : 'nobody has checked its key (it is provisional)', todo: 'A provisional key is scored only once a new revision of it is derived and verified. No workflow does that yet for a question already in the set: ask for it to be derived again, or retire the question with the review-set workflow (R review --retire) so runs stop listing it.' }
}

// ---- Did search find what each answer needed (score_retrieval.SPLIT) ----
/**
 * The four groups of scored answers, in the order a person reads them, with who acts on each. The history model
 * names each answer's group (`retrieval_group`); these are its words.
 */
export const SEARCH_GROUPS = [
  { key: 'found_right', label: 'Search found everything, answer right', who: 'Nothing to fix.' },
  { key: 'found_wrong', label: 'Search found everything, answer wrong', who: 'The answerer had what it needed and built or read the answer wrong: the last part of the work.' },
  { key: 'missed_right', label: 'Search missed something, answer right anyway', who: 'The answerer reached the data another way, or the key names more than the answer needs.' },
  { key: 'missed_wrong', label: 'Search missed something, answer wrong', who: 'A gap the model owner can fix: the model’s docs did not let search find what the question needs.' },
]
export const SEARCH_WORDS = { ...Object.fromEntries(SEARCH_GROUPS.map((g) => [g.key, g.label])), not_checkable: 'Not checkable: the key names no entity', not_scored: 'Not scored' }
/** "k of n entities found", for one answer or pooled over many. Null when nothing was needed. */
export function entitiesFound(found, needed) {
  if (!needed) return null
  return `${found ?? 0} of ${plural(needed, 'entity', 'entities')} found`
}
/**
 * What search found, retrieval first: "Search found 84% of the entities the answers needed (210 of 250, over 50
 * questions). It found every one for 41 questions; 37 of those were answered right." `p` is a retrieval_points row.
 * Null for no row.
 */
export function searchLine(p, noun = 'question') {
  const line = searchHead(p, noun)
  if (!p || !p.checked) return line
  return [line, searchRest(p, noun)].filter(Boolean).join(' ')
}
const were = (k) => (k === 1 ? 'was' : 'were')
/** The first sentence of searchLine: the share of the needed entities search found. */
export function searchHead(p, noun = 'question') {
  if (!p) return null
  const n = (k) => plural(k, noun)
  const unknown = p.not_checkable || 0
  if (!p.checked || !p.entities_needed) return `Search was not checked: ${unknown ? `for the ${n(unknown)} scored, the key names no entity or no search response was recorded.` : 'no answer was scored.'}`
  return `Search found ${pct(p.entities_found / p.entities_needed)} of the entities the answers needed (${p.entities_found} of ${p.entities_needed}, over ${n(p.checked)}).`
}
/** The rest of searchLine: the four groups as a breakdown, and what could not be checked. Empty when nothing. */
export function searchRest(p, noun = 'question') {
  const n = (k) => plural(k, noun)
  const unknown = p.not_checkable || 0
  const missed = p.missed_right + p.missed_wrong
  let line = ''
  if (p.checked) {
    line += ` It found every one for ${n(p.found)}; ${p.found_right} of those ${were(p.found_right)} answered right.`
    if (missed) line += ` For the other ${missed} it missed something; ${p.missed_right} of those ${were(p.missed_right)} right anyway.`
  }
  if (unknown) line += ` ${n(unknown)} could not be checked: the key names no entity, or a search response was not recorded.`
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
const KEPT = ['kept', 'pr_opened', 'merged', 'published', 'confirmed']
/** How many candidates ended each way, in words: "one edit rejected", "2 options proposed". */
function candidateCounts(cands) {
  const out = []
  for (const kind of ['quality', 'latency']) {
    const mine = cands.filter((c) => c.kind === kind)
    const word = kind === 'quality' ? ['edit', 'edits'] : ['option', 'options']
    const say = (n, what) => n && out.push(`${n === 1 ? 'one' : n} ${word[n === 1 ? 0 : 1]} ${what}`)
    say(mine.filter((c) => KEPT.includes(c.status)).length, 'kept')
    say(mine.filter((c) => c.status === 'predicted').length, 'proposed')
    say(mine.filter((c) => c.status === 'rejected').length, 'rejected')
    say(mine.filter((c) => c.status === 'answers_changed').length, 'refused: it changed an answer')
    say(mine.filter((c) => c.status === 'undecided').length, 'undecided: its confirm replay settled nothing')
    say(mine.filter((c) => c.status === 'inconclusive').length, 'inconclusive')
    say(mine.filter((c) => c.undecided).length, 'left undecided')
    say(mine.filter((c) => c.status === 'open' && !c.undecided).length, 'still being measured')
  }
  return out
}
const list = (x) => (Array.isArray(x) ? x : [])
/** Whether a run recorded nothing: no check, replay, candidate, log sample or simulated option. */
export const recordedNothing = (w) => !w.checks_total && !w.measurements_taken && !w.samples && !w.options_scored && !list(w.candidates).some((c) => c.candidate_id)
/** A run that ended without doing anything: it recorded nothing, is not running, and no workflow of it ended done. */
export const stoppedEarly = (w) => recordedNothing(w) && !w.steps_running && !(w.workflows_done > 0 && !list(w.kinds).some((k) => ['stopped', 'lost'].includes(k.status)))
/**
 * What a run found, in one plain sentence: "Baseline 18 to 19 of 20 right; one edit rejected.", "No change: none of
 * the 6 options scored was predicted to make a query faster.", "Stopped early: no end was recorded."
 */
export function runOutcome(w) {
  const kinds = list(w.kinds)
  const cands = list(w.candidates).filter((c) => c.candidate_id)
  const stops = kinds.filter((k) => k.status === 'stopped' || k.status === 'lost')
  if (recordedNothing(w)) {
    if (w.steps_running) return 'Still running: nothing is recorded yet.'
    if (stops.length) return stops[0].status === 'lost' ? 'Stopped early: it was cut off before it recorded anything.' : `Stopped early: ${stops[0].reason_label || 'it recorded no reason'}.`
    return w.workflows_done ? 'Finished. It recorded no measurement and tried nothing.' : 'Stopped early: it recorded nothing.'
  }
  const improved = (kind) => kinds.some((k) => k.kind === kind)
  const out = []
  const base = between(w.baseline_low, w.baseline_high, w.baseline_out_of)
  const q = between(w.quality_low, w.quality_high, w.quality_out_of)
  if (improved('improve_quality') && base) out.push(`baseline ${base} right${w.baseline_valid ? '' : ' (not a valid check)'}`)
  else if (q) out.push(`${q} right`)
  else if (w.checks_invalid) out.push('its check was not valid, so it gave no quality number')
  if (w.latency_p50_ms != null) out.push(`typical query ${secs(w.latency_p50_ms)}, slowest 5% ${secs(w.latency_p95_ms)}`)
  out.push(...candidateCounts(cands))
  if (improved('improve_quality') && !cands.some((c) => c.kind === 'quality') && (base || q)) out.push('no edit was tried')
  if (improved('improve_latency') && !cands.some((c) => c.kind === 'latency')) {
    out.push(!w.options_scored ? 'no option was scored' : !w.options_faster ? `none of the ${plural(w.options_scored, 'option')} scored was predicted to make a query faster` : `none of the ${plural(w.options_scored, 'option')} scored was chosen`)
  }
  if (w.questions_sampled && !out.length) out.push(`picked ${plural(w.questions_sampled, 'new question')} from the logs`)
  else if (w.samples && !out.length) out.push('read the logs and picked no new question')
  const changed = cands.some((c) => KEPT.includes(c.status) || c.status === 'predicted')
  const tried = improved('improve_quality') || improved('improve_latency')
  const tail = w.steps_running ? ' Still running.' : !stops.length ? '' : stops[0].status === 'lost' ? ` Then it was cut off: ${lower1(stops[0].kind_label)} never recorded an end.` : ` Then it stopped: ${stops[0].reason_label || 'it recorded no reason'}.`
  return `${tried && !changed && !w.steps_running ? 'No change: ' : ''}${cap1(out.join('; ')).replace(/^./, (x) => (tried && !changed && !w.steps_running ? x.toLowerCase() : x))}.${tail}`
}

// ---- Why a candidate was rejected, from the keep rule's evidence ----
/**
 * One sentence for a rejected candidate. `c` carries the stored reason codes (`rejected_because`, comma-joined) and
 * their words from the model (`rejected_because_words`, '; '-joined, in the same order); `st` is its evidence:
 * `targets` { n, bf, ba, cf, ca } (failures out of tries before and with it, pooled over the targets) and
 * `regressions` (questions that always passed before and failed with it), and `score` { gained, lost, net } (dev
 * questions that passed more often, less often, and the difference) when its decision stored them.
 * A code with stored evidence is said from the evidence; any other takes the model's words.
 */
export function rejectedWhy(c, st, regressed = (r) => r.question || r.qid) {
  // The rule that rejected it leads; the judge's doubt about a key is a notice beside it, said second.
  const pairs = String(c.rejected_because || '').split(',').filter(Boolean).map((code, i) => [code, String(c.rejected_because_words || '').split('; ')[i]])
  pairs.sort((x, y) => (x[0] === 'doubted_golden') - (y[0] === 'doubted_golden'))
  const codes = pairs.map((x) => x[0])
  const words = pairs.map((x) => x[1])
  const t = st?.targets
  const said = codes.map((code, i) => {
    if (code === 'score_rises' && st?.score) return `the dev questions did not pass more often with it: it gained ${st.score.gained}, lost ${st.score.lost}, net ${signed(st.score.net)}`
    if (code === 'no_regression' && st?.regressions?.length) return `${plural(st.regressions.length, 'question')} that passed every try before failed with it: ${st.regressions.map(regressed).join('; ')}`
    if (code === 'targets_fixed' && t && t.ca) {
      const its = t.n === 1 ? 'its target' : `its ${t.n} targets`
      const tries = `${t.bf} of ${t.ba} tries failed before and ${t.cf} of ${t.ca} with it`
      // Every try failed with it: nothing more a person needs here.
      if (t.cf === t.ca) return `${its} failed every try with it${t.bf === t.ba ? ', as it did before' : ''} (${t.bf} of ${t.ba} tries failed before, and ${t.cf} of ${t.ca} with it)`
      // The keep rule needs the targets to pass more often with it than before.
      if (t.cf / t.ca >= t.bf / t.ba) return `${its} passed no more often with it than before (${tries})`
    }
    return words[i] || code.replace(/_/g, ' ')
  })
  return said.length ? `Rejected: ${said.join('. Also, ')}.` : 'Rejected; no reason was recorded.'
}

const signed = (n) => (n > 0 ? `+${n}` : String(n))
// What a trigger of the keep rule asked the conductor to judge (record.EXPLAIN_TRIGGERS).
export const TRIGGER_WORDS = { movement: 'a lot of movement (it lost at least as many questions as its net)', easy_lost: 'it lost a question that passed every try before', critical_lost: 'it lost a question tagged critical', flip: 'it undid an earlier kept edit' }
/**
 * One sentence for a kept quality candidate, from its decision: `st.score` { gained, lost, net, triggers, explanation },
 * `st.lost` (the questions it lost) and `st.targets` as rejectedWhy reads them. Every lost question is named, and when
 * the keep rule asked for judgement, so are the triggers and the conductor's explanation.
 */
export function keptWhy(st, name = (r) => `“${r.question || r.qid}”`) {
  const sc = st?.score
  const t = st?.targets
  const tl = t && t.ca ? `its ${plural(t.n, 'target')} failed ${t.bf} of ${t.ba} tries before and ${t.cf} of ${t.ca} with it` : ''
  if (!sc || sc.net == null) return `Kept by the keep rule${tl ? `: ${tl}, and no other question regressed.` : '.'}`
  const lost = (st.lost || []).map(name)
  const triggers = String(sc.triggers || '').split(',').filter(Boolean).map((k) => TRIGGER_WORDS[k] || k.replace(/_/g, ' '))
  return `Kept by the keep rule: it gained ${sc.gained}, lost ${sc.lost}, net ${signed(sc.net)}${tl ? `; ${tl}` : ''}.`
    + (lost.length ? ` Lost: ${lost.join('; ')}.` : '')
    + (triggers.length ? ` The rule asked for judgement because ${triggers.join(', and ')}. The explanation: “${sc.explanation || 'none recorded'}”` : '')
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
/** Whether stored text was cut when it was stored (record.py's CUT mark). */
export const wasCut = (text) => / \[…\]$/.test(String(text || ''))

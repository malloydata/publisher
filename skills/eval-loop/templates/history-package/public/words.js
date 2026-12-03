// The app's words and number formats. No DOM here: `node --test words.test.mjs` covers it.
//
// GLOSSARY is the same list as "The words" in eval-loop/workflows/concepts.md, in the app's vocabulary.
// A word the app uses that is not here is a bug: add it, or use one that is.
export const GLOSSARY = [
  { term: 'Target', plain: 'The package being optimized. This app covers one target.' },
  { term: 'Set', plain: 'The target’s questions and their keys. Only questions whose state is selected are measured.' },
  { term: 'Question', match: ['questions'], plain: 'One thing a person might ask the model. Storage calls it a case.' },
  { term: 'Key', match: ['keys', 'golden'], plain: 'A question’s answer key, also called a golden: the value or rows that are right, or, for a question the data cannot answer, the refusal that is right. A question’s page and an answer’s page show the key, with the two queries it was derived by. Only modelers can open this app. The agent that edits the model never reads a key, and no script prints one.' },
  { term: 'Canonical query, verify query', match: ['canonical query', 'verify query', 'derivations'], plain: 'The two ways a key was derived. The canonical query computes the answer on a frozen copy of the model. The verify query computes it again another way. A key is verified on its own only when both returned the same rows.' },
  { term: 'Key status', plain: 'Verified: the key is scored. Needs review: a person must accept or reject it before it is scored. Provisional: nobody has checked it, so it is not scored. Rejected in review: a person rejected it. No key: the question has none.' },
  { term: 'Scorable', match: ['scored', 'not scored'], plain: 'A question whose key is verified. Only its answers get a verdict. A run does not answer a question that cannot be scored.' },
  { term: 'Split', match: ['dev', 'holdout', 'test split'], plain: 'The use a question has, chosen once. Dev questions are read to choose an edit. Holdout questions are scored and never read; they guard the keep rule. Test questions are reported and never used to decide anything, so theirs is the honest number.' },
  { term: 'Run', match: ['workflow run', 'runs'], plain: 'One request, start to finish: for example "improve quality on this package". Its full name is a workflow run. It can hold several workflows, one after another.' },
  { term: 'Step', match: ['steps'], plain: 'One thing a run did: start a workflow, take a measurement, run a command. A step that stopped says why, when the run recorded a reason. “No end recorded” means the run never said the step ended: its computer was lost, or the run was cut off.' },
  { term: 'Measurement', match: ['measurements'], plain: 'One eval run (every question answered once and judged) or one replay (every workload query timed). The app names one by when it ran and which model it measured.' },
  { term: 'Try', match: ['tries', 'try 1', 'try 2'], plain: 'One of the two measurements of a check. The same model is measured twice, try 1 and try 2, so that chance can be told from a real change.' },
  { term: 'Answer', match: ['answers'], plain: 'One question answered once in one measurement, with its verdict.' },
  { term: 'Verdict', plain: 'The judge’s decision on one answer. Match is right. No match is wrong. Near match is neither, and is not counted as right. No verdict means the answer was cut off, errored, was set aside, or the question has no usable key.' },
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
  { term: 'Confirm check', plain: 'A check of every question with every kept edit, made before the pull request when the candidates were measured on focus questions. No question that passed both tries of the baseline check may fail on both of its tries. Its test split is the number the pull request reports.' },
  { term: 'Role', plain: 'What a measurement was for: baseline (the base model), candidate (the edited copy) or confirm (the published version, after a candidate was merged). A confirm check of the kept edits is a candidate measurement of every question.' },
  { term: 'Workload', plain: 'The target’s queries for a latency measurement, with how often each ran.' },
  { term: 'Replay', match: ['replays'], plain: 'A latency measurement: each workload query run cold (no result cache) three times. A query’s time is the median of the three.' },
  { term: 'Typical query', match: ['typical'], plain: 'The time half of the workload’s queries finish within (the median, or p50). A query the workload runs ten times counts ten times.' },
  { term: 'Slowest 5%', match: ['p95'], plain: 'The time the slowest one in twenty queries take or exceed (the 95th percentile, or p95), counted the same way.' },
  { term: 'Noise band', match: ['band'], plain: 'The fastest to the slowest of a query’s repeats. A change smaller than the band is noise.' },
  { term: 'Stored table', match: ['served from', 'answered by'], plain: 'A table Publisher built ahead of time so a query does not have to compute its answer in the warehouse. A query not answered by one was answered by the warehouse, live.' },
  { term: 'Option', match: ['options'], plain: 'One set of tables the latency simulator scored: stored copies of sources, rollups, or both, with each query’s predicted time before and after and the time its builds take. A latency candidate writes one.' },
  { term: 'Stored copy', match: ['stored copies', 'stored source'], plain: 'A source kept as a table in Credible storage, rebuilt on a schedule. The model does not change: the same source, dimensions and measures, read from storage instead of the warehouse. Its data is as of its last build.' },
  { term: 'Build budget', plain: 'The most warehouse time a day’s table builds may take: one hour unless the run was told otherwise. An option over it is not chosen. Build time is a limit, never subtracted from the time the tables save.' },
  { term: 'Workload time', plain: 'Each query’s time multiplied by how often it runs, added up. It is not what an improve-latency run tries to lower: that is each query’s own latency (the typical query, the slowest 5%, the share over 1 second).' },
  { term: 'Log sample', plain: 'One read of the logs over a window, to find the questions people ask.' },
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
/** Seconds as "45 s", "3 min 22 s" or "1 h 4 min"; null for none. */
export function dur(s) {
  if (s === null || s === undefined || !Number.isFinite(Number(s))) return null
  const n = Math.round(Number(s))
  if (n < 60) return `${n} s`
  if (n < 3600) return `${Math.floor(n / 60)} min ${n % 60} s`
  return `${Math.floor(n / 3600)} h ${Math.floor((n % 3600) / 60)} min`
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
/** "$1.23"; null for none. */
export const usd = (v) => (v === null || v === undefined ? null : `$${Number(v).toFixed(2)}`)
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
  return { right: '✓ Right', wrong: '✗ Wrong', 'no verdict': '– No verdict', 'not counted': '~ Near match, not counted' }[outcome] || outcome || ''
}
/** n things, with the word in the singular for one: plural(1, 'run') is "1 run". */
export const plural = (n, word, many = `${word}s`) => `${n} ${n === 1 ? word : many}`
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
  const f = c.effect_unit === 'ms' ? secs : c.effect_unit === 'usd' ? (v) => (usd(v) === null ? null : `${usd(v)} a day`) : (v) => v
  const t = `${of(f(c.effect_before), c.effect_before_of) ?? '?'} → ${of(f(c.effect_after), c.effect_after_of) ?? '?'}`
  if (c.effect_kind === 'predicted') return `predicted ${t}`
  return c.effect_from === 'confirm' ? `${t} on the published version` : c.effect_from === 'confirm_check' ? `${t} on every question, with every kept edit` : t
}
/** A stored boolean, which a query may return as text. */
export const isTrue = (v) => v === true || v === 'true'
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
 * The chance of seeing a split at least this lopsided if the edit did nothing: the one-sided Fisher exact test the
 * keep rule runs (accept.py) on the targets' failures out of attempts, on the base against on the candidate.
 */
export function fisher(baseFailed, baseAttempts, candFailed, candAttempts) {
  const n = baseAttempts + candAttempts
  const fails = baseFailed + candFailed
  if (!baseAttempts || !candAttempts) return null
  const choose = (a, b) => { let r = 1; for (let i = 1; i <= b; i++) r = (r * (a - b + i)) / i; return b < 0 || b > a ? 0 : r }
  let p = 0
  for (let k = baseFailed; k <= Math.min(fails, baseAttempts); k++) p += (choose(baseAttempts, k) * choose(candAttempts, fails - k)) / choose(n, fails)
  return Math.min(1, p)
}
/** "p = 0.013", or "p < 0.001". */
export const pValue = (p) => (p === null || p === undefined ? '' : p < 0.001 ? 'p < 0.001' : `p = ${p.toFixed(p < 0.1 ? 3 : 2)}`)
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
  if (q.key_status === 'needs_review') return { why: disagreed ? 'the two ways of deriving its answer disagreed, so no key was trusted' : 'its key was derived, and nothing has confirmed it', todo: 'Read the key below. If it is right, accept it with the review-set workflow (R review --accept); if not, reject it (R review --reject). An accepted key is scored from the next run on.' }
  return { why: disagreed ? 'the two ways of deriving its answer disagreed, so no key was trusted' : 'nobody has checked its key (it is provisional)', todo: 'A provisional key is scored only once a new revision of it is derived and verified. No workflow does that yet for a question already in the set: ask for it to be derived again, or retire the question with the review-set workflow (R review --retire) so runs stop listing it.' }
}

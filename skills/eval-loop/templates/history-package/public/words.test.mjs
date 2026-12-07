// node --test words.test.mjs : the app's number formats and words. Not copied into a package.
import test from 'node:test'
import assert from 'node:assert/strict'
import { GLOSSARY, when, dur, secs, secsRange, secsChange, count, bytes, tokenWords, pct, of, range, between, plural, effectText, answerKey, outcomeText, fisher, pValue, errorText, sourceWords, queryLine, histogram, notScored, delta, selectionText, recentLine, rangesOverlap, MIN_HEADLINE, qualityHeadline, requestSummary, runOutcome, stoppedEarly, rejectedWhy, groupTries, tryWords, wasCut, withoutMoney } from './words.js'

test('times are UTC and never a raw timestamp', () => {
  assert.equal(when('2026-12-02T19:08:58.000Z'), 'Dec 2, 19:08')
  assert.equal(when(null), '')
})
test('a duration reads in the largest two units', () => {
  assert.equal(dur(45), '45 s')
  assert.equal(dur(202), '3 min 22 s')
  assert.equal(dur(3840), '1 h 4 min')
  assert.equal(dur(3600), '1 h')
  assert.equal(dur(null), null)
})
test('a missing number is null, never zero', () => {
  assert.equal(secs(null), null)
  assert.equal(count(undefined), null)
  assert.equal(bytes(null), null)
  assert.equal(tokenWords(null, undefined), null)
  assert.equal(of(null, 10), null)
  assert.equal(between(null, null, 82), null)
  assert.equal(range(null, null), '')
})
test('numbers', () => {
  assert.equal(secs(840), '0.84 s')
  assert.equal(secs(12300), '12.3 s')
  assert.equal(count(950), '950')
  assert.equal(count(45200), '45k')
  assert.equal(count(1234567), '1.2M')
  assert.equal(bytes(0), '0 bytes')
  assert.equal(bytes(12400), '12 KB')
  assert.equal(bytes(1.24e9), '1.2 GB')
  assert.equal(tokenWords(1234567, 45200), '1.2M read, 45k written')
  assert.equal(pct(0.875), '88%')
  assert.equal(range(0.49, 0.97), '49% to 97%')
  assert.equal(between(70, 75, 82), '70 to 75 of 82')
  assert.equal(between(70, 70, 82), '70 of 82')
  assert.equal(plural(1, 'run'), '1 run')
  assert.equal(plural(2, 'query', 'queries'), '2 queries')
})
test('a candidate effect says whether it was measured or predicted', () => {
  assert.equal(effectText({}), null)
  assert.equal(effectText({ effect_kind: 'measured', effect_from: 'confirm', effect_unit: 'questions', effect_before: 9, effect_before_of: 10, effect_after: 10, effect_after_of: 10 }), '9 of 10 → 10 of 10 on the published version')
  assert.equal(effectText({ effect_kind: 'predicted', effect_unit: 'ms', effect_before: 600, effect_after: 240 }), 'predicted 0.60 s → 0.24 s')
})
test('an answer key splits into its measurement and question', () => {
  assert.deepEqual(answerKey('q-w-1a|some-question|0'), { run: 'q-w-1a', qid: 'some-question', attempt: '0' })
})
test('every verdict has words', () => {
  for (const o of ['right', 'wrong', 'no verdict', 'not counted']) assert.notEqual(outcomeText(o), o)
})
test('the glossary defines each word once, in a sentence', () => {
  const terms = GLOSSARY.map((g) => g.term.toLowerCase())
  assert.equal(new Set(terms).size, terms.length)
  for (const g of GLOSSARY) assert.match(g.plain, /\.$/, g.term)
  for (const word of ['run', 'step', 'measurement', 'check', 'candidate', 'split', 'flip', 'key', 'verdict']) assert.ok(terms.some((t) => t.startsWith(word)), word)
})
test('a range of times carries its unit once, and never runs into the next word', () => {
  assert.equal(secsRange(5820, 7603), '5.82–7.60 s')
  assert.equal(secsRange(null, 7603), 'up to 7.60 s')
  assert.equal(secsRange(5820, null), 'from 5.82 s')
  assert.equal(secsRange(null, null), null)
  assert.equal(secsRange(840, 840), '0.84 s')
  assert.equal(secsRange(9000, 12300), '9.00–12.3 s')
  assert.equal(secsChange(930, 610), '0.93 s → 0.61 s')
  assert.equal(secsChange(null, 610), null)
  for (const r of [secsRange(5820, 7603), secsRange(null, 7603)]) assert.doesNotMatch(r, /\d s[a-z]/)
})
test('a quality candidate shows the whole set for each try', () => {
  const c = { effect_kind: 'measured', effect_from: 'candidate', effect_unit: 'questions', base_a: 72, cand_a: 77, base_b: 70, cand_b: 75, out_of: 80 }
  assert.equal(effectText(c), '72 → 77 and 70 → 75 of 80')
  assert.equal(delta(5), '+5')
  assert.equal(delta(-2), '−2')
  assert.equal(delta(0), 'no change')
})
test('the targets test is the keep rule’s one-sided Fisher exact test', () => {
  assert.equal(pValue(fisher(5, 8, 0, 8)), 'p = 0.013')
  assert.equal(fisher(0, 8, 0, 8), 1)
  assert.equal(fisher(0, 0, 0, 8), null)
  assert.equal(pValue(fisher(10, 10, 0, 10)), 'p < 0.001')
})
test('an error is one readable line', () => {
  assert.equal(errorText('HTTP 400: {"code":400,"message":"line 1:6 Reference to undefined object \'top_species\'"}'), "line 1:6 Reference to undefined object 'top_species'")
  assert.equal(errorText('timed out\nmore'), 'timed out')
  assert.equal(errorText(null), '')
})
test('where a question came from names no file or commit', () => {
  assert.equal(sourceWords('logs 2026-11-30..2026-12-03'), 'The logs, Nov 30, 2026 to Dec 3, 2026')
  assert.equal(sourceWords('as-received/questions.jsonl (authored with the package, commit e88fde3)'), 'Written with the package')
  assert.equal(sourceWords(null), '')
})
test('a query is named by its first line, else its source and id', () => {
  assert.equal(queryLine({ query_text: '\nrun: a -> b\n  + c', query_id: 'wl-1' }), 'run: a -> b')
  assert.equal(queryLine({ source_name: 'observations', query_id: 'wl-1' }), 'observations · wl-1')
})
test('the histogram counts each query as often as it runs, and skips a query with no time', () => {
  const h = histogram([50, 900, 950, 4000, null], [1, 1, 2, 1, 9])
  assert.equal(h[0].label, 'under 0.1 s')
  assert.deepEqual(h.map((b) => b.n), [1, 0, 3, 0, 1, 0, 0])
  assert.equal(h.at(-1).label, '30 s or more')
  assert.equal(h[2].share, 0.6)
})
test('a question that is not scored says why, and what to do', () => {
  assert.equal(notScored({ key_status: 'verified' }), null)
  assert.match(notScored({ key_status: 'provisional' }, { agree: false }).why, /disagreed/)
  assert.match(notScored({ key_status: 'needs_review' }, { agree: null }).todo, /R review --accept/)
  const held = notScored({ key_status: 'needs_review' }, { golden_json: JSON.stringify({ repair: { held: true, reason: 'two fair readings' } }) })
  assert.match(held.why, /could not settle it/)
  assert.match(held.todo, /R repair --decide/)
  assert.match(held.todo, /two fair readings/)
  assert.match(notScored({ key_status: 'no_key' }).why, /no key/)
})
test('a measurement says which questions it answered, and why focus fell back', () => {
  assert.equal(selectionText({ selection: 'all', selection_label: 'every question in the set', selection_members: 40 }), 'Every question in the set (40 questions)')
  assert.equal(selectionText({ selection: 'focus', selection_label: 'the targets of a candidate, and a guard of questions that passed the baseline', selection_members: 17 }),
    'The targets of a candidate, and a guard of questions that passed the baseline (17 questions)')
  assert.equal(selectionText({ selection: 'all', selection_label: 'every question in the set', selection_members: 40, selection_requested: 'focus', selection_reason_label: 'the candidate names fewer than 3 targets' }),
    'Every question in the set (40 questions); focus was asked for and fell back to every question, because the candidate names fewer than 3 targets')
  assert.match(selectionText({ selection: 'all', confirms_kept: 'true', selection_members: 40 }), /^Every question in the set, with every kept edit: the confirm check/)
  // An old row stored no count: no number is invented.
  assert.equal(selectionText({ selection: 'all', selection_label: 'every question in the set' }), 'Every question in the set')
})
test('the recently asked headline is null with no asks, so the app falls back to the test split', () => {
  assert.equal(recentLine({ n: 0, passed: 0 }), null)
  assert.equal(recentLine(null), null)
  assert.equal(recentLine({ n: 7, passed: 5 }), '5 of 7 recently asked questions passed')
  assert.ok(rangesOverlap({ low: 0.4, high: 0.9 }, { low: 0.8, high: 1 }))
  assert.ok(!rangesOverlap({ low: 0.1, high: 0.3 }, { low: 0.5, high: 0.9 }))
})
test('a focus candidate and a confirm check say what their effect counts', () => {
  assert.equal(effectText({ effect_kind: 'measured', effect_from: 'candidate', effect_unit: 'questions', base_a: 14, cand_a: 17, base_b: 14, cand_b: 17, out_of: 17, screened_on_focus: 'true' }), '14 → 17 and 14 → 17 of 17 focus questions')
  assert.equal(effectText({ effect_kind: 'measured', effect_from: 'confirm_check', effect_unit: 'questions', effect_before: 36, effect_before_of: 40, effect_after: 39, effect_after_of: 40 }), '36 of 40 → 39 of 40 on every question, with every kept edit')
})

test('no word or number format of the app is in dollars', async () => {
  const { readFileSync } = await import('node:fs')
  for (const f of ['words.js', 'app.js']) {
    const text = readFileSync(new URL(`./${f}`, import.meta.url), 'utf8')
    assert.doesNotMatch(text, /usd|\$\$\{|\$\d|dollar/i, f)
  }
  assert.equal(effectText({ effect_kind: 'predicted', effect_unit: 'usd', effect_before: 3, effect_after: 1 }), null)
})
test('a latency effect is said in the numbers the latency goal is in', () => {
  assert.equal(effectText({ effect_kind: 'predicted', effect_unit: 'ms', predicted_metric: 'p95_ms', effect_before: 4167, effect_after: 2100 }), 'predicted slowest 5% of queries 4.17 s → 2.10 s')
  assert.equal(effectText({ effect_kind: 'measured', effect_from: 'confirm', effect_unit: 'ms', effect_before: 9000, effect_after: 5000, baseline_p50_ms: 1082, confirm_p50_ms: 620, baseline_p95_ms: 4167, confirm_p95_ms: 2100 }),
    'typical query 1.08 s → 0.62 s, slowest 5% 4.17 s → 2.10 s on the published version')
})
test('the headline is never a rate over fewer than ten questions', () => {
  const point = (split, passed, scored, questions) => ({ workflow_run_id: 'w', check_n: 1, split, passed, scored, questions, rate: passed / scored })
  // One test question right out of one is not "100%": every split together leads, and it says why.
  const tiny = qualityHeadline([point('all', 37, 40, 20), point('dev', 18, 20, 10), point('test', 2, 2, 1)], [{ n: 0, window_asks: null }])
  assert.equal(tiny.from, 'all')
  assert.equal(tiny.n, 20)
  assert.match(tiny.why, /the test split has only 1 question that can be scored/)
  assert.match(tiny.why, /no log sample covers/)
  // The recently asked questions lead only when the check scored ten or more of them.
  assert.equal(qualityHeadline([point('all', 150, 160, 80), point('test', 30, 32, 16)], [{ n: 12, passed: 11, window_asks: 90 }]).from, 'recent')
  const few = qualityHeadline([point('all', 150, 160, 80), point('test', 30, 32, 16)], [{ n: 3, passed: 3, window_asks: 90 }])
  assert.equal(few.from, 'test')
  assert.match(few.why, /only 3 holdout or test questions/)
  // Nothing has ten: no rate at all.
  assert.equal(qualityHeadline([point('all', 7, 8, 4), point('test', 2, 2, 1)], []).from, 'few')
  assert.equal(qualityHeadline([], []).from, 'none')
  assert.equal(MIN_HEADLINE, 10)
})
test('what a run was asked is one line: the workflow, the target and its limits', () => {
  const w = { target: 'f1_racing', title: 'Sample questions from the logs, then improve quality', request: 'Run the optimize-quality workflow from optimize-agents on f1_racing (set f1_racing-opt 0.1.1, whole set of 20 per run, spending limit $40, never merge a pull request).' }
  assert.equal(requestSummary(w), 'Optimize quality on f1_racing. Limits: whole set of 20 per run; a spending limit; never merge a pull request.')
  assert.doesNotMatch(requestSummary(w), /\$/)
  assert.equal(withoutMoney('Spending limit $40: stop when reached. Never spend over $1,250.50.'), 'Spending limit [an amount of money]: stop when reached. Never spend over [an amount of money].')
  assert.equal(requestSummary({ target: 't', title: 'Measure latency', request: 'Time the workload.' }), 'Measure latency on t. It named no limit.')
  assert.equal(requestSummary({ target: 't', request: '' }), null)
})
test('what a run found is one plain sentence', () => {
  const kinds = (...ks) => ks.map(([kind, status, reason_label]) => ({ kind, kind_label: kind.replace('_', ' '), status, status_label: status, reason_label }))
  assert.equal(runOutcome({ kinds: kinds(['improve_quality', 'done']), checks_total: 2, measurements_taken: 4, baseline_low: 18, baseline_high: 19, baseline_out_of: 20, baseline_valid: 1,
    candidates: [{ candidate_id: 'c1', kind: 'quality', status: 'rejected' }] }), 'No change: baseline 18 to 19 of 20 right; one edit rejected.')
  assert.equal(runOutcome({ kinds: kinds(['improve_latency', 'done']), measurements_taken: 1, latency_p50_ms: 1082, latency_p95_ms: 4167, options_scored: 6, options_faster: 0, candidates: [] }),
    'No change: typical query 1.08 s, slowest 5% 4.17 s; none of the 6 options scored was predicted to make a query faster.')
  assert.equal(runOutcome({ kinds: kinds(['improve_latency', 'done']), measurements_taken: 1, latency_p50_ms: 1082, latency_p95_ms: 4167, options_scored: 6, options_faster: 3,
    candidates: [{ candidate_id: 'c1', kind: 'latency', status: 'predicted' }] }), 'Typical query 1.08 s, slowest 5% 4.17 s; one option proposed.')
  assert.equal(runOutcome({ kinds: kinds(['measure_quality', 'done']), checks_total: 1, measurements_taken: 2, quality_low: 70, quality_high: 75, quality_out_of: 82, candidates: [] }), '70 to 75 of 82 right.')
  // A run that ended without doing anything says so, and is one the Runs list folds away.
  const lost = { kinds: kinds(['improve_quality', 'lost']), candidates: [] }
  assert.equal(runOutcome(lost), 'Stopped early: it was cut off before it recorded anything.')
  assert.equal(runOutcome({ kinds: kinds(['improve_quality', 'lost']), checks_total: 1, baseline_low: 19, baseline_high: 19, baseline_out_of: 20, baseline_valid: 1, candidates: [] }),
    'No change: baseline 19 of 20 right; no edit was tried. Then it was cut off: improve quality never recorded an end.')
  assert.equal(stoppedEarly(lost), true)
  assert.equal(runOutcome({ kinds: kinds(['measure_quality', 'stopped', 'the logs could not be read']), candidates: [] }), 'Stopped early: the logs could not be read.')
  assert.equal(stoppedEarly({ kinds: kinds(['report', 'done']), workflows_done: 1, candidates: [] }), false)   // it rebuilt the app
  assert.equal(stoppedEarly({ kinds: kinds(['improve_quality', 'lost']), checks_total: 1, candidates: [] }), false)   // it measured first
})
test('why a candidate was rejected is said from the keep rule’s evidence', () => {
  const c = { rejected_because: 'targets_fixed', rejected_because_words: 'a target still failed on the candidate' }
  // Failed 1 of 8 before and 1 of 8 with it: the reruns showed nothing, which is not "a target still failed".
  const p = fisher(1, 8, 1, 8)
  assert.equal(rejectedWhy(c, { targets: { n: 1, bf: 1, ba: 8, cf: 1, ca: 8, p }, regressions: [] }), 'Rejected: the reruns showed no real change on its target (1 of 8 tries failed before and 1 of 8 with it, p = 0.77).')
  assert.equal(rejectedWhy(c, { targets: { n: 1, bf: 1, ba: 2, cf: 2, ca: 2, p: 1 }, regressions: [] }), 'Rejected: its target failed every try with it (1 of 2 tries failed before, and 2 of 2 with it).')
  assert.equal(rejectedWhy(c, { targets: { n: 1, bf: 2, ba: 2, cf: 2, ca: 2, p: 1 }, regressions: [] }), 'Rejected: its target failed every try with it, as it did before (2 of 2 tries failed before, and 2 of 2 with it).')
  assert.match(rejectedWhy(c, { targets: { n: 2, bf: 12, ba: 12, cf: 1, ca: 12, p: 0.0001 }, regressions: [] }), /its 2 targets failed less often with it but still failed/)
  assert.equal(rejectedWhy({ rejected_because: 'no_regression', rejected_because_words: 'a question that passed on the base failed on the candidate' }, { targets: null, regressions: [{ qid: 'q1', question: 'How many?' }] }),
    'Rejected: 1 question that passed every try before failed with it: How many?.')
  // A reason with no stored evidence takes the model's words; two reasons are both said.
  assert.equal(rejectedWhy({ rejected_because: 'targets_fixed,one_change', rejected_because_words: 'a target still failed on the candidate; something besides the model changed between the runs' }, { targets: null, regressions: [] }),
    'Rejected: a target still failed on the candidate. Also, something besides the model changed between the runs.')
  // The rule that rejected it leads; a doubted key is said after it, whatever order they were stored in.
  assert.equal(rejectedWhy({ rejected_because: 'doubted_golden,targets_fixed', rejected_because_words: 'the judge doubted a key; a target still failed on the candidate' }, { targets: null, regressions: [] }),
    'Rejected: a target still failed on the candidate. Also, the judge doubted a key.')
  assert.equal(rejectedWhy({}, null), 'Rejected; no reason was recorded.')
})
test('a try measured in parts is one measurement, with its parts inside', () => {
  const m = (run_id, check_n, side, part, parts, extra = {}) => ({ run_id, check_n, side, part, parts, ...extra })
  const rows = [m('1a-half-a', 1, 'a', 1, 2, { try_passed: 72, try_questions: 82 }), m('1b-half-a', 1, 'b', 1, 2, { try_passed: 70, try_questions: 82 }), m('1a-half-b', 1, 'a', 2, 2, { try_passed: 72, try_questions: 82 }),
    m('1b-half-b', 1, 'b', 2, 2, { try_passed: 70, try_questions: 82 }), m('rerun', null, '', null, null), m('2a', 2, 'a', null, null)]
  const g = groupTries(rows)
  assert.deepEqual(g.map((x) => (x.row ? x.row.run_id : x.parts.map((p) => p.run_id))), [['1a-half-a', '1a-half-b'], ['1b-half-a', '1b-half-b'], 'rerun', '2a'])
  assert.equal(tryWords(g[0]), '72 of 82 right, measured in 2 parts')
})
test('text cut when it was stored is told from text that was not', () => {
  assert.equal(wasCut('The answer gives 42, which […]'), true)
  assert.equal(wasCut('The answer gives 42.'), false)
})

// node --test words.test.mjs : the app's number formats and words. Not copied into a package.
import test from 'node:test'
import assert from 'node:assert/strict'
import { GLOSSARY, when, dur, secs, secsRange, secsChange, count, bytes, tokenWords, pct, of, range, between, plural, effectText, effectWithTokens, tokenChangeText, answerKey, outcomeText, changeLine, stabilityLine, errorText, sourceWords, queryLine, histogram, notScored, delta, selectionText, recentLine, rangesOverlap, MIN_HEADLINE, qualityHeadline, requestSummary, runOutcome, stoppedEarly, rejectedWhy, keptWhy, groupTries, tryWords, wasCut, withoutMoney, searchLine, searchHead, entitiesFound, SEARCH_GROUPS, SEARCH_WORDS, pairWords, CALL_ROLE, passedOver, MISS_REASON, SEARCH_MODE, targetLine, gateWords, listedOf } from './words.js'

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
  for (const o of ['right', 'wrong', 'no verdict', 'near match']) assert.notEqual(outcomeText(o), o)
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
test('a candidate’s questions are said by how they changed', () => {
  const ch = (qid, change) => ({ qid, change })
  assert.equal(changeLine([ch('q1', 'fixed'), ch('q2', 'same'), ch('q8', 'unstable'), ch('q9', 'unstable')]),
    'Same 4 questions on both. 1 fixed, 1 unchanged, 2 unstable (q8, q9), 0 regressed.')
  assert.equal(changeLine([]), '')
  assert.equal(stabilityLine({ question_count: 15, stable_pass_count: 11, stable_fail_count: 2, unstable_count: 2, held_count: 0 }),
    '15 questions: 11 always pass, 2 always fail, 2 unstable')
  assert.equal(stabilityLine({ question_count: 3, stable_pass_count: 1, stable_fail_count: 0, unstable_count: 1, held_count: 1 }),
    '3 questions: 1 always pass, 0 always fail, 1 unstable, 1 held')
  assert.equal(stabilityLine({ question_count: 0 }), '')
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
  const c = { rejected_because: 'targets_fixed', rejected_because_words: 'its targets did not pass more often with it' }
  // Failed 1 of 8 before and 1 of 8 with it: the keep rule needs the targets to pass more often.
  assert.equal(rejectedWhy(c, { targets: { n: 1, bf: 1, ba: 8, cf: 1, ca: 8 }, regressions: [] }), 'Rejected: its target passed no more often with it than before (1 of 8 tries failed before and 1 of 8 with it).')
  assert.equal(rejectedWhy(c, { targets: { n: 1, bf: 1, ba: 2, cf: 2, ca: 2 }, regressions: [] }), 'Rejected: its target failed every try with it (1 of 2 tries failed before, and 2 of 2 with it).')
  assert.equal(rejectedWhy(c, { targets: { n: 1, bf: 2, ba: 2, cf: 2, ca: 2 }, regressions: [] }), 'Rejected: its target failed every try with it, as it did before (2 of 2 tries failed before, and 2 of 2 with it).')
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

test('an edit shows its token change beside its effect, and a large rise is said', () => {
  const c = { effect_kind: 'measured', effect_from: 'candidate', base_a: 3, cand_a: 5, base_b: 3, cand_b: 4, out_of: 10,
    baseline_tokens_per_answer: 110, candidate_tokens_per_answer: 210.4, token_change: 0.9127, token_rise_large: 'true' }
  assert.equal(tokenChangeText(c), 'tokens per answer 110 → 210 (+91%, a large rise)')
  assert.equal(effectWithTokens(c), '3 → 5 and 3 → 4 of 10; tokens per answer 110 → 210 (+91%, a large rise)')
  assert.equal(tokenChangeText({ ...c, token_change: -0.1, token_rise_large: false }), 'tokens per answer 110 → 210 (-10%)')
  assert.equal(tokenChangeText({ ...c, candidate_tokens_per_answer: null }), null)
  assert.equal(effectWithTokens({ ...c, baseline_tokens_per_answer: null }), '3 → 5 and 3 → 4 of 10')
})

test('what search found leads, in the words of score_retrieval.split_line', () => {
  // The same example as score_retrieval_test.py's Split test: the two must say the same sentence.
  const p = { found_right: 37, found_wrong: 4, missed_right: 2, missed_wrong: 7, not_checkable: 0, checked: 50, found: 41, entities_needed: 250, entities_found: 210 }
  assert.equal(searchLine(p), 'Search found 84% of the entities the answers needed (210 of 250, over 50 questions). It found every one for 41 questions; 37 of those were answered right. For the other 9 it missed something; 2 of those were right anyway.')
  assert.equal(searchLine({ found_right: 1, found_wrong: 1, missed_right: 0, missed_wrong: 0, not_checkable: 0, checked: 2, found: 2, entities_needed: 3, entities_found: 3 }, 'case'),
    'Search found 100% of the entities the answers needed (3 of 3, over 2 cases). It found every one for 2 cases; 1 of those was answered right.')
  assert.ok(searchLine({ found_right: 1, found_wrong: 0, missed_right: 0, missed_wrong: 0, not_checkable: 1, checked: 1, found: 1, entities_needed: 2, entities_found: 2 })
    .endsWith('1 question could not be checked: the key names no entity, or a search response was not recorded.'))
  assert.equal(searchLine({ checked: 0, not_checkable: 1 }), 'Search was not checked: for the 1 question scored, the key names no entity or no search response was recorded.')
  assert.equal(searchLine({ checked: 0, not_checkable: 0 }), 'Search was not checked: no answer was scored.')
  assert.equal(searchLine(null), null)
  assert.equal(searchHead(p), 'Search found 84% of the entities the answers needed (210 of 250, over 50 questions).')
  assert.equal(entitiesFound(2, 3), '2 of 3 entities found')
  assert.equal(entitiesFound(1, 1), '1 of 1 entity found')
  assert.equal(entitiesFound(0, 0), null)
})
test('every group of the split has words, and the four are score_retrieval.SPLIT', () => {
  assert.ok(!SEARCH_GROUPS.some((g) => /luck/i.test(g.who)))
  assert.deepEqual(SEARCH_GROUPS.map((g) => g.key), ['found_right', 'found_wrong', 'missed_right', 'missed_wrong'])
  for (const g of SEARCH_GROUPS) assert.match(g.who, /\.$/, g.key)
  for (const k of ['not_checkable', 'not_scored']) assert.ok(SEARCH_WORDS[k], k)
})

test('a query before and with a candidate says which way it moved, and when that is noise', () => {
  assert.equal(pairWords({ base_ms: 680, candidate_ms: 2407, saved_ms: -1727, bands_overlap: false }), 'Slower, outside the noise: 0.68 s → 2.41 s')
  assert.equal(pairWords({ base_ms: 340, candidate_ms: 67, saved_ms: 273, bands_overlap: 'false' }), 'Faster, outside the noise: 0.34 s → 0.07 s')
  assert.equal(pairWords({ base_ms: 1708, candidate_ms: 3518, saved_ms: -1810, bands_overlap: true }), 'Within the noise: 1.71 s → 3.52 s')
  assert.equal(pairWords({ base_ms: null, candidate_ms: 3518 }), null)
  assert.deepEqual(Object.keys(CALL_ROLE), ['warmup', 'timed', 'other'])
})

test('a table the router passed over says its kind, its codes and the server’s sentence', () => {
  assert.equal(passedOver(JSON.stringify([{ kind: 'materialized', tableId: 't', outcome: 'skipped', reason: 'STALE' }])), 'materialized, STALE.')
  assert.equal(passedOver(JSON.stringify([{ kind: 'extract', reason: 'NOT_SERVED', code: 'served_copy', declineCode: 'served_copy_filter_comparison', detail: 'A string comparison it cannot answer.' },
    { kind: 'rollup', reason: 'MISSING_FIELD' }])), 'extract, NOT_SERVED, served_copy, served_copy_filter_comparison: A string comparison it cannot answer. rollup, MISSING_FIELD.')
  assert.equal(passedOver(''), '')
  assert.equal(passedOver('not json'), '')
  assert.equal(passedOver('{"a":1}'), '')
})

test('a search target reads as its type, its text and what came back', () => {
  assert.equal(targetLine({ target_type: 'measure', search_text: 'revenue', entities_returned: 2, required_returned: 1 }), 'measure: “revenue” · 2 entities back, 1 the key needs')
  assert.equal(targetLine({ target_type: 'dimension', search_text: 'region', entities_returned: 0, required_returned: 0 }), 'dimension: “region” · nothing came back')
  assert.equal(targetLine({ target_type: 'measure', search_text: null, entities_returned: null }), 'measure: (no text: every one of the type)')
  assert.ok(MISS_REASON.never_asked.startsWith('Never asked'))
  assert.equal(SEARCH_MODE.ranked, 'searched')
})

test('a kept candidate names what it gained and lost, and the explanation when the rule asked for one', () => {
  const t = { n: 1, bf: 5, ba: 5, cf: 0, ca: 5 }
  assert.equal(keptWhy({ targets: t, lost: [], score: { gained: 1, lost: 0, net: 1, triggers: '', explanation: '' } }),
    'Kept by the keep rule: it gained 1, lost 0, net +1; its 1 target failed 5 of 5 tries before and 0 of 5 with it.')
  assert.equal(keptWhy({ targets: null, lost: [{ qid: 'q7', question: 'What is revenue?' }], score: { gained: 40, lost: 1, net: 39, triggers: 'easy_lost,critical_lost', explanation: 'q7 was cut off twice.' } }),
    'Kept by the keep rule: it gained 40, lost 1, net +39. Lost: “What is revenue?”. The rule asked for judgement because it lost a question that passed every try before, and it lost a question tagged critical. The explanation: “q7 was cut off twice.”')
  // A decision stored before the score decided says what it can.
  assert.equal(keptWhy({ targets: t, lost: [], score: null }), 'Kept by the keep rule: its 1 target failed 5 of 5 tries before and 0 of 5 with it, and no other question regressed.')
})

test('a candidate rejected on the score says what it gained and lost', () => {
  assert.equal(rejectedWhy({ rejected_because: 'score_rises', rejected_because_words: 'x' }, { targets: null, regressions: [], score: { gained: 2, lost: 4, net: -2 } }),
    'Rejected: the dev questions did not pass more often with it: it gained 2, lost 4, net -2.')
})
test('the gates a candidate went past read as words', () => {
  assert.equal(gateWords('max_tries,doubted_target'), 'More than 3 candidates in one run; a target whose key the judge doubted')
  assert.equal(gateWords(''), 'A gate')
})
test('a list cut to its newest rows says so, with the total', () => {
  assert.equal(listedOf(500, 812, 'run'), 'Showing the newest 500 of 812 runs; the older ones are not listed.')
  assert.equal(listedOf(500, '501', 'candidate'), 'Showing the newest 500 of 501 candidates; the older ones are not listed.')
  assert.equal(listedOf(12, 12, 'run'), null)
  assert.equal(listedOf(12, null, 'run'), null)
})

// node --test words.test.mjs : the app's number formats and words. Not copied into a package.
import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { checkTries, checkLeftOut, setRules, rule, testWords, flipWords, leftOutLines } from './words.js'
// The rules the app shows, as the history model writes them (rules.json, from eval-loop/scripts/boxes/decide_rules.py).
const RULES_FILE = JSON.parse(readFileSync(new URL('./rules.json', import.meta.url), 'utf8'))
setRules(RULES_FILE)
const FW = RULES_FILE.framework
import { keptMarks, keptMarkLabel, searchOnLine, searchHeadline, searchSentence, traceTables, traceChecks, traceCheckName, keptOffAim, servedWords, traceRows, traceWhy, traceTargetTitle, cutWords, NO_TRACE, replacedWords, answersRightWords, searchSplit, searchStatusOf, editCommitWords, restsOn as restsOnOf, SEARCH_CHECK_COUNTS, SEARCH_NOT_A_LIMIT, ANSWER_SEARCH_COUNTS } from './words.js'
import { GLOSSARY, when, dur, secs, secsRange, secsChange, count, bytes, tokenWords, pct, of, range, between, plural, effectText, effectWithTokens, tokenChangeText, answerKey, outcomeText, changeLine, stabilityLine, errorText, sourceWords, queryLine, histogram, notScored, delta, selectionText, recentLine, rangesOverlap, MIN_HEADLINE, qualityHeadline, requestSummary, runOutcome, stoppedEarly, droppedWhy, keptWhy, groupTries, tryWords, wasCut, withoutMoney, searchLine, searchHead, entitiesFound, SEARCH_GROUPS, SEARCH_WORDS, pairWords, CALL_ROLE, passedOver, MISS_REASON, SEARCH_MODE, targetLine, gateWords, listedOf, trafficLine, qualityNow, latencyNow, markWords, PLANTED_MARK, overviewQualityLine, overviewLatencyLine, keptWhat, keptQualityWords, keptLatencyWords, measuredOnQuality, measuredOnLatency, whyNotTitle, missWords, qualityPointWhat, qualityPointCounts, pointTimes, RETIRED_WORDS, tableAnnotations, builtTableWords, caveatHead, isScored, repairedLine, showInTable, leadChange, refusedShort, keptAfter, keptQualityLine, keptLatencyLine, marksOn, qualityRules, latencyRules, workloadLine, cadenceWords, hoursWords, bytesKnown, noBytesNote, SOME_BYTES_NOTE, bytesCell, diffFiles, editCount, editCut, shortCommit, webUrl, undoneTitle, plantedTitle, aimedAtLine, repeatedRound, latencyPairs, unpairedReplays, exampleTarget, beforeAfter, docChange, linesOnlyIn, freshnessWords,
  SERVED_FROM, servedFromWords, queryShort, timeShares, topShareLine, moreShareLine, isTile, latencyResult, resultLine, savedWords, unchangedWords, UNCHANGED_LIVE, reasonCode, slowReasons, slowReasonLine, SLOW_REASON, firstSentence,
  DETAIL_PAGES, crumbText, backText, backFromGlossary, workloadCard, replaysCard, optionsCard, tablesCard, queriesCard, slowCard, questionsCard, scoreCard, failuresCard, candidatesCard,
  repairMarks, placeRepairs, TERMS, plainOf, storyLines, examplesLine, QUALITY_LOOP, LATENCY_LOOP, RING_HINT, ringShown, ringPhases, phaseOf, stepsWords } from './words.js'

test('the tests a check failed, and a flip class, read in the words of rules.json', () => {
  assert.equal(testWords('unscored,quick'), 'too many answers had no verdict; it is one measurement, not two')
  assert.equal(testWords(''), null)
  assert.equal(flipWords('golden_wrong'), 'the golden is wrong')
  assert.equal(flipWords(null), null)
})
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
  assert.equal(secs(840), '840 ms')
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
test('a check counts its tries over the questions it could score, and says how many it left out', () => {
  const k = { cases: 15, no_golden: 4, passed_a: 9, passed_b: 8 }
  assert.deepEqual(checkTries(k), ['9 of 11', '8 of 11'])
  assert.equal(checkLeftOut(k), '4 of its 15 questions are left out: they have no verified golden')
  assert.equal(checkLeftOut({ ...k, no_golden: 1 }), '1 of its 15 questions is left out: it has no verified golden')
  assert.equal(checkLeftOut({ ...k, no_golden: null }), null)
  assert.deepEqual(checkTries({ cases: 10, no_golden: null, passed_a: 9, passed_b: null }), ['9 of 10', '?'])
})
test('a candidate effect says whether it was measured or predicted', () => {
  assert.equal(effectText({}), null)
  assert.equal(effectText({ effect_kind: 'measured', effect_from: 'confirm', effect_unit: 'questions', effect_before: 9, effect_before_of: 10, effect_after: 10, effect_after_of: 10 }), '9 of 10 → 10 of 10 on the published version')
  assert.equal(effectText({ effect_kind: 'predicted', effect_unit: 'ms', effect_before: 600, effect_after: 240 }), 'predicted 600 ms → 240 ms')
})
test('a golden splits into its measurement and question', () => {
  assert.deepEqual(answerKey('q-w-1a|some-question|0'), { run: 'q-w-1a', qid: 'some-question', attempt: '0' })
})
test('every verdict has words', () => {
  for (const o of ['right', 'wrong', 'no verdict']) assert.notEqual(outcomeText(o), o)
  // Near match is gone as an outcome: a close answer is wrong, with a tag for how.
  assert.equal(outcomeText('near match'), 'near match')
})
test('the glossary defines each word once, in a sentence', () => {
  const terms = GLOSSARY.map((g) => g.term.toLowerCase())
  assert.equal(new Set(terms).size, terms.length)
  for (const g of GLOSSARY) assert.match(g.plain, /\.$/, g.term)
  for (const word of ['run', 'step', 'measurement', 'check', 'change', 'split', 'flip', 'right answer', 'verdict', 'holdout']) assert.ok(terms.some((t) => t.startsWith(word)), word)
  assert.ok(!terms.includes('near match'))
})
test('a range of times carries its unit once, and never runs into the next word', () => {
  assert.equal(secsRange(5820, 7603), '5.82–7.60 s')
  assert.equal(secsRange(null, 7603), 'up to 7.60 s')
  assert.equal(secsRange(5820, null), 'from 5.82 s')
  assert.equal(secsRange(null, null), null)
  assert.equal(secsRange(840, 840), '840 ms')
  assert.equal(secsRange(9000, 12300), '9.00–12.3 s')
  assert.equal(secsChange(930, 610), '930 ms → 610 ms')
  assert.equal(secsChange(null, 610), null)
  for (const r of [secsRange(5820, 7603), secsRange(null, 7603)]) assert.doesNotMatch(r, /\d s[a-z]/)
})
test('a quality candidate shows the whole set in questions right on every try', () => {
  const c = { effect_kind: 'measured', effect_from: 'candidate', effect_unit: 'questions', base_a: 72, cand_a: 77, base_b: 70, cand_b: 75, base_right_every: 68, cand_right_every: 74, out_of: 80 }
  // In questions right on every try, never one arrow a try and never an average.
  assert.equal(effectText(c), '68 → 74 of 80')
  assert.equal(delta(5), '+5')
  assert.equal(delta(-2), '−2')
  assert.equal(delta(0), 'no change')
})
test('a candidate’s questions are said by how they changed', () => {
  const ch = (qid, change) => ({ qid, change })
  assert.equal(changeLine([ch('q1', 'fixed'), ch('q2', 'same'), ch('q8', 'unstable'), ch('q9', 'unstable')]),
    'Same 4 questions on both. 1 fixed, 1 unchanged, 2 unstable (q8, q9), 0 regressed.')
  assert.equal(changeLine([]), '')
  assert.equal(stabilityLine({ question_count: 15, always_pass_count: 11, always_fail_count: 2, unstable_count: 2, held_count: 0 }),
    '15 questions: 11 always pass, 2 always fail, 2 unstable')
  assert.equal(stabilityLine({ question_count: 3, always_pass_count: 1, always_fail_count: 0, unstable_count: 1, held_count: 1 }),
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
  assert.equal(h[0].label, 'under 100 ms')
  assert.deepEqual(h.map((b) => b.n), [1, 0, 3, 0, 1, 0, 0])
  assert.equal(h.at(-1).label, '30 s or more')
  assert.equal(h[2].share, 0.6)
})
test('a question that is not scored says why, and what to do', () => {
  assert.equal(notScored({ effective_status: 'verified' }), null)
  assert.match(notScored({ effective_status: 'provisional' }, { agree: false }).why, /disagreed/)
  // Why a golden needs a review is what Key stored with it, in Golden's words from rules.json.
  const disagreed = notScored({ effective_status: 'needs_review' }, { needs_review_because: 'disagreed' })
  assert.equal(disagreed.why, 'two ways of working out the answer give different values; both are kept until someone says which is right, and why')
  assert.match(disagreed.todo, /R review --accept/)
  assert.equal(notScored({ effective_status: 'needs_review' }, { needs_review_because: 'unchecked' }).why, 'no query gave its value where it could be checked, or the agent that checked it called it wrong or could not tell (`confirmation` in its gold/ record says why)')
  const held = notScored({ effective_status: 'needs_review' }, { needs_review_because: 'held', golden_json: JSON.stringify({ repair: { reason: 'two fair readings' } }) })
  assert.equal(held.why, 'the repair agent could not settle it during a run')
  assert.match(held.todo, /R repair --decide/)
  assert.match(held.todo, /two fair readings/)
  assert.match(notScored({ effective_status: 'no_golden' }).why, /no golden/)
})
test('a measurement says which questions it answered, and why focus fell back', () => {
  assert.equal(selectionText({ selection: 'all', selection_label: 'every question in the set', selection_members: 40 }), 'Every question in the set (40 questions)')
  assert.equal(selectionText({ selection: 'focus', selection_label: 'the targets of a candidate, and a guard of questions that passed the baseline', selection_members: 17 }),
    'The targets of a candidate, and a guard of questions that passed the baseline (17 questions)')
  assert.equal(selectionText({ selection: 'all', selection_label: 'every question in the set', selection_members: 40, selection_requested: 'focus', selection_reason_label: 'the candidate names fewer than 3 targets' }),
    'Every question in the set (40 questions); focus was asked for and fell back to every question, because the candidate names fewer than 3 targets')
  assert.match(selectionText({ selection: 'all', confirms_kept: 'true', selection_members: 40 }), /^After: every question, with the kept changes/)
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
  assert.equal(effectText({ effect_kind: 'measured', effect_from: 'candidate', effect_unit: 'questions', base_a: 14, cand_a: 17, base_b: 14, cand_b: 17, base_right_every: 14, cand_right_every: 17, out_of: 17, screened_on_focus: 'true' }), '14 → 17 of 17 focus questions')
  assert.equal(effectText({ effect_kind: 'measured', effect_from: 'confirm_check', effect_unit: 'questions', effect_before: 36, effect_before_of: 40, effect_after: 39, effect_after_of: 40 }), '36 of 40 → 39 of 40 on every question, with every kept candidate')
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
  assert.equal(effectText({ effect_kind: 'measured', effect_from: 'confirm', effect_unit: 'ms', status: 'published', effect_before: 9000, effect_after: 5000, baseline_p50_ms: 1082, confirm_p50_ms: 620, baseline_p95_ms: 4167, confirm_p95_ms: 2100 }),
    'typical query 1.08 s → 620 ms, slowest 5% 4.17 s → 2.10 s on the published version')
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
  const w = { target: 'f1_racing', title: 'Sample questions from the logs, then improve quality', request: 'Run the optimize-quality workflow on f1_racing (set f1_racing-opt 0.1.1, whole set of 20 per run, spending limit $40, never merge a pull request).' }
  assert.equal(requestSummary(w), 'Optimize quality on f1_racing. Limits: whole set of 20 per run; a spending limit; never merge a pull request.')
  assert.doesNotMatch(requestSummary(w), /\$/)
  assert.equal(withoutMoney('Spending limit $40: stop when reached. Never spend over $1,250.50.'), 'Spending limit [an amount of money]: stop when reached. Never spend over [an amount of money].')
  assert.equal(requestSummary({ target: 't', title: 'Measure latency', request: 'Time the workload.' }), 'Measure latency on t. It named no limit.')
  assert.equal(requestSummary({ target: 't', request: '' }), null)
})
test('what a run found is one plain sentence', async () => {
  const kinds = (...ks) => ks.map(([kind, status, reason_label]) => ({ kind, kind_label: kind.replace('_', ' '), status, status_label: status, reason_label }))
  assert.equal(runOutcome({ kinds: kinds(['improve_quality', 'done']), checks_total: 2, measurements_taken: 4, baseline_low: 18, baseline_high: 19, baseline_right_every: 17, baseline_out_of: 20, baseline_valid: 1,
    candidates: [{ candidate_id: 'c1', kind: 'quality', status: 'dropped' }] }), 'Nothing kept: before its change: 17 of 20 right on every try (two tries: 18 and 19); one change tried, not kept.')
  // A change not kept says why, from its decision's reason; two with the same reason are one count.
  assert.equal(runOutcome({ kinds: kinds(['improve_latency', 'done']), measurements_taken: 3, latency_p50_ms: 26, latency_p95_ms: 823,
    candidates: [{ candidate_id: 'c1', kind: 'latency', status: 'dropped', reason: 'slower' }, { candidate_id: 'c2', kind: 'latency', status: 'kept' }] }),
    'Typical query 26 ms, slowest 5% 823 ms; one change kept; one change tried, not kept: a call the change could touch was slower with its tables by more than the band and the floor and its own measured noise.')
  assert.equal(runOutcome({ kinds: kinds(['improve_quality', 'done']), checks_total: 2, measurements_taken: 4, baseline_low: 18, baseline_high: 19, baseline_right_every: 17, baseline_out_of: 20, baseline_valid: 1,
    candidates: [{ candidate_id: 'c1', kind: 'quality', status: 'dropped', reason: 'score_rises' }, { candidate_id: 'c2', kind: 'quality', status: 'dropped', reason: 'score_rises' }, { candidate_id: 'c3', kind: 'quality', status: 'dropped' }] }),
    'Nothing kept: before its change: 17 of 20 right on every try (two tries: 18 and 19); 2 changes tried, not kept: the working questions did not pass more often with it: net was 0 or less; one change tried, not kept.')
  assert.equal(runOutcome({ kinds: kinds(['improve_latency', 'done']), measurements_taken: 1, latency_p50_ms: 1082, latency_p95_ms: 4167, options_scored: 6, options_faster: 0, candidates: [] }),
    'Nothing kept: typical query 1.08 s, slowest 5% 4.17 s; none of the 6 sets of tables scored was predicted to make a query faster.')
  assert.match(runOutcome({ kinds: kinds(['improve_latency', 'done']), measurements_taken: 1, latency_p50_ms: 1082, latency_p95_ms: 4167, options_scored: 6, options_faster: 0, options_unknown: 2, candidates: [] }),
    /none of the 6 sets of tables scored was predicted to make a query faster, and the time of 2 is not known\.$/)
  assert.equal(runOutcome({ kinds: kinds(['improve_latency', 'done']), measurements_taken: 1, latency_p50_ms: 1082, latency_p95_ms: 4167, options_scored: 6, options_faster: 3,
    candidates: [{ candidate_id: 'c1', kind: 'latency', status: 'predicted' }] }), 'Typical query 1.08 s, slowest 5% 4.17 s; one change proposed.')
  assert.equal(runOutcome({ kinds: kinds(['measure_quality', 'done']), checks_total: 1, measurements_taken: 2, quality_low: 70, quality_high: 75, quality_right_every: 68, quality_out_of: 82, candidates: [] }), '68 of 82 right on every try (two tries: 70 and 75).')
  // A run that ended without doing anything says so, and is one the Runs list folds away.
  const lost = { kinds: kinds(['improve_quality', 'lost']), candidates: [] }
  assert.equal(runOutcome(lost), 'Stopped early: it was cut off before it recorded anything.')
  // An error of the loop's own that nothing got past: blocked, with the error, and not one of the runs that stopped early.
  const blocked = { kinds: [{ kind: 'improve_latency', status: 'blocked', reason: 'crashed', reason_why: 'R candidate failed: TypeError: no filter.' }], candidates: [] }
  assert.equal(runOutcome(blocked), 'Blocked: R candidate failed: TypeError: no filter.')
  assert.equal(stoppedEarly(blocked), false)
  assert.equal(runOutcome({ kinds: kinds(['improve_quality', 'lost']), checks_total: 1, baseline_low: 19, baseline_high: 19, baseline_right_every: 19, baseline_out_of: 20, baseline_valid: 1, candidates: [] }),
    'Nothing kept: before its change: 19 of 20 right; no change was tried. Then it was cut off: improve quality never recorded an end.')
  assert.equal(stoppedEarly(lost), true)
  // A run its last fill counted as running is still running only until its stored deadline: past it, the step reads
  // lost (steps.malloy) and the run says so, with no other write.
  const cut = { kinds: kinds(['improve_quality', 'lost']), steps_running: 1, running_until: '2026-01-01T02:00:00Z', candidates: [] }
  assert.equal(runOutcome(cut), 'Stopped early: it was cut off before it recorded anything.')
  assert.equal(runOutcome({ ...cut, kinds: kinds(['improve_quality', 'running']), running_until: '2999-01-01T00:00:00Z' }), 'Still running: nothing is recorded yet.')
  assert.equal(runOutcome({ kinds: kinds(['measure_quality', 'stopped', 'the logs could not be read']), candidates: [] }), 'Stopped early: the logs could not be read.')
  // A quick measurement (one try, so its check is unverified) is no number over time. Live FeederWatch run: the page
  // said "Measure quality. ." with nothing between.
  const quick = { kinds: kinds(['measure_quality', 'done']), checks_total: 1, checks_unverified: 1, measurements_taken: 1, candidates: [] }
  assert.equal(runOutcome(quick), 'Its only check is unverified (one try, or part of the set), so it gives no number over time.')
  const { measuredOnce } = await import('./words.js')
  const ms = [{ kind: 'quality', check_n: 1, passed: 11, decided: 12, unsure: 0, questions: 12 }]
  assert.equal(measuredOnce(ms), 'one measurement, not a check of two tries, so no number over time: 11 of 12 right; the rate is 11 of 12 (92%)')
  assert.equal(runOutcome(quick, { quality: measuredOnce(ms) }), 'One measurement, not a check of two tries, so no number over time: 11 of 12 right; the rate is 11 of 12 (92%).')
  assert.equal(measuredOnce([{ kind: 'latency' }]), null)
  assert.equal(stoppedEarly({ kinds: kinds(['report', 'done']), workflows_done: 1, candidates: [] }), false)   // it rebuilt the app
  assert.equal(stoppedEarly({ kinds: kinds(['improve_quality', 'lost']), checks_total: 1, candidates: [] }), false)   // it measured first
})
test('why a candidate was dropped is said from its reason', () => {
  // A reason with no stored evidence takes the model's words.
  assert.equal(droppedWhy({ reason: 'one_change', reason_words: 'something besides the model changed between the runs' }, null),
    'Not kept: something besides the model changed between the runs.')
  assert.equal(droppedWhy({ reason: 'holdout_held' }, null), 'Not kept: holdout held.')
  assert.equal(droppedWhy({}, null), 'Not kept; no reason was recorded.')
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
  const c = { effect_kind: 'measured', effect_from: 'candidate', base_a: 3, cand_a: 5, base_b: 3, cand_b: 4, base_right_every: 3, cand_right_every: 4, out_of: 10,
    baseline_tokens_per_answer: 110, candidate_tokens_per_answer: 210.4, token_change: 0.9127, token_rise_large: 'true' }
  assert.equal(tokenChangeText(c), 'tokens per answer 110 → 210 (+91%, a large rise)')
  assert.equal(effectWithTokens(c), '3 → 4 of 10; tokens per answer 110 → 210 (+91%, a large rise)')
  assert.equal(tokenChangeText({ ...c, token_change: -0.1, token_rise_large: false }), 'tokens per answer 110 → 210 (-10%)')
  assert.equal(tokenChangeText({ ...c, candidate_tokens_per_answer: null }), null)
  assert.equal(effectWithTokens({ ...c, baseline_tokens_per_answer: null }), '3 → 4 of 10')
})

test('what search found leads, in the words of score_retrieval.split_line', () => {
  // The same example as score_retrieval_test.py's Split test: the two must say the same sentence.
  const p = { found_right: 37, found_wrong: 4, missed_right: 2, missed_wrong: 7, not_checkable: 0, checked: 50, found: 41, entities_needed: 250, entities_found: 210 }
  // The lead never counts fields or "things": with no sentence row it only points at the breakdown.
  assert.equal(searchLine(p), 'How the agent’s calls got each of 50 questions its fields is under the toggle. It found every one for 41 questions; 37 of those were answered right. For the other 9 it missed something; 2 of those were right anyway.')
  assert.doesNotMatch(searchLine(p), /things/)
  assert.equal(searchLine({ found_right: 1, found_wrong: 1, missed_right: 0, missed_wrong: 0, not_checkable: 0, checked: 2, found: 2, entities_needed: 3, entities_found: 3 }, 'case'),
    'How the agent’s calls got each of 2 cases its fields is under the toggle. It found every one for 2 cases; 1 of those was answered right.')
  assert.ok(searchLine({ found_right: 1, found_wrong: 0, missed_right: 0, missed_wrong: 0, not_checkable: 1, checked: 1, found: 1, entities_needed: 2, entities_found: 2 })
    .endsWith('1 question was not checked: no route is written for this model version, or no search was recorded.'))
  // A question the model has nothing to find for is named as such, apart from one whose search was not checked.
  assert.ok(searchLine({ found_right: 1, found_wrong: 0, missed_right: 0, missed_wrong: 0, not_checkable: 3, nothing_right: 1, nothing_wrong: 1, checked: 1, found: 1, entities_needed: 2, entities_found: 2 })
    .endsWith(`2 questions had no field to search for: ${JSON.parse(readFileSync(new URL('./rules.json', import.meta.url), 'utf8')).framework.answer_search.nothing_to_find.words}. 1 of them was wrong. 1 question was not checked: no route is written for this model version, or no search was recorded.`))
  // An unsure answer whose a field was never returned is one of the other ones: search does not depend on the verdict.
  assert.equal(searchLine({ found_right: 1, found_wrong: 0, found_neither: 0, missed_right: 0, missed_wrong: 0, missed_neither: 1, not_checkable: 0, checked: 2, found: 1, entities_needed: 3, entities_found: 2 }, 'case'),
    'How the agent’s calls got each of 2 cases its fields is under the toggle. It found every one for 1 case; 1 of those was answered right. For the other 1 it missed something; 0 of those were right anyway.')
  assert.equal(searchLine({ checked: 0, not_checkable: 1 }), 'What search returned could be counted for no question. 1 question was not checked: no route is written for this model version, or no search was recorded.')
  assert.equal(searchLine({ checked: 0, not_checkable: 0 }), 'Search was not checked: no answer was scored.')
  assert.equal(searchLine(null), null)
  assert.equal(searchHead(p), 'How the agent’s calls got each of 50 questions its fields is under the toggle.')
  // With the measurement's own sentence row, the lead is the one sentence, in questions.
  assert.equal(searchHead(p, 'question', { questions: 53, by_first_search: 36, on_first_source: 34, by_later_search: 6, by_listing_only: 6, never_returned: 5, no_route: 10, ranked: 'lexical' }),
    'The first search put everything a right answer reads on one source for 36 of 53 questions (34 on the first source returned). 6 more needed a second search, 6 a listing, 5 never got it. 10 questions have no field to search for. Searches were ranked by: lexical.')
  assert.equal(entitiesFound(2, 3), '2 of 3 things found')
  assert.equal(entitiesFound(1, 1), '1 of 1 thing found')
  assert.equal(entitiesFound(0, 0), null)
})
test('every group of the split has words, and the six are score_rules.SEARCH_SPLIT', () => {
  assert.ok(!SEARCH_GROUPS.some((g) => /luck/i.test(g.who)))
  assert.deepEqual(SEARCH_GROUPS.map((g) => g.key), ['found_right', 'found_wrong', 'found_neither', 'missed_right', 'missed_wrong', 'missed_neither'])
  assert.equal(SEARCH_WORDS.missed_neither, 'Neither right nor wrong, and a field was never returned')
  for (const g of SEARCH_GROUPS) assert.match(g.who, /\.$/, g.key)
  for (const k of ['not_checkable', 'not_scored']) assert.ok(SEARCH_WORDS[k], k)
})

test('a query before and with a candidate says which way it moved, and when that is noise', () => {
  assert.equal(pairWords({ base_ms: 680, candidate_ms: 2407, saved_ms: -1727, move: 'slower' }), 'Slower, outside the noise: 680 ms → 2.41 s')
  assert.equal(pairWords({ base_ms: 340, candidate_ms: 67, saved_ms: 273, move: 'faster' }), 'Faster, outside the noise: 340 ms → 67 ms')
  assert.equal(pairWords({ base_ms: 1708, candidate_ms: 3518, saved_ms: -1810, move: 'within' }), 'Within the noise: 1.71 s → 3.52 s')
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
  assert.equal(targetLine({ target_type: 'measure', search_text: 'revenue', entities_returned: 2, required_returned: 1 }), 'measure: “revenue” · 2 results back, 1 the golden needs')
  assert.equal(targetLine({ target_type: 'dimension', search_text: 'region', entities_returned: 0, required_returned: 0 }), 'dimension: “region” · nothing came back')
  assert.equal(targetLine({ target_type: 'measure', search_text: null, entities_returned: null }), 'measure: (no text: every one of the type)')
  assert.ok(MISS_REASON.never_asked.startsWith('Never asked'))
  assert.equal(SEARCH_MODE.ranked, 'searched')
})

test('a kept candidate names what it gained and lost, and the explanation when the rule asked for one', () => {
  const t = { n: 1, bf: 5, ba: 5, cf: 0, ca: 5 }
  assert.equal(keptWhy({ targets: t, lost: [], score: { gained: 1, lost: 0, net: 1, triggers: '', explanation: '' } }),
    'Kept by the keep rule: 1 question came out right more often with it and 0 less often (net +1); its 1 target was wrong in 5 of 5 tries before and 0 of 5 with it. No question got worse.')
  assert.equal(keptWhy({ targets: null, lost: [{ qid: 'q7', question: 'What is revenue?' }], score: { gained: 40, lost: 1, net: 39, triggers: 'easy_lost,critical_lost', explanation: 'q7 was cut off twice.' } }),
    'Kept by the keep rule: 40 questions came out right more often with it and 1 less often (net +39). One question got worse: “What is revenue?”. The keep rule left the call to the agent running the loop, because it lost a question that passed every try before, and it lost a question tagged critical; it kept the change. Its reasons are on the change’s page.')
  // A decision stored before the score decided says what it can.
  assert.equal(keptWhy({ targets: t, lost: [], score: null }), 'Kept by the keep rule: its 1 target was wrong in 5 of 5 tries before and 0 of 5 with it. No question got worse.')
  // audit T-11: a lost row is named, never "no other question regressed" above it.
  assert.equal(keptWhy({ targets: { n: 5, bf: 11, ba: 25, cf: 3, ca: 25 }, lost: [{ qid: 's', question: 'How many states?' }], score: null }),
    'Kept by the keep rule: its 5 targets were wrong in 11 of 25 tries before and 3 of 25 with it. One question got worse: “How many states?”.')
})

test('a candidate dropped on the score says what it gained and lost', () => {
  assert.equal(droppedWhy({ reason: 'score_rises', reason_words: 'x' }, { score: { gained: 2, lost: 4, net: -2 } }),
    'Not kept: the working questions did not pass more often with it: it gained 2, lost 4, net -2.')
})
test('the gates a candidate went past read as words', () => {
  assert.equal(gateWords('max_tries,doubted_target'), 'More than 3 candidates that cost an answer check in one workflow run; a target whose golden the judge doubted in the baseline check')
  assert.equal(gateWords(''), 'A check that asks for a reason')
})
test('a list cut to its newest rows says so, with the total', () => {
  assert.equal(listedOf(500, 812, 'run'), 'Showing the newest 500 of 812 runs; the older ones are not listed.')
  assert.equal(listedOf(500, '501', 'candidate'), 'Showing the newest 500 of 501 candidates; the older ones are not listed.')
  assert.equal(listedOf(12, 12, 'run'), null)
  assert.equal(listedOf(12, null, 'run'), null)
})

test('the glossary needs no invented word: no domain, option, selection or slice', () => {
  for (const g of GLOSSARY) {
    assert.doesNotMatch(`${g.term} ${g.plain}`, /\b(domain|option|selection|slice)s?\b/i, g.term)
    assert.ok(g.plain.split(/(?<=\.) /).length <= 3, `${g.term}: three sentences at most`)
  }
})
test('the Overview tells traffic, then quality, then latency, each in one sentence', () => {
  assert.equal(trafficLine({ queries: 18, runs: 104, sources: 3, asks: 0 }), 'People ran 18 different queries 104 times a day, on 3 sources.')
  assert.equal(trafficLine({ queries: 1, runs: 1, sources: 1, asks: 12 }), 'People ran 1 different query once a day, on 1 source, and asked 12 questions.')
  assert.equal(trafficLine({}), null)
  // Score's one line, as R prints it: the count right of all asked, the rate over decided, and what was neither.
  assert.equal(qualityNow({ answers: 22, passed: 18, scored: 20, unsure: 0, entities_needed: 50, entities_found: 42 }), '18 of 22 right; the rate is 18 of 20 (90%). Its searches and listings returned 84% of the things they needed.')
  assert.equal(qualityNow({ answers: 20, passed: 18, scored: 20, entities_needed: 0 }), '18 of 20 right; the rate is 18 of 20 (90%).')
  assert.equal(qualityNow({ scored: 0 }), null)
  assert.equal(latencyNow({ p50_ms: 840, p95_ms: 3200, share_instant: 0.78 }), 'Typical query 840 ms, slowest 5% 3.20 s; 22% of runs take over 1 second.')
  assert.equal(latencyNow({ p50_ms: null }), null)
})
test('a candidate is marked by what was tried and whether it was kept, never by a stored state name', () => {
  assert.equal(markWords({ kind: 'quality', status: 'kept' }), 'Change kept')
  assert.equal(markWords({ kind: 'quality', status: 'dropped' }), 'Change tried, not kept')
  assert.equal(markWords({ kind: 'quality', status: 'undecided', reason: 'golden_read' }), 'Change not measured: its run was voided')
  assert.equal(markWords({ kind: 'latency', status: 'kept' }), 'Faster tables kept: a stored table answered the queries it was aimed at, every answer held, a query it was aimed at got faster, and no query the change could touch got slower: each beyond the band, the floor and its own measured noise')
  assert.equal(markWords({ kind: 'latency', status: 'dropped', reason: 'rows_changed' }), 'Faster tables tried, not kept: with them a query failed or an answer changed')
  assert.equal(markWords({ kind: 'latency', status: 'dropped', reason: 'slower' }), 'Faster tables tried, not kept: a query was slower with them')
  assert.equal(PLANTED_MARK, 'Flaw planted (demo)')
  for (const [status, reason] of [['kept'], ['dropped'], ['undecided', 'golden_read'], ['undecided'], ['open'], ['dropped', 'rows_changed'], ['predicted']]) {
    for (const kind of ['quality', 'latency']) assert.doesNotMatch(markWords({ kind, status, reason }), /refused,|confirmed|void\b|rejected/i)
  }
})
test('every mark is placed, two on one point included; a planted flaw marks the first point after it', () => {
  const times = ['2026-12-09T07:00:00Z', '2026-12-09T08:00:00+00:00']
  assert.deepEqual(marksOn(times, [{ at: '2026-12-09T09:00:00Z', text: 'b' }, { at: '2026-12-09T06:00:00Z', text: 'a' }]),
    [{ index: 0, text: 'a' }, { index: 1, text: 'b' }])
  assert.deepEqual(marksOn(times, [{ at: '2026-12-09T08:40:00Z', text: 'b' }, { at: '2026-12-09T08:30:00Z', text: 'a' }]), [{ index: 1, text: 'a' }, { index: 1, text: 'b' }])
  assert.deepEqual(marksOn(times, [{ at: '2026-12-09T07:30:00Z', text: 'Flaw planted (demo)', after: true }]), [{ index: 1, text: 'Flaw planted (demo)' }])
  assert.deepEqual(marksOn([], [{ at: '2026-12-09T08:30:00Z', text: 'a' }]), [])
  assert.deepEqual(marksOn(times, [{ at: null, text: 'a' }]), [])
})
test('the trend names each point by its time, with seconds only where two share a minute', () => {
  assert.deepEqual(pointTimes(['2026-12-09T09:21:50Z', '2026-12-09T19:10:03Z', '2026-12-09T19:10:34Z']), ['Dec 9, 09:21', 'Dec 9, 19:10:03', 'Dec 9, 19:10:34'])
  assert.equal(qualityPointWhat({ role: 'baseline', label: 'published 1.0.0 · try 1 of 2' }), 'the model before any candidate, try 1 of 2')
  assert.equal(qualityPointWhat({ role: 'baseline', label: 'x' }, true), 'the planted model, before any candidate')
  assert.equal(qualityPointWhat({ role: 'candidate', label: 'try 2 of 2' }), 'with the kept candidate, try 2 of 2')
  assert.deepEqual(qualityPointCounts({ passed: 37, scored: 40, entities_needed: 60, entities_found: 52 }), ['37 of 40 answers right', 'Searches and listings returned 52 of 60 things they needed'])
})
test('the Overview says what each loop is measured on, where it is now, and what was kept', () => {
  assert.equal(measuredOnQuality({ live: 40, scorable: 40, splits: [{ split: 'dev', n: 26, scorable: 26 }, { split: 'holdout', n: 7, scorable: 7 }, { split: 'test', n: 7, scorable: 7 }] }),
    '40 questions with goldens (26 to improve on, 7 holdout, 7 test)')
  assert.equal(measuredOnQuality({ live: 41, scorable: 40, splits: [{ split: 'dev', n: 27, scorable: 26 }] }), '40 questions with goldens (26 to improve on); 1 more has no usable golden yet')
  assert.equal(measuredOnQuality({ live: 0 }), null)
  assert.equal(measuredOnLatency({ queries: 18, runs: 104, sources: 3 }), 'the 18 queries people ran, 104 times a day, on 3 sources')
  assert.equal(measuredOnLatency({ runs: 0 }), null)
  assert.equal(overviewQualityLine({ base_right_every: 33, cand_right_every: 37, out_of: 40 }), '37 of 40 answers right, up from 33.')
  assert.equal(overviewQualityLine({ base_right_every: 37, cand_right_every: 37, out_of: 40 }), '37 of 40 answers right, the same as before.')
  assert.equal(overviewQualityLine({ cand_a: null }), null)
  assert.equal(overviewLatencyLine({ baseline_p50_ms: 98, confirm_p50_ms: 11, baseline_p95_ms: 1850, confirm_p95_ms: 400 }),
    'A typical query takes 11 ms, down from 98 ms. The slowest 5%: 400 ms, down from 1.85 s.')
  assert.equal(overviewLatencyLine({ baseline_p50_ms: null }), null)
  const doc = '--- a/m.malloy\n+++ b/m.malloy\n@@ -1 +1 @@\n-    #(doc) Old words.\n+    #(doc) New words.\n'
  const tables = '--- a/m.malloy\n+++ b/m.malloy\n@@ -1 +1,3 @@\n+    #(rollup) grain=["season"]\n+#(materialize) freshness.window="24h"\n+import "base.malloy"\n'
  assert.equal(keptWhat(doc, true), 'a fix to one field’s description')
  assert.equal(keptWhat(doc), 'a change to one field’s description')
  assert.equal(keptWhat(tables), 'two summary tables')
  assert.equal(keptWhat('--- a/m\n+++ b/m\n@@ -1 +1 @@\n-a\n+b\n'), 'a change of 2 lines to the model')
  assert.equal(keptQualityWords({ diff: doc, undoes: 'p' }, { kind: 'planted' }), 'A fix to one field’s description. (The flaw was planted for the demo.)')
  assert.equal(keptQualityWords({ diff: doc }, null), 'A change to one field’s description.')
  assert.equal(keptQualityWords(null), null)
  assert.equal(keptLatencyWords({ diff: tables }), 'Two summary tables. Every answer stayed the same.')
})
test('a missed question says what went wrong, who owns the fix, and whether the loop can act on it', () => {
  assert.equal(whyNotTitle(40), 'Why not all right')
  const slip = missWords({ split: 'holdout', judge_reason: 'The answer filtered on the wrong season. It dropped 32,000 checklists.', doubted: false })
  assert.deepEqual(slip, { split: 'holdout', what: 'The answer filtered on the wrong season.', owner: 'The agent’s judgement', act: 'No: holdout questions are never targeted, by design.', cause: '' })
  // Why, as Diagnose found it: the failure group in the framework's words, each once; "none" is no group.
  assert.equal(missWords({ split: 'dev', judge_reason: 'x.' }, [{ owner: 'model', failure_group: 'X7' }, { owner: 'model', failure_group: 'X7' }, { owner: 'agent-skill', failure_group: 'none' }]).cause, `${FW.failure_groups.X7}.`)
  // The sentence that says what differs, not the one that says what matched; "golden" is said as "key".
  assert.equal(missWords({ split: 'dev', judge_reason: 'The five species match the golden. The counts do not: 154,160 against the golden’s 150,231.' }).what,
    'The counts do not: 154,160 against the right answer’s 150,231.')
  const key = missWords({ split: 'dev', judge_reason: 'Close. 2.6% off.', doubted: true }, [{ owner: 'model' }])
  assert.equal(key.owner, 'The right answer (suspect)')
  assert.equal(key.act, 'Not until a person checks its right answer.')
  const docs = missWords({ split: 'dev', judge_reason: '' , outcome: 'wrong' }, [{ owner: 'model' }])
  assert.deepEqual([docs.owner, docs.act, docs.what], ['The model’s docs', 'Yes: a change to the model can aim at it.', 'The judge marked it wrong and gave no reason.'])
  assert.equal(missWords({ split: 'test', judge_reason: 'x.' }).act, 'No: test questions are never targeted, by design.')
  // A package-skill finding is fixed in the model's repository, as Diagnose says: never "not by a change to the model".
  const guide = missWords({ split: 'dev', judge_reason: 'x.' }, [{ owner: 'package-skill' }])
  assert.deepEqual([guide.owner, guide.act], ['The package’s guide', 'Yes: a change to the guide the package ships, in the model’s repository, can aim at it.'])
})
// The source of app.js or words.js, less the RETIRED_WORDS list itself: that list names every retired word, and is the
// only place one may appear. Taking out its text, not every string equal to an entry, leaves a retired word used
// anywhere else to be found.
const withoutRetiredList = (src) => {
  const out = src.replace(/export const RETIRED_WORDS = \[[\s\S]*?\]\]\n/, '')
  assert.ok(!/export const RETIRED_WORDS/.test(out), 'the RETIRED_WORDS list was not found whole')
  return out
}
// One word per idea: every string the app shows says "change" and "run", never a retired synonym.
test('no string the app shows uses a retired word', async () => {
  const { readFileSync } = await import('node:fs')
  const strings = (src) => {
    const out = []
    // String literals, comments skipped: '…', "…" and `…` (a template's ${} parts included, which is harmless here).
    const code = src.replace(/\/\*[\s\S]*?\*\//g, '').replace(/(^|[^:'"`\\])\/\/.*$/gm, '$1')
    for (const m of code.matchAll(/'((?:[^'\\\n]|\\.)*)'|"((?:[^"\\\n]|\\.)*)"|`((?:[^`\\]|\\.)*)`/g)) out.push(m[1] ?? m[2] ?? m[3])
    return out
  }
  for (const file of ['app.js', 'words.js', 'guide.js']) {
    const shown = strings(withoutRetiredList(readFileSync(new URL(file, import.meta.url), 'utf8')))
    for (const [word, use] of RETIRED_WORDS) {
      const hit = shown.find((t) => t.toLowerCase().includes(word))
      assert.equal(hit, undefined, `${file} shows "${word}"; say "${use}" instead: ${hit}`)
    }
  }
})
// "Confirm" read like an approval step; the app calls that measurement After. A data value ('confirm', 'confirmed',
// confirm_run_id) is a word of the rows, never shown: only prose, a string with a space, is checked.
test('no string the app shows says confirm', async () => {
  const { readFileSync } = await import('node:fs')
  for (const file of ['app.js', 'words.js', 'guide.js']) {
    const code = withoutRetiredList(readFileSync(new URL(file, import.meta.url), 'utf8')).replace(/\/\*[\s\S]*?\*\//g, '').replace(/(^|[^:'"`\\])\/\/.*$/gm, '$1')
    const shown = [...code.matchAll(/'((?:[^'\\\n]|\\.)*)'|`((?:[^`\\]|\\.)*)`/g)].map((m) => (m[1] ?? m[2]).replace(/\$\{[^}]*\}/g, ''))
    const hit = shown.find((t) => / /.test(t) && /confirm/i.test(t))
    assert.equal(hit, undefined, `${file} shows "${hit}"; say After (the measurement) or "kept, built and checked" (the status)`)
  }
})
// A candidate's status is said the way its mark on a chart says it: "tried, not kept", "not measured: the run was
// voided", "kept". Never a stored state's name ("Rejected", "Void", "Refused"): not in the app's own strings, and not
// in the labels the model reads from record_schema.STATUS_LABEL or writes into a run's timeline.
test('a candidate status never reads Rejected, Void or Refused', async () => {
  const { readFileSync } = await import('node:fs')
  const banned = /\b(rejected|void|refused)\b/i
  const read = (rel) => readFileSync(new URL(rel, import.meta.url), 'utf8')
  // record_schema.STATUS_LABEL: the label of every step and candidate status.
  const block = read('../../../scripts/record_schema.py').match(/^STATUS_LABEL = \{([\s\S]*?)\}$/m)?.[1]
  assert.ok(block, 'record_schema.py has a STATUS_LABEL')
  const labels = [...block.matchAll(/"([a-z_]+)": "([^"]*)"/g)].map((m) => [m[1], m[2]])
  assert.ok(labels.length > 10)
  for (const [code, label] of labels) assert.doesNotMatch(label, banned, `STATUS_LABEL["${code}"] = "${label}"`)
  // A decision's three results, in Decide's words (decide_rules.OUTCOME_WORDS), which STATUS_LABEL takes whole.
  assert.match(block, /\*\*decide_rules\.OUTCOME_WORDS/)
  const outcomes = read('../../../scripts/boxes/decide_rules.py').match(/^OUTCOME_WORDS = (\{.*\})$/m)?.[1]
  assert.equal(outcomes, '{"kept": "kept", "dropped": "tried, not kept", "undecided": "undecided"}')
  // The run timeline (words.js candidateEventLabel): "Quality change 1 tried, not kept".
  const timeline = read('words.js').match(/^function candidateEventLabel\(e\) \{[\s\S]*?^\}$/m)?.[0]
  assert.ok(timeline, 'words.js writes a candidate line into the run timeline')
  for (const m of timeline.replace(/\/\/.*$/gm, '').matchAll(/'([^']*)'|`([^`]*)`/g)) assert.doesNotMatch(m[1] ?? m[2], banned, `timeline: ${m[1] ?? m[2]}`)
  // The app's own words: a word shown, capitalised, as a status or the start of a sentence.
  for (const file of ['app.js', 'words.js', 'guide.js']) {
    const shown = [...read(file).replace(/\/\/.*$/gm, '').matchAll(/'([^'\n]*)'|`([^`]*)`/g)].map((m) => m[1] ?? m[2])
    const hit = shown.find((t) => /\b(Rejected|Void|Voided|Refused)\b/.test(t))
    assert.equal(hit, undefined, `${file} shows "${hit}"`)
  }
  assert.equal(markWords({ kind: 'quality', status: 'dropped' }), 'Change tried, not kept')
  assert.equal(markWords({ kind: 'quality', status: 'undecided', reason: 'golden_read' }), 'Change not measured: its run was voided')
})
test('a latency candidate is read with the noise allowance its replay recorded, else the defaults', async () => {
  const { movedBy, latencyRules } = await import('./words.js')
  assert.equal(movedBy(200, 250), 'slower')                                          // the defaults: 20% and 30 ms
  assert.equal(movedBy(100, 125), 'same')                                            // 25 ms: under the 30 ms floor
  assert.equal(movedBy(100, 125, { latency_band: 0.3, min_delta_ms: 10 }), 'same')   // inside this replay's 30%
  assert.equal(movedBy(100, 160, { latency_band: '0.3', min_delta_ms: '80' }), 'same') // under its 80 ms floor
  assert.equal(movedBy(200, 250, { latency_band: null, min_delta_ms: '' }), 'slower') // a row with none: the defaults
  assert.equal(movedBy(0, 5000), 'slower')                                           // from 0 ms the floor decides alone
  assert.match(latencyRules(null, [], { latency_band: 0.3, min_delta_ms: 50 })[2], /slower by more than 30% and 50 ms/)
})
test('a search hit matched no target by its stored flag', async () => {
  const { hitUnmatched } = await import('./words.js')
  assert.equal(hitUnmatched({ target_index: 2, matched: 'false' }), true)
  assert.equal(hitUnmatched({ target_index: 0, matched: true }), false)
  assert.equal(hitUnmatched({ target_index: 1, matched: 'true' }), false)
})
test('a voided measurement says why it does not count, and who set it aside', async () => {
  const { voidedWords } = await import('./words.js')
  assert.equal(voidedWords({ voided: 'true', void_why: 'ran on the wrong model', voided_by: 'james' }),
    'This measurement does not count: ran on the wrong model (set aside by james). It is left out of every number, chart and latest measurement.')
  assert.equal(voidedWords({ voided: false }), null)
})
test('the rules are read from the recorded run, and a value not recorded is left out', () => {
  const rules = latencyRules({ slow_query_ms: 1000, max_build_ms_per_day: 3600000, refreshes_per_day: 1 }, [{ freshness_hours: 24, tail_ms: 1000 }, { freshness_hours: 24, tail_ms: 1000 }])
  assert.deepEqual(rules, [
    'Goal: lower the share of runs over 1 second, then the slowest 5% (p95), then the typical query (p50), in that order.',
    'Answers must not change: a change is not kept when any query returns other rows, fails, goes missing, or is cut off so its rows cannot be checked.',
    'Slower queries: a change is not kept when any one query it could touch gets slower by more than 20% and 30 ms and, for a query answered live, its own measured noise. A query answered live whose SQL did not change cannot have been touched: its move is the machine’s noise.',
    'Faster queries: a change is kept only when a query it was aimed at gets faster by more than 20% and 30 ms and its own measured noise, and every query it was aimed at was measured in both replays. With no query named, the typical query the change could touch must. With the same answers and nothing measurably faster it is undecided, not kept.',
    'Build budget: at most 1 hour of table builds a day.',
    'Freshness: tables refresh once a day, so data is at most 24 hours old.',
    'Each source’s target: its slowest 5% of runs under 1 second.',
    'Priority: queries that run more often are fixed first.'])
  const bare = latencyRules(null, [])
  assert.equal(bare.length, 5)
  assert.ok(!bare.some((r) => /budget|Freshness|target/.test(r)))
  assert.match(latencyRules({ max_build_ms_per_day: 7200000, refreshes_per_day: 24 }, [{ tail_ms: 1000 }, { tail_ms: 2000 }]).join(' '), /2 hours.*every hour.*its own target/)
  assert.equal(cadenceWords(null), null)
  assert.equal(hoursWords(2700000), '45 min 0 s')
  assert.equal(workloadLine({ queries: 18, runs: 104 }), '18 different queries, 104 runs a day. Each is timed 3 times, cold (no result cache).')
  assert.equal(workloadLine({ queries: 0 }), null)
  const q = qualityRules({ live: 12, scorable: 10, splits: [{ split: 'dev', n: 6 }, { split: 'holdout', n: 3 }, { split: 'test', n: 3 }] })
  assert.equal(q[0], 'Questions: 12 questions, 10 with a right answer that can be scored. Each right answer says who settles it. Where the data does, it is worked out two ways from the raw data, and the two must agree. Where a definition or a figure a person gave does, its page names that source, and the raw data only checks it.')
  assert.equal(q[1], '6 working questions are read, with their right answers, to choose a change. 3 holdout questions are never read while choosing a change: they check that a change helps beyond the questions it studied. 3 test questions are never used to decide, so theirs is the honest number.')
  assert.equal(q.at(-1), 'A rate is never shown over fewer than 10 questions.')
})
test('bytes read are shown only where the database reported them', () => {
  // A database that reports none (DuckDB never does): the columns go, and one line says why.
  assert.equal(bytesKnown([null, '', undefined]), 'none')
  assert.equal(bytesKnown([]), 'none')
  assert.equal(bytesKnown([0, 12400]), 'all')
  assert.equal(bytesKnown([12400, null]), 'some')
  assert.equal(noBytesNote(), 'This database doesn’t report how much data a query reads, so cost here is time only.')
  assert.equal(noBytesNote('DuckDB'), 'DuckDB doesn’t report how much data a query reads, so cost here is time only.')
  // Some rows with and some without: a dash, and one note under the table.
  assert.equal(bytesCell(null), '–')
  assert.equal(bytesCell(0), '0 bytes')
  assert.match(SOME_BYTES_NOTE, /dash/)
  // No page repeats "not reported" on every row.
  return import('node:fs').then(({ readFileSync }) => assert.doesNotMatch(readFileSync(new URL('./app.js', import.meta.url), 'utf8'), /not reported|NO_BYTES/))
})
test('the pages are Overview, Quality, Latency and Runs, and the old addresses still open', async () => {
  const { readFileSync } = await import('node:fs')
  const app = readFileSync(new URL('./app.js', import.meta.url), 'utf8')
  const tabs = [...app.matchAll(/page\('(\w+)', '[^']+', \w+(?:, \{([^}]*)\})?\)/g)].filter((m) => !/hidden|entity/.test(m[2] || '')).map((m) => m[1])
  assert.deepEqual(tabs, ['overview', 'quality', 'latency', 'runs'])
  for (const old of ['set', 'questions', 'use', 'domains', 'runs', 'candidates', 'glossary', 'run', 'candidate', 'question']) assert.match(app, new RegExp(`page\\('${old}'`), old)
  // One word for a local run.
  assert.doesNotMatch(app, /'Local'/)
})

test('a confirm says which baseline it is compared with', async () => {
  const { baselineLine } = await import('./words.js')
  assert.equal(baselineLine('same_run'), 'Compared with the model without it, replayed on the same server, in the same run.')
  assert.equal(baselineLine('beside'), baselineLine('same_run'))
  assert.match(baselineLine(null), /^Compared with an earlier replay of the model without it, from another server session\./)
})

test('a refused confirm names each query that failed or changed, and nothing else', async () => {
  const { refusalLines } = await import('./words.js')
  const err = 'HTTP 403: {"code":403,"message":"Access denied for source \\"observations\\""}'
  assert.deepEqual(refusalLines([
    { query_text: 'run: observations -> {\n  group_by: a }', candidate_error: err, base_ms: 40 },
    { query_text: 'run: sites -> x', base_ms: 30, candidate_ms: 10, same_rows: false },
    { query_text: 'run: ok -> y', base_ms: 30, candidate_ms: 10, same_rows: true },
    { query_text: 'run: both -> z', candidate_error: err, base_error: err },
  ]), [
    '“run: observations -> { group_by: a }” ran on the base and failed with the new tables: Access denied for source "observations"',
    '“run: sites -> x” returned different rows with the new tables.',
  ])
})

test('an error cut short mid-JSON still reads as its message', () => {
  assert.equal(errorText('HTTP 403: {"code":403,"message":"Access denied for source \\"observations\\": a where: it inh'),
    'Access denied for source "observations": a where: it inh…')
})

test('a run caveat reads as its first sentence, and a long one is cut', () => {
  assert.equal(caveatHead(null), null)
  assert.equal(caveatHead(''), null)
  assert.equal(caveatHead('Planted for a demo. More detail here.'), 'Planted for a demo.')
  assert.equal(caveatHead('No full stop at all'), 'No full stop at all')
  assert.equal(caveatHead('version 0.22.2 was used. Then more.'), 'version 0.22.2 was used.')
  const long = caveatHead(`${'word '.repeat(40)}end.`)
  assert.ok(long.length <= 90 && long.endsWith('…'))
})

test('a golden an agent repaired is scored, and the line says a person still reviews it', () => {
  assert.equal(isScored({ effective_status: 'verified' }), true)
  assert.equal(isScored({ effective_status: 'repaired' }), true)
  assert.equal(isScored({ effective_status: 'needs_review' }), false)
  assert.equal(isScored(null), false)
  assert.equal(notScored({ effective_status: 'repaired' }), null)
  assert.equal(repairedLine(0), null)
  assert.equal(repairedLine(1), '1 question’s right answer was corrected by an agent during a run. Its answers are scored, and count in the numbers here. A person still reviews the correction, in the run’s pull request; until then, the run’s check also prints each number without it.')
  assert.match(repairedLine(2), /^2 questions’ right answers were corrected by an agent during a run\. Their answers are scored.*without them\.$/)
})

test('"Show them" presses the chip of the named table and scrolls to that table, not to the top', () => {
  const did = []
  const block = { scrollIntoView: (o) => did.push(['scroll', 'block', o.block]) }
  const chip = (key) => ({ click: () => did.push(['click', key]) })
  const bar = (table, keys) => ({ dataset: { table }, closest: () => block, querySelector: (sel) => { const k = sel.match(/data-key="([^"]+)"/)[1]; return keys.includes(k) ? chip(k) : null } })
  const root = { querySelectorAll: () => [bar('Every candidate', ['undecided']), bar('Every question and its golden', ['all', 'unusable'])] }
  assert.equal(showInTable(root, 'Every question and its golden', 'unusable'), true)
  assert.deepEqual(did, [['click', 'unusable'], ['scroll', 'block', 'start']])
  assert.equal(showInTable(root, 'No such table', 'unusable'), false)
})

test('the Latency page leads with the newest confirmed change, and a refused one never shows its error in a list', () => {
  const refused = { kind: 'latency', candidate_id: 'w2_c1', status: 'dropped', reason: 'rows_changed', last_event_at: '2026-12-09T16:10:00Z' }
  const confirmed = { kind: 'latency', candidate_id: 'w3_c1', status: 'kept', last_event_at: '2026-12-09T19:10:00Z' }
  const newerTry = { kind: 'latency', candidate_id: 'w4_c1', status: 'predicted', last_event_at: '2026-12-09T20:00:00Z' }
  const edit = { kind: 'quality', candidate_id: 'q_c1', status: 'kept', last_event_at: '2026-12-09T21:00:00Z' }
  assert.equal(leadChange([refused, confirmed, newerTry, edit]).candidate_id, 'w3_c1')
  assert.equal(leadChange([refused, newerTry]).candidate_id, 'w4_c1')
  assert.equal(leadChange([edit]), null)
  assert.equal(refusedShort(0), null)
  assert.equal(refusedShort(1), 'Not kept: one query broke once its tables existed. Open it for the error.')
  assert.equal(refusedShort(2), 'Not kept: 2 queries broke once its tables existed. Open it for the error.')
})

test('a kept or confirmed change leads the headline only when it came after the newest measurement', () => {
  const q = { kind: 'quality', candidate_id: 'w_c2', title: 'Candidate 2', status: 'kept', last_event_at: '2026-12-09T19:46:36Z', base_a: 35, base_b: 33, cand_a: 37, cand_b: 37, base_right_every: 33, cand_right_every: 37, out_of: 40 }
  const rejected = { ...q, candidate_id: 'w_c1', status: 'dropped', last_event_at: '2026-12-09T19:50:00Z' }
  assert.equal(keptAfter([q, rejected], 'quality', '2026-12-09T19:16:03Z'), q)
  assert.equal(keptAfter([q], 'quality', '2026-12-09T20:00:00Z'), null)
  assert.equal(keptQualityLine(q), 'Kept Candidate 2: 33 of 40 answers right before it, 37 of 40 with it (right on every try).')
  assert.equal(keptQualityLine({ ...q, cand_right_every: null }), null)
  const l = { kind: 'latency', candidate_id: 'w_l1', title: 'Candidate 1', status: 'kept', last_event_at: '2026-12-09T19:10:09Z', baseline_p50_ms: 98, baseline_p95_ms: 1849, confirm_p50_ms: 11, confirm_p95_ms: 400, baseline_basis: 'beside' }
  assert.equal(keptAfter([l], 'latency', '2026-12-09T19:05:00Z'), l)
  assert.equal(keptLatencyLine(l), 'Kept: Candidate 1, built and checked: typical query 98 ms → 11 ms, slowest 5% 1.85 s → 400 ms, each against a replay without it on the same server.')
  assert.equal(keptLatencyLine({ ...l, confirm_p50_ms: null }), null)
  // A fallback baseline (the candidate's earlier one) is never said to be on the same server.
  assert.equal(keptLatencyLine({ ...l, baseline_basis: null }), 'Kept: Candidate 1, built and checked: typical query 98 ms → 11 ms, slowest 5% 1.85 s → 400 ms, each against an earlier replay without it, from another server session.')
})

test('a diff is files of lines: added, removed, unchanged and part headers, as text', () => {
  const diff = [
    'diff --git a/feederwatch/observations.malloy b/feederwatch/observations.malloy',
    'index 6c636a2..7fb4dfb 100644',
    '--- a/feederwatch/observations.malloy',
    '+++ b/feederwatch/observations.malloy',
    '@@ -1,3 +1,3 @@ source: observations',
    ' keep this',
    '--- a SQL comment removed',
    '+<script>alert(1)</script>',
    ' and this',
    'diff --git a/feederwatch/new.malloy b/feederwatch/new.malloy',
    'new file mode 100644',
    '--- /dev/null',
    '+++ b/feederwatch/new.malloy',
    '@@ -0,0 +1 @@',
    '+source: n is t',
    '\\ No newline at end of file',
    '',
  ].join('\n')
  const [a, b] = diffFiles(diff)
  assert.equal(a.path, 'feederwatch/observations.malloy')
  assert.deepEqual([a.added, a.removed], [1, 1])
  assert.deepEqual(a.lines.map((l) => l.kind), ['hunk', 'same', 'del', 'add', 'same'])
  // A removed line that starts with "--" is a removed line, not a header; markup stays text.
  assert.equal(a.lines[2].text, '--- a SQL comment removed')
  assert.equal(a.lines[3].text, '+<script>alert(1)</script>')
  assert.equal(b.path, 'feederwatch/new.malloy')
  assert.deepEqual(b.lines.map((l) => l.kind), ['hunk', 'hunk', 'add', 'hunk'])
  assert.equal(b.lines[0].text, 'A new file.')
  assert.deepEqual(diffFiles(''), [])
  assert.deepEqual(diffFiles(null), [])
})
test('a change is counted whole, and a cut one says so', () => {
  assert.equal(editCount({ files: 'a.malloy', added: 1, removed: 1 }), '1 file: 1 line added, 1 removed.')
  assert.equal(editCount({ files: 'a.malloy,b.malloy', added: '5', removed: '0' }), '2 files: 5 lines added, 0 removed.')
  assert.equal(editCount({ files: '' }), 'It changed none of the model’s files.')
  assert.equal(editCut({ truncated: 'false', diff: 'x' }), null)
  assert.equal(editCut({ truncated: 'true', diff: 'x'.repeat(200000) }), 'The diff is too long to keep whole. Only its first 200 KB are shown; the counts above are for all of it.')
  assert.equal(shortCommit('53841d8a1b2c'), '53841d8')
  assert.equal(shortCommit(null), null)
})
test('only a web address becomes a link', () => {
  assert.equal(webUrl('https://github.com/o/r/pull/7'), 'https://github.com/o/r/pull/7')
  assert.equal(webUrl('javascript:alert(1)'), null)
  assert.equal(webUrl(''), null)
})
test('the change a candidate undoes is named, and a planted one says so', () => {
  assert.equal(undoneTitle({ kind: 'planted' }), 'The flaw this undoes (planted for the demo)')
  assert.equal(undoneTitle({ kind: 'candidate' }), 'The candidate this undoes')
  assert.equal(plantedTitle, 'The flaw planted for the demo')
})
test('a round says the aimed-at questions the same way before and after, and whether that is better', () => {
  const r1 = { base_failed: 9, base_attempts: 10, candidate_failed: 0, candidate_attempts: 10 }
  assert.equal(aimedAtLine(r1), 'Wrong in 9 of 10 tries without the candidate, wrong in 0 of 10 with it. Better.')
  assert.equal(aimedAtLine({ base_failed: 1, base_attempts: 5, candidate_failed: 2, candidate_attempts: 5 }), 'Wrong in 1 of 5 tries without the candidate, wrong in 2 of 5 with it. Worse.')
  assert.equal(aimedAtLine({ base_failed: 2, base_attempts: 4, candidate_failed: 5, candidate_attempts: 10 }), 'Wrong in 2 of 4 tries without the candidate, wrong in 5 of 10 with it. No better.')
  assert.equal(aimedAtLine({ base_failed: 0, base_attempts: 0, candidate_failed: 0, candidate_attempts: 4 }), 'Not tried on both sides yet.')
  // The recorded run's candidate 2: round 3 reran two other questions, so its counts are round 2's.
  assert.equal(repeatedRound({ ...r1 }, r1), 'The same as the round before: this round tried other questions again, not these, and decided again.')
  assert.equal(repeatedRound(r1, { ...r1, candidate_attempts: 4 }), null)
  assert.equal(repeatedRound(r1, undefined), null)
})

test('a built table is said in words, matched to the annotation in the diff, and a value not recorded says so', () => {
  const diff = ['diff --git a/fw/feederwatch.malloy b/fw/feederwatch.malloy', '--- a/fw/feederwatch.malloy', '+++ b/fw/feederwatch.malloy', '@@ -28,10 +28,12 @@ source: observations is observations_base extend {',
    '   join_one: sites on LOC_ID = sites.loc_id', '   measure:',
    '+    #(rollup) grain=["season", "species.species_level_code", "state_province"] freshness.window="24h"',
    '     #(doc) Species richness: the number of distinct full species reported.', '     species_richness is count(species.species_level_code)', ' }',
    '+#(materialize) freshness.window="24h"', ' #(doc) FeederWatch checklists: one row per checklist.', ' source: checklists is (', ''].join('\n')
  const notes = tableAnnotations(diff)
  assert.deepEqual(notes.map((n) => [n.kind, n.source, n.field, n.grain]), [['rollup', 'observations', 'species_richness', ['season', 'species.species_level_code', 'state_province']], ['persist', 'checklists', null, []]])
  const copy = builtTableWords({ kind: 'persist', source: 'checklists', build_ms: 1330, ended_at: '2026-12-09T16:04:34.365Z', queries_answered: 3, query_ids: 'wl-1,wl-2,wl-3' }, notes)
  assert.deepEqual(copy, { what: 'A stored copy of checklists', annotation: '#(materialize) freshness.window="24h"', from: 'checklists (fw/feederwatch.malloy)', rows: 'not recorded', size: 'not recorded',
    took: '1.33 s', at: 'Dec 9, 16:04', answered: '3 queries in its replay', queries: ['wl-1', 'wl-2', 'wl-3'] })
  const rollup = builtTableWords({ kind: 'rollup', source: 'observations__rollup__x', rows: 19756, build_ms: 245, ended_at: null }, notes)
  assert.equal(rollup.what, 'Species richness, rolled up by season, species level code and state province')
  assert.equal(rollup.from, 'observations.species_richness (fw/feederwatch.malloy)')
  assert.equal(rollup.rows, '19,756')
  assert.equal(rollup.at, 'not recorded')
  assert.equal(rollup.answered, 'No query in its replay was answered from it.')
  assert.equal(builtTableWords({ kind: 'persist', source: 'sites' }, []).annotation, 'not recorded')
})

// The latency chart is one before-and-after pair per candidate, never a line through replays of an unchanged model.
test('latency is a before-and-after pair per candidate, in order, and a replay no pair holds is set apart', () => {
  const refused = { kind: 'latency', candidate_id: 'c1', title: 'Candidate 1', status: 'dropped', reason: 'rows_changed', last_event_at: '2026-12-09T16:05:29Z', baseline_basis: 'same_run',
    baseline_p50_ms: 63, baseline_p95_ms: 844, confirm_p50_ms: 13, confirm_p95_ms: 333, confirm_run_id: 'l-2', side_baseline_run_id: 'l-3' }
  const kept = { kind: 'latency', candidate_id: 'c2', title: 'Candidate 2', status: 'kept', last_event_at: '2026-12-09T19:10:09Z', baseline_basis: 'same_run',
    baseline_p50_ms: '98', baseline_p95_ms: '1849', confirm_p50_ms: '11', confirm_p95_ms: '400', confirm_run_id: 'l-4', side_baseline_run_id: 'l-5' }
  const waiting = { kind: 'latency', candidate_id: 'c3', status: 'predicted', last_event_at: '2026-12-09T20:00:00Z' }
  const pairs = [{ candidate_id: 'c1', candidate_run_id: 'l-2', query_text: 'run: x -> by_state', base_ms: 86, candidate_error: 'HTTP 403: Access denied' },
    { candidate_id: 'c1', candidate_run_id: 'l-2', query_text: 'run: x -> other', base_ms: 7, candidate_ms: 9, same_rows: true }]
  const { list, waiting: n } = latencyPairs([kept, waiting, refused, { kind: 'quality', candidate_id: 'q1' }], pairs)
  // Oldest first; numbers stored as text are read as numbers.
  assert.deepEqual(list.map((p) => [p.id, p.label, p.kept]), [['c1', 'not kept: a query was refused', false], ['c2', 'kept: a stored table answered the queries it was aimed at, every answer held, a query it was aimed at got faster, and no query the change could touch got slower: each beyond the band, the floor and its own measured noise', true]])
  assert.deepEqual([list[1].before, list[1].after], [{ p50: 98, p95: 1849 }, { p50: 11, p95: 400 }])
  assert.match(list[0].reason, /^“run: x -> by_state” ran on the base and failed with the new tables/)
  assert.equal(list[1].reason, null)
  assert.ok(list.every((p) => p.sameServer))
  assert.equal(n, 1)
  // A changed answer, not a refusal, says so; a before from another session is not a same-server pair.
  const changed = latencyPairs([{ ...refused, baseline_basis: 'earlier' }], [{ candidate_id: 'c1', candidate_run_id: 'l-2', query_text: 'q', base_ms: 1, candidate_ms: 1, same_rows: false }]).list[0]
  assert.equal(changed.label, 'not kept: an answer changed')
  // No pair shows a refusal or a changed row (a query missing, a result cut off): an answer could not be checked.
  const unchecked = latencyPairs([refused], [{ candidate_id: 'c1', candidate_run_id: 'l-2', query_text: 'q', base_ms: 1, candidate_ms: 1, same_rows: true }]).list[0]
  assert.equal(unchecked.label, 'not kept: an answer could not be checked')
  assert.equal(changed.sameServer, false)
  // The overnight baseline is in no pair: it is the one replay set apart. An unusable replay is not shown at all.
  const replays = ['l-1', 'l-2', 'l-3', 'l-4', 'l-5'].map((run_id) => ({ run_id, usable_replay: true })).concat([{ run_id: 'l-6', usable_replay: false }])
  assert.deepEqual(unpairedReplays(replays, [refused, kept]).map((m) => m.run_id), ['l-1'])
  assert.deepEqual(latencyPairs([], []), { list: [], waiting: 0 })
})
test('the How it works pages take their example from the rows', () => {
  const ev = [{ qid: 'a', is_target: true, base_failed: 4, base_attempts: 5, candidate_failed: 0, candidate_attempts: 5 },
    { qid: 'b', is_target: true, base_failed: 5, base_attempts: 5, candidate_failed: 0, candidate_attempts: 5 },
    { qid: 'c', is_target: false, base_failed: 5, base_attempts: 5, candidate_failed: 0, candidate_attempts: 5 }]
  assert.equal(exampleTarget(ev).qid, 'b')
  assert.equal(exampleTarget([{ qid: 'x', is_target: true, base_failed: 1, base_attempts: 2, candidate_failed: 1, candidate_attempts: 2 }]), null)
  const runs = [{ run_id: 'r1', role: 'baseline', started_at: '2026-12-09T01:00:00Z' }, { run_id: 'r2', role: 'candidate', started_at: '2026-12-09T02:00:00Z' }]
  const answers = [{ key: 'k2', run_id: 'r2', outcome: 'right' }, { key: 'k1', run_id: 'r1', outcome: 'wrong' }, { key: 'k0', run_id: 'elsewhere', outcome: 'wrong' }]
  assert.deepEqual(Object.fromEntries(Object.entries(beforeAfter(answers, runs)).map(([k, v]) => [k, v?.key])), { before: 'k1', after: 'k2' })
  const diff = 'diff --git a/m.malloy b/m.malloy\n--- a/m.malloy\n+++ b/m.malloy\n@@ -1,2 +1,3 @@\n-  #(doc) Old words.\n+  #(doc) New words.\n+import "base.malloy"\n   x is 1\n'
  assert.deepEqual(docChange(diff), { removed: ['Old words.'], added: ['New words.'] })
  const other = 'diff --git a/m.malloy b/m.malloy\n@@ -1 +1 @@\n+  #(doc) New words.\n'
  assert.deepEqual(linesOnlyIn(diff, other).map((l) => l.text), ['import "base.malloy"'])
  assert.deepEqual(freshnessWords([{ line: '#(materialize) freshness.window="24h"' }], [{ refresh: null }]),
    ['Each annotation says how old its table may get: 24h.', 'No schedule was recorded here: these tables were built when a build was run on demand, and stay as they are until the next build.'])
})

import { searchModeLine, lexicalWarning, auditWords, noWorkingWords, queryName, fasterBy, notKeptSentence, BEFORE_LINE } from './words.js'

test('the search line says how every search was ranked, and names the runs that fell back', () => {
  const all = [{ workflow_run_id: 'w1', run_id: 'a', search_mode: 'semantic', searches: 600 }, { workflow_run_id: 'w2', run_id: 'b', search_mode: 'semantic', searches: 46 }]
  assert.equal(searchModeLine(all), 'Search: by meaning (embeddings), on all 646 searches.')
  const none = [...all, { workflow_run_id: 'w2', run_id: 'b', search_mode: 'unreported', searches: 1 }]
  assert.equal(searchModeLine(none), 'Search: by meaning (embeddings) on 646 of 647 searches; 1 reported no mode.')
  const mixed = [...all, { workflow_run_id: 'w3', run_id: 'c', search_mode: 'lexical', searches: 12 }]
  assert.equal(searchModeLine(mixed, (id) => `Run ${id}`), 'Search: by meaning (embeddings) on 646 of 658 searches; by words (lexical) on 12, in run Run w3.')
  assert.equal(searchModeLine([]), null)
})
test('a run with searches that fell back to lexical is warned about; a fully semantic one is not', () => {
  assert.equal(lexicalWarning([{ search_mode: 'semantic', searches: 20 }, { search_mode: 'unreported', searches: 1 }]), null)
  assert.match(lexicalWarning([{ search_mode: 'semantic', searches: 18 }, { search_mode: 'lexical', searches: 2 }]), /^2 of 20 searches in this run fell back to search by words \(lexical\)\. Its score is not comparable/)
})
test('the set audit in words, with its gaps and the reason a run went ahead', () => {
  assert.equal(auditWords(null), null)
  const ok = auditWords({ ok: 'true', label: '40 questions: 28 working, 12 holdout.', gaps_json: '[]', no_working_json: '{}' })
  assert.match(ok.result, /^Set audit: no gaps/)
  const gap = auditWords({ ok: 'false', gaps_json: JSON.stringify([{ what: 'pattern rank: 1 held-out question(s), 0 working', fix: 'add 2 working questions on pattern rank' }]), skip_reason: 'a demo', no_working_json: '{"h1":["rank"]}' })
  assert.equal(gap.result, 'Set audit: 1 gap. Each says how to fix it.')
  assert.equal(gap.skip, 'The run went ahead anyway, with this reason: a demo')
  assert.deepEqual(gap.noWorking, { h1: ['rank'] })
  assert.equal(noWorkingWords(['rank']), 'No working question has its pattern (rank), so the loop could not learn it: add working questions on this pattern.')
  assert.equal(noWorkingWords([]), null)
})
test('a latency pair reads as a table of before, after and how much faster', () => {
  assert.equal(fasterBy(100, 10), '10 times faster')
  assert.equal(fasterBy(1849, 400), '4.6 times faster')
  assert.equal(fasterBy(100, 101), 'about the same')
  assert.equal(fasterBy(100, 300), '3 times slower')
  assert.equal(fasterBy(null, 10), null)
  assert.equal(queryName('run: observations -> { where: season = 2023; group_by: state_province; aggregate: species_richness }'), 'species richness by state province, season = 2023')
})
test('a candidate that was not kept says why in one plain sentence, not the raw error', () => {
  const pairs = [{ candidate_id: 'c', query_text: 'run: observations -> { where: season = 2023; group_by: state_province; aggregate: species_richness }',
    candidate_error: 'HTTP 403: {"code":403,"message":"Access denied for source \\"observations\\": a where: it inherits from a source it is built from could not be verified here'}, { candidate_id: 'c', base_ms: 10, candidate_ms: 5, same_rows: true }]
  assert.equal(notKeptSentence(pairs, 'Latency try 2: with the base file imported'),
    'Not kept: one query, ‘species richness by state province, season = 2023’, was refused, because Publisher couldn’t check the stored table kept a filter the source inherits. A later try, Latency try 2: with the base file imported, was kept.')
  assert.equal(notKeptSentence([{ base_ms: 1, candidate_ms: 1, same_rows: true }]), null)
  assert.match(BEFORE_LINE, /compare each pair only with itself/)
})

test('each page leads with one plain sentence of at most about 25 words', async () => {
  const { qualitySentence, latencySentence, overviewSentence, recordingLine, LEAD_MAX_WORDS, wordCount } = await import('./words.js')
  const q = (more) => ({ kind: 'quality', base_a: 35, base_b: 33, cand_a: 37, cand_b: 37, base_right_every: 33, cand_right_every: 37, out_of: 40, ...more })
  const pair = (more) => ({ kept: true, label: 'kept: a stored table answered the queries it was aimed at, every answer held, a query it was aimed at got faster, and no query the change could touch got slower: each beyond the band, the floor and its own measured noise', before: { p50: 98, p95: 1849 }, after: { p50: 11, p95: 400 }, ...more })
  assert.equal(qualitySentence(q({ status: 'kept' }), 'a fix to one field’s description'), 'A fix to one field’s description took answers right from 33 to 37 of 40.')
  assert.equal(qualitySentence(q({ status: 'dropped', screened_on_focus: true, base_right_every: 12, cand_right_every: 13, out_of: 15 })), 'Not kept: answers right went from 12 to 13 of 15 focus questions.')
  assert.equal(latencySentence(pair()), 'Stored tables made queries faster: typical 98 ms to 11 ms, slowest 5% 1.85 s to 400 ms.')
  assert.equal(latencySentence(pair({ kept: false, label: 'not kept: a query was refused' })), 'Not kept because a query was refused, though the typical query went from 98 ms to 11 ms.')
  assert.equal(overviewSentence(q({ status: 'kept' }), pair()), 'Answers right went from 33 to 37 of 40, and the typical query from 98 ms to 11 ms.')
  assert.equal(overviewSentence(null, pair()), 'The typical query went from 98 ms to 11 ms.')
  assert.equal(overviewSentence(null, null), 'No candidate has been kept yet.')
  // Every shape a lead takes, at its longest: one sentence, short.
  const leads = [
    ...[['kept'], ['dropped'], ['undecided', 'golden_read'], ['open'], ['undecided']].map(([status, reason]) => qualitySentence(q({ status, reason, screened_on_focus: true }), 'a change to two sources’ descriptions')),
    qualitySentence(q({ status: 'kept', base_right_every: null })),
    ...['not kept: a query was refused', 'not kept: an answer changed', 'not kept: an answer could not be checked', 'tried, not decided yet'].map((label) => latencySentence(pair({ kept: false, label, before: { p50: 12345, p95: 123456 } }))),
    latencySentence(pair({ before: { p50: 12345, p95: 123456 } })),
    overviewSentence(q({ status: 'kept', screened_on_focus: true }), pair({ before: { p50: 12345, p95: 123456 } })),
    recordingLine(['2026-12-08T23:00:00Z', '2026-12-09T07:00:00Z']),
  ]
  for (const t of leads) {
    assert.ok(wordCount(t) <= LEAD_MAX_WORDS, `${wordCount(t)} words: ${t}`)
    assert.equal(t.split(/(?<=[.!?]) /).length, 1, `one sentence: ${t}`)
  }
})
test('an option with no forecast gain says why, for the workload and for one query', async () => {
  const { noForecastGain } = await import('./words.js')
  assert.match(noForecastGain({ covered: 2, faster_queries: null }), /is not known/)
  assert.match(noForecastGain({ covered: 2, faster_queries: 0 }), /any query faster/)
  assert.equal(noForecastGain({ covered: 2, faster_queries: 1 }), null)
  // One query's row holds its own forecast and no faster_queries. A saving inside the noise band is no gain.
  assert.match(noForecastGain({ covered: true, before_ms: 1000, predicted_ms: null }), /is not known/)
  assert.match(noForecastGain({ covered: true, before_ms: 1000, predicted_ms: 900 }), /this query faster/)
  assert.equal(noForecastGain({ covered: true, before_ms: 1000, predicted_ms: 100 }), null)
})
test('a recording says so, dated from its runs; a live install says nothing', async () => {
  const { recordingLine } = await import('./words.js')
  assert.equal(recordingLine(['2026-12-09T07:24:12.000Z', '2026-12-09T19:13:28.000Z']), 'This is a recording of runs on Dec 9; nothing here runs live.')
  assert.equal(recordingLine(['2026-12-09T07:00:00Z', '2026-12-08T23:00:00Z', null]), 'This is a recording of runs from Dec 8 to Dec 9; nothing here runs live.')
  assert.equal(recordingLine([]), null)
  assert.equal(recordingLine(undefined), null)
  // The banner is drawn only for a page the build step marked (history_model.py --recording).
  const { readFileSync } = await import('node:fs')
  const app = readFileSync(new URL('./app.js', import.meta.url), 'utf8')
  assert.match(app, /if \(!document\.documentElement\.dataset\.recording/)
})
test('every page leads with its result, and the rest is summary cards or folds under More detail', async () => {
  const { readFileSync } = await import('node:fs')
  const app = readFileSync(new URL('./app.js', import.meta.url), 'utf8')
  const body = (page) => { const b = app.slice(app.indexOf(`function ${page}(`)); return b.slice(0, b.indexOf('\n}\n')) }
  const b = body('candidatePage')
  const first = b.indexOf('blocks(')
  // What it did and the result first, then its search check (hidden for a change that had none).
  assert.ok(b.slice(first, first + 70).includes('blocks(candidateLeadBlock(id), candidateSearchBlock(id))'), 'candidatePage leads with candidateLeadBlock, then its search check')
  assert.ok(b.indexOf('detail(') > first, 'candidatePage folds the rest under More detail')
  // The Overview: answers right, then query time, each first to latest with its chart: the same block the Quality and
  // Latency pages lead with, so the two never disagree. No before-and-after bars, no More detail.
  const o = body('overview')
  assert.ok(o.includes("blocks(historyBlock('quality', { overview: true }), searchHistoryBlock({ overview: true }), historyBlock('latency', { overview: true })"), 'the Overview is the two first-to-latest sections, with what search found beside answers right')
  assert.ok(!o.includes('detail(') && !app.includes('function baChart'), 'the Overview has no bars and no More detail')
  // Quality and Latency: the same first-to-latest block, with its list of improve runs, then a card per detail page.
  // One run's before and after lives on that run's page and in the list, never as the page's own before and after.
  for (const [page, kind, cards] of [['qualityPage', 'quality', 'qualityCards'], ['latencyPage', 'latency', 'latencyCards']]) {
    const b = body(page)
    const first = b.indexOf('blocks(')
    // Quality has what search found beside it: the search check's own first-to-latest.
    const lead = kind === 'quality' ? `blocks(historyBlock('quality'), searchHistoryBlock())` : `blocks(historyBlock('${kind}'))`
    assert.ok(b.slice(first).startsWith(lead), `${page} leads with its first-to-latest block`)
    assert.ok(b.includes(`summaryCards(${cards}())`), `${page} shows its detail as cards`)
    assert.ok(!b.includes('detail('), `${page} has no endless More detail scroll`)
  }
})
// The Quality page's cards cannot be looked at with real rows here, so their wiring is checked in the source: one
// card per Quality detail page, each opening a page the app registers.
test('every detail page has a card on its page and a renderer', async () => {
  const { readFileSync } = await import('node:fs')
  const app = readFileSync(new URL('./app.js', import.meta.url), 'utf8')
  for (const d of DETAIL_PAGES) {
    const cards = app.slice(app.indexOf(`function ${d.parent}Cards(`))
    assert.ok(cards.slice(0, cards.indexOf('\n}\n')).includes(`page: '${d.id}'`), `${d.parent}Cards() has a card for ${d.id}`)
    assert.match(app, new RegExp(`'${d.id}': \\w+Page`), `${d.id} has a renderer in DETAIL_RENDER`)
  }
})

test('two times that round to the same seconds show milliseconds, and only differing numbers are called faster', async () => {
  const { timesShown, sameShown, secsChange, pairWords, latencySentence, overviewSentence } = await import('./words.js')
  assert.deepEqual(timesShown(930, 610), ['930 ms', '610 ms'])
  assert.deepEqual(timesShown(12, 7), ['12 ms', '7 ms'])
  assert.deepEqual(timesShown(7.4, 7.2), ['7.4 ms', '7.2 ms'])
  assert.deepEqual(timesShown(7, 7), ['7 ms', '7 ms'])
  assert.equal(timesShown(null, 7), null)
  assert.equal(secsChange(12, 7), '12 ms → 7 ms')
  assert.equal(secsChange(930, 610), '930 ms → 610 ms')
  assert.equal(sameShown(7, 7), true)
  assert.equal(sameShown(12, 7), false)
  assert.equal(pairWords({ base_ms: 12, candidate_ms: 7, saved_ms: 5, move: 'faster' }), 'Faster, outside the noise: 12 ms → 7 ms')
  assert.equal(pairWords({ base_ms: 7, candidate_ms: 7, saved_ms: 0.001, move: 'within' }), 'Within the noise: 7 ms → 7 ms')
  const pair = (more) => ({ kept: true, label: 'kept: a stored table answered the queries it was aimed at, every answer held, a query it was aimed at got faster, and no query the change could touch got slower: each beyond the band, the floor and its own measured noise', before: { p50: 12, p95: 400 }, after: { p50: 7, p95: 333 }, ...more })
  assert.equal(latencySentence(pair()), 'Stored tables kept the same answers, and query times did not change: typical 12 ms to 7 ms, slowest 5% 400 ms to 333 ms.')
  assert.equal(latencySentence(pair({ before: { p50: 7, p95: 333 } })), 'Stored tables kept the same answers, and query times did not change: typical 7 ms to 7 ms, slowest 5% 333 ms to 333 ms.')
  assert.equal(overviewSentence(null, pair()), 'The typical query went from 12 ms to 7 ms.')
  assert.equal(overviewSentence(null, pair({ before: { p50: 7, p95: 333 } })), 'The typical query stayed at 7 ms.')
})

test('a one-group chart says which split its runs were decided on', async () => {
  const { noHoldoutLine } = await import('./words.js')
  const ev = [...Array(26).fill({ split: 'dev' }), ...Array(7).fill({ split: 'holdout' })]
  assert.equal(noHoldoutLine(ev, 40), 'These runs used a split of 26 working, 7 holdout and 7 test questions when they were decided; the app now shows them rescored as one group.')
  assert.equal(noHoldoutLine([...Array(9).fill({ split: 'dev' }), ...Array(6).fill({ split: 'holdout' })], 15), 'These runs used a split of 9 working and 6 holdout questions when they were decided; the app now shows them rescored as one group.')
  assert.equal(noHoldoutLine(Array(40).fill({ split: 'dev' }), 40), 'These runs had no holdout questions.')
  assert.equal(noHoldoutLine([], 40), 'These runs had no holdout questions.')
  assert.equal(noHoldoutLine([{ split: 'dev', questions: 26 }, { split: 'holdout', questions: 7 }], 40), 'These runs used a split of 26 working, 7 holdout and 7 test questions when they were decided; the app now shows them rescored as one group.')
})


// ---- Where an answer came from ----
test('each servedFrom value has its own words, and none is the bare word database', () => {
  assert.equal(servedFromWords(null), 'live (raw data)')
  assert.equal(servedFromWords(''), 'live (raw data)')
  assert.equal(servedFromWords('warehouse'), 'live (raw data)')
  assert.equal(servedFromWords('database'), 'a stored table')
  assert.equal(servedFromWords('storage'), 'a stored table (in storage)')
  assert.equal(servedFromWords('live_fallback'), 'live, after a stored table failed')
  for (const w of Object.values(SERVED_FROM)) assert.doesNotMatch(w, /database/)
})

// ---- A query's short name, and where the time goes ----
test('a query is named by its view, else its first group_by and aggregate, else its id', () => {
  assert.equal(queryShort({ query_text: 'run: observations -> season_summary' }), 'season_summary')
  assert.equal(queryShort({ view_name: 'by_day', query_text: 'whatever' }), 'by_day')
  assert.equal(queryShort({ query_text: "run: checklists -> { group_by: season; aggregate: checklists is count(); }" }), 'by season: checklists')
  assert.equal(queryShort({ query_text: 'run: o -> { group_by: species.common_name; aggregate: birds_counted, checklist_count }' }), 'by common_name: birds_counted')
  assert.equal(queryShort({ query_id: 'adhoc-1', query_text: 'run: o -> { select: * }' }), 'adhoc-1')
})
test('total time is runs times typical time, and shares add up to the whole', () => {
  const s = timeShares([{ query_id: 'a', median_ms: 460, times_run: 40 }, { query_id: 'b', median_ms: 4820, times_run: 5 }, { query_id: 'c', median_ms: 100 }, { query_id: 'd', median_ms: null }])
  assert.deepEqual(s.map((r) => [r.query_id, r.total_ms]), [['b', 24100], ['a', 18400], ['c', 100]])
  assert.equal(s[0].share, 24100 / 42600)
  assert.equal(s.at(-1).running, 1)
  assert.equal(Math.round(s.reduce((n, r) => n + r.share, 0) * 1e9) / 1e9, 1)
  const many = timeShares(Array.from({ length: 12 }, (_, i) => ({ query_id: `q${i}`, median_ms: 1000, times_run: i < 5 ? 10 : 1 })))
  assert.equal(topShareLine(many, 5), 'The top 5 queries are 88% of the time.')
  assert.equal(topShareLine(many.slice(0, 5), 5), null)
  assert.equal(moreShareLine(many.slice(10)), '2 more, 4% of the time')
})

// ---- The Latency page's result ----
const pair = (query_id, base, cand, extra = {}) => ({ query_id, base_ms: base, candidate_ms: cand, base_kind: 'baseline', ...extra })
test('the result splits table-answered queries from live ones, on one scale, before from the baseline', () => {
  const pairs = [pair('dash-a', 11477, 51), pair('dash-b', 459, 456), pair('heavy', 16234, 16039), pair('dash-c', 3859, 14),
    pair('dash-c', 3000, 14, { base_kind: 'beside_confirm' })]
  const r = latencyResult(pairs, new Set(['dash-a', 'dash-c']), new Set(['dash-a', 'dash-b', 'dash-c']))
  assert.deepEqual(r.stored.map((p) => p.query_id), ['dash-a', 'dash-c'])
  assert.deepEqual(r.live.map((p) => p.query_id), ['heavy', 'dash-b'])
  assert.equal(r.stored[1].before, 3859)
  assert.equal(r.max, 16234)
  assert.deepEqual(r.total, { before: 11477 + 459 + 3859, after: 51 + 456 + 14, n: 3, of: 'tiles' })
  assert.equal(resultLine(r.total), 'The dashboard’s 3 tiles, added up: 15.8 s → 521 ms.')
  const all = latencyResult(pairs, new Set(['dash-a']))
  assert.equal(all.total.of, 'workload')
  assert.equal(resultLine(all.total), 'The 4 workload queries, each run once, added up: 32.0 s → 16.6 s.')
  assert.equal(resultLine(null), null)
  assert.equal(savedWords(r.stored[0]), '11.5 s → 51 ms, 11.4 s saved')
  assert.equal(unchangedWords(r.live[1]), `459 ms → 456 ms, ${UNCHANGED_LIVE}`)
  assert.equal(UNCHANGED_LIVE, 'unchanged (still live)')
})
test('a tile is a timing row tagged dashboard', () => {
  assert.ok(isTile('dashboard'))
  assert.ok(isTile('surface:dashboard, other'))
  assert.ok(!isTile('dashboards'))
  assert.ok(!isTile(null))
})
test('what a set of tables left slow: one line a reason, the costliest first', () => {
  const live = [{ query_id: 'a', before: 16000 }, { query_id: 'b', before: 800 }, { query_id: 'c', before: 450 }, { query_id: 'd', before: 300 }]
  const why = new Map([['a', 'DISTINCT_NOT_IN_GRAIN: a distinct count needs SUB_ID in the grain'], ['b', 'NOT_MERGEABLE: x is an average'], ['c', 'SOMETHING_NEW: the router said no']])
  const g = slowReasons(live, why)
  assert.deepEqual(g.map((x) => [x.code, x.n, x.ms]), [['DISTINCT_NOT_IN_GRAIN', 1, 16000], ['NOT_MERGEABLE', 1, 800], ['SOMETHING_NEW', 1, 450], ['UNKNOWN', 1, 300]])
  assert.equal(g[0].words, SLOW_REASON.DISTINCT_NOT_IN_GRAIN)
  assert.equal(g[2].words, 'The router said no.')
  assert.equal(slowReasonLine(g[1]), '1 query, 800 ms together: X is an average.')
  assert.equal(reasonCode('JOINED_FIELD: …'), 'JOINED_FIELD')
  assert.equal(reasonCode('no code here'), null)
})

test('a reason code whose line is not true of every query shows the stored reason', () => {
  // FeederWatch latency run 3: heavy-first-seen's stored reason was "NOT_MERGEABLE: season is aggregated in the query,
  // not a measure the model names", and the page said "an average or a share of a total".
  const live = [{ query_id: 'heavy-first-seen', before: 9000 }, { query_id: 'b', before: 800 }, { query_id: 'c', before: 500 }]
  const why = new Map([['heavy-first-seen', 'NOT_MERGEABLE: season is aggregated in the query, not a measure the model names'],
    ['b', 'NOT_MERGEABLE: avg_count is an average'], ['c', 'NOT_MERGEABLE: avg_count is an average']])
  assert.deepEqual(slowReasons(live, why).map((g) => [g.code, g.n, g.words]), [
    ['NOT_MERGEABLE', 1, 'Season is aggregated in the query, not a measure the model names.'],
    ['NOT_MERGEABLE', 2, 'Avg_count is an average.']])
  assert.equal(SLOW_REASON.NOT_MERGEABLE, undefined)
})

// ---- Long text: the first sentence, the rest behind "more" ----
test('a reason splits at its first sentence', () => {
  assert.deepEqual(firstSentence('Not kept: one query was refused. A later try was kept.'), ['Not kept: one query was refused.', 'A later try was kept.'])
  assert.deepEqual(firstSentence('Confirmed.'), ['Confirmed.', ''])
  assert.deepEqual(firstSentence('It took 0.5 s. Then 2.'), ['It took 0.5 s.', 'Then 2.'])
  assert.deepEqual(firstSentence(null), ['', ''])
})

// ---- Cards and detail pages ----
test('every card opens a detail page with a breadcrumb and a way back', () => {
  const ids = DETAIL_PAGES.map((d) => d.id)
  assert.equal(new Set(ids).size, ids.length)
  for (const want of ['latency-workload', 'latency-replays', 'latency-options', 'latency-tables', 'latency-queries', 'latency-slow', 'quality-questions', 'quality-score', 'quality-failures', 'quality-search']) assert.ok(ids.includes(want), want)
  // Quality › Changes is gone: it listed what the Changes page lists. The Changes page shows the quality ones alone.
  assert.ok(!ids.includes('quality-candidates'))
  for (const d of DETAIL_PAGES) assert.ok(['latency', 'quality'].includes(d.parent), d.id)
  assert.equal(crumbText(DETAIL_PAGES.find((d) => d.id === 'latency-replays')), 'Latency › Replays')
  assert.equal(crumbText(DETAIL_PAGES.find((d) => d.id === 'quality-score')), 'Quality › Score over time')
  assert.equal(backText(DETAIL_PAGES.find((d) => d.id === 'quality-failures')), 'Back to Quality')
})
test('the glossary goes back where it came from, else to the Overview', () => {
  assert.equal(backFromGlossary('#/latency-replays'), '#/latency-replays')
  assert.equal(backFromGlossary('#/glossary'), '#/')
  assert.equal(backFromGlossary(''), '#/')
})
test('the Latency cards say two or three numbers and one sentence', async () => {
  // Beside a listed replay, a page with no before-and-after pair says that, never "no replay yet".
  const { NO_PAIR } = await import('./words.js')
  assert.equal(NO_PAIR, 'No change has been built and replayed yet, so there is no before and after. A replay of the model on its own is on the Replays page.')
  const w = workloadCard(32, 444, 444)
  assert.deepEqual(w.numbers, [['Queries', '32'], ['Runs a day', '444'], ['Optimized for', '444 runs a day']])
  assert.match(workloadCard(32, 500, 444).say, /differs from the 444 runs a day/)
  // A workload may be written by hand, so the card never says it came from the server's logs.
  assert.equal(workloadCard(10, 10).say, 'The workload’s queries and how often each runs a day; the tables were chosen for this same traffic.')
  assert.deepEqual(replaysCard({ p50_ms: 709, p95_ms: 11562 }, { p50_ms: 26, p95_ms: 2020 }).numbers, [['First replay', '709 ms typical, 11.6 s slowest 5%'], ['Latest replay', '26 ms typical, 2.02 s slowest 5%']])
  assert.deepEqual(replaysCard({ p50_ms: 709, p95_ms: 11562 }, null).numbers, [['First replay', '709 ms typical, 11.6 s slowest 5%']])
  const o = optionsCard({ option: 'fastest', p50_before_ms: 709, p50_after_ms: 103.6 }, 21, '709 ms → 26 ms')
  assert.deepEqual(o.numbers, [['Chosen', 'fastest'], ['Forecast, typical query', '709 ms → 104 ms'], ['Measured', '709 ms → 26 ms']])
  assert.match(o.say, /21 sets of tables/)
  // Scored, and no change has written one yet: the run was blocked or stopped before it.
  assert.deepEqual(optionsCard(null, 17).numbers, [['Simulated', '17 sets of tables'], ['Chosen', 'none yet']])
  assert.deepEqual(optionsCard(null, 0).numbers, [])
  // Named by the change that chose it, and said in the number it was chosen on (N-25).
  const o95 = optionsCard({ option: 'fastest', p95_before_ms: 2017, p95_after_ms: 464 }, 15, '2.02 s → 823 ms', 'p95', 'Latency change 3')
  assert.deepEqual(o95.numbers, [['Chosen', 'Latency change 3’s tables'], ['Forecast, slowest 5%', '2.02 s → 464 ms'], ['Measured', '2.02 s → 823 ms']])
  // FeederWatch run 3: it said "cut the slowest 5% most" while the objective's first aim is the share of runs over
  // 1 s. The aims and their order are the simulator's (rules.json latency_objective).
  assert.match(o95.say, /chose the one predicted to lower the share of runs over 1 second, then the slowest 5% \(p95\), then the typical query \(p50\), in that order, within the build budget\./)
  assert.equal(o.say, o95.say.replace('15 sets', '21 sets'))
  assert.deepEqual(tablesCard([{ build_ms: 14044, rows: 4072905 }, { build_ms: 3190, rows: 109 }, { build_ms: 1, status: 'failed' }]).numbers, [['Tables', '2'], ['Build time', '17 s'], ['Rows stored', '4.1M']])
  assert.deepEqual(tablesCard([{ build_ms: 1000, stored_bytes: 12400 }]).numbers[2], ['Size', '12 KB'])
  const r = latencyResult([pair('a', 2000, 20), pair('b', 1500, 1490), pair('c', 100, 99)], new Set(['a']))
  assert.deepEqual(queriesCard(r).numbers, [['Faster, from a stored table', '1'], ['Unchanged, still live', '2']])
  assert.deepEqual(slowCard(r, slowReasons(r.live, new Map([['b', 'NOT_MERGEABLE: avg']]))).numbers, [['Still live', '2'], ['Over 1 s', '1']])
  for (const c of [workloadCard(0), replaysCard(null, null), optionsCard(null), tablesCard([]), queriesCard(null), slowCard(null)]) assert.deepEqual(c.numbers, [])
})
test('the Quality cards say two numbers and one sentence', async () => {
  assert.deepEqual(questionsCard(40, 38).numbers, [['Questions', '40'], ['Can be scored', '38']])
  // Paid run 4 read "Measurements 2" where six measurements ran: the card counts checks, and says so.
  assert.deepEqual(scoreCard(3, '37 of 40').numbers, [['Checks', '3'], ['Latest', '37 of 40']])
  assert.match(scoreCard(3, '37 of 40').say, /^Each check \(two measurements of every question\)/)
  assert.deepEqual(failuresCard(2, 1).numbers, [['Not right', '2'], ['Of those, search missed a field', '1']])
  assert.deepEqual(candidatesCard(4, 1).numbers, [['Tried', '4'], ['Kept', '1']])
  // A quick measurement is listed beside these words, so they say "no full measurement", never "none yet".
  assert.equal(scoreCard(0).say, 'No full measurement yet: a quick one (one try) is not a point over time.')
  const { NO_QUALITY } = await import('./words.js')
  assert.equal(NO_QUALITY, 'No full measurement yet. A point over time is a valid check of two tries over every question; a quick measurement (one try) is listed, but is not one. A measure-quality run records a check.')
  for (const c of [questionsCard(0), scoreCard(0), failuresCard(null), candidatesCard(0)]) { assert.deepEqual(c.numbers, []); assert.match(c.say, /\.$/) }
})

test('a set of tables is never "set of tabless"', () => {
  assert.equal(plural(21, 'set of tables', 'sets of tables'), '21 sets of tables')
  assert.equal(plural(1, 'set of tables', 'sets of tables'), '1 set of tables')
})

test('a repair is marked at its own run, and never on the first point, which every score already used', () => {
  const pts = [{ at: '2026-12-10T05:46:00Z', workflow_run_id: 'r1' }, { at: '2026-12-10T07:00:00Z', workflow_run_id: 'r1' }, { at: '2026-12-10T15:29:00Z', workflow_run_id: 'r2' }, { at: '2026-12-10T16:00:00Z', workflow_run_id: 'r2' }]
  const m = repairMarks([{ what: 'golden_revised', on_day: '2026-12-10', workflow_run_id: 'r2', n: 2 }, { what: 'golden_revised', on_day: '2026-12-10', workflow_run_id: 'r1', n: 1 }, { what: 'golden_revised', on_day: '2026-12-09', n: 1 }])
  assert.deepEqual(placeRepairs(pts, m).map((x) => [x.index, x.text]), [[2, '2 right answers corrected']])
})

test('a latency line says faster only of a measure that moved', async () => {
  const { latencySentence, movedBy } = await import('./words.js')
  assert.equal(movedBy(25, 26), 'same')
  assert.equal(movedBy(2020, 820), 'faster')
  assert.equal(movedBy(30, 240), 'slower')
  assert.equal(latencySentence({ kept: true, label: 'confirmed', before: { p50: 25, p95: 2020 }, after: { p50: 26, p95: 820 } }),
    'With the stored tables, the slowest 5% got faster, 2.02 s to 820 ms; the typical query stayed about the same (25 ms to 26 ms).')
})

// ---- Fixes from review (issue 2450) ----
test('a latency candidate that was slower, or not kept, is never said to be undecided', async () => {
  const { latencySentence } = await import('./words.js')
  const cand = (status, reason) => ({ kind: 'latency', candidate_id: `c-${status}`, status, reason, last_event_at: '2026-12-10T16:23:00Z', baseline_p50_ms: 1000, confirm_p50_ms: 2000 })
  const said = (status, reason) => latencySentence(latencyPairs([cand(status, reason)]).list[0])
  assert.equal(said('dropped', 'slower'), 'Not kept because a query was slower, though the typical query went from 1.00 s to 2.00 s.')
  assert.equal(said('dropped'), 'Not kept, though the typical query went from 1.00 s to 2.00 s.')
  assert.equal(said('undecided'), 'Not kept because it is not decided yet, though the typical query went from 1.00 s to 2.00 s.')
})
test('repairs with no run on the chart each go on the first point on or after their own day', () => {
  const pts = [{ at: '2026-12-10T12:00:00Z' }, { at: '2026-12-12T12:00:00Z' }, { at: '2026-12-14T12:00:00Z' }]
  // Newest first, the order set_events.by_day gives them.
  const m = repairMarks([{ what: 'golden_revised', on_day: '2026-12-20', n: 1 }, { what: 'golden_revised', on_day: '2026-12-13', n: 1 }, { what: 'golden_revised', on_day: '2026-12-11', n: 2 }])
  assert.deepEqual(placeRepairs(pts, m).map((x) => [x.index, x.text]), [[2, '1 right answer corrected'], [1, '2 right answers corrected']])
})
test('two rollups: each built table is said from its own annotation', () => {
  const diff = ['diff --git a/m.malloy b/m.malloy', '--- a/m.malloy', '+++ b/m.malloy', '@@ -1,6 +1,8 @@ source: observations is base extend {', '   measure:',
    '+    #(rollup) grain=["season", "state_province"]', '     richness is count(species)',
    '+    #(rollup) grain=["species.species_level_code"]', '     birds is sum(how_many)', ' }', ''].join('\n')
  const notes = tableAnnotations(diff)
  assert.equal(builtTableWords({ kind: 'rollup', source: 'observations__rollup__species_species_level_code_1d789bf8' }, notes).what, 'Birds, rolled up by species level code')
  assert.equal(builtTableWords({ kind: 'rollup', source: 'observations__rollup__season_state_province_0a1b2c3d' }, notes).what, 'Richness, rolled up by season and state province')
  assert.equal(builtTableWords({ kind: 'rollup', source: 'observations__rollup__month_0a1b2c3d' }, notes).what, 'A rolled-up table')
})
test('two rollups: a grain written out of order still matches its build, named from the sorted grain', () => {
  const diff = ['diff --git a/m.malloy b/m.malloy', '--- a/m.malloy', '+++ b/m.malloy', '@@ -1,6 +1,8 @@ source: observations is base extend {', '   measure:',
    '+    #(rollup) grain=["state_province", "season", " season"]', '     richness is count(species)',
    '+    #(rollup) grain=["species.species_level_code"]', '     birds is sum(how_many)', ' }', ''].join('\n')
  const b = builtTableWords({ kind: 'rollup', source: 'observations__rollup__season_state_province__0a1b2c3d' }, tableAnnotations(diff))
  assert.equal(b.what, 'Richness, rolled up by state province and season')
  assert.notEqual(b.annotation, 'not recorded')
})
test('a query a stored table answered before, and that ran live with the candidate, shows its real change', async () => {
  const { lostWords, LOST_TABLE } = await import('./words.js')
  const r = latencyResult([pair('dash-decade', 14, 3583), pair('heavy', 16234, 16039), pair('dash-a', 11477, 51)], new Set(['dash-a']), new Set(), new Set(['dash-decade', 'dash-a']))
  assert.deepEqual([r.stored, r.live, r.lost].map((g) => g.map((p) => p.query_id)), [['dash-a'], ['heavy'], ['dash-decade']])
  assert.equal(lostWords(r.lost[0]), `14 ms → 3.58 s, ${LOST_TABLE}`)
  assert.deepEqual(queriesCard(r).numbers, [['Faster, from a stored table', '1'], ['Unchanged, still live', '1'], ['Live now, from a table before', '1']])
})
test('a query that lost its stored table counts as slow, with its reason', async () => {
  const { liveNow } = await import('./words.js')
  const r = latencyResult([pair('dash-decade', 14, 3583), pair('dash-a', 11477, 51)], new Set(['dash-a']), new Set(), new Set(['dash-decade', 'dash-a']))
  assert.deepEqual(liveNow(r).map((p) => p.query_id), ['dash-decade'])
  const reasons = slowReasons(liveNow(r), new Map([['dash-decade', 'NOT_A_VIEW: written out']]))
  assert.deepEqual(reasons.map((g) => [g.code, g.queries]), [['NOT_A_VIEW', ['dash-decade']]])
  assert.deepEqual(slowCard(r, reasons).numbers, [['Still live', String(r.live.length + (r.lost?.length || 0))], ['Over 1 s', '1']])
  assert.notEqual(slowCard(r, reasons).say, 'Every slow query is answered from a stored table now.')
})
test('a try in parts pairs each miss with its own part\'s issues, never another part\'s', async () => {
  const { missRows } = await import('./words.js')
  const a1 = { qid: 'q1', split: 'dev', judge_reason: 'Wrong season.' }
  const a2 = { qid: 'q1', split: 'dev', judge_reason: 'Wrong count.' }
  const b = { qid: 'q2', split: 'dev', judge_reason: 'No.' }
  const rows = missRows([[[a1], [{ qid: 'q1', owner: 'model' }]], [[a2, b], [{ qid: 'q2', owner: 'retrieval' }]]])
  assert.deepEqual(rows.map((r) => [r.a.judge_reason, r.w.owner]), [['Wrong season.', 'The model’s docs'], ['Wrong count.', 'The agent’s judgement'], ['No.', 'Search']])
})
test('a try measured in parts reads every part, and rows without run_ids read the one run', async () => {
  const { partRunIds } = await import('./words.js')
  assert.deepEqual(partRunIds({ run_id: 'r_a1', run_ids: 'r_a1,r_a2' }), ['r_a1', 'r_a2'])
  assert.deepEqual(partRunIds({ run_id: 'r_a1' }), ['r_a1'])
  assert.deepEqual(partRunIds({ run_id: 'r_a1', run_ids: '' }), ['r_a1'])
})

// How it works and the words it defines first.
test('every word a page defines on first use has a plain meaning, and each jargon word is caught', () => {
  for (const t of TERMS) assert.ok(plainOf(t.term), `TERMS names "${t.term}", which GLOSSARY does not define`)
  const caught = (text) => TERMS.find((t) => t.re.test(text))?.term ?? null
  for (const [text, term] of [['the holdout questions', 'Holdout'], ['held-out goldens', 'Holdout'], ['the keep rule', 'Keep rule'], ['its golden', 'Right answer'], ['golden', 'Right answer'],
    ['a candidate', 'Change'], ['After: built and replayed', 'After'], ['(After)', 'After'], ['the After replay', 'After'], ['p50', 'Typical query'], ['p95', 'Slowest 5%'],
    ['a rollup', 'Stored table'], ['#@ persist', 'Persist'], ['#(materialize)', 'Materialize'], ['the baseline', 'Baseline'], ['voided', 'A voided run']]) assert.equal(caught(text), term, text)
  // "After" only where it names the measurement, never a sentence that starts with it.
  assert.equal(caught('After a build, the tables answer.'), null)
  assert.equal(caught('Afterwards'), null)
})
test('How it works tells the story first, and every step of both loops opens a page', () => {
  assert.match(storyLines().join(' '), /right \(quality\) and fast \(latency\)/)
  const pages = new Set([...DETAIL_PAGES.map((d) => d.id), 'quality', 'latency', 'life-of-a-question', 'life-of-a-stored-table', 'candidates-quality'])
  // Every page a step opens is a page the app has (app.js registers each by name).
  const app = readFileSync(new URL('./app.js', import.meta.url), 'utf8')
  assert.match(app, /'candidates-quality': 'quality'/)
  assert.doesNotMatch(app, /quality-candidates/)
  for (const s of [...QUALITY_LOOP, ...LATENCY_LOOP]) {
    assert.ok(s.say && s.more, 'a step has its words')
    assert.ok(pages.has(s.page[0]), `${s.say} opens ${s.page[0]}, which is no page`)
  }
  assert.equal(QUALITY_LOOP.length, 9)
  // The model is read by an agent before any question is asked: the second step, on the page that shows what it found.
  assert.deepEqual([QUALITY_LOOP[1].say, QUALITY_LOOP[1].page], ['An agent reads the model first', ['quality-failures']])
  // The ring follows the loop's real order: the search check and its edits come before the paid diagnose,
  // the edits that need an answer run, and the one answer check that covers them all.
  const says = QUALITY_LOOP.map((x) => x.say)
  const at = says.indexOf('Check what search returned, before paying for answers')
  assert.equal(says[at - 1], 'Each answer is scored')
  assert.equal(says[at + 1], 'Fix search: edit a description, check again, repeat')
  assert.equal(says[at + 2], 'Find why the rest were wrong')
  assert.equal(says.at(-1), 'Ask again, and keep only what holds up')
  assert.equal(QUALITY_LOOP[at].page[0], 'quality-search')
  assert.match(QUALITY_LOOP[at + 1].more, /No answer run is paid/)
  assert.match(QUALITY_LOOP.at(-1).more, /search fix stays if no answer got worse/)
  assert.equal(LATENCY_LOOP.length, 5)
  // Each quality step names its part of the run, in the loop's order: the model as it is, then the search phase,
  // then the answer phase. The words are the loop's (rules.json search.phases), and the latency loop has none.
  assert.deepEqual(QUALITY_LOOP.map((x) => x.phase), ['start', 'start', 'start', 'start', 'search', 'search', 'answer', 'answer', 'answer'])
  const P = RULES_FILE.search.phases
  assert.deepEqual(ringPhases(QUALITY_LOOP), [{ key: 'start', label: P.start.label, words: P.start.words, from: 1, to: 4 },
    { key: 'search', label: P.search.label, words: P.search.words, from: 5, to: 6 }, { key: 'answer', label: P.answer.label, words: P.answer.words, from: 7, to: 9 }])
  assert.deepEqual(ringPhases(LATENCY_LOOP), [])
  assert.deepEqual([stepsWords(3, 3), stepsWords(5, 6), stepsWords(1, 4)], ['Step 3', 'Steps 5 and 6', 'Steps 1 to 4'])
  assert.equal(phaseOf('search').label, 'Search phase')
  // An edit that adds a field gets a search check before its paid answer check: the step that makes it says so.
  assert.match(QUALITY_LOOP[7].more, /gets a search check first, with no answer run paid for.*stops before it pays for answers/)
})
// Paid run 5: a storefront record with no latency said "This is a recording of both, run on real FeederWatch questions
// and queries." The story says what the record holds, of its own package.
test('How it works says which loops this record holds, of its own package', () => {
  assert.deepEqual(storyLines(), [storyLines({ quality: true })[0]])
  // FeederWatch run 3: a live install said "This is a recording of latency only of feederwatch-slow". A page is
  // called a recording only when it is one (index.html's data-recording).
  assert.equal(storyLines({ target: 'storefront', quality: true, latency: false, recording: true })[1],
    'This recording of storefront holds quality only: whether its answers were right. It has no latency measurement, so the latency loop below shows how one would run.')
  assert.equal(storyLines({ target: 'feederwatch', quality: true, latency: true, recording: true })[1],
    'This recording of feederwatch holds both: whether its answers were right, and how long they took.')
  assert.equal(storyLines({ target: 'feederwatch-slow', quality: false, latency: true })[1],
    'This history of feederwatch-slow holds latency only: how long its queries took. It has no quality measurement, so the quality loop below shows how one would run.')
  assert.match(storyLines({ target: 't', quality: false, latency: false })[1], /^This history of t has no measurement in it yet/)
  for (const q of [true, false]) for (const l of [true, false]) assert.doesNotMatch(storyLines({ target: 'x', quality: q, latency: l }).join(' '), /recording/)
  // A workload may be written by hand: the loop never says the logs chose it (FeederWatch run 3).
  assert.doesNotMatch(LATENCY_LOOP[0].say + LATENCY_LOOP[0].more, /logs say|really ran/)
  assert.match(LATENCY_LOOP[0].more, /read from Publisher’s logs or written by hand/)
  for (const q of [true, false]) for (const l of [true, false]) assert.doesNotMatch(storyLines({ target: 'x', quality: q, latency: l }).join(' '), /FeederWatch/)
  // The examples line links only the loops the record measured.
  assert.deepEqual(examplesLine({ quality: true, latency: false }), { say: 'The quality loop with a real example from this record: ', links: ['question'] })
  assert.deepEqual(examplesLine({ quality: true, latency: true }).links, ['question', 'table'])
  assert.deepEqual(examplesLine({ quality: false, latency: true }).links, ['table'])
  assert.equal(examplesLine({}), null)
})
// The rings never move by themselves: a ring shows the step under the pointer, and falls back to the picked one.
test('a ring shows the pointed step, else the picked one', () => {
  assert.equal(ringShown(0, null), 0)
  assert.equal(ringShown(2, 5), 5)
  assert.equal(ringShown(2, 0), 0, 'pointing at the first step is a step, not "no pointer"')
  assert.equal(ringShown(3, undefined), 3)
  assert.match(RING_HINT, /^Point at a step, or tap it/)
})
// The six answer groups' colours: text at least 4.5:1 on the page and the surface, in both modes (app.css).
test('each answer group has its own colour, readable in light and dark', async () => {
  const { readFileSync } = await import('node:fs')
  const css = readFileSync(new URL('app.css', import.meta.url), 'utf8')
  const lum = (hex) => { const c = hex.match(/[0-9a-f]{2}/gi).map((x) => parseInt(x, 16) / 255).map((v) => (v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4)); return 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2] }
  const ratio = (a, b) => { const [x, y] = [lum(a), lum(b)].sort((p, q) => q - p); return (x + 0.05) / (y + 0.05) }
  const first = css.indexOf('--grp-found_right: #')
  const [light, dark] = [first, css.indexOf('--grp-found_right: #', first + 1)].map((i) => css.slice(i, i + 300))
  // The terminal theme's page and surface (kit/themes.css), light then dark.
  for (const [block, grounds, on] of [[light, ['#fbfbfa', '#ffffff'], '#ffffff'], [dark, ['#0d0d0c', '#191918'], '#111110']]) {
    const colours = SEARCH_GROUPS.map((g) => block.match(new RegExp(`--grp-${g.key}: (#[0-9a-f]{6})`, 'i'))?.[1])
    assert.equal(new Set(colours).size, SEARCH_GROUPS.length, 'one colour per group')
    for (const c of colours) {
      for (const g of grounds) assert.ok(ratio(c, g) >= 4.5, `${c} on ${g}: ${ratio(c, g).toFixed(2)}`)
      assert.ok(ratio(c, on) >= 4.5, `a count in the bar, ${on} on ${c}: ${ratio(c, on).toFixed(2)}`)
    }
  }
})

test('a measurement is titled from its label, and its answers add up', async () => {
  const { measurementTitle, verdictParts, addsUpLine, notRightReason, verdictText, verdictKey } = await import('./words.js')
  assert.equal(measurementTitle('before any change · try 1 of 2'), 'Before any change · try 1 of 2')
  assert.equal(measurementTitle(''), null)
  const rows = [...Array(81).fill({ outcome: 'right' }), { outcome: 'left for a person', verdict: 'needs_human' }, ...Array(6).fill({ outcome: 'wrong' })]
  const v = verdictParts(rows)
  assert.deepEqual(v.parts.map((p) => p.key), ['right', 'human', 'wrong'])
  assert.equal(addsUpLine(v), '81 right + 1 left for a person + 6 wrong = 88')
  // A part with none is left out; right is always said.
  assert.equal(addsUpLine(verdictParts([{ outcome: 'wrong' }, { outcome: 'no verdict' }])), '0 right + 1 wrong + 1 with no verdict = 2')
  // An old near match converts to wrong (an older loop's converter); one the record still calls a near match has no part of its own.
  const h = verdictParts([{ outcome: 'right' }, { outcome: 'left for a person', verdict: 'needs_human' }, { outcome: 'wrong', verdict: 'no_match' }])
  assert.equal(addsUpLine(h), '1 right + 1 left for a person + 1 wrong = 3')
  // Votes that agreed but were not sure are not a disagreement.
  assert.equal(verdictText({ outcome: 'judges disagreed', verdict: 'needs_human', judge_agree: false }), '? Left for a person to decide, because the judges disagreed (neither right nor wrong)')
  assert.equal(verdictText({ outcome: 'judges not sure', verdict: 'needs_human', judge_agree: true }), '? Left for a person to decide, because the judges agreed but were not sure (neither right nor wrong)')
  assert.equal(verdictText({ outcome: 'left for a person', verdict: 'needs_human' }), '? Left for a person to decide, because the judges disagreed, or were not sure (neither right nor wrong)')
  // A person's override wins over the judges' verdict.
  assert.equal(verdictKey({ outcome: 'right', verdict: 'needs_human' }), 'right')
  assert.equal(verdictText({ outcome: 'wrong', no_golden: true }), '– Not scored: no right answer to compare with')
  assert.equal(notRightReason({ retrieval_group: 'missed_wrong' }), 'A field was never returned')
  assert.equal(notRightReason({ retrieval_group: 'found_wrong' }), 'Its calls returned the fields')
  assert.equal(notRightReason({}), '')
})
test('a failed question says why, from the diagnosis: never only that search had no field to search for', async () => {
  const { causeWords, causesBefore, notRightReason, missWords } = await import('./words.js')
  const X7 = FW.failure_groups.X7
  // A real run's rows: the diagnosed cause, and the judge's flag of the same term.
  const summer = { qid: 'q1', run_id: 'r1', code: 'MISSING', failure_group: 'X7', owner: 'model', subject: 'term: summer (sales season)' }
  const flag = { qid: 'q1', run_id: 'r1', code: 'UNDEFINED-TERM', failure_group: 'X8', owner: 'model', subject: 'summer, on order_items' }
  assert.equal(causeWords([summer, flag]), `${X7}: summer (sales season).`)
  assert.equal(causeWords([flag]), 'A word the model does not define: summer, on order_items.')
  assert.equal(causeWords([]), '')
  assert.equal(causeWords([{ code: 'NEVER-ASKED', failure_group: 'none' }]), 'The agent never searched for it.')
  const nothing = { retrieval_group: 'not_checkable', retrieval_state: 'nothing_to_find' }
  assert.equal(notRightReason(nothing, causeWords([summer])), `${X7}: summer (sales season).`)
  assert.equal(notRightReason({ retrieval_group: 'found_wrong' }, `${X7}.`), `${X7}. Its calls returned the fields.`)
  // A held-out question's cause names no term of it.
  assert.equal(missWords({ split: 'holdout', judge_reason: 'x.' }, [summer]).cause, `${X7}.`)
  // A change's page: the newest diagnosis before the change was tried, never one of the model with the change in it.
  const at = { r1: '2026-12-23T17:13:00', r2: '2026-12-23T17:20:00', r3: '2026-12-23T17:40:00' }
  const rows = [summer, { ...summer, run_id: 'r2', subject: 'summer dates' }, { ...summer, run_id: 'r3', subject: 'later' }]
  assert.deepEqual([...causesBefore(rows, '2026-12-23T17:30:00', (r) => at[r])], [['q1', `${X7}: summer dates.`]])
})

test('an answer’s needs say what search returned, and the right answer reads plainly', async () => {
  const { neededRows, readableValue, workedOutLine, namesOn } = await import('./words.js')
  const needs = [{ need: 'measure:observations:site_count', kind: 'measure', found: false }, { need: 'dimension:observations:season | dimension:checklists:season', kind: 'dimension', found: true },
    { need: 'view:observations:by_month', kind: 'view', found: false }, { need: 'dimension:sites:x', kind: 'dimension', unmeasured: true }]
  const targets = [{ seq: 1, target_index: 2, target_type: 'dimension', search_text: 'season' }, { seq: 1, target_index: 3, target_type: 'measure', search_text: 'number of sites' }]
  const hits = [{ seq: 1, target_index: 2, entity_id: 'dimension:observations:season' }, { seq: 1, target_index: 3, entity_id: 'source:sites:sites' },
    { seq: 1, target_index: 3, entity_id: 'measure:sites:site_description_count' }, { seq: 1, target_index: 3, entity_id: 'measure:sites:described_site_count' }]
  const rows = neededRows(needs, targets, hits)
  assert.equal(rows[0].name, 'site_count (measure, on observations)')
  assert.equal(rows[0].text, 'Not returned: the search “number of sites” returned site_description_count and described_site_count (on sites) instead.')
  assert.equal(rows[1].name, 'season (dimension, on observations) or season (dimension, on checklists)')
  assert.equal(rows[1].text, 'Found by the search “season”.')
  assert.equal(rows[2].text, 'Not returned: the agent never searched for a view.')
  assert.equal(rows[3].found, null)
  assert.equal(neededRows([{ need: 'dimension:a:b', kind: 'dimension', found: true }], [{ seq: 1, target_index: 1, target_type: 'dimension', search_text: null }], [{ seq: 1, target_index: 1, entity_id: 'dimension:a:b' }])[0].text, 'Found by listing every dimension.')
  assert.equal(namesOn(['measure:a:x', 'measure:a:y', 'dimension:b:z']), 'x and y (on a); z (on b)')
  assert.equal(readableValue({ value: 5819 }), '5,819')
  assert.equal(readableValue({ value: 0.0572 }), '5.7% (0.0572)')
  assert.equal(readableValue({ first: '2020-11-07', last: '2024-04-29' }), 'first: 2020-11-07, last: 2024-04-29')
  assert.equal(readableValue([{ name: 'a', value: 1 }, { name: 'b', value: 2 }]), null)
  assert.equal(workedOutLine(true), 'Worked out two ways from the raw data, without the model. Both agree.')
  assert.equal(workedOutLine(false), 'Worked out two ways from the raw data, without the model, and the two disagree.')
})

test('a run is said in a sentence, a measurement of two tries as its questions right on every try', async () => {
  // The owner, 2026-12-15: a question right on one try and wrong on another is a failure, never half a point.
  const { rightEveryTry, runLead } = await import('./words.js')
  assert.equal(rightEveryTry(74, 88, 81, 74), '74 of 88 right on every try (two tries: 81 and 74)')
  assert.equal(rightEveryTry(84, 88, 84, null), '84 of 88 right')            // one try: nothing to add
  assert.equal(rightEveryTry(null, 88, 81, 74), null)                         // no count: nothing is made up from the tries
  assert.equal((await import('./words.js')).averageOfTries, undefined)
  const q = [{ candidate_id: 'c1', kind: 'quality', status: 'kept', base_a: 81, base_b: 74, base_right_every: 72, cand_a: 84, cand_b: 83, cand_right_every: 82, out_of: 88 }]
  assert.equal(runLead(q, () => 'Quality change 1'), 'Before its change the model got 72 of 88 right on every try (two tries: 81 and 74). It tried 1 change and kept it: Quality change 1, which got 82 of 88 right on every try (two tries: 84 and 83).')
  const l = [{ candidate_id: 'a', kind: 'latency', status: 'dropped', reason: 'slower', baseline_p50_ms: 25 }, { candidate_id: 'b', kind: 'latency', status: 'kept', baseline_p50_ms: 25, confirm_p50_ms: 26 }]
  assert.equal(runLead(l, (c) => c.candidate_id), 'Before its change the typical query took 25 ms. It tried 2 changes and kept one: b. The typical query stayed about the same (25 ms → 26 ms).')
  assert.equal(runLead([{ candidate_id: 'x', kind: 'quality', status: 'dropped' }]), 'It tried 1 change and kept none.')
  assert.equal(runLead([]), null)
})

test('the queries a run was asked to make fast: a failed or unmeasured one is never called fast', async () => {
  const { askedSplit } = await import('./words.js')
  const rows = [{ query_id: 'slow', median_ms: 2400 }, { query_id: 'fast', median_ms: '120' }, { query_id: 'none', median_ms: null },
    { query_id: 'broke', median_ms: 0, error: 'HTTP 500: boom' }, { query_id: 'edge', median_ms: 1000 }]
  const ids = (xs) => xs.map((t) => t.query_id)
  const s = askedSplit(rows)
  assert.deepEqual([ids(s.slow), ids(s.fast), ids(s.unmeasured)], [['slow'], ['fast', 'edge'], ['none', 'broke']])
  assert.deepEqual(ids(askedSplit(rows, 100).slow), ['slow', 'fast', 'edge'])
  assert.deepEqual(askedSplit(null), { slow: [], fast: [], unmeasured: [] })
})
test('a change is said in one sentence, and a query inside the noise is about the same', async () => {
  const { changeLead, storedWords } = await import('./words.js')
  assert.equal(changeLead({ kind: 'quality', base_a: 84, base_b: 83, cand_a: 87, cand_b: 86, base_right_every: 83, cand_right_every: 86, out_of: 88 }, { edit: { files: 'a,b,c,d', added: 22, removed: 3 } }),
    'It changed 4 files (22 lines added, 3 removed) and took answers right from 83 to 86 of 88.')
  assert.equal(changeLead({ kind: 'latency', status: 'kept', baseline_p50_ms: 709, confirm_p50_ms: 26 }, { built: 12 }), 'With it, the typical query went from 709 ms to 26 ms.')
  assert.equal(changeLead({ kind: 'latency', status: 'dropped', reason: 'slower' }, { r: { total: { of: 'tiles', n: 10, before: 1480, after: 15000 }, lost: [1, 2, 3, 4, 5] } }),
    'It was not kept: with its tables, at least one query got slower by more than the noise allowance. In total, the dashboard’s 10 tiles went 1.48 s → 15.0 s, because 5 queries that a stored table answered before ran live with it.')
  // Slower is about one query: a total that went down is said as it is, and no total is left out, not guessed.
  assert.equal(changeLead({ kind: 'latency', status: 'dropped', reason: 'slower' }, { r: { total: { of: 'queries', n: 4, before: 900, after: 400 } } }),
    'It was not kept: with its tables, at least one query got slower by more than the noise allowance. In total, the workload went 900 ms → 400 ms.')
  assert.equal(changeLead({ kind: 'latency', status: 'dropped', reason: 'slower' }), 'It was not kept: with its tables, at least one query got slower by more than the noise allowance.')
  assert.match(changeLead({ kind: 'latency', status: 'dropped', reason: 'rows_changed' }), /a query failed or returned different rows, or the replay could not check an answer/)
  assert.equal(storedWords({ before: 16, after: 18, saved: -2, move: 'within' }), '16 ms → 18 ms, about the same (inside the noise)')
  assert.match(storedWords({ before: 4080, after: 20, saved: 4060, move: 'faster' }), /saved$/)
})

test('a set of tables is named by its change, and its reasons lose their codes', async () => {
  const { plainReason, optionTitle, leftLive } = await import('./words.js')
  assert.equal(plainReason('DISTINCT_NOT_IN_GRAIN: a distinct count needs SUB_ID'), 'A distinct count needs SUB_ID')
  assert.equal(plainReason(null), '')
  assert.equal(optionTitle({ option: 'fastest' }, 'Latency change 1'), 'The tables Latency change 1 chose')
  assert.equal(optionTitle({ option: 'all' }), 'A set of tables the simulator scored: Every table it could build')
  assert.deepEqual(leftLive([{ missed_because: 'AB: x' }, { missed_because: 'AB: x' }, { missed_because: null }]), [{ reason: 'X', n: 2 }, { reason: 'No reason was recorded', n: 1 }])
})

// ---- First and latest (history.malloy quality_history / latency_history), said one way on every page ----
test('the headline is first → latest, each the questions right on every try, with the tries one line away', async () => {
  // The owner, 2026-12-15: "i thought we did min(2 runs score) instead of average". A question right on one try and
  // wrong on another is a failure the loop fixes, never half a point. No number here is an average of tries.
  const { countText, triesWords, qualityHeadWords, qualityTriesLine, rightSomeLine, splitLine, latencyHeadWords, slowestLine, chartTimes, timeTick, qualityPointTip, runChange, runTries } = await import('./words.js')
  assert.equal(countText(86), '86')
  assert.equal(countText(null), null)
  assert.equal(triesWords('81, 74'), 'two tries: 81 and 74')
  assert.equal(triesWords('81'), null)
  const q = (over) => ({ answers: 88, right_every: 74, right_some: 7, right_tries: '81, 74', working_answers: 63, working_right_every: 53, holdout_answers: 25, holdout_right_every: 21, state_label: 'Before any change', ...over })
  const pts = [q({ check_key: 'a' }), q({ right_every: 82, right_some: 3, right_tries: '84, 83' }), q({ is_latest: true, compared_with: 'a', edit_between: true, right_every: 86, right_some: 1, right_tries: '87, 86', working_right_every: 61, holdout_right_every: 25, state_label: 'With Quality change 2' })]
  const w = qualityHeadWords(pts)
  assert.deepEqual([w.first, w.latest], ['74 of 88', '86 of 88'])
  assert.equal(`${w.parts[0]}${w.first}${w.parts[1]}${w.latest}${w.parts[2]}`, 'Answers right went from 74 of 88 to 86 of 88, on the same questions and goldens.')
  assert.equal(qualityTriesLine(pts), 'A question counts as right only when every try got it right. Each try on its own: 81 and 74 right before, 87 and 86 at the latest.')
  // Right on some tries and not all: failures, said once in plain words.
  assert.equal(rightSomeLine(pts), 'Right on some tries and not all: 7 questions before, 1 at the latest. Each is a failure to fix, never half a point.')
  assert.equal(rightSomeLine([q({ is_first: true, is_latest: true, right_some: 2 })]), 'Right on some tries and not all: 2 questions. Each is a failure to fix, never half a point.')
  assert.equal(rightSomeLine([q({ check_key: 'a', right_some: 0 }), q({ is_latest: true, compared_with: 'a', right_some: 0 })]), null)
  // Working and holdout add up to the headline: 53 + 21 = 74, 61 + 25 = 86.
  assert.equal(splitLine(pts, 'working'), 'Working questions: 53 → 61 of 63')
  assert.equal(splitLine(pts, 'holdout'), 'Holdout questions: 21 → 25 of 25')
  // One try: no tries line. One measurement: "at the only measurement". No holdout: no holdout line.
  const one = [q({ right_every: 81, right_some: 0, right_tries: '81', holdout_answers: 0 })]
  assert.equal(qualityTriesLine(one), null)
  assert.equal((await import('./words.js')).everyTryLine, undefined)
  assert.equal((await import('./words.js')).avgText, undefined)
  assert.equal(qualityHeadWords(one).only, true)
  assert.equal(splitLine(one, 'holdout'), null)
  assert.equal(splitLine(one, 'working'), 'Working questions: 53 of 63')
  assert.equal(qualityHeadWords([]), null)
  assert.deepEqual(qualityPointTip(pts[2]), ['With Quality change 2', '86 of 88 right on every try (two tries: 87 and 86)', '1 right on some tries and not all', 'Working 61 of 63 · Holdout 25 of 25'])
  assert.deepEqual(qualityPointTip(one[0]), ['Before any change', '81 of 88 right', 'Working 53 of 63'])
  // Query time, first → latest; the slowest 5% on the line under it.
  const l = [{ is_first: true, p50_ms: 709, p95_ms: 11477 }, { is_latest: true, p50_ms: 26, p95_ms: 823 }]
  const lw = latencyHeadWords(l)
  assert.deepEqual([lw.first, lw.latest], ['709 ms', '26 ms'])
  assert.equal(slowestLine(l), 'The slowest 5% went from 11.5 s to 823 ms.')
  assert.equal(slowestLine(l.slice(0, 1)), null)
  assert.equal(latencyHeadWords([]), null)
  // A chart's x labels: the time alone when every point is on one day.
  assert.deepEqual(chartTimes(['2026-12-10T05:46:56Z', '2026-12-10T15:43:08Z']), ['05:46', '15:43'])
  assert.deepEqual(chartTimes(['2026-12-10T05:46:56Z', '2026-12-10T05:46:59Z']), ['05:46:56', '05:46:59'])
  assert.deepEqual(chartTimes(['2026-12-09T05:46:56Z', '2026-12-10T05:46:56Z']), ['Dec 9, 05:46', 'Dec 10, 05:46'])
  assert.deepEqual([timeTick(26), timeTick(316.2), timeTick(1000), timeTick(3162), timeTick(11477)], ['26 ms', '320 ms', '1 s', '3.2 s', '11 s'])
  // One improve run, its own start → end, said with the run; equal-looking times are about the same.
  const rq = [{ workflow_run_id: 'a', check_key: '1', answers: 88, right_every: 74, right_tries: '81, 74' }, { workflow_run_id: 'a', compared_with: '1', answers: 88, right_every: 82, right_tries: '84, 83' }]
  assert.equal(runChange(rq, 'a', 'quality'), 'answers right 74 → 82 of 88')
  assert.equal(runTries(rq, 'a'), 'A question counts as right only when every try got it right. Each try on its own: 81 and 74, then 84 and 83.')
  assert.equal(runChange(rq, 'b', 'quality'), null)
  // Another run's check between this run's two is what the later one is compared with: this run's own before stands.
  const mixed = [{ workflow_run_id: 'A', check_key: 'A1', answers: 12, right_every: 3, right_tries: '3, 4' }, { workflow_run_id: 'B', check_key: 'B1', compared_with: 'A1', answers: 12, right_every: 5, right_tries: '5, 5' }, { workflow_run_id: 'A', check_key: 'A2', compared_with: 'B1', answers: 12, right_every: 9, right_tries: '9, 9' }]
  assert.equal(runChange(mixed, 'A', 'quality'), 'answers right 3 → 9 of 12')
  assert.equal(runChange(mixed, 'B', 'quality'), 'answers right 5 of 12')
  assert.match(runTries(mixed, 'A'), /3 and 4, then 9 and 9\.$/)
  const rl = [{ workflow_run_id: 'b', p50_ms: 25, p95_ms: 2017 }, { workflow_run_id: 'b', p50_ms: 26, p95_ms: 823 }]
  assert.equal(runChange(rl, 'b', 'latency'), 'typical query about the same (25 ms → 26 ms), slowest 5% 2.02 s → 823 ms')
})

// ---- The guides (guide.js): which question and which query they follow ----
const { pickQuestion, missedField, usedAddition, pickSlowQuery, allSameRows, annotationFor, qualitySteps, latencySteps } = await import('./guide.js')
const FIRST = { open_run_id: 'q-1a', right_every: 74, answers: 88, right_tries: '81, 74' }
const LATEST = { open_run_id: 'q-9a', right_every: 86, answers: 88, right_tries: '87, 86', state_n: 4, edit_between: true }
const QMARKERS = [{ kind: 'quality', candidate_id: 'c1', change_n: 1, candidate_name: 'Quality change 1: species totals' }, { kind: 'quality', candidate_id: 'c3', change_n: 3, candidate_name: 'Quality change 2: sites with cats' }, { kind: 'latency', candidate_id: 'c2', change_n: 2, candidate_name: 'Latency change 1: tables' }]
const ans = (qid, outcome, extra = {}) => ({ key: `run|${qid}|0`, qid, outcome, verdict: outcome === 'right' ? 'match' : 'no_match', question: `Q ${qid}?`, ...extra })
const aim = (qid, candidate_id, bf, cf) => ({ qid, candidate_id, is_target: true, base_failed: bf, base_attempts: 5, candidate_failed: cf, candidate_attempts: 5 })
test('the quality guide follows a question wrong at first, right at the latest, after a kept change aimed at it', () => {
  const firstAnswers = [ans('mallard', 'wrong', { retrieval_group: 'missed_wrong' }), ans('cats', 'wrong', { retrieval_group: 'missed_wrong' }), ans('woodpecker', 'wrong', { retrieval_group: 'not_checkable' }), ans('goldfinch', 'right')]
  const latestAnswers = ['mallard', 'cats', 'woodpecker', 'goldfinch'].map((q) => ans(q, 'right'))
  const evidence = [aim('mallard', 'c1', 5, 0), aim('cats', 'c3', 4, 0), aim('woodpecker', 'c3', 5, 0)]
  const p = pickQuestion({ first: FIRST, latest: LATEST, firstAnswers, latestAnswers, evidence, markers: QMARKERS })
  // Both mallard and cats missed a field at first; cats' change is the newer one, though mallard gained more.
  assert.equal(p.qid, 'cats')
  assert.equal(p.candidateId, 'c3')
  assert.equal(p.change, 'Quality change 2')
  assert.equal(p.missed, true)
  assert.equal(p.firstKey, 'run|cats|0')
  // Without a search miss anywhere, the newest change decides first, then the question id, so the pick is stable.
  assert.equal(pickQuestion({ first: FIRST, latest: LATEST, firstAnswers: firstAnswers.map((a) => ({ ...a, retrieval_group: null })), latestAnswers, evidence, markers: QMARKERS }).qid, 'cats')
})
// The owner's rules for a good example (13 Dec): the picker must hold up on a recording made on the new loop.
const DIFF = (path, lines) => `diff --git a/${path} b/${path}\n--- a/${path}\n+++ b/${path}\n@@ -1,1 +1,9 @@\n measure:\n${lines.map((l) => `+  ${l}`).join('\n')}\n`
test('the picked question was wrong on every try at first and right on every try at the latest', () => {
  const base = { first: FIRST, latest: LATEST, markers: QMARKERS, evidence: [aim('flaky', 'c3', 3, 0), aim('steady', 'c3', 5, 0)] }
  const firstAnswers = [ans('flaky', 'wrong', { retrieval_group: 'missed_wrong' }), ans('steady', 'wrong')]
  const latestAnswers = [ans('flaky', 'right'), ans('steady', 'right')]
  // Read on the opening tries alone, flaky wins: search missed a field for it.
  assert.equal(pickQuestion({ ...base, firstAnswers, latestAnswers }).qid, 'flaky')
  // It was right on the first measurement's other try: the loop calls it unstable, and it is never picked.
  const firstTries = [firstAnswers, [ans('flaky', 'right'), ans('steady', 'wrong')]]
  assert.equal(pickQuestion({ ...base, firstAnswers, latestAnswers, firstTries, latestTries: [latestAnswers, latestAnswers] }).qid, 'steady')
  // Wrong on a try of the latest measurement: not fixed.
  assert.equal(pickQuestion({ ...base, firstAnswers, latestAnswers, firstTries: [firstAnswers, firstAnswers], latestTries: [latestAnswers, [ans('flaky', 'right'), ans('steady', 'wrong')]] }).qid, 'flaky')
  // A try with no verdict, or one left for a person, is not a wrong try and not a right one.
  assert.equal(pickQuestion({ ...base, firstAnswers, latestAnswers, firstTries: [firstAnswers, [ans('flaky', 'wrong'), ans('steady', 'needs', { verdict: 'needs_human' })]], latestTries: [latestAnswers] }).qid, 'flaky')
  assert.equal(pickQuestion({ ...base, firstAnswers, latestAnswers, firstTries: [firstAnswers, [ans('steady', 'wrong')]], latestTries: [latestAnswers, [ans('flaky', 'right')]] }), null)
})
test('the picked question’s change added a field its later query uses, when any question has one', () => {
  const base = { first: FIRST, latest: LATEST, markers: QMARKERS, evidence: [aim('docs', 'c1', 5, 0), aim('field', 'c3', 5, 0)] }
  const firstAnswers = [ans('docs', 'wrong', { retrieval_group: 'missed_wrong', final_query: 'run: a -> { aggregate: n }' }), ans('field', 'wrong', { final_query: 'run: a -> { aggregate: n }' })]
  const latestAnswers = [ans('docs', 'right', { final_query: 'run: a -> { aggregate: n }' }), ans('field', 'right', { final_query: 'run: a -> { aggregate: sites_with_cats }' })]
  const edits = [{ candidate_id: 'c1', diff: DIFF('m.malloy', ['#(doc) Better words.']) }, { candidate_id: 'c3', diff: DIFF('m.malloy', ['#(doc) Sites with cats.', 'sites_with_cats is count(site_id)']) }]
  // docs' search missed a field, which is preferred; but its change added no field, so the two bubbles about a new
  // field would point at nothing. The question whose later query uses the field its change added is picked.
  const p = pickQuestion({ ...base, firstAnswers, latestAnswers, edits })
  assert.equal(p.qid, 'field')
  assert.deepEqual([p.addition.name, p.addition.file, p.addition.doc], ['sites_with_cats', 'm.malloy', true])
  // No question passes that: today's rule stands rather than hiding the guide, and the pick carries no addition.
  const none = pickQuestion({ ...base, firstAnswers, latestAnswers: latestAnswers.map((a) => ({ ...a, final_query: 'run: a -> { aggregate: n }' })), edits })
  assert.deepEqual([none.qid, none.addition], ['docs', null])
  // ... and the two bubbles then say only what is true: what the change did, and that the answer was right.
  const steps = qualitySteps({ ...none, first: FIRST, latest: LATEST, missed: null }).map((x) => x.say)
  assert.equal(steps[5], 'This is what Quality change 1 did. What it changed in the model’s files is below.')
  assert.equal(steps[6], 'Asked again at the latest measurement: right.')
  assert.doesNotMatch(steps.join(' '), /new field|query used/)
})
test('the picker prefers a search miss or nothing to find, then the smallest change, the newest, the question id', () => {
  const markers = [...QMARKERS, { kind: 'quality', candidate_id: 'c4', change_n: 4, candidate_name: 'Quality change 3: a big one' }]
  const q = (qid, extra = {}) => ans(qid, 'wrong', { final_query: 'run: a -> { aggregate: n }', ...extra })
  const r = (qid, field) => ans(qid, 'right', { final_query: `run: a -> { aggregate: ${field} }` })
  const small = { candidate_id: 'c3', diff: DIFF('m.malloy', ['f3 is count(x)']) }
  const big = { candidate_id: 'c4', diff: DIFF('m.malloy', ['#(doc) one', '#(doc) two', 'f4 is count(x)', 'g4 is count(y)']) }
  const old = { candidate_id: 'c1', diff: DIFF('m.malloy', ['f1 is count(x)']) }
  const run = (first, latest, evidence) => pickQuestion({ first: FIRST, latest: LATEST, markers, firstAnswers: first, latestAnswers: latest, evidence, edits: [small, big, old] })
  // 1. Search missed a field, or the model lacked the definition (nothing to find): either comes before neither.
  assert.equal(run([q('plain'), q('missed', { retrieval_group: 'missed_wrong' })], [r('plain', 'f3'), r('missed', 'f4')], [aim('plain', 'c3', 5, 0), aim('missed', 'c4', 5, 0)]).qid, 'missed')
  const lacked = run([q('plain'), q('lacked', { retrieval_group: 'not_checkable', retrieval_state: 'nothing_to_find' })], [r('plain', 'f3'), r('lacked', 'f4')], [aim('plain', 'c3', 5, 0), aim('lacked', 'c4', 5, 0)])
  assert.deepEqual([lacked.qid, lacked.nothing, lacked.missed], ['lacked', true, false])
  // 2. Then the change that adds the fewest lines, so the ringed change is easy to read: c3 adds 1, c4 adds 4.
  assert.equal(run([q('a'), q('b')], [r('a', 'f4'), r('b', 'f3')], [aim('a', 'c4', 5, 0), aim('b', 'c3', 5, 0)]).qid, 'b')
  // 3. Then the newest change: c3 and c1 both add one line.
  assert.equal(run([q('a'), q('b')], [r('a', 'f1'), r('b', 'f3')], [aim('a', 'c1', 5, 0), aim('b', 'c3', 5, 0)]).qid, 'b')
  // 4. Then the question id, so the pick is stable.
  assert.equal(run([q('b'), q('a')], [r('b', 'f3'), r('a', 'f3')], [aim('b', 'c3', 5, 0), aim('a', 'c3', 5, 0)]).qid, 'a')
})
test('with nothing to find, the bubble says the model did not define the term, and names it', () => {
  const pick = { qid: 'summer', firstKey: 'k1', latestKey: 'k2', candidateId: 'c3', change: 'Quality change 2', firstVerdict: 'wrong', nothing: true, missed: null, lacks: ['summer'], addition: { name: 'is_summer_season', doc: true, kind: 'dimension' }, first: FIRST, latest: LATEST }
  const steps = qualitySteps(pick)
  assert.equal(steps[3].say, 'The model did not define `summer`, so there was no field for search to return, and the agent worked from other fields.')
  assert.deepEqual(steps[3].find, { guide: 'answer-needs' })
  assert.doesNotMatch(steps[3].say, /did not return/)
  // Two terms, and none stored.
  assert.match(qualitySteps({ ...pick, lacks: ['summer', 'customer'] })[3].say, /^The model did not define `summer` or `customer`,/)
  assert.match(qualitySteps({ ...pick, lacks: [] })[3].say, /^The model did not define a term the question rests on,/)
  // A search miss still names the field search did not return.
  assert.match(qualitySteps({ ...pick, nothing: false, missed: { need: 'n', name: 'site_count', kind: 'measure', source: 'observations' } })[3].say, /needed `site_count`.*Search did not return it/)
})
test('the guide credits only a change kept between its two measurements', () => {
  const base = { markers: QMARKERS, firstAnswers: [ans('a', 'wrong'), ans('b', 'wrong')], latestAnswers: [ans('a', 'right'), ans('b', 'right')], evidence: [aim('a', 'c1', 5, 0), aim('b', 'c3', 5, 0)] }
  const pick = (from, to, edit_between = true) => pickQuestion({ ...base, first: { ...FIRST, state_n: from }, latest: { ...LATEST, state_n: to, edit_between } })
  // Both models have change 1, so it did not move the answer: only change 3 was kept between the two.
  assert.equal(pick(1, 3).candidateId, 'c3')
  assert.equal(pick(null, 1).candidateId, 'c1')
  // The same model measured twice: an answer moved, and no change did it.
  assert.equal(pick(3, 3, false), null)
  // Only the latency change was kept between them, or the record does not say yet which model was measured.
  assert.equal(pick(1, 2), null)
  assert.equal(pick(null, null, null), null)
})
test('no question qualifies: the quality guide is hidden', () => {
  const base = { first: FIRST, latest: LATEST, markers: QMARKERS }
  // Wrong at the latest too.
  assert.equal(pickQuestion({ ...base, firstAnswers: [ans('a', 'wrong')], latestAnswers: [ans('a', 'wrong')], evidence: [aim('a', 'c1', 5, 0)] }), null)
  // No change aimed at it.
  assert.equal(pickQuestion({ ...base, firstAnswers: [ans('a', 'wrong')], latestAnswers: [ans('a', 'right')], evidence: [] }), null)
  // The change that aimed at it was not kept (no marker), or did not help.
  assert.equal(pickQuestion({ ...base, firstAnswers: [ans('a', 'wrong')], latestAnswers: [ans('a', 'right')], evidence: [aim('a', 'c9', 5, 0)] }), null)
  assert.equal(pickQuestion({ ...base, firstAnswers: [ans('a', 'wrong')], latestAnswers: [ans('a', 'right')], evidence: [aim('a', 'c1', 2, 2)] }), null)
  // Only one measurement, or none.
  assert.equal(pickQuestion({ ...base, latest: FIRST, firstAnswers: [ans('a', 'wrong')], latestAnswers: [ans('a', 'right')], evidence: [aim('a', 'c1', 5, 0)] }), null)
  assert.equal(pickQuestion({ ...base, first: null, firstAnswers: [], latestAnswers: [], evidence: [] }), null)
})
const CATS_DIFF = `diff --git a/m/feederwatch.malloy b/m/feederwatch.malloy
--- a/m/feederwatch.malloy
+++ b/m/feederwatch.malloy
@@ -30,6 +30,9 @@ source: observations is observations_base extend {
   measure:
     species_richness is count(species.species_level_code)
+
+    #(doc) Number of distinct sites that counted and reported cats.
+    sites_with_cats is count(site_id) { where: sites.has_cats }
 }
@@ -89,4 +92,7 @@ extend {
+    us_canada_state_count is count(state_province)
`
test('the part of a change the later answer used: a field it added that the later query names', () => {
  const later = "run: observations -> { where: season_label = '2023-24'; aggregate: sites_with_cats, site_count }"
  const earlier = 'run: sites -> { aggregate: described_site_count }'
  assert.deepEqual(usedAddition(CATS_DIFF, later, earlier), { name: 'sites_with_cats', file: 'm/feederwatch.malloy', doc: true, kind: 'measure', from: 4, to: 5 })
  // The later query uses nothing the change added: null, and the guide points at the change's summary instead.
  assert.equal(usedAddition(CATS_DIFF, 'run: observations -> { aggregate: site_count }', earlier), null)
  // A name the earlier query already used is not what the change gave it; a longer name is not a match.
  assert.equal(usedAddition(CATS_DIFF, later, 'run: x -> { aggregate: sites_with_cats }'), null)
  assert.equal(usedAddition(CATS_DIFF, 'run: x -> { aggregate: sites_with_cats_share }', ''), null)
  assert.equal(usedAddition(null, later, earlier), null)
})
test('the field search missed', () => {
  assert.deepEqual(missedField([{ need: 'dimension:observations:season', found: true }, { need: 'measure:observations:site_count', kind: 'measure', found: false }]),
    { need: 'measure:observations:site_count', name: 'site_count', kind: 'measure', source: 'observations' })
  assert.equal(missedField([{ need: 'dimension:observations:season', found: true }]), null)
})
test('the quality guide\'s steps say what really happened', () => {
  const pick = { qid: 'cats', firstKey: 'k1', latestKey: 'k9', candidateId: 'c3', change: 'Quality change 2', firstVerdict: 'wrong', first: FIRST, latest: LATEST,
    missed: { need: 'measure:observations:site_count', name: 'site_count', kind: 'measure', source: 'observations' }, addition: { name: 'sites_with_cats', file: 'm/f.malloy', doc: true, kind: 'measure', from: 3, to: 4 } }
  const steps = qualitySteps(pick)
  assert.equal(steps.length, 8)
  assert.equal(steps[0].say, 'This is the measurement before the change: 74 of 88 questions right on both of its two tries. Click the point to open it.')
  assert.deepEqual(steps[1].find, { guide: 'not-right', qid: 'cats' })
  assert.match(steps[3].say, /`site_count`, a measure on observations\. Search did not return it/)
  // The field search missed is not the one the change added: the step says so, and that the answer used the new one.
  assert.equal(steps[5].say, 'The field search missed was `site_count`. This change added another one, `sites_with_cats`, with a description that says what it counts. The later answer used the new one.')
  // What became of the missed field at the later answer is read from that answer's needs, never assumed.
  assert.equal(steps[6].say, 'Asked again at the latest measurement: right. The agent’s query used `sites_with_cats`.')
  assert.match(qualitySteps({ ...pick, lateNeeds: [{ need: 'measure:observations:sites_with_cats', found: true }] })[6].say, /The ways to answer it on the changed model do not read `site_count`\.$/)
  assert.match(qualitySteps({ ...pick, lateNeeds: [{ need: 'measure:observations:site_count', found: true }] })[6].say, /Search returned `site_count` this time\.$/)
  assert.match(qualitySteps({ ...pick, lateNeeds: [{ need: 'measure:observations:site_count', found: false }] })[6].say, /Search still did not return `site_count`: the agent got there with other fields\.$/)
  // The change added the very field search missed.
  assert.equal(qualitySteps({ ...pick, missed: { ...pick.missed, name: 'sites_with_cats' } })[5].say, 'This change added a new field, `sites_with_cats`, with a description that says what it counts. The later answer used it.')
  assert.deepEqual(steps[5].find, { diff: pick.addition })
  assert.equal(steps.at(-1).say, 'The loop does this for every question, and keeps a change only when more answers come out right: 74 → 86 of 88 here.')
  // No missed field and no addition the later answer used: the steps say so, and point at the change's summary.
  const plain = qualitySteps({ ...pick, missed: null, addition: null })
  assert.equal(plain[3].say, 'Search returned everything this answer needed. The agent still built the answer wrong.')
  assert.deepEqual(plain[5].find, { guide: 'change-lead', title: true })
  assert.equal(plain[6].say, 'Asked again at the latest measurement: right.')
})
const LFIRST = { open_run_id: 'l-1', p50_ms: 709 }
const LLATEST = { open_run_id: 'l-3', p50_ms: 26 }
const tm = (query_id, median_ms, times_run, extra = {}) => ({ query_id, median_ms, times_run, weighted_ms: median_ms * times_run, query_text: `run: ${query_id}`, ...extra })
const lpair = (query_id, candidate_id, extra = {}) => ({ query_id, candidate_id, candidate_run_id: `${candidate_id}-run`, base_table_id: null, candidate_table_id: 'tbl', same_rows: true, candidate_ms: 51, ...extra })
test('the latency guide follows the query that took the most time, made fast by a kept change\'s table', () => {
  const firstTimings = [tm('country', 11477, 40), tm('heavy', 16234, 3), tm('season', 3859, 40)]
  const latestTimings = [tm('country', 52, 40, { stored_table: 'database' }), tm('heavy', 16000, 3), tm('season', 20, 40, { stored_table: 'database' })]
  const markers = [{ kind: 'latency', candidate_id: 'c1', change_n: 2, candidate_name: 'Latency change 1: tables' }, { kind: 'latency', candidate_id: 'c4', change_n: 4, candidate_name: 'Latency change 3: more' }]
  const pairs = [lpair('country', 'c4', { base_table_id: 'tbl' }), lpair('country', 'c1'), lpair('season', 'c1'), lpair('heavy', 'c9')]
  const q = pickSlowQuery({ first: LFIRST, latest: LLATEST, firstTimings, latestTimings, pairs, markers })
  assert.equal(q.queryId, 'country') // heavy is slower each time, but takes less of the day, and is still live
  assert.equal(q.candidateId, 'c1') // the change that first stored it, not a later one that kept the table
  assert.equal(q.change, 'Latency change 1')
  assert.equal(q.firstMs, 11477)
  assert.equal(q.latestMs, 52)
  // Nothing answered from a table at the latest: no guide.
  assert.equal(pickSlowQuery({ first: LFIRST, latest: LLATEST, firstTimings, latestTimings: latestTimings.map((x) => ({ ...x, stored_table: null })), pairs, markers }), null)
  // A table that changed the rows does not count.
  assert.equal(pickSlowQuery({ first: LFIRST, latest: LLATEST, firstTimings, latestTimings, pairs: pairs.map((p) => ({ ...p, same_rows: false })), markers }), null)
  assert.equal(pickSlowQuery({ first: LFIRST, latest: LFIRST, firstTimings, latestTimings, pairs, markers }), null)
  assert.equal(allSameRows(pairs, 'c1', 'c1-run'), true)
  assert.equal(allSameRows([...pairs, lpair('x', 'c1', { same_rows: false })], 'c1', 'c1-run'), false)
  assert.equal(allSameRows(pairs, 'nobody', null), null)
  const steps = latencySteps({ ...q, first: LFIRST, latest: LLATEST, same: true, annotation: { line: '#(materialize) freshness.window="24h"', on: 'the checklists source', file: 'f', from: 1, to: 3 } })
  assert.equal(steps.length, 6)
  assert.equal(steps[1].say, 'This query took the most time: 11.5 s each time, 40 times a day. Next, the change that made it fast.')
  assert.equal(steps[3].say, 'This is what it added to the model: `#(materialize)` on the checklists source. Publisher builds a table from it and answers the query from that table.')
})
const TABLE_DIFF = `diff --git a/d/feederwatch.malloy b/d/feederwatch.malloy
--- a/d/feederwatch.malloy
+++ b/d/feederwatch.malloy
@@ -28,6 +28,7 @@ source: observations is observations_base extend {
   measure:
+    #(rollup) grain=["season"] freshness.window="24h"
     species_richness is count(species.species_level_code)
@@ -61,6 +62,7 @@ source: observations is observations_base extend {
+  #(materialize) freshness.window="24h"
   #(doc) Birds of prey by season.
   view: raptor_seasons is {
@@ -123,6 +128,7 @@ source: observations is observations_base extend {
+#(materialize) freshness.window="24h"
 #(doc) FeederWatch checklists: one row per checklist.
 source: checklists is (
`
test('the annotation that built the table answering a query', () => {
  const builds = [{ source: 'checklists', kind: 'persist', query_ids: 'cl-a,country' }, { source: 'observations__raptor_seasons__view', kind: 'persist', query_ids: 'raptors' }, { source: 'observations__rollup__season_ab12cd34', kind: 'rollup', query_ids: 'rich' }]
  assert.deepEqual(annotationFor(TABLE_DIFF, builds, 'country'), { line: '#(materialize) freshness.window="24h"', on: 'the checklists source', file: 'd/feederwatch.malloy', from: 9, to: 11 })
  assert.equal(annotationFor(TABLE_DIFF, builds, 'raptors').on, 'the raptor_seasons view')
  assert.equal(annotationFor(TABLE_DIFF, builds, 'rich').on, 'a measure on observations')
  assert.equal(annotationFor(TABLE_DIFF, builds, 'nobody'), null)
})

test('a field named only in a returned source’s description is found, and the page says it was not returned as a field', async () => {
  const { neededRows, neededHeadline } = await import('./words.js')
  // The recorded right answer to the cats question: site_count was delivered "in_docs" (score_retrieval.py).
  const needs = [{ need: 'measure:observations:site_count', kind: 'measure', found: true, delivery: 'in_docs' },
    { need: 'dimension:sites:has_cats', kind: 'dimension', found: true, delivery: 'exact' }]
  const targets = [{ seq: 1, target_index: 1, target_type: 'dimension', search_text: 'cats present' }, { seq: 1, target_index: 3, target_type: 'measure', search_text: 'number of sites' }]
  const hits = [{ seq: 1, target_index: 1, entity_id: 'dimension:sites:has_cats' }, { seq: 1, target_index: 0, entity_id: 'source:observations:observations' },
    { seq: 1, target_index: 3, entity_id: 'measure:sites:described_site_count' }]
  const rows = neededRows(needs, targets, hits)
  assert.equal(rows[0].found, true)
  assert.equal(rows[0].text, 'Not returned as a field. Its name is in the description of the observations source, which search returned, and that counts as found.')
  assert.equal(neededHeadline(rows), 'Search returned 1 of the 2 things the answer needed. The other one, site_count, is named in the description of a source it returned, which counts as found.')
  assert.equal(neededHeadline([rows[1]]), 'Search returned the one thing the answer needed.')
  assert.equal(neededHeadline([{ found: false }, rows[1]]), 'Search missed 1 of the 2 things the answer needed.')
  assert.equal(neededHeadline([]), null)
})

test('a measurement is all its tries, and a link to it opens its first try', async () => {
  const { measurementTries, firstMeasurement, latestMeasurement, measurementOfTry, tryPlace, failuresCard } = await import('./words.js')
  const rows = [{ open_run_id: 'q-1a', try_run_ids: 'q-1a,q-1b', right_tries: '81, 74', right_every: 74, answers: 88, is_first: true },
    { open_run_id: 'q-2a', try_run_ids: 'q-2a,q-2b', right_tries: '87, 86', right_every: 86, answers: 88, is_latest: true }]
  assert.deepEqual(measurementTries(rows[1]), ['q-2a', 'q-2b'])
  assert.deepEqual(measurementTries({ open_run_id: 'r' }), ['r'])
  assert.equal(firstMeasurement(rows).opens, 'q-1a')
  assert.equal(latestMeasurement(rows).opens, 'q-2a')
  assert.equal(latestMeasurement([]), null)
  const m = measurementOfTry(rows, 'q-2b')
  assert.equal(m.index, 1)
  assert.equal(tryPlace(m).join(''), 'This is try 2 of 2 of one measurement. Try 1 got 87 of 88 right; the measurement counts a question right only when every try got it right: 86 of 88.')
  assert.equal(tryPlace(measurementOfTry([{ open_run_id: 'x' }], 'x')), null)
  assert.equal(measurementOfTry(rows, 'nope'), null)
  // Whole answers over the tries, never half a one.
  assert.deepEqual(failuresCard(3, 1, 2).numbers, [['Not right, over two tries', '3'], ['Of those, search missed a field', '1']])
})

test('each group of questions counts right of all it asked, and always shows', async () => {
  const { groupsLine } = await import('./words.js')
  // The first measurement's try 1: one working question was unsure, so 62 were decided; the count is of the 63 asked.
  assert.equal(groupsLine([{ split: 'dev', passed: 57, scored: 62, questions: 63 }, { split: 'holdout', passed: 24, scored: 25, questions: 25 }]),
    'Working questions: 57 of 63 right + Holdout questions: 24 of 25 right.')
  // A small rerun with no answer decided in a group still says it.
  assert.equal(groupsLine([{ split: 'holdout', passed: 0, scored: 0, questions: 1 }, { split: 'dev', passed: 0, scored: 5, questions: 5 }]),
    'Working questions: 0 of 5 right + Holdout questions: 0 of 1 right.')
  assert.equal(groupsLine([{ split: 'dev', passed: 3, scored: 3, questions: 3 }, { split: 'all', passed: 3, scored: 3, questions: 3 }]), null)
})

test('the answers not right are every one but the right ones, each kind named', async () => {
  const { notRightWords, searchNotRightLine } = await import('./words.js')
  // Two tries of 88: 87 and 86 right; one wrong in try 1, one wrong and one left for a person in try 2.
  const tries = [{ answers: 88, passed: 87, scored: 88, unsure: 0, found_wrong: 1, missed_wrong: 0, found_neither: 0, missed_neither: 0 },
    { answers: 88, passed: 86, scored: 87, unsure: 1, found_wrong: 0, missed_wrong: 0, found_neither: 0, missed_neither: 1 }]
  assert.deepEqual(notRightWords(tries), { n: 3, text: '2 wrong, 1 left for a person' })
  assert.deepEqual(notRightWords([{ answers: 6, passed: 0, scored: 3, unsure: 1 }]), { n: 6, text: '3 wrong, 1 left for a person, 2 not scored' })
  assert.deepEqual(notRightWords([{ answers: 2, passed: 2, scored: 2, unsure: 0 }]), { n: 0, text: '' })
  const sum = { found_wrong: 1, missed_wrong: 0, found_neither: 0, missed_neither: 1 }
  assert.equal(searchNotRightLine(sum, 2), '2 answers not right at the latest measurement, over its two tries: 1 where a field was never returned, 1 where its calls returned the fields.')
  assert.equal(searchNotRightLine({ found_wrong: 1 }, 1), '1 answer not right at the latest measurement: 0 where a field was never returned, 1 where its calls returned the fields.')
})

test('a kept latency change leads with what got better, then what stayed the same; the keep rule is the loop’s', async () => {
  const { latencyMoves, movedBy, latencyKeepRule, latencyResult } = await import('./words.js')
  const LATENCY_KEEP_RULE = latencyKeepRule()
  // Latency change 3 of the recording: typical 25 → 26 ms, slowest 5% 2.02 s → 823 ms.
  const c = { kind: 'latency', status: 'kept', baseline_p50_ms: 25, confirm_p50_ms: 26, baseline_p95_ms: 2020, confirm_p95_ms: 823 }
  const r = latencyResult([{ query_id: 'a', base_ms: 4940, candidate_ms: 15 }, { query_id: 'b', base_ms: 19, candidate_ms: 19 }], new Set(['a', 'b']), new Set(), new Set(['b']))
  assert.equal(latencyMoves(c, r), 'With it, the slowest 5% went from 2.02 s to 823 ms and a query that ran live now reads a stored table (4.94 s → 15 ms). The typical query stayed about the same (25 ms → 26 ms).')
  assert.equal(movedBy(25, 30), 'same')   // 5 ms: under the 30 ms floor
  assert.equal(movedBy(200, 230), 'same') // 15%: inside the band
  assert.equal(movedBy(200, 250), 'slower')
  assert.equal(movedBy(2020, 823), 'faster')
  assert.match(LATENCY_KEEP_RULE, /slower by more than 20% and 30 ms/)
  assert.match(LATENCY_KEEP_RULE, /^A latency change is kept only when a stored table answered the queries it was aimed at/)
  assert.match(LATENCY_KEEP_RULE, /a query it was aimed at got faster by more than 20% and 30 ms and its own measured noise \(with no query named, the typical query the change could touch did\)/)
  assert.match(LATENCY_KEEP_RULE, /every query it was aimed at was measured in both replays/)
  assert.match(LATENCY_KEEP_RULE, /with the same answers and nothing measurably faster it is undecided, not kept\./)
  assert.doesNotMatch(LATENCY_KEEP_RULE, /written reason/)
})

test('an agent’s answer is read from its markdown, as blocks and inline runs, never as HTML', async () => {
  const { mdBlocks, mdInline } = await import('./words.js')
  const text = '**6,899 sites** reported cats.\n\n| has_cats | sites |\n|---|---|\n| true | 6,899 |\n\nFinal query:\n\n```malloy\nrun: sites -> {\n  where: season = 2023\n}\n```\n\n- one *two*\n- `three`\n\n## Done'
  const b = mdBlocks(text)
  assert.deepEqual(b.map((x) => x.t), ['p', 'table', 'p', 'code', 'ul'])
  assert.deepEqual(b[1], { t: 'table', head: ['has_cats', 'sites'], rows: [['true', '6,899']] })
  assert.equal(b[3].lang, 'malloy')
  assert.equal(b[3].v, 'run: sites -> {\n  where: season = 2023\n}')
  assert.deepEqual(mdInline('**6,899 sites** in `sites`, *about* <b>x</b>'), [{ t: 'b', v: '6,899 sites' }, { t: 'text', v: ' in ' }, { t: 'code', v: 'sites' }, { t: 'text', v: ', ' }, { t: 'i', v: 'about' }, { t: 'text', v: ' <b>x</b>' }])
  // A trailing label with nothing after it is dropped.
  assert.deepEqual(mdBlocks('The answer is 5.\n\nFinal query:\n').map((x) => x.t), ['p'])
  assert.deepEqual(mdBlocks('site_count and has_cats').map((x) => x.v), ['site_count and has_cats'])
})

test('an issue’s title is never cut mid-word', async () => {
  const { issueWords } = await import('./words.js')
  assert.equal(issueWords('q-1a:model-gap-fox-sparrow-species-level-grouping-vs-plain-entr'), 'Model gap fox sparrow species level grouping vs plain…')
  assert.equal(issueWords('q-1a:count-measures-unrequested-under-dimension-only-targets'), 'Count measures unrequested under dimension only targets')
})

test('a simulator’s set of tables reads as words, not its id', async () => {
  const { optionWords } = await import('./words.js')
  assert.equal(optionWords('rollup-observations-SUB_ID-count_month-season'), 'A rollup of observations by SUB_ID, count_month and season')
  assert.equal(optionWords('answer-stored-result-of-widespread-species'), 'The stored result of widespread-species')
  assert.equal(optionWords('materialized-species-all'), 'species, stored whole')
  assert.equal(optionWords('fastest'), 'fastest')
})

test('where questions came from reads as a sentence', async () => {
  const { originWords } = await import('./words.js')
  assert.equal(originWords(13, 'written 2026-12-10 to fill the pattern pairs'), '13 questions written on Dec 10, 2026 to fill the pattern pairs')
  assert.equal(originWords(40, 'as-received/questions.jsonl'), '40 questions from as-received/questions.jsonl')
  assert.equal(originWords(1, ''), '1 question, source not recorded')
})

test('a latency change refused as slower is said as slower first, its worst query named', async () => {
  const { notKeptSentence } = await import('./words.js')
  const pairs = [{ query_id: 'map', query_text: 'run: observations -> busiest_map_cells', base_ms: 19, candidate_ms: 5630, same_rows: true, move: 'slower' },
    { query_id: 'sp', query_text: 'run: observations -> state_profile', base_ms: 16300, candidate_ms: 16200, same_rows: false, move: 'within' },
    { query_id: 'n', query_text: 'run: x -> y', base_ms: 25, candidate_ms: 30, same_rows: true, move: 'within' }]
  assert.equal(notKeptSentence(pairs, null, 'slower'), 'Not kept: with its tables one query was slower beyond the band, the floor and its own measured noise: ‘run: observations -> busiest_map_cells’, 19 ms → 5.63 s.')
  assert.match(notKeptSentence(pairs, null, 'rows_changed'), /returned different rows/)
})

test('a latency change dropped as slower names the queries the keep rule counted, with their calls', async () => {
  const { notKeptSentence } = await import('./words.js')
  // FeederWatch run 2: the page said "4 queries were slower, the worst state_profile". The rule counted 2, and
  // state_profile was not one: its rows differ from call to call. The stored `move` is the rule's, noise included.
  const pairs = [{ query_id: 'sp', query_text: 'run: observations -> state_profile', base_ms: 7920, candidate_ms: 10816, same_rows: false, move: 'slower' },
    { query_id: 'top3', query_text: 'run: observations -> top3', base_ms: 6374, candidate_ms: 8529, same_rows: true, move: 'within' },
    { query_id: 'wide', query_text: 'run: observations -> widespread', base_ms: 2124, candidate_ms: 2747, same_rows: true, move: 'slower',
      base_min_ms: 2065, base_max_ms: 2660, candidate_min_ms: 2670, candidate_max_ms: 2810 }]
  assert.equal(notKeptSentence(pairs, null, 'slower'),
    'Not kept: with its tables one query was slower beyond the band, the floor and its own measured noise: ‘run: observations -> widespread’, 2.12 s → 2.75 s; its timed calls took 2.06–2.66 s before and 2.67–2.81 s with the tables.')
})

test('a replay in a pair is not set apart, and one set apart claims nothing about its session', async () => {
  const { unpairedReplays, unpairedLine } = await import('./words.js')
  const replays = ['l-1', 'l-2', 'l-3', 'l-4'].map((run_id) => ({ run_id, usable_replay: true }))
  // l-2 is c1's base, l-3 its confirm; l-1 measured the noise beside them.
  const got = unpairedReplays(replays, [{ confirm_run_id: 'l-3' }], [{ candidate_id: 'c1', base_run_id: 'l-2', candidate_run_id: 'l-3' }])
  assert.deepEqual(got.map((m) => m.run_id), ['l-1', 'l-4'])
  assert.doesNotMatch(unpairedLine, /session/)
  assert.match(unpairedLine, /noise/)
})

test('the latency keep rule says the measured noise', async () => {
  const { latencyKeepRule, latencyRules } = await import('./words.js')
  assert.match(latencyKeepRule(), /slower by more than 20% and 30 ms and, for a query answered live, its own measured noise/)
  assert.match(latencyRules(null, [])[2], /20% and 30 ms and, for a query answered live, its own measured noise/)
  // The owner's ruling L5: a query the change cannot have touched is the noise.
  for (const said of [latencyKeepRule(), latencyRules(null, [])[2]]) {
    assert.match(said, /a query answered live whose SQL did not change cannot have been touched(:|, so) its move is the machine’s noise/i)
  }
})

test('mdBlocks always ends, whatever a code fence looks like', async () => {
  const { mdBlocks } = await import('./words.js')
  // A fence whose opener carries two words used to match no rule and never move on: the page hung.
  const twoWords = mdBlocks('Answer:\n```malloy example\nrun: a -> b\n```\ndone')
  assert.deepEqual(twoWords.map((x) => x.t), ['p', 'code', 'p'])
  assert.equal(twoWords[1].lang, 'malloy')
  assert.equal(twoWords[1].v, 'run: a -> b')
  // An unclosed fence takes the rest; a tilde fence with a label works the same.
  assert.deepEqual(mdBlocks('x\n```sql\nselect 1').map((x) => x.t), ['p', 'code'])
  assert.deepEqual(mdBlocks('~~~ a b\nx\n~~~').map((x) => x.t), ['code'])
  // Inline triple backticks on one line are text, not a fence, and still end.
  assert.deepEqual(mdBlocks('```code``` then words').map((x) => x.t), ['p'])
})

test('the app retypes no rule number: each comes from rules.json', async () => {
  // A number the keep rule owns is read through rule(), never written into words.js again.
  const src = readFileSync(new URL('./words.js', import.meta.url), 'utf8')
  for (const [name, re] of [['the band', /\b0\.2\b|\b20%/], ['the floor', /\b10 ms\b/], ['timed repeats', /\bTIMED_RUNS\b|three timed|timed 3 times/],
    ['the judge-check limit', /\b10%/], ['the band constant', /\bLATENCY_BAND\b|\bMIN_DELTA_MS\b|\bMOVED_RATIO\b/]]) {
    assert.doesNotMatch(src, re, `words.js retypes ${name}`)
  }
  assert.equal(rule('latency_band'), 0.2)
  const { GLOSSARY } = await import('./words.js')
  const band = GLOSSARY.find((g) => g.term === 'Noise band').plain
  assert.match(band, new RegExp(`${Math.round(rule('latency_band') * 100)}% of its old time and by more than ${rule('min_delta_ms')} ms`))
  // Changing the data changes the words: nothing is retyped.
  setRules({ ...JSON.parse(readFileSync(new URL('./rules.json', import.meta.url), 'utf8')), numbers: { ...JSON.parse(readFileSync(new URL('./rules.json', import.meta.url), 'utf8')).numbers, latency_band: 0.3 } })
  assert.match(GLOSSARY.find((g) => g.term === 'Noise band').plain, /30% of its old time/)
  setRules(JSON.parse(readFileSync(new URL('./rules.json', import.meta.url), 'utf8')))
  // Owner words and gate words are data too: Diagnose's and R's, through rules.json.
  const { OWNER, GATE_WORDS } = await import('./words.js')
  const rules = JSON.parse(readFileSync(new URL('./rules.json', import.meta.url), 'utf8'))
  assert.equal(OWNER['package-skill'], rules.owners['package-skill'])
  assert.equal(GATE_WORDS.max_tries, rules.gates.max_tries)
  assert.doesNotMatch(src, /The search tool|states a working question/, 'words.js retypes an owner or gate word')
})

// ---- Score's one line (eval-loop/scripts/boxes/score_rules.py score_line), the words R prints ----
test('the app says a measurement the way R does, and names what is neither right nor wrong', async () => {
  const { scoreLine, qualityScoreLine, measurementScoreLine, runChange } = await import('./words.js')
  // One try of 12: 8 right, 2 wrong, 2 with no verdict.
  // What was left out of the rate is said only when something was: a count of zero is no sentence.
  assert.equal(scoreLine({ right: 8, asked: 12, decided: 10, unsure: 0 }), '8 of 12 right; the rate is 8 of 10 (80%)')
  assert.equal(scoreLine({ right: 8, asked: 12, decided: 10, unsure: 2 }), '8 of 12 right; the rate is 8 of 10 (80%); left out of the rate: 2 unsure')
  assert.equal(scoreLine({ right: 0, asked: 1, decided: 0, unsure: 1 }), '0 of 1 right; no answer was right or wrong, so no rate; left out of the rate: 1 unsure')
  // From its answers, as the measurement page has them: a person's override wins, as verdictKey says.
  const ans = [...Array(8)].map(() => ({ outcome: 'right' })).concat([{ outcome: 'no verdict' }, { outcome: 'no verdict' }, { outcome: 'wrong' }, { outcome: 'wrong' }])
  assert.equal(measurementScoreLine(ans), '8 of 12 right; the rate is 8 of 10 (80%).')
  // A check of two tries: the headline is its questions right on every try; beside it, what the tries left out of
  // the rate, in whole answers over the tries, in R check's words.
  const pt = { answers: 12, tries: 2, right_every: 8, right_total: 17, decided_total: 21, unsure_total: 1, is_latest: true }
  assert.equal(scoreLine({ unsure: 1 }, 0, 2), 'over its two tries, 1 unsure were left out of the rate')
  assert.equal(qualityScoreLine([pt]), 'At the latest measurement, over its two tries, 1 unsure were left out of the rate.')
  assert.equal(qualityScoreLine([{ answers: 12, right_every: 8 }]), null)
  assert.equal(runChange([{ ...pt, workflow_run_id: 'w' }], 'w', 'quality'), 'answers right 8 of 12; over its two tries, 1 unsure were left out of the rate')
  assert.equal(runChange([{ check_key: '1', answers: 12, right_every: 6, workflow_run_id: 'w' }, { ...pt, compared_with: '1', workflow_run_id: 'w' }], 'w', 'quality'),
    'answers right 6 → 8 of 12; at the latest, over its two tries, 1 unsure were left out of the rate')
  // With no unsure answer over the tries there is nothing to say beside the number: no line on the Overview, and
  // an improve run's line ends at its numbers.
  const clean = { ...pt, unsure_total: 0 }
  assert.equal(scoreLine({ unsure: 0 }, 0, 2), null)
  assert.equal(qualityScoreLine([clean]), null)
  assert.equal(runChange([{ ...clean, workflow_run_id: 'w' }], 'w', 'quality'), 'answers right 8 of 12')
  assert.equal(runChange([{ check_key: '1', answers: 12, right_every: 6, workflow_run_id: 'w' }, { ...clean, compared_with: '1', workflow_run_id: 'w' }], 'w', 'quality'), 'answers right 6 → 8 of 12')
  // A measurement of one try keeps the whole line, in whole answers already.
  const one = { answers: 12, tries: 1, right_every: 8, right_total: 8, decided_total: 10, unsure_total: 0, is_latest: true }
  assert.equal(qualityScoreLine([one]), 'At the latest measurement: the rate is 8 of 10 (80%).')
})

test('a set that grew is never said as progress, and a kept edit is said from the two checks that show it', async () => {
  const { qualityHeadWords, setChangeLine, keptEditLine, splitLine, runChange } = await import('./words.js')
  const said = (points) => { const w = qualityHeadWords(points); return w.only ? `${w.parts[0]}${w.latest}${w.parts[1]}` : `${w.parts[0]}${w.first}${w.parts[1]}${w.latest}${w.parts[2]}` }
  // The rows quality_history gives (history_malloy_test.py set_grew): the model did not change, the set grew.
  const old = { check_key: 'r1|1', workflow_run_id: 'r1', started_at: '2026-12-10T01:00:00Z', answers: 12, right_every: 10, working_answers: 12, working_right_every: 10, state_label: 'Before any change' }
  const grown = { ...old, check_key: 'r2|1', workflow_run_id: 'r2', started_at: '2026-12-13T01:00:00Z', answers: 16, right_every: 13, working_answers: 16, working_right_every: 13, set_change: 'grew', answers_before: 12, is_latest: true }
  assert.equal(said([old, grown]), 'Answers right: 13 of 16 at the latest measurement.')
  assert.equal(setChangeLine([old, grown]), 'The set grew from 12 to 16 questions at the check of Dec 13, 01:00, so the checks before it are not compared with it.')
  assert.equal(splitLine([old, grown], 'working'), 'Working questions: 13 of 16')
  assert.equal(keptEditLine([old, grown]), null)
  // Then an edit is kept, checked on the same 16.
  const edited = { ...grown, check_key: 'r2|2', started_at: '2026-12-13T03:00:00Z', right_every: 15, set_change: null, answers_before: 16, compared_with: 'r2|1', edit_between: true, state_label: 'With Quality change 1: edit 1' }
  const all = [old, { ...grown, is_latest: false }, edited]
  assert.equal(said(all), 'Answers right went from 13 of 16 to 15 of 16, on the same questions and goldens.')
  assert.equal(keptEditLine(all), 'With Quality change 1: 15 of 16 right, against 13 of 16 before it, on the same questions and goldens (the checks of Dec 13, 01:00 and Dec 13, 03:00).')
  // The same model checked again is no progress either.
  assert.equal(said([{ ...grown, is_latest: false }, { ...edited, edit_between: false }]), 'Answers right: 13 of 16 at the check before and 15 of 16 at the latest, on the same questions and goldens, with no change kept between them.')
  // An improve run whose set grew says only the checks that may be compared.
  assert.equal(runChange(all.map((p) => ({ ...p, workflow_run_id: 'r' })), 'r', 'quality'), 'answers right 13 → 15 of 16; the set grew from 12 to 16 questions during the run, and the checks before that are not compared')
})

test('a change in which questions could be scored is never said as progress', async () => {
  const { qualityHeadWords, setChangeLine, qualityPointTip, runChange } = await import('./words.js')
  // The rows quality_history gives (history_malloy_test.py scored_changed): three goldens were verified between the checks.
  const a = { check_key: '1', workflow_run_id: 'w', started_at: '2026-12-11T01:00:00Z', answers: 16, right_every: 10, state_label: 'Before any change' }
  const b = { ...a, check_key: '2', started_at: '2026-12-12T01:00:00Z', right_every: 13, set_change: 'scored', scored_more: 3, answers_before: 16, compared_with: null, is_latest: true }
  assert.equal(qualityHeadWords([a, b]).only, true)
  assert.equal(setChangeLine([a, b]), '3 more questions could be scored at the check of Dec 12, 01:00, so the checks before it are not compared with it.')
  assert.equal(runChange([a, b], 'w', 'quality'), 'answers right 13 of 16; 3 more questions could be scored during the run, and the checks before that are not compared')
  assert.equal(qualityPointTip(b).at(-1), '3 more questions could be scored: not compared with the point before.')
  assert.match(setChangeLine([a, { ...b, scored_more: -1 }]), /^1 fewer question could be scored at /)
  assert.match(setChangeLine([a, { ...b, scored_more: 0 }]), /^Different questions could be scored at /)
})

test('a set that changed and changed back is said as the headline compares it', async () => {
  const { qualityHeadWords, setChangeLine, runChange } = await import('./words.js')
  const p = (k, d, o) => ({ check_key: k, workflow_run_id: 'w', started_at: `2026-12-1${d}T01:00:00Z`, answers: 12, right_every: 10, ...o })
  const pts = [p('a', 0), p('b', 1, { answers: 16, right_every: 13, set_change: 'grew', answers_before: 12 }), p('c', 2, { right_every: 11, set_change: 'shrank', answers_before: 16, compared_with: 'a', edit_between: false, is_latest: true })]
  assert.deepEqual([qualityHeadWords(pts).first, qualityHeadWords(pts).latest], ['10 of 12', '11 of 12'])
  assert.equal(setChangeLine(pts), 'The set shrank from 16 to 12 questions at the check of Dec 12, 01:00, back to the same questions and goldens as the check of Dec 10, 01:00. Those two are compared, and the checks between them are not.')
  assert.equal(runChange(pts, 'w', 'quality'), 'answers right 10 → 11 of 12; the set shrank from 16 to 12 questions during the run, back to the same questions and goldens as the check of Dec 10, 01:00')
})

test('the cause of a search miss is said in the rules’ words, never as its code', async () => {
  const { searchCauseWords } = await import('./words.js')
  const rules = JSON.parse(readFileSync(new URL('./rules.json', import.meta.url), 'utf8'))
  assert.equal(searchCauseWords('never_asked'), rules.search.causes.never_asked.words)
  assert.equal(searchCauseWords('never_asked; sibling_won'), `${rules.search.causes.never_asked.words}; ${rules.search.causes.sibling_won.words}`)
  // A code the rules do not hold is shown, without its underscores, and nothing is said of nothing.
  assert.equal(searchCauseWords('some_new_cause'), 'some new cause')
  assert.equal(searchCauseWords(''), '')
  for (const c of ['asked_other_kind', 'never_asked', 'ranked_below_cut', 'sibling_won', 'not_indexed', 'needs_absence', 'outside_data', 'server_cut', 'no_trace']) {
    assert.ok(rules.search.causes[c].words && rules.search.causes[c].owner && rules.search.causes[c].fix, c)
  }
})

// ---- The search check ----
test('the search check is said from rules.json and the stored rows, and a record without one says so once', async () => {
  const { NO_SEARCH_CHECK, LOOPS_LINE, searchStatusLabel, searchStatusWords, searchFound, searchBarLine, searchCountLine, avoidedLine, searchStateWords, searchCard, WAITING_LABEL } = await import('./words.js')
  const rules = JSON.parse(readFileSync(new URL('./rules.json', import.meta.url), 'utf8'))
  assert.equal(NO_SEARCH_CHECK, 'No search check was recorded for this run.')
  assert.match(LOOPS_LINE, /quick check, which pays for no full run, and a full check\. The quick one comes first/)
  assert.deepEqual(['first_search', 'later_search', 'listing', 'never', 'no_route', 'undecided'].map(searchStatusLabel),
    ['found by the first search', 'needed a second search', 'needed a listing', 'never returned', 'no field to search for', 'not judged'])
  assert.equal(searchStatusWords('never'), rules.search.statuses.never.words)
  assert.deepEqual(['first_search', 'later_search', 'listing', 'never', 'no_route', 'undecided'].map(searchFound), [true, false, false, false, false, false])
  // The bar's numbers are rules.json's, never retyped.
  assert.ok(searchBarLine().includes(`${rules.search.bar.gain_points} points`))
  assert.ok(searchBarLine().includes(`${rules.search.bar.gain_items} more questions`))
  const base = { working_found: 9, working_items: 12, first_search: 9, later_search: 0, listing: 0, never: 2, no_route: 0, undecided: 1 }
  // Every status is counted, so the counts add up to the questions.
  assert.equal(searchCountLine(base), 'Every question, by the worst search outcome of any of its stored tries: 9 found by the first search, 0 needed a second search, 0 needed a listing, 2 never returned, 0 no field to search for, 1 not judged.')
  assert.equal(searchCountLine({ base_first_search: 2, base_later_search: 6, base_listing: 1, base_never: 3, base_no_route: 3, base_undecided: 0 }, 'base_'),
    'Every question, by the worst search outcome of any of its stored tries: 2 found by the first search, 6 needed a second search, 1 needed a listing, 3 never returned, 3 no field to search for, 0 not judged.')
  assert.equal(searchCountLine({}), null)
  assert.equal(avoidedLine(3), '3 changes were dropped at the search check, so 3 answer checks were not paid for.')
  assert.equal(avoidedLine(1), '1 change was dropped at the search check, so 1 answer check was not paid for.')
  assert.equal(avoidedLine(0), 'No change was dropped at the search check.')
  assert.equal(avoidedLine(null), null)
  assert.match(searchStateWords({ state: 'dropped', reason_code: 'aimed_items_improve' }),
    /^Dropped at the search check, with no answer run paid for: search did not get better for the questions it was aimed at\. No answer run was paid for it\.$/)
  assert.equal(searchStateWords({ state: 'answer_dropped', answer_reason_code: 'lost_at_confirm' }),
    'Passed the search check, then its answer check dropped it: kept at search but its answer check lost a question that passed before. It is not kept.')
  const waiting = searchStateWords({ state: 'waiting' })
  assert.match(waiting, /Waiting for its answer check/)
  assert.match(waiting, /not kept for good until the answer check keeps it/)
  assert.match(WAITING_LABEL, /waiting for its answer check/)
  assert.deepEqual(searchCard(null, null), { numbers: [], say: NO_SEARCH_CHECK })
  assert.deepEqual(searchCard(base, 3).numbers, [['Found by the first search, every try', '9 of 12'], ['Answer checks saved', '3']])
  for (const text of [searchCountLine(base), avoidedLine(3), waiting, searchBarLine()]) assert.doesNotMatch(text, /undefined|NaN|—/)
})
test('a change kept at search says whether it reached the bar, from the stored rows', async () => {
  const { searchBarState, runLead } = await import('./words.js')
  const row = { working_found: 10, working_items: 10, loop_base_found: 7, loop_base_items: 10, loop_lost: 0, bar_reached: true }
  assert.equal(searchBarState(row), 'The first search now finds 10 of 10 working questions on every stored try, against 7 of 10 at the base, with none lost. That reaches the bar: the gain is worth an answer check. Search edits go on while a search finding is open.')
  assert.match(searchBarState({ ...row, working_found: 8, bar_reached: false }), /has not reached the bar yet\. The gain is worth an answer check once/)
  assert.match(searchBarState({ ...row, loop_lost: 1, bar_reached: false }), /with 1 question lost\./)
  assert.match(searchBarState({ ...row, state: 'answer_checked' }), /That reached the bar: the gain was worth an answer check\.$/)
  assert.equal(searchBarState({}), null)
  assert.match(runLead([{ candidate_id: 'c1', title: 'Change 2', status: 'waiting', kind: 'quality' }]), /kept none\. Change 2 passed the search check and waits for its answer check\.$/)
})

test('the Search page names the change that ended the search phase early, with its stored reason', async () => {
  const { searchEndedBy } = await import('./words.js')
  const cands = [{ candidate_id: 'c1', gates: 'search_first', why: 'both findings are one wording' }, { candidate_id: 'c2', gates: 'max_tries', why: 'more tries' },
    { candidate_id: 'c3', gates: 'judge_mixed,search_open', why: 'the city is in no table' }, { candidate_id: 'c4', gates: 'search_first', why: '' }]
  assert.deepEqual(searchEndedBy(cands).map((c) => c.candidate_id), ['c1', 'c3'])
})

test('a question is wrong only on its fails: a try the judges were not sure of is neither, and said so', async () => {
  const { wrongOfTries } = await import('./words.js')
  assert.equal(wrongOfTries(1, 2, 3), '1 of 3 tries, 1 neither right nor wrong')
  assert.equal(wrongOfTries(2, 2, 3), '2 of 3 tries')
  assert.equal(wrongOfTries(0, 0, 1), '0 of 1 try')
})

test('every name app.js imports from a local module is exported by it, or the app does not load', async () => {
  const app = readFileSync(new URL('./app.js', import.meta.url), 'utf8')
  const imports = [...app.matchAll(/^import\s*\{([^}]*)\}\s*from\s*'(\.\/[^']+)'/gms)]
  assert.ok(imports.length >= 2)
  for (const [, names, file] of imports) {
    if (file.startsWith('./kit/')) continue // the kit needs a browser
    const mod = await import(file)
    const missing = names.split(',').map((n) => n.trim().split(/\s+as\s+/)[0]).filter((n) => n && !(n in mod))
    assert.deepEqual(missing, [], `${file} does not export: ${missing.join(', ')}`)
  }
})

// ---- The FeederWatch latency run (latency-run-1) ----
test('a move a wide band hides is said with its numbers and that the rule did not count it', async () => {
  const { latencyMoves, latencySentence } = await import('./words.js')
  // Run 1: band 0.99, typical 566 ms -> 14 ms was printed "stayed about the same".
  const c = { kind: 'latency', status: 'kept', baseline_p50_ms: 566, confirm_p50_ms: 14, baseline_p95_ms: 25257, confirm_p95_ms: 927, latency_band: 0.99, min_delta_ms: 10 }
  const said = latencyMoves(c)
  assert.doesNotMatch(said, /about the same/)
  assert.equal(said, 'The typical query went from 566 ms to 14 ms and the slowest 5% from 25.3 s to 927 ms: inside this run’s band of 99% of the old time, so the keep rule did not count either as a move.')
  assert.doesNotMatch(latencySentence({ kept: true, label: 'confirmed', latency_band: 0.99, min_delta_ms: 10, before: { p50: 566, p95: 25257 }, after: { p50: 14, p95: 927 } }), /about the same/)
})

test('a run opens with the base of the change it then reports', async () => {
  const { runLead } = await import('./words.js')
  const l = [{ candidate_id: 'a', kind: 'latency', status: 'dropped', reason: 'slower', baseline_p50_ms: 655, baseline_p95_ms: 8150 },
    { candidate_id: 'b', kind: 'latency', status: 'kept', baseline_p50_ms: 566, baseline_p95_ms: 25257, confirm_p50_ms: 14, confirm_p95_ms: 927 }]
  assert.match(runLead(l, (c) => c.candidate_id), /^Before its change the typical query took 566 ms and the slowest 5% 25.3 s\. /)
})

test('a confirm replay nobody published is not said to be of the published version', async () => {
  const c = { effect_kind: 'measured', effect_from: 'confirm', effect_unit: 'ms', status: 'kept', baseline_p50_ms: 566, confirm_p50_ms: 14 }
  assert.equal(effectText(c), 'typical query 566 ms → 14 ms, replayed here with its tables built')
  assert.equal(effectText({ ...c, status: 'published' }), 'typical query 566 ms → 14 ms on the published version')
})

test('a stored view is named as the view it stores', async () => {
  const diff = ['diff --git a/fw/feederwatch.malloy b/fw/feederwatch.malloy', '--- a/fw/feederwatch.malloy', '+++ b/fw/feederwatch.malloy',
    '@@ -73,6 +75,7 @@ source: observations is observations_base extend {', '   // tiles', '+  #(materialize) freshness.window="24h"',
    '   #(doc) Each season: birds counted.', '   view: season_summary is {', '     group_by: season'].join('\n')
  const b = builtTableWords({ kind: 'persist', source: 'observations__season_summary__view' }, tableAnnotations(diff))
  assert.equal(b.what, 'A stored result of the view season_summary of observations')
  assert.equal(b.annotation, '#(materialize) freshness.window="24h"')
  assert.equal(b.from, 'observations, view season_summary (fw/feederwatch.malloy)')
})

test('the targets by source keep the newest simulation, one row a source', async () => {
  const { newestSimulation } = await import('./words.js')
  const rows = [{ domain: 'checklists', simulation_id: 'sim-l-w_x-1', simulated_at: 't' }, { domain: 'checklists', simulation_id: 'sim-l-w_x-5', simulated_at: 't' },
    { domain: 'sites', simulation_id: 'sim-l-w_x-1', simulated_at: 't' }, { domain: 'sites', simulation_id: 'sim-l-w_x-5', simulated_at: 't' }]
  assert.deepEqual(newestSimulation(rows).map((r) => [r.domain, r.simulation_id]), [['checklists', 'sim-l-w_x-5'], ['sites', 'sim-l-w_x-5']])
  assert.deepEqual(newestSimulation([]), [])
})

test('a query reads the forecasts of the newest simulation the run chooses from, and a source written by hand beside them', async () => {
  const { queryForecasts, proposedOptions } = await import('./words.js')
  const row = (simulation_id, option, more = {}) => ({ workflow_run_id: 'w', simulation_id, option, covered: true, predicted_ms: 5, hand_written: simulation_id.endsWith('-hand-tables'), ...more })
  const hand = [row('sim-2-hand-tables', 'baseline', { covered: false }), row('sim-2-hand-tables', 'unknown', { predicted_ms: null }), row('sim-2-hand-tables', 'slow', { predicted_ms: 9 }), row('sim-2-hand-tables', 'quick'), row('sim-2-hand-tables', 'other', { covered: false })]
  const own = [row('sim-2', 'baseline', { covered: false }), row('sim-2', 'fastest'), row('sim-1', 'fastest')]
  const names = (rows) => { const { mine, byHand } = queryForecasts(rows); return [mine, byHand].map((l) => l.map((o) => `${o.simulation_id} ${o.option}`)) }
  const listed = ['sim-2-hand-tables quick', 'sim-2-hand-tables slow', 'sim-2-hand-tables unknown']
  assert.deepEqual(names([...hand, ...own]), [['sim-2 fastest'], listed])
  // A change wrote one: it counts with the run's own. With no simulation of the run's own, it is still by hand.
  assert.deepEqual(names([{ ...hand[3], chosen: true }, ...own])[0], ['sim-2-hand-tables quick', 'sim-2 fastest'])
  assert.deepEqual(names(hand), [[], listed])
  // An older run's are not beside a newer run's.
  assert.deepEqual(names([...own, { ...hand[3], workflow_run_id: 'v' }])[1], [])
  assert.deepEqual(names([]), [[], []])
  assert.deepEqual(proposedOptions([...hand, ...own]), own)
  assert.deepEqual(proposedOptions(hand), hand)
})

test('the tables a change wrote are matched by its simulation, not by a name another simulation shares', async () => {
  const { tablesOf } = await import('./words.js')
  const own = { simulation_id: 's', option: 'fastest', candidate_id: null }
  const hand = { simulation_id: 's-hand-tables', option: 'fastest', hand_written: true, candidate_id: 'c2' }
  const wrote = { option_id: 'fastest', simulation_id: 's-hand-tables' }
  assert.equal(tablesOf([own, hand], { candidate_id: 'c2', ...wrote }), hand)
  assert.equal(tablesOf([own, hand], { candidate_id: 'c1', ...wrote }), hand)
  assert.equal(tablesOf([own], { candidate_id: 'c1', ...wrote }), null)
  assert.equal(tablesOf([hand, own], { candidate_id: 'c1', option_id: 'fastest' }), own)
  assert.equal(tablesOf([own], { candidate_id: 'c1' }), null)
  assert.equal(tablesOf([own], null), null)
})

test('a query is said to get no faster only when no forecast of it, by hand or not, helps or is unknown', async () => {
  const { canGetFaster, forecastCell, queryForecasts } = await import('./words.js')
  const row = (simulation_id, option, more = {}) => ({ workflow_run_id: 'w', simulation_id, option, option_source: 'orders', covered: true, before_ms: 2000, predicted_ms: 50, hand_written: simulation_id.endsWith('-hand-tables'), ...more })
  const none = [row('s', 'fastest', { covered: false }), row('s', 'all', { covered: false })]
  const unknown = row('s-hand-tables', 'per_day', { option_source: 'per_day', predicted_ms: null })
  const now = { source_name: 'orders', median_ms: 2000 }
  const said = (rows, at = now) => canGetFaster(rows, at).join('')
  // A table written by hand answers it and its time was not forecast.
  assert.equal(said([unknown, ...none]), 'It could, with a table written by hand: how fast is not known. Build it and measure. None of the sets of tables the simulator proposed is predicted to make it faster. The tables written by hand are over per_day, not orders, the source this query runs on, so the query would have to be rewritten.')
  assert.equal(forecastCell(unknown), 'Not known')
  assert.equal(forecastCell(none[0]), '2.00 s → 50 ms')
  // The same beside a stored table that answers it now.
  const stored = { ...now, stored_table: 't', median_ms: 300 }
  assert.equal(said([unknown, ...none], stored), 'It already reads a stored table: 300 ms at the latest replay. A table written by hand could answer it: how fast is not known. Build it and measure. The tables written by hand are over per_day, not orders, the source this query runs on, so the query would have to be rewritten.')
  assert.match(said(none, stored), /No set of tables of the newest simulation is predicted to make it faster than that/)
  // The run's own table with no forecast, and a chosen one.
  const own = row('s', 'all', { predicted_ms: null })
  assert.equal(said([none[0], own]), 'It could, by how much is not known: with every table it could build. Build it and measure.')
  assert.match(said([{ ...own, chosen: true }, row('s', 'quick')]), /^Not known with the chosen set of tables: the tables a change chose answer it, and their time was not forecast\. quick is predicted/)
  assert.match(said([{ ...none[0], chosen: true }, row('s', 'quick')]), /^Not with the chosen set of tables: /)
  // Nothing helps, and every time is known.
  assert.equal(said(none), 'Not with any set of tables simulated: none of the 2 sets of tables of the newest simulation builds a table that answers it.')
  assert.equal(said([...none, row('s-hand-tables', 'x', { predicted_ms: 1900 })]), 'Not with any set of tables simulated: the tables that could answer it are not predicted to make it faster by more than the noise.')
  assert.equal(said([row('s-hand-tables', 'x', { covered: false })]), 'Not with the tables written by hand: none of them answers it.')
  assert.match(said([]), /did not store/)
  // Tables written by hand in two simulations of one run are both read, each as it was last simulated.
  const two = [row('s2-hand-tables', 'other', { covered: false }), unknown, { ...unknown, simulation_id: 's0-hand-tables' }, ...none]
  assert.deepEqual(queryForecasts(two).byHand.map((o) => o.simulation_id), ['s-hand-tables'])
})

test('a query a confirm left out of the comparison is listed with why, from its stored status', () => {
  // FeederWatch run 3: heavy-state-profile's rows differ from call to call, and the page said nothing of it.
  const items = [{ qid: 'heavy-state-profile', candidate_status: 'unstable' }, { qid: 'a', candidate_status: 'same' },
    { qid: 'b', candidate_status: 'data_moved' }, { qid: 'c', candidate_status: 'changed' }]
  assert.deepEqual(leftOutLines(items), [
    { qid: 'heavy-state-profile', why: 'its rows differ from call to call: the query is not deterministic' },
    { qid: 'b', why: "its source's data moved between the replays" }])
  assert.deepEqual(leftOutLines([]), [])
  // Its pair has no move, and says it was left out rather than faster or slower.
  assert.equal(pairWords({ base_ms: 1200, candidate_ms: 800, saved_ms: 400, move: null, candidate_status: 'unstable' }),
    'Left out of the comparison: 1.20 s → 800 ms')
  assert.equal(pairWords({ base_ms: 1200, candidate_ms: 800, saved_ms: 400, move: 'faster', candidate_status: 'same' }),
    'Faster, outside the noise: 1.20 s → 800 ms')
})

// ---- One answer's page: the try's outcome, the three lists, the series (reference/framework.md; rules.json `framework`) ----

test('a try says its outcome in the words of rules.json, and a wrong one how it was wrong', async () => {
  const { tryOutcomeWords, verdictText, routeCheckWords, authorityWords, editKindLine } = await import('./words.js')
  for (const [name, words] of Object.entries(FW.try_outcomes)) assert.equal(tryOutcomeWords({ try_outcome: name }), words)
  assert.equal(tryOutcomeWords({ try_outcome: 'right_other_route' }), 'Right, by another route')
  assert.equal(tryOutcomeWords({ try_outcome: 'wrong', wrong_tag: 'another_population' }), 'Wrong: another population')
  for (const tag of Object.keys(FW.wrong_tags)) assert.match(tryOutcomeWords({ try_outcome: 'wrong', wrong_tag: tag }), /^Wrong: [a-z]/)
  // A try the judges were not sure of has no outcome; the page then says the verdict as before.
  assert.equal(tryOutcomeWords({ try_outcome: '' }), null)
  assert.equal(tryOutcomeWords({}), null)
  assert.equal(verdictText({ outcome: 'right', try_outcome: 'right_other_route' }), '✓ Right, by another route')
  assert.equal(verdictText({ outcome: 'wrong', try_outcome: 'wrong', wrong_tag: 'statement_left_out' }), '✗ Wrong: a required statement left out')
  assert.equal(verdictText({ outcome: 'right' }), '✓ Right')
  assert.equal(verdictText({ outcome: 'left for a person', verdict: 'needs_human', try_outcome: '' }), '? Left for a person to decide, because the judges disagreed, or were not sure (neither right nor wrong)')
  for (const [name, words] of Object.entries(FW.route_checks)) assert.equal(routeCheckWords({ route_check: name }), words)
  assert.equal(routeCheckWords({ route_check: '' }), null)
  assert.equal(authorityWords('business_definition'), FW.authorities.business_definition)
  assert.equal(authorityWords(''), null)
  assert.equal(editKindLine({ edit_kind: 'define', attested_source: 'the question list (questions.md).' }), 'Kind of edit: define. Its source: the question list (questions.md).')
  assert.equal(editKindLine({ edit_kind: 'describe', attested_source: '' }), 'Kind of edit: describe.')
  assert.equal(editKindLine({ edit_kind: '' }), null)
})

test('nothing to find and stale routes are said as such, never as a search miss', async () => {
  const { answerSearch } = await import('./words.js')
  assert.equal(answerSearch({ retrieval_state: 'complete' }).label, 'found')
  assert.equal(answerSearch({ retrieval_state: 'short' }).label, 'missed')
  const none = answerSearch({ retrieval_state: 'nothing_to_find' })
  assert.deepEqual([none.key, none.label], ['nothing_to_find', 'no field to search for'])
  assert.equal(none.words, FW.answer_search.nothing_to_find.words)
  // Stale routes are not a search status: the status is said as stored, and the stale routes beside it.
  const { staleRoutes } = await import('./words.js')
  for (const state of ['short', 'complete', 'nothing_to_find']) {
    assert.equal(answerSearch({ retrieval_state: state, stale_routes: true }).key, state)
    const stale = staleRoutes({ retrieval_state: state, stale_routes: true })
    assert.equal(stale.label, FW.answer_search.stale_routes.label)
    assert.doesNotMatch(stale.label, /miss/)
    assert.match(stale.words, /never a search miss/)
  }
  assert.equal(staleRoutes({ retrieval_state: 'complete', stale_routes: false }), null)
  assert.equal(answerSearch({ retrieval_state: 'not_checkable' }).label, 'not checked')
  assert.equal(answerSearch({}), null)
})

test('a question’s tries read as the rule reads them, looked up by the outcomes they had', async () => {
  const { seriesReading, seriesOf, seriesTriesLine, seriesReadingLine } = await import('./words.js')
  // Every set of outcomes has a reading, and every reading has words.
  for (const [had, reading] of Object.entries(FW.series_of)) {
    assert.equal(seriesReading(had.split('+')), reading)
    assert.equal(seriesReading([...had.split('+')].reverse()), reading)
    assert.ok(FW.series[reading], reading)
  }
  assert.equal(seriesReading(['right', 'right_other_route', 'right']), 'changing_routes')
  assert.equal(seriesReading(['right_other_route', 'right_other_route']), 'steady_other_route')
  assert.equal(seriesReading(['right', null, '']), 'steady_right')
  assert.equal(seriesReading([]), null)
  const rows = [
    { key: 'b', model_version: 'm1', try_outcome: 'wrong', wrong_tag: 'another_population', measured_at: '2026-12-11T01:00:00Z' },
    { key: 'a', model_version: 'm1', try_outcome: 'right_other_route', measured_at: '2026-12-11T00:00:00Z' },
    { key: 'c', model_version: 'm2', try_outcome: 'right', measured_at: '2026-12-11T02:00:00Z' },
    { key: 'd', model_version: 'm1', try_outcome: '', measured_at: '2026-12-11T03:00:00Z' }]
  const s = seriesOf(rows, rows[0])
  // Every try on this answer's model version, oldest first. One with no outcome is listed and says so; the
  // reading is over the tries that have one, and its sentence says how many those were (paid run 8: an answer
  // page said "Tried twice" of a question tried three times, the third a rerun the judges split on).
  assert.deepEqual(s.tries, [{ key: 'a', words: 'Right, by another route' }, { key: 'b', words: 'Wrong: another population' }, { key: 'd', words: 'No verdict' }])
  assert.deepEqual([s.reading, s.words, s.failure, s.unscored], ['some_tries', FW.series.some_tries, true, 1])
  assert.equal(seriesTriesLine(s), 'Tried three times on this model version: right, by another route; wrong: another population; no verdict.')
  assert.equal(seriesReadingLine(s), `${FW.series.some_tries} over the two tries with a verdict.`)
  const split = seriesOf([{ key: 'a', model_version: 'm', try_outcome: 'right', measured_at: '2026-12-13T01:00:00Z' }, { key: 'b', model_version: 'm', try_outcome: '', verdict: 'needs_human', outcome: 'judges disagreed', measured_at: '2026-12-13T02:00:00Z' }], { model_version: 'm' })
  // A try the judges left for a person is a try that is neither right nor wrong: beside a right try the question
  // is right on some tries, a failure, as R show says (compare_rules.series_reading; paid run 8 read "steady right").
  assert.deepEqual([split.reading, split.failure, split.unscored], ['some_tries', true, 0])
  assert.equal(`${seriesTriesLine(split)} ${seriesReadingLine(split)}`, `Tried twice on this model version: right; left for a person to decide. ${FW.series.some_tries}.`)
  assert.equal(seriesReading(['right', 'right', FW.unsure_try]), 'some_tries')
  assert.equal(seriesReading([FW.unsure_try]), null)
  const other = seriesOf(rows, rows[2])
  assert.deepEqual([other.reading, other.failure], ['steady_right', false])
  assert.equal(seriesTriesLine(other), 'Tried once on this model version: right.')
  assert.equal(seriesReadingLine(other), `${FW.series.steady_right}.`)
  assert.equal(seriesOf(rows, { model_version: '' }), null)
  assert.equal(seriesOf(rows, { model_version: 'm9' }), null)
})

test('what the right answer rests on: each term with where its definition comes from, and the routes by source', async () => {
  const { restsOn, routesBySource, readsLine, queryRunLine } = await import('./words.js')
  const golden = { definitions: [{ term: 'summer', source: 'attested', convention: 'summer' }, { term: 'sales', source: 'model', field: 'measure:order_items:total_sales' }, { term: 'best', source: 'nobody' }] }
  const routes = [{ seq: 0, query: null, missing_json: JSON.stringify([{ term: 'summer', why: 'the model has no season field' }, { term: 'margin', why: 'no cost column' }]) }]
  const conventions = [{ id: 'summer', means: 'Summer is 25 May to 15 September.', source: { document: 'questions.md', when: '2026-09-21' } }]
  const rows = restsOn(golden, routes, conventions)
  assert.deepEqual(rows.map((r) => r.term), ['summer', 'sales', 'best', 'margin'])
  assert.equal(rows[0].text, `${FW.rests_on.attested}. ${FW.rests_on.missing}. Summer is 25 May to 15 September. From questions.md, 2026-09-21. The model has no season field.`)
  assert.equal(rows[1].text, `${FW.rests_on.model} (order_items.total_sales).`)
  assert.equal(rows[2].text, `${FW.rests_on.nobody}.`)
  assert.equal(rows[3].text, `${FW.rests_on.missing}. No cost column.`)
  // The labels are the spec's: nothing typed here.
  assert.equal(FW.rests_on.attested, 'Definition from the question list')
  assert.equal(FW.rests_on.missing, 'The model does not define this term')
  assert.deepEqual(restsOn(null, []), [])
  assert.deepEqual(restsOn({ definitions: 'x' }, [{ missing_json: 'not json' }]), [])
  const ways = routesBySource([
    { seq: 1, query: 'run: order_items -> a', route_source: 'order_items', route_view: null, joins: null, fields_json: '["category","total_sales"]', state: 'reproduces', why_state: null },
    { seq: 2, query: 'run: customers -> b', route_source: 'customers', route_view: 'by_c', joins: 'orders,items', fields_json: '["customer_count"]', state: 'differs', why_state: 'it gives 1,000' },
    { seq: 3, query: 'run: order_items -> c', route_source: 'order_items', joins: '', fields_json: '[]', state: 'fails' },
    { seq: 0, query: null, route_source: null }])
  assert.deepEqual(ways.map((w) => [w.source, w.routes.length]), [['order_items', 2], ['customers', 1]])
  assert.equal(ways[0].routes[0].stateWords, null)
  assert.equal(ways[1].routes[0].stateWords, FW.route_states.differs)
  assert.equal(ways[0].routes[1].stateWords, FW.route_states.fails)
  assert.equal(readsLine(ways[0].routes[0]), 'category and total_sales')
  assert.equal(readsLine(ways[1].routes[0]), 'customer_count, through orders and items, in the view by_c')
  assert.equal(readsLine(ways[0].routes[1]), 'no field of the model')
  assert.deepEqual(routesBySource([]), [])
  assert.equal(queryRunLine({ seq: 1, failed: true, error: 'no such field' }), 'Query 1 failed: no such field.')
  assert.equal(queryRunLine({ seq: 2, failed: false, known: true, final: true, query_source: 'customers', joins: 'orders', fields_json: '["customer_count"]' }),
    'Query 2, its final query, started from customers and read customer_count, through orders.')
  assert.equal(queryRunLine({ seq: 3, failed: false, known: false }), 'Query 3 ran. What it read is not known: the server could not say.')
})

test('a question set aside for sign-off says so in the stored words; any other set-aside says its question or right answer changed', async () => {
  const { setAsideWords } = await import('./words.js')
  const why = `${FW.awaiting_signoff} (1ede18a6 then, 0f094cbc now)`
  assert.equal(setAsideWords(why), `Set aside, ${why}`)
  assert.equal(setAsideWords('its golden changed (1ede18a6 -> 0f094cbc)'), 'Set aside: its question or right answer changed')
  assert.equal(setAsideWords(null), 'Set aside: its question or right answer changed')
})

test('the app types no near match: the outcome is gone, and a close answer is wrong with a tag', () => {
  for (const f of ['words.js', 'app.js', 'guide.js']) assert.doesNotMatch(readFileSync(new URL(`./${f}`, import.meta.url), 'utf8'), /near[ _]match/i, f)
  assert.ok(!('near' in FW.try_outcomes) && !Object.values(FW.try_outcomes).some((w) => /near/i.test(w)))
})

test('a change kept at its search check says so in the stored reason, never as kept by the keep rule', async () => {
  const { keptWhy, KEPT_AT_SEARCH, reasonWords } = await import('./words.js')
  const c = { kind: 'quality', status: 'kept', reason: KEPT_AT_SEARCH, reason_words: reasonWords(KEPT_AT_SEARCH) }
  const said = keptWhy({ score: null, targets: null, lost: [] }, undefined, c)
  assert.equal(said, 'Kept at search for what search gained and its answer check lost no question.')
  assert.doesNotMatch(said, /keep rule/)
  // Kept at the search check alone, and by the confirm check of every kept change: each in its stored words.
  assert.equal(keptWhy({}, undefined, { reason: 'search_rule_held' }), `${reasonWords('search_rule_held').replace(/^./, (x) => x.toUpperCase())}.`)
  assert.match(keptWhy({}, undefined, { reason: 'search_rule_held' }), /^Kept at the search check: /)
  assert.equal(keptWhy({}, undefined, { reason: 'confirm_held' }), `Kept: ${reasonWords('confirm_held')}.`)
  // A change the keep rule kept says so from its stored reason, with its score and its targets.
  const st = { score: { gained: 2, lost: 0, net: 2 }, targets: { n: 2, bf: 6, ba: 6, cf: 0, ca: 6 }, lost: [] }
  assert.match(keptWhy(st, undefined, { kind: 'quality', status: 'kept', reason: 'keep_rule_held' }), /^Kept by the keep rule: 2 questions came out right more often/)
  assert.match(keptWhy({ targets: st.targets, lost: [] }, undefined, { reason: 'keep_rule_held' }), /^Kept by the keep rule: its 2 targets were wrong in 6 of 6 tries before/)
  // An older record stored no reason: one whose decision stored a score is the keep rule's; with neither, only "Kept".
  assert.match(keptWhy(st, undefined, { reason: '' }), /^Kept by the keep rule: /)
  assert.equal(keptWhy({ lost: [] }, undefined, { reason: '' }), 'Kept. No question got worse.')
})

test('answers to a question the model has nothing to find for are their own groups, never not checked', async () => {
  const { nothingGroups, nothingCount, notCheckedCount, nothingLine, notCheckedLine, searchNotRightLine, notRightReason } = await import('./words.js')
  // Paid run 6, the base's first try: 2 wrong and 1 right with nothing to find, and nothing else unchecked.
  const p = { found_right: 5, found_wrong: 0, found_neither: 0, missed_right: 7, missed_wrong: 0, missed_neither: 0, not_checkable: 3, nothing_right: 1, nothing_wrong: 2, nothing_neither: 0 }
  assert.deepEqual(nothingGroups().map((g) => g.key), ['nothing_right', 'nothing_wrong', 'nothing_neither'])
  assert.equal(nothingGroups()[1].label, `Wrong, with ${FW.answer_search.nothing_to_find.label}`)
  assert.deepEqual([nothingCount(p), notCheckedCount(p)], [3, 0])
  assert.equal(nothingLine(p), `3 answers had no field to search for: ${FW.answer_search.nothing_to_find.words}. 2 of them were wrong.`)
  assert.equal(notCheckedLine(p), '')
  assert.equal(notCheckedLine({ not_checkable: 4, nothing_wrong: 1 }), '3 answers were not checked: no route is written for this model version, or no search was recorded.')
  // The headline counts the wrong answers with nothing to find: before, it said 0 answers were not right.
  assert.equal(searchNotRightLine(p), '2 answers not right at the latest measurement: 0 where a field was never returned, 0 where its calls returned the fields, 2 where search had no field to search for.')
  assert.equal(searchNotRightLine({ missed_wrong: 1, found_wrong: 2 }, 2), '3 answers not right at the latest measurement, over its two tries: 1 where a field was never returned, 2 where its calls returned the fields.')
  assert.match(notRightReason({ retrieval_group: 'not_checkable', retrieval_state: 'nothing_to_find' }), /^Search had no field to search for: the model does not define a term/)
  assert.equal(notRightReason({ retrieval_group: 'not_checkable', retrieval_state: 'not_checkable' }), 'Search was not checked for this question')
})

test('under a right answer: who settles it, each definition a person gave with its source, and what the raw data did', async () => {
  const { settledLines } = await import('./words.js')
  const conventions = [{ id: 'summer', term: 'summer', means: '"Summer" means 25 May to 15 September', source: { by: 'the business', document: 'as-received/questions.md', when: '2026-09-21' } }]
  // The data settles it, or the golden states nobody: how it was checked is the whole story.
  assert.deepEqual(settledLines({ authority: 'data', agree: true }), ['Worked out two ways from the raw data, without the model. Both agree.'])
  assert.deepEqual(settledLines({ authority: '', agree: null }), ['Worked out with one query.'])
  // A business definition names its authority and its attested source, and never reads as raw data alone.
  const said = settledLines({ authority: 'business_definition', agree: true, golden_json: JSON.stringify({ definitions: [{ term: 'summer', source: 'attested', convention: 'summer' }, { term: 'sales', source: 'model', field: 'measure:order_items:total_sales' }] }) }, conventions)
  assert.equal(said[0], `Who settles it: ${FW.authorities.business_definition.replace(/^./, (c) => c.toLowerCase())}.`)
  assert.equal(said[1], `summer: ${FW.rests_on.attested}. "Summer" means 25 May to 15 September. From as-received/questions.md, the business, 2026-09-21.`)
  assert.equal(said[2], 'Under that definition, the value was worked out two ways from the raw data, without the model. Both agree.')
  assert.equal(said.length, 3)
  assert.deepEqual(settledLines({ authority: 'model_definition', agree: true }).slice(1), ['Two queries on the raw data, without the model, check it. Both agree.'])
  const nobody = settledLines({ authority: 'nobody', agree: null, golden_json: { definitions: [{ term: 'best', source: 'nobody' }] } })
  assert.deepEqual(nobody, [`Who settles it: ${FW.authorities.nobody.toLowerCase()}.`, `best: ${FW.rests_on.nobody}.`, 'A right answer says which reading it took.'])
})

test('a right answer another agent confirmed says what gave its value', async () => {
  const { settledLines, restsOnWords } = await import('./words.js')
  for (const said of Object.values(FW.confirmed)) {
    const line = `${said[0].toUpperCase()}${said.slice(1)}.`
    assert.deepEqual(settledLines({ authority: 'data', agree: null, verified_by: said }), [line])
    assert.equal(settledLines({ authority: 'model_definition', agree: null, verified_by: said }).at(-1), line)
  }
  assert.deepEqual([FW.confirmed.model, FW.confirmed.raw, FW.confirmed.both, 'attested: a person', null].map(restsOnWords), ['The model', 'The raw data', 'The model and the raw data', '', ''])
})

test('a right answer says two ways agree only when the second query is stored', async () => {
  const { settledLines, agreeShown, SECOND_WAY_NOT_STORED } = await import('./words.js')
  // Paid run 7: the record said the two ways agreed, and the stored golden held no second query.
  const lost = { authority: 'business_definition', agree: true, canonical_query: 'run: a', verify_query: null, golden_json: '{}' }
  assert.equal(agreeShown(lost), null)
  assert.deepEqual(settledLines(lost).slice(1), ['Under that definition, the value was worked out with one query.'])
  assert.deepEqual(settledLines({ authority: 'data', agree: true, verify_query: '' }), ['Worked out with one query.'])
  assert.doesNotMatch(settledLines(lost).join(' ') + SECOND_WAY_NOT_STORED, /Both agree|two ways/)
  // With the second query stored, the two ways are said as before; a disagreement too.
  assert.equal(agreeShown({ agree: true, verify_query: 'run: b' }), true)
  assert.equal(agreeShown({ agree: false, verify_query: 'run: b' }), false)
  assert.equal(settledLines({ ...lost, verify_query: 'run: b' })[1], 'Under that definition, the value was worked out two ways from the raw data, without the model. Both agree.')
  // A row that carries no such column is read as before; no agreement is none.
  assert.equal(agreeShown({ agree: true }), true)
  assert.equal(agreeShown({ agree: null, verify_query: 'run: b' }), null)
})

test('a structured rubric is said in lines, never as an object', async () => {
  const { rubricParts } = await import('./words.js')
  // The storefront set's summer question, as paid run 7 stored it: the page printed [object Object].
  const rubric = { notes: 'The sales calendar defines summer.', readings: [{ reading: '25 May to 15 September 2025, inclusive', value: { summer_sales: 267422.5299999996 } }, { reading: 'asks which window', mustSay: 'that the model does not settle it' }],
    tolerance: { absolute: 1400, words: 'accept 266,000 to 268,800' }, traps: [{ name: 'June to August', value: 213939.34, why: 'the meteorological summer' }, { name: 'any other window', why: 'the season does not move' }] }
  const r = rubricParts(rubric)
  assert.equal(r.notes, 'The sales calendar defines summer.')
  assert.deepEqual(r.readings, ['25 May to 15 September 2025, inclusive: summer_sales: 267,422.53', 'asks which window (it must say that the model does not settle it)'])
  assert.equal(r.tolerance, 'A figure is right within 1,400 of the value; accept 266,000 to 268,800.')
  assert.deepEqual(r.traps, ['June to August (213,939.34): the meteorological summer', 'any other window: the season does not move'])
  assert.equal(rubricParts({ tolerance: { exact: true } }).tolerance, 'A figure is right exactly.')
  assert.equal(rubricParts({ tolerance: { relative: 0.05 } }).tolerance, 'A figure is right within 5% of the value.')
  // A rubric in prose is its notes; none, or an empty one, is nothing to show.
  assert.deepEqual(rubricParts('Accept a list of ten.'), { notes: 'Accept a list of ten.', readings: [], tolerance: null, traps: [] })
  assert.equal(rubricParts(null), null)
  assert.equal(rubricParts({}), null)
  // Whatever shape a part has, no line is an object's default text.
  const odd = rubricParts({ notes: 'n', readings: [{ reading: 'r', value: [{ a: { b: 1 } }] }, 'not a row'], traps: [{ value: { x: null } }], tolerance: { words: 'close' } })
  assert.doesNotMatch(JSON.stringify(odd), /\[object /)
  assert.equal(odd.readings.length, 1)
})

test('how often the keep rule asked a change’s targets agrees in number', async () => {
  const { askedAgainLine } = await import('./words.js')
  // Paid run 7, change 3: one question, and the page said "asked each of them 5 times".
  assert.equal(askedAgainLine([{ base_attempts: 5, candidate_attempts: 5 }]), 'The keep rule asked it 5 times without the change and 5 times with it: the two full tries, and reruns of just this question.')
  assert.equal(askedAgainLine([{ base_attempts: 3, candidate_attempts: 3 }, { base_attempts: 3, candidate_attempts: 3 }]), 'The keep rule asked each of them 3 times without the change and 3 times with it: the two full tries, and reruns of just these questions.')
  // With the two full tries alone there is nothing to add.
  assert.equal(askedAgainLine([{ base_attempts: 2, candidate_attempts: 2 }]), null)
  assert.equal(askedAgainLine([]), null)
})

test('a search check made before a change’s answer check decides nothing, and reads by what became of the change', async () => {
  const { beforeAnswers, searchStateWords, searchOnLine } = await import('./words.js')
  // The replay of paid run 7: such a check has no decision, and the page called it "Undecided".
  const kept = { state: 'before_answers', in_use: true, last_event: 'kept' }
  assert.equal(beforeAnswers(kept).label, 'Decides nothing; the change was kept at its answer check')
  assert.equal(beforeAnswers(kept).tone, 'good')
  assert.match(searchStateWords(kept), /It decides nothing: it shows whether those searches reach what the change added\. The answer check kept the change, so this is a search check of the model in use\.$/)
  assert.equal(searchOnLine(kept), true)
  const open = { state: 'before_answers', in_use: false, last_event: 'open' }
  assert.equal(beforeAnswers(open).label, 'Decides nothing; the answer check is still to come')
  assert.match(searchStateWords(open), /Its answer check decides whether the change is kept\.$/)
  assert.equal(searchOnLine(open), false)
  const dropped = { state: 'before_answers', in_use: 'false', last_event: 'dropped' }
  assert.equal(beforeAnswers(dropped).label, 'Decides nothing; the change was not kept')
  assert.equal(beforeAnswers(dropped).tone, 'bad')
  assert.equal(searchOnLine(dropped), false)
  for (const r of [kept, open, dropped]) assert.doesNotMatch(searchStateWords(r), /could not decide/)
  // The other states are on the line as before.
  assert.equal(searchOnLine({ is_base: true, state: 'base' }), true)
  assert.equal(searchOnLine({ state: 'answer_checked' }), true)
  assert.equal(searchOnLine({ state: 'dropped' }), false)
  assert.equal(searchOnLine({ state: 'undecided' }), false)
})

test('with no route to check, the answer page names the term the model lacks', async () => {
  const { routeCheckWords } = await import('./words.js')
  const routes = [{ query: null, missing_json: JSON.stringify([{ term: 'summer', why: 'no season field' }, { term: 'sales week' }]) }]
  assert.equal(routeCheckWords({ route_check: 'no_route' }, routes), `${FW.route_checks.no_route}: summer and sales week`)
  // With no term stored the rule's own words stand; another check never names a term.
  assert.equal(routeCheckWords({ route_check: 'no_route' }, []), FW.route_checks.no_route)
  assert.equal(routeCheckWords({ route_check: 'no_route' }), FW.route_checks.no_route)
  assert.equal(routeCheckWords({ route_check: 'expected' }, routes), FW.route_checks.expected)
  assert.equal(routeCheckWords({ route_check: '' }, routes), null)
})

test('a change says each attested source, the routes written for it, and why its overfit note reads so', async () => {
  const { editKindLine, routesByQuestion, routesWrittenLine, overfitLine, OVERFIT_NOTE_WORDS } = await import('./words.js')
  // Several sources, stored joined by "; ".
  assert.equal(editKindLine({ edit_kind: 'define', attested_source: 'the set’s convention summer: the business, 2026-09-21; the set’s convention customer: the business, 2026-09-21' }),
    'Kind of edit: define. Its sources: the set’s convention summer: the business, 2026-09-21; the set’s convention customer: the business, 2026-09-21.')
  const rows = [{ qid: 'q2', seq: 1, query: 'run: a', route_source: 'order_items', fields_json: '["is_summer_season","total_sales"]', state: 'reproduces' },
    { qid: 'q1', seq: 1, query: 'run: b', route_source: 'customers', joins: 'orders', fields_json: '["n"]', state: 'differs', why_state: 'it gives 2' }, { qid: 'q3', seq: 0, query: null }]
  const by = routesByQuestion(rows)
  assert.deepEqual(by.map((q) => [q.qid, q.routes.length]), [['q2', 1], ['q1', 1]])
  assert.deepEqual([by[0].routes[0].source, by[0].routes[0].fields, by[0].routes[0].stateWords], ['order_items', ['is_summer_season', 'total_sales'], null])
  assert.deepEqual([by[1].routes[0].joins, by[1].routes[0].stateWords, by[1].routes[0].why], [['orders'], FW.route_states.differs, 'it gives 2'])
  assert.deepEqual(routesByQuestion([]), [])
  assert.match(routesWrittenLine(1), /route for the question below was written again/)
  assert.match(routesWrittenLine(2), /routes for the 2 questions below were written again/)
  // The reason the run's end stored comes after "not checked", as R end says it.
  const why = 'a describe edit aimed at a question’s answer and kept at its answer check, which is the easiest edit to fit to one question; no question asked at the final check rests on what it changed (the definition summer)'
  assert.equal(overfitLine({ overfit: 'not_checked', overfit_why: why }), `Overfit note: ${FW.overfit.not_checked}: ${why}.`)
  assert.equal(overfitLine({ overfit: 'not_checked', overfit_why: `${why}.` }), `Overfit note: ${FW.overfit.not_checked}: ${why}.`)
  // An edit that gets no check says so in the rule's words, which hold the reason already; a sibling's result needs none.
  assert.equal(overfitLine({ overfit: 'no_check', overfit_why: 'it was kept for what search gained' }), `Overfit note: ${FW.overfit.no_check}.`)
  assert.equal(overfitLine({ overfit: 'held', overfit_siblings: 'q1', overfit_why: '' }), `Overfit note: ${FW.overfit.held} (q1).`)
  // What gets no check: only a change kept for what search gained.
  assert.match(OVERFIT_NOTE_WORDS, /gets no overfit check when it was kept for what search gained\. One aimed at a question’s answer and kept at its answer check is looked at like the others/)
})

test('a define edit with no attested source says it is flagged, and a kept change says its overfit note', async () => {
  const { editKindLine, unattestedWords, overfitLine } = await import('./words.js')
  const flagged = { edit_kind: 'define', attested_source: '', gates: `search_first,${FW.unattested.gate}`, why: 'the owner is away' }
  assert.equal(unattestedWords(flagged), FW.unattested.words)
  assert.equal(editKindLine(flagged), `Kind of edit: define. ${FW.unattested.words}.`)
  // One with a source, or of another kind, or that went past another check, is not flagged.
  assert.equal(unattestedWords({ ...flagged, attested_source: 'the set’s convention summer' }), null)
  assert.equal(unattestedWords({ edit_kind: 'define', attested_source: '', gates: 'search_first' }), null)
  assert.equal(editKindLine({ edit_kind: 'define', attested_source: 'the question list.' }), 'Kind of edit: define. Its source: the question list.')
  const name = (q) => ({ q1: 'How many customers?' }[q] || q)
  assert.equal(overfitLine({ overfit: 'held', overfit_siblings: 'q1, q2' }, name), `Overfit note: ${FW.overfit.held} (How many customers?; q2).`)
  assert.equal(overfitLine({ overfit: 'not_checked', overfit_siblings: '' }), `Overfit note: ${FW.overfit.not_checked}.`)
  // An edit kind that gets no overfit check says so, and a held-out sibling is counted, never named with its result.
  assert.equal(overfitLine({ overfit: 'no_check' }), `Overfit note: ${FW.overfit.no_check}.`)
  assert.equal(overfitLine({ overfit: 'overfit', overfit_siblings: 'q1,h1,h2' }, name, (q) => q.startsWith('h')), `Overfit note: ${FW.overfit.overfit} (How many customers?; 2 held-out questions).`)
  assert.equal(overfitLine({ overfit: '' }), null)
  assert.equal(overfitLine({}), null)
})

test('a finding of the model reader and one of stale routes read in the framework’s words', async () => {
  const { modelFinding, signerWords, awaitsSignoff, heldOutFindingWords, heldOutRoutesWords } = await import('./words.js')
  const read = modelFinding({ instrument: 'model_reader', code: 'AMBIGUOUS', failure_group: 'X3', cause: 'Two fields carry the label "Gross margin"', need: 'dimension:order_items:gross_margin, measure:order_items:total_margin',
    items_json: JSON.stringify([{ qid: '(model)', checked: 'not checked by a script', check_why: 'a quote: the agent\'s reading' }]) })
  assert.deepEqual(read, { group: FW.failure_groups.X3, text: 'Two fields carry the label "Gross margin".', fields: ['order_items.gross_margin', 'order_items.total_margin'],
    checked: 'Not checked by a script: it is the agent’s reading of the model.', questions: [], held: 0 })
  assert.equal(modelFinding({ instrument: 'model_reader', failure_group: 'X10', cause: 'x.', items_json: JSON.stringify([{ checked: 'confirmed', check_why: 'both define `count()`' }]) }).checked, 'A script checked the claim, and it holds: both define `count()`.')
  const stale = modelFinding({ instrument: 'answer', code: 'STALE-ROUTES', failure_group: 'X13', cause: 'stale routes', items_json: JSON.stringify([{ qid: 'q4', why: 'route 1 fails: no field orders_per_customer' }]) })
  assert.equal(stale.group, FW.failure_groups.X13)
  assert.match(stale.text, /never a search miss\.$/)
  assert.deepEqual(stale.questions, [{ qid: 'q4', why: 'route 1 fails: no field orders_per_customer' }])
  assert.equal(stale.held, 0)
  // Paid run 10: the run's page printed held-out questions' text beside the queries of their right answers. A
  // held-out question of a finding is counted, never named, and nothing of its routes or an answer's query is
  // kept: one the item flags (as Diagnose stores it now), and one only the questions' names say is held out (a
  // record written before, whose item still holds the query).
  const items = [{ qid: 'q4', why: 'route 1 fails' }, { qid: 'h1', why: '', held_out: true }, { qid: 'h2', why: 'this try was right. Its query: run: s -> { aggregate: secret }' }]
  const mixed = modelFinding({ instrument: 'answer', code: 'STALE-ROUTES', failure_group: 'X13', cause: 'right with no route', items_json: JSON.stringify(items) }, (q) => q === 'h2')
  assert.deepEqual(mixed.questions, [{ qid: 'q4', why: 'route 1 fails' }])
  assert.equal(mixed.held, 2)
  assert.doesNotMatch(JSON.stringify(mixed), /secret|h1|h2|run:/)
  assert.equal(heldOutFindingWords(2), 'and 2 held-out questions, not shown')
  assert.equal(heldOutFindingWords(1), 'and 1 held-out question, not shown')
  assert.equal(heldOutFindingWords(0), '')
  assert.equal(heldOutRoutesWords(1), 'The routes of 1 held-out question were written again too. They are not shown.')
  assert.equal(heldOutRoutesWords(0), '')
  // The Quality page's search table: held-out questions by status, as a count.
  const { heldOutSearchWords, heldOutRoutesRestWords } = await import('./words.js')
  assert.equal(heldOutSearchWords([{ label: 'Found by the first search', questions: 2 }, { label: 'Never returned', questions: 1 }, { label: 'x', questions: 0 }]),
    '3 held-out questions are not listed: 2 found by the first search, 1 never returned.')
  assert.equal(heldOutSearchWords([{ label: 'Never returned', questions: 1 }]), '1 held-out question is not listed: 1 never returned.')
  assert.equal(heldOutSearchWords([]), '')
  assert.equal(heldOutRoutesRestWords(2), '2 held-out questions have such a route too. They are not shown.')
  assert.equal(heldOutRoutesRestWords(0), '')
  // With no working question's route to list, the count is all the page says, so it is not said as "too".
  assert.equal(heldOutRoutesRestWords(2, 0), '2 held-out questions have such a route. They are not shown.')
  assert.equal(heldOutRoutesRestWords(1, 0), '1 held-out question has such a route. It is not shown.')
  assert.equal(heldOutRoutesRestWords(1, 3), '1 held-out question has such a route too. It is not shown.')
  assert.equal(heldOutRoutesRestWords(0, 0), '')
  // The search index a measurement ran on, as the measurement's own settings hold it (pin_rules.index_record).
  const { searchIndexLine } = await import('./words.js')
  const kept = JSON.stringify({ timeout: 60, index: { report: { status: 'ready' }, counts: { status: 'ready' }, line: 'the search index is ready: 281 of 281 rows hold a vector' } })
  assert.equal(searchIndexLine([{ settings_json: kept }]), 'The search index is ready: 281 of 281 rows hold a vector.')
  assert.equal(searchIndexLine([{ settings_json: JSON.stringify({ index: { line: 'the search index is ready', as_is: 'questions are off' } }) }]),
    'The search index is ready. Measured as it is: questions are off.')
  for (const none of [[], [{ settings_json: '' }], [{ settings_json: '{"timeout":60}' }], [{ settings_json: 'not json' }], null]) assert.equal(searchIndexLine(none), null)
  // Who signs a repair off: the signer its repair note names, else a person.
  assert.equal(signerWords({ repair: { act: 'repair', signs: 'review_agent' } }), FW.signers.review_agent)
  assert.equal(signerWords('{}'), FW.signers.person)
  assert.equal(awaitsSignoff(`${FW.awaiting_signoff} (1ede18a6 then, 0f094cbc now)`), true)
  assert.equal(awaitsSignoff('its question changed'), false)
})

// ---- The app review of 12 Dec: where a change was settled, a run's search line and timeline, the failures page ----
test('a quality change says where it was settled: at the search check, or at its answer check', async () => {
  const { settledAt, settledWords, droppedWhy, searchStateWords } = await import('./words.js')
  const S = RULES_FILE.search
  // Every reason the search check settles a change with reads as settled there, whatever became of the change.
  for (const code of S.settled_at_search) assert.equal(settledAt({ kind: 'quality', status: 'dropped', reason: code }), 'search', code)
  // Any other reason of a quality change was reached at an answer check; that is said only in a run that checked
  // search first, where there are two places to tell apart.
  assert.equal(settledAt({ kind: 'quality', status: 'kept', reason: 'keep_rule_held' }, true), 'answer')
  assert.equal(settledAt({ kind: 'quality', status: 'dropped', reason: 'score_rises' }, true), 'answer')
  assert.equal(settledAt({ kind: 'quality', status: 'dropped', reason: 'lost_at_confirm' }, true), 'answer')
  assert.equal(settledAt({ kind: 'quality', status: 'kept', reason: '' }, false), null)
  assert.equal(settledAt({ kind: 'quality', status: 'open', reason: '' }, true), null)
  assert.equal(settledAt({ kind: 'latency', status: 'kept', reason: 'latency_rule_held' }, true), null)
  assert.deepEqual([settledWords('search'), settledWords('answer'), settledWords(null)], ['At the search check, with no answer run paid for', 'At its answer check', ''])
  // A change dropped at search never reads like one dropped by its answers.
  const dropped = { kind: 'quality', status: 'dropped', reason: 'aimed_items_improve', reason_words: 'x' }
  assert.equal(droppedWhy(dropped, {}), searchStateWords({ state: 'dropped', reason_code: 'aimed_items_improve' }))
  assert.match(droppedWhy(dropped, {}), /^Dropped at the search check, with no answer run paid for: .* No answer run was paid for it\.$/)
  assert.match(droppedWhy({ kind: 'quality', status: 'dropped', reason: 'no_held_out_question_broke', reason_words: 'a held-out question that passed every try before failed with it' }, {}), /^Not kept: a held-out question/)
})
test('a quality run’s line on the Runs page says how its search phase went', async () => {
  const { runSearchLine } = await import('./words.js')
  assert.equal(runSearchLine(null), null)
  assert.equal(runSearchLine({ checks: 0 }), null)
  assert.equal(runSearchLine({ checks: 2, decided: 1, dropped_free: 0, bar_reached: 0 }), 'search: 1 change checked, 0 dropped with no answer run; the bar was not reached')
  assert.equal(runSearchLine({ checks: 4, decided: 3, dropped_free: 2, bar_reached: 1 }), 'search: 3 changes checked, 2 dropped with no answer run; the bar was reached')
  // Only the base's check, or checks made before an answer check, which decide nothing.
  assert.equal(runSearchLine({ checks: 2, decided: 0, dropped_free: 0, bar_reached: 0 }), 'search: checked on the model as it was, and no change was tried at the search check')
})
test('a run’s timeline reads in the parts of the run, each search check a row', async () => {
  const { timelinePhases } = await import('./words.js')
  const at = (m) => `2026-12-13T12:${String(m).padStart(2, '0')}:00Z`
  // Paid run 7's order: the base, its search check, a change kept at search, the diagnose, a define edit.
  const rows = [{ at: at(9), what: 'stage', label: 'Improve quality' }, { at: at(10), what: 'step', opens_id: 'q-1a', label: 'Measured' }, { at: at(13), what: 'check', label: 'Compared' },
    { at: at(15), what: 'candidate', status: 'open', opens_id: 'c1' }, { at: at(16), what: 'step', opens_id: 'q-1a', label: 'Diagnose the failures' },
    { at: at(18), what: 'candidate', status: 'open', opens_id: 'c2' }, { at: at(24), what: 'candidate', status: 'kept', opens_id: 'c1' }]
  const checks = [{ run_id: 's-base', started_at: '2026-12-13T12:13:52Z', is_base: true, state: 'base' }, { run_id: 's-c1', started_at: '2026-12-13T12:15:59Z', candidate_id: 'c1', state: 'answer_checked' }]
  const got = timelinePhases(rows, checks)
  assert.deepEqual(got.map((p) => [p.key, p.label, p.rows.length]), [['start', RULES_FILE.search.phases.start.label, 3], ['search', 'Search phase', 3], ['answer', 'Answer phase', 3]])
  // The search phase holds the base's search check, the change the search rule decided and its check.
  assert.deepEqual(got[1].rows.map((r) => r.what), ['search', 'candidate', 'search'])
  assert.equal(got[1].rows[0].check.run_id, 's-base')
  // The answer phase opens at the paid diagnose, and holds what an answer check later said of the search edit.
  assert.deepEqual(got[2].rows.map((r) => r.label || r.status), ['Diagnose the failures', 'open', 'kept'])
  // A check made before a change's answer check does not make that change a search change: opening it starts the answer phase.
  const define = timelinePhases([{ at: at(14), what: 'candidate', status: 'open', opens_id: 'c9' }], [checks[0], { run_id: 's-c9', started_at: '2026-12-13T12:15:00Z', candidate_id: 'c9', state: 'before_answers' }])
  assert.deepEqual(define.map((p) => [p.key, p.rows.length]), [['search', 1], ['answer', 2]])
  // A run that made no search check has no parts: its timeline is one list, as it was.
  assert.equal(timelinePhases(rows, []), null)
  assert.equal(timelinePhases(rows, null), null)
})
test('an answer that was not right falls on one side of search, and nothing to find is never a miss', async () => {
  const { searchSide, bySearchSide, SEARCH_SIDES } = await import('./words.js')
  assert.equal(searchSide({ retrieval_group: 'missed_wrong', retrieval_state: 'short' }), 'missed')
  assert.equal(searchSide({ retrieval_group: 'found_wrong', retrieval_state: 'complete' }), 'found')
  assert.equal(searchSide({ retrieval_group: 'found_neither' }), 'found')
  assert.equal(searchSide({ retrieval_group: 'not_checkable', retrieval_state: 'nothing_to_find' }), 'nothing')
  assert.equal(searchSide({ retrieval_group: 'not_checkable', retrieval_state: 'not_checkable' }), 'unchecked')
  const rows = [{ a: { qid: 'a', retrieval_group: 'not_checkable', retrieval_state: 'nothing_to_find' } }, { a: { qid: 'b', retrieval_group: 'found_wrong' } }, { a: { qid: 'c', retrieval_group: 'missed_wrong' } }, { a: { qid: 'd', retrieval_group: 'found_wrong' } }]
  const got = bySearchSide(rows)
  assert.deepEqual(got.map((g) => [g.key, g.rows.map((r) => r.a.qid)]), [['missed', ['c']], ['found', ['b', 'd']], ['nothing', ['a']]])
  assert.equal(got[0].title, 'A field was never returned')
  assert.equal(got[1].title, 'Its calls returned the fields, and the answer was still wrong')
  assert.equal(got[2].title, `No field to search for: ${FW.answer_search.nothing_to_find.words}`)
  assert.equal(SEARCH_SIDES.length, 4)
  assert.deepEqual(bySearchSide([]), [])
})
test('a change’s targets count wrong tries only, and name the tries that were neither', async () => {
  const { targetTries, keptWhy } = await import('./words.js')
  // Paid run 8: one try with the change had no verdict. It was called wrong: "1 of 6 with it".
  const t = { n: 2, bf: 6, bw: 6, ba: 6, cf: 1, cw: 0, ca: 6 }
  assert.equal(targetTries(t), 'its 2 targets were wrong in 6 of 6 tries before and 0 of 6 with it (1 more was neither right nor wrong)')
  assert.equal(targetTries({ n: 1, bf: 3, bw: 2, ba: 5, cf: 0, cw: 0, ca: 5 }), 'its 1 target was wrong in 2 of 5 tries before (1 more was neither right nor wrong) and 0 of 5 with it')
  // A record that stored no count of wrong tries has only the tries that did not pass.
  assert.equal(targetTries({ n: 5, bf: 11, ba: 25, cf: 3, ca: 25 }), 'its 5 targets were wrong in 11 of 25 tries before and 3 of 25 with it')
  assert.equal(targetTries({ n: 1, bf: 1, ba: 2, cf: 0, ca: 0 }), '')
  assert.match(keptWhy({ targets: t, lost: [], score: null }, undefined, { reason: 'keep_rule_held' }), /were wrong in 6 of 6 tries before and 0 of 6 with it \(1 more was neither right nor wrong\)\./)
})
test('the search chart names a change once, at its newest check on the line', async () => {
  const { searchMarks } = await import('./words.js')
  // Paid run 8: Quality change 3 was checked four times before its answer check, and was named four times.
  const rows = [{ is_base: true, state: 'base' }, { candidate_id: 'c1', state: 'answer_checked' }, { candidate_id: 'c2', state: 'dropped' },
    ...[1, 2, 3, 4].map(() => ({ candidate_id: 'c3', state: 'before_answers', in_use: true }))]
  assert.deepEqual(searchMarks(rows), [1, 6])
  assert.deepEqual(searchMarks([]), [])
})
test('queries with no stored reason are listed without a line about a reason', async () => {
  const { slowReasons, slowReasonLine, slowCard, STILL_LIVE } = await import('./words.js')
  const live = [{ query_id: 'a', before: 3000, after: 3000 }, { query_id: 'b', before: 2000, after: 2000 }]
  // The tour's recording: the simulation stored no reason for its live queries.
  const none = slowReasons(live, new Map())
  assert.deepEqual(none.map((g) => [g.code, g.words, g.n]), [['UNKNOWN', '', 2]])
  assert.equal(slowReasonLine(none[0]), '2 queries, 5.00 s together.')
  assert.equal(slowCard({ total: 2, live, lost: [] }, none).say, STILL_LIVE)
  const some = slowReasons(live, new Map([['a', 'JOINED_FIELD: a named view that groups by a joined field']]))
  assert.deepEqual(some.map((g) => g.code), ['JOINED_FIELD', 'UNKNOWN'])
  assert.match(slowReasonLine(some[0]), /^1 query, 3\.00 s together: A named view/)
})
test('the glossary holds the words search first and the framework brought, and only words the app shows', () => {
  // The review of 12 Dec: each of these is a word a page now uses, in one to three plain sentences.
  const added = ['Search check', 'Working question', 'The bar', 'Dropped with no answer run', 'Phase', 'Route', 'Who settles it', 'Outcome of a try', 'Kind of edit', 'Attested source', 'Set aside', 'Overfit note']
  const terms = new Map(GLOSSARY.map((g) => [g.term, g]))
  for (const t of added) assert.ok(terms.has(t), `the glossary has no entry ${t}`)
  // No word in the glossary that the app never shows: the term itself, or a word it matches, is in a string the
  // app shows (app.js, words.js outside the glossary, the word lists in rules.json).
  const words = readFileSync(new URL('./words.js', import.meta.url), 'utf8')
  const start = words.indexOf('export const GLOSSARY = ['), end = words.indexOf('\n]\n', start)
  const shown = `${readFileSync(new URL('./app.js', import.meta.url), 'utf8')}\n${words.slice(0, start)}\n${words.slice(end)}\n${JSON.stringify(RULES_FILE)}`.toLowerCase()
  for (const t of added) {
    const g = terms.get(t)
    assert.ok([g.term, ...(g.match || [])].some((w) => shown.includes(w.toLowerCase())), `${t}: the app never shows it`)
  }
  // "The authority" is shown as "Who settles it"; the entry says both.
  assert.match(terms.get('Who settles it').plain, /authority/)
  // The working questions are no longer explained under Split alone.
  assert.ok(!(terms.get('Split').match || []).includes('working questions'))
})

test('a kept change is marked at the first point that measured its model, never at the base', () => {
  // The base check (state_n null: before any change) and one check that measured changes 1, 2 and 4 together.
  const points = [{ state_n: null, right_every: 74 }, { state_n: 3, right_every: 88 }]
  const markers = [{ kind: 'quality', change_n: 3, candidate_id: 'c4', candidate_name: 'Quality change 4: Name the full species' },
    { kind: 'quality', change_n: 1, candidate_id: 'c1', candidate_name: 'Quality change 1: season' },
    { kind: 'quality', change_n: 2, candidate_id: 'c2', candidate_name: 'Quality change 2: counts' },
    { kind: 'latency', change_n: 4, candidate_id: 'l1', candidate_name: 'Latency change 1' }]
  const got = keptMarks(points, markers, 'quality')
  assert.equal(got.length, 1)
  assert.equal(got[0].index, 1)
  assert.equal(got[0].label, 'Quality changes 1, 2 and 4 kept')
  assert.equal(got[0].open.candidate_id, 'c4')
  // A change with a point of its own keeps it; one no point measured has no mark.
  const own = keptMarks([{ state_n: null }, { state_n: 1 }, { state_n: 2 }], markers, 'quality')
  assert.deepEqual(own.map((k) => [k.index, k.label]), [[1, 'Quality change 1 kept'], [2, 'Quality change 2 kept']])
  assert.deepEqual(keptMarks([{ state_n: null }], markers, 'quality'), [])
  assert.equal(keptMarkLabel([{ candidate_name: 'Quality change 2' }, { candidate_name: 'Latency change 3' }]), 'Quality change 2 and Latency change 3 kept')
})

test('the search headline compares the first and latest check made the same way, and says what it counts', () => {
  // A base measured twice (the first replaced), two changes kept at search, one dropped, and two checks made before
  // a change's answer run. The headline is the one sentence of the latest compared check, per stored try; the first
  // compared check's sentence is beside it, and a check made before an answer run is never either.
  const rows = [
    { run_id: 'b1', is_base: true, state: 'base', in_use: true, replaced: true, compared: false, working_found: 27, working_items: 53, ranked_by: 'lexical' },
    { run_id: 'b2', is_base: true, state: 'base', in_use: true, compared: true, is_first_compared: true, working_found: 31, working_items: 53, ranked_by: 'lexical' },
    { run_id: 'c1', candidate_id: 'c1', state: 'answer_checked', in_use: true, compared: true, working_found: 32, working_items: 53, ranked_by: 'lexical' },
    { run_id: 'c2', candidate_id: 'c2', state: 'answer_checked', in_use: true, compared: true, is_latest_compared: true, working_found: 34, working_items: 53, ranked_by: 'lexical' },
    { run_id: 'c3', candidate_id: 'c3', state: 'dropped', working_found: 34, working_items: 53, ranked_by: 'lexical' },
    { run_id: 'c4', candidate_id: 'c4', state: 'before_answers', in_use: true, replaced: true, working_found: 36, working_items: 53, ranked_by: 'lexical' },
    { run_id: 'c4b', candidate_id: 'c4', state: 'before_answers', in_use: true, is_current: true, working_found: 36, working_items: 53, ranked_by: 'lexical' }]
  const counts = (check_run, try_n, first, rank1, later, listing, never) => ({ check_run, try_n, questions: 53, by_first_search: first, on_first_source: rank1,
    by_later_search: later, by_listing_only: listing, never_returned: never, no_route: 10, not_judged: 0, ranked: 'lexical' })
  const sentences = [counts('b2', 1, 36, 34, 6, 6, 5), counts('b2', 2, 37, 33, 8, 3, 5), counts('c2', 1, 41, 38, 4, 5, 3), counts('c2', 2, 41, 36, 6, 3, 3), counts('c4b', 1, 44, 42, 5, 5, 3)]
  const head = searchHeadline(rows, (id) => `change ${id}`, sentences)
  // The study's base, as the new measure reads it on the real record (FeederWatch, lexical).
  assert.equal(searchSentence(sentences[0]), 'The first search put everything a right answer reads on one source for 36 of 53 questions (34 on the first source returned). 6 more needed a second search, 6 a listing, 5 never got it. 10 questions have no field to search for. Searches were ranked by: lexical.')
  assert.equal(head.title, 'At the latest search check, on the first stored try: The first search put everything a right answer reads on one source for 41 of 53 questions (38 on the first source returned). 4 more needed a second search, 5 a listing, 3 never got it. 10 questions have no field to search for. Searches were ranked by: lexical.')
  assert.match(head.lines[0], /^At the same check, try 2: The first search put everything a right answer reads on one source for 41 of 53 questions \(36 on the first source returned\)/)
  assert.match(head.lines[1], /^At the first search check, try 1: .* for 36 of 53 questions/)
  assert.match(head.lines[3], /^The two checks were made the same way: the model before any change of its run, then change c2/)
  assert.equal(head.lines[4], `${SEARCH_CHECK_COUNTS} ${SEARCH_NOT_A_LIMIT}`)
  assert.match(head.lines[4], /A listing is the sign of a search failure worth fixing/)
  assert.match(head.lines[5], /^A later check, made before the answer run of change c4: The first search put everything a right answer reads on one source for 44 of 53 questions .* It decides nothing and is not compared with the others/)
  // No line counts fields or "things", and none sets two units side by side.
  for (const t of [head.title, ...head.lines]) assert.doesNotMatch(t, /things|whole route/)
  // A try that never got a field may have read its name in a description that came back: said, when any did.
  assert.match(searchSentence({ ...sentences[0], named_in_description: 2 }), /6 a listing, 5 never got it from a search or a listing \(2 of them read the field’?'?s name in a description or a package guide that came back\)\. 10 questions/)
  // Who picked the fields is said after how the searches were ranked, from what the answers reported.
  assert.match(searchSentence({ ...sentences[0], picked: 'none' }), /Searches were ranked by: lexical, top hits only \(no model picked the fields\)\.$/)
  assert.match(searchSentence({ ...sentences[0], ranked: 'semantic', picked: 'model' }), /Searches were ranked by: embeddings, fields picked by the server’?'?s model\.$/)
  assert.match(searchSentence({ ...sentences[0], picked: 'model,none' }), /the server’?'?s model picked the fields of some answers and not of others\.$/)
  // Two checks ranked differently are never compared: the page says so, and shows both.
  const mixed = searchHeadline(rows.map((r) => (r.run_id === 'c2' ? { ...r, ranked_by: 'semantic' } : r)), (id) => `change ${id}`, sentences.map((x) => (x.check_run === 'c2' ? { ...x, ranked: 'semantic' } : x)))
  assert.match(mixed.title, /Searches were ranked by: embeddings\.$/)
  assert.ok(mixed.lines.includes('The two checks ranked their searches differently (lexical, then embeddings), so their numbers are not compared.'))
  assert.equal(head.latest.run_id, 'c2')
  // A replaced check is off the line and says why; one that stands says nothing.
  assert.equal(searchOnLine(rows[0]), false)
  assert.equal(searchOnLine(rows[5]), false)
  assert.equal(searchOnLine(rows[6]), true)
  assert.match(replacedWords(rows[0]), /^Measured again later in this run/)
  assert.match(replacedWords(rows[5]), /^An earlier check of this change/)
  assert.equal(replacedWords(rows[1]), null)
  // One check only: no comparison is claimed.
  assert.match(searchHeadline([rows[1]], undefined, sentences).title, /^At the search check, on the first stored try: The first search put everything a right answer reads on one source for 36 of 53 questions/)
  // A record with no try rows says so, and never falls back to another count.
  assert.equal(searchHeadline([rows[1]]).title, 'The search check read no try.')
  assert.equal(searchHeadline([]), null)
})
test('each search status reads beside how its answers came out', () => {
  const split = searchSplit([{ status: 'never', questions: 5, answered: 5, right_every: 3, right_some: 0, right_none: 2 }, { status: 'listing', questions: 6, answered: 6, right_every: 5, right_some: 1, right_none: 0 },
    { status: 'first_search', questions: 36, answered: 36, right_every: 34, right_some: 1, right_none: 1 }])
  // The search outcomes beside how the answers came out, best first.
  assert.deepEqual(split.rows.map((r) => [r.label, r.questions, r.every, r.some, r.none]), [['found by the first search', 36, 34, 1, 1], ['needed a listing', 6, 5, 1, 0], ['never returned', 5, 3, 0, 2]])
  assert.equal(split.answered, 47)
  assert.equal(searchSplit([{ status: 'never', questions: 3, answered: 0 }]).answered, 0)
  assert.equal(answersRightWords('every'), 'Right on every try')
  // The other two labels are the rules file's own (compare_rules.SERIES_READINGS), read, never typed on the page.
  assert.equal(answersRightWords('some'), 'Right on some tries')
  assert.equal(answersRightWords('none'), 'Right on no try')
  assert.equal(answersRightWords(null), '')
  // The answer run's own sentence is the same measure as the search check's, and says so.
  assert.match(ANSWER_SEARCH_COUNTS, /^This is the same measure the search check reads, in questions/)
})

test('a question that cannot be answered in full is one of three cases, each in its own words', () => {
  // 1. The model lacks a definition it could have (a gap in the model), and 2. the data has no such thing: both
  // read "no field to search for", and each says which.
  assert.equal(searchStatusOf('no_route', 'definition').label, 'no field to search for: the model lacks a definition')
  assert.equal(searchStatusOf('no_route', 'data').label, 'no field to search for: the data has no such thing')
  assert.match(searchStatusOf('no_route', 'definition').words, /This is a gap in the model: a change that defines the term fixes it$/)
  // A line stored before its entries said which claims neither.
  assert.equal(searchStatusOf('no_route', '').label, 'no field to search for')
  assert.notEqual(searchStatusOf('no_route', 'data').words, searchStatusOf('no_route', 'definition').words)
  assert.equal(searchStatusOf('never').label, 'never returned')
  const split = searchSplit([{ status: 'no_route', lacks: 'definition', questions: 7, answered: 7, right_every: 3, right_some: 0, right_none: 4 },
    { status: 'no_route', lacks: 'data', questions: 3, answered: 3, right_every: 3, right_some: 0, right_none: 0 }])
  assert.deepEqual(split.rows.map((r) => [r.label, r.questions]), [['no field to search for: the model lacks a definition', 7], ['no field to search for: the data has no such thing', 3]])
  const said = RULES_FILE.framework.rests_on
  const lacks = restsOnOf({}, [{ query: '', missing_json: JSON.stringify([{ term: 'bird families', lacks: 'data', why: 'no table holds a family' }, { term: 'full species name', why: 'the model has only a code' }]) }])
  assert.deepEqual(lacks.map((r) => [r.term, r.labels[0]]), [['bird families', said.missing_data], ['full species name', said.missing]])
  // 3. The data does not cover all that was asked: the question has a route, so it is no "no field to search for".
  const short = restsOnOf({ kind: 'unanswerable', mustState: 'the data does not include seasons before 2020-21' }, [{ query: 'run: observations -> { aggregate: site_count }', missing_json: '[]' }])
  assert.deepEqual(short.map((r) => [r.term, r.labels[0]]), [['The data does not include seasons before 2020-21', said.data_short]])
  // An unanswerable golden with no route says nothing of the kind.
  assert.deepEqual(restsOnOf({ kind: 'unanswerable', mustState: 'x' }, [{ query: '', missing_json: '[]' }]), [])
})

test('a dropped change is never said to be waiting for a commit', () => {
  const edit = { base_commit: 'f2e76c2' }
  assert.equal(editCommitWords(edit, { status: 'dropped' }), 'None: the change was dropped and undone, so it was never committed')
  assert.equal(editCommitWords(edit, { status: 'kept' }), 'Not committed yet: the commit is stored when the next candidate opens or the run ends')
  assert.equal(editCommitWords(edit), 'Not committed yet: the commit is stored when the next candidate opens or the run ends')
  assert.equal(editCommitWords({}, { status: 'dropped' }), null)
})

test('what the server ranked for a question: the needed field, where it ranked on each list, and what cut it', () => {
  // The owner's question, 2026-12-14: was "number of sites" a measure search, and why did it not return
  // observations.site_count? The record keeps the server's trace, and the page says it in words.
  const row = (check, at, rank, field, cos, kw, served, cut, more = {}) => ({ check_run: check, started_at: at, qid: 'q', attempt: 1, seq: 1, target_index: 0,
    target_type: 'measure', target_text: 'number of sites', picking: 'unjudged', fused_rank: rank, field_name: field, kind: 'measure', needed: false,
    cosine_rank: cos, keyword_rank: kw, served, cut_by: cut, ...more })
  const rows = [row('s-old', '2026-12-13T00:00:00Z', 1, 'sites.x', 1, 1, true, null),
    row('s-new', '2026-12-14T00:00:00Z', 3, 'observations.site_count', 1, 5, false, 'top_hits', { needed: true }),
    row('s-new', '2026-12-14T00:00:00Z', 1, 'sites.site_description_count', 3, 1, true, null),
    row('s-new', '2026-12-14T00:00:00Z', 2, 'sites.described_site_count', 2, 2, true, null),
    { ...row('s-new', '2026-12-14T00:00:00Z', 1, 'sites.has_cats', 1, 1, true, null), target_index: 1, target_type: 'dimension', target_text: 'cats present' }]
  const t = traceTables(rows)
  // The latest check only, try by try, call by call, target by target, each in rank order.
  assert.equal(t.check_run, 's-new')
  assert.deepEqual(t.tries.map((x) => [x.attempt, x.calls.map((c) => [c.seq, c.targets.map((g) => g.rows.map((r) => r.fused_rank))])]), [[1, [[1, [[1, 2, 3], [1]]]]]])
  const target = t.tries[0].calls[0].targets[0]
  assert.equal(traceTargetTitle(target), 'measure: number of sites')
  assert.equal(traceWhy(target), 'observations.site_count ranked 3 of the measures for “number of sites” (1 by closeness of meaning, 5 by keywords) and was not served: with no model picking, the response serves only the top 3 measures and top 5 dimensions of a target, counted over every kept source, and this field ranked below them.')
  assert.equal(cutWords('not_picked'), 'the server’s model was shown it on its source and did not pick it'.replace('’', "'"))
  assert.equal(traceWhy(t.tries[0].calls[0].targets[1]), 'None of the fields this question needs is among the 1 fields search ranked for this target.')
  // A sentence of its description the index does not hold is said, with the word that filed it as a rule.
  const ruled = { ...target, rows: target.rows.map((r) => (r.needed ? { ...r, rule_sentences: 'Number of distinct sites, valid rows only.', rule_words: 'only' } : r)) }
  assert.match(traceWhy(ruled), /The index does not hold this sentence of its description, because the word “only” files it as a rule: “Number of distinct sites, valid rows only\.”$/)
  // Served: said as that.
  assert.match(traceWhy({ ...target, rows: target.rows.map((r) => ({ ...r, served: true })) }), /and was served\.$/)
  // Picked, and the response left it out. Served is what the response held, so the page says both.
  const cutRow = { ...target.rows.find((r) => r.needed), picking: 'judged', picked_by_model: true, served: false, cut_by: 'left_out' }
  assert.match(traceWhy({ ...target, rows: [cutRow] }), /and was not served: it was picked for this target, and the response did not hold it\.$/)
  assert.equal(servedWords(cutRow), 'No: the response left it out')
  assert.equal(servedWords({ served: false, cut_by: 'not_picked' }), 'No')
  assert.equal(servedWords({ served: true }), 'Yes')
  // In the response, and not because of this target: another target of the call got it.
  assert.equal(servedWords({ served: true, for_target: false }), 'Yes, for another target')
  assert.equal(servedWords({ served: true, for_target: true }), 'Yes')
  assert.match(traceWhy({ ...target, rows: [{ ...cutRow, served: true, cut_by: null, for_target: false }] }), /and is in the response for another target of this call, not for this one\.$/)
  // A long list shows its first 15 and every needed field below them.
  const long = Array.from({ length: 30 }, (_, i) => row('s', 'x', i + 1, `s.f${i}`, i + 1, i + 1, false, 'top_hits', { needed: i === 27 }))
  assert.deepEqual(traceRows(long).map((r) => r.fused_rank), [...Array.from({ length: 15 }, (_, i) => i + 1), 28])
  assert.equal(traceTables([]), null)
  assert.match(NO_TRACE, /^This record holds no trace of what the server ranked for this question/)
})

test('a search change kept on questions it did not aim at says so', () => {
  // The owner's ruling of 2026-12-15: if it helps, keep it. The rule keeps a change that moved any question up and
  // none down, and the page says when the questions it aimed at are not among them.
  const moves = [{ qid: 'b', moved: 'gained' }, { qid: 'c', moved: 'gained' }, { qid: 'd', moved: 'same' }]
  assert.equal(keptOffAim('a', moves), 'It was kept on 2 questions it did not aim at. The question it aimed at stayed the same.')
  assert.equal(keptOffAim('a,e', moves.slice(0, 1)), 'It was kept on 1 question it did not aim at. The 2 questions it aimed at stayed the same.')
  // An aimed question among those that got better, no aim at all, or none got better: nothing to say.
  assert.equal(keptOffAim('b', moves), null)
  assert.equal(keptOffAim('', moves), null)
  assert.equal(keptOffAim('a', []), null)
})

test('a question page offers each search check that holds a trace, named by how it was ranked and who picked', () => {
  // The owner wants to read the same call with no model and with the model. Each check that holds a trace for the
  // question is a choice, the newest first, and the tables are of the one chosen.
  const row = (check, at, mode, picking, field) => ({ check_run: check, started_at: at, model_version: 'c0ffee', search_mode: mode, picking,
    qid: 'q', attempt: 1, seq: 1, target_index: 0, target_type: 'measure', target_text: 'x', fused_rank: 1, field_name: field, served: true })
  const rows = [row('s-lx', '2026-12-15T07:00:00Z', 'lexical', 'unjudged', 'a.f'), row('s-smm', '2026-12-15T07:20:00Z', 'semantic+model', 'judged', 'a.g'),
    row('s-sm', '2026-12-15T07:10:00Z', 'semantic', 'unjudged', 'a.h'), row('s-smm', '2026-12-15T07:20:00Z', 'semantic+model', 'judged', 'a.i')]
  const checks = traceChecks(rows)
  assert.deepEqual(checks.map((c) => [c.check_run, c.search_mode]), [['s-smm', 'semantic+model'], ['s-sm', 'semantic'], ['s-lx', 'lexical']])
  assert.deepEqual(checks.map(traceCheckName), ['Embeddings, fields picked by the server’s model'.replace('’', "'"),
    'Embeddings, top hits only (no model picked the fields)', 'Lexical, top hits only (no model picked the fields)'])
  // The tables of the chosen check; the newest when none is chosen, or when the choice is not among them.
  assert.equal(traceTables(rows).check_run, 's-smm')
  assert.equal(traceTables(rows, 's-lx').check_run, 's-lx')
  assert.deepEqual(traceTables(rows, 's-lx').tries[0].calls[0].targets[0].rows.map((r) => r.field_name), ['a.f'])
  assert.equal(traceTables(rows, 'gone').check_run, 's-smm')
  // A model that picked for some answers only, and a check stored with no mode (it says who picked by its trace).
  assert.equal(traceCheckName({ search_mode: 'lexical+model-in-part' }), 'Lexical, the server’s model picked the fields of some answers and not of others'.replace('’', "'"))
  assert.equal(traceCheckName({ search_mode: null, picking: 'judged' }), 'Fields picked by the server’s model'.replace('’', "'"))
  assert.deepEqual(traceChecks([]), [])
})

test("a change's status, reason, kind and stop are said from its stored codes, in rules.json's words", async () => {
  const { candidateWords } = await import('./words.js')
  const dropped = candidateWords({ status: 'dropped', reason: 'score_rises', kind: 'quality', undecided: false })
  assert.equal(dropped.status_words, RULES_FILE.status_words.dropped)
  assert.equal(dropped.reason_words, RULES_FILE.reasons.score_rises.words)
  assert.equal(dropped.status_label, `${RULES_FILE.status_words.dropped}: ${RULES_FILE.reasons.score_rises.words}`)
  assert.equal(dropped.kind_label, 'Improve quality')
  assert.equal(dropped.stop_reason_label, null)
  assert.equal(candidateWords({ status: 'kept', kind: 'latency', confirm_run_id: 'r1', undecided: false }).status_label, RULES_FILE.kept_replayed)
  assert.equal(candidateWords({ status: 'kept', kind: 'latency', undecided: false }).status_label, RULES_FILE.status_words.kept)
  assert.match(candidateWords({ status: 'undecided', reason: 'needs_approval', kind: 'latency', undecided: false }).status_label, /^waiting for a person: every rule held/)
  const stopped = candidateWords({ status: 'open', kind: 'quality', undecided: true, stop_reason: 'check_invalid' })
  assert.equal(stopped.status_label, 'stopped before it was decided')
  assert.equal(stopped.stop_reason_label, RULES_FILE.stop_reasons.check_invalid)
  assert.equal(candidateWords({ status: 'open', kind: 'quality', undecided: true, stop_reason: 'exit 2' }).stop_reason_label, 'its command failed (exit 2)')
  assert.equal(candidateWords({ status: 'open', kind: 'quality', undecided: true, stop_reason: 'new_code' }).stop_reason_label, 'new code')
})

test("a step, a run's kinds, its title, a measurement's selection and a timeline row are said from their codes", async () => {
  const { kindStatusWords, runTitle, selectionWords, timelineWords } = await import('./words.js')
  assert.deepEqual(kindStatusWords({ kind: 'improve_quality', status: 'lost', reason: 'platform_limit' }),
    { kind_label: 'Improve quality', status_label: RULES_FILE.status_words.lost, reason_label: RULES_FILE.stop_reasons.platform_limit })
  assert.equal(kindStatusWords({ kind: 'report', status: 'stopped', reason: 'exit 3' }).reason_label, 'its command failed (exit 3)')
  assert.equal(runTitle('improve-quality,measure-latency'), 'Improve quality, then measure latency')
  assert.equal(runTitle(null), 'Run')
  assert.deepEqual(selectionWords({ selection: 'all', selection_reason: 'few_targets' }),
    { selection_label: RULES_FILE.selections.all, selection_reason_label: RULES_FILE.fallbacks.few_targets })
  // A workflow step with no label says its task; a voided step says why it was voided.
  assert.deepEqual(timelineWords({ what: 'stage', label: null, task: 'review-set', status: 'stopped', reason_code: 'needs_person' }),
    { label: 'Review the set', status_label: 'stopped', reason: RULES_FILE.stop_reasons.needs_person })
  assert.equal(timelineWords({ what: 'step', label: 'x', status: 'voided', void_why: null }).reason, 'no reason was given')
  assert.equal(timelineWords({ what: 'check', status: 'INVALID', detail: '3 and 4 of 9 right', failed_test: 'unscored,quick' }).detail,
    `3 and 4 of 9 right; not a valid number: ${RULES_FILE.check_tests.unscored}; ${RULES_FILE.check_tests.quick}`)
  const over = timelineWords({ what: 'candidate', status: 'kept', name: 'Quality change 1', overturned: true, next_hhmm: '16:23', next_reason: 'lost_at_confirm' })
  assert.equal(over.label, `Quality change 1 kept at first; set aside at 16:23 when a later check said ${RULES_FILE.reasons.lost_at_confirm.words}`)
  assert.equal(over.status_label, 'kept at first, then set aside')
  const set = timelineWords({ what: 'candidate', status: 'dropped', name: null, prev_outcome: 'kept', reason_code: 'score_rises' })
  assert.equal(set.label, `A change set aside, not kept: ${RULES_FILE.reasons.score_rises.words}`)
  assert.equal(timelineWords({ what: 'candidate', status: 'kept', name: 'Latency change 1', candidate_kind: 'latency' }).label, 'Latency change 1 kept, built and checked by a replay')
})

import { bytesDayWords, paysWords } from './words.js'
test('an option says its bytes a day beside today, and an unknown end is never left out in silence', () => {
  const o = { warehouse_bytes_per_day_low: 8.2e9, warehouse_bytes_per_day_high: 11.9e9, today_bytes_per_day: 9.3e9 }
  assert.equal(bytesDayWords({ ...o, today_bytes_basis: 'measured' }), '8.2 GB to 12 GB (predicted), 12% less to 28% more than today; 9.3 GB today (measured)')
  assert.equal(bytesDayWords({ ...o, warehouse_bytes_per_day_high: 8.2e9, today_bytes_basis: 'estimated' }), '8.2 GB (predicted), 12% less than today; 9.3 GB today (estimated)')
  assert.equal(bytesDayWords({ ...o, warehouse_bytes_per_day_high: null }), 'at least 8.2 GB (predicted); 9.3 GB today')
  assert.equal(bytesDayWords({ ...o, warehouse_bytes_per_day_low: null, warehouse_bytes_per_day_high: null }), null)
})
test('whether an option pays for its refreshes, and what is said when no log counted the reads', () => {
  const o = { break_even_reads_per_refresh_low: 1.83, break_even_reads_per_refresh_high: 5.12, reads_per_refresh: 3.6, pays_for_builds: 'about even' }
  assert.equal(paysWords(o), 'A refresh pays for itself after 1.8 to 5.1 reads; the log shows 3.6 between refreshes: about even')
  assert.equal(paysWords({ ...o, reads_per_refresh: null, pays_for_builds: '' }), 'A refresh pays for itself after 1.8 to 5.1 reads. How many it gets is not known: no log counted them')
  assert.equal(paysWords({ ...o, break_even_reads_per_refresh_low: 1, break_even_reads_per_refresh_high: null, pays_for_builds: null }), 'A refresh pays for itself after at least 1 read; the log shows 3.6 between refreshes: whether it pays is not known, since the most it needs is not')
  assert.equal(paysWords({ pays_for_builds: 'never' }), 'Never, on cost alone: a read of its tables costs no less than the query does today')
  assert.equal(paysWords({ pays_for_builds: '' }), null)
})

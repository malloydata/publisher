// node --test words.test.mjs : the app's number formats and words. Not copied into a package.
import test from 'node:test'
import assert from 'node:assert/strict'
import { GLOSSARY, when, dur, secs, secsRange, secsChange, usd, pct, of, range, between, plural, effectText, answerKey, outcomeText, fisher, pValue, errorText, sourceWords, queryLine, histogram, notScored, delta, selectionText, recentLine, rangesOverlap } from './words.js'

test('times are UTC and never a raw timestamp', () => {
  assert.equal(when('2026-12-02T19:08:58.000Z'), 'Dec 2, 19:08')
  assert.equal(when(null), '')
})
test('a duration reads in the largest two units', () => {
  assert.equal(dur(45), '45 s')
  assert.equal(dur(202), '3 min 22 s')
  assert.equal(dur(3840), '1 h 4 min')
  assert.equal(dur(null), null)
})
test('a missing number is null, never zero', () => {
  assert.equal(secs(null), null)
  assert.equal(usd(undefined), null)
  assert.equal(of(null, 10), null)
  assert.equal(between(null, null, 82), null)
  assert.equal(range(null, null), '')
})
test('numbers', () => {
  assert.equal(secs(840), '0.84 s')
  assert.equal(secs(12300), '12.3 s')
  assert.equal(usd(1.5), '$1.50')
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

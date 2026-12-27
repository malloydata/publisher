// The optimize history app, on the data app kit (malloy-html-data-apps). Written into the history package's public/
// (one package per environment, holding every target's history) by eval-loop/scripts/history_model.py; fix it in the
// template, never in a copy. It shows one target at a time: ?target=<package> in the address.
//
// Who opens it: the modeler who asked for an optimize run, when it ends and when they review its pull request.
// It tells one story in three steps: the traffic, quality over time, latency over time. Each step's page covers
// both measuring and improving.
//
// Pages, by address (every one a hash route in index.html, so a link stays inside the frame a console puts it in).
// There is one .html file: a console lists each one under public/ as a data app of its own. When index.html's
// <html data-run> names a workflow run, the Runs page links to that run's page first.
//   #/                    How it works: the two loops, before any number
//   #/overview            Overview: answers right at the latest check beside the one it may be compared with, and query time from the first replay to the latest
//                         (the one before and after), with its chart over time and the kept changes marked on it;
//                         each improve run; what needs a person
//   #/quality             the rules; the questions and their goldens; quality over time with every edit and why it was
//                         kept or not; what search found at each search check; the reported number; why answers
//                         failed; Search (#/quality-search): each question at the latest search check
//                                                             -> question, measurement, candidate
//   #/latency             the rules; the workload; latency over time with every change of tables; each change's
//                         forecast and measured result; where the time goes; targets by source; the traffic
//                                                             -> measurement, query, candidate
//   Reached by links: #/runs (every run), #/candidates (every candidate), #/glossary (the words), and the two
//   "How it works" pages, #/life-of-a-question and #/life-of-a-stored-table: one screen each, the case a guide follows
//   before and after, with the change between. "Show me around" (guide.js) walks a person through the app itself:
//   in the masthead, on How it works, and from ?guide=quality or ?guide=latency in the address.
//   Old addresses still open: #/set and #/questions open Quality; #/use and #/domains open Latency.
//   #/run/<id>            one run: what search found, its story, timeline, checks, candidates, measurements, flips
//   #/measurement/<id>    one eval run or replay: rates per split, every answer or query, issues
//   #/answer/<key>        one answer: verdict, the judge's reason, the answer, the final query, its golden, its search
//   #/question/<qid>      one question over time: its golden (value, both queries, each revision), its answers,
//                         flips, issues, candidates
//   #/candidate/<id>      one change: its search check (when it had one), what and why, the keep rule's evidence, the forecast and how it was made, the
//                         other sets of tables it was chosen over, its measurements, its life
//   #/query/<id>          one replayed query: its time in every replay, and its forecast with each set of tables
//   #/option/<key>        one set of tables the simulator scored: what it builds, what a refresh costs, each query
//
// Every number, status and label comes from a named view of history.malloy; this file lays them out and writes
// sentences from them. It shows goldens: the app is for the people optimizing. Publisher does not authenticate anyone,
// so a private history is restricted at the gateway in front of it. (The scripts an agent runs never print a golden.)
// DOM calls only: no model value passes through innerHTML.
import { dataApp, block as kitBlock, dataTable, pageHead, blocks, markReady, h as kitH, query as rawQuery, S, C, store } from './kit/kit.js'
import { GLOSSARY, when, clock, day, dur, secs, secsRange, secsChange, pairWords, CALL_ROLE, passedOver, MISS_REASON, SEARCH_MODE, targetLine, listedOf, count, bytes, tokenWords, pct, of, range, outcomeText, plural, effectText, effectWithTokens, tokenChangeText, answerKey, changeLine, errorText, sourceWords,
  queryLine, parse, notScored, delta, isTrue, isBlocked, selectionText, recentLine, METRIC_WORDS, MIN_HEADLINE, qualityHeadline, requestSummary, runOutcome, stoppedEarly, droppedWhy, keptWhy, candidateWords, kindStatusWords, runTitle, selectionWords, timelineWords, TRIGGER_WORDS, droppedAnswers, droppedSlower, reasonWords, resultWords,
  groupTries, tryWords, wasCut, withoutMoney, searchHead, searchNotRightLine, notRightWords, groupsLine, SPLIT_LEAD, entitiesFound, SEARCH_GROUPS, SEARCH_WORDS, gateWords, trafficLine, qualityNow, latencyNow, markWords, needsApproval, PLANTED_MARK, overviewQualityLine, overviewLatencyLine, qualityPointWhat, qualityPointCounts, measuredOnQuality, missRows, causeWords, causesBefore, tableAnnotations, builtTableWords, caveatHead, isScored, repairedLine, showInTable, leadChange, refusedShort, keptAfter, keptQualityLine, keptLatencyLine, KEPT_STATUSES, marksOn, qualityRules, latencyRules, workloadLine, cadenceWords,
  bytesKnown, noBytesNote, SOME_BYTES_NOTE, bytesCell, baselineLine, newestSimulation, proposedOptions, queryForecasts, refusalLines, diffFiles, editCount, editCut, shortCommit, webUrl, partRunIds, undoneTitle, plantedTitle,
  aimedAtLine, repeatedRound, latencyPairs, unpairedReplays, unpairedLine, entityName, settledAt, settledWords, runSearchLine, timelinePhases, bySearchSide, STILL_LIVE,
  LOOPS_LINE, NO_SEARCH_CHECK, NO_SEARCH_IN_RECORD, SEARCH_CHECK_COUNTS, SEARCH_NOT_A_LIMIT, ANSWER_SEARCH_COUNTS, searchHeadline, searchSentence, searchSentences, attestedLabel, traceTables, traceChecks, traceCheckName, traceRows, traceWhy, traceTargetTitle, servedWords, keptOffAim, cutWords, NO_TRACE, searchTone, searchStatusOrder, rankedWords, replacedWords, editCommitWords, answersRightWords, searchSplit, searchStatusOf, WAITING_LABEL, searchStatusLabel, searchStatusWords, searchFound, searchCauseWords, searchBarLine, searchLimitLine, SEARCH_STALE, searchCountLine, avoidedLine, searchStateWords, searchCard, searchBarState, beforeAnswers, searchOnLine,
  searchModeLine, lexicalWarning, auditWords, OWNER, noWorkingWords, fasterBy, timesShown, sameShown, notKeptSentence, BEFORE_LINE, recordingLine,
  servedFromWords, queryShort, timeShares, topShareLine, moreShareLine, isTile, latencyResult, resultLine, savedWords, UNCHANGED_LIVE, unchangedWords, lostWords, liveNow, slowReasons, slowReasonLine, firstSentence, DETAIL_PAGES, crumbText, backText, backFromGlossary,
  workloadCard, replaysCard, optionsCard, tablesCard, queriesCard, slowCard, questionsCard, scoreCard, failuresCard, candidatesCard,
  repairMarks, placeRepairs, TERMS, storyLines, examplesLine, QUALITY_LOOP, LATENCY_LOOP, RING_HINT, ringShown, ringPhases, phaseOf, stepsWords,
  countText, triesOf, triesWords, firstAndLatest, comparedPair, setChangeWords, setChangeLine, keptEditLine, qualityHeadWords, qualityTriesLine, rightSomeLine, rightBeforeAndWith, splitLine, latencyHeadWords, slowestLine, chartTimes, timeTick, qualityPointTip, latencyPointTip, keptMarks, runChange, runTries, qualityScoreLine, measurementScoreLine, measuredOnce, NO_QUALITY, NO_PAIR,
  searchIndexLine, heldOutSearchWords, heldOutRoutesRestWords, heldOutFindingWords, heldOutRoutesWords, measurementTitle, voidedWords, hitUnmatched, verdictParts, verdictKey, verdictText, humanWhy, NEEDS_HUMAN, tryOutcomeWords, setAsideWords, editKindLine, routeCheckWords, answerSearch, staleRoutes, seriesOf, seriesTriesLine, seriesReadingLine, targetTries, searchMarks, restsOn, settledLines, restsOnWords, routesByQuestion, routesWrittenLine, unattestedWords, overfitLine, OVERFIT_NOTE_WORDS, HELD_OUT_SPLITS, modelFinding, MODEL_READER, signerWords, checkTries, checkLeftOut, awaitsSignoff, routesBySource, readsLine, queryRunLine, authorityWords, notRightReason, nothingGroups, nothingCount, notCheckedCount, notCheckedLine, nothingLine, HOLDOUT_WORDS, issueWords, GAP_WORDS, neededRows, neededHeadline, unstableAtBaseWords, searchEndedBy, wrongOfTries, readableValue, measurementTries, firstMeasurement, latestMeasurement, measurementOfTry, tryPlace, numberWord, workedOutLine, rubricParts, askedAgainLine, SECOND_WAY_NOT_STORED, mdBlocks, mdInline, runLead, latencyKeepRule, setRules, rule, testWords, flipWords, plainOf, movedBy, askedSplit, changeLead, storedWords, plainReason, optionTitle, optionWords, originWords, leftLive, leftOutLines, noForecastGain } from './words.js'
import { GUIDES, pickQuestion, missedField, usedAddition, pickSlowQuery, allSameRows, annotationFor, qualitySteps, latencySteps, createGuide, guideChoices, navButton } from './guide.js'
// Every query's rows, with a change's words added (withWords).
const kitQuery = (q) => rawQuery(q).then(withWords)

const MODEL = 'index.malloy'
// The target this page shows: ?target=<package> in the address, kept as links move between pages (they change only
// the part after #). The model holds every target's history, so every query is scoped to it. With no target named,
// start() asks the model which targets there are and opens the most recently run one.
const TARGET = new URLSearchParams(location.search).get('target') || document.documentElement.dataset.target || ''
const scope = (more) => `+ { where: ${[`target = ${S.lit(TARGET)}`, more].filter(Boolean).join(', ')} }`
const all = (source, view) => `run: ${source} -> ${view} ${scope()}`
const one = (source, view, field, id) => `run: ${source} -> ${view} ${scope(`${field} = ${S.lit(id)}`)}`
/** The address of this page for another target, at its Overview. */
const targetHref = (t, at = '') => { const q = new URLSearchParams(location.search); q.set('target', t); return `?${q}#/${at}` }
// Every query the app runs. An id reaches a query only through S.lit, which escapes it.
const Q = {
  targets: 'run: targets -> picker',
  names: all('names', 'every'),
  quality: all('quality_points', 'trend'),
  search: all('retrieval_points', 'trend'),
  recent: all('recently_asked', 'by_check'),
  windows: all('log_samples', 'by_window'),
  latency: all('measurements', 'latency_trend'),
  attention: all('attention', 'needs_person'),
  runs: all('workflows', 'run_row'),
  runTotal: all('workflows', 'run_total'),
  candidates: all('candidates', 'candidate_row'),
  candidateCounts: all('candidates', 'status_counts'),
  questions: all('questions', 'by_question'),
  options: all('options', 'by_option'),
  setEvents: all('set_events', 'by_day'),
  story: all('candidate_evidence', 'story'),
  trafficSources: all('timings', 'traffic_by_source'),
  trafficQueries: all('timings', 'traffic_by_query'),
  needEntities: all('needs', 'by_entity'),
  mostAsked: all('questions', 'most_asked'),
  setAudit: all('set_audits', 'latest'),
  searchModes: all('tool_calls', 'by_mode'),
  runModes: (id) => one('tool_calls', 'by_mode', 'workflow_run_id', id),
  checkSplits: (id) => one('check_splits', 'in_run', 'workflow_run_id', id),
  // One run, a part at a time: one query joining every table of a run at once took half a minute on a large run.
  run: (id) => [one('workflows', 'run_row', 'workflow_run_id', id), one('measurements', 'in_run', 'workflow_run_id', id), one('checks', 'in_run', 'workflow_run_id', id), one('check_splits', 'in_run', 'workflow_run_id', id),
    one('log_samples', 'in_run', 'workflow_run_id', id), one('flips', 'in_run', 'workflow_run_id', id)],
  timeline: (id) => one('timeline', 'by_time', 'workflow_run_id', id),
  runSearch: (id) => one('retrieval_points', 'in_run', 'workflow_run_id', id),
  measurement: (id) => one('measurements', 'one', 'run_id', id),
  // The state of the search index a measurement ran on: in the stored measurement's own settings.
  measurementIndex: (id) => `run: stored_measurement -> { where: target = ${S.lit(TARGET)}, run_id = ${S.lit(id)}; select: settings_json; limit: 5 }`,
  splits: (id) => one('measurement_splits', 'by_split', 'run_id', id),
  answers: (id) => one('answers', 'by_question', 'run_id', id),
  timings: (id) => one('timings', 'by_query', 'run_id', id),
  latestTimings: all('timings', 'latest_replay'),
  candidateRuns: (id) => one('candidate_runs', 'of_candidate', 'candidate_id', id),
  optionRows: (id) => one('option_rows', 'for_row', 'query_id', id),
  option: (key) => one('options', 'by_option', '`key`', key),
  optionQueries: (key) => one('option_rows', 'for_option', 'option_key', key),
  issues: (id) => one('issues', 'by_issue', 'run_id', id),
  answer: (key) => one('answers', 'one', '`key`', key),
  questionAnswers: (qid) => one('answers', 'by_run', 'qid', qid),
  question: (qid) => one('questions', 'one', 'qid', qid),
  keyHistory: (qid) => one('golden_history', 'revisions', 'qid', qid),
  questionSearch: (qid) => one('search_items', 'by_check', 'qid', qid),
  // What the server ranked for each target of each call of the question's search checks (the server's own trace).
  questionRanked: (qid) => one('search_candidates', 'of_target', 'qid', qid),
  questionFlips: (qid) => one('flips', 'by_question', 'qid', qid),
  questionIssues: (qid) => one('issues', 'by_question', 'qid', qid),
  questionCandidates: (qid) => one('candidate_evidence', 'by_candidate', 'qid', qid),
  candidate: (id) => one('candidates', 'candidate_row', 'candidate_id', id),
  evidence: (id) => one('candidate_evidence', 'by_question', 'candidate_id', id),
  life: (id) => one('candidate_events', 'life', 'candidate_id', id),
  decisions: (id) => one('decisions', 'by_round', 'candidate_id', id),
  changes: (id) => one('candidate_evidence', 'by_change', 'candidate_id', id),
  evidenceSplits: (id) => one('candidate_evidence', 'splits', 'candidate_id', id),
  // A candidate's change to the model's files, the change it undoes, and a run's own (a flaw planted for a demo).
  candidateEdits: (id) => one('model_edits', 'every', 'candidate_id', id),
  undoneEdits: (id) => one('model_edits', 'every', 'undone_by', id),
  runEdits: (id) => one('model_edits', 'every', 'workflow_run_id', id),
  allEdits: all('model_edits', 'every'),
  builtTables: (id) => one('built_tables', 'by_candidate', 'candidate_id', id),
  misses: (id) => one('answers', 'misses', 'run_id', id),
  runIssues: (id) => one('issues', 'by_issue', 'run_id', id),
  workflowIssues: (id) => one('issues', 'by_issue', 'workflow_run_id', id),
  query: (id) => one('timings', 'query_history', 'query_id', id),
  calls: (id) => one('timing_calls', 'of_query', 'query_id', id),
  toolCalls: (key) => one('tool_calls', 'of_answer', 'answer_key', key),
  searchTargets: (key) => one('search_targets', 'of_answer', 'answer_key', key),
  searchHits: (key) => one('search_hits', 'of_answer', 'answer_key', key),
  needs: (key) => one('retrieval_needs', 'of_answer', 'answer_key', key),
  // The answer page's three lists: the right answer's routes on the answer's model version, each query the answer
  // ran, who settles each revision of the right answer, and the set's own definitions (set.json, newest revision).
  routes: (key) => one('answer_routes', 'of_answer', 'answer_key', key),
  queries: (key) => one('answer_queries', 'of_answer', 'answer_key', key),
  goldenAuthority: (qid) => one('golden_authority', 'of_question', 'qid', qid),
  setMeta: `run: set_meta -> { select: set_json, revision; order_by: revision desc; limit: 1 } ${scope()}`,
  messages: (key) => one('messages', 'of_answer', 'answer_key', key),
  hostBuilds: (id) => one('host_builds', 'by_run', 'run_id', id),
  hostBuildUnits: (id) => one('host_build_units', 'by_build', 'run_id', id),
  queryPairs: (id) => one('query_pairs', 'by_query', 'query_id', id),
  // Each query of a confirm replay's Comparison with the status it stored: which it left out of the time comparison.
  candidatePairs: (id) => one('query_pairs', 'by_query', 'candidate_id', id),
  // Every candidate's pairs: past by_query's own 5,000-row cap, which a long history passes, so no total is partial.
  allPairs: `run: query_pairs -> by_query + { where: target = ${S.lit(TARGET)}; limit: 100000 }`,
  forecastMeasured: (id) => one('forecast_measured', 'by_query', 'candidate_id', id),
  domains: all('domain_results', 'by_domain'),
  domainOptions: all('domain_results', 'by_option'),
  // The over-time charts: every check and its rates per try and split, in run order.
  // Both views list every row with no limit of their own, so the app sets one.
  allChecks: `run: checks -> by_check + { where: target = ${S.lit(TARGET)}; limit: 5000 }`,
  allCheckSplits: `run: check_splits -> by_check_split + { where: target = ${S.lit(TARGET)}; limit: 20000 }`,
  // Which queries a stored table answered in each replay: a timed call that names the table that answered it. A
  // warm-up call is not counted: it is not one of the times the replay reports. Only those calls are grouped, so the
  // limit counts only queries a table answered (tabledIn reads no other row).
  tabled: `run: timing_calls -> { where: target = ${S.lit(TARGET)}, table_id is not null and table_id != '' and (role is null or role != 'warmup'); group_by: run_id, query_id; aggregate: tabled is count(); order_by: run_id, query_id; limit: 100000 }`,
  // Each replayed query's time and tags: a tag names the dashboard's tiles when the workload marked them.
  timingTags: `run: timings -> { where: target = ${S.lit(TARGET)}; select: run_id, query_id, median_ms, tags; limit: 100000 }`,
  // Before and after, defined once (history.malloy): the first and latest full measurement of the model people use,
  // every one between them, the changes that were not kept, and the kept changes a chart marks.
  qualityHistory: `run: quality_history -> over_time + { where: target = ${S.lit(TARGET)}; limit: 5000 }`,
  qualityNotKept: `run: quality_history -> not_kept + { where: target = ${S.lit(TARGET)}; limit: 5000 }`,
  latencyHistory: `run: latency_history -> over_time + { where: target = ${S.lit(TARGET)}; limit: 5000 }`,
  latencyNotKept: `run: latency_history -> not_kept + { where: target = ${S.lit(TARGET)}; limit: 5000 }`,
  keptChanges: `run: kept_changes -> markers + { where: target = ${S.lit(TARGET)}; limit: 5000 }`,
  // The search check, the quality loop's check that pays for no answer run (history.malloy search_checks, search_items, search_moves).
  searchChecks: all('search_checks', 'over_time'),
  // The one sentence of each check and each answer run, per stored try, and the tries that fell short (search_tries).
  searchSentences: all('search_tries', 'sentence'),
  runSentences: (id) => one('search_tries', 'sentence', 'workflow_run_id', id),
  checkFellShort: (run) => one('search_tries', 'fell_short_tries', 'check_run', run),
  // The routes of a model version taken from a right answer whose value no script checked (they rest on the judges).
  attestedRoutes: (version) => one('question_routes', 'attested', 'content_hash', version),
  attestedHeldOut: (version) => one('question_routes', 'attested_held_out', 'content_hash', version),
  // The held-out questions of the newest search check, by status: counted, never listed.
  searchItemsHeldOut: all('search_answers', 'held_out_current'),
  searchRuns: all('search_checks', 'by_run'),
  // Each question at the newest search check, and each check's working questions by status, both beside how the
  // answers came out on the model version the check read (history.malloy search_answers).
  searchItems: all('search_answers', 'current_answered'),
  searchSplit: all('search_answers', 'by_status'),
  // A run's own search checks: one added after the run (measurement.made_by) stays in the target's history, not the run's.
  runSearchChecks: (id) => one('search_checks', 'run_own', 'workflow_run_id', id),
  candidateSearch: (id) => one('search_checks', 'over_time', 'candidate_id', id),
  candidateSearchItems: (id) => one('search_items', 'of_change', 'candidate_id', id),
  candidateRoutes: (id) => one('candidate_routes', 'of_candidate', 'candidate_id', id),
  candidateRoutesHeldOut: (id) => one('candidate_routes', 'held_out_of_candidate', 'candidate_id', id),
  searchMoves: (id) => one('search_moves', 'of_candidate', 'candidate_id', id),
  // What an agent's read of the model found, and what a script flagged from an answer run (stale routes): every one
  // of the target, and one run's. And the questions a decision set aside with a stored reason (awaiting sign-off).
  modelFindings: all('model_findings', 'every'),
  runFindings: (id) => one('run_model_findings', 'in_run', 'workflow_run_id', id),
  runSetAside: (id) => one('candidate_evidence', 'set_aside', 'workflow_run_id', id),
  candidateSetAside: (id) => one('candidate_evidence', 'set_aside', 'candidate_id', id),
}

// ---- What the app calls each thing: one query, so every id is shown as a label ----
// The names are asked for beside a page's first queries, never ahead of them: every block lists Q.names among its
// queries (the kit sends one request for a query text, however many blocks ask), and fills the maps from the answer
// before it draws. A page's own title is written again once they are in.
const names = { run: new Map(), measurement: new Map(), question: new Map(), candidate: new Map() }
let named = false
function useNames(rows) {
  // Only a names answer fills the maps: one that is not (a block whose results came back in another shape) must not
  // mark them filled, or every id on the page stays raw.
  if (named || !Array.isArray(rows) || !rows.length || !rows.every((r) => r && 'what' in r && 'id' in r)) return
  named = true
  for (const r of rows) {
    if (r.what === 'run') names.run.set(r.id, { workflow_run_id: r.id, title: runTitle(r.tasks), started_at: r.at, target: r.target })
    else if (r.what === 'measurement') names.measurement.set(r.id, { run_id: r.id, label: r.label, workflow_run_id: r.workflow_run_id, kind: r.kind, started_at: r.at })
    // A held-out question's name holds no text of its own (the model's `names`), and says so (`held`).
    else if (r.what === 'question') names.question.set(r.id, { qid: r.id, question: r.label, held: r.kind === 'held_out' })
    else if (r.what === 'candidate') names.candidate.set(r.id, { candidate_id: r.id, title: r.label, workflow_run_id: r.workflow_run_id })
  }
}
/** The names, once the app has started: for a title drawn before any block's queries came back. */
const whenNamed = () => kitQuery(Q.names).then(useNames, () => {})
/**
 * The kit's block, with the names asked for beside its own queries. `spec.queries`, `draw`, `headline` and `of` see
 * only the block's own results.
 */
// The changes kept at the search check that no answer check has measured yet: every block asks for the search checks
// beside the names (one request a page), so no page calls such a change kept before its answer check keeps it.
const waiting = new Set()
function useSearchChecks(rows) {
  if (!Array.isArray(rows)) return
  waiting.clear()
  for (const r of arr(rows)) if (r.state === 'waiting' && r.candidate_id) waiting.add(r.candidate_id)
}
// A change's row holds its codes (status, reason, kind, undecided, stop_reason); its words are built here, once, for
// every row of a change any query returns, nested rows included (candidateWords, rule R5). A change's row says so
// (`row_kind` 'change', changes.malloy): a measurement's row has a candidate_id, status and kind too.
function withWords(rows) {
  for (const r of arr(rows)) {
    if (!r || typeof r !== 'object') continue
    for (const v of Object.values(r)) if (Array.isArray(v)) withWords(v)
    if (r.row_kind === 'change' && !('status_label' in r)) Object.assign(r, candidateWords(r))
    // A run's kinds of work, its title, a measurement's selection and a timeline row: codes the model returns, said
    // here once (words.js).
    if (Array.isArray(r.kinds)) for (const k of r.kinds) if (k && 'kind' in k && 'status' in k && !('status_label' in k)) Object.assign(k, kindStatusWords(k))
    if (r.workflow_run_id && 'tasks' in r && !('title' in r)) r.title = runTitle(r.tasks)
    if (r.run_id && 'selection' in r && !('selection_label' in r)) Object.assign(r, selectionWords(r))
    if ('what' in r && 'opens_id' in r && 'row_id' in r && !('status_label' in r)) Object.assign(r, timelineWords(r))
  }
  return rows
}
// The status of the change that wrote an option, in the words the Changes page uses, from the codes the option's own
// row carries (options and option_rows: the writer's status as its candidate row stores it).
const writerStatus = (o) => (o?.candidate_status ? candidateWords({ status: o.candidate_status, reason: o.candidate_reason, kind: 'latency', undecided: o.candidate_undecided, confirm_run_id: o.candidate_confirm_run_id }).status_label : null)
function block(spec) {
  const own = (rs) => {
    rs.forEach(withWords)
    useNames(rs.at(-1)); useSearchChecks(rs.at(-2))
    return rs.slice(0, -2)
  }
  return kitBlock({
    ...spec,
    queries: (st) => [...spec.queries(st), Q.searchChecks, Q.names],
    draw: (rs, ...rest) => spec.draw(own(rs), ...rest),
    headline: spec.headline ? (rs, ...rest) => spec.headline(own(rs), ...rest) : spec.headline,
    of: spec.of ? (rs, ...rest) => spec.of(own(rs), ...rest) : undefined,
  })
}
const runName = (id) => (names.run.has(id) ? `${names.run.get(id).title} · ${when(names.run.get(id).started_at)}` : String(id))
// A measurement is named by when it ran and which model it measured: "Dec 3, 05:45 · published 1.0.1 (before any
// edit) · try 1 of 2". The storage words (check, run a, the slice) show only on the measurement's own page.
const stamp = (at, label) => [when(at), label].filter(Boolean).join(' · ')
const measurementName = (id) => { const m = names.measurement.get(id); return m ? stamp(m.started_at, m.label) : String(id) }
const questionText = (qid) => names.question.get(qid)?.question || String(qid)
// Whether a question is held out (a holdout or test question), as the names say. A page the agent that runs the loop
// reads (a run's, a change's) says how many such questions a list holds, and never their text, routes or queries.
const isHeldOut = (qid) => Boolean(names.question.get(String(qid))?.held)
const candidateName = (id) => names.candidate.get(id)?.title || String(id)
const answerName = (key) => questionText(answerKey(key).qid)

// ---- Small parts ----
// The kit's element builder, with children flattened all the way: a list of links inside a list must be appended
// node by node, or it is printed as text.
const h = (tag, props, ...kids) => kitH(tag, props, ...kids.flat(Infinity))
const arr = (x) => (Array.isArray(x) ? x : [])
const cap = (t) => String(t ?? '').replace(/^./, (c) => c.toUpperCase())
const lower1 = (t) => String(t ?? '').replace(/^./, (c) => c.toLowerCase())
// Append children, skipping the empty ones: a bare append would print a null as text.
const put = (el, ...kids) => el.append(...kids.flat(Infinity).filter((k) => k !== null && k !== undefined && k !== false && k !== ''))
const link = (page, id, text) => h('a', { href: store.linkTo(page, id) }, text)
// A link out, only to a web address: anything else a row stored (a javascript: address, say) is shown as text.
const ext = (url, text) => (webUrl(url) ? h('a', { href: webUrl(url), target: '_blank', rel: 'noopener', text }) : h('span', { text }))
const b = (text) => ({ b: String(text) })
const tone = (text, t) => h('span', { class: `tone-${t}`, text })
// A candidate's status, with why its run stopped when the run left it undecided.
const candidateStatus = (c) => (waiting.has(c.candidate_id) ? WAITING_LABEL : c.undecided ? `${c.status_label}${c.stop_reason_label ? `: ${c.stop_reason_label}` : ' (its run recorded no reason)'}` : c.status_label)
const STATUS_TONE = { done: 'quiet', retried: 'quiet', stopped: 'bad', blocked: 'bad', lost: 'bad', running: 'watch', skipped: 'quiet', open: 'watch', kept: 'good', dropped: 'bad',
  predicted: 'watch', pr_opened: 'watch', merged: 'good', published: 'good', undecided: 'watch', VALID: 'good', INVALID: 'bad', unverified: 'watch', waiting: 'watch' }
// A candidate's status code for its tone: a change waiting for its answer check is not yet kept.
const statusOf = (c) => (waiting.has(c.candidate_id) ? 'waiting' : c.status)
const status = (code, label) => tone(label || code || '', STATUS_TONE[code] || 'quiet')
const state = (text) => h('div', { class: 'state', style: { '--reserve': '72px' }, text })
const hide = (body) => { body.closest('.block').hidden = true }
// A column old runs never stored: say so instead of showing a blank.
const NOT_STORED = 'Not stored: an older run did not record it.'
const missing = (text = NOT_STORED) => h('p', { class: 'missing', text })
const facts = (pairs) => h('dl', { class: 'facts' }, pairs.filter(([, v]) => v !== null && v !== undefined && v !== '').map(([k, v]) => h('div', {}, h('dt', { text: k }), h('dd', {}, v))))
// A part carries its title as `data-part` ("What changed" -> what-changed), so a headline can link to it.
const part = (title, ...kids) => h('section', { class: 'part', 'data-part': String(title).toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '') }, h('h3', { text: title }), ...kids)
// More, behind a toggle a reader opens.
const more = (summary, ...kids) => h('details', { class: 'more' }, h('summary', { text: summary }), ...kids)
// What an eval run took, said without money: its tokens, or that an older run stored none.
const NO_TOKENS = 'Not recorded: an older run did not store tokens'
const sum = (rows, key) => { const have = rows.map((r) => r[key]).filter((v) => v !== null && v !== undefined); return have.length ? have.reduce((n, v) => n + Number(v), 0) : null }
// Text an agent or a person wrote, in full: it wraps, and the block grows with it.
// A diff line with a space after its + or - mark, so "+#(materialize)" reads as "+ #(materialize)".
const diffText = (l) => (l.kind === 'hunk' || !l.text ? l.text || ' ' : `${l.text[0]} ${l.text.slice(1)}`)
const fullText = (text) => h('p', { class: 'text text--prose text--full', text })
// Markdown an agent wrote, drawn with DOM nodes from words.js's parse (text is only ever set as text, never as HTML).
const mdRuns = (v) => mdInline(v).map((r) => (r.t === 'text' ? r.v : h(r.t === 'b' ? 'strong' : r.t === 'i' ? 'em' : 'code', { text: r.v })))
// data-code: the agent's own words, quoted, so ?check=1 does not read a "null" in them as one the page failed to draw.
const markdown = (text) => h('div', { class: 'md', 'data-code': '' }, mdBlocks(text).map((x) => (
  x.t === 'p' ? h('p', {}, mdRuns(x.v))
    : x.t === 'h' ? h('p', { class: 'md__h' }, mdRuns(x.v))
      : x.t === 'code' ? h('pre', { class: 'md__code' }, h('code', { text: x.v }))
        : x.t === 'table' ? h('div', { class: 'md__table' }, h('table', {}, h('thead', {}, h('tr', {}, x.head.map((c) => h('th', {}, mdRuns(c))))),
          h('tbody', {}, x.rows.map((r) => h('tr', {}, r.map((c) => h('td', {}, mdRuns(c))))))))
          : h(x.t, {}, x.items.map((it) => h('li', {}, mdRuns(it)))))))
/**
 * A plain table: `columns` are { key, label, cell(row) -> text or node, num, optional }; an optional column is left
 * out when no row has a value for it. `open: (row) -> [page, id]` makes the
 * first cell a link. `limit` shows that many rows with a button for the rest. For a list the kit's table (search,
 * sort, download) is too much for, or one whose cells hold a bar. `attrs: (row) -> {}` sets a row's attributes (a
 * data-qid a guide points at).
 */
function plainTable(rows, columns, { open = null, limit = null, rest = null, attrs = null } = {}) {
  const value = (c, r) => { const v = c.cell ? c.cell(r) : r[c.key]; return v === null || v === undefined ? '' : v }
  // `hideSame` leaves out a column that says the same thing on every row ("This machine" on each run).
  const cols = columns.filter(Boolean).filter((c) => (!c.optional || rows.some((r) => value(c, r) !== '')) && (!c.hideSame || rows.length < 2 || new Set(rows.map((r) => String(value(c, r)))).size > 1))
  const row = (r) => h('tr', attrs ? attrs(r) : {}, cols.map((c, i) => {
    const shown = value(c, r)
    return h('td', { class: c.num ? 'num' : null }, i === 0 && open && open(r) ? link(...open(r), shown) : shown)
  }))
  const tableOf = (list) => { const tb = h('tbody'); put(tb, list.map(row)); return h('div', { class: 'dt__scroll' }, h('table', { class: 'dt dt--plain' }, h('thead', {}, h('tr', {}, cols.map((c) => h('th', { class: c.num ? 'num' : null }, c.head || h('span', { text: c.label }))))), tb)) }
  if (!limit || rows.length <= limit) return tableOf(rows)
  // A long list shows its first rows; the rest wait, closed, under a toggle that says how many.
  const others = rows.slice(limit)
  return h('div', {}, tableOf(rows.slice(0, limit)), more(rest ? rest(others) : `${plural(others.length, 'more row')}`, tableOf(others)))
}
// A run's caveat (`R caveat`), in full: for example, that the flaw a run fixes was planted on purpose for a demo.
const runCaveat = (caveat) => (String(caveat ?? '').trim() ? h('p', { class: 'asked asked--caveat' }, h('strong', { text: 'Read this first: ' }), String(caveat).trim()) : null)
// What a change did to the model's files: its counts, commits, branch and pull request, then each file's lines, added
// in green and removed in red. Every line is text (h's `text`), never markup: a diff is whatever the edit wrote.
// A file is a toggle: the first opens, the rest wait closed; a change longer than DIFF_OPEN_LINES opens with every file closed.
const DIFF_OPEN_LINES = 80
const fileDiff = (f, open) => h('details', { class: 'diff', open }, h('summary', {}, h('code', { class: 'diff__path', text: f.path }), h('span', { class: 'diff__n', text: ` · ${plural(f.added, 'line')} added, ${f.removed} removed` })),
  h('pre', { class: 'diff__body' }, f.lines.map((l) => h('span', { class: `diff__line diff__line--${l.kind}`, text: diffText(l) }))))
function editView(e, c = {}) {
  const files = diffFiles(e.diff)
  const lines = files.reduce((n, f) => n + f.lines.length, 0)
  const pr = webUrl(e.pr_url) || webUrl(c.pr_url)
  const sha = (v) => (v ? h('code', { text: shortCommit(v), title: v }) : null)
  return h('div', { class: 'edit' }, h('p', { class: 'edit__count', text: editCount(e) }),
    facts([['Its commit', e.commit ? sha(e.commit) : editCommitWords(e, c)], ['Started from', sha(e.base_commit)], ['Branch', e.branch], ['Pull request', pr ? ext(pr, pr) : null]]),
    files.map((f, i) => fileDiff(f, i === 0 && lines <= DIFF_OPEN_LINES)), editCut(e) ? missing(editCut(e)) : null)
}
// A candidate's own change, then the change it undoes (a flaw planted for a demo is named so).
function editParts(c, mine, undone) {
  const own = arr(mine)[0]
  return [part('What changed', own ? h('div', { 'data-guide': 'change-diff' }, editView(own, c)) : missing('Its change to the model’s files was not stored. It is stored from the model’s git repository when the run decides it.')),
    arr(undone).filter((e) => e.edit_id !== own?.edit_id).map((e) => part(undoneTitle(e), String(e.caveat ?? '').trim() !== String(c.run_caveat ?? '').trim() ? runCaveat(e.caveat) : null, editView(e)))]
}
// A pull request, with its address written out: a frame may refuse to open a new tab, and text can be copied.
// Only an http(s) address is a link (webUrl): anything else stored there is shown as the number alone.
const prLink = (c) => (webUrl(c.pr_url) ? [ext(webUrl(c.pr_url), `Pull request ${c.pr_number ?? ''}`.trim()), ` (${webUrl(c.pr_url)})`] : c.pr_number ? [`Pull request ${c.pr_number}`] : [])
// The top of a page that is one thing: where it sits (each part a link up), its name, and a line under it.
// `crumbs` and `title` are functions of nothing: they are written at once from the names the app has, and again
// when the names arrive, for a page opened by its address before any name was read.
function head({ crumbs, title, sub }) {
  const trail = h('p', { class: 'crumbs' })
  const name = h('h1', { class: 'entity__name' })
  // `sub` is a line of text, or a function of nothing written again when the names arrive.
  const line = sub ? h('p', { class: 'entity__facts' }) : null
  const write = () => {
    trail.replaceChildren(...crumbs().flatMap(([page, id, text]) => [link(page, id, text), h('span', { 'aria-hidden': 'true', text: ' / ' })]))
    name.textContent = title()
    if (line) line.textContent = typeof sub === 'function' ? sub() || '' : sub
    // The tab's title too: the kit wrote it from the id when the names were not in yet.
    if (document.title.includes(' · ')) document.title = `${title()} · ${document.title.split(' · ').at(-1)}`
  }
  write()
  // Names that arrive after the reader moved on rewrite only this page's header, never the next page's tab title.
  const shown = location.hash
  if (!named) whenNamed().then(() => { if (location.hash === shown) write() })
  return h('header', { class: 'entity' }, trail, name, line)
}
// A pass rate with its 95% range, drawn on a 0 to 100% track.
function rate(name, s) {
  const r = s.scored ? s.passed / s.scored : null
  return h('div', { class: 'rate' }, h('div', { class: 'rate__name', text: name }),
    h('div', { class: 'rate__value' }, r === null ? 'none scored' : `${pct(r)} `, r === null ? null : h('span', { text: `${of(s.passed, s.scored)}${s.low == null ? '' : `; the true rate is likely between ${range(s.low, s.high).replace(' to ', ' and ')}`}` })),
    r === null ? null : h('div', { class: 'rate__track', role: 'img', 'aria-label': `${pct(r)}, 95% range ${range(s.low, s.high)}` },
      s.low == null ? null : h('i', { class: 'rate__range', style: { left: `${s.low * 100}%`, width: `${Math.max(0.5, (s.high - s.low) * 100)}%` } }),
      h('i', { class: 'rate__mark', style: { left: `${r * 100}%` } })))
}
const SPLIT_NAME = { all: 'Every question', dev: 'Working', holdout: 'Holdout', test: 'Test', none: 'No split' }
const SPLIT_FOR = { dev: 'The loop reads these, and their right answers, to choose a change.', holdout: 'Never read while choosing a change: they check that a change helps beyond the questions it studied.',
  test: 'Never used to decide. Its number is the honest one.', none: 'No split was chosen for these.' }
const RANGE_NOTE = 'Each pass rate has a 95% range: where the true rate plausibly lies, given how few questions were scored. Two rates whose ranges overlap are not shown to differ.'

const picked = new Map()   // each filtered table's chosen chip, kept while the app is open
// A link to one chip of a filtered table on this page: it picks the chip and scrolls to the table. A plain link to the
// page would load it again at its top.
const showIn = (kicker, key, text) => h('a', { href: '#', text, onclick: (e) => {
  e.preventDefault()
  picked.set(kicker, key)
  showInTable(document, kicker, key)
} })
/**
 * A table in a block. `rows(results)` picks its rows; `open: { entity, key }` makes a row open that page.
 * `filter: { label, initial, options: [{ key, label, test }], none(option) }` puts chips over it.
 * `hideEmpty` drops the whole block when there are no rows; else `empty` says, in a full sentence, what is missing
 * and what would put it there. `note(option)` is a line under the chips for the chosen one.
 * `fold: { test(row), summary(n) }` keeps the rows that pass `test` out of the table, under a toggle that says how
 * many there are. `cut(results)` is the line that says the model listed only the newest rows, or null.
 */
function tableBlock({ kicker, what, queries, rows, columns, open, sort = null, filter, note = null, empty, hideEmpty = false, span = 12, pageSize = 25, fold = null, cut = null, plain = false }) {
  // `plain` draws a plain table instead of the kit's: a column may then hold a node (`cell(row)`), and the rows past
  // `pageSize` wait under a closed toggle.
  const draw = (into, list) => (plain
    ? into.append(plainTable(list, columns.map((c) => ({ label: c.label, cell: c.cell || ((r) => (c.format ? c.format(r[c.key]) : r[c.key])), num: c.align === 'right', optional: c.optional, hideSame: c.hideSame })), { open: open ? (r) => [open.entity, r[open.key]] : null, limit: pageSize }))
    : dataTable(into, list, { columns, open, sort, pageSize }))
  // The rows as a table, with the folded ones under a toggle after it.
  const table = (into, list) => {
    const shown = fold ? list.filter((r) => !fold.test(r)) : list
    const folded = fold ? list.filter(fold.test) : []
    if (shown.length) draw(into.appendChild(h('div')), shown)
    if (folded.length) {
      const inside = h('div')
      into.append(more(fold.summary(folded.length), inside))
      draw(inside, folded)
    }
  }
  return block({
    kicker, what, span, period: false, allowEmpty: true, headline: null, reserve: 180, queries,
    of: (rs) => (rows(rs).length ? ` · ${rows(rs).length}` : ''),
    draw: (rs, body) => {
      const all = rows(rs)
      if (!all.length) return hideEmpty ? hide(body) : put(body, state(empty))
      const said = cut && cut(rs)
      if (said) put(body, h('p', { class: 'asked', text: said }))
      if (!filter) return table(body, all)
      const holder = h('div')
      const bar = h('div', { class: 'chips', 'data-table': kicker }, h('span', { class: 'chips__label', text: filter.label }))
      const paint = () => {
        const on = filter.options.find((o) => o.key === (picked.get(kicker) ?? filter.initial)) || filter.options[0]
        bar.querySelectorAll('button').forEach((x) => x.setAttribute('aria-pressed', String(x.dataset.key === on.key)))
        const list = all.filter(on.test)
        holder.replaceChildren()
        const say = note && note(on)
        if (say && list.length) holder.append(h('p', { class: 'asked', text: say }))
        if (list.length) table(holder, list)
        else holder.append(state(filter.none(on)))
      }
      // A chip that would show nothing is left out; All always shows.
      for (const o of filter.options.filter((x) => x === filter.options[0] || all.some(x.test))) bar.append(h('button', { type: 'button', class: 'chip', 'data-key': o.key, onclick: () => (picked.set(kicker, o.key), paint()) }, o.label, h('span', { text: String(all.filter(o.test).length) })))
      put(body, bar, holder)
      paint()
    },
  })
}
// A trend over runs: the value at each point, a click opening that point's page. `also` adds a second line. A key
// above the chart names each line. `tip(point)` gives a point's hover lines: what it measured and its numbers.
// `marks` ([{ index, text, page, tip }], words.js marksOn) put a labelled line at a point, a click opening `page`.
// `breaks` are the points each line starts again at: the set changed there, so no line joins the two sides.
function trendChart(body, points, { value, name = 'Value', meaning = '', also = null, low, high, format, page, what = 'measurement', marks = [], tip = null, extra = [], key = null, breaks = [] }) {
  if (points.length < 2) {
    const one = points[0]
    return put(body, h('p', { class: 'missing', text: `No trend yet: there is one ${what} so far, and a line needs two.` }),
      marks.length ? h('ul', { class: 'story' }, marks.map((m) => h('li', {}, m.page ? link(...m.page, m.text) : m.text, `, after the ${what} of ${when(points[m.index]?.started_at || one?.started_at)}.`))) : null)
  }
  const labels = chartTimes(points.map((p) => p.started_at))
  // With `extra` dots the two lines are measured at only some points: each joins across the rest, which are not missing.
  const sparse = extra.length ? { join: true, gaps: false } : {}
  const line = (l) => splitAt(points.map(l.value), breaks).map((values) => ({ name: l.name, values, color: l.color, ...(breaks.length ? { gaps: false } : {}), ...sparse }))
  const series = line({ name, value, color: '--accent' })
  if (also) series.push(...line({ name: also.name, value: also.value, color: '--text-soft' }))
  if (low) series.push({ name: 'Low end of the range', values: points.map(low), color: '--text-soft', dashed: true }, { name: 'High end of the range', values: points.map(high), color: '--text-soft', dashed: true })
  for (const e of extra) series.push({ ...e, values: points.map(e.value) })
  put(body, h('p', { class: 'trend-key' }, (key || [[name, meaning, 'accent'], ...(also ? [[also.name, also.meaning, 'soft']] : [])]).map(([n, m, c]) => h('span', { class: 'trend-key__item' }, h('i', { class: `trend-key__swatch trend-key__swatch--${c}` }), h('strong', { text: n }), m ? `: ${m}` : ''))))
  C.lines(body.appendChild(h('div', { class: 'trend' })), labels, series, { format, height: 210, endLabels: false, beginAtZero: !low, label: 'Trend over runs',
    tip: tip ? (i) => tip(points[i]) : undefined, pickHint: `Click to open this ${what}.`,
    refs: marks.map((m) => ({ x: labels[m.index], label: m.text, tip: m.tip, onPick: m.page ? () => store.open(...m.page) : undefined })),
    onPick: (l) => { const p = points[labels.indexOf(l)]; if (p) store.open(page(p)[0], page(p)[1]) } })
}

// ---- Shared by the three pages ----
// A replay that measured something: not aborted, and fewer than half its queries failed (measured.malloy, usable_replay).
const usable = (m) => isTrue(m.usable_replay)
const notMeasured = (m) => (m.queries ? `${m.failed ?? 0} of ${m.queries} queries failed, so this is not a measurement` : 'No query time was recorded, so this is not a measurement')
const latencyWords = (m) => (m && m.p50_ms != null ? `typical query ${secs(m.p50_ms)}, slowest 5% ${secs(m.p95_ms)}` : null)
const NO_REPLAY = 'No replay yet. A measure-latency or improve-latency run times the workload and records one.'
const NO_CHECK = 'No valid check yet, so there is no quality number. A run’s page says why each of its checks failed.'
const NO_TRAFFIC = 'No workload is recorded yet. A measure-latency run replays one: the queries the server’s log held, or a workload a person wrote.'
// The questions as they are now: the ones measured, by split, and how many can be scored.
function setCounts(qs) {
  const live = qs.filter((q) => q.state === 'selected')
  const scorable = (list) => list.filter(isScored).length
  const splits = ['dev', 'holdout', 'test', 'none'].map((split) => { const list = live.filter((q) => (q.split || 'none') === split); return { split, n: list.length, scorable: scorable(list) } }).filter((x) => x.n)
  const why = {}
  for (const q of live.filter((x) => !isScored(x))) why[q.effective_status_label] = (why[q.effective_status_label] || 0) + 1
  // Scored, and waiting for a person to review an agent's repair of the golden.
  const repaired = live.filter((q) => q.effective_status === 'repaired')
  return { all: qs.length, live: live.length, retired: qs.length - live.length, splits, scorable: scorable(live), why, repaired }
}
const setLine = (c) => [b(plural(c.live, 'question')), `: ${c.splits.map((x) => `${x.n} ${SPLIT_NAME[x.split].toLowerCase()}`).join(', ')}. `, c.scorable === c.live ? 'Every one can be scored.' : `${c.scorable} can be scored; ${c.live - c.scorable} cannot.`]
const RULE_OF_TEN = `A rate is never shown over fewer than ${MIN_HEADLINE} questions: one right out of one is not 100%.`
// The rows of one valid check, a split each, in the order a person reads them.
const checkSplits = (rows, p) => ['test', 'holdout', 'dev', 'all'].map((s) => rows.find((r) => r.workflow_run_id === p.workflow_run_id && r.check_n === p.check_n && r.split === s && r.scored > 0)).filter(Boolean)
// How many questions one try of a check scored on a split.
const questionsOf = (p) => p.questions ?? Math.round(p.scored / 2)
/** The reported quality number in a sentence. */
function qualityWords(H) {
  const p = H.p
  if (H.from === 'recent') return [b(recentLine(H.r)), ` (holdout and test; the true rate is likely between ${range(H.r.low, H.r.high).replace(' to ', ' and ')}), at the latest valid check.`]
  // A 95% range is said in words, so it never reads as a pair of tries.
  if (H.from === 'test' || H.from === 'all') return [b(`${pct(p.rate)} of answers right on ${H.from === 'all' ? 'every split together' : 'the test questions'}`), `: ${of(p.passed, p.scored)} answers over both tries of the latest valid check, on ${plural(H.n, 'question')}${p.low == null ? '' : `; the true rate is likely between ${range(p.low, p.high).replace(' to ', ' and ')}`}.`]
  if (H.from === 'few') return [b('Too few questions for a rate'), `: ${of(p.passed, p.scored)} answers right over both tries of the latest valid check, on ${plural(H.n, 'question')}.`]
  return NO_CHECK
}
// ---- What search found ----
// Each answer with a verdict is in one of six groups (score_rules.SEARCH_SPLIT, answers.malloy retrieval_points):
// whether search returned everything its golden names, and whether it was right, wrong or neither.
const ANSWERS = 'Every answer'
const NEEDED = 'What search missed most'
const SEARCH_KICKER = 'Why answers failed'
const SEARCH_WHAT = 'A question can be answered by more than one route on a model version: a source and the fields read on it. “Its calls returned the fields” means a search or a listing the agent made returned every field of one route, on that route’s source, whatever the verdict. A right answer is also read by the fields its own final query read. The groups point at who fixes a failure. Wrong although its calls returned the fields: the agent built or read the answer wrong. Wrong and a field was never returned: the model’s docs did not let search find it, which the model owner can fix. A question with no route written for the model version, or one the model has nothing to search for, is never counted in either group.'
// A link's click that scrolls to a block. On the page the block is on, the link only scrolls: following it would
// draw the page again from its top. From another page the link opens it, and the block is scrolled to once drawn.
// A block below the fold loads only once it is in view, so it is scrolled to again until it has drawn. Gives up after
// a few seconds.
const blockEl = (kicker) => document.querySelector(`.block[data-key="${CSS.escape(kicker)}"]`)
function showBlock(kicker, ev = null, tries = 50) {
  const el = blockEl(kicker)
  if (el && ev) ev.preventDefault()
  if (el) el.scrollIntoView({ block: 'start' })
  if ((!el || !el.dataset.loaded) && tries) setTimeout(() => showBlock(kicker, null, tries - 1), 100)
}
// Each of the four groups has one colour, the same wherever it appears (app.css .grp--<key>), and always its words
// beside it: the colour helps the eye, the words carry the meaning.
const groupChip = (key, text) => h('span', { class: `grp grp--${key}` }, h('span', { class: 'grp__mark', 'aria-hidden': 'true' }), text)
const groupLegend = (groups = SEARCH_GROUPS) => h('p', { class: 'grp-legend' }, 'Colors: ', groups.map((g, i) => [i ? ' · ' : '', groupChip(g.key, g.label)]), '.')
/** The four groups as one bar, each part as wide as its share of the answers, its count in it. */
function groupBar(rows) {
  const total = rows.reduce((t, r) => t + r.n, 0)
  if (!total) return null
  return h('div', { class: 'grp-bar', role: 'img', 'aria-label': rows.map((r) => `${r.label}: ${r.n}`).join('; ') },
    rows.filter((r) => r.n).map((r) => h('span', { class: `grp-bar__part grp--${r.key}`, style: { flexGrow: r.n }, title: `${r.label}: ${r.n}`, text: String(r.n) })))
}
/** One try's answers in the six groups, with who fixes each, then a way into the ones that need work. */
function searchFigure(p) {
  const missedMost = () => h('a', { href: store.linkTo('quality-failures'), text: 'What search missed most', onclick: (ev) => { picked.set(NEEDED, 'all'); showBlock(NEEDED, ev) } })
  const into = { found_wrong: () => h('a', { href: store.linkTo('measurement', p.run_id), text: p.parts > 1 ? 'Open these answers (its first part)' : 'Open these answers', onclick: () => picked.set(ANSWERS, 'wrong') }),
    missed_wrong: missedMost, missed_neither: missedMost }
  // A question the model has nothing to find for has groups of its own, shown when the try has one: never "not checked".
  const rows = [...SEARCH_GROUPS, ...(nothingCount(p) ? nothingGroups() : [])].map((g) => ({ ...g, n: p[g.key] ?? 0 }))
  return h('div', {}, groupBar(rows), groupLegend(rows),
    plainTable(rows, [{ label: 'Answers', cell: (r) => groupChip(r.key, r.label) }, { label: 'How many', cell: (r) => String(r.n), num: true }, { label: 'Who fixes it', cell: (r) => r.who },
      { label: 'Look', optional: true, cell: (r) => (r.n && into[r.key] ? into[r.key]() : '') }]),
    notCheckedLine(p) ? h('p', { class: 'missing', text: notCheckedLine(p) }) : null,
    p.not_scored ? h('p', { class: 'missing', text: `${plural(p.not_scored, 'answer')} had no verdict, so ${p.not_scored === 1 ? 'it is' : 'they are'} in no group.` }) : null)
}

/** A run's first measurement of a model people use, before any change it tried; else its first. */
const runFirstPoint = (rows) => arr(rows).filter((r) => isTrue(r.in_use))[0] || arr(rows)[0]
const searchFrom = (p) => h('p', { class: 'asked' }, 'From ', link('measurement', p.run_id, measurementName(p.run_id)), p.parts > 1 ? `, measured in ${p.parts} parts` : '', '.')

/**
 * A choice of the other targets, every one with history or on the list. Shown only when there is another: the header
 * already names the one this page shows.
 */
function targetPicker() {
  const el = h('p', { class: 'built' }, 'Package: ', h('strong', { text: TARGET || 'none yet' }))
  el.hidden = true
  kitQuery(Q.targets).then((rows) => {
    const others = (rows || []).map((r) => r.target).filter((t) => t && t !== TARGET)
    if (!others.length) return
    el.hidden = false
    const pick = h('select', { 'aria-label': 'Show another package' }, h('option', { value: '' }, 'Show another package…'),
      ...others.map((t) => h('option', { value: t }, t)))
    pick.addEventListener('change', () => { if (pick.value) location.assign(targetHref(pick.value, 'overview')) })
    el.append(' · ', pick)
  }, () => {})
  return el
}
const total = (rows, k) => sum(rows, k) ?? 0
// The changes on a trend: each candidate of the kind, at its last event.
const changesOf = (cands, kind, edits = []) => [
  ...arr(cands).filter((c) => c.kind === kind && c.candidate_id).map((c) => ({ at: c.last_event_at, text: markWords(c), page: ['candidate', c.candidate_id], tip: [c.title || candidateName(c.candidate_id)] })),
  // A flaw planted for a demo marks the first measurement of the model it changed.
  ...(kind === 'quality' ? arr(edits).filter((e) => e.kind === 'planted').map((e) => ({ at: e.at, after: true, text: PLANTED_MARK, page: ['run', e.workflow_run_id], tip: [caveatHead(e.caveat)].filter(Boolean) })) : [])]
// Kept, or further along. A `predicted` candidate is only proposed: a person has not published it yet.
// The run this version of the app was built after, named by index.html's <html data-run>: the top of the Runs page.
// (The Overview's own list of improve runs starts with it, so it is not said twice there.)
function builtAfter() {
  const run = document.documentElement.dataset.run
  if (!run) return null
  const el = h('p', { class: 'built' })
  // replaceChildren returns nothing: say whether the name was in, or the line stays hidden.
  const write = () => {
    if (!names.run.has(run)) return false
    el.replaceChildren('The newest run: ', link('run', run, runName(run)), '.')
    return true
  }
  el.hidden = !write()
  if (!named) whenNamed().then(() => { el.hidden = !write() })
  return el
}
const isKept = (c) => KEPT_STATUSES.includes(c.status) && !waiting.has(c.candidate_id)
const RECENT_DAYS = 7  // the window questions.malloy's recently_asked reads
// The recently-asked rows of the checks a quality number counts from: valid, of a model people use (the model's
// in_use, which counts a kept change's own check and never one that was not kept).
const recentPoints = (rows) => arr(rows).filter((r) => r.verdict === 'VALID' && r.in_use !== false)
const scoredPoints = (rows) => arr(rows).filter((r) => r.scored > 0 && r.in_use !== false)
// The trend's points: every scored try of the model in use, and a kept edit's check of every question after it.
const trendPoints = (rows, cands) => {
  const kept = new Set(arr(cands).filter((c) => c.kind === 'quality' && isKept(c)).map((c) => c.candidate_id))
  return arr(rows).filter((r) => r.scored > 0 && (r.in_use !== false || (r.full_candidate && kept.has(r.candidate_id))))
}
// The latest measurement's tries as trend points, first try first, with their search groups added up (`sum`) and the
// measurement's number in words (`said`: "86 of 88 right on every try (two tries: 87 and 86)"). Falls back to the
// newest trend point when the history has no measurement.
const latestTries = (rows, cands, qh) => {
  const pts = trendPoints(rows, cands)
  const m = latestMeasurement(sortAt(qh))
  const points = (m ? m.tries.map((id) => pts.find((x) => x.run_id === id || partRunIds(x).includes(id))).filter(Boolean) : [])
  if (!points.length && pts.length) points.push(pts.at(-1))
  if (!points.length) return null
  const sum = { ...points[0] }
  for (const g of [...SEARCH_GROUPS.map((x) => x.key), 'not_checkable', 'nothing_right', 'nothing_wrong', 'nothing_neither', 'unsure', 'not_scored']) sum[g] = points.reduce((t, x) => t + (Number(x[g]) || 0), 0)
  const said = m && m.tries.length === points.length ? `${countText(m.row.right_every)} of ${m.row.answers} right${triesWords(m.row.right_tries) ? ` on every try (${triesWords(m.row.right_tries)})` : ''}` : `${points[0].passed} of ${points[0].scored} right`
  return { points, sum, said, m }
}
// A latency headline: the newest kept change, unless a replay that is not one of its own (its confirm and the
// same-server replay without it) came after it; else the newest replay.
const latencyLead = (rows, cands, overview = false) => {
  const own = new Set(arr(cands).flatMap((c) => [c.confirm_run_id, c.side_baseline_run_id]).filter(Boolean))
  const usableRows = arr(rows).filter(usable)
  const other = usableRows.filter((m) => !own.has(m.run_id)).at(-1)
  const c = keptAfter(cands, 'latency', other?.started_at)
  return (overview ? overviewLatencyLine(c) : keptLatencyLine(c)) || latencyNow(usableRows.at(-1))
}
// One line's values as a line for each stretch between `breaks` (point indexes), empty outside its stretch.
const splitAt = (values, breaks) => [0, ...breaks].map((from, k, starts) => values.map((v, i) => (i >= from && i < (starts[k + 1] ?? values.length) ? v : null)))
// The chart's words for a point where the set changed: the mark on it, and the mark's hover.
const setMark = (p) => ({ text: cap(setChangeWords(p).replace(/^the /, '')), tip: [`${cap(setChangeWords(p))}.`, 'This check is not compared with the one before it, so the line stops here and starts again.'] })
// Quality over time: answers right and search found, at each try of the model in use, with each candidate marked.
function qualityTrend(body, rows, cands, edits = [], history = []) {
  const pts = trendPoints(rows, cands)
  if (!pts.length) return put(body, state(NO_QUALITY))
  const planted = new Set(arr(edits).filter((e) => e.kind === 'planted').map((e) => e.workflow_run_id))
  // The first try of each measurement the model marks as not comparable with the one before it (set_change).
  const moved = arr(history).filter((m) => m.set_change).map((m) => ({ m, index: pts.findIndex((x) => partRunIds(x).some((id) => measurementTries(m).includes(id))) })).filter((x) => x.index > 0)
  trendChart(body, pts, { breaks: moved.map((x) => x.index), value: (x) => x.pass_rate, name: 'Answers right', meaning: 'the share the judge marked right', also: { name: 'Search found', meaning: 'the share of what they needed that search returned', value: (x) => (x.entities_needed ? x.entities_found / x.entities_needed : null) },
    format: pct, page: (x) => ['measurement', x.run_id], what: 'measurement', marks: [...marksOn(pts.map((x) => x.started_at), changesOf(cands, 'quality', edits)), ...moved.map(({ m, index }) => ({ index, ...setMark(m) }))],
    tip: (x) => [cap(qualityPointWhat(x, planted.has(x.workflow_run_id))), ...qualityPointCounts(x)] })
}
// Latency, one before-and-after pair per candidate, oldest first. Only a pair is a fair comparison: the published
// model and the candidate's tables, replayed on the same server, one after the other. A line between replays of an
// unchanged model would draw an improvement that never happened, so there is none. A replay no pair holds (an
// overnight baseline, say) is a note under the pairs, with its times, and is compared with nothing.
function pairChart(body, cands, pairRows, replays) {
  const { list, waiting } = latencyPairs(cands, pairRows)
  const alone = unpairedReplays(replays, cands, pairRows)
  if (!list.length) put(body, state(waiting ? `${plural(waiting, 'candidate')} tried, and no replay with its tables yet. A pair appears once a candidate’s tables are built and replayed beside the published model.` : NO_PAIR))
  else {
    // A small table per candidate: the same model before and after its tables, on one server. No bars: a bar
    // scaled within its own row reads longer for a smaller number in another row.
    const table = (p) => plainTable([['Typical query', 'p50'], ['Slowest 5%', 'p95']].map(([name, k]) => ({ name, k, p })), [
      { label: '', cell: (r) => r.name }, { label: 'Before', cell: (r) => timesShown(r.p.before[r.k], r.p.after[r.k])?.[0] ?? secs(r.p.before[r.k]) ?? 'not recorded', num: true },
      { label: 'After', cell: (r) => timesShown(r.p.before[r.k], r.p.after[r.k])?.[1] ?? secs(r.p.after[r.k]) ?? 'not recorded', num: true },
      { label: 'Faster by', cell: (r) => (sameShown(r.p.before[r.k], r.p.after[r.k]) ? 'the same' : fasterBy(r.p.before[r.k], r.p.after[r.k]) ?? '') }])
    const laterKept = (p) => list.find((x) => x.kept && new Date(x.at) > new Date(p.at))?.title || null
    put(body, h('p', { class: 'trend-key', title: list.length > 1 ? BEFORE_LINE : null, text: 'Before is the model without a change’s tables, after is with them. A pair replayed in different server sessions says so. Typical query: half the queries finish within it. Slowest 5%: one query in twenty takes this long or longer.' }),
      h('ol', { class: 'lpairs' }, list.map((p) => h('li', { class: `lpair lpair--${p.kept ? 'kept' : 'not-kept'}` },
        h('p', { class: 'lpair__head' }, h('span', { class: 'lpair__at', text: when(p.at) }), link('candidate', p.id, p.title), ' ', tone(p.label, p.kept ? 'good' : 'bad')),
        p.kept ? null : h('p', { class: 'lpair__why', text: notKeptSentence(arr(pairRows).filter((x) => x.candidate_id === p.id), laterKept(p), p.why) || cap(p.label) }),
        p.sameServer ? null : h('p', { class: 'missing', text: baselineLine('earlier') }),
        table(p)))),
      waiting ? h('p', { class: 'missing', text: `${plural(waiting, 'more candidate')} ${waiting === 1 ? 'has' : 'have'} no replay with its tables yet.` }) : null)
  }
  if (alone.length) put(body, h('p', { class: 'missing' }, 'Measured on its own, not beside a change: ', alone.map((m, i) => [i ? '; ' : '', link('measurement', m.run_id, measurementName(m.run_id)), `, typical query ${secs(m.p50_ms)}, slowest 5% ${secs(m.p95_ms)}`]),
    unpairedLine))
}

// ---- Overview: answers right and query time, first to latest, then the runs and what needs a person ----
// The newest kept candidate of a kind, and its stored change.
const newestKept = (cands, kind) => arr(cands).filter((c) => c.kind === kind && c.candidate_id && isKept(c)).sort((x, y) => new Date(x.last_event_at) - new Date(y.last_event_at)).at(-1) || null
const editOf = (edits, c) => (c ? arr(edits).find((e) => e.candidate_id === c.candidate_id) || null : null)
// Everything past a page's lead, closed until a reader opens it. Its blocks still load (drawTheRest), so the text is whole.
const detail = (...kids) => h('details', { class: 'detail' }, h('summary', { text: 'More detail' }), ...kids)
const newestOf = (cands, kind) => arr(cands).filter((c) => c.kind === kind && c.candidate_id).sort((x, y) => new Date(x.last_event_at) - new Date(y.last_event_at)).at(-1) || null
// ---- First and latest, with the chart over time: the top of the Overview, Quality and Latency pages ----
// One definition of before and after, both of the model people use. Query time: the first replay and the latest
// (latency_history). Answers right: the latest measurement and the one it may be compared with (quality_history
// compared_with: the same questions and goldens). The Overview's two sections and the top of the
// Quality and Latency pages are this one block, so the two never disagree. Its numbers, its points and its kept-change
// markers each open what they show, and carry a data-guide name a guided walk-through can point at.
const sortAt = (rows) => [...arr(rows)].sort((x, y) => new Date(x.started_at) - new Date(y.started_at))
const changeShort = (name) => String(name || '').split(':')[0] || 'A change'
/** The headline: a sentence whose two numbers open their measurements. `w` is qualityHeadWords or latencyHeadWords. */
function headSentence(kind, w, first, latest) {
  const hover = (p, which) => (kind === 'quality'
    ? [`Opens the ${which === 'first' ? 'earlier' : which} measurement${triesOf(p.right_tries).length > 1 ? ', try 1' : ''}.`, triesWords(p.right_tries) ? ` ${cap(triesWords(p.right_tries))}.` : ''].join('')
    : `Opens the ${which} replay.`)
  const num = (text, p, which) => h('a', { href: store.linkTo('measurement', measurementTries(p)[0]), class: 'head-num', title: hover(p, which), 'data-guide': `${kind}-${which}-number` }, text)
  const [a, b, c] = w.parts
  return h('h2', { class: 'block__title' }, w.only ? [a, num(w.latest, latest, 'latest'), b] : [a, num(w.first, first, 'first'), b, num(w.latest, latest, 'latest'), c])
}
/**
 * The chart over time: every full measurement of the model people use, oldest first, on one line, a click on a point
 * opening it; each kept change a marked line that opens the change. A change that was not kept is a hollow dot off
 * the line, named so in its hover: the model people use never had it. Quality is drawn in questions right on every try of
 * a measurement, and its line stops where the set, or which of its questions could be scored, changed; latency on a log scale, since a typical query and the slowest 5% can be a thousand times apart.
 */
function historyChart(kind, points, { notKept = [], markers = [], repairs = [], before = points[0] } = {}) {
  const quality = kind === 'quality'
  const all = sortAt([...points.map((p) => ({ p, kept: true, started_at: p.started_at })), ...notKept.map((p) => ({ p, kept: false, started_at: p.started_at }))])
  const labels = chartTimes(all.map((x) => x.started_at))
  const labelOf = (p) => labels[all.findIndex((x) => x.p === p)]
  const log = (ms) => (Number(ms) > 0 ? Math.log10(Number(ms)) : null)
  const on = (kept, get) => all.map((x) => (x.kept === kept ? get(x.p) : null))
  const n = points.at(-1)?.answers
  // Where the set, or which of its questions could be scored, changed: no line joins the checks on either side.
  const moved = quality ? points.filter((p, i) => i > 0 && p.set_change) : []
  const name = moved.length ? 'Answers right' : `Answers right, of ${n}`
  const series = quality
    ? [...splitAt(on(true, (p) => Number(p.right_every)), moved.map((p) => all.findIndex((x) => x.p === p))).map((values) => ({ name, values, color: '--accent', join: true, gaps: false, r: 4 })),
      notKept.length ? { name: 'With a change not kept', values: on(false, (p) => Number(p.right_every)), color: '--accent', line: false, hollow: true, gaps: false, r: 4 } : null]
    : [{ name: 'Typical query', values: on(true, (p) => log(p.p50_ms)), color: '--accent', join: true, gaps: false, r: 4 },
      { name: 'Slowest 5%', values: on(true, (p) => log(p.p95_ms)), color: '--text-soft', join: true, gaps: false, r: 4 },
      notKept.length ? { name: 'Typical query, with a change not kept', values: on(false, (p) => log(p.p50_ms)), color: '--accent', line: false, hollow: true, gaps: false, r: 4 } : null,
      notKept.length ? { name: 'Slowest 5%, with a change not kept', values: on(false, (p) => log(p.p95_ms)), color: '--text-soft', line: false, hollow: true, gaps: false, r: 4 } : null]
  // One mark a point: the changes whose model that point was the first to measure (words.js keptMarks).
  const kept = keptMarks(points, markers, kind).map((k) => ({ ...k, m: k.open, p: points[k.index] }))
  const refs = kept.map(({ m, p, markers: ms, label }) => ({ x: labelOf(p), label,
    tip: ms.length > 1 ? [...ms.map((x) => x.candidate_name || x.title), `Kept ${when(m.kept_at)}.`, `This is the first measurement of the model with all of them. It opens ${changeShort(m.candidate_name)}, the change this measurement checked.`]
      : [m.title || m.candidate_name, `Kept ${when(m.kept_at)}.`, 'It opens the change: what it changed, and why it was kept.'],
    onPick: () => store.open('candidate', m.candidate_id) }))
  for (const r of repairs) if (points[r.index]) refs.push({ x: labelOf(points[r.index]), label: r.text, tip: [`${cap(r.text)} at the start of this run.`, 'Scores on either side of this line were scored against different right answers, so they are not exactly comparable.', 'It opens the run.'], onPick: r.workflow_run_id ? () => store.open('run', r.workflow_run_id) : undefined })
  // A correction of the goldens already marked at a point says why its goldens changed.
  for (const p of moved) if (p.set_change !== 'goldens' || !repairs.some((r) => points[r.index] === p)) { const m = setMark(p); refs.push({ x: labelOf(p), label: m.text, tip: m.tip }) }
  // The ceiling: every answer right.
  if (quality && n) refs.push({ y: Number(n), label: `All ${n} right` })
  const tip = (i) => { const x = all[i]; return x.kept ? (quality ? qualityPointTip(x.p) : latencyPointTip(x.p))
    : [x.p.state_label, quality ? `${countText(x.p.right_every)} of ${x.p.answers} right${triesWords(x.p.right_tries) ? ` on every try (${triesWords(x.p.right_tries)})` : ''}` : `Typical query ${secs(x.p.p50_ms)}; slowest 5% ${secs(x.p.p95_ms)}`,
      x.p.candidate_status ? cap(candidateWords({ status: x.p.candidate_status, reason: x.p.candidate_reason, kind: 'latency', undecided: x.p.candidate_undecided, confirm_run_id: x.p.candidate_confirm_run_id }).status_label) : 'It was not kept.', 'Off the line: the model people use never had this change.'] }
  const key = h('p', { class: 'trend-key' }, (quality ? [['accent', name, `the questions right on every try of each measurement${moved.length ? '; the line stops where the set, or which of its questions could be scored, changed' : ''}`]] : [['accent', 'Typical query', 'half the queries finish within it'], ['soft', 'Slowest 5%', 'one query in twenty takes this long or longer']]).map(([c, name, m]) => h('span', { class: 'trend-key__item' }, h('i', { class: `trend-key__swatch trend-key__swatch--${c}` }), h('strong', { text: name }), `: ${m}`)),
    notKept.length ? h('span', { class: 'trend-key__item' }, h('i', { class: 'trend-key__swatch trend-key__swatch--hollow' }), h('strong', { text: 'Hollow' }), ': a change that was not kept') : null)
  const el = h('div', { class: 'trend', 'data-guide': `${kind}-chart` })
  C.lines(el, labels, series.filter(Boolean), { format: quality ? (v) => countText(v) : (v) => timeTick(10 ** v), height: 240, endLabels: false,
    // Latency starts its axis at 1 ms (0 on the log scale): its ticks fall on 1 ms, 10 ms, 100 ms, 1 s, and the labels of
    // the kept changes have room under the fastest points.
    beginAtZero: !quality, label: quality ? 'Answers right at each measurement' : 'Query time at each replay',
    tip, pickHint: 'Click to open this measurement.', refs, onPick: (l) => { const x = all[labels.indexOf(l)]; if (x) store.open('measurement', measurementTries(x.p)[0]) } })
  // The names a guide points at: the first and latest points, and each kept-change marker. The kit draws the chart
  // again on a resize, so they are put back after every draw.
  const first = labelOf(before), latest = labelOf(points.at(-1))
  const tag = () => {
    for (const r of el.querySelectorAll('.fx-keys [data-key]')) {
      const k = r.getAttribute('data-key')
      const name = k === latest ? `${kind}-latest-point` : k === first ? `${kind}-first-point` : null
      if (name) ringPoint(r, name)
      const x = all[labels.indexOf(k)]
      if (x) r.dataset.measurement = measurementTries(x.p)[0]
    }
    el.querySelectorAll('.fx-ref-hit').forEach((r, i) => { if (kept[i]) { r.dataset.guide = `${kind}-kept-change`; r.dataset.candidate = kept[i].m.candidate_id } })
  }
  new MutationObserver(tag).observe(el, { childList: true })
  tag()
  return [key, el]
}
// A guide rings a chart's point, not the tall keyboard column over it: a small transparent circle on the first
// series' dot under that column takes the guide's name. It lets every click through to the chart below it.
function ringPoint(col, name) {
  const svg = col.ownerSVGElement
  if (!svg) return
  const cx = Number(col.getAttribute('x')) + Number(col.getAttribute('width')) / 2
  const dot = [...svg.querySelectorAll('circle')].find((c) => !c.closest('.fx-keys') && !c.classList.contains('guide-pt') && Math.abs(Number(c.getAttribute('cx')) - cx) < 1)
  let pt = svg.querySelector(`.guide-pt[data-guide="${name}"]`)
  if (!dot) { pt?.remove(); col.dataset.guide = name; return }
  if (!pt) {
    pt = document.createElementNS('http://www.w3.org/2000/svg', 'circle')
    pt.setAttribute('class', 'guide-pt')
    pt.setAttribute('r', '8')
    pt.style.fill = 'transparent'
    pt.style.pointerEvents = 'none'
    pt.dataset.guide = name
    svg.append(pt)
  }
  pt.setAttribute('cx', dot.getAttribute('cx'))
  pt.setAttribute('cy', dot.getAttribute('cy'))
}
/**
 * One section: "Answers right" or "Query time". The headline (before → latest, each number opening its measurement),
 * the line or two that say what it is made of, then the chart. On the Overview a section with nothing measured is
 * hidden; on its own page it says so, and lists each improve run under the chart.
 */
function historyBlock(kind, { overview = false } = {}) {
  const quality = kind === 'quality'
  return block({
    kicker: quality ? 'Answers right' : 'Query time', key: `history-${kind}`, span: 12, period: false, allowEmpty: true, reserve: 380, headline: null,
    // The changes, the other history and the runs are read only by the list of runs under the chart, which the
    // Overview leaves out: there it does not wait for them.
    queries: () => [...(quality ? [Q.qualityHistory, Q.qualityNotKept, Q.keptChanges, Q.setEvents] : [Q.latencyHistory, Q.latencyNotKept, Q.keptChanges]),
      ...(overview ? [] : quality ? [Q.candidates, Q.latencyHistory, Q.runs] : [Q.candidates, Q.qualityHistory, Q.runs])],
    what: quality ? 'The latest full measurement of the model people use, beside the newest earlier one that asked the same questions with the same goldens, and could score the same ones. Measurements of different questions are never compared: where the set changed, or a golden was verified or came into doubt, the line stops and starts again. A full measurement answers every question, twice (two tries). A question counts as right only when both tries got it right: one right on one try and wrong on the other is a failure to fix, never half a point. Working and holdout questions add up to every question. Each point opens its measurement; each marked line opens a change the loop kept. A change that was not kept is a hollow dot off the line.'
      : 'Before is the first replay of the workload in this record, after the latest, both of the model people use. The typical query and the slowest 5% count each query as often as people ran it. Each point opens its replay; each marked line opens a change the loop kept. A change that was not kept is a hollow dot off the line. The scale is logarithmic.',
    draw: ([rows, notKept, markers, a, b, c, qualityRuns], body) => {
      const points = sortAt(rows)
      // The runs table's rows, so an improve run that tried no change is listed too (improveRuns).
      const runs = quality ? qualityRuns : c
      if (overview) kickerTo(body, kind)
      body.closest('.block').dataset.guide = `${kind}-section`
      if (!points.length) return overview ? hide(body) : put(body, state(quality ? NO_QUALITY : NO_REPLAY))
      const f = firstAndLatest(points)
      const before = quality ? comparedPair(points).before || f.latest : f.first
      const w = quality ? qualityHeadWords(points) : latencyHeadWords(points)
      put(body, headSentence(kind, w, before, f.latest))
      if (quality) put(body, [setChangeLine(points), keptEditLine(points), rightSomeLine(points), qualityTriesLine(points), qualityScoreLine(points), splitLine(points, 'working'), splitLine(points, 'holdout')].filter(Boolean).map((t) => h('p', { class: 'split-line', text: t })))
      else put(body, [slowestLine(points), points.length > 1 ? 'Both count each query as often as people ran it in a day.' : null].filter(Boolean).map((t) => h('p', { class: 'split-line', text: t })))
      const repairs = quality ? placeRepairs(points.map((p) => ({ at: p.started_at, workflow_run_id: p.workflow_run_id })), repairMarks(a)) : []
      if (points.length + arr(notKept).length > 1) put(body, historyChart(kind, points, { notKept: sortAt(notKept), markers: arr(markers), repairs, before }))
      const cands = quality ? b : a
      const qh = quality ? points : sortAt(b), lh = quality ? sortAt(c) : points
      if (overview) return put(body, h('p', { class: 'lead2__say' }, link(kind, null, quality ? 'The Quality page: the questions, why answers failed, and every change' : 'The Latency page: the workload, the stored tables, and every change')))
      put(body, h('p', { class: 'kicker kicker--runs', text: 'Each improve run, newest first' }), improveRuns(cands, kind, qh, lh, runs))
    },
  })
}
// ---- The search check: the quality loop's check that pays for no answer run, before an answer check is paid for ----
// Each search check (history.malloy search_checks): the base's, and each change's. A record with none shows none of
// this: the Overview and Quality hide the chart, a change's page hides its part, and the Search page says so in a line.
const searchCurrent = (rows) => arr(rows).filter((r) => isTrue(r.is_current)).at(-1) || null
const searchWhat = (r) => (isTrue(r.is_base) ? 'The model before any change' : candidateName(r.candidate_id))
const SEARCH_RESULT = { base: 'The base', dropped: 'Dropped, with no answer run', waiting: 'Passed; waiting for its answer check', answer_checked: 'Passed; then its answer check', answer_dropped: 'Passed; then dropped at its answer check', undecided: 'Undecided' }
const SEARCH_TONE = { base: 'quiet', dropped: 'bad', waiting: 'watch', answer_checked: 'good', answer_dropped: 'bad', undecided: 'watch' }
// A check made before a change's answer check has no result of its own: it reads by what became of the change.
const searchResult = (r) => (r.state === 'before_answers' ? tone(beforeAnswers(r).label, beforeAnswers(r).tone)
  : tone(r.state === 'waiting' && isTrue(r.bar_reached) ? 'Passed; the bar is reached: the gain is worth an answer check' : SEARCH_RESULT[r.state] || r.state, SEARCH_TONE[r.state] || 'quiet'))
const avoidedOf = (runs) => arr(runs).reduce((n, r) => n + Number(r.dropped_free || 0), 0)
/**
 * "Questions search found" over time, under "Answers right": each search check a point. The base and each change kept
 * at search are on the line, each kept change a marked line; a change dropped at search is a hollow dot off it. A
 * check made before a change's answer check is on the line once that answer check kept the change, else off it.
 */
function searchHistoryBlock({ overview = false } = {}) {
  return block({
    kicker: 'Questions search found', key: 'history-search', span: 12, period: false, allowEmpty: true, reserve: 300, headline: null,
    queries: () => [Q.searchChecks, Q.searchRuns, Q.searchSplit, Q.searchSentences],
    what: `Before an answer run is paid for, the calls the agents made in the last answer runs go to search again. ${SEARCH_CHECK_COUNTS} The chart counts the working questions the first search found on every stored try. Each point is a search check: of the model before any change, or with a change. A change kept at search is a marked line; a change dropped there is a hollow dot off the line, and cost no answer run. So is a check a later check of the same thing replaced. A check made before a change’s answer check decides nothing: it is on the line once that answer check kept the change, and it is never the headline’s latest. ${searchBarLine()}`,
    draw: ([rows, runs, split, sentences], body) => {
      const all = sortAt(rows)
      if (!all.length) return hide(body)
      if (overview) kickerTo(body, 'quality-search')
      const head = searchHeadline(all, (id) => changeShort(candidateName(id)), arr(sentences))
      put(body, h('h2', { class: 'block__title', 'data-search-head': `${head.first?.working_found ?? ''}>${head.latest?.working_found ?? ''}`, text: head.title }),
        more('Each try of these checks, and how they are counted', ...head.lines.map((t) => h('p', { class: 'split-line', text: t })), h('p', { class: 'split-line', text: avoidedLine(avoidedOf(runs)) })))
      put(body, searchSplitPart(all, split))
      if (all.length > 1) put(body, searchChart(all))
      put(body, h('p', { class: 'lead2__say' }, link('quality-search', null, 'The Search page: each question, what was sent and what came back')))
    },
  })
}
/**
 * Each search status beside how its questions' answers came out: the working questions of the newest search check
 * whose model version an answer run measured (the newest check of the model in use first), by status. It shows why
 * a search status is no limit on right answers: a question search missed can be right on every try.
 */
function searchSplitPart(all, split) {
  const of = (r) => searchSplit(arr(split).filter((x) => x.run_id === r.run_id))
  const order = [searchCurrent(all), ...[...all].reverse()].filter(Boolean)
  const r = order.find((x) => of(x).answered > 0)
  if (!r) return h('p', { class: 'split-line', 'data-search-split': 'none', text: 'No answer run measured a model version a search check read, so no answers are set beside the statuses.' })
  const s = of(r)
  const what = isTrue(r.is_base) ? 'the model before any change' : ['the model with ', link('candidate', r.candidate_id, changeShort(candidateName(r.candidate_id)))]
  return [h('p', { class: 'kicker kicker--runs', text: 'Each search status, beside how the answers came out' }),
    h('p', { class: 'split-line' }, `The ${plural(s.questions, 'working question')} at the search check of ${when(r.started_at)} (`, what, '), and the answers of the answer check that measured the same model version.'),
    h('div', { 'data-search-split': r.run_id }, plainTable(s.rows, [{ label: 'Search status', cell: (x) => tone(cap(x.label), searchTone(x.status)) },
      { label: 'Questions', cell: (x) => String(x.questions), num: true }, { label: answersRightWords('every'), cell: (x) => String(x.every), num: true },
      { label: answersRightWords('some'), cell: (x) => String(x.some), num: true }, { label: answersRightWords('none'), cell: (x) => String(x.none), num: true }]))]
}
function searchChart(all) {
  const labels = chartTimes(all.map((r) => r.started_at))
  const n = Math.max(...all.map((r) => Number(r.working_items) || 0))
  const series = [{ name: `Questions the first search found on every stored try, of ${n}`, values: all.map((r) => (searchOnLine(r) ? Number(r.working_found) : null)), color: '--accent', join: true, gaps: false, r: 4 }]
  const off = all.filter((r) => !searchOnLine(r))
  // Off the line: a change dropped at search, and a check of a change that is not kept (dropped later, or still open).
  const offWords = off.every((r) => r.state === 'dropped') ? 'a change dropped at the search check' : off.every((r) => isTrue(r.replaced)) ? 'a check a later one replaced' : 'a change that is not kept, or a check a later one replaced'
  if (off.length) series.push({ name: `With ${offWords}`, values: all.map((r) => (searchOnLine(r) ? null : Number(r.working_found))), color: '--accent', line: false, hollow: true, gaps: false, r: 4 })
  // One name per change, at its newest check on the line: a change checked several times before its answer check
  // is still one change.
  const refs = searchMarks(all).map((i) => ({ r: all[i], i })).map(({ r, i }) => ({ x: labels[i], label: `${changeShort(candidateName(r.candidate_id))} ${r.state === 'before_answers' ? 'kept at its answer check' : 'passed search'}${isTrue(r.bar_reached) ? ': bar reached' : ''}`,
    tip: [candidateName(r.candidate_id), searchStateWords(r), 'It opens the change.'], onPick: () => store.open('candidate', r.candidate_id) }))
  if (n) refs.push({ y: n, label: `All ${n} found` })
  const tip = (i) => { const r = all[i]; return [searchWhat(r), `The first search found ${r.working_found} of ${r.working_items} working questions on every stored try. Ranked by: ${rankedWords(r.ranked_by)}.`, replacedWords(r) || (isTrue(r.is_base) ? 'The searches the agent sent, on the model before any change.' : searchStateWords(r))] }
  const key = h('p', { class: 'trend-key' }, h('span', { class: 'trend-key__item' }, h('i', { class: 'trend-key__swatch trend-key__swatch--accent' }), h('strong', { text: `Questions search found, of ${n}` }), ': working questions, a shaky one counted as found'),
    off.length ? h('span', { class: 'trend-key__item' }, h('i', { class: 'trend-key__swatch trend-key__swatch--hollow' }), h('strong', { text: 'Hollow' }), `: ${offWords}`) : null)
  const el = h('div', { class: 'trend', 'data-guide': 'search-chart' })
  C.lines(el, labels, series, { format: (v) => String(Math.round(v)), height: 220, endLabels: false, beginAtZero: true, label: 'Questions search found at each search check',
    tip, pickHint: 'Click to open it.', refs, onPick: (l) => { const r = all[labels.indexOf(l)]; if (r) (isTrue(r.is_base) ? store.open('quality-search') : store.open('candidate', r.candidate_id)) } })
  return [key, el]
}
/**
 * A search check made before a change's answer check, on the change's page: what search found with the change in
 * place, and each question the change aimed at with its status there. No rule decided it, so there is no before and
 * after: its answer check compares the model before and with the change.
 */
function beforeAnswersParts(r, items, c) {
  const aimed = String(c?.target_qids || '').split(',').filter(Boolean)
  const mine = arr(items).filter((x) => x.run_id === r.run_id && aimed.includes(x.qid))
  const unreached = String(c?.gates || '').split(',').includes('search_unreached')
  return [h('p', { class: 'lead2__say', 'data-search-state': r.state, text: searchCountLine(r) }),
    mine.length ? part(mine.length === 1 ? 'The question it aimed at, at this check' : `The ${mine.length} questions it aimed at, at this check`,
      plainTable(mine, [{ label: 'Question', cell: (x) => link('question', x.qid, questionText(x.qid)) },
        { label: 'Search', cell: (x) => tone(cap(searchStatusOf(x.status, x.lacks).label), searchTone(x.status)) },
        { label: 'What came back first', cell: (x) => String(x.first_hits || '').split(', ').filter(Boolean).map(entityName).join(', ') || 'Nothing' },
        { label: 'Why it was not found', cell: (x) => (searchFound(x.status) ? '' : x.causes ? cap(searchCauseWords(x.causes)) : cap(searchStatusOf(x.status, x.lacks).words)) }], { open: (x) => ['question', x.qid] })) : null,
    // The run went on to the answer check with a field the searches did not reach: its stored reason is under More detail.
    unreached ? h('p', { class: 'asked', 'data-gate': 'search_unreached', text: `The run went on to the answer check with a reason: ${lower1(gateWords('search_unreached'))}. The reason is under “More detail”.` }) : null,
    h('p', { class: 'lead2__say' }, link('quality-search', null, 'The Search page: each question, what was sent and what came back'))]
}
/** A change's search check, after what the change did: where it stands, the counts before and with it, what moved, and the rule. */
function candidateSearchBlock(id) {
  return block({
    kicker: 'Its search check', span: 12, period: false, allowEmpty: true, reserve: 200,
    queries: () => [Q.candidateSearch(id), Q.searchMoves(id), Q.candidateSearchItems(id), Q.candidate(id), Q.searchSentences],
    what: `The check before any answer run is paid for: the searches the agent sent in the last answer run, sent to search again with this change in place. For a change tried at the search check, it is compared with the check it started from, and the search rule decides it. For a change that goes to an answer check, it decides nothing: it shows whether the searches already sent reach what the change added. ${searchBarLine()} ${SEARCH_STALE}`,
    headline: ([rows]) => { const r = arr(rows).at(-1); return r ? searchStateWords(r) : null },
    draw: ([rows, moves, items, [c], sentences], body) => {
      const r = arr(rows).at(-1)
      if (!r) return hide(body)
      body.closest('.block').dataset.guide = 'change-search'
      // The one sentence, per stored try, with the change and before it.
      const said = (scorecard) => searchSentences(arr(sentences).filter((x) => x.scorecard_id === scorecard))
      if (r.state === 'before_answers') return put(body, said(r.scorecard_id).map((t) => h('p', { class: 'lead2__say', 'data-search-sentence': 'with', text: t })), beforeAnswersParts(r, items, c))
      const count = (side, k) => r[`${side}${k}`] ?? ''
      const table = plainTable(searchStatusOrder(),
        [{ label: 'Every question, by the worst search outcome of its stored tries', cell: (k) => cap(searchStatusLabel(k)) }, { label: 'Before', cell: (k) => String(count('base_', k)), num: true }, { label: 'With it', cell: (k) => String(count('', k)), num: true }])
      // A question changed when its search outcome got better or worse: by the worst of its tries, then by their mean.
      const moved = arr(moves).filter((m) => m.moved === 'gained' || m.moved === 'lost')
      const failed = String(r.failed_rules || '').split(',').filter(Boolean).map((k) => reasonWords(k) || k.replace(/_/g, ' '))
      // Two checks ranked differently are never compared: said, and the numbers shown apart.
      const mixed = r.base_ranked_by && r.ranked_by && r.base_ranked_by !== r.ranked_by
      put(body, said(r.base_scorecard_id).map((t) => h('p', { class: 'lead2__say', 'data-search-sentence': 'before', text: `Before: ${t}` })),
        said(r.scorecard_id).map((t) => h('p', { class: 'lead2__say', 'data-search-sentence': 'with', text: `With it: ${t}` })),
        mixed ? h('p', { class: 'missing', text: `The two checks ranked their searches differently (${rankedWords(r.base_ranked_by)}, then ${rankedWords(r.ranked_by)}), so their numbers are not compared.` }) : null, table,
        moved.length ? part(moved.length === 1 ? 'The question whose search outcome changed' : `The ${moved.length} questions whose search outcome changed`, h('ul', { class: 'story' }, moved.map((m) => h('li', {}, `${MOVED_WORDS[m.moved]}: `, link('question', m.qid, questionText(m.qid)), m.base_status === m.candidate_status ? ` (${searchStatusLabel(m.base_status)} on its worst try before and with it; another of its tries changed).` : ` (${searchStatusLabel(m.base_status)} before, ${searchStatusLabel(m.candidate_status)} with it).`))))
          : h('p', { class: 'lead2__say', text: 'No question got better or worse.' }),
        part('The search rule', r.result === 'kept' ? [h('p', { class: 'lead2__say', text: 'Kept at the search check: every part of the rule held.' }), keptOffAim(c?.target_qids, moves) ? h('p', { class: 'lead2__say', 'data-kept': 'off-aim', text: keptOffAim(c?.target_qids, moves) }) : null, searchBarState(r) ? h('p', { class: 'lead2__say', text: searchBarState(r) }) : null]
          : failed.length > 1 ? [h('p', { class: 'lead2__say', text: `${cap(resultWords(r.result))}. These parts of the rule did not hold:` }), h('ul', { class: 'story' }, failed.map((t) => h('li', { text: `${cap(t)}.` })))]
          : h('p', { class: 'lead2__say', text: `${cap(resultWords(r.result))}${r.result !== 'kept' && reasonWords(r.reason_code) ? `: ${reasonWords(r.reason_code)}` : ''}.` }),
          r.detail ? more('The rule’s own record', h('p', { class: 'text text--prose', text: r.detail })) : null),
        r.state === 'answer_checked' ? h('p', { class: 'lead2__say' }, 'Its answer check was the answer check of every change kept at search, on every question: see ', link('run', r.workflow_run_id, runName(r.workflow_run_id)), '.') : null)
    },
  })
}
// ---- What was found without scoring an answer: the model reader's findings, and routes a script found stale ----
const FINDINGS_WHAT = 'Before any question is answered, an agent reads the whole model, once for each model version a run starts from, and reports what a reader of it would get wrong: two fields that could both answer, a default that is not stated, a wrong way left in reach, a description that teaches something that fails. A script checks each claim it can, and says which it could not. A script also flags a right answer’s routes as stale when one no longer gives the right value, or names a field the model no longer has: that is a finding against the set, never a search miss.'
/** One finding as a list item: its failure group, what was found, the fields it names, what a script checked, who fixes it. */
function findingItem(f) {
  const x = modelFinding(f, isHeldOut)
  return h('li', { 'data-finding': f.code, 'data-instrument': f.instrument, 'data-held-out': String(x.held) }, h('strong', { text: `${x.group}. ` }),
    // What the agent or the script wrote is quoted (data-code), so ?check=1 does not read a word in it as the page's own.
    // A held-out question is counted, never named: no text, no route, no query (words.js modelFinding).
    x.questions.length || x.held ? [x.questions.flatMap((q, i) => [i ? '; ' : '', link('question', q.qid, questionText(q.qid)), q.why ? h('span', { 'data-code': '', text: ` (${q.why})` }) : '']),
      x.held ? `${x.questions.length ? '; ' : ''}${x.questions.length ? heldOutFindingWords(x.held) : cap(heldOutFindingWords(x.held).replace(/^and /, ''))}` : '', ': '] : null,
    f.instrument === MODEL_READER ? h('span', { 'data-code': '', text: x.text }) : x.text,
    x.fields.length ? h('span', { class: 'needs__say', text: ` Fields: ${x.fields.join(', ')}.` }) : null,
    x.checked ? h('span', { class: 'needs__say', text: ` ${x.checked}` }) : null,
    h('span', { class: 'needs__say', text: ` Who fixes it: ${lower1(OWNER[f.owner] || f.owner || 'not said')}.` }),
    f.run_id ? [' ', link('measurement', f.run_id, 'The measurement it was read from')] : null)
}
/** The findings block, of one run (`id`) or of the target: the model reader's, then the routes a script found stale. Hidden with none. */
function findingsBlock(id = null) {
  return block({
    kicker: 'What reading the model found', span: 12, period: false, allowEmpty: true, reserve: 140, queries: () => [id ? Q.runFindings(id) : Q.modelFindings],
    what: FINDINGS_WHAT,
    headline: ([rows]) => {
      const read = arr(rows).filter((f) => f.instrument === MODEL_READER).length
      const stale = arr(rows).length - read
      return arr(rows).length ? [read ? `The model reader stored ${plural(read, 'finding')}` : 'The model reader stored no finding', stale ? `, and a script flagged stale routes ${stale === 1 ? 'once' : `${numberWord(stale)} times`}` : '', '.'].join('') : null
    },
    draw: ([rows], body) => {
      const all = arr(rows)
      if (!all.length) return hide(body)
      body.closest('.block').dataset.guide = 'model-findings'
      const read = all.filter((f) => f.instrument === MODEL_READER)
      const stale = all.filter((f) => f.instrument !== MODEL_READER)
      // One reading per model version: the newest first, each under the version it read and when.
      const versions = [...new Set(read.map((f) => f.model_version))]
      put(body, versions.map((v) => { const mine = read.filter((f) => f.model_version === v); return part(`Read ${when(mine[0].at)}${v ? `, model version ${String(v).slice(0, 8)}` : ''}`, h('ul', { class: 'story' }, mine.map(findingItem))) }),
        stale.length ? part(stale.length === 1 ? 'Routes a script found stale' : `Routes a script found stale (${stale.length})`, h('ul', { class: 'story' }, stale.map(findingItem))) : null)
    },
  })
}
/** The questions a run's decisions set aside to await sign-off, with who signs each off. Hidden with none. */
function signoffBlock(id) {
  return block({
    kicker: 'Waiting for sign-off', span: 12, period: false, allowEmpty: true, reserve: 100, queries: () => [Q.runSetAside(id)],
    what: 'A question whose right answer changed during the run is set aside for the rest of the run, whichever way the change went: its answers are not counted until someone signs the change off. Who signs off is a setting of the question set: a person, or a review agent a person turned on.',
    headline: ([rows]) => { const n = new Set(arr(rows).filter((r) => awaitsSignoff(r.set_aside_why)).map((r) => r.qid)).size; return n ? `${plural(n, 'question')} ${n === 1 ? 'is' : 'are'} set aside until its right answer is signed off.`.replace('until its', n === 1 ? 'until its' : 'until their') : null },
    draw: ([rows], body) => {
      const list = signoffRows(rows)
      if (!list.length) return hide(body)
      return signoffList(list, body)
    },
  })
}
// Whether a question is one the loop never reads (a holdout or test question), from the questions' rows.
const heldOutIn = (qs) => { const held = new Set(arr(qs).filter((q) => HELD_OUT_SPLITS.includes(q.split)).map((q) => q.qid)); return (qid) => held.has(qid) }
// One row per question that awaits sign-off (a run's decisions may each have set it aside).
const signoffRows = (rows) => { const seen = new Set(); return arr(rows).filter((r) => awaitsSignoff(r.set_aside_why) && !seen.has(r.qid) && seen.add(r.qid)) }
// The list, put into `into`. Who signs each off is in the golden's own repair note, read one question at a time (the
// one view that returns a golden); until it is read, and when the golden records no repair, a person signs.
function signoffList(list, into) {
  const signs = list.map(() => h('span', { text: lower1(signerWords(null) || 'a person') }))
  put(into, h('ul', { class: 'story', 'data-signoff': String(list.length) }, list.map((r, i) => h('li', {}, link('question', r.qid, r.question || questionText(r.qid)), `: ${lower1(setAsideWords(r.set_aside_why))}. Signs it off: `, signs[i], '.'))))
  return Promise.all(list.map((r, i) => kitQuery(Q.keyHistory(r.qid)).then((revs) => { signs[i].textContent = lower1(signerWords(arr(revs)[0]?.golden_json) || 'a person') }, () => {})))
}

/** A run's search checks, under what it did: the base's count, and the answer checks its dropped changes saved. */
function runSearchBlock(id) {
  return block({
    kicker: 'Its search checks', period: false, allowEmpty: true, reserve: 120, queries: () => [Q.runSearchChecks(id)],
    what: `Before an answer run is paid for, the searches the agent sent go to search again. ${SEARCH_CHECK_COUNTS} A change dropped there cost no answer run. A base measured twice, or a change checked again after an edit, leaves an earlier check: the later one stands, and the earlier one says so. ${searchBarLine()}`,
    headline: ([rows]) => { const list = arr(rows); if (!list.length) return null; const dropped = list.filter((r) => r.state === 'dropped' && !isTrue(r.answer_checked)).length; return avoidedLine(dropped) },
    draw: ([rows], body) => {
      const list = sortAt(rows)
      if (!list.length) return hide(body)
      put(body, plainTable(list, [{ label: 'When', cell: (r) => when(r.started_at) }, { label: 'What it measured', cell: (r) => (isTrue(r.is_base) ? searchWhat(r) : link('candidate', r.candidate_id, candidateName(r.candidate_id))) },
        { label: 'Found by the first search on every try', cell: (r) => `${r.working_found} of ${r.working_items}`, num: true }, { label: 'Ranked by', cell: (r) => rankedWords(r.ranked_by) }, { label: 'Result', cell: searchResult },
        { label: 'Note', cell: (r) => replacedWords(r) || '' }]),
      h('p', { class: 'lead2__say' }, link('quality-search', null, 'The Search page: each question, what was sent and what came back')))
    },
  })
}

/** A candidate's own before and after. */
// A change's own story, before any detail: one sentence of what it did, why it was kept or not, the questions it aimed
// at (quality) or the queries it made faster (latency), and what it changed in the model.
function candidateLeadBlock(id) {
  return block({
    kicker: 'What it did', span: 12, period: false, allowEmpty: true, reserve: 260,
    queries: () => [Q.candidate(id), Q.candidateEdits(id), Q.undoneEdits(id), Q.evidence(id), Q.candidatePairs(id), Q.tabled, Q.timingTags, Q.options, Q.builtTables(id), Q.candidateSetAside(id), Q.questions, Q.candidateRoutes(id), Q.candidateRoutesHeldOut(id)],
    what: 'This change against the model it started from. A quality change is measured twice with it and twice without (two tries each), and a question counts as right only when both tries on a side got it right. A latency change is the workload replayed with its tables built, on the same server as the model without them. Why it was kept or not is written from the keep rule’s evidence.',
    headline: ([[c], mine, , , pairs, tabled, tags, , builds]) => (c ? changeLead(c, { edit: arr(mine)[0], built: c.kind === 'latency' ? confirmBuilds(builds, c).length : null, r: c.kind === 'latency' ? resultOf(c, pairs, tabled, tags) : null }) : 'This change is not in the history.'),
    draw: ([[c], mine, undone, evidence, pairs, tabled, tags, opts, builds, aside, qs, written, writtenHeld], body) => {
      if (!c) return put(body, state('This change is not in the history this version of the app reads.'))
      body.closest('.block').dataset.guide = 'change-lead'
      const st = candidateStory(id, evidence)
      const why = candidateWhy(c, st)
      // A latency change's reason is the keep rule itself: said whole, never folded.
      put(body, isTrue(c.facts_pending) ? missing(CHANGE_FACTS_PENDING) : null, runCaveat(c.run_caveat), why ? h('p', { class: 'lead2__say' }, c.kind === 'latency' ? why : firstThenMore(why)) : null)
      if (c.kind === 'quality') {
        // What a reader must know before the numbers: an edit that adds business meaning with no attested source is
        // flagged for a person; the overfit note the run's end stored; the questions its decision set aside for sign-off.
        const waits = signoffRows(aside)
        const waitsBox = h('div')
        // The kind of edit and what attests it are said here, never only under More detail: a person confirms a define edit's source.
        // A held-out question's routes are never listed (the model's candidate_routes): only how many there were.
        const wrote = routesByQuestion(arr(written).filter((r) => !isHeldOut(r.qid)))
        const wroteHeld = Number(arr(writtenHeld)[0]?.questions) || 0
        put(body, unattestedWords(c) ? h('p', { class: 'missing', 'data-unattested': 'yes', text: `${editKindLine(c)}${c.why ? ` The reason given: ${withoutMoney(c.why)}` : ''}` })
          : editKindLine(c) ? h('p', { class: 'asked', 'data-edit-kind': c.edit_kind, text: editKindLine(c) }) : null,
          overfitLine(c, questionText, heldOutIn(qs)) ? h('p', { class: 'asked', 'data-overfit': c.overfit, text: overfitLine(c, questionText, heldOutIn(qs)) }) : null,
          waits.length ? part(waits.length === 1 ? 'The question waiting for sign-off' : `The ${waits.length} questions waiting for sign-off`, waitsBox) : null)
        if (waits.length) signoffList(waits, waitsBox)
        const targets = arr(evidence).filter((e) => e.is_target)
        const aimed = h('div')
        const aimedTable = (cause) => aimed.replaceChildren(plainTable(targets, [{ label: 'Question', cell: (e) => e.question || questionText(e.qid) },
          { label: 'Why it failed', optional: true, cell: (e) => cause.get(e.qid) || '' },
          { label: 'Wrong before', cell: (e) => wrongOfTries(e.base_fails, e.base_failed, e.base_attempts) }, { label: 'Wrong with it', cell: (e) => wrongOfTries(e.candidate_fails, e.candidate_failed, e.candidate_attempts) },
          { label: 'In the score', cell: (e) => MOVED_WORDS[e.moved] || '' }], { open: (e) => ['question', e.qid] }))
        aimedTable(new Map())
        // A golden an agent repaired between the base's first run and the decision: its two sides were judged under two goldens.
        const repaired = arr(evidence).filter((e) => e.golden_repaired_at)
        put(body, c.base_a != null && c.cand_a != null ? h('p', { class: 'asked', text: `Each try on its own, right over every question: ${c.base_a} and ${c.base_b ?? '?'} before, ${c.cand_a} and ${c.cand_b ?? '?'} with it.` }) : null,
          repaired.length ? h('p', { class: 'asked', text: `${repaired.length === 1 ? `The golden of “${repaired[0].question || questionText(repaired[0].qid)}” was` : `The goldens of ${repaired.length} questions were`} repaired after the base was first measured, so some tries before the change were judged under an earlier golden than the tries with it.` }) : null,
          targets.length ? part(targets.length === 1 ? 'The question it aimed to fix' : `The ${targets.length} questions it aimed to fix`,
            // Why more tries here than the two full runs (readthrough T-14): the keep rule asks its targets again.
            askedAgainLine(targets) ? h('p', { class: 'lead2__say', text: askedAgainLine(targets) }) : null,
            aimed) : null,
          st.lost.length ? part(st.lost.length === 1 ? 'The question it lost' : `The ${st.lost.length} questions it lost`, h('ul', { class: 'story' }, st.lost.map((r) => h('li', {}, link('question', r.qid, r.question || questionText(r.qid)), `: wrong in ${wrongOfTries(r.base_fails, r.base_failed, r.base_attempts)} before, ${wrongOfTries(r.candidate_fails, r.candidate_failed, r.candidate_attempts)} with it.`)))) : null,
          wrote.length ? part(wrote.length === 1 ? 'The route written for it' : 'The routes written for it', h('p', { class: 'lead2__say', text: routesWrittenLine(wrote.length) }),
            h('ul', { class: 'needs', 'data-routes-written': String(wrote.length) }, wrote.map((q) => h('li', {}, link('question', q.qid, questionText(q.qid)),
              q.routes.map((x) => [h('div', { text: `Starting from ${x.source}, it reads ${readsLine(x)}.` }), x.stateWords ? tone(`${x.stateWords}${x.why ? ` (${x.why})` : ''}.`, 'bad') : null, more('The query', h('pre', { class: 'text', text: x.query }))]))))) : null,
          heldOutRoutesWords(wroteHeld) ? h('p', { class: 'asked', 'data-routes-held-out': String(wroteHeld), text: heldOutRoutesWords(wroteHeld) }) : null,
          editParts(c, mine, undone))
        // Why each failed, from the run's diagnosis before this change. Returned, so the page is ready only once it is in.
        return targets.length && kitQuery(Q.workflowIssues(c.workflow_run_id)).then((issues) => aimedTable(causesBefore(arr(issues), c.tried_at, (id) => names.measurement.get(id)?.started_at)))
      }
      const r = resultOf(c, pairs, tabled, tags)
      if (!r) return put(body, state('No replay with its tables yet.'), editParts(c, mine, undone))
      // Not kept: the queries that lost their stored table are the cause, so they come first.
      const parts = resultParts(r)
      if (!isKept(c) && r.lost.length) parts.splice(1, 0, parts.splice(3, 1)[0])
      const slow = h('div')
      const left = h('div')
      put(body, parts, left, slow, builtPart(confirmBuilds(builds, c), arr(mine)[0], { folded: true }), editParts(c, mine, undone))
      return Promise.all([leftOutPart(c, left), slowPart(c, r, opts, slow)])
    },
  })
}
// The page each attention row opens: the model still names the old pages, and the questions table (with its chips)
// is on the questions page now. The Overview's line and the Needs a person blocks both read this.
const NEEDS_PAGE = { questions: 'quality-questions', set: 'quality-questions' }
const needsPage = (p) => NEEDS_PAGE[p] || p
// What blocked a run, as the run stored it (quoted, so ?check=1 does not read it as the page's own words).
const blockedWhy = (r) => (r.why ? h('span', { 'data-code': '', text: String(r.why).replace(/\.$/, '') }) : null)
/** The Overview's one line for what needs a person: shown only when something does. Its query is the page's slowest
 * and fills one line, so it is sent once every block of `page` has drawn. The page counts as ready once it is in. */
function needsLine(page) {
  const el = h('p', { class: 'needs', 'data-pending': '' })
  el.hidden = true
  const drawn = (c) => c.dataset.loaded || c.querySelector('.state--error, .state--locked')
  const seen = new MutationObserver(() => {
    if (![...page.querySelectorAll('.block')].every(drawn)) return
    seen.disconnect()
    fill().finally(() => { el.removeAttribute('data-pending'); markReady() })
  })
  seen.observe(page, { subtree: true, childList: true, attributes: true, attributeFilter: ['data-loaded'] })
  const fill = () => kitQuery(Q.attention).then((rows) => {
    const open = arr(rows).filter((r) => r.n > 0)
    if (!open.length) return
    const pick = { no_golden: [QUESTIONS, 'unusable'], goldens: [QUESTIONS, 'needs_review'], open_candidates: [CANDIDATES, 'undecided'] }
    el.replaceChildren(h('strong', { text: 'Needs a person: ' }), ...open.flatMap((r, i) => [i ? '; ' : '',
      h('a', { href: store.linkTo(needsPage(r.opens)), text: `${r.label} (${r.n})`, onclick: () => pick[r.what] && picked.set(...pick[r.what]) }), ...(r.why ? [': ', blockedWhy(r)] : [])]), '.')
    el.hidden = false
  }, () => {})
  return el
}
/** The banner of a recording (index.html's <html data-recording>), dated from its runs. A live install shows none. */
function recordingBanner() {
  if (!document.documentElement.dataset.recording || document.querySelector('.recording')) return
  const el = h('p', { class: 'recording', role: 'note', text: 'This is a recording; nothing here runs live.' })
  document.body.prepend(el)
  whenNamed().then(() => { const said = recordingLine([...names.run.values()].map((r) => r.started_at)); if (said) el.textContent = said })
}

// The block's kicker becomes a link to its page: the whole section is about what that page shows in full.
// A block's heading, said again once its rows say what the block holds.
const kickerSay = (body, text) => { const first = body.closest('.block')?.querySelector('.kicker')?.firstChild; if (first && first.nodeType === 3) first.textContent = text }
const kickerTo = (body, page) => {
  const k = body.closest('.block')?.querySelector('.kicker')
  const first = k?.firstChild
  if (first && first.nodeType === 3) first.replaceWith(link(page, null, first.textContent))
}
// What needs a person, for one loop or both: each line says what to do and opens the page to do it on.
function needsPerson(kicker, loops) {
  return block({
    kicker, span: 12, period: false, allowEmpty: true, reserve: 60, queries: () => [Q.attention],
    what: 'Things a run cannot settle alone. Each line says what to do and links to where to do it.',
    // The headline counts what the rows count, and names it (readthrough T-18): "7 right answers need a person to review them."
    headline: ([rows]) => { const open = arr(rows).filter((r) => r.n > 0 && loops.includes(r.loop)); return open.length ? open.map((r, i) => [i ? ' ' : '', b(`${r.label} (${r.n}).`)]).flat() : 'Nothing needs a person.' },
    draw: ([rows], body) => {
      const open = arr(rows).filter((r) => r.n > 0 && loops.includes(r.loop))
      if (!open.length) return null
      const pick = { no_golden: [QUESTIONS, 'unusable'], goldens: [QUESTIONS, 'needs_review'], open_candidates: [CANDIDATES, 'undecided'] }
      put(body, h('ul', { class: 'rows' }, open.map((r) => h('li', {}, h('span', {}, h('a', { href: store.linkTo(needsPage(r.opens)), text: r.label, onclick: () => pick[r.what] && picked.set(...pick[r.what]) }), r.why ? [': ', blockedWhy(r), '.'] : '', r.todo ? ` ${r.todo}` : ''), h('span', { text: String(r.n) })))))
    },
  })
}
// The Overview: answers right and query time, each first to latest with its chart, then every improve run and what
// needs a person. The Quality and Latency pages hold the rest.
function overview() {
  const page = blocks(historyBlock('quality', { overview: true }), searchHistoryBlock({ overview: true }), historyBlock('latency', { overview: true }), runsBlock())
  return [targetPicker(), pageHead('Overview', 'Answers right at the latest check, beside the last check it can be compared with, and query time from the first replay to the latest.'), page, needsLine(page)]
}

// Where a page's questions came from: each stored source, with how many questions it gave.
function fromWhere(qs) {
  const live = arr(qs).filter((q) => q.state === 'selected')
  const by = new Map()
  for (const q of live) { const k = String(q.source || 'not recorded').split(';')[0].trim(); by.set(k, (by.get(k) || 0) + 1) }
  if (!by.size) return null
  return [h('p', { class: 'lead2__say', text: 'Where they came from:' }), h('ul', { class: 'story' }, [...by].map(([k, n]) => h('li', { text: `${cap(originWords(n, k === 'not recorded' ? '' : k))}.` })))]
}
// Latency › Options simulated: each set of stored tables the loop tried, newest first, with its numbers, whether it was
// kept and why, and its diff. (The quality changes are the Changes page, showing only the quality ones.)
function latencyChangeCards() {
  const mine = (cands) => arr(cands).filter((c) => c.kind === 'latency' && c.candidate_id)
  return block({
    kicker: 'Changes', span: 12, period: false, allowEmpty: true, reserve: 160, queries: () => [Q.candidates, Q.allEdits, Q.story],
    what: 'Each set of stored tables the loop tried, newest first: whether it was kept and why, its numbers, and its diff. Open one for what changed and what was built.',
    headline: ([cands]) => { const list = mine(cands); return list.length ? `The loop tried ${plural(list.length, 'change')} and kept ${list.filter(isKept).length}.` : 'No change has been tried yet.' },
    draw: ([cands, edits, story], body) => {
      const list = mine(cands).sort((x, y) => new Date(y.last_event_at) - new Date(x.last_event_at))
      const why = (c) => candidateWhy(c, candidateStory(c.candidate_id, story)) || cap(c.status_label || '')
      put(body, list.map((c) => h('section', { class: 'part' }, h('h3', {}, link('candidate', c.candidate_id, candidateName(c.candidate_id)), ' ', status(statusOf(c), isKept(c) ? 'Kept' : waiting.has(c.candidate_id) || needsApproval(c) ? 'Waiting' : 'Not kept')),
        h('p', { class: 'lead2__say' }, firstThenMore(why(c))),
        effectWithTokens(c) ? h('p', { class: 'lead2__say', text: cap(effectWithTokens(c)) }) : null,
        more('Its diff', editParts(c, arr(edits).filter((e) => e.candidate_id === c.candidate_id), arr(edits).filter((e) => e.undone_by === c.candidate_id))))))
    },
  })
}

// ---- Each improve run, summary cards and detail pages: shared by the Quality and Latency pages ----
/**
 * The improve runs of one kind, newest first: one line each, its own start and end (the first and last measurement of
 * the model people use in that run, history.malloy over_time), linking to the run's page and to the change it kept.
 * `qh` and `lh` are quality_history and latency_history over_time rows. A run is told by its kept change, else its
 * newest one.
 */
function improveRuns(cands, kind, qh = [], lh = [], runs = []) {
  // `kind` is one kind, or a list of them for a page that lists every improve run (the Overview).
  const kinds = [].concat(kind)
  const by = new Map()
  for (const c of arr(cands).filter((x) => kinds.includes(x.kind) && x.candidate_id && x.workflow_run_id)) {
    const had = by.get(c.workflow_run_id)
    const t = (x) => new Date(x.last_event_at).getTime() || 0
    if (!had || (isKept(c) && !isKept(had)) || (isKept(c) === isKept(had) && t(c) > t(had))) by.set(c.workflow_run_id, c)
  }
  const list = [...by.values()].sort((x, y) => new Date(y.last_event_at) - new Date(x.last_event_at))
  // An improve run that tried no change is an improve run too (`runs`: the runs table's rows, each with its kinds):
  // it is listed with why it stopped, never left out as "No improve run yet" while the Runs page lists it.
  const none = noChangeRuns(runs, kinds, new Set(by.keys()))
  const noChange = none.length ? h('ul', { class: 'rows runs-list' }, none.map(({ run, kind: k }) => h('li', {}, h('span', {}, link('run', run.workflow_run_id, runName(run.workflow_run_id)), ': tried no change.'), status(k.status, stopWords(k))))) : null
  if (!list.length) return noChange || state('No improve run yet.')
  const say = (c) => cap(runChange(c.kind === 'quality' ? qh : lh, c.workflow_run_id, c.kind) || 'not measured on every question')
  // Each run links to its page, and to the change it kept (or its newest try), so the walk Overview → run → kept
  // change is one click each.
  const change = (c) => [isKept(c) ? ' Kept ' : ' Tried ', link('candidate', c.candidate_id, c.title || candidateName(c.candidate_id)), isKept(c) ? '.' : waiting.has(c.candidate_id) ? ', waiting for its answer check.' : ', not kept.']
  return [h('ul', { class: 'rows runs-list' }, list.map((c) => h('li', {}, h('span', { title: c.kind === 'quality' ? runTries(qh, c.workflow_run_id) : null }, link('run', c.workflow_run_id, runName(c.workflow_run_id)), `: ${say(c)}.`, ...change(c)), status(statusOf(c), candidateStatus(c))))), noChange]
}
/** The Overview's list of every improve run, quality and latency, newest first, each linking to its run and its kept change. */
function runsBlock() {
  return block({
    kicker: 'Each improve run', span: 12, period: false, allowEmpty: true, reserve: 160, queries: () => [Q.candidates, Q.qualityHistory, Q.latencyHistory, Q.runs],
    what: 'Every improve run, newest first, from its own first measurement to its last, compared only on the same questions and goldens. Open a run for what it tried and why; open its change for what it changed in the model and why it was kept.',
    headline: null,
    draw: ([cands, qh, lh, runs], body) => {
      // Runs that tried no change, counted from the rows: said only when there are some (readthrough T-17).
      const tried = new Set(arr(cands).map((c) => c.workflow_run_id))
      // Neither an improve run that tried a change nor one that tried none: it only measured.
      const others = arr(runs).filter((r) => r.workflow_run_id && !tried.has(r.workflow_run_id)).length - noChangeRuns(runs, ['quality', 'latency'], tried).length
      put(body, improveRuns(cands, ['quality', 'latency'], sortAt(qh), sortAt(lh), runs), h('p', { class: 'lead2__say' }, 'See ', link('runs', null, 'every run'), others > 0 ? `, including ${others === 1 ? 'one' : others} that only measured` : '', ', or ', link('candidates', null, 'every change'), '.'))
    },
  })
}

// A page's detail, as summary cards: two or three numbers and one sentence each, every card opening its own page.
// `specs` are [{ page, queries, make(results) -> { numbers, say } or a promise of it }].
// `only(results)` false takes the card away and says `otherwise` in one line under the cards: a record with nothing
// for a card to show gets a sentence, not an empty card. `name` is the card's title when its page is no detail page.
function summaryCards(specs) {
  const notes = h('div', { class: 'cards__notes' })
  const cards = h('div', { class: 'cards' }, specs.map((c) => {
    const d = DETAIL_PAGES.find((x) => x.id === c.page)
    const nums = h('dl', { class: 'card__numbers' })
    const say = h('p', { class: 'card__say', text: 'Loading…' })
    const card = h('a', { class: 'card', href: store.linkTo(c.page) }, h('h3', { class: 'card__title', text: c.name || d?.name || c.page }), nums, say, h('span', { class: 'card__open', text: 'Open' }))
    if (c.only) card.hidden = true
    const fill = (w) => { nums.replaceChildren(...w.numbers.map(([k, v]) => h('div', {}, h('dt', { text: k }), h('dd', { text: v })))); say.textContent = w.say }
    Promise.all([...c.queries, Q.searchChecks, Q.names].map((q) => kitQuery(q))).then((rs) => {
      useNames(rs.at(-1)); useSearchChecks(rs.at(-2))
      const own = rs.slice(0, -2)
      if (c.only && !c.only(own)) { card.remove(); notes.append(h('p', { class: 'lead2__say', 'data-no-card': c.page, text: c.otherwise })); return null }
      card.hidden = false
      return c.make(own)
    }).then((w) => w && fill(w), () => { card.hidden = false; say.textContent = 'Could not be read. Open it for the detail.' })
    return card
  }))
  return h('div', {}, cards, notes)
}
// The top of a detail page: where it sits ("Latency › Replays", the first part a link), its name, and a back link.
function detailHead(id, lede) {
  const d = DETAIL_PAGES.find((x) => x.id === id)
  return h('header', { class: 'page-head' }, h('p', { class: 'crumbs' }, link(d.parent, null, crumbText(d).split(' › ')[0]), h('span', { 'aria-hidden': 'true', text: ' › ' }), d.name),
    h('h1', { text: d.name }), lede ? h('p', { class: 'lede', text: lede }) : null, h('p', { class: 'backlink' }, link(d.parent, null, `← ${backText(d)}`)))
}
const backLink = (id) => { const d = DETAIL_PAGES.find((x) => x.id === id); return h('p', { class: 'backlink backlink--end' }, link(d.parent, null, `← ${backText(d)}`)) }
const detailPage = (id, lede, ...kids) => () => [detailHead(id, lede), ...kids.map((k) => (typeof k === 'function' ? k() : k)), backLink(id)]

// ---- The latency result: the dashboard, then each query, on one time scale ----
// The newest latency candidate a confirm replay measured, kept ones first.
const leadLatency = (cands) => { const lat = arr(cands).filter((c) => c.kind === 'latency' && c.candidate_id && c.confirm_run_id).sort((x, y) => new Date(x.last_event_at) - new Date(y.last_event_at)); return lat.filter(isKept).at(-1) || lat.at(-1) || null }
const confirmPairs = (pairs, c) => arr(pairs).filter((p) => c && p.candidate_id === c.candidate_id && (!c.confirm_run_id || p.candidate_run_id === c.confirm_run_id))
const tabledIn = (rows, runId) => new Set(arr(rows).filter((r) => r.run_id === runId && Number(r.tabled) > 0).map((r) => r.query_id))
const tilesIn = (rows, runId) => new Set(arr(rows).filter((r) => (!runId || r.run_id === runId) && isTile(r.tags)).map((r) => r.query_id))
/** A candidate's result (words.js latencyResult): before is its baseline replay, after its confirm. */
function resultOf(c, pairs, tabled, tags) {
  if (!c || !c.confirm_run_id) return null
  const mine = confirmPairs(pairs, c)
  const base = mine.find((p) => p.base_kind === 'baseline')?.base_run_id || mine[0]?.base_run_id
  const r = latencyResult(mine, tabledIn(tabled, c.confirm_run_id), tilesIn(tags, base), tabledIn(tabled, base))
  return r.total ? r : null
}
/** Each query's time before and after, as paired bars on one scale (`max`); the first `first` shown, the rest folded. */
function pairBars(list, max, words, { first = 10 } = {}) {
  const w = (v) => `${max > 0 ? Math.max(0.4, (v / max) * 100) : 0}%`
  // Two queries that read alike ("by common_name: birds_counted") are told apart by their id (readthrough T-30).
  const seen = list.reduce((m, p) => m.set(queryShort(p), (m.get(queryShort(p)) || 0) + 1), new Map())
  const name = (p) => (seen.get(queryShort(p)) > 1 ? `${queryShort(p)} (${p.query_id})` : queryShort(p))
  const row = (p) => h('li', { class: 'qbar', 'data-query': p.query_id }, h('span', { class: 'qbar__name' }, link('query', p.query_id, name(p))),
    h('span', { class: 'qbar__track' }, h('i', { class: 'qbar__bar qbar__bar--before', style: { width: w(p.before) } }), h('i', { class: 'qbar__bar qbar__bar--after', style: { width: w(p.after) } })),
    h('span', { class: 'qbar__value', text: words(p) }))
  const ol = (xs) => h('ol', { class: 'qbars' }, xs.map(row))
  if (list.length <= first) return ol(list)
  return [ol(list.slice(0, first)), more(`${plural(list.length - first, 'more query', 'more queries')}`, ol(list.slice(first)))]
}
const BARS_KEY = 'Grey: before, the replay without the stored tables. Colour: after, with them. Every bar is on one time scale, and each time is the query’s median.'
/** The result's parts: the queries a stored table answered, the ones still live (closed unless `openLive`). */
const resultParts = (r, { openLive = false, first = 10 } = {}) => [
  h('p', { class: 'trend-key', text: BARS_KEY }),
  // A query an earlier change's table already answered, before and with this one, is not this change's doing: folded.
  ...((fresh, already) => [h('div', { 'data-guide': 'change-bars' }, part(already.length ? `Answered by a stored table only with it (${plural(fresh.length, 'query', 'queries')})` : `Answered by a stored table (${plural(r.stored.length, 'query', 'queries')})`,
    fresh.length ? pairBars(fresh, r.max, storedWords, { first }) : missing('No query was answered by a stored table.'))),
  already.length ? h('details', { class: 'more' }, h('summary', { text: `Answered by an earlier change’s stored table, before and with it (${plural(already.length, 'query', 'queries')})` }), pairBars(already, r.max, storedWords, { first: Infinity })) : null])(r.stored.filter((p) => !p.already), r.stored.filter((p) => p.already)),
  r.lost.length ? part(`Answered live, from a stored table before (${plural(r.lost.length, 'query', 'queries')})`, pairBars(r.lost, r.max, lostWords, { first: Infinity })) : null,
  r.live.length ? h('details', { class: 'more', open: openLive }, h('summary', { text: `Still answered live (${plural(r.live.length, 'query', 'queries')}): unchanged` }), pairBars(r.live, r.max, unchangedWords, { first: Infinity })) : null]
/** The queries a confirm left out of its time comparison, and why (words.js leftOutLines): neither faster, slower
 * nor within, so the bars above do not count them. Read from the confirm's pairs (query_pairs' `candidate_status`). */
function leftOutPart(c, into) {
  if (!c.confirm_run_id) return null
  return kitQuery(Q.candidatePairs(c.candidate_id)).then((rows) => {
    const left = leftOutLines(arr(rows).filter((p) => p.candidate_run_id === c.confirm_run_id).map((p) => ({ qid: p.query_id, candidate_status: p.candidate_status })).sort((x, y) => (x.qid < y.qid ? -1 : x.qid > y.qid ? 1 : 0)))
    if (left.length) put(into, part(`Left out of the comparison (${plural(left.length, 'query', 'queries')})`, h('ul', { class: 'story' }, left.map((x) => h('li', {}, link('query', x.qid, x.qid), `: ${x.why}.`)))))
  }, () => {})
}
/** What a set of tables left slow, one line a reason, from the simulator's reason (missed_because) for each live query. */
function slowPart(c, r, opts, into) {
  const o = tablesOf(opts, c)
  if (!o || !liveNow(r).length) return
  return kitQuery(Q.optionQueries(o.key)).then((rows) => {
    const why = new Map(arr(rows).map((x) => [x.query_id, x.missed_because]))
    const reasons = slowReasons(liveNow(r), why)
    // Only the reasons the simulator stored: with none, there is nothing to say here, and the section is left out.
    const said = reasons.filter((g) => g.words)
    if (said.length) put(into, part('What it left slow, and why', h('ul', { class: 'story' }, said.map((g) => h('li', { text: slowReasonLine(g) })))))
  }, () => {})
}
/** The latency result, for the Latency page (the newest kept candidate) or one candidate's page. */
// ---- Quality: measuring and improving ----
const QUALITY_TIMELINE = 'Every measurement and change, in time order'
function qualityCards() {
  return [
    // Search first: the loop checks search first, with no answer run paid for. A record with no search check gets one line, not a card.
    { page: 'quality-search', queries: [Q.searchChecks, Q.searchRuns], only: ([rows]) => Boolean(searchCurrent(rows)), otherwise: NO_SEARCH_IN_RECORD, make: ([rows, runs]) => searchCard(searchHeadline(sortAt(rows))?.latest || searchCurrent(rows), avoidedOf(runs)) },
    { page: 'quality-questions', queries: [Q.questions], make: ([qs]) => { const c = setCounts(qs); return questionsCard(c.live, c.scorable) } },
    { page: 'quality-score', queries: [Q.qualityHistory], make: ([rows]) => { const f = firstAndLatest(sortAt(rows)); return scoreCard(arr(rows).length, f ? `${countText(f.latest.right_every)} of ${f.latest.answers}` : null) } },
    { page: 'quality-failures', queries: [Q.search, Q.candidates, Q.qualityHistory], make: ([rows, cands, qh]) => { const L = latestTries(rows, cands, qh); return L ? failuresCard(notRightWords(L.points).n, (L.sum.missed_wrong ?? 0) + (L.sum.missed_neither ?? 0), L.points.length) : failuresCard(null, null) } },
    // The quality changes are the Changes page, showing only the quality ones.
    { page: 'candidates-quality', name: 'Changes', queries: [Q.candidates], make: ([cands]) => { const l = arr(cands).filter((c) => c.kind === 'quality' && c.candidate_id); return candidatesCard(l.length, l.filter(isKept).length) } },
  ]
}
function qualityPage() {
  return [pageHead('Quality', 'How often the agent answers right.'), blocks(historyBlock('quality'), searchHistoryBlock()),
    h('h2', { class: 'cards__head', text: 'More detail' }), summaryCards(qualityCards()), blocks(needsPerson('Needs a person', ['quality', 'both'])),
    glossaryLink(), howLink(LIFE_OF_A_QUESTION, 'How it works: the life of a question')]
}
const qualityQuestionsPage = detailPage('quality-questions', 'The questions each measurement answers, where they came from, and the rules.', () => blocks(
      block({
        kicker: 'What it is measured on', span: 12, period: false, allowEmpty: true, reserve: 200, queries: () => [Q.questions, Q.setEvents, Q.setAudit, Q.searchModes],
        what: 'The questions each measurement answers, and where they came from. A question is scored once its golden is checked. Before each run, an audit checks the groups fit the set’s size.',
        headline: ([qs]) => (qs.length ? setLine(setCounts(qs)) : 'This package has no questions yet.'),
        draw: ([qs, events, audits, modes], body) => {
          if (!qs.length) return put(body, state('No question is stored for this package. A sample-logs run adds the questions people asked.'))
          const c = setCounts(qs)
          const au = auditWords(arr(audits)[0])
          put(body, fromWhere(qs),
            plainTable(c.splits, [{ label: 'Split', cell: (x) => SPLIT_NAME[x.split] }, { label: 'Questions', cell: (x) => x.n, num: true }, { label: 'Can be scored', cell: (x) => x.scorable, num: true }, { label: 'What it is for', cell: (x) => SPLIT_FOR[x.split] }]),
            c.live - c.scorable ? h('p', { class: 'lead2__say' }, `${plural(c.live - c.scorable, 'question')} cannot be scored: ${Object.entries(c.why).map(([k, n]) => `${n} ${k.toLowerCase()}`).join(', ')}. `,
              showIn(QUESTIONS, 'unusable', 'Show them'), '.') : null,
            c.repaired.length ? [h('p', { class: 'lead2__say' }, repairedLine(c.repaired.length)), more(c.repaired.length === 1 ? 'Which question' : `Which ${c.repaired.length} questions`, h('ul', { class: 'story' }, c.repaired.map((q) => h('li', {}, link('question', q.qid, questionText(q.qid))))))] : null,
            c.retired ? h('p', { class: 'lead2__say', text: `${plural(c.retired, 'more question')} ${c.retired === 1 ? 'is' : 'are'} retired: kept, and not measured.` }) : null,
            arr(events).length ? more('How the questions changed', h('ol', { class: 'timeline timeline--dated' }, events.map((e) => h('li', {}, h('span', { class: 'timeline__at', text: day(e.on_day) }),
              h('span', { class: 'timeline__label' }, (SET_EVENT[e.what] || (() => e.what))(e), e.workflow_run_id && names.run.has(e.workflow_run_id) ? [' · ', link('run', e.workflow_run_id, runName(e.workflow_run_id))] : ''), h('span', { class: 'timeline__status' }))))) : null,
            more('How the set was checked, and how search ranked', searchModeLine(arr(modes), runName) ? h('p', { class: 'lead2__say', text: searchModeLine(arr(modes), runName) }) : null,
              au ? h('p', { class: au.gaps.length ? 'missing' : 'lead2__say', text: au.result }) : h('p', { class: 'missing', text: 'No set audit is stored yet: one runs before the next quality run starts.' }),
              au?.gaps.length ? h('ul', { class: 'story' }, au.gaps.map((g) => h('li', { text: `${g.what}. Fix: ${g.fix}.` }))) : null,
              au?.skip ? h('p', { class: 'missing', text: au.skip }) : null))
        },
      }),
      block({
        kicker: 'The rules', span: 12, period: false, allowEmpty: true, reserve: 120, headline: null, queries: () => [Q.questions, Q.candidates],
        what: 'How quality is measured and when a candidate is kept, with the numbers this package uses, then the overfit note of each kept change.',
        draw: ([qs, cands], body) => {
          // Each kept quality change with the overfit note its run's end stored: the same words the run's end said.
          const kept = arr(cands).filter((c) => c.kind === 'quality' && c.candidate_id && isKept(c)).sort((x, y) => new Date(x.tried_at || x.last_event_at) - new Date(y.tried_at || y.last_event_at))
          put(body, h('ul', { class: 'story' }, qualityRules(setCounts(qs)).map((t) => h('li', { text: t }))),
            kept.length ? part(kept.length === 1 ? 'The overfit note of the kept change' : 'The overfit note of each kept change', h('p', { class: 'asked', text: OVERFIT_NOTE_WORDS }),
              h('ul', { class: 'story', 'data-overfit-notes': String(kept.length) }, kept.map((c) => h('li', {}, link('candidate', c.candidate_id, candidateName(c.candidate_id)), `: ${(overfitLine(c, questionText, heldOutIn(qs)) || 'No overfit note is stored: its run has not ended, or it ended before the note was kept.').replace(/^Overfit note: /, '')}`)))) : null)
        },
      }),
      questionsTable(),
))
const qualityScorePage = detailPage('quality-score', 'Every measurement and change in time order, and the number to quote.', () => blocks(
      block({
        kicker: 'The score over time', span: 12, period: false, allowEmpty: true, reserve: 400, queries: () => [Q.search, Q.candidates, Q.story, Q.allEdits, Q.qualityHistory],
        what: 'The headline is the Overview’s: the latest full measurement beside the one it can be compared with, each the questions right on every try. The chart shows every try on its own, with what search found for it. Each change is marked on the chart, then listed below in time order.',
        // The same sentence as the Overview and the Quality page, from the same rows.
        headline: ([, , , , qh]) => { const w = qualityHeadWords(sortAt(qh)); return w ? (w.only ? `${w.parts[0]}${w.latest}${w.parts[1]}` : `${w.parts[0]}${w.first}${w.parts[1]}${w.latest}${w.parts[2]}`) : NO_QUALITY },
        draw: ([rows, cands, story, edits, qh], body) => {
          qualityTrend(body, rows, cands, edits, sortAt(qh))
          const items = [...scoredPoints(rows).map((p) => ({ at: p.started_at, p })), ...arr(cands).filter((c) => c.kind === 'quality' && c.candidate_id).map((c) => ({ at: c.tried_at || c.last_event_at, c }))]
            .sort((x, y) => new Date(x.at) - new Date(y.at))
          if (!items.length) return
          put(body, h('p', { class: 'kicker', text: QUALITY_TIMELINE }), h('ol', { class: 'timeline timeline--dated' }, items.map(({ at, p, c }) => h('li', {}, h('span', { class: 'timeline__at', text: when(at) }),
            p ? h('span', { class: 'timeline__label' }, 'Measured ', link('measurement', p.run_id, p.label || measurementName(p.run_id)), h('span', { class: 'timeline__detail', text: ` · ${qualityNow(p) || 'not scored'}` }))
              : h('span', { class: 'timeline__label' }, 'Tried ', link('candidate', c.candidate_id, candidateName(c.candidate_id)), h('span', { class: 'timeline__detail' }, ' · ', firstThenMore(`${candidateWhy(c, candidateStory(c.candidate_id, story))}${caveatHead(c.run_caveat) ? ` ${caveatHead(c.run_caveat)}` : ''}`))),
            h('span', { class: 'timeline__status' }, c ? status(statusOf(c), candidateStatus(c)) : null)))))
        },
      }),
      block({
        kicker: 'The reported number', span: 12, period: false, allowEmpty: true, reserve: 160, queries: () => [Q.quality, Q.recent],
        what: `The number to quote, from the latest valid check of the model people use. It prefers the questions people asked in the ${RECENT_DAYS} days before the check, then the test questions, then every question, and says which. ${RULE_OF_TEN} Each rate has a 95% range: where the true rate plausibly lies. Two rates whose ranges overlap are not shown to differ.`,
        headline: ([q, rc]) => qualityWords(qualityHeadline(q, recentPoints(rc))),
        draw: ([q, rc], body) => {
          const H = qualityHeadline(q, recentPoints(rc))
          if (H.from === 'none') return put(body, state(NO_CHECK))
          const p = H.p || scoredPoints(q).at(-1)
          put(body, p ? h('div', { class: 'rates' }, checkSplits(q, p).map((x) => rate(`${SPLIT_NAME[x.split]} · ${plural(questionsOf(x), 'question')}`, x))) : null,
            H.why ? h('p', { class: 'missing', text: `Why this number: ${H.why}.` }) : null,
            p ? h('p', { class: 'lead2__say' }, 'From ', link('run', p.workflow_run_id, runName(p.workflow_run_id)), '.') : null)
        },
      }),
))
const qualityFailuresPage = detailPage('quality-failures', 'Why the latest measurement’s answers that were not right went wrong, and who owns each fix.', () => blocks(
      block({
        kicker: 'The answers that were not right', span: 12, period: false, allowEmpty: true, reserve: 160, queries: () => [Q.search, Q.candidates, Q.setAudit, Q.qualityHistory],
        what: 'Each answer the latest measurement did not get right, try by try, in up to three lists: the ones where a field was never returned, the ones where its calls returned the fields and the answer was still wrong, and the ones search had no field to return for, because the model does not define a term the question rests on. Each says what went wrong, why, when Diagnose found the cause, who fixes it, and whether the loop can. The measurement’s number is the questions right on every one of its tries. The loop never targets holdout questions.',
        headline: ([rows, cands, , qh]) => { const L = latestTries(rows, cands, qh); if (!L) return NO_QUALITY; const { n, text } = notRightWords(L.points); return n ? `The latest measurement got ${L.said}. ${n === 1 ? 'This is the answer' : `These are the ${n} answers`} it did not get right${L.points.length > 1 ? `, over its ${numberWord(L.points.length)} tries` : ''}: ${text}.` : `${L.said}: every question right.` },
        draw: ([rows, cands, audits, qh], body) => {
          const L = latestTries(rows, cands, qh)
          if (!L || L.points.every((p) => p.passed >= p.answers)) return
          const p = L.points[0]
          const noWorking = auditWords(arr(audits)[0])?.noWorking || {}
          const slot = h('div', {})
          put(body, h('p', { class: 'lead2__say' }, 'From the latest measurement, ', link('measurement', p.run_id, measurementName(p.run_id)), L.points.length > 1 ? [', and its other ', L.points.length > 2 ? 'tries' : 'try', ' (', L.points.slice(1).flatMap((x, i) => [i ? ', ' : '', link('measurement', x.run_id, `try ${i + 2}`)]), ')'] : '', '.'), slot)
          // Returned, so the block is ready only once the table is in; a failed read reaches the block's error state.
          // A try measured in parts stores its misses and issues with each part: read every part's, each miss with its
          // own part's issues.
          const ofPart = (id) => Promise.all([kitQuery(Q.misses(id)), kitQuery(Q.runIssues(id))]).then(([ms, is]) => [arr(ms), arr(is)])
          const tryOf = new Map()
          return Promise.all(L.points.flatMap((x, i) => partRunIds(x).map((id) => (tryOf.set(id, i + 1), ofPart(id).then((r) => [...r, id]))))).then((parts) => {
            const rowsOf = parts.flatMap(([ms, is, id]) => missRows([[ms, is]]).map((r) => ({ ...r, t: tryOf.get(id) })))
            if (!rowsOf.length) return put(slot, missing('The questions it missed were not stored with it.'))
            // Search missed what the answer needed, or found it and the answer was still wrong: two different fixes.
            // A question the model defines no term for had nothing to find, which is neither.
            const table = (list) => plainTable(list, [{ label: 'Question', cell: (r) => link('answer', r.a.key, r.a.question || questionText(r.a.qid)) }, ...(L.points.length > 1 ? [{ label: 'Try', cell: (r) => `${r.t} of ${L.points.length}` }] : []), { label: 'Split', cell: (r) => SPLIT_NAME[r.w.split] || r.w.split },
              { label: 'What went wrong', cell: (r) => r.w.what }, { label: 'Why', optional: true, cell: (r) => r.w.cause }, { label: 'Who owns the fix', cell: (r) => r.w.owner },
              { label: 'Can the loop act on it?', cell: (r) => (r.w.split !== 'dev' && noWorkingWords(noWorking[r.a.qid]) ? [r.w.act, ' ', link('quality', null, noWorkingWords(noWorking[r.a.qid]))] : r.w.act) }])
            put(slot, bySearchSide(rowsOf).map((g) => h('section', { class: 'part', 'data-search-side': g.key }, h('h3', { text: `${g.title} (${g.rows.length})` }), table(g.rows))))
          })
        },
      }),
      findingsBlock(),
      block({
        kicker: SEARCH_KICKER, span: 12, period: false, allowEmpty: true, reserve: 260, queries: () => [Q.search, Q.candidates, Q.qualityHistory],
        what: `${SEARCH_WHAT} ${ANSWER_SEARCH_COUNTS}`,
        // The same measurement as the list above: the latest of the model people use, all its tries added up.
        headline: ([rows, cands, qh]) => { const L = latestTries(rows, cands, qh); return L ? searchNotRightLine(L.sum, L.points.length) : NO_QUALITY },
        draw: ([rows, cands, qh], body) => { const L = latestTries(rows, cands, qh); if (!L) return put(body, state(NO_QUALITY)); put(body, searchFrom(L.points[0]), searchFigure(L.sum)) },
      }),
      tableBlock({
        kicker: NEEDED, queries: () => [Q.needEntities],
        what: 'Each source, field or view a question’s key names: how many questions need it, how often search returned it to the agent, and how many answers lacked it. What search missed most is first. A field search keeps missing usually has docs that do not say what people ask.',
        rows: ([rows]) => rows.map((r) => ({ ...r, name: r.field || r.source_name, delivered: r.delivered_share == null ? '' : pct(r.delivered_share) })),
        empty: 'No answered question has recorded what it needs yet.',
        filter: { label: 'Show', initial: 'all', none: (o) => `No question needs a ${o.label.toLowerCase().replace(/s$/, '')}.`,
          options: [{ key: 'all', label: 'All', test: () => true }, { key: 'dimension', label: 'Dimensions', test: (r) => r.kind === 'dimension' }, { key: 'measure', label: 'Measures', test: (r) => r.kind === 'measure' }, { key: 'view', label: 'Views', test: (r) => r.kind === 'view' }] },
        columns: [{ key: 'kind_label', label: 'Kind' }, { key: 'source_name', label: 'Source' }, { key: 'name', label: 'Name' }, { key: 'questions', label: 'Questions', align: 'right' }, { key: 'delivered', label: 'Search returned it', align: 'right' },
          { key: 'times_missed', label: 'Answers that lacked it', align: 'right' }],
      }),
))
// The Search page (Quality › Search): each question at the latest search check of the model in use, then every check.
const SEARCH_ITEM_COLUMNS = [{ label: 'Question', cell: (r) => link('question', r.qid, questionText(r.qid)) },
  { label: 'Search', cell: (r) => tone(cap(searchStatusOf(r.status, r.lacks).label), searchTone(r.status)) },
  // How its answers came out on the model version this check read: a status is no verdict on an answer.
  { label: 'Its answers on this model', cell: (r) => (r.answers_right ? tone(answersRightWords(r.answers_right), r.answers_right === 'every' ? 'good' : r.answers_right === 'some' ? 'watch' : 'bad') : '') },
  { label: 'Searches sent', cell: (r) => (r.error ? `The search failed: ${errorText(r.error)}` : r.searches || 'None') },
  { label: 'What came back first', cell: (r) => String(r.first_hits || '').split(', ').filter(Boolean).map(entityName).join(', ') || 'Nothing' },
  // A term a later kept change defined is no longer undefined: the row says what the check saw, and which change defined it since.
  { label: 'Why it was not found', cell: (r) => (searchFound(r.status) ? '' : r.defined_by ? ['At this check, ', searchStatusWords(r.status), '. ', link('candidate', r.defined_by, candidateName(r.defined_by)), ', kept since, defines it. No search check has run with that change.']
    : r.causes ? cap(searchCauseWords(r.causes)) : cap(searchStatusOf(r.status, r.lacks).words)) },
  { label: 'Who fixes it', cell: (r) => (searchFound(r.status) || r.defined_by ? '' : String(r.owners || '').split(',').filter(Boolean).map((o) => h('div', { text: OWNER[o] || o }))) }]
const qualitySearchPage = detailPage('quality-search', 'Each question at the latest search check: the searches the agent sent, what came back first, and why the ones not found were missed.', () => blocks(
  block({
    kicker: 'Each question at the latest search check', span: 12, period: false, allowEmpty: true, reserve: 300, queries: () => [Q.searchItems, Q.searchChecks, Q.searchRuns, Q.searchSentences, Q.searchItemsHeldOut],
    what: `A search check sends the calls the agents made in the last answer runs to search again, with no answer run paid for, and reads how each try got the fields a right answer reads. ${SEARCH_CHECK_COUNTS} A question’s status is the worst search outcome of any of its stored tries. ${SEARCH_NOT_A_LIMIT} “Its answers on this model” is how the question’s tries came out at the answer check of the same model version; it is empty when no answer run measured that version. ${searchBarLine()} ${searchLimitLine()} ${SEARCH_STALE}`,
    headline: ([, rows, , sentences]) => { const now = searchCurrent(rows); return now ? searchSentences(arr(sentences).filter((x) => x.check_run === now.run_id))[0] ?? searchCountLine(now) : null },
    draw: ([items, rows, runs, sentences, heldOut], body) => {
      const now = searchCurrent(rows)
      if (!now) return put(body, missing(NO_SEARCH_CHECK))
      // A held-out question is counted under the table, by status, and never listed (words.js heldOutSearchWords).
      const heldLine = heldOutSearchWords(arr(heldOut).filter((r) => r.run_id === now.run_id).map((r) => ({ label: searchStatusOf(r.status, r.lacks).label, questions: Number(r.questions) || 0 })))
      // Listings on their own line: each try of this check that needed a listing, or never got a field, with the
      // search that fell short just before it (search_tries -> fell_short_tries).
      const fell = h('div', { 'data-search-fell-short': now.run_id })
      kitQuery(Q.checkFellShort(now.run_id)).then((tries) => {
        const list = arr(tries)
        if (!list.length) return
        put(fell, part(`Tries that needed a listing, or never got a field (${list.length})`, [
          h('p', { class: 'lead2__say', text: 'A listing is the sign of a search failure worth fixing: the agent read a source’s whole field list because no search returned the field. Each row is one stored try, with the search that fell short just before. Open a question to see every field the server ranked for that search, and what cut the one it needed.' }),
          plainTable(list, [{ label: 'Question', cell: (r) => link('question', r.qid, questionText(r.qid)) }, { label: 'Try', cell: (r) => String(r.try_n), num: true },
            { label: 'How it got its fields', cell: (r) => tone(cap(searchStatusLabel(r.search_outcome)), searchTone(r.search_outcome)) },
            { label: 'The field', cell: (r) => String(r.search_outcome === 'listing' ? r.by_listing : r.missing || '').split(',').filter(Boolean).map(entityName).join(', ') },
            { label: 'The search that fell short', cell: (r) => (r.fell_short ? `${r.fell_short} (over ${r.fell_short_scope || 'the package'})` : 'No search was sent') },
            { label: 'What it returned', cell: (r) => String(r.fell_short_returned || '').split(', ').filter(Boolean).map(entityName).join(', ') || 'Nothing' }], { open: (r) => ['question', r.qid] })]))
      }, () => {})
      // Routes that rest on the judges: taken from a right answer, value not checked by a script. Listed so a person can look.
      const attested = h('div', { 'data-search-attested': now.run_id })
      const version = arr(sentences).find((x) => x.check_run === now.run_id)?.model_version
      // The working questions' routes are listed and the held-out ones counted. Each is asked for by itself: with
      // only held-out questions holding such a route the list is empty, and the count is still said.
      if (version) Promise.all([kitQuery(Q.attestedRoutes(version)).catch(() => []), kitQuery(Q.attestedHeldOut(version)).catch(() => [])]).then(([routes, held]) => {
        const list = arr(routes)
        const k = Number(arr(held)[0]?.questions) || 0
        if (!list.length && !k) return
        put(attested, part(`Routes ${attestedLabel()} (${list.length})`, [
          h('p', { class: 'lead2__say', text: 'The judges called the answer right, and no script could find the golden’s value in its query’s rows. So each of these routes rests on the judges. Search reads it like any other route; a person may want to look.' }),
          list.length ? plainTable(list, [{ label: 'Question', cell: (r) => link('question', r.qid, questionText(r.qid)) }, { label: 'Source', cell: (r) => r.source },
            { label: 'Fields its final query read', cell: (r) => { try { return JSON.parse(r.fields_json || '[]').join(', ') } catch { return r.fields_json } } },
            { label: 'From the answer run', cell: (r) => r.origin_from || '' }], { open: (r) => ['question', r.qid] }) : null,
          k ? h('p', { class: 'asked', 'data-attested-held-out': String(k), text: heldOutRoutesRestWords(k, list.length) }) : null]))
      }, () => {})
      put(body, searchSentences(arr(sentences).filter((x) => x.check_run === now.run_id)).slice(1).map((t) => h('p', { class: 'lead2__say', 'data-search-sentence': now.run_id, text: t })),
        h('p', { class: 'lead2__say', text: searchCountLine(now) }), h('p', { class: 'lead2__say', text: SEARCH_NOT_A_LIMIT }), h('p', { class: 'lead2__say' }, `From the search check of ${when(now.started_at)}, `, isTrue(now.is_base) ? 'on the model before any change' : ['with ', link('candidate', now.candidate_id, candidateName(now.candidate_id))], ', in ', link('run', now.workflow_run_id, runName(now.workflow_run_id)), '.'),
        h('p', { class: 'lead2__say', text: avoidedLine(avoidedOf(runs)) }),
        fell, attested, plainTable(arr(items).filter((r) => !isHeldOut(r.qid)), SEARCH_ITEM_COLUMNS, { open: (r) => ['question', r.qid] }),
        heldLine ? h('p', { class: 'asked', 'data-search-held-out': now.run_id, text: heldLine }) : null,
        more('What each word means', h('ul', { class: 'story' }, [...['first_search', 'later_search', 'listing', 'never'].map((x) => searchStatusOf(x)), searchStatusOf('no_route', 'definition'), searchStatusOf('no_route', 'data'), searchStatusOf('undecided')]
          .map((x) => h('li', {}, h('strong', { text: cap(x.label) }), `: ${x.words}.`)),
        h('li', {}, h('strong', { text: 'A question the data does not cover in full' }), ': it asks about a period or a place the data holds no rows for. The fields it needs exist, so it has a status like any other question, and a right answer says what the data holds.'))))
    },
  }),
  block({
    kicker: 'Every search check', span: 12, period: false, allowEmpty: true, reserve: 160, headline: null, queries: () => [Q.searchChecks, Q.candidates],
    what: 'Each search check, oldest first: of the model before any change, or with a change, and what the search rule decided. A change dropped here cost no answer run. A check made before a change’s answer check decides nothing: the row says what became of the change.',
    draw: ([rows, cands], body) => {
      if (!arr(rows).length) return hide(body)
      // The search phase ended early, with search findings open: the reason stored on the change that went past the gate.
      const ended = searchEndedBy(cands)
      put(body, ...ended.map((c) => h('p', { class: 'lead2__say' }, 'The search phase was ended early, at ', link('candidate', c.candidate_id, candidateName(c.candidate_id)), `: ${gateWords(c.gates)}. The reason given: ${withoutMoney(c.why)}`)))
      put(body, plainTable(sortAt(rows), [{ label: 'When', cell: (r) => when(r.started_at) }, { label: 'What it measured', cell: (r) => (isTrue(r.is_base) ? searchWhat(r) : link('candidate', r.candidate_id, candidateName(r.candidate_id))) },
        { label: 'Found by the first search on every try', cell: (r) => `${r.working_found} of ${r.working_items}`, num: true }, { label: 'Ranked by', cell: (r) => rankedWords(r.ranked_by) }, { label: 'Result', cell: searchResult },
        { label: 'Why', cell: (r) => replacedWords(r) || (r.result && r.result !== 'kept' && reasonWords(r.reason_code) ? cap(reasonWords(r.reason_code)) : '') }]))
    },
  }),
))

// ---- Latency: measuring and improving ----
// What the database did for a replay: its time, and its bytes when the database reported them.
const bytesSentence = (t) => (t.bytes_recorded ? `The database read ${bytes(t.bytes_weighted)} for a day of the workload.` : '')
// A share of the time, as a bar and a percent: the one column every latency table uses. The bar runs from 0 to
// `part` on a track that ends at `max`; `after`, when given, is a second bar under it on the same scale.
const shareCell = (part, max, share, after = null) => (share == null ? '' : h('span', { class: 'withbar' },
  after == null ? bar(0, part, max) : h('span', { class: 'barpair' }, bar(0, part, max, 'bar--before'), bar(0, after, max)), share < 0.005 ? 'under 1%' : pct(share)))
// Only the builds of a candidate's confirm replay, when it recorded any; else every build of it.
const confirmBuilds = (builds, c) => { const own = arr(builds).filter((b) => b.run_id === c?.confirm_run_id); return own.length ? own : arr(builds) }
function latencyCards() {
  return [
    { page: 'latency-workload', queries: [Q.latestTimings, Q.options, Q.candidates], make: ([rows, opts, cands]) => {
      const o = tablesOf(opts, leadLatency(cands)) || proposedOptions(arr(opts))[0]
      const say = (optimized) => workloadCard(arr(rows).length, total(rows, 'times_run'), optimized)
      return o?.run_id ? kitQuery(Q.timings(o.run_id)).then((t) => say(arr(t).length ? total(t, 'times_run') : null), () => say(null)) : say(null)
    } },
    // The first and the latest replay, the same two the page's headline compares.
    { page: 'latency-replays', queries: [Q.latencyHistory], make: ([rows]) => { const f = firstAndLatest(sortAt(rows)); return replaysCard(f?.first || null, f && f.n > 1 ? f.latest : null) } },
    // The forecast and the measurement of the number the set was chosen on (the slowest 5%, or the typical query).
    { page: 'latency-options', queries: [Q.options, Q.candidates], make: ([opts, cands]) => {
      const c = leadLatency(cands) || newestOf(cands, 'latency')
      const o = tablesOf(opts, c)
      const k = /p50/.test(c?.predicted_metric || '') ? 'p50' : 'p95'
      // With no change's set to show, the newest simulation's sets still count: a run may have stopped before it chose.
      const sim = o || proposedOptions(arr(opts))[0]
      return optionsCard(o, sim ? arr(opts).filter((x) => x.simulation_id === sim.simulation_id && x.option !== 'baseline').length : 0, c ? secsChange(c[`baseline_${k}_ms`], c[`confirm_${k}_ms`]) : null, k, c ? changeShort(candidateName(c.candidate_id)) : null)
    } },
    { page: 'latency-tables', queries: [Q.candidates], make: ([cands]) => { const c = leadLatency(cands); return c ? kitQuery(Q.builtTables(c.candidate_id)).then((b) => tablesCard(confirmBuilds(b, c))) : tablesCard([]) } },
    { page: 'latency-queries', queries: [Q.candidates, Q.allPairs, Q.tabled, Q.timingTags], make: ([cands, pairs, tabled, tags]) => queriesCard(resultOf(leadLatency(cands), pairs, tabled, tags)) },
    { page: 'latency-slow', queries: [Q.candidates, Q.allPairs, Q.tabled, Q.timingTags, Q.options], make: ([cands, pairs, tabled, tags, opts]) => {
      const c = leadLatency(cands)
      const r = resultOf(c, pairs, tabled, tags)
      const o = tablesOf(opts, c)
      if (!r || !o) return slowCard(r, [])
      return kitQuery(Q.optionQueries(o.key)).then((rows) => slowCard(r, slowReasons(liveNow(r), new Map(arr(rows).map((x) => [x.query_id, x.missed_because])))))
    } },
  ]
}
function latencyPage() {
  return [pageHead('Latency', 'How fast the queries people run come back.'), blocks(historyBlock('latency')),
    h('h2', { class: 'cards__head', text: 'More detail' }), summaryCards(latencyCards()), blocks(needsPerson('Needs a person', ['latency', 'both'])),
    glossaryLink(), howLink(LIFE_OF_A_TABLE, 'How it works: the life of a stored table')]
}
// The workload, query by query: where the day's time goes (runs × typical time), largest first, with the same query
// after the newest stored tables on the same bar when there is one.
function workloadTable() {
  return block({
    kicker: 'The queries people run', span: 12, period: false, allowEmpty: true, reserve: 300, queries: () => [Q.trafficQueries, Q.candidates, Q.allPairs],
    what: 'Each query of the workload, the one that takes the most of the day’s time first. Total time is its typical time times its runs a day, and its share is that total out of every query’s. When stored tables were kept, built and checked, the coloured bar is the same query with them, on the same scale. Open a query for its full text and its time in every replay.',
    headline: ([rows]) => topShareLine(timeShares(rows)) || null,
    draw: ([rows, cands, pairs], body) => {
      const list = timeShares(rows)
      if (!list.length) return hide(body)
      const after = new Map(confirmPairs(pairs, leadLatency(cands)).filter((p) => p.candidate_ms != null).map((p) => [p.query_id, Number(p.candidate_ms) * Number(p.times_run ?? 1)]))
      const max = Math.max(...list.map((r) => r.total_ms), ...after.values(), 1e-9)
      const totalText = (r) => (after.has(r.query_id) ? `${secs(r.total_ms)} → ${secs(after.get(r.query_id))}` : secs(r.total_ms))
      put(body, after.size ? h('p', { class: 'trend-key', text: 'Grey: the day’s time before. Colour: with the newest stored tables that were kept, built and checked. One scale for every bar.' }) : null,
        plainTable(list, [{ label: 'View, or the query’s fields', cell: (r) => link('query', r.query_id, queryShort(r)) }, { label: 'Source', cell: (r) => r.source_name },
          { label: 'Runs a day', cell: (r) => r.times_run ?? '', num: true }, { label: 'Typical time', cell: (r) => secs(r.median_ms) ?? '', num: true },
          { label: after.size ? 'Total time a day, before → after' : 'Total time a day', cell: totalText, num: true },
          { label: 'Share of the time', cell: (r) => shareCell(r.total_ms, max, r.share, after.has(r.query_id) ? after.get(r.query_id) : null) },
          { label: 'Answered from', cell: answeredBy }], { limit: 10, rest: moreShareLine }))
    },
  })
}
// What the newest kept stored tables built, table by table.
function tablesBuiltBlock() {
  return block({
    kicker: 'What was built', span: 12, period: false, allowEmpty: true, reserve: 200, queries: () => [Q.candidates, Q.allEdits],
    what: 'Each table built for the newest set of stored tables that was kept, built and checked: what it holds, its size, its build time, and the queries answered from it.',
    headline: ([cands]) => { const c = leadLatency(cands); return c ? `Built for ${c.title || candidateName(c.candidate_id)}.` : 'No stored tables have been built yet.' },
    draw: ([cands, edits], body) => {
      const c = leadLatency(cands)
      if (!c) return put(body, state('No stored tables have been built yet. An improve-latency run builds them once a person publishes its candidate.'))
      return kitQuery(Q.builtTables(c.candidate_id)).then((b) => put(body, builtPart(confirmBuilds(b, c), editOf(edits, c))), () => put(body, missing('Its built tables could not be read.')))
    },
  })
}
// Every query of the newest kept stored tables, before and after: nothing folded.
function everyQueryBlock() {
  return block({
    kicker: 'Every query, before and after', span: 12, period: false, allowEmpty: true, reserve: 400, queries: () => [Q.candidates, Q.allPairs, Q.tabled, Q.timingTags],
    what: 'Each workload query’s median in the baseline replay and in the After replay, built and replayed with the newest stored tables. A query a stored table answered is faster; every other query still runs live, and is unchanged.',
    headline: ([cands, pairs, tabled, tags]) => { const r = resultOf(leadLatency(cands), pairs, tabled, tags); return r ? `${r.stored.length} faster, from a stored table; ${r.live.length} unchanged, still live${r.lost.length ? `; ${r.lost.length} live now, from a stored table before` : ''}.` : NO_PAIR },
    draw: ([cands, pairs, tabled, tags], body) => { const r = resultOf(leadLatency(cands), pairs, tabled, tags); put(body, r ? resultParts(r, { openLive: true, first: Infinity }) : state(NO_PAIR)) },
  })
}
// What the newest stored tables left slow: one line a reason, then the queries still over a second.
function leftSlowBlock() {
  return block({
    kicker: 'What it left slow, and why', span: 12, period: false, allowEmpty: true, reserve: 220, queries: () => [Q.candidates, Q.allPairs, Q.tabled, Q.timingTags, Q.options],
    what: 'The queries no stored table answers, grouped by the reason the simulator stored for each. A reason is one plain line; the slowest of its queries are listed under it. Queries the simulator stored no reason for are listed together, with no reason.',
    headline: null,
    draw: ([cands, pairs, tabled, tags, opts], body) => {
      const c = leadLatency(cands)
      const r = resultOf(c, pairs, tabled, tags)
      const o = tablesOf(opts, c)
      if (!r || !o) return put(body, state(NO_PAIR))
      return kitQuery(Q.optionQueries(o.key)).then((rows) => {
        const reasons = slowReasons(liveNow(r), new Map(arr(rows).map((x) => [x.query_id, x.missed_because])))
        if (!reasons.length) return put(body, state('Every query is answered from a stored table.'))
        const byId = new Map(liveNow(r).map((p) => [p.query_id, p]))
        // A query that lost its stored table keeps its real change; one live before and after reads unchanged.
        const words = (p) => (r.lost.includes(p) ? lostWords(p) : unchangedWords(p))
        put(body, reasons.map((g) => part(cap(plural(g.n, 'query', 'queries')), h('p', { class: 'text text--prose', text: g.words || STILL_LIVE }),
          pairBars(g.queries.map((q) => byId.get(q)).sort((x, y) => y.before - x.before), r.max, words, { first: 5 }))))
      }, () => put(body, missing('The simulation’s reasons could not be read.')))
    },
  })
}
const latencyWorkloadPage = detailPage('latency-workload', 'The queries people ran, which every replay times, and where their time goes.', () => blocks(
      block({
        kicker: 'What it is measured on', span: 12, period: false, allowEmpty: true, reserve: 160, queries: () => [Q.latestTimings, Q.trafficSources, Q.windows],
        what: 'The workload each replay times: the queries the server’s log held, or a workload a person wrote, each with how often it runs. A replay runs each one cold, so no cached result makes it look fast.',
        headline: ([rows]) => workloadLine({ queries: arr(rows).length, runs: total(rows, 'times_run') }) || NO_TRAFFIC,
        draw: ([rows, src, win], body) => {
          if (!arr(rows).length) return put(body, state(NO_TRAFFIC))
          const asks = total(win, 'asks')
          put(body, h('ul', { class: 'rows' }, src.map((r) => h('li', {}, r.source_name, h('span', { text: `${plural(r.queries, 'query', 'queries')}, ${plural(r.runs, 'run')}` })))),
            asks ? h('p', { class: 'lead2__say', text: `The logs also held ${plural(asks, 'question')} people asked. Quality is measured on questions like these.` }) : null)
        },
      }),
      workloadTable(),
      tableBlock({
        kicker: 'What people asked', queries: () => [Q.mostAsked], open: { entity: 'question', key: 'qid' }, hideEmpty: true,
        what: 'The stored questions people asked, from the logs, the most asked first, with how often the agent answered each right.',
        rows: ([rows]) => rows.map((q) => ({ ...q, right: q.answers_scored ? `${q.answers_right} of ${q.answers_scored}` : 'Never scored', last: q.last_seen ? day(q.last_seen) : '' })),
        columns: [{ key: 'qid', label: 'Question', format: questionText }, { key: 'asks', label: 'Asks', align: 'right' }, { key: 'users', label: 'People', align: 'right' }, { key: 'last', label: 'Last asked' }, { key: 'right', label: 'Right, of scored answers' }],
      }),
      tableBlock({
        kicker: 'Each read of the logs', queries: () => [Q.windows], hideEmpty: true, open: { entity: 'run', key: 'workflow_run_id' },
        what: `Each time a run read the logs for questions, newest first: how many asks it read, how many different questions they were, and the new ones it added. A question counts as recently asked when it was asked in the ${RECENT_DAYS} days before a check.`,
        rows: ([rows]) => rows.map((w) => ({ ...w, window: `${day(w.window_start)} to ${day(w.window_end)}`, covered: w.asks ? `${of(w.asks_covered_by_set, w.asks)} (${pct(w.share_covered_by_set ?? 0)})` : '' })),
        columns: [{ key: 'window', label: 'Dates read' }, { key: 'asks', label: 'Asks', align: 'right' }, { key: 'question_groups', label: 'Different questions', align: 'right' },
          { key: 'covered', label: 'Asks already in the list' }, { key: 'sampled', label: 'New questions added', align: 'right' }, { key: 'workflow_run_id', label: 'Run', format: runName }],
      }),
))
const latencyReplaysPage = detailPage('latency-replays', 'Each replay of the workload: before a change, and with its stored tables built.', () => blocks(
      block({
        kicker: 'Before and with the tables of a change', span: 12, period: false, allowEmpty: true, reserve: 420, queries: () => [Q.latency, Q.candidates, Q.allPairs],
        what: 'The workload’s queries without a change’s tables and then with them. A query run ten times counts ten times.',
        headline: ([rows, cands]) => latencyLead(rows, cands) || NO_REPLAY,
        draw: ([rows, cands, pairs], body) => {
          pairChart(body, cands, pairs, rows)
          const reps = arr(rows)
          const t = reps.filter(usable).at(-1)
          if (t) {
            const known = bytesKnown(reps.filter(usable).map((m) => (m.bytes_recorded ? m.bytes_weighted : null)))
            put(body, part('What it costs the database', facts([['Database time, one run of each query', span(t.total_ms)], ['Bytes read a day', known === 'none' ? null : bytes(t.bytes_weighted) ?? '–']]),
              known === 'none' ? h('p', { class: 'missing', text: noBytesNote() }) : known === 'some' ? h('p', { class: 'missing', text: SOME_BYTES_NOTE }) : null))
          }
          const items = [...reps.map((m) => ({ at: m.started_at, m })), ...arr(cands).filter((c) => c.kind === 'latency' && c.candidate_id).map((c) => ({ at: c.last_event_at, c }))].sort((x, y) => new Date(x.at) - new Date(y.at))
          if (!items.length) return
          put(body, h('p', { class: 'kicker', text: 'Every replay and candidate' }), h('ol', { class: 'timeline timeline--dated' }, items.map(({ at, m, c }) => h('li', {}, h('span', { class: 'timeline__at', text: when(at) }),
            m ? h('span', { class: 'timeline__label' }, 'Replayed ', link('measurement', m.run_id, m.label || measurementName(m.run_id)), h('span', { class: 'timeline__detail', text: ` · ${usable(m) ? latencyNow(m) : notMeasured(m)}` }))
              : h('span', { class: 'timeline__label' }, 'Tried ', link('candidate', c.candidate_id, candidateName(c.candidate_id)), h('span', { class: 'timeline__detail', text: ` · ${candidateWhy(c, {}) || cap(c.status_label)}` })),
            h('span', { class: 'timeline__status' }, c ? status(statusOf(c), candidateStatus(c)) : null)))))
        },
      }),
))
const latencyOptionsPage = detailPage('latency-options', 'The sets of stored tables the simulator scored, the one it chose, and its forecast against what was measured.', () => blocks(
      block({
        kicker: 'The changes: forecast and measured', span: 12, period: false, allowEmpty: true, reserve: 160, queries: () => [Q.candidates, Q.options, Q.allPairs],
        what: 'Each set of tables an improve-latency run wrote. Forecast is what the simulator predicted for the whole workload. Measured is a replay once a person published the tables. Open a candidate for how the forecast was made and the other sets of tables it was chosen over.',
        headline: ([cands]) => { const n = arr(cands).filter((c) => c.kind === 'latency' && c.candidate_id).length; return n ? `${plural(n, 'set of tables', 'sets of tables')} tried.` : 'No set of tables tried yet.' },
        draw: ([cands, opts, pairs], body) => {
          const mine = arr(cands).filter((c) => c.kind === 'latency' && c.candidate_id)
          // A refused change names the queries it was refused for, from its latest confirm replay.
          const refused = (c) => (droppedAnswers(c) ? refusalLines(arr(pairs).filter((p) => p.candidate_id === c.candidate_id && (!c.confirm_run_id || p.candidate_run_id === c.confirm_run_id))) : [])
          if (!mine.length) return put(body, state('No candidate has been tried yet. An improve-latency run simulates sets of tables, then proposes one.'))
          const forecast = (c) => { const o = tablesOf(opts, c); return o ? forecastWords(o) : c.effect_kind === 'predicted' ? effectText(c) : '' }
          const measured = (c) => (c.effect_kind === 'measured' ? `${cap(effectText(c))}. ${baselineLine(c.baseline_basis)}` : c.status === 'predicted' ? 'Not yet: a person publishes it first' : '')
          put(body, plainTable(mine, [{ label: 'Change', cell: (c) => c.title || c.candidate_id }, { label: 'Status', cell: (c) => [status(statusOf(c), candidateStatus(c)), refusedShort(refused(c).length) ? h('p', { class: 'text text--prose', text: refusedShort(refused(c).length) }) : null] }, { label: 'Forecast', cell: forecast }, { label: 'Measured', cell: measured }], { open: (c) => ['candidate', c.candidate_id] }))
        },
      }),
      block({
        kicker: 'The newest simulation: every set it scored', span: 12, period: false, allowEmpty: true, reserve: 260, queries: () => [Q.options],
        what: `${OPTION_WHAT} A set is listed as soon as a run stores it, whether or not a change wrote one.`,
        headline: ([opts]) => { const n = newestOptions(opts).filter((o) => o.option !== 'baseline').length; return n ? `${plural(n, 'set of tables', 'sets of tables')} simulated.` : 'No set of tables has been simulated yet.' },
        draw: ([opts], body) => {
          const list = newestOptions(opts)
          const run = arr(opts).filter((o) => isTrue(o.hand_written) && o.workflow_run_id === list[0]?.workflow_run_id && !list.includes(o))
          const hand = run.filter((o) => o.simulation_id === run[0].simulation_id && o.kind && o.kind !== 'none')
          if (!list.length) return hide(body)
          put(body, h('p', { class: 'lead2__say' }, 'Simulated in ', link('run', list[0].workflow_run_id, runName(list[0].workflow_run_id)), '.'), optionsTable(list),
            hand.length ? part('With a source a person would write', optionsTable(hand)) : null)
        },
      }),
      block({
        kicker: 'Targets by source', span: 12, period: false, allowEmpty: true, reserve: 260, queries: () => [Q.domains, Q.domainOptions],
        what: 'Each source the package publishes has two targets: how old its data may be, and a time its slowest 5% of runs must stay under. This is each source against those targets with the tables the newest simulation chose. A report’s load time is an estimate: its tiles load a few at a time.',
        headline: ([all]) => {
          const rows = newestSimulation(all)
          if (!rows.length) return 'No simulation has checked the sources against their targets yet.'
          const met = rows.filter((r) => isTrue(r.meets)).length
          return ['Each source has two targets: how old its data may be, and how slow its slowest 5% of runs may be. ', b(`${met} of ${plural(rows.length, 'source')} meet both`), isTrue(rows[0].closest) ? '. No set of tables meets every target, so the one that misses by least was chosen.' : '.']
        },
        draw: ([chosen, every], body) => {
          const rows = newestSimulation(chosen), all = newestSimulation(every)
          if (!rows.length) return put(body, state('No simulation has checked the sources against their targets yet. An improve-latency run does, before it proposes tables.'))
          const known = bytesKnown(rows.map((r) => r.warehouse_bytes_per_day))
          put(body,
            plainTable(rows, [{ label: 'Source', cell: (r) => r.domain }, { label: 'Meets its targets?', cell: meetsWords }, { label: 'Data age: allowed, then with these tables', cell: freshWords },
              { label: 'Slowest 5% of runs, against its target', cell: tailWords }, { label: 'Slowest report', cell: reportWords }, { label: 'Table builds a day', cell: (r) => (r.build_ms_per_day ? span(r.build_ms_per_day) : 'None') },
              known === 'none' ? null : { label: 'Bytes read a day', cell: (r) => bytesCell(r.warehouse_bytes_per_day) }, { label: 'Answered from', cell: (r) => (r.serving === 'warehouse' || !r.serving ? cap(servedFromWords(null)) : r.serving === 'either' ? 'The warehouse or the lake' : r.serving) }, { label: 'Measured after the build', optional: true, cell: measuredWords }]),
            known === 'some' ? h('p', { class: 'missing', text: SOME_BYTES_NOTE }) : null,
            arr(all).length ? more('Every set of tables the simulator scored, by source', plainTable(all, [{ label: 'Source', cell: (r) => r.domain }, { label: 'Tables', cell: (r) => (isTrue(r.chosen) ? [r.candidate_id ? `${shortChange(r.candidate_id)}’s tables` : r.option, ' ', tone('chosen', 'good')] : h('span', { title: r.option, text: optionWords(r.option) })) },
              { label: 'Slowest 5%', cell: (r) => secs(r.p95_ms) ?? '', num: true }, { label: 'Report load (estimate)', cell: (r) => secs(r.report_load_ms) ?? '', num: true }, { label: 'Refreshed', cell: (r) => (r.staleness_hours == null ? 'Never: answered live' : `Every ${r.staleness_hours} hours`) },
              { label: 'Meets its targets?', cell: meetsWords }], { limit: 40 })) : null)
        },
      }),
      block({
        kicker: 'The rules', span: 12, period: false, allowEmpty: true, reserve: 160, headline: null, queries: () => [Q.options, Q.domains, Q.candidates],
        what: 'What a candidate must do to be kept, with the values the newest simulation and the newest replay of a change used.',
        // The noise allowance is the newest latency candidate's replay's, as record.py stored it (the defaults before).
        draw: ([opts, doms, cands], body) => put(body, h('ul', { class: 'story' }, latencyRules(proposedOptions(arr(opts))[0], doms, arr(cands).find((c) => c.kind === 'latency' && c.latency_band != null)).map((t) => h('li', { text: t })))),
      }),
      latencyChangeCards(),
))
const latencyTablesPage = detailPage('latency-tables', 'The tables built for the most recent change that was kept, built and checked.', () => blocks(tablesBuiltBlock()))
const latencyQueriesPage = detailPage('latency-queries', 'Each query before and after the newest stored tables, and where the time goes in the newest replay.', () => blocks(everyQueryBlock(),
      queryTimes(LATEST),
))
const latencySlowPage = detailPage('latency-slow', 'What the newest stored tables left slow, and why no table answers it.', () => blocks(leftSlowBlock()))
/** Each detail page's renderer, by its route (words.js DETAIL_PAGES). */
const DETAIL_RENDER = { 'quality-questions': qualityQuestionsPage, 'quality-score': qualityScorePage, 'quality-failures': qualityFailuresPage, 'quality-search': qualitySearchPage,
  'latency-workload': latencyWorkloadPage, 'latency-replays': latencyReplaysPage, 'latency-options': latencyOptionsPage, 'latency-tables': latencyTablesPage, 'latency-queries': latencyQueriesPage, 'latency-slow': latencySlowPage }

// ---- How it works: the life of a question, and the life of a stored table ----
// Each is one screen: the case a guide follows (guide.js picks it from the rows), before and after side by side, with
// the one change between them, and a button that starts the guide. The steps are the same for every package; the
// example is this package's own.
const LIFE_OF_A_QUESTION = 'life-of-a-question'
const LIFE_OF_A_TABLE = 'life-of-a-stored-table'
const howLink = (page, text) => h('p', { class: 'built' }, link(page, null, text))

// ---- The guided walk-throughs (guide.js): what each follows, read from the rows once, when first offered ----
// Each guide's example is read on its own, once: a page that shows one loop's example (Life of a question, Life of a
// stored table) asks only for that loop's rows, and never waits on the other loop's. The choice of the example is
// guide.js's (pickQuestion, pickSlowQuery), the same for the page and for the guide that walks it.
const planAsked = {}
function planOf(which) {
  if (planAsked[which]) return planAsked[which]
  const markers = kitQuery(Q.keptChanges).then(arr)
  planAsked[which] = (which === 'quality'
    ? Promise.all([kitQuery(Q.qualityHistory), markers]).then(([qh, ms]) => qualityPlan(sortAt(qh), ms))
    : Promise.all([kitQuery(Q.latencyHistory), markers, kitQuery(Q.allPairs)]).then(([lh, ms, pairs]) => latencyPlan(sortAt(lh), ms, arr(pairs)))).catch(() => null)
  return planAsked[which]
}
/** Both guides' plans, for the places that offer either: { quality, latency }, each null when the rows cannot support it. */
const guidePlans = () => Promise.all([planOf('quality'), planOf('latency')]).then(([quality, latency]) => ({ quality, latency }))
async function qualityPlan(points, markers) {
  const pair = comparedPair(points)
  if (!pair?.before) return null
  const f = { first: pair.before, latest: pair.latest }
  const kept = markers.filter((m) => m.kind === 'quality')
  // Every try of the latest measurement and of the one it is compared with, each kept change's evidence (which questions it aimed
  // at) and its edit (what it added): what guide.js needs to pick a question the loop itself would call fixed.
  const firstRuns = measurementTries(f.first), latestRuns = measurementTries(f.latest)
  const [ft, lt, ev, eds] = await Promise.all([Promise.all(firstRuns.map((id) => kitQuery(Q.answers(id)))), Promise.all(latestRuns.map((id) => kitQuery(Q.answers(id)))),
    Promise.all(kept.map((m) => kitQuery(Q.evidence(m.candidate_id)))), Promise.all(kept.map((m) => kitQuery(Q.candidateEdits(m.candidate_id))))])
  const evidence = kept.flatMap((m, i) => arr(ev[i]).map((e) => ({ ...e, candidate_id: m.candidate_id })))
  const edits = kept.map((m, i) => ({ ...(arr(eds[i])[0] || {}), candidate_id: m.candidate_id }))
  const pick = pickQuestion({ first: f.first, latest: f.latest, firstAnswers: ft[0], latestAnswers: lt[0], firstTries: ft, latestTries: lt, evidence, markers, edits })
  if (!pick) return null
  const [needs, lateNeeds, [early], [late], revs, routes] = await Promise.all([kitQuery(Q.needs(pick.firstKey)), kitQuery(Q.needs(pick.latestKey)), kitQuery(Q.answer(pick.firstKey)), kitQuery(Q.answer(pick.latestKey)),
    kitQuery(Q.keyHistory(pick.qid)), pick.nothing ? kitQuery(Q.routes(pick.firstKey)) : []])
  const edit = edits.find((e) => e.candidate_id === pick.candidateId && e.diff) || null
  // The right answer the latest answer was scored against.
  const right = arr(revs).find((r) => String(r.revision) === String(late?.golden_revision)) || arr(revs)[0] || null
  // The terms the model did not define for the first answer, each once (its routes' missing_json).
  const lacks = [...new Set(arr(routes).flatMap((r) => arr(parse(r.missing_json)).map((m) => (typeof m === 'string' ? m : m?.term)).filter(Boolean)))]
  const p = { ...pick, right, first: f.first, latest: f.latest, missed: missedField(needs), lacks, early, late, needs: arr(needs), lateNeeds: arr(lateNeeds), edit }
  return { title: GUIDES.quality.title, steps: qualitySteps(p), pick: p }
}
async function latencyPlan(points, markers, pairs) {
  const f = firstAndLatest(points)
  if (!f || f.n < 2) return null
  const [ft, lt] = await Promise.all([kitQuery(Q.timings(firstMeasurement(points).opens)), kitQuery(Q.timings(latestMeasurement(points).opens))])
  const pick = pickSlowQuery({ first: f.first, latest: f.latest, firstTimings: ft, latestTimings: lt, pairs, markers })
  if (!pick) return null
  const [edits, builds] = await Promise.all([kitQuery(Q.candidateEdits(pick.candidateId)), kitQuery(Q.builtTables(pick.candidateId))])
  const own = arr(builds).filter((x) => x.run_id === pick.candidateRunId)
  const edit = arr(edits)[0] || null
  const q = { ...pick, first: f.first, latest: f.latest, annotation: annotationFor(edit?.diff, own.length ? own : builds, pick.queryId), same: allSameRows(pairs, pick.candidateId, pick.candidateRunId), edit }
  return { title: GUIDES.latency.title, steps: latencySteps(q), pick: q }
}
/** The page a step is on, in words, for the bubble that waits while another page is open. */
function guidePageName([page, id]) {
  if (page === 'overview') return 'the Overview'
  if (page === 'measurement') return `the measurement “${measurementTitleOf(id)}”`
  if (page === 'answer') return `the answer to “${answerName(id)}”`
  if (page === 'candidate') return candidateName(id).split(':')[0]
  if (page === 'query') return 'the query’s page'
  return pageTitle([page, id])
}
const guide = createGuide({ open: (page, id = null) => store.open(page, id), here: () => [store.state?.page, store.state?.id ?? null], pageName: guidePageName }, guidePlans)
/** "Show me around" in the masthead, once the kit has drawn it. */
function mountGuide() {
  const row = document.querySelector('.mast__row')
  if (!row) return requestAnimationFrame(mountGuide)
  if (!row.querySelector('.guide-navwrap')) row.querySelector('.mast__nav')?.after(navButton(guide))
  guide.resume()
}

// The lines of a change's diff a guide rings, as they read in the diff, the rest of the hunk left out.
function diffExcerpt(edit, at) {
  const f = at && diffFiles(edit?.diff).find((x) => x.path === at.file)
  if (!f) return null
  return h('pre', { class: 'diff__body life2__diff' }, f.lines.slice(at.from, at.to + 1).map((l) => h('span', { class: `diff__line diff__line--${l.kind}`, text: diffText(l) })))
}
// An answer's first paragraph, its markdown bold marks taken out: the page shows it as text.
// Text with names between backticks shown as code (and so never taken for a glossary word).
const withCode = (t) => String(t).split('`').map((x, i) => (i % 2 ? h('code', { text: x }) : x))
const firstPara = (text) => String(text ?? '').trim().split(/\n\s*\n/)[0].replace(/\*\*/g, '')
const walkButton = (which) => h('button', { type: 'button', class: 'how__go life2__walk', text: 'Walk me through it →', onclick: () => guide.start(which) })
/** One side of the comparison: a heading, then a row per label. */
const lifeSide = (kind, title, sub, rows) => h('section', { class: `life2__side life2__side--${kind}` }, h('h3', { class: 'life2__when' }, title, h('span', { class: 'life2__sub', text: sub })),
  rows.filter(Boolean).map(([label, ...kids]) => h('div', { class: 'life2__row' }, h('p', { class: 'life2__label', text: label }), kids)))
const neededList = (needs) => (needs.length ? h('ul', { class: 'life2__needs' }, needs.map((n) => {
  const [kind, source, ...rest] = String(n.need).split('|')[0].trim().split(':')
  const ok = n.found === true || n.found === 'true'
  return h('li', {}, tone(ok ? '✓ ' : '✗ ', ok ? 'good' : 'bad'), h('code', { text: rest.join(':') || source }), ` ${kind} on ${source}${!ok ? ': not returned' : n.delivery === 'in_docs' ? ': not returned as a field, named in a source’s description' : ''}`)
})) : missing('Not recorded.'))

function questionLifePage() {
  const body = h('div', { class: 'life2' }, state('Finding an example in this record…'))
  // The names too: the change is shown by its name, never by its id (paid run 7's page showed the id).
  Promise.all([planOf('quality'), whenNamed()]).then(([plan]) => {
    const p = plan?.pick
    if (!p) return body.replaceChildren(missing('This record has no question that was wrong at the measurement before the latest and right at the latest after a kept change, on the same questions and goldens, so there is no example yet. The steps are the same for every question.'))
    const side = (kind, a, needs, m) => lifeSide(kind, kind === 'before' ? 'Before' : 'After', ` · ${measurementTitle(names.measurement.get(measurementTries(m)[0])?.label) || m.state_label}, ${when(m.started_at)}`, [
      ['What search returned', neededList(needs)],
      ['The agent’s query', a?.final_query ? h('pre', { class: 'text life2__code', text: a.final_query }) : missing('Not recorded.')],
      ['The answer', a?.answer_text ? h('p', { class: 'life2__answer' }, mdRuns(firstPara(a.answer_text))) : missing('Not recorded.')],
      ['The verdict', h('p', {}, b2(cap(verdictWords(a || {}))), '. ', link('answer', kind === 'before' ? p.firstKey : p.latestKey, 'Open this answer'))]])
    body.replaceChildren(
      h('p', { class: 'life2__q' }, '“', link('question', p.qid, p.question), '”'),
      p.right ? h('div', { class: 'life2__right' }, h('span', { class: 'life2__label', text: 'The right answer' }), rightValue(p.right)) : null,
      h('div', { class: 'life2__change' }, h('p', {}, h('strong', { text: 'The change that fixed it: ' }), link('candidate', p.candidateId, candidateName(p.candidateId)), ' (kept).'),
        p.addition ? [h('p', { class: 'asked' }, withCode(`It added a new field, \`${p.addition.name}\`, and the answer after it used it${p.missed && p.missed.name !== p.addition.name ? ` (search still does not return \`${p.missed.name}\` as a field)` : ''}:`)), diffExcerpt(p.edit, p.addition)] : null),
      h('div', { class: 'life2__pair' }, side('before', p.early, p.needs, p.first), side('after', p.late, p.lateNeeds, p.latest)))
  }, () => body.replaceChildren(missing('The example could not be read.')))
  return [h('div', { class: 'life2__head' }, pageHead('Life of a question', 'One real question from this record, before and after the change that fixed it.'), walkButton('quality')), body]
}

function tableLifePage() {
  const body = h('div', { class: 'life2' }, state('Finding an example in this record…'))
  Promise.all([planOf('latency'), whenNamed()]).then(([plan]) => {
    const q = plan?.pick
    if (!q) return body.replaceChildren(missing('This record has no query that a kept change made fast with a stored table, so there is no example yet. The steps are the same for every query.'))
    const side = (kind, ms, m, by) => lifeSide(kind, kind === 'before' ? 'Before' : 'After', ` · ${m.state_label}, ${when(m.started_at)}`, [
      ['Its time', h('p', { class: 'life2__big', text: secs(ms) })],
      ['Answered by', h('p', { text: by })],
      kind === 'after' ? ['Its rows', h('p', { text: q.same ? 'The same rows as before. Every query in the replay gave the same rows with the change, so it was kept.' : 'The same rows as before.' })] : null,
      ['', link('measurement', measurementTries(m)[0], 'Open this replay')]])
    body.replaceChildren(
      h('p', { class: 'life2__q' }, h('code', { text: q.text }), q.timesRun ? ` · run ${q.timesRun} times a day` : '', ' · ', link('query', q.queryId, 'Its page')),
      h('div', { class: 'life2__change' }, h('p', {}, h('strong', { text: 'The change that made it fast: ' }), link('candidate', q.candidateId, candidateName(q.candidateId)), ' (kept).'),
        q.annotation ? [h('p', { class: 'asked' }, withCode(`It added \`${q.annotation.line.split(/\s/)[0]}\` on ${q.annotation.on}. Publisher builds a table from it, and answers the query from the table:`)), diffExcerpt(q.edit, q.annotation)] : null),
      h('div', { class: 'life2__pair' }, side('before', q.firstMs, q.first, 'The raw data (live)'), side('after', q.latestMs, q.latest, 'A stored table')))
  }, () => body.replaceChildren(missing('The example could not be read.')))
  return [h('div', { class: 'life2__head' }, pageHead('Life of a stored table', 'One real query from this record, before and after the change that made it fast.'), walkButton('latency')), body]
}

const glossaryLink = () => h('p', { class: 'built' }, link('glossary', null, 'What the words mean'))

// ---- Runs ----
const RUNS = 'Every run'
const QUESTIONS = 'Every question and its right answer'
const CANDIDATES = 'Every candidate'
// Why a kind of work stopped, in words: "stopped: the logs could not be read".
const stopWords = (k) => `${k.status === 'lost' ? 'no end was recorded' : k.status_label}${k.reason_label ? `: ${k.reason_label}` : ''}`
/** The improve runs of `kinds` (quality, latency) among the runs table's rows that tried no change: [{ run, kind }], newest first. */
function noChangeRuns(runs, kinds, tried) {
  const want = [].concat(kinds).map((k) => `improve_${k}`)
  return arr(runs).filter((r) => r.workflow_run_id && !tried.has(r.workflow_run_id))
    .map((run) => ({ run, kind: arr(run.kinds).find((k) => want.includes(k.kind)) })).filter((x) => x.kind)
    .sort((x, y) => new Date(y.run.started_at) - new Date(x.run.started_at))
}
function runsTable({ kicker, limit = null }) {
  return tableBlock({
    kicker, queries: () => [Q.runs, Q.runTotal, Q.qualityHistory, Q.latencyHistory, Q.searchRuns], open: { entity: 'run', key: 'workflow_run_id' }, sort: { key: 'started_at', desc: true },
    cut: limit ? null : ([rows, total]) => listedOf(rows.length, arr(total)[0]?.runs, 'run'),
    what: 'One row for each run: what it ran, when, on which version of the package, and what it found, in one sentence. A run that measured the model is said from its first measurement to its last of the model people use, compared only on the same questions and goldens: answers right (each the questions right on every try; hover for each try’s own count), or the typical query and the slowest 5%. A run that checked search first also says how that went: the changes the search check decided, how many it dropped with no answer run, and whether the gain reached the bar. A run that ended without doing anything (it was cut off, or stopped before it measured) is kept under a toggle, below the others.',
    rows: ([rows, , qh, lh, sr]) => [...rows].sort((x, y) => new Date(y.started_at) - new Date(x.started_at)).slice(0, limit ?? rows.length).map((w) => ({ ...w,
      result: [runOutcome(w, { quality: runChange(sortAt(qh), w.workflow_run_id, 'quality'), latency: runChange(sortAt(lh), w.workflow_run_id, 'latency') }), runSearchLine(arr(sr).find((x) => x.workflow_run_id === w.workflow_run_id))].filter(Boolean).map((t, i) => (i ? `${cap(t)}.` : t)).join(' '), tries: runTries(sortAt(qh), w.workflow_run_id), where: runPlaces(w), kinds_run: arr(w.kinds).map((k) => k.kind) })), plain: true,
    empty: 'No run has been recorded for this package yet. Each optimize workflow records its run here as it starts.',
    fold: { test: stoppedEarly, summary: (n) => `Show ${plural(n, 'run')} that stopped early` },
    filter: limit ? null : { label: 'Show runs that', initial: 'all', none: (o) => `No run ${o.label.toLowerCase()} yet.`, options: [{ key: 'all', label: 'Did anything', test: () => true },
      ...['measure_quality', 'improve_quality', 'measure_latency', 'improve_latency'].map((k) => ({ key: k, label: KIND_WORDS[k], test: (w) => w.kinds_run.includes(k) }))] },
    columns: [
      { key: 'workflow_run_id', label: 'Run, and when it started (UTC)', format: runName },
      { key: 'where', label: 'Where it ran', hideSame: true }, { key: 'base_version', label: 'Package version', hideSame: true, optional: true }, { key: 'result', label: 'What it found, start → end', cell: (r) => h('span', { title: r.tries || null, text: r.result }) },
    ],
  })
}
const KIND_WORDS = { measure_quality: 'Measured quality', improve_quality: 'Improved quality', measure_latency: 'Measured latency', improve_latency: 'Improved latency' }
const runsPage = () => [pageHead('Runs', 'A run is one request, start to finish. Newest first.'), builtAfter(), blocks(runsTable({ kicker: RUNS }))]

// ---- One run ----
// Which model a pair of tries measured, in words.
// What a quality measurement answered, in the runs table's few words; the measurement's page says more.
const measuredWhat = (m) => (isTrue(m.confirms_kept) ? 'After: every question, with the kept changes' : m.selection === 'focus' ? `Focus questions${m.selection_members != null ? ` (${m.selection_members})` : ''}`
  : m.selection_reason_label ? `The whole set (focus fell back: ${m.selection_reason_label})` : 'The whole set')
// The confirm check is a candidate check of every question; its first measurement says so.
const isConfirmCheck = (k, ms) => arr(ms).some((m) => isTrue(m.confirms_kept) && m.run_id === String(k.run_a || '').split(',')[0])
const triedModel = (k, ms = []) => (isConfirmCheck(k, ms) ? 'Every kept change, on every question' : k.role === 'candidate' ? `With ${candidateName(k.candidate_id)}` : k.role === 'confirm' ? 'The published version, after the change was merged' : k.role === 'baseline' ? 'Before the run’s change' : 'The model')
const TRY = { a: 'try 1', b: 'try 2' }
// One measurement's result in a few words.
const measurementResult = (m) => (m.kind === 'quality' ? (m.passed == null ? 'Not scored' : `${of(m.passed, m.questions)} right`) : !usable(m) ? cap(notMeasured(m)) : `${cap(latencyWords(m) ?? 'no time recorded')}${m.failed ? `; ${m.failed} of ${m.queries} failed` : ''}`)
/**
 * A row of the run's measurements table: one measurement, or one try that was measured in parts, shown as one
 * measurement ("72 of 82 right, measured in 2 parts") with its parts inside it.
 */
function measurementItem(item) {
  if (item.row) {
    const m = item.row
    return { name: stamp(m.started_at, m.label), open: ['measurement', m.run_id], what: m.rerun != null ? 'Chosen questions' : m.kind === 'latency' ? 'The workload' : measuredWhat(m), result: measurementResult(m),
      seconds: m.seconds, turns: m.turns_total, tokens: tokenWords(m.input_tokens, m.output_tokens) }
  }
  const ps = item.parts
  const inside = more(`Its ${ps.length} parts`, h('ul', { class: 'rows' }, ps.map((m) => h('li', {}, link('measurement', m.run_id, `Part ${m.part} of ${m.parts} · ${when(m.started_at)}`), h('span', { text: measurementResult(m) })))))
  return { name: h('div', {}, stamp(ps[0].started_at, ps[0].label), inside), open: null, what: `The whole set, in ${ps.length} parts`, result: tryWords(item), seconds: sum(ps, 'seconds'), turns: sum(ps, 'turns_total'),
    tokens: tokenWords(sum(ps, 'input_tokens'), sum(ps, 'output_tokens')) }
}
// What a run was asked: the whole text when it is short (it ends with a full stop), else requestSummary's one line.
const SHORT_ASK = 240
const shortAsk = (w) => { const t = String(withoutMoney(w.request || '')).replace(/\s+/g, ' ').trim(); return t && t.length <= SHORT_ASK && t === String(w.request).replace(/\s+/g, ' ').trim() ? t : null }
const askedLine = (w) => { const t = shortAsk(w); return t ? `“${/[.!?]$/.test(t) ? t : `${t}.`}”` : requestSummary(w) }
// A latency run asked to make named workload queries fast: which of them are still slow when it ended, from the
// rows. "Still slow" is over 1 second at its last replay of the model it left in use (its kept change's, else its
// baseline). A request that names no workload query shows nothing.
function askedMet(w, ms, cands) {
  const replays = ms.filter((m) => m.kind === 'latency' && m.run_id).sort((x, y) => new Date(x.started_at) - new Date(y.started_at))
  if (!replays.length) return null
  const kept = new Set(cands.filter(isKept).map((c) => c.candidate_id))
  const start = replays.find((m) => m.role === 'baseline') || replays[0]
  const end = [...replays].reverse().find((m) => kept.has(m.candidate_id)) || start
  const el = h('p', { class: 'lead2__say' })
  el.hidden = true
  Promise.all([kitQuery(Q.timings(start.run_id)), kitQuery(Q.timings(end.run_id))]).then(([a, z]) => {
    const text = String(w.request)
    const named = arr(z).filter((t) => t.query_id && new RegExp(`(^|[^\\w-])${String(t.query_id).replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}([^\\w-]|$)`).test(text))
    if (!named.length) return
    const before = new Map(arr(a).map((t) => [t.query_id, t.median_ms]))
    // Three groups (words.js askedSplit): a query that failed or has no time is in neither of the other two.
    const { slow, fast, unmeasured } = askedSplit(named)
    const was = (t) => (before.has(t.query_id) && before.get(t.query_id) != null ? Number(before.get(t.query_id)) : null)
    const say = (t) => [link('query', t.query_id, t.query_id), ` (${was(t) === null ? secs(t.median_ms) : movedBy(was(t), Number(t.median_ms)) === 'same' ? `${secs(t.median_ms)}, about the same as at its start` : secsChange(was(t), t.median_ms)})`]
    const list = (xs, sayOne = say) => xs.flatMap((t, i) => [i ? (i === xs.length - 1 ? ' and ' : ', ') : '', ...sayOne(t)])
    const asked = `It was asked to make ${plural(named.length, 'workload query', 'workload queries')} fast.`
    const failed = unmeasured.length ? [` ${unmeasured.length === named.length ? (named.length === 1 ? 'It' : 'All of them') : `${unmeasured.length} of them`} failed or ${unmeasured.length === 1 ? 'was' : 'were'} not measured at its end: `, ...list(unmeasured, (t) => [link('query', t.query_id, t.query_id)]), '.'] : ''
    el.replaceChildren(...[asked,
      slow.length ? [` At its end, ${slow.length === named.length ? (named.length === 1 ? 'it is' : 'all are') : `${slow.length} of them ${slow.length === 1 ? 'is' : 'are'}`} still over 1 s: `, ...list(slow), '.'] : '',
      fast.length ? (slow.length || unmeasured.length ? [' Made fast or already fast: ', ...list(fast), '.'] : [' At its end each takes under 1 s: ', ...list(fast), '.']) : '',
      failed].flat(Infinity))
    el.hidden = false
  }, () => {})
  return el
}
function runPage(s) {
  const id = s.id
  const detail = (rs) => ({ run: rs[0], measurements: rs[1], checks: rs[2], check_splits: rs[3], samples: rs[4], flips: rs[5] })
  const mine = () => Q.run(id)
  const shortName = (c) => candidateName(c.candidate_id).split(':')[0]
  return [
    head({ crumbs: () => [['runs', null, 'Runs']], title: () => runName(id) }),
    blocks(
      block({
        kicker: 'What this run did', period: false, allowEmpty: true, reserve: 220, queries: () => [...Q.run(id), Q.story, Q.runEdits(id), Q.qualityHistory, Q.runSearchChecks(id)],
        what: 'The run in a sentence: the model before its change, the changes it tried, and which it kept. A measurement of quality is two tries of the same model. Its number is the questions right on both tries, with each try’s own count beside it. A change’s own page says what it changed, and why it was kept or not.',
        // The same words as the Runs list (runChange), or, for a run with no check of two tries, its one measurement.
        headline: (rs) => { const w = arr(detail(rs).run)[0]; if (!w) return 'This run is not in the history.'; return runLead(arr(w.candidates).map((c) => (waiting.has(c.candidate_id) ? { ...c, status: 'waiting' } : c)), shortName) || [b(w.title), `. ${runOutcome(w, { quality: runChange(sortAt(rs[8]), id, 'quality') || (w.checks_unverified && !w.checks_valid && !w.checks_invalid ? measuredOnce(detail(rs).measurements) : null) })}`] },
        draw: (rs, body) => {
          const d = detail(rs)
          const w = arr(d.run)[0]
          if (!w) return put(body, state('This run is not in the history this version of the app reads. It may have been recorded after this version was built: open the newest version of the app.'))
          const ms = arr(d.measurements).filter((m) => m.run_id)
          const evals = ms.filter((m) => m.kind === 'quality')
          const cands = arr(w.candidates).filter((c) => c.candidate_id).sort((x, y) => Number(isKept(y)) - Number(isKept(x)))
          const stopped = arr(w.kinds).filter((k) => ['blocked', 'stopped', 'lost'].includes(k.status))
          // In a run that checked search first, each quality change says where it was settled: at the search
          // check, or at its answer check.
          const searched = arr(rs[9]).length > 0
          const settled = (c) => { const at = settledWords(settledAt(c, searched)); return at ? ` (${lower1(at)})` : '' }
          put(body, runCaveat(w.caveat), isTrue(w.facts_pending) ? missing(FACTS_PENDING) : null, arr(rs[7]).filter((e) => e.kind === 'planted').map((e) => part(plantedTitle, editView(e))),
            stopped.length ? h('p', { class: 'asked' }, stopped.map((k, i) => [i ? ' ' : '', `${cap(stopWords(k))}.`, isBlocked(k) && k.reason_why ? [' ', blockedWhy({ why: k.reason_why }), '.'] : ''])) : null,
            cands.length ? part(cands.length === 1 ? 'The change it tried' : 'The changes it tried', h('ul', { class: 'story' }, cands.map((c) => h('li', {}, status(statusOf(c), isKept(c) ? 'Kept' : waiting.has(c.candidate_id) || needsApproval(c) ? 'Waiting' : c.undecided || c.status === 'undecided' || c.status === 'open' ? 'Undecided' : 'Not kept'), settled(c), ': ', link('candidate', c.candidate_id, candidateName(c.candidate_id)), '. ',
              firstThenMore(cap(String(candidateWhy(c, candidateStory(c.candidate_id, rs[6])) || c.status_label || '').replace(/^(Not kept|Kept)(?:[:;,] | (?=by ))/, ''))))))) : null,
            w.request ? h('p', { class: 'lead2__say', text: `Asked: ${askedLine(w)}` }) : null,
            w.request ? askedMet(w, ms, cands) : null,
            more('Everything it did, in sentences, and what it took', h('ul', { class: 'story' }, runStory(d, w, rs[6])),
              w.request && !shortAsk(w) ? more('The full text of what it was asked', fullText(withoutMoney(w.request)), w.request !== withoutMoney(w.request) ? missing('An amount of money in the text is left out: this app shows cost in time, tokens and bytes.') : null) : null,
              facts([['Started (UTC)', when(w.started_at)], ['Last activity', when(w.last_activity_at)], ['Where it ran', runPlaces(w)], ['Package version it started from', w.base_version], ['Agent skills version', w.agents_version],
                ['Time spent measuring', dur(sum(ms, 'seconds'))], ['Agent turns', sum(evals, 'turns_total')], ['Agent tokens', evals.length ? tokenWords(sum(evals, 'input_tokens'), sum(evals, 'output_tokens')) ?? NO_TOKENS : null], ['Id', w.workflow_run_id]])))
        },
      }),
      findingsBlock(id),
      runSearchBlock(id),
      signoffBlock(id),
      block({
        kicker: 'Why answers were wrong', period: false, allowEmpty: true, reserve: 300, queries: () => [Q.runSearch(id), Q.runModes(id), Q.runSentences(id)],
        what: `${SEARCH_WHAT} ${ANSWER_SEARCH_COUNTS} The numbers are from this run’s first measurement of the model, before any change it tried. Every try of the run is under the toggle.`,
        // The one sentence of the run's first measurement, from its answers' own calls (search_tries -> sentence).
        headline: ([rows, , sentences]) => { const p = runFirstPoint(rows); return p ? [b(searchHead(p, 'question', arr(sentences).find((x) => x.check_run === p.run_id && x.instrument === 'answer')))] : null },
        draw: ([rows, modes, sentences], body) => {
          const p = runFirstPoint(rows)
          const warn = lexicalWarning(arr(modes))
          if (!p && !warn) return hide(body)
          put(body, warn ? h('p', { class: 'missing', text: warn }) : null)
          if (!p) return
          // The answers of that measurement that were not right, each one named: the table above only counts them.
          const wrong = h('div')
          put(body, searchFrom(p), searchFigure(p), wrong)
          const list = Promise.all([kitQuery(Q.answers(p.run_id)), kitQuery(Q.runIssues(p.run_id))]).then(([ans, issues]) => {
            const not = arr(ans).filter((a) => verdictKey(a) !== 'right')
            if (not.length) put(wrong, part(not.length === 1 ? 'The answer that was not right' : `The ${not.length} answers that were not right`, notRightTable(not, issues)))
          }, () => {})
          if (rows.length > 1) {
            put(body, more(`Every try of this run (${rows.length})`, plainTable(rows, [{ label: 'Try', cell: (r) => measurementName(r.run_id) },
              ...SEARCH_GROUPS.map((g) => ({ label: g.label, head: groupChip(g.key, g.label), cell: (r) => String(r[g.key] ?? 0), num: true })),
              ...(rows.some((r) => nothingCount(r)) ? [{ label: cap(nothingGroups()[0].label.replace(/^Right, with /, '')), cell: (r) => String(nothingCount(r)), num: true }] : []),
              { label: 'Not checked', cell: (r) => String(notCheckedCount(r)), num: true }, { label: 'Found by the first search', cell: (r) => { const c = arr(sentences).find((x) => x.check_run === r.run_id && x.instrument === 'answer'); return c ? `${c.by_first_search} of ${c.questions}` : '' }, num: true },
              { label: 'Right', cell: (r) => (r.scored ? `${of(r.passed, r.scored)} (${pct(r.pass_rate)})` : 'Not scored') }], { open: (r) => ['measurement', r.run_id] })))
          }
          return list
        },
      }),
    ),
    fold('More about this run: its timeline and each measurement', blocks(
      block({
        kicker: 'Timeline', period: false, allowEmpty: true, reserve: 320, headline: null, queries: () => [Q.timeline(id), Q.run(id)[0], Q.story, Q.runSearchChecks(id)],
        what: 'In a run that checked search first, the timeline is in the parts of the run: before any change, the search phase (each change checked by search, with no answer run paid for) and the answer phase (each change paid for by an answer check), with each search check a row. Everything the run did, oldest first, in plain words: each workflow as it started, each measurement and command, each pair of tries as it was compared, and each move of a candidate. A row with a link opens the measurement or candidate it is about. A try that was measured in parts is one row, with its parts inside it. A command that failed and passed when it was run again says so; it is not a stop. A step that stopped says why, when the run recorded a reason. Commands an older run did not name are under a toggle at the end. Times are UTC.',
        of: ([rows]) => { const n = rows.filter((r) => !isTrue(r.unnamed)).length; return n ? ` · ${plural(n, 'row')}` : '' },
        draw: ([rows, run, story, checks], body) => (rows.length ? put(body, timeline(rows, arr(run)[0], story, checks)) : put(body, state('This run recorded no steps: it started and did nothing more that was stored.'))),
      }),
      block({
        kicker: 'Each model, measured twice', period: false, allowEmpty: true, reserve: 200, queries: mine,
        what: `A check is two measurements (tries) of one model, compared. It is valid unless the harness failed: too many answers with no verdict, too many right answers the judge doubted, or a flip from a failed run. A try that measured the set in parts is one try: its parts are listed inside it. ${RANGE_NOTE}`,
        headline: (rs) => { const ks = arr(detail(rs).checks).filter((k) => k.check_n != null); return ks.length ? [b(plural(ks.filter((k) => k.verdict === 'VALID').length, 'check')), ` of ${ks.length} came out valid.`] : null },
        draw: (rs, body) => {
          const d = detail(rs)
          const ks = arr(d.checks).filter((k) => k.check_n != null)
          if (!ks.length) return hide(body)
          for (const k of ks) {
            const sp = arr(d.check_splits).filter((x) => x.check_n === k.check_n)
            const ids = (v) => String(v || '').split(',').filter(Boolean)
            const behind = new Set([...ids(k.run_a), ...ids(k.run_b)])
            const tries = groupTries(arr(d.measurements).filter((m) => behind.has(m.run_id)))
            put(body, part(triedModel(k, d.measurements),
              h('p', { class: 'lead2__say' }, status(k.verdict, k.verdict === 'VALID' ? 'Valid' : k.verdict === 'INVALID' ? 'Not valid' : k.verdict), testWords(k.failed_test) ? `: ${testWords(k.failed_test)}. Not a quality number.` : '.', ` ${checkTries(k)[0]} right on try 1 and ${checkTries(k)[1]} on try 2`,
                k.flips != null ? `; ${k.flips} of ${k.compared} questions flipped between them${k.flip_low == null ? '' : ` (${range(k.flip_low, k.flip_high)})`}` : '', k.unscored ? `; ${k.unscored} with no verdict` : '', checkLeftOut(k) ? `; ${checkLeftOut(k)}` : '', k.doubted ? `; the judge doubted ${k.doubted === 1 ? 'one right answer' : `${k.doubted} right answers`}` : '', '.'),
              more('The measurements behind it', h('ul', { class: 'rows rows--nested' }, tries.map((t) => (t.row ? h('li', {}, link('measurement', t.row.run_id, measurementName(t.row.run_id)), h('span', { text: measurementResult(t.row) }))
                : h('li', {}, h('div', {}, `${cap(TRY[t.parts[0].side] || 'A try')}: ${tryWords(t)}`, h('ul', { class: 'rows' }, t.parts.map((m) => h('li', {}, link('measurement', m.run_id, `Part ${m.part} of ${m.parts} · ${when(m.started_at)}`), h('span', { text: measurementResult(m) }))))), h('span')))))),
              sp.length ? h('div', { class: 'rates' }, sp.map((x) => rate(`${SPLIT_NAME[x.split] || x.split} · ${TRY[x.side] || x.side}`, x))) : null))
          }
        },
      }),
      tableBlock({
        kicker: 'The changes of this run', queries: () => [...Q.run(id), Q.story], hideEmpty: true, open: { entity: 'candidate', key: 'candidate_id' }, plain: true,
        what: 'Each attempt this run made to improve the package, in the order it tried them, with where it got to, its effect over the whole set on each try, and why, written from the keep rule’s evidence.',
        rows: (rs) => arr(arr(detail(rs).run)[0]?.candidates).filter((c) => c.candidate_id).map((c) => candidateRow(c, rs[6])),
        columns: CANDIDATE_COLUMNS,
      }),
      block({
        kicker: 'Measurements of this run', period: false, allowEmpty: true, reserve: 200, headline: null, queries: mine,
        what: 'Every eval run and replay this run made, named by when it ran and which model it measured. A try that measured the set in parts is one row, with the whole try’s result and its parts inside it. A rerun answers only the questions the keep rule asked for; it is evidence for one candidate, never a number for the set. What each took is in time, the answerer’s turns and its tokens (everything it read, cache included, and everything it wrote).',
        of: (rs) => { const n = groupTries(arr(detail(rs).measurements).filter((m) => m.run_id)).length; return n ? ` · ${n}` : '' },
        draw: (rs, body) => {
          const ms = arr(detail(rs).measurements).filter((m) => m.run_id)
          if (!ms.length) return hide(body)
          put(body, plainTable(groupTries(ms).map(measurementItem), [{ label: 'Measurement', cell: (x) => x.name }, { label: 'What it measured', cell: (x) => x.what }, { label: 'Result', cell: (x) => x.result },
            { label: 'Took', cell: (x) => dur(x.seconds) ?? '', num: true }, { label: 'Answerer turns', optional: true, cell: (x) => x.turns ?? '', num: true }, { label: 'Answerer tokens', optional: true, cell: (x) => x.tokens ?? '' }],
          { open: (x) => x.open, limit: 40 }))
        },
      }),
      tableBlock({
        kicker: 'Questions whose two tries disagreed', queries: mine, hideEmpty: true, open: { entity: 'question', key: 'qid' },
        what: 'Questions the two tries on the same model disagreed about. The class says who fixes it: the model (it allows two readings), a person in the set (the question, rubric or key), the harness (a failed run), or nobody (the answerer slipped).',
        rows: (rs) => { const ks = arr(detail(rs).checks); return arr(detail(rs).flips).filter((f) => f.qid).map((f) => ({ ...f, on: triedModel(ks.find((k) => k.check_n === f.check_n) || {}, detail(rs).measurements), verdicts: `${verdictWord(f.verdict_a)} → ${verdictWord(f.verdict_b)}`, why: `${cap(flipWords(f.cause) || 'not classified')}${f.dimension ? ` (${f.dimension})` : ''}`, who: OWNER[f.owner] || f.owner || '' })) },
        columns: [{ key: 'qid', label: 'Question', format: questionText }, { key: 'on', label: 'Measured on' }, { key: 'split', label: 'Split', format: (v) => SPLIT_LEAD[v] || v }, { key: 'verdicts', label: 'Try 1 → try 2' }, { key: 'why', label: 'Why' }, { key: 'who', label: 'Who fixes it' }],
      }),
    )),
  ]
}
const verdictWord = (v) => ({ match: 'right', no_match: 'wrong', needs_human: 'left for a person' }[v] || (v ? String(v).replace(/_/g, ' ') : 'no verdict'))
/**
 * One row of a timeline. `why` replaces the detail of a row that has a better sentence (a dropped candidate's,
 * written from the evidence); `inside` is put under the label (the parts of a try).
 */
function timelineRow(r, { why = null, inside = null } = {}) {
  const label = r.opens && r.opens_id ? link(r.opens, r.opens_id, r.label) : r.label
  const took = r.what === 'step' ? dur(r.ended_at && r.at ? (new Date(r.ended_at) - new Date(r.at)) / 1000 : null) : null
  const detail = why || r.detail || (r.p50_ms != null ? `${latencyWords(r)}, over ${plural(r.queries, 'query', 'queries')}${r.failed ? `, ${r.failed} failed` : ''}` : null)
  const quiet = (r.what === 'stage' || r.what === 'step') && r.status === 'done'
  return h('li', { class: r.what === 'stage' ? 'is-stage' : null },
    h('span', { class: 'timeline__at', text: clock(r.at) || '' }),
    h('span', { class: 'timeline__label' }, label, detail ? h('span', { class: 'timeline__detail', text: ` · ${detail}` }) : null, inside),
    h('span', { class: 'timeline__status' }, quiet ? null : status(r.status, `${r.status_label}${r.reason && r.status !== 'retried' ? `: ${r.reason}` : ''}`), took ? tone(`${quiet ? '' : ' · '}${took}`, 'quiet') : null))
}
/**
 * A run's timeline: its rows oldest first, a try measured in parts as one row with the parts inside it, a dropped
 * candidate with the reason its evidence gives, and the commands an older run did not name under a toggle.
 */
function timeline(rows, run, story, checks = []) {
  const cands = new Map(arr(run?.candidates).filter((c) => c.candidate_id).map((c) => [c.candidate_id, c]))
  // A search check as a row: what it checked, how many working questions search found, and what it decided.
  const searchRow = (c) => h('li', { 'data-search-check': c.run_id },
    h('span', { class: 'timeline__at', text: clock(c.started_at) || '' }),
    h('span', { class: 'timeline__label' }, 'Checked search, with no answer run: ', isTrue(c.is_base) ? link('quality-search', null, 'the model before any change') : link('candidate', c.candidate_id, candidateName(c.candidate_id)),
      h('span', { class: 'timeline__detail', text: ` · the first search found ${c.working_found} of ${c.working_items} working questions on every stored try` })),
    h('span', { class: 'timeline__status' }, isTrue(c.is_base) ? null : searchResult(c)))
  const why = (r) => (r.what === 'candidate' && r.status === 'dropped' && cands.has(r.opens_id) ? droppedWhy(cands.get(r.opens_id), candidateStory(r.opens_id, story)).replace(/^Not kept: /, '').replace(/\.$/, '') : null)
  const unnamed = rows.filter((r) => isTrue(r.unnamed))
  const named = rows.filter((r) => !isTrue(r.unnamed))
  const itemsOf = (list) => groupTries(list).map((x) => {
    if (x.row && x.row.what === 'search') return searchRow(x.row.check)
    if (x.row) return timelineRow(x.row, { why: why(x.row) })
    const first = x.parts[0]
    const worst = x.parts.find((p) => p.status !== 'done') || first
    return timelineRow({ ...first, label: `Measured ${first.measurement_label}`, opens: null, detail: tryWords(x), ended_at: null, status: worst.status, status_label: worst.status_label, reason: worst.reason, what: 'step' },
      { inside: more(`Its ${x.parts.length} parts`, h('ol', { class: 'timeline timeline--inner' }, x.parts.map((p) => timelineRow({ ...p, label: `Part ${p.part} of ${p.parts}`, detail: String(p.detail || '').replace(/ \(part \d+ of \d+ of the set\)$/, '') })))) })
  })
  // A run that checked search first reads in the parts of the run (words.js timelinePhases); any other is one list.
  const phases = timelinePhases(named, checks)
  return [phases ? phases.map((p) => h('section', { class: 'timeline-phase', 'data-phase': p.key }, h('h3', { class: 'timeline-phase__name' }, p.label, h('span', { class: 'timeline-phase__say', text: `: ${p.words}.` })), h('ol', { class: 'timeline' }, itemsOf(p.rows))))
    : h('ol', { class: 'timeline' }, itemsOf(named)),
    unnamed.length ? more(`Show ${plural(unnamed.length, 'command')} this run did not name`, h('p', { class: 'missing', text: 'An older version of the workflows stored that a command ran, and not which. A newer run labels every command.' }), h('ol', { class: 'timeline' }, unnamed.map((r) => timelineRow(r)))) : null]
}
// The story of a run, as sentences from its rows.
function runStory(d, w, story) {
  const out = []
  for (const s of arr(d.samples).filter((x) => x.log_kind)) {
    out.push(h('li', {}, 'It read the logs from ', b2(day(s.window_start)), ' to ', b2(day(s.window_end)), `: ${s.asks ?? '?'} asks in ${s.question_groups ?? '?'} distinct questions`, s.share_covered_by_set != null ? `, ${pct(s.share_covered_by_set)} of the asks already covered by the set` : '', `. It picked ${s.sampled ?? 0} new ${s.log_kind}.`))
  }
  for (const k of arr(d.checks).filter((x) => x.check_n != null && isConfirmCheck(x, d.measurements))) {
    out.push(h('li', {}, 'Before the pull request it asked every question again with the kept changes (After): ', b2(`${checkTries(k).join(' and ')} right`), checkLeftOut(k) ? `; ${checkLeftOut(k)}` : '', '. ', status(k.verdict, CHECK_VERDICT[k.verdict] || `The check is ${k.verdict}`), '.'))
  }
  for (const k of arr(d.checks).filter((x) => x.check_n != null && x.role !== 'candidate')) {
    const test = arr(d.check_splits).filter((x) => x.check_n === k.check_n && x.split === 'test')
    const inParts = arr(d.measurements).some((m) => m.check_n === k.check_n && m.parts > 1)
    out.push(h('li', {}, `It measured ${k.role === 'baseline' ? 'the model it started from' : k.role === 'confirm' ? 'the published version' : 'the model'} twice${inParts ? ', each try in parts' : ''}: `, b2(`${checkTries(k).join(' and ')} right`), checkLeftOut(k) ? `; ${checkLeftOut(k)}` : '', '. ', status(k.verdict, CHECK_VERDICT[k.verdict] || `The check is ${k.verdict}`),
      testWords(k.failed_test) ? `, because ${testWords(k.failed_test)}, so this is not a quality number` : '', '.', test.length ? ` On the test questions: ${test.map((x) => `${of(x.passed, x.scored)} (${range(x.low, x.high)})`).join(' and ')}.` : ''))
  }
  for (const m of arr(d.measurements).filter((x) => x.kind === 'latency')) out.push(h('li', {}, m.role === 'confirm' ? 'Replayed with the change’s tables built' : m.role === 'baseline' ? 'Replayed before any change of this run' : 'Replay', ' (', link('measurement', m.run_id, measurementName(m.run_id)), `): ${latencyWords(m) ?? 'no time recorded'}${m.failed ? `, ${m.failed} of ${m.queries} failed` : ''}. ${bytesSentence(m)}`.trim()))
  if (arr(w.kinds).some((k) => k.kind === 'improve_latency')) {
    out.push(h('li', {}, LATENCY_GOAL))
    if (w.options_scored) out.push(h('li', {}, `It scored ${plural(w.options_scored, 'set of tables', 'sets of tables')}: ${w.options_faster} predicted to make at least one query faster${w.options_over_budget ? `, ${w.options_over_budget} over the build budget` : ''}. `, link('latency', null, 'The Latency page'), ' lists each with its build time and why it was chosen or not.'))
  }
  // The kept candidate first, marked kept: a reader who opens a run from the Overview and clicks its first candidate
  // lands on the change it kept, not on a try it dropped.
  const cands = arr(w.candidates).filter((c) => c.candidate_id).map((c, i) => ({ c, i })).sort((x, y) => Number(isKept(y.c)) - Number(isKept(x.c)) || x.i - y.i).map((x) => x.c)
  for (const c of cands) {
    // Why it was kept or not is said once, under "The changes it tried" above; here only what it ended as.
    out.push(h('li', {}, isKept(c) ? [status(c.status, 'kept'), ' '] : null, link('candidate', c.candidate_id, c.title), ': ', [status(statusOf(c), candidateStatus(c)), '.'], effectWithTokens(c) ? ` ${c.kind === 'latency' ? 'Predicted or measured, before and with it' : 'Questions right before and with it'}: ${effectWithTokens(c)}.` : '', prLink(c).length ? [' ', prLink(c), '.'] : ''))
  }
  const improved = arr(w.kinds).some((k) => String(k.kind).startsWith('improve_'))
  if (improved && !cands.length) out.push(h('li', {}, 'It was an improve run, and it ', b2('tried no candidate'), '. The timeline below shows how far it got.'))
  for (const k of arr(w.kinds).filter((x) => ['blocked', 'stopped', 'lost'].includes(x.status) || (x.status === 'skipped' && x.reason_label))) {
    out.push(h('li', {}, `${k.kind_label}: `, status(k.status, stopWords(k)), '.', k.status === 'lost' ? ' The run never said this workflow ended: its computer was lost or the run was cut off.' : k.reason_label ? '' : ' The run recorded no reason; its reply or pull request may say.',
      // What the end stored beside its reason, in the script's own words (quoted, so ?check=1 does not read it as the page's).
      k.reason_why ? [' What it found: ', h('span', { 'data-code': '', text: `${k.reason_why}.` })] : null))
  }
  if (!out.length) out.push(h('li', { text: 'It recorded no measurement, no check and no candidate.' }))
  return out
}
const b2 = (text) => h('strong', { text })
// A check's verdict (record.py) in words.
const CHECK_VERDICT = { VALID: 'The two tries make a valid measurement', INVALID: 'The two tries do not make a valid measurement' }

// ---- Candidates ----
// The set of tables a latency change wrote: the option row that names it, else the one its own row names.
const tablesOf = (opts, c) => (c ? arr(opts).find((o) => o.candidate_id === c.candidate_id) || (c.option_id ? [...proposedOptions(arr(opts)), ...arr(opts)].find((o) => o.option === c.option_id) : null) : null)
// A candidate's story from the keep rule's evidence: its targets' failures out of tries on the base and with it
// (pooled), and each question that regressed.
function candidateStory(id, evidence) {
  const mine = arr(evidence).filter((e) => !e.candidate_id || e.candidate_id === id)
  const t = mine.filter((e) => e.is_target)
  const sum = (k) => t.reduce((n, e) => n + (e[k] || 0), 0)
  // `fails` are the tries that were wrong; `failed` the ones that did not pass, a try with no verdict among them.
  // A row stored before the wrong ones were counted apart has only `failed`.
  const wrong = (k, all) => (t.every((e) => e[k] != null) ? sum(k) : sum(all))
  const targets = t.length ? { n: t.length, bf: sum('base_failed'), bw: wrong('base_fails', 'base_failed'), ba: sum('base_attempts'), cf: sum('candidate_failed'), cw: wrong('candidate_fails', 'candidate_failed'), ca: sum('candidate_attempts') } : null
  const d = mine[0]
  const score = d && d.decision_net != null ? { gained: d.decision_gained, lost: d.decision_lost, net: d.decision_net, triggers: d.decision_triggers, explanation: d.decision_explanation } : null
  return { targets, regressions: mine.filter((e) => e.regression), lost: mine.filter((e) => isTrue(e.lost) || e.moved === 'lost'), score }
}
const targetsLine = (t) => targetTries(t)
// "Helped: +5 of 80": how many more questions were right on every try with it, over the whole set.
function helped(c) {
  const right = rightBeforeAndWith(c)
  if (!right) return null
  const d = right.after - right.before
  const on = isTrue(c.screened_on_focus) ? ' focus questions' : ''
  return d === 0 ? `No change ${on ? 'on its focus questions' : 'over the whole set'}${c.out_of == null ? '' : ` of ${c.out_of}`}` : `${d > 0 ? 'Helped' : 'Hurt'}: ${delta(d)}${c.out_of == null ? '' : ` of ${c.out_of}${on}`} right on every try`
}
// The part a question played in the keep rule (record_schema.DECISION_ROLES), and what a round decided (DECISION_RESULTS).
const ROLE_WORDS = { target: 'Target', get unstable() { return `Set aside, ${unstableAtBaseWords()}` }, regression: 'Regression', held: 'Held for repair', set_aside: setAsideWords(null), other: 'Failed with the candidate' }
const MOVED_WORDS = { gained: 'Gained', lost: 'Lost', same: 'Same' }
// A decision row's result in words, with its reason when it was not kept.
const decisionWords = (d) => `${cap(resultWords(d.result))}${d.result !== 'kept' && reasonWords(d.reason_code || d.reason) ? `: ${reasonWords(d.reason_code || d.reason)}` : ''}`
// Why a candidate ended as it did, in one sentence.
function candidateWhy(c, st) {
  if (waiting.has(c.candidate_id)) return searchStateWords({ state: 'waiting' })
  if (settledAt(c) === 'search' && c.status === 'undecided') return searchStateWords({ state: 'undecided', reason_code: c.reason })
  if (c.undecided) return `Its run stopped before the keep rule decided it${c.stop_reason_label ? `: ${c.stop_reason_label}` : '; the run recorded no reason'}.`
  // Dropped: said from the stored reason code and the evidence behind it (words.js, droppedWhy).
  if (c.status === 'dropped' && droppedAnswers(c)) return 'Not kept: with the new tables, a query failed or returned different rows. A faster wrong answer is never kept.'
  if (c.status === 'dropped' && droppedSlower(c)) return `Not kept: with the new tables, at least one query was slower than before. ${latencyKeepRule()}`
  if (c.status === 'dropped') return droppedWhy(c, st)
  if (c.status === 'open') return 'Its run is still measuring it.'
  if (c.status === 'predicted') return 'Proposed, with the simulator’s prediction. Its annotations are in the package’s draft (or its pull request) for a person to publish; a replay measures it once it is published.'
  if (needsApproval(c)) return `Every answer held and it is faster. It changes the model’s code, or its gain needs callers to change, so a person approves it; nothing is measured again.`
  if (c.status === 'undecided') return `${cap(c.status_label)}. It is neither kept nor dropped until it is decided again.`
  if (c.kind === 'quality' && isKept(c)) return keptWhy(st, undefined, c)
  if (c.kind === 'latency' && isKept(c)) return `Kept: every answer stayed the same, a query it was aimed at got faster, and no query got slower with its tables. ${latencyKeepRule()}`
  // Any other end (void, say) is said in the model's words, never as kept.
  return c.status_label ? `${cap(c.status_label)}.` : ''
}
const candidateRow = (c, evidence) => ({ ...c, state: candidateStatus(c), why: candidateWhy(c, candidateStory(c.candidate_id, evidence)), effect: effectWithTokens(c) || '', pr: c.pr_number ? `Pull request ${c.pr_number}` : '', run: runName(c.workflow_run_id) })
// A long reason in a cell: its first sentence, and the rest behind a closed "more".
const firstThenMore = (text) => { const [first, rest] = firstSentence(text); return rest ? h('div', { class: 'why' }, first, ' ', h('details', { class: 'why__more' }, h('summary', { text: 'more' }), h('p', { text: rest }))) : first }
const CANDIDATE_COLUMNS = [{ key: 'candidate_id', label: 'Change', format: candidateName }, { key: 'state', label: 'Status' }, { key: 'effect', label: 'Effect (quality: right before → with it, try 1 and try 2)' }, { key: 'why', label: 'Why', cell: (r) => firstThenMore(r.why) }, { key: 'pr', label: 'Pull request', optional: true }]
// The kinds of change the Changes page can show alone, each at an address of its own: #/candidates-quality and
// #/candidates-latency are the Changes page showing one kind. (The kit keeps an id in the address only for a page
// of one thing, so the kind is in the page's name.)
const CHANGE_KINDS = { quality: 'Quality', latency: 'Latency' }
const CHANGES_OF = { 'candidates-quality': 'quality', 'candidates-latency': 'latency' }
// The runs that made a search check (search_checks -> by_run): a quality change of one says where it was settled.
const searchedRuns = (runs) => new Set(arr(runs).filter((r) => Number(r.checks) > 0).map((r) => r.workflow_run_id))
function candidatesPage(kind = null) {
  const is = (...ss) => (c) => ss.includes(c.status)
  const mine = (rows) => arr(rows).filter((c) => !kind || c.kind === kind)
  return [pageHead(kind ? `${CHANGE_KINDS[kind]} changes` : 'Candidates', 'A candidate is one change the loop tried. Open one to see what it changed and why it was kept or not.'),
    kind ? h('p', { class: 'backlink' }, link(kind, null, `← Back to ${CHANGE_KINDS[kind]}`), ' · ', link('candidates', null, 'Show every change')) : null,
    blocks(tableBlock({
      kicker: kind ? `Every ${kind} change` : CANDIDATES, queries: () => [Q.candidates, Q.story, Q.candidateCounts, Q.searchRuns], open: { entity: 'candidate', key: 'candidate_id' },
      cut: ([rows, , counts]) => (kind ? null : listedOf(rows.length, arr(counts)[0]?.candidate_total, 'candidate')),
      what: 'One row for each candidate, newest first: what it is, where it got to, its effect, why it ended that way, and its pull request. A quality candidate’s effect is how many questions it got right over the whole set, before → with it, for each of its two tries. Why is written from the keep rule’s evidence. In a run that checked search first, a quality change also says where it was settled: at the search check, where no answer run is paid for, or at its answer check.',
      rows: ([rows, story, , runs]) => { const searched = searchedRuns(runs); return mine(rows).map((c) => ({ ...candidateRow(c, story), settled: settledWords(settledAt(c, searched.has(c.workflow_run_id))) })) },
      empty: kind ? `No ${kind} change has been tried yet. An improve-${kind} run records each change it tries here.` : 'No candidate has been tried yet. An improve-quality or improve-latency run records each candidate it tries here.',
      filter: { label: 'Show', initial: 'all', none: (o) => `No candidate is ${o.label.toLowerCase()}.`, options: [{ key: 'all', label: 'All', test: () => true }, { key: 'kept', label: 'Kept', test: isKept }, { key: 'proposed', label: 'Proposed', test: is('predicted') }, { key: 'dropped', label: 'Tried, not kept', test: is('dropped') },
        { key: 'undecided', label: 'Left undecided', test: (c) => c.undecided || c.status === 'undecided' }] },
      columns: [...CANDIDATE_COLUMNS.slice(0, 2), { key: 'settled', label: 'Settled', optional: true }, ...CANDIDATE_COLUMNS.slice(2), { key: 'run', label: 'Run' }], plain: true,
    }))]
}
// The page's parts a headline links to: each part carries an id of its own.
const jumpTo = (body, key) => body.closest('.block')?.querySelector(`[data-part="${key}"]`)?.scrollIntoView({ behavior: 'smooth', block: 'start' })
const PREDICTED = 'What the planner predicted, before building'
// What a latency candidate built: one row a table, read from the build rows its replays recorded, each matched to
// the annotation in its diff that asked for it. A value a build did not record says so.
function builtPart(builds, edit, { folded = false } = {}) {
  const notes = tableAnnotations(edit?.diff)
  const rows = arr(builds).map((b) => ({ b, w: builtTableWords(b, notes) }))
  // A value no build recorded is left out as a column, not said in every row.
  const known = (v) => (v === 'not recorded' ? '' : v)
  const runs = new Set(rows.map((r) => r.b.run_id))
  const table = rows.length ? plainTable(rows, [{ label: 'Table', cell: (r) => r.w.what }, { label: 'Annotation', optional: true, cell: (r) => (known(r.w.annotation) ? h('code', { text: r.w.annotation }) : '') }, { label: 'From', optional: true, cell: (r) => known(r.w.from) },
    { label: 'Rows', optional: true, cell: (r) => known(r.w.rows), num: true }, { label: 'Size', optional: true, cell: (r) => known(r.w.size), num: true }, { label: 'Build time', optional: true, cell: (r) => known(r.w.took), num: true }, { label: 'Built', optional: true, cell: (r) => known(r.w.at) },
    runs.size > 1 ? { label: 'Replay', cell: (r) => link('measurement', r.b.run_id, measurementName(r.b.run_id)) } : null,
    { label: 'Queries answered from it', cell: (r) => [r.w.answered, r.w.queries.length ? ': ' : '', r.w.queries.map((q, i) => [i ? ', ' : '', link('query', q, q)])] }])
    : missing('No build of its tables was recorded. A replay records each table it built once a person publishes the tables.')
  const title = rows.length ? `The stored tables built for its replay (${plural(rows.length, 'table')}, earlier changes’ tables included)` : 'What was built'
  return h('section', { class: 'part', 'data-part': 'what-was-built' }, folded && rows.length ? more(title, table) : [h('h3', { text: title }), table])
}
function candidatePage(s) {
  const id = s.id
  const row = (rs) => rs[0][0]
  return [
    head({ crumbs: () => { const wf = names.candidate.get(id)?.workflow_run_id; return [['runs', null, 'Runs'], ...(wf ? [['run', wf, runName(wf)]] : [])] }, title: () => candidateName(id), sub: () => { const wf = names.candidate.get(id)?.workflow_run_id; return wf ? runName(wf) : '' } }),
    blocks(candidateLeadBlock(id), candidateSearchBlock(id)),
    detail(blocks(
      block({
        kicker: 'What happened', period: false, allowEmpty: true, reserve: 260, queries: () => [Q.candidate(id), Q.life(id), Q.options, Q.evidence(id), Q.candidatePairs(id), Q.candidateEdits(id), Q.undoneEdits(id), Q.builtTables(id)],
        what: `The candidate’s story in one line, then what it changed in the model’s files (added lines in green, removed in red; a long diff opens closed), then the detail. Helped or hurt is how many more questions each of its two tries got right over the whole set than the same try on the model it started from. The targets line pools every try: how often its target questions failed before and with it, with ${rule('min_tries')} tries a side (${rule('min_tries_one_target')} for a single target). The keep rule decides on every working question: a question is gained when it passes more of its tries with the candidate, lost when fewer, and net is gained minus lost. A candidate is kept when the pass rate over the working questions rises, net is above 0, and no holdout question that passed every try before fails with it. The targets’ own pass rate decides nothing by itself. Every lost question is listed. A lot of movement (lost at least as many as net), a lost question that passed every try before, a lost question tagged critical, or undoing an earlier kept candidate asks the conductor to explain the trade, and that explanation is shown here. Why it ended as it did is written from that evidence, not from the name of the rule.`,
        headline: (rs) => {
          const c = row(rs)
          if (!c) return 'This candidate is not in the history.'
          const st = candidateStory(id, rs[3])
          // A rejection's reason already carries the targets' numbers: they are said once.
          // One count, in questions right on every try (audit N-13); why it was kept is the lead block's.
          const right = c.kind === 'quality' ? rightBeforeAndWith(c) : null
          if (right) {
            return [b(`${right.after} of ${c.out_of ?? '?'} right on every try with it, ${right.after === right.before ? 'the same as' : right.after > right.before ? 'up from' : 'down from'} ${right.before} before`), c.base_a != null && c.cand_a != null ? ` (each try on its own: ${c.cand_a} and ${c.cand_b ?? '?'} with it, ${c.base_a} and ${c.base_b ?? '?'} before).` : '.']
          }
          return [helped(c) ? [b(helped(c)), c.status !== 'dropped' && targetsLine(st.targets) ? `; ${targetsLine(st.targets)}` : '', '. '] : effectText(c) ? [b(cap(effectText(c))), '. '] : '', candidateWhy(c, st)].flat()
        },
        draw: (rs, body) => {
          const c = row(rs)
          if (!c) return put(body, state('This candidate is not in the history this version of the app reads. It may have been recorded after this version was built.'))
          const targets = String(c.target_qids || '').split(',').filter(Boolean)
          const opt = tablesOf(rs[2], c)
          const st = candidateStory(id, rs[3])
          // Only the latest confirm's queries explain a refusal; an older confirm may have been fixed since.
          const refused = droppedAnswers(c) ? refusalLines(arr(rs[4]).filter((p) => !c.confirm_run_id || p.candidate_run_id === c.confirm_run_id)) : []
          put(body,
            refused.length ? part(refused.length === 1 ? 'The query it was refused for' : `The ${refused.length} queries it was refused for`, h('ul', { class: 'story' }, refused.map((x) => h('li', { text: x })))) : null,
            c.kind === 'latency' && c.effect_kind === 'measured' ? part('Compared with', h('p', { class: 'text text--prose', text: baselineLine(c.baseline_basis) })) : null,
            st.score && st.score.explanation ? more('The reasons the agent running the loop gave for keeping it (its own words)', h('p', { class: 'text text--prose', text: withoutMoney(st.score.explanation) })) : null,
                        st.regressions.length ? part(st.regressions.length === 1 ? 'The question that regressed' : `The ${st.regressions.length} questions that regressed`, h('ul', { class: 'story' }, st.regressions.map((r) => h('li', {}, link('question', r.qid, r.question || r.qid), `: passed ${r.base_attempts - r.base_failed} of ${r.base_attempts} tries before, failed ${r.candidate_failed} of ${r.candidate_attempts} with this candidate. `,
              r.failed_answer_key ? link('answer', r.failed_answer_key, 'Open a failing answer') : null, r.failed_judge_reason ? [' The judge said: “', r.failed_judge_reason, '”', wasCut(r.failed_judge_reason) ? ` ${CUT_NOTE}` : ''] : '')))) : null,
            c.why ? part('Why it went past a check', h('p', { class: 'lead2__say', text: `${cap(gateWords(c.gates))}.` }), more('The reason the agent running the loop gave (its own words)', h('p', { class: 'text text--prose', text: withoutMoney(c.why) }))) : null,
            part('What it changed, and why', c.summary ? h('p', { class: 'text text--prose', text: c.summary }) : missing(c.titled ? 'No summary was recorded with it. Its pull request describes the candidate.' : 'Its title and summary were not stored: an older run did not record them. The run’s reply or pull request describes the candidate.')),
            facts([['Kind', c.kind_label], ['Status', status(statusOf(c), candidateStatus(c))], ['Run', link('run', c.workflow_run_id, runName(c.workflow_run_id))],
              ['Built on', c.base_candidate_id ? link('candidate', c.base_candidate_id, `Kept candidate: ${candidateName(c.base_candidate_id)}`) : `The published model${c.base_version ? `, version ${c.base_version}` : ''}`],
              [isTrue(c.screened_on_focus) ? 'Right on its focus questions, try 1 and try 2' : 'Right over the whole set, try 1 and try 2', c.kind === 'quality' ? effectText(c) : null], ['Tokens per answer, before and with it', tokenChangeText(c)], ['Pull request', prLink(c).length ? h('span', {}, prLink(c)) : null], ['Published as', c.version]]),
            opt ? more(PREDICTED, h('p', { text: `${LATENCY_GOAL} ${FORECAST_METHOD}` }), optionFacts(opt), h('p', { class: 'lead2__say' }, link('option', opt.key, 'Open them'), ' for each query’s forecast time with them.')) : null,
            part('Its life', h('ol', { class: 'timeline timeline--dated' }, rs[1].map((e) => h('li', {}, h('span', { class: 'timeline__at', text: when(e.at) }),
              h('span', { class: 'timeline__label' }, EVENT_WORDS[e.event] || e.event, e.event === 'predicted' && METRIC_WORDS[e.metric] && secsChange(e.before, e.after) ? h('span', { class: 'timeline__detail', text: ` · ${METRIC_WORDS[e.metric] || ''}${secsChange(e.before, e.after)} (${BASIS_WORDS[e.basis] || e.basis})` }) : null,
                ['dropped', 'undecided'].includes(e.event) && reasonWords(e.reason) ? h('span', { class: 'timeline__detail', text: `: ${reasonWords(e.reason)}` }) : null, webUrl(e.pr_url) ? [' · ', ext(webUrl(e.pr_url), webUrl(e.pr_url))] : null, e.version ? ` · version ${e.version}` : ''),
              h('span', { class: 'timeline__status' }))), c.undecided ? h('li', {}, h('span', { class: 'timeline__at' }), h('span', { class: 'timeline__label', text: cap(candidateStatus(c)) }), h('span', { class: 'timeline__status' })) : null)))
        },
      }),
      tableBlock({
        kicker: 'The keep rule’s evidence', queries: () => [Q.evidence(id)], hideEmpty: true, open: { entity: 'question', key: 'qid' },
        what: 'For each target, each regression and each question that failed with the candidate: failures out of tries on the model it started from and with the candidate, pooled over every measurement of each, reruns included. A failure is an answer with a verdict that did not pass. Gained or lost is what the question did in the score: passed more, or fewer, of its tries with the candidate.',
        // `flip`: the earlier kept candidate this question's result undoes, by the title stored beside it.
        rows: ([rows]) => rows.map((e) => ({ ...e, part: (e.role === 'set_aside' ? setAsideWords(e.set_aside_why) : ROLE_WORDS[e.role]) || 'Failed with the candidate', base: `${e.base_failed} of ${e.base_attempts} failed`, cand: `${e.candidate_failed} of ${e.candidate_attempts} failed`, score: MOVED_WORDS[e.moved] || '', undoes: e.flip ? e.flip_title || e.flip : '' })),
        columns: [{ key: 'qid', label: 'Question', format: questionText }, { key: 'part', label: 'It is a' }, { key: 'split', label: 'Split' }, { key: 'score', label: 'In the score' }, { key: 'base', label: 'Before' }, { key: 'cand', label: 'With the candidate' }, { key: 'undoes', label: 'It undoes' }],
      }),
      tableBlock({
        kicker: 'Each query, before and with it', queries: () => [Q.candidatePairs(id), Q.names], hideEmpty: true, open: { entity: 'query', key: 'query_id' },
        what: `A latency candidate, query by query: each After replay (built and replayed) against the base replayed on the same server (beside it, or in the same run), else the candidate’s earlier baseline. The time is the typical (median) of the timed repeats; the range of its timed runs is the fastest to the slowest of them. ${plainOf('Noise band')} Rows changed means the two sides returned different rows: the data moved between them, or the candidate changed an answer. What answered it is where the candidate’s last timed call was answered from: a stored table, or live (raw data). Most time lost first, counted as often as the workload runs each query.`,
        rows: ([rows]) => rows.map((p) => ({ ...p, replay: measurementName(p.candidate_run_id), moved: pairWords(p) ?? (p.candidate_error ? `Failed: ${errorText(p.candidate_error)}` : p.base_error ? `The base failed: ${errorText(p.base_error)}` : ''),
          bands: [secsRange(p.base_min_ms, p.base_max_ms), secsRange(p.candidate_min_ms, p.candidate_max_ms)].map((x) => x ?? '–').join(' → '), rowsSame: p.base_ms == null || p.candidate_ms == null ? '' : isTrue(p.same_rows) ? 'Same' : 'Changed',
          answered: `${cap(servedFromWords(p.candidate_tier))}${p.candidate_tier && p.candidate_measured_on === 'live' ? ', timed live' : ''}`, passedOver: passedOver(p.candidate_skipped) })),
        columns: [{ key: 'query_id', label: 'Query' }, { key: 'replay', label: 'After' }, { key: 'moved', label: 'Before → with it' }, { key: 'bands', label: 'Range of its timed runs' }, { key: 'times_run', label: 'Runs in the workload', align: 'right' },
          { key: 'rowsSame', label: 'Rows' }, { key: 'answered', label: 'What answered it' }, { key: 'passedOver', label: 'Tables passed over, and why' }],
      }),
      block({
        kicker: 'Question by question', period: false, allowEmpty: true, reserve: 80, queries: () => [Q.changes(id)],
        what: 'Every question the keep rule read, on the model it started from and with the candidate, pooled over every try: fixed (failed every try before, passed every try with it), unchanged, unstable (passed some tries and failed others, on either side) or regressed. Counted by question, not by answer, because both sides answered the same questions.',
        headline: ([rows]) => changeLine(rows, questionText) || null,
        draw: ([rows], body) => (arr(rows).length ? put(body) : hide(body)),
      }),
      tableBlock({
        kicker: 'Each time the keep rule read it', queries: () => [Q.decisions(id)], hideEmpty: true,
        what: 'Each round, as the keep rule stored it. A round that asked for more runs named questions to rerun; the last round is the decision. The questions it aimed at are counted over every try of them so far. A round that reran only other questions shows the same counts as the round before, and says so. Gained, lost and net count working questions; the keep rule needs net above 0. Judgement names what asked the conductor to explain the trade.',
        rows: ([rows]) => rows.map((d, i) => ({ ...d, shown_round: Number(d.round) + 1, outcome: decisionWords(d), targets: [aimedAtLine(d), repeatedRound(d, rows[i - 1])].filter(Boolean).join(' '),
          churn: d.net == null ? '' : `+${d.gained} / −${d.lost}, net ${d.net > 0 ? '+' : ''}${d.net}`, judged: String(d.explain_triggers || '').split(',').filter(Boolean).map((k) => TRIGGER_WORDS[k] || k).join('; ') })),
        columns: [{ key: 'shown_round', label: 'Round' }, { key: 'at', label: 'When', format: when }, { key: 'outcome', label: 'Result' }, { key: 'churn', label: 'Gained / lost, net' }, { key: 'targets', label: 'The questions it aimed at' }, { key: 'regressions', label: 'Regressions' }, { key: 'judged', label: 'Judgement asked for' }, { key: 'explanation', label: 'The reason the agent running the loop gave', format: (v) => (v ? withoutMoney(v) : '') }],
      }),
      block({
        kicker: 'Its measurements', period: false, allowEmpty: true, reserve: 160, headline: null, queries: () => [Q.candidateRuns(id)],
        what: 'Every measurement the keep rule read for this candidate: the tries on the model it started from, its own tries, its reruns of chosen questions, the After check of every question with the kept changes, each After replay of it once built and published, and the baseline replayed beside each After replay on the same host, which that replay is compared with.',
        draw: (rs, body) => {
          const runs = arr(rs[0]).filter((r) => r.run_id)
          if (!runs.length) return hide(body)
          const at = new Map(runs.map((r) => [r.run_id, r.started_at]))
          const what = (r) => (r.role === 'beside_confirm' ? `The baseline replayed beside the After replay of ${clock(at.get(r.paired_with)) || r.paired_with}` : r.role === 'confirm' ? 'After: built and replayed' : r.role === 'baseline' ? 'The baseline it opened with' : r.role === 'candidate' ? 'Its own try' : '')
          put(body, plainTable(runs, [{ label: 'Measurement', cell: (r) => stamp(r.started_at, r.label) }, { label: 'What it is', cell: what }, { label: 'Result', cell: (r) => (r.kind === 'latency' ? (usable(r) ? latencyWords(r) : notMeasured(r)) : `${of(r.passed, r.questions) ?? 'Not scored'}${r.passed == null ? '' : ' right'}`) }], { open: (r) => ['measurement', r.run_id] }))
        },
      }),
      block({
        kicker: PREDICTED, period: false, allowEmpty: true, reserve: 60, headline: null, queries: () => [Q.options, Q.candidate(id), Q.forecastMeasured(id)],
        what: `Before any table was built, the planner simulated sets of tables and forecast each query’s time with them. ${OPTION_WHAT} The forecast against what was measured sets each query’s forecast beside its After replay. Both open closed: what was built, above, is what ran.`,
        draw: ([opts, cands, fm], body) => {
          const optionRows = (([rows, [c]]) => { const sim = tablesOf(rows, c)?.simulation_id; return sim ? rows.filter((o) => o.simulation_id === sim) : [] })([opts, cands])
          const forecastRows = (([rows]) => rows.map((f) => ({ ...f, replay: measurementName(f.candidate_run_id), forecast: secsChange(f.forecast_before_ms, f.forecast_ms) ?? '', measured: secsChange(f.base_ms, f.candidate_ms) ?? '',
          missed: f.miss_ms == null ? '' : `${Number(f.miss_ms) >= 0 ? '+' : '−'}${secs(Math.abs(f.miss_ms))}`, coverage: `${isTrue(f.forecast_covered) ? 'Covered' : 'Not covered'} · ${isTrue(f.answered_by_table) ? `answered by ${servedFromWords('database')}` : `answered ${servedFromWords(null)}`}` })))([fm])
          if (!optionRows.length && !forecastRows.length) return hide(body)
          const cols = (list) => list.map((c) => ({ label: c.label, cell: (r) => (c.format ? c.format(r[c.key]) : r[c.key]), num: c.align === 'right' }))
          put(body, optionRows.length ? more(`Every set of tables the simulator scored (${optionRows.length})`, optionsTable(optionRows)) : null,
            forecastRows.length ? more(`The forecast against what was measured (${forecastRows.length} queries)`, h('p', { class: 'lead2__say', text: 'For the tables this candidate proposed: the simulator’s forecast for each query beside what its After replay measured. Missed by is the measured time less the forecast; a large miss on a query a table answered means the forecast’s price of reading that table is wrong for this host. Covered is the forecast’s word that a stored table answers it; answered is whether one did. Largest miss first.' }),
              plainTable(forecastRows, cols([{ key: 'query_id', label: 'Query' }, { key: 'option', label: 'Tables' }, { key: 'replay', label: 'After' }, { key: 'forecast', label: 'Forecast, before → with it' }, { key: 'measured', label: 'Measured, before → with it' },
          { key: 'missed', label: 'Missed by' }, { key: 'coverage', label: 'Forecast · what happened' }]), { open: (r) => ['query', r.query_id] })) : null)
        },
      }),
    )),
  ]
}
// Where a run ran: each place its measurements say they ran (this machine, a host), else where the run says it ran.
// One word for a local run, whichever field said so: "This machine".
const isLocalHost = (host) => /^(localhost|127\.0\.0\.1|\[::1\])(:|$)/.test(host)
function runPlaces(w) {
  const hosts = String(w?.measured_hosts || '').split('|').filter(Boolean)
  if (!hosts.length) return w?.origin === 'hosted' ? 'Hosted' : 'This machine'
  const named = [...new Set(hosts.map((x) => (isLocalHost(x) ? 'This machine' : x)))]
  return named.length > 1 ? `${named.slice(0, -1).join(', ')} and ${named.at(-1)}` : named[0]
}
// Where a replay ran: this machine, or a host and its environment. A replay recorded before the host was says so.
const hostWords = (t) => (!t.measured_host ? 'Not recorded' : isLocalHost(t.measured_host) ? `This machine${t.measured_environment ? ` (${t.measured_environment})` : ''}`
  : `${t.measured_host}${t.measured_environment ? `, ${t.measured_environment}` : ''}`)
const spaced = (list) => String(list || '').split(',').filter(Boolean).join(', ')
const EVENT_WORDS = { open: 'Opened', kept: 'Kept', dropped: 'Tried, not kept', undecided: 'Undecided', predicted: 'Proposed, with its prediction',
  pr_opened: 'Pull request opened', merged: 'Merged', published: 'Published', reopened: 'Reopened' }
const BASIS_WORDS = { exact: 'measured', predicted: 'the simulator’s prediction', not_knowable: 'not knowable before it is built' }
// A judge's reason an older run stored only the start of.
const CUT_NOTE = '(Only the first 300 characters were stored: an older run cut the reason there.)'

// ---- One measurement ----
// The story first: what it measured, the score and the parts that add up to it, the answers that were not right. The
// whole list of answers and how it was measured wait, folded, below.
const fold = (summary, ...kids) => h('details', { class: 'detail' }, h('summary', { text: summary }), ...kids)
const measurementTitleOf = (id) => measurementTitle(names.measurement.get(id)?.label) || String(id)
const measurementSub = (id) => { const m = names.measurement.get(id); const r = m && names.run.get(m.workflow_run_id); return [r?.title, m ? when(m.started_at) : null].filter(Boolean).join(' · ') }
// The chips of the list of every answer: never a chip that would show none.
const ANSWER_FILTERS = [{ key: 'all', label: 'All', test: () => true }, { key: 'right', label: 'Right', test: (a) => verdictKey(a) === 'right' },
  { key: 'human', label: 'Judges disagreed', test: (a) => verdictKey(a) === 'human' },
  { key: 'wrong', label: 'Wrong', test: (a) => verdictKey(a) === 'wrong' }, { key: 'none', label: 'No verdict', test: (a) => verdictKey(a) === 'none' },
  { key: 'missed', label: 'A field was never returned', test: (a) => String(a.retrieval_group).startsWith('missed') }, { key: 'flipped', label: 'The other try disagreed', test: (a) => Boolean(a.flip_cause) }]
// A part of the line that adds up: a link that opens the list of every answer at that part.
function partLink(p) {
  if (!p.n) return p.text
  const tip = p.key === 'human' ? NEEDS_HUMAN : null
  return h('a', { href: '#', text: p.text, title: tip, onclick: (e) => {
    e.preventDefault()
    picked.set(ANSWERS, p.key)
    const fold = blockEl(ANSWERS)?.closest('details')
    if (fold) fold.open = true
    showBlock(ANSWERS)
    setTimeout(() => showInTable(document, ANSWERS, p.key), 400)
  } })
}
// Issues of questions this try did not get right (a diagnosis row names its question by qid).
const notRightHere = (issues, answers) => { const ok = new Set(arr(answers).filter((a) => verdictKey(a) === 'right').map((a) => a.qid)); return issues.filter((r) => !ok.has(r.qid)) }
function measurementPage(s) {
  const id = s.id
  // A replay has no answers and no diagnosis: its first block hides their folds once it knows the kind.
  const answersFold = fold('Every answer, with filters', blocks(
      tableBlock({
        kicker: ANSWERS, queries: () => [Q.answers(id)], hideEmpty: true, open: { entity: 'answer', key: 'key' },
        what: 'Each question answered once in this measurement, with the judge’s verdict, how much of what the right answer needs search returned, how long the agent took, its turns and the tokens it read (cache included). The other try disagreed means the second measurement of the same model gave a different verdict. Open a row for the answer itself.',
        rows: ([rows]) => rows.map((a) => ({ ...a, tokens: a.input_tokens, result: verdictText(a), flip: a.flip_cause ? `Yes: ${flipWords(a.flip_cause) || 'not classified'}` : '', search: searchShort(a), splitName: SPLIT_LEAD[a.split] || a.split })),
        filter: { label: 'Show', initial: 'all', none: (o) => `No answer in this measurement is ${o.label.toLowerCase()}.`, options: ANSWER_FILTERS },
        columns: [{ key: 'key', label: 'Question', format: answerName }, { key: 'splitName', label: 'Split' }, { key: 'result', label: 'Verdict' }, { key: 'search', label: 'Search returned' }, { key: 'flip', label: 'The other try disagreed' },
          { key: 'seconds', label: 'Took', format: (v) => dur(v) ?? '', align: 'right' }, { key: 'turns', label: 'Turns', format: (v) => v ?? '', align: 'right' }, { key: 'tokens', label: 'Tokens read', format: (v) => count(v) ?? '', align: 'right' }],
      }),
  ))
  const diagnosisFold = fold('What the diagnosis found', blocks(
      tableBlock({
        kicker: 'Diagnosed issues', queries: () => [Q.issues(id), Q.answers(id)], hideEmpty: true, open: { entity: 'question', key: 'qid' },
        what: 'What the diagnosis of this measurement’s wrong answers found: each issue in words, the kind of gap, who owns the fix, and the question it explains. A diagnosis reads both tries’ wrong answers; only the issues of answers this try did not get right are listed. The diagnosis prose is not stored; the run’s pull request or reply carries it.',
        // audit N-24: the diagnosis covers both tries, so a question this try got right is left out, and said so.
        cut: ([rows, ans]) => { const all = arr(rows), kept = notRightHere(all, ans); return kept.length < all.length ? `The diagnosis read the wrong answers of both tries: ${plural(new Set(all.map((r) => r.issue_id)).size, 'issue')} across ${plural(new Set(all.map((r) => r.qid)).size, 'question')}. Listed: the ${kept.length} for answers this try did not get right.` : null },
        rows: ([rows, ans]) => notRightHere(arr(rows), ans).map((r) => ({ ...r, issue: issueWords(r.issue_id), kind: GAP_WORDS[r.code] || cap(String(r.code || '').toLowerCase().replace(/[-_]/g, ' ')), who: OWNER[r.owner] || cap(String(r.owner || '').replace(/[-_]/g, ' ')) })),
        columns: [{ key: 'qid', label: 'Question', format: questionText }, { key: 'issue', label: 'Issue' }, { key: 'kind', label: 'Kind of gap' }, { key: 'who', label: 'Who fixes it' }],
      }),
  ))
  return [
    head({ crumbs: () => { const wf = names.measurement.get(id)?.workflow_run_id; return [['runs', null, 'Runs'], ...(wf ? [['run', wf, runName(wf)]] : [])] }, title: () => measurementTitleOf(id), sub: () => measurementSub(id) }),
    blocks(
      block({
        kicker: 'What it found', period: false, allowEmpty: true, reserve: 160, queries: () => [Q.measurement(id), Q.splits(id), Q.answers(id), Q.qualityHistory],
        what: 'One measurement: every question answered once and judged (quality), or every workload query timed (a replay). The parts of the score add up to every answer: an answer left for a person (the judges disagreed, or were not sure) is neither right nor wrong and is left out of the share right. Open a part to see its answers.',
        headline: ([[m]]) => {
          if (!m) return 'This measurement is not in the history.'
          // A voided measurement (R void --run) says so first: the history leaves it out of every number.
          if (voidedWords(m)) return voidedWords(m)
          // A replay where most queries failed timed the few that ran: no number (measured.malloy, usable_replay).
          if (m.kind === 'latency' && !usable(m)) return [b(notMeasured(m)), '. Its times, if any, are of the few queries that ran, so no run takes its number. The errors below say why.']
          if (m.kind === 'latency') return m.p50_ms == null ? 'This replay recorded no query time.' : [b(`Typical query ${secs(m.p50_ms)}`), `; the slowest 5% take ${secs(m.p95_ms)} or more, over ${plural(m.queries ?? 0, 'query', 'queries')}${m.failed ? `, ${m.failed} failed` : ''}.`]
          return m.passed == null ? 'No answer in this measurement was scored.' : [b(`${of(m.passed, m.questions)} answers right.`)]
        },
        draw: ([[m], sp, ans, qh], body) => {
          if (!m) return put(body, state('This measurement is not in the history this version of the app reads. It may have been recorded after this version was built.'))
          const whole = measurementOfTry(arr(qh), id)
          const place = tryPlace(whole, (i) => link('measurement', whole.tries[i], `Try ${i + 1}`))
          if (m.kind === 'latency') {
            answersFold.hidden = true
            diagnosisFold.hidden = true
            if (usable(m)) put(body, facts([['Under 1 second', pct(m.share_instant ?? 0)], ['Over 5 seconds', pct(m.share_slow ?? 0)], ['Failed', m.failed ? `${m.failed} of ${m.queries}` : 'None']]))
            return
          }
          const v = verdictParts(ans)
          put(body, ans.length ? h('p', { class: 'lead2__say adds-up' }, v.parts.flatMap((p, i) => [i ? ' + ' : '', partLink(p)]), ` = ${v.total} answers.`) : null,
            ans.length ? h('p', { class: 'lead2__say', text: measurementScoreLine(ans) }) : null,
            place ? h('p', { class: 'lead2__say' }, place) : null,
            groupsLine(sp) ? h('p', { class: 'lead2__say', text: groupsLine(sp) }) : null,
            measurementSearch(ans) ? h('p', { class: 'asked', text: measurementSearch(ans) }) : null)
        },
      }),
      block({
        kicker: 'The answers that were not right', period: false, allowEmpty: true, reserve: 160, queries: () => [Q.answers(id), Q.issues(id)],
        what: 'Each answer this measurement did not get right, with the cause Diagnose found and what search returned for it. A field was never returned means no call the agent made returned a field a right answer reads; the model’s descriptions are the likely fix. Its calls returned the fields means the agent had what it needed and built or read the answer wrong. Open one to see the answer beside the right one.',
        headline: ([rows]) => { const n = rows.filter((a) => verdictKey(a) !== 'right').length; return n ? null : 'Every answer was right.' },
        of: ([rows]) => { const n = rows.filter((a) => verdictKey(a) !== 'right').length; return n ? ` · ${n}` : '' },
        draw: ([rows, issues], body) => {
          const not = rows.filter((a) => verdictKey(a) !== 'right')
          if (!rows.length) return hide(body)
          if (!not.length) return
          body.closest('.block').dataset.guide = 'not-right'
          put(body, notRightTable(not, issues))
        },
      }),
    ),
    answersFold,
    fold('How it was measured', blocks(
      block({
        kicker: 'How it was measured', period: false, allowEmpty: true, reserve: 200, queries: () => [Q.measurement(id), Q.splits(id), Q.measurementIndex(id)],
        what: `The model it ran on, the agent and the judge, the turn limit, and what it took in time, turns and tokens. For a replay, what it cost the database. Each split's rate has a 95% confidence range: given how few questions there are, the true rate is likely inside it.`,
        headline: null,
        draw: ([[m], sp, kept], body) => {
          if (!m) return hide(body)
          put(body, facts([['Kind', m.kind === 'latency' ? 'Replay (query time)' : m.rerun != null ? `Rerun of chosen questions, round ${m.rerun}` : 'Every question answered and judged (quality)'],
            ['Model', m.draft ? `An editable copy of ${m.base_version || 'the published model'}, with the change` : m.test_package_words ? cap(m.test_package_words)
              : m.published != null && !isTrue(m.published) ? `Local ${m.base_version || 'model'}, not published` : m.base_version ? `${m.published == null ? 'Version' : 'Published version'} ${m.base_version}` : 'The published model'], ['Change', m.candidate_id ? link('candidate', m.candidate_id, candidateName(m.candidate_id)) : null],
            ['Which try', m.side ? `${cap(TRY[m.side] || m.side)} of the two on this model` : null], ['Questions it answered', m.kind === 'quality' ? selectionText(m) : null],
            ['Part of the set', m.parts > 1 ? `Part ${m.part} of ${m.parts}: this try measured the set in ${m.parts} parts, ${of(m.try_passed, m.try_questions) ?? 'not scored'}${m.try_passed == null ? '' : ' right'} over the whole try` : null],
            ['Started (UTC)', when(m.started_at)], ['Took', dur(m.seconds)], ['Agent turns', m.kind === 'quality' && m.turns_total != null ? `${count(m.turns_total)}${m.questions ? ` over ${plural(m.questions, 'answer')} (about ${countText(m.turns_total / m.questions)} each)` : ''}` : null], ['Agent tokens', m.kind === 'quality' && m.answerer_model != null ? (tokenWords(m.input_tokens, m.output_tokens) ? `${tokenWords(m.input_tokens, m.output_tokens)}${m.questions ? `, over ${plural(m.questions, 'answer')}` : ''}` : NO_TOKENS) : null],
            ['Agent', m.answerer_model], ['Judge', m.judge_model], ['Turn limit', m.max_turns], ['Search', m.retrieval_mode], ['Search index', searchIndexLine(arr(kept))], ['Ended as', m.status],
            ['Id', m.run_id], ['Stored as', [m.check_n != null ? `check ${m.check_n} of its run, try ${m.side === 'a' ? 1 : m.side === 'b' ? 2 : m.side}` : null, m.slice ? `slice ${m.slice}` : null, m.role ? ({ baseline: 'the model before the change', candidate: 'the model with a change', confirm: 'the published version' }[m.role] || m.role) : null].filter(Boolean).join('; ') || null]]))
          if (m.kind === 'quality' && m.answerer_model == null) put(body, missing('The agent, judge, turn limit and time were not stored: an older run did not record them.'))
          if (m.kind === 'latency' && usable(m)) put(body, part('What it cost the database', replayBytes(m)))
          const shown = sp.filter((x) => x.scored && x.split !== 'none')
          if (shown.length) put(body, part('Right, by split', h('div', { class: 'rates' }, shown.map((x) => rate(x.split === 'all' ? 'Every question' : SPLIT_LEAD[x.split] || x.split, x))),
            h('p', { class: 'missing', text: `${sp.some((x) => x.split === 'dev') ? 'Working questions are the ones the loop reads to choose a change. ' : ''}${sp.some((x) => x.split === 'holdout') ? `${HOLDOUT_WORDS} ` : ''}${sp.some((x) => x.split === 'test' && x.scored) ? 'Test questions are never used to decide: theirs is the honest number. ' : ''}The grey band is the 95% confidence range: the true rate is likely inside it.` })))
        },
      }),
    )),
    blocks(
      queryTimes(id, { hideEmpty: true }),
      tableBlock({
        kicker: 'Builds on the host', queries: () => [Q.hostBuilds(id), Q.hostBuildUnits(id)], hideEmpty: true,
        what: 'The builds the hosted package ran: its stored tables and its value indexes, newest first. A build that ran while this replay did may have slowed it. Counts are what each build made, kept from earlier, or could not make; what it could not make, and why, is listed under it. Empty counts mean the host listed the build without its plan.',
        headline: ([bs]) => { const n = bs.filter((x) => isTrue(x.overlaps_replay)).length; return n ? `${plural(n, 'build')} ran while this replay did.` : null },
        rows: ([bs, us]) => bs.map((x) => {
          const not = us.filter((u) => u.build_id === x.build_id && Number(u.settled) === 1)
          const n = (v) => (v == null ? '–' : v)
          return { ...x, during: isTrue(x.overlaps_replay) ? 'Yes' : x.overlaps_replay == null ? '' : 'No',
            took: x.build_ms != null ? dur(x.build_ms / 1000) : x.ended_at ? '' : 'Still running when listed',
            tables: `${n(x.sources_built)} built, ${n(x.sources_reused)} kept, ${n(x.sources_failed)} failed, ${n(x.sources_refused)} refused`,
            indexes: `${n(x.indexes_built)} built, ${n(x.indexes_reused)} kept, ${n(x.indexes_failed)} failed, ${n(x.indexes_skipped)} skipped`,
            notMade: not.map((u) => `${u.unit_kind === 'index' ? 'Index' : 'Table'} ${u.name}: ${u.outcome}${u.reason ? ` (${u.reason})` : ''}`).join('; ') || (x.error ? errorText(x.error) : '') }
        }),
        columns: [{ key: 'build_number', label: 'Build', align: 'right' }, { key: 'status', label: 'Status' }, { key: 'version', label: 'Started by version' },
          { key: 'started_at', label: 'Started', format: when }, { key: 'took', label: 'Took' }, { key: 'during', label: 'During this replay' },
          { key: 'tables', label: 'Tables' }, { key: 'indexes', label: 'Indexes' }, { key: 'notMade', label: 'Not made, and why' }],
      }),
    ),
    diagnosisFold,
  ]
}

// One measurement's answers that were not right, each with its verdict and what search did for it.
const notRightTable = (not, issues) => plainTable(not, [{ label: 'Question', cell: (a) => answerName(a.key) }, { label: 'Verdict', cell: verdictText }, { label: 'Why', cell: (a) => notRightReason(a, causeWords(arr(issues).filter((i) => i.qid === answerKey(a.key).qid), isHeldOut(answerKey(a.key).qid))) },
  { label: 'Split', cell: (a) => SPLIT_LEAD[a.split] || a.split || '' }], { open: (a) => ['answer', a.key], limit: 15, attrs: (a) => ({ 'data-qid': a.qid }) })
// What search did for one answer, in the search outcome's words: how its own calls got it the fields of one way to answer.
const searchShort = (a) => (a.search_outcome ? cap(searchStatusLabel(a.search_outcome)) : a.retrieval_group === 'not_scored' || !a.retrieval_group ? '' : 'Not judged')
// The search sentence of one measurement, from its answers' own calls: the one sentence, in questions, over the
// working questions (each answer's search_outcome, search_rank and search_ranked_by). Null when no answer was read.
function measurementSearch(rows) {
  const mine = arr(rows).filter((a) => a.search_outcome && (a.split || 'dev') === 'dev')
  if (!mine.length) return null
  const n = (k) => mine.filter((a) => a.search_outcome === k).length
  return searchSentence({ questions: n('first_search') + n('later_search') + n('listing') + n('never'), by_first_search: n('first_search'),
    on_first_source: mine.filter((a) => a.search_outcome === 'first_search' && Number(a.search_rank) === 1).length, by_later_search: n('later_search'),
    by_listing_only: n('listing'), never_returned: n('never'), no_route: n('no_route'), not_judged: n('undecided'),
    ranked: [...new Set(mine.map((a) => a.search_ranked_by).filter(Boolean))].join(','),
    picked: [...new Set(mine.map((a) => a.search_picked_by).filter(Boolean))].join(',') })
}

// ---- A golden, shown to the person ----
const show = (v) => (v === null || v === undefined ? '(empty)' : typeof v === 'number' ? v.toLocaleString('en-US', { maximumFractionDigits: 4 }) : typeof v === 'object' ? JSON.stringify(v) : String(v))
// A golden's value or a derivation's rows: one row as label and value pairs, several as a table, anything else as text.
function valueView(value) {
  if (value === null || value === undefined) return missing('No value is stored.')
  const isRow = (r) => r && typeof r === 'object' && !Array.isArray(r)
  if (Array.isArray(value) && value.length && value.every(isRow)) {
    if (value.length === 1) return facts(Object.entries(value[0]).map(([k, v]) => [k, show(v)]))
    return plainTable(value, Object.keys(value[0]).map((k) => ({ label: k, cell: (r) => show(r[k]), num: value.every((r) => typeof r[k] === 'number') })), { limit: 20 })
  }
  if (Array.isArray(value) && !value.length) return missing('No rows.')
  if (isRow(value)) return facts(Object.entries(value).map(([k, v]) => [k, show(v)]))
  return h('pre', { class: 'text', text: typeof value === 'string' ? value : JSON.stringify(value, null, 2) })
}
const EFFECTIVE_STATUS_WORDS = { verified: 'verified', needs_review: 'needs review', provisional: 'provisional: nobody has checked it', repaired: 'corrected during a run, not reviewed yet' }
const REPAIRED_NOTE = 'This right answer was corrected during a run, and a person has not reviewed the correction yet.'
const isRefusal = (r) => ['unanswerable', 'refusal'].includes(r?.kind)
/** The right answer's value as a person reads it: "5,819", or a table for rows. */
function rightValue(r) {
  if (isRefusal(r)) return h('p', { class: 'right__value right__value--text', text: 'To say the data cannot answer this question, and why. An answer that gives a number is wrong.' })
  const v = parse(r.value_json)
  const said = readableValue(v)
  return said != null ? h('p', { class: 'right__value', text: said }) : valueView(v)
}
// The set's own definitions (set.json `conventions`), from its newest stored revision.
const conventionsOf = (meta) => (parse(meta?.set_json) || {}).conventions || []
/** The right answer, then who settles it and how it was worked out, then a note when it was corrected and not reviewed. */
const rightAnswer = (r, conventions = []) => (r ? [rightValue(r), isRefusal(r) ? h('p', { class: 'asked', text: 'Worked out from the raw data, without the model.' })
  : h('div', { 'data-settled': r.authority || 'data' }, settledLines(r, conventions).map((text) => h('p', { class: 'asked', text }))),
  r.status === 'repaired' && r.review_decision == null ? h('p', { class: 'missing', text: REPAIRED_NOTE }) : null]
  : missing('This question has no right answer recorded, so no answer to it could be scored.'))
/**
 * How the right answer was worked out, folded: its query (and the second one a repair ran), what the agent that checked it ran, what the judge
 * accepts, and the golden's details. The judge compares an answer's result with the value, never its query.
 */
/** What the judge accepts: the rubric's notes, the readings it takes as right, how close a figure must be, and the named wrong answers. */
function rubricView(rubric) {
  const r = rubricParts(rubric)
  if (!r) return null
  const list = (title, rows) => (rows.length ? [h('h4', { text: title }), h('ul', { class: 'story' }, rows.map((text) => h('li', { text })))] : null)
  return part('What the judge accepts', r.notes ? h('p', { class: 'text text--prose', text: r.notes }) : null,
    list('Right readings', r.readings), r.tolerance ? h('p', { class: 'lead2__say', text: r.tolerance }) : null, list('Wrong answers it names', r.traps))
}
function workedOut(r) {
  if (!r) return null
  const g = parse(r.golden_json) || {}
  const rec = parse(r.record_json) || {}
  const showRows = r.agree !== true
  // The record says the two ways were compared, and the second way's query is not stored: said, never "Both agree".
  const secondLost = r.canonical_query && !r.verify_query && r.agree !== null && r.agree !== undefined
  const way = (title, text, rows) => h('div', {}, h('h4', { text: title }), text ? h('pre', { class: 'text', text }) : missing('No query is stored.'),
    rows === undefined ? null : [h('p', { class: 'missing', text: 'It returned:' }), valueView(rows)])
  const rest = Object.fromEntries(Object.entries(g).filter(([k]) => !['verification', 'verifiedBy', 'evidence', 'rubric', 'mustState'].includes(k)))
  return more('How it was worked out',
    h('p', { class: 'lead2__say', text: 'The right answer is fixed ahead of time. A query gives its value, on the model, on the raw data, or on both, and an agent that did not write it checks it with queries of its own. Where the model and the raw data disagree, a person decides. The judge compares an answer’s result with this value; it never compares query text.' }),
    r.canonical_query || r.verify_query ? h('div', { class: 'pair' }, way(r.verify_query ? 'First way' : 'The query', r.canonical_query, showRows && rec.truthRows ? rec.truthRows : undefined), r.verify_query ? way('Second way', r.verify_query, showRows ? rec.verifyRows ?? null : undefined) : null) : null,
    arr(rec.confirmation?.checks).length ? part('What the agent that checked it ran', h('ul', { class: 'story' }, arr(rec.confirmation.checks).map((c) => h('li', {}, h('pre', { class: 'text', text: String(c.query || '') }), h('p', { class: 'missing', text: `It shows: ${c.shows ?? ''}` }))))) : null,
    secondLost ? h('p', { class: 'missing', 'data-second-way': 'not-stored', text: SECOND_WAY_NOT_STORED }) : null,
    r.agreement_note ? h('p', { class: 'missing', text: `The comparison says: ${r.agreement_note}.` }) : null,
    arr(g.evidence).length ? part('Why the data cannot answer it', h('ul', { class: 'story' }, arr(g.evidence).map((e) => h('li', {}, h('pre', { class: 'text', text: String(e.query || '') }), h('p', { class: 'missing', text: `It returned: ${e.result ?? ''}` }))))) : null,
    rubricView(g.rubric),
    more('Details of the golden', facts([['Revision', r.revision], ['Kind', r.kind], ['Status', EFFECTIVE_STATUS_WORDS[r.status] || r.status], ['Worked out on', day(r.derived_at)], ['True of the data as of', r.data_as_of && r.data_as_of !== r.derived_at ? day(r.data_as_of) : null],
      ['Reviewed', r.review_decision ? `A person ${r.review_decision}ed it${r.reviewer ? ` (${r.reviewer})` : ''}${r.reviewed_at ? ` on ${day(r.reviewed_at)}` : ''}` : null], ['Worked out in', r.truth_package]]),
    Object.keys(rest).length ? h('pre', { class: 'text', text: JSON.stringify(rest, null, 2) }) : null))
}

// ---- One answer ----
// A question's answers over time, oldest first: the measurements of every question, then the reruns the keep rule
// made, folded. `key` marks one answer as this one. `cands` are the changes that aimed at the question.
const isRerun = (a) => a.measurement_rerun != null
function answerTimeline(rows, key = null) {
  const old = [...rows].sort((x, y) => new Date(x.measured_at) - new Date(y.measured_at))
  const row = (a) => h('li', { class: a.key === key ? 'is-this' : null }, h('span', { class: 'timeline__at', text: when(a.measured_at) }),
    h('span', { class: 'timeline__label' }, a.key === key ? h('strong', { text: `${measurementTitle(a.measurement_label) || 'This measurement'} (this answer)` }) : link('answer', a.key, measurementTitle(a.measurement_label) || a.run_id)),
    h('span', { class: 'timeline__status', text: verdictText(a) }))
  const full = old.filter((a) => !isRerun(a))
  const reruns = old.filter(isRerun)
  return [full.length ? h('ol', { class: 'timeline timeline--dated' }, full.map(row)) : null,
    reruns.length ? more(`Reruns the keep rule made to compare the model before and with a change (${reruns.length})`, h('ol', { class: 'timeline timeline--dated' }, reruns.map(row))) : null]
}
/** The changes that aimed at a question, each with whether it was kept: "Quality change 2 (kept)". */
const aimedAt = (evidence, cands) => arr(evidence).map((e) => { const c = arr(cands).find((x) => x.candidate_id === e.candidate_id); return { id: e.candidate_id, wf: names.candidate.get(e.candidate_id)?.workflow_run_id || String(e.candidate_id).replace(/_c\d+$/, ''), kept: c ? isKept(c) : null } })
const changeLink = (x) => [h('a', { href: store.linkTo('candidate', x.id), 'data-candidate': x.id, text: candidateName(x.id).split(':')[0] }), x.kept === true ? ' (kept)' : x.kept === false ? ' (not kept)' : '']
/** The story of one answer in a sentence or two: what a change did about it, and the answer at the latest measurement. */
function answerStory(a, rows, evidence, cands, qh) {
  const full = rows.filter((x) => !isRerun(x)).sort((x, y) => new Date(x.measured_at) - new Date(y.measured_at))
  const right = verdictKey(a) === 'right'
  const changes = aimedAt(evidence, cands)
  const out = []
  if (!right) {
    const later = changes.filter((x) => x.wf >= a.workflow_run_id)
    if (later.length) out.push(later.flatMap((x, i) => [i ? ', then ' : '', changeLink(x)]), ' aimed to fix this question. ')
    // The latest measurement is all its tries; a link to it opens its first try's answer.
    const m = latestMeasurement(sortAt(qh))
    const tries = m ? m.tries.map((id) => full.find((x) => x.run_id === id)).filter(Boolean) : []
    const last = tries[0] || full.at(-1)
    if (last && !tries.some((x) => x.key === a.key) && last.key !== a.key && new Date(last.measured_at) > new Date(a.measured_at)) {
      const right = tries.filter((x) => verdictKey(x) === 'right').length
      out.push('At the latest measurement (', link('answer', last.key, when(last.measured_at)), `, ${String(last.measurement_label || 'the latest model').replace(/ · try \d+ of \d+$/, '')}) it was `,
        tries.length > 1 ? b2(right === tries.length ? (tries.length === 2 ? 'right in both tries' : `right in all ${numberWord(tries.length)} tries`) : right ? `right in ${right} of ${tries.length} tries` : `not right in any of its ${numberWord(tries.length)} tries`) : b2(verdictWords(last)), '.')
    } else if (!later.length) out.push('No later measurement asked it again.')
  } else {
    const before = full.filter((x) => new Date(x.measured_at) < new Date(a.measured_at) && verdictKey(x) !== 'right')
    const first = before[0]
    if (first) out.push('Before, it was ', b2(verdictWords(first)), ' (', link('answer', first.key, when(first.measured_at)), `, ${first.measurement_label || 'an earlier model'}). `)
    const earlier = changes.filter((x) => x.wf <= a.workflow_run_id)
    if (first && earlier.length) out.push(earlier.flatMap((x, i) => [i ? ', then ' : '', changeLink(x)]), ' aimed to fix it.')
    if (!first) out.push('It was right at every earlier measurement too.')
  }
  return out
}
const verdictWords = (a) => ({ right: 'right', wrong: 'wrong', human: `left for a person to decide, because ${humanWhy(a)}`, none: 'given no verdict' }[verdictKey(a)])
// What each transcript step is, as its summary line.
const TRANSCRIPT_KIND = {
  init: () => 'The session started: its model and tools',
  text: (m) => (m.role === 'user' ? 'Asked' : 'Wrote'),
  thinking: () => 'Reasoned',
  tool_use: (m) => `Called ${String(m.tool || 'a tool').replace(/^mcp__[^_]+__/, '')}`,
  tool_result: (m) => `${isTrue(m.is_error) ? 'Failed' : 'Got back'}${m.tool ? ` from ${String(m.tool).replace(/^mcp__[^_]+__/, '')}` : ''}`,
  result: () => 'Its final answer',
}
const NO_TEXT = 'This recording has no text for this question.'
// An answer measured before routes were written, or on a model version whose routes nobody has written.
const NO_ROUTE_STORED = 'This record holds no route for this question on this model version.'
const hasText = (qid) => Boolean(names.question.get(qid)?.question)
/** A question's tries on this answer's model version, and what they read as: a failure is said in the bad tone. */
const seriesLine = (s) => (s ? h('p', { class: 'story-line', 'data-series': s.reading }, `${seriesTriesLine(s)} `, s.failure ? tone(seriesReadingLine(s), 'bad') : b2(seriesReadingLine(s))) : null)
function answerPage(s) {
  const key = String(s.id)
  const { run, qid } = answerKey(key)
  return [
    head({ crumbs: () => { const wf = names.measurement.get(run)?.workflow_run_id; return [['runs', null, 'Runs'], ...(wf ? [['run', wf, runName(wf)]] : []), ['measurement', run, measurementTitleOf(run)]] }, title: () => questionText(qid),
      sub: () => (named && !hasText(qid) ? NO_TEXT : `Measured ${names.measurement.get(run)?.label || 'in this measurement'}, ${when(names.measurement.get(run)?.started_at)}`) }),
    blocks(
      block({
        kicker: 'The verdict', period: false, allowEmpty: true, reserve: 300, queries: () => [Q.answer(key), Q.keyHistory(qid), Q.setMeta],
        what: 'The outcome of this try and the first sentence of the judge’s reason, then the agent’s answer beside the right answer. The right answer is fixed ahead of time; the judge compares the answer’s result with it. A right value reached another way than the right answer expects is right, and says so. A wrong answer says how it was wrong.',
        headline: ([[a]]) => {
          if (!a) return 'This answer is not in the history.'
          // The judge's word for the right answer is 'golden': the headline uses the page's word (the full reasoning keeps its own).
          const first = a.judge_reason ? firstSentence(a.judge_reason)[0].replace(/\b(the )?golden\b/gi, (m, the) => (the ? `${the}right answer` : 'the right answer')) : ''
          return [b(`${tryOutcomeWords(a) || cap(verdictWords(a))}.`), first ? ` ${first}` : '']
        },
        draw: ([[a], revs, [meta]], body) => {
          if (!a) return put(body, state('This answer is not in the history this version of the app reads. It may have been recorded after this version was built.'))
          const scoredOn = revs.find((r) => String(r.revision) === String(a.golden_revision)) || revs[0]
          body.closest('.block').dataset.guide = 'answer-verdict'
          // The headline quotes the judge's first sentence. Those are the judge's words, so ?check=1 must not read a
          // "null" in them as a value the page failed to draw (a judge wrote "32,620 for null" of a null group).
          body.closest('.block').querySelector('.block__title')?.setAttribute('data-code', '')
          put(body, verdictKey(a) === 'human' ? h('p', { class: 'missing', text: NEEDS_HUMAN }) : null,
            h('div', { class: 'pair pair--answer', 'data-guide': 'answer-pair' },
              h('div', {}, h('h4', { text: 'The agent’s answer' }), a.answer_text ? h('div', { class: 'text text--prose text--md' }, markdown(a.answer_text)) : missing(a.turns == null ? 'The answer’s text was not stored: an older run did not record it.' : 'The agent gave no answer: it was cut off or it errored.')),
              h('div', {}, h('h4', { text: 'The right answer' }), rightAnswer(scoredOn, conventionsOf(meta)), workedOut(scoredOn))))
        },
      }),
      block({
        kicker: 'What the right answer rests on, what search returned, what the queries used', period: false, allowEmpty: true, reserve: 220,
        queries: () => [Q.answer(key), Q.keyHistory(qid), Q.goldenAuthority(qid), Q.routes(key), Q.needs(key), Q.searchTargets(key), Q.searchHits(key), Q.queries(key), Q.setMeta],
        what: 'Up to three lists. An answer measured before routes and each query were recorded has only the middle one: what search returned. What the right answer rests on: who settles it, each term it uses and where its definition comes from, and each way to answer it on the model version this answer was measured on, by the source it starts from. What search returned of the fields one of those ways needs. What the agent’s queries used: the source, the joins and the fields of each query it ran, and whether its final query took one of those ways.',
        headline: ([[a]]) => { const s = a && answerSearch(a); return s ? (s.key === 'short' ? [b(`Search: ${s.label}.`)] : `Search: ${s.label}.`) : null },
        draw: ([[a], revs, auths, routes, needs, targets, hits, queries, [meta]], body) => {
          if (!a) return hide(body)
          body.closest('.block').dataset.guide = 'answer-needs'
          const rev = (rows) => rows.find((r) => String(r.revision) === String(a.golden_revision)) || rows[0]
          const golden = parse(rev(revs)?.golden_json) || {}
          const authority = authorityWords(rev(auths)?.authority)
          const terms = restsOn({ ...golden, kind: rev(revs)?.kind }, routes, conventionsOf(meta))
          const ways = routesBySource(routes)
          const search = answerSearch(a)
          const stale = staleRoutes(a)
          const rows = neededRows(needs, targets, hits)
          // Only a miss marks a field search did not return as a failure. With nothing to find or no
          // check, the list is the fields of the nearest route, folded, and one not returned is no failure.
          const missed = !search || search.key === 'short'
          const needList = h('ul', { class: 'needs' }, rows.map((r, i) => h('li', { 'data-need': needs[i].need }, tone(r.found === true ? '✓ ' : r.found === false ? (missed ? '✗ ' : '– ') : '? ', r.found === true ? 'good' : r.found === false && missed ? 'bad' : 'quiet'), h('strong', { text: r.name }), h('span', { class: 'needs__say', text: ` ${r.text}` }))))
          const check = routeCheckWords(a, routes)
          const searchParts = [search ? h('p', { class: 'lead2__say', 'data-search': search.key }, b2(`${cap(search.label)}: `), `${search.words}.`) : null,
            rows.length ? (missed && !rows.every((r) => r.found === true && !r.docs) ? needList : more('Show each field of the route search came closest to', needList)) : null]
          // A record made before routes and each query were stored holds neither for this answer: the block is what
          // search returned and nothing else, under a heading that says so.
          if (!authority && !terms.length && !routes.length && !queries.length && !stale && !check) {
            kickerSay(body, 'What search returned')
            body.closest('.block').dataset.parts = 'search'
            return put(body, searchParts)
          }
          put(body,
            part('What the right answer rests on',
              authority ? h('p', { class: 'lead2__say', 'data-rests': 'authority' }, 'Who settles it: ', b2(authority), '.') : null,
              terms.length ? h('ul', { class: 'needs', 'data-rests': 'terms' }, terms.map((r) => h('li', {}, h('strong', { text: r.term }), h('span', { class: 'needs__say', text: `: ${r.text}` })))) : null,
              ways.length ? ways.map((w) => h('div', { 'data-route-source': w.source }, h('h4', { text: `Starting from ${w.source}` }),
                h('ul', { class: 'needs' }, w.routes.map((r) => h('li', {}, h('span', { text: `It reads ${readsLine(r)}.` }), r.stateWords ? [' ', tone(`${r.stateWords}${r.why ? ` (${r.why})` : ''}.`, 'bad')] : null, more('The query', h('pre', { class: 'text', text: r.query })))))))
                : routes.length ? (terms.length ? null : missing(`${cap(answerSearch({ retrieval_state: a.retrieval_state })?.words || 'No way to answer it is stored')}.`))
                  : missing(NO_ROUTE_STORED),
              // Stale routes are a finding against the set, said beside the routes and never as a search status.
              stale ? h('p', { class: 'lead2__say', 'data-stale-routes': 'yes' }, tone(`${cap(stale.label)}: `, 'bad'), `${stale.words}.`) : null),
            part('What search returned', searchParts),
            part('What the queries used',
              queries.length ? h('ol', { class: 'calls', 'data-queries': String(queries.length) }, queries.map((q) => h('li', {}, isTrue(q.failed) ? tone(queryRunLine(q), 'bad') : queryRunLine(q), q.query ? more('The query', h('pre', { class: 'text', text: q.query })) : null)))
                : missing(a.final_query ? 'This record did not store each query of this answer. Its final query is under “More about this answer”.' : 'No query of this answer is stored: it ran none.'),
              check ? h('p', { class: 'lead2__say', 'data-route-check': a.route_check }, `${cap(check)}.`) : null))
        },
      }),
      block({
        kicker: 'This question over time', period: false, allowEmpty: true, reserve: 140, queries: () => [Q.answer(key), Q.questionAnswers(qid), Q.questionCandidates(qid), Q.candidates, Q.qualityHistory],
        what: 'Every measurement that asked this question, oldest first, with its verdict, and the changes that aimed to fix it. Reruns are extra answers the keep rule asked for to compare the model before and with a change; they are folded. Open one to compare.',
        headline: null,
        draw: ([[a], rows, ev, cands, qh], body) => (body.closest('.block').dataset.guide = 'answer-over-time', rows.length > 1 ? put(body, a ? seriesLine(seriesOf(rows, a)) : null, a ? h('p', { class: 'story-line' }, answerStory(a, rows, ev, cands, qh)) : null, answerTimeline(rows, key), h('p', { class: 'lead2__say' }, link('question', qid, 'The question’s own page'), ': its right answer and how it did over time.')) : put(body, h('p', { class: 'lead2__say' }, link('question', qid, 'The question’s own page')))),
      }),
    ),
    fold('More about this answer: the agent’s query, every call it made, the judge’s full reasoning', blocks(
      block({
        kicker: 'The agent’s query, and the judge’s full reasoning', period: false, allowEmpty: true, reserve: 200, headline: null, queries: () => [Q.answer(key)],
        what: 'The last Malloy query the agent ran, the judge’s reason in full as it wrote it, and what the answer took.',
        draw: ([[a]], body) => {
          if (!a) return hide(body)
          put(body, part('The agent’s query', a.final_query ? h('pre', { class: 'text', text: a.final_query }) : missing('The agent ran no query that succeeded, or an older run did not store it.')),
            part('The judge’s full reasoning', a.judge_reason ? [fullText(a.judge_reason), wasCut(a.judge_reason) ? missing(CUT_NOTE) : null] : missing(a.no_golden ? 'The judge was not asked: the question had no right answer to compare with.' : 'The judge recorded no reason.')),
            part('Details', facts([['Measurement', link('measurement', a.run_id, measurementTitleOf(a.run_id))], ['Split', SPLIT_LEAD[a.split] || a.split], ['Took', dur(a.seconds)], ['Turns', a.turns], ['Tool calls', a.tool_calls],
              ['Agent tokens', tokenWords(a.input_tokens, a.output_tokens)], ['The judge doubted the right answer', a.doubted ? 'Yes' : null], ['The other try disagreed', a.flip_cause ? flipWords(a.flip_cause) || 'Yes' : null], ['Verdict as stored', a.verdict], ['Id', a.key]])))
        },
      }),
      block({
        kicker: 'Every call it made', period: false, allowEmpty: true, reserve: 200, queries: () => [Q.toolCalls(key), Q.searchTargets(key), Q.searchHits(key)],
        what: 'Each tool call the answerer made, in order. Under each search, each search target, then what came back for it: the sources in the order they arrived and, within each, that target’s matches, best first. ✓ marks a thing the right answer needs. The order is the ranking: search sends no score. Sources that matched no target are listed after the targets.',
        headline: ([calls]) => (calls.length ? [b(plural(calls.length, 'call')), `: ${plural(calls.filter((c) => c.tool === 'get_context').length, 'search', 'searches')}, ${plural(calls.filter((c) => c.tool === 'execute_query').length, 'query', 'queries')}${calls.some((c) => c.error) ? `, ${plural(calls.filter((c) => c.error).length, 'error')}` : ''}.`] : null),
        draw: ([calls, targets, hits], body) => {
          if (!calls.length) return put(body, missing('No call of this answer is stored: it was measured before search and tool calls were recorded, and its run folder was not loaded again.'))
          const ents = (seq, i) => {
            const mine = hits.filter((x) => Number(x.seq) === Number(seq) && Number(x.target_index) === i)
            const bySource = new Map()
            for (const x of mine) { if (!bySource.has(x.source)) bySource.set(x.source, []); bySource.get(x.source).push(x) }
            return [...bySource.entries()].map(([src, xs]) => h('li', {}, h('b', { text: src }), ': ', ...xs.flatMap((x, k) => [k ? ', ' : '', x.is_required ? tone(`✓ ${x.entity_id.split(':').slice(2).join(':')}`, 'good') : x.entity_id.split(':').slice(2).join(':') || x.entity_kind])))
          }
          put(body, h('ol', { class: 'calls' }, calls.map((c) => {
            let args = {}
            try { args = JSON.parse(c.arguments || '{}') } catch { args = {} }
            if (c.tool !== 'get_context') {
              return h('li', {}, h('b', { text: c.tool }), c.error ? [' · ', tone(`failed: ${c.error}`, 'bad')] : '',
                args.query ? more('The query', h('pre', { class: 'text', text: args.query })) : null)
            }
            const ts = targets.filter((t) => Number(t.seq) === Number(c.seq))
            const loose = hits.filter((x) => Number(x.seq) === Number(c.seq) && hitUnmatched(x) && x.entity_kind === 'source')
            return h('li', {}, h('b', { text: 'get_context' }), ` · ${SEARCH_MODE[c.mode] || 'searched'}`, c.entities_returned != null ? ` · ${plural(Number(c.entities_returned), 'result')} back` : '',
              c.error ? [' · ', tone(`failed: ${c.error}`, 'bad')] : '',
              c.unmeasured ? missing('Its response was not recorded, so what came back is unknown.') : null,
              ts.length ? h('ul', {}, ts.map((t) => h('li', {}, targetLine(t), h('ul', {}, ents(c.seq, Number(t.target_index)))))) : null,
              loose.length ? h('p', { class: 'lead2__say', text: `Sources that came back for no target, in order: ${loose.map((x) => x.source).join(', ')}.` }) : null)
          })))
        },
      }),
      block({
        kicker: 'The transcript', period: false, allowEmpty: true, reserve: 120, queries: () => [Q.messages(key)],
        what: 'Everything the answerer wrote, called and was shown, in order. Each call is under its tool’s name with what it sent; each result is what the answerer saw, so a result too large to show it is the note it got instead. Open a step to read it.',
        headline: ([ms]) => { const n = new Set(ms.map((m) => m.seq)).size; return n ? `${plural(n, 'step')}.` : null },
        draw: ([ms], body) => {
          if (!ms.length) return put(body, missing('No transcript of this answer is stored: it was measured before transcripts were recorded, and its run folder was not loaded again.'))
          const steps = new Map()
          for (const m of ms) { if (!steps.has(m.seq)) steps.set(m.seq, { ...m, text: '' }); steps.get(m.seq).text += m.text || '' }
          put(body, h('ol', { class: 'transcript' }, [...steps.values()].map((m) => {
            const say = TRANSCRIPT_KIND[m.kind] ? TRANSCRIPT_KIND[m.kind](m) : m.kind
            const short = m.kind === 'text' || m.kind === 'result'
            // The transcript keeps a reasoning step's place, and usually not its text.
            if (!m.text) return h('li', {}, h('b', { text: say }), m.kind === 'thinking' ? ' (its text is not in the transcript)' : ' (empty)')
            return h('li', {}, short ? [h('b', { text: say }), h('pre', { class: 'text text--prose', text: m.text })]
              : more(say, h('pre', { class: 'text', text: m.text })))
          })))
        },
      }),
    )),
  ]
}

// ---- The set ----
const SET_EVENT = { added: (e) => `${plural(e.n, 'question')} added${sourceWords(e.source) ? `: ${sourceWords(e.source).replace(/^The logs/, 'from the logs').replace(/^Written/, 'written')}` : ''}`, retired: (e) => `${plural(e.n, 'question')} retired (kept, no longer measured)`,
  selected_again: (e) => `${plural(e.n, 'question')} selected again`, golden_revised: (e) => `${plural(e.n, 'key')} derived again (a new revision)`, golden_accepted: (e) => `${plural(e.n, 'key')} accepted in review`, golden_rejected: (e) => `${plural(e.n, 'key')} rejected in review` }
// ---- Questions ----
// Every question and its golden, on the Quality page under the summary.
function questionsTable() {
  const is = (...ss) => (q) => ss.includes(q.effective_status)
  const unusable = (q) => q.state === 'selected' && !isScored(q)
  return tableBlock({
    kicker: QUESTIONS, queries: () => [Q.questions], open: { entity: 'question', key: 'qid' }, pageSize: 10,
    what: 'One row for each question: its split, whether it is measured, the status of its right answer, who settles it, what its value rests on, and how often it was answered right. Open one for its right answer and every answer to it.',
    rows: ([rows]) => rows.map((q) => ({ ...q, settles: authorityWords(q.golden_authority) || '', right: q.answers_scored ? `${q.answers_right} of ${q.answers_scored}` : 'Never scored', restsOn: restsOnWords(q.golden_verified_by), measured: q.state === 'selected' ? 'Yes' : 'No: retired' })),
    empty: 'This package has no questions yet. A sample-logs run adds the questions people asked.',
    note: (on) => (on.key === 'unusable' ? 'These questions are measured, but their golden is not verified, so no answer to them is scored. Open one to see its golden and what to do.' : null),
    filter: { label: 'Show', initial: 'all', none: (o) => `No question is in “${o.label}”.`,
      options: [{ key: 'all', label: 'All', test: () => true }, { key: 'needs_review', label: 'Right answer needs review', test: is('needs_review', 'repaired') }, { key: 'verified', label: 'Right answer verified', test: is('verified') }, { key: 'repaired', label: 'Right answer corrected, not reviewed', test: is('repaired') }, { key: 'unusable', label: 'Not scored', test: unusable },
        { key: 'unanswerable', label: 'Right answer is a refusal', test: (q) => ['refusal', 'unanswerable'].includes(q.golden_kind) }, { key: 'retired', label: 'Retired', test: (q) => q.state === 'retired' }] },
    columns: [{ key: 'qid', label: 'Question', format: questionText }, { key: 'split', label: 'Split', format: (v) => SPLIT_NAME[v] || v }, { key: 'measured', label: 'Measured' }, { key: 'effective_status_label', label: 'Right answer' },
      { key: 'settles', label: 'Who settles it' }, { key: 'restsOn', label: 'Its value rests on' }, { key: 'right', label: 'Right, of scored answers' }],
  })
}
function questionPage(s) {
  const qid = String(s.id)
  return [
    head({ crumbs: () => [['quality', null, 'Quality'], ['quality-questions', null, 'Questions']], title: () => questionText(qid), sub: () => (named && !hasText(qid) ? NO_TEXT : null) }),
    blocks(
      block({
        kicker: 'The right answer', period: false, allowEmpty: true, reserve: 200, queries: () => [Q.question(qid), Q.keyHistory(qid), Q.setMeta],
        what: 'The right answer to this question, fixed ahead of time. Who settles it depends on the question: the data, the model’s own definition, a definition or a figure a person gave, or nobody. The judge compares each answer’s result with it. Open “How it was worked out” for the queries and what the judge accepts.',
        headline: ([[q], revs]) => {
          if (!q && !revs.length) return 'This recording has no right answer for this question.'
          const no = q ? notScored(q, revs[0]) : null
          return no ? [b(`Not scored: ${no.why}`), '.'] : null
        },
        draw: ([[q], revs, [meta]], body) => {
          const no = q ? notScored(q, revs[0]) : null
          put(body, no ? h('p', { class: 'asked' }, 'What to do: ', withCode(no.todo)) : null, rightAnswer(revs[0], conventionsOf(meta)), workedOut(revs[0]),
            revs.length > 1 ? more(`${plural(revs.length - 1, 'earlier right answer')} for this question`, revs.slice(1).map((r) => h('div', { class: 'key' }, h('p', { class: 'lead2__say', text: `Revision ${r.revision}, worked out ${day(r.derived_at) || ''}` }), rightValue(r)))) : null)
        },
      }),
      block({
        kicker: 'How it did', period: false, allowEmpty: true, reserve: 200, queries: () => [Q.questionAnswers(qid), Q.questionCandidates(qid), Q.candidates],
        what: 'Every measurement that asked this question, oldest first, with its verdict, and the changes that aimed to fix it. Reruns are extra answers the keep rule asked for to compare the model before and with a change; they are folded. Open one for the answer beside the right answer.',
        headline: ([rows]) => { const sc = rows.filter((a) => a.passed != null || a.verdict); return rows.length ? (sc.length ? [b(`Right in ${sc.filter((a) => verdictKey(a) === 'right').length} of ${plural(sc.length, 'answer')}.`)] : `Answered ${plural(rows.length, 'time')}, never scored.`) : 'No measurement has answered this question yet.' },
        draw: ([rows, ev, cands], body) => {
          if (!rows.length) return put(body, state('No measurement has answered this question yet. The next quality run that measures the set answers it, if its right answer can be scored.'))
          const changes = aimedAt(ev, cands)
          put(body, changes.length ? h('p', { class: 'lead2__say' }, changes.flatMap((x, i) => [i ? ', then ' : '', changeLink(x)]), changes.length === 1 ? ' aimed to fix it.' : ' aimed to fix it.') : null, answerTimeline(rows))
        },
      }),
    ),
    blocks(block({
      kicker: 'At each search check', period: false, allowEmpty: true, reserve: 120, headline: null, queries: () => [Q.questionSearch(qid)],
      what: 'This question at every search check, oldest first: what was checked (the model before any change, or a change), whether search found what the question needs, the searches sent and what came back first. No answer run is paid for a search check: it sends again the searches an answer run already sent.',
      draw: ([rows], body) => {
        // A record with no search check has nothing to list: the block is left out.
        if (!arr(rows).length) return hide(body)
        put(body, plainTable(sortAt(rows), [{ label: 'When', cell: (r) => when(r.started_at) },
          { label: 'What was checked', cell: (r) => (isTrue(r.is_base) ? link('run', r.workflow_run_id, 'The model before any change') : link('candidate', r.candidate_id, candidateName(r.candidate_id))) },
          { label: 'Search', cell: (r) => tone(cap(searchStatusLabel(r.status)), searchTone(r.status)) },
          { label: 'Searches sent', cell: (r) => r.searches || 'None' },
          { label: 'What came back first', cell: (r) => String(r.first_hits || '').split(', ').filter(Boolean).map(entityName).join(', ') || 'Nothing' },
          { label: 'Why it was not found', optional: true, cell: (r) => (searchFound(r.status) ? '' : r.causes ? cap(searchCauseWords(r.causes)) : cap(searchStatusWords(r.status))) }]),
        h('p', { class: 'lead2__say' }, link('quality-search', null, 'The Search page'), ': every question at the latest search check.'))
      },
    })),
    blocks(block({
      kicker: 'What search ranked for it', period: false, allowEmpty: true, reserve: 160, headline: null, queries: () => [Q.questionRanked(qid), Q.questionSearch(qid)],
      what: 'For each search the agent sent at a search check (the newest, or the one you choose from those that hold a trace), every field the model server ranked for each target, in the server’s own order: how close in meaning it was (cosine), its keyword score (BM25), its rank on each of those two lists, and whether the response served it. It is the server’s own trace, which the search check asks for and keeps. A needed field is one a right way to answer the question reads.',
      draw: ([rows, checks], body) => {
        // A record with no search check has nothing to say; one with a check and no trace says so in one line.
        if (!arr(checks).length) return hide(body)
        const have = traceChecks(arr(rows))
        if (!have.length) return put(body, missing(NO_TRACE))
        // Each check that holds a trace for this question is a choice, the newest first: the same call can be read
        // with no model picking and with the model.
        const KICKER = 'What search ranked for it'
        const bar = h('div', { class: 'chips', 'data-table': KICKER }, h('span', { class: 'chips__label', text: 'Search check' }))
        const holder = h('div')
        const paint = () => {
          const t = traceTables(arr(rows), picked.get(KICKER))
          bar.querySelectorAll('button').forEach((x) => x.setAttribute('aria-pressed', String(x.dataset.key === t.check_run)))
          const judged = t.picking === 'judged'
          const columns = [{ label: 'Rank', cell: (r) => String(r.fused_rank), num: true },
            { label: 'Field', cell: (r) => h('div', null, h('strong', { text: r.field_name }), isTrue(r.needed) ? tone(' needed', 'watch') : '',
              r.doc ? h('div', { class: 'lead2__say', text: r.doc }) : '',
              r.rule_sentences && !judged ? h('div', { class: 'lead2__say', text: `Not indexed (the word “${r.rule_words}” files it as a rule): ${r.rule_sentences}` }) : '') },
            { label: 'Cosine', cell: (r) => (r.cosine == null ? '' : Number(r.cosine).toFixed(4)), num: true },
            { label: 'Cosine rank', cell: (r) => (r.cosine_rank == null ? '' : String(r.cosine_rank)), num: true },
            { label: 'BM25', cell: (r) => (r.bm25 == null ? '' : Number(r.bm25).toFixed(4)), num: true },
            { label: 'Keyword rank', cell: (r) => (r.keyword_rank == null ? '' : String(r.keyword_rank)), num: true },
            ...(judged ? [{ label: 'Picked by the model', cell: (r) => (isTrue(r.picked_by_model) ? 'Yes' : 'No') }] : []),
            { label: 'Served', cell: (r) => (isTrue(r.served) ? tone(servedWords(r), 'good') : h('span', { title: cutWords(r.cut_by), text: servedWords(r) })) }]
          holder.replaceChildren()
          put(holder, h('p', { class: 'lead2__say', 'data-trace-check': t.check_run, text: `${measurementName(t.check_run)}. ${judged ? 'The server’s model picked the fields of these answers.' : 'No model picked the fields of these answers: the server served each target’s top 3 measures and top 5 dimensions.'}` }),
            ...t.tries.flatMap((tr) => tr.calls.flatMap((c) => c.targets.map((g) => part(`Try ${tr.attempt}, call ${c.seq}: ${traceTargetTitle(g)}`, [
              h('p', { class: 'lead2__say', text: traceWhy(g) }), plainTable(traceRows(g.rows), columns)])))))
        }
        for (const c of have) bar.append(h('button', { type: 'button', class: 'chip', 'data-key': c.check_run, title: measurementName(c.check_run), onclick: () => (picked.set(KICKER, c.check_run), paint()) }, traceCheckName(c), h('span', { text: `${when(c.started_at)} · model ${String(c.model_version ?? '').slice(0, 8)}` })))
        put(body, have.length > 1 ? bar : null, holder)
        paint()
      },
    })),
    fold('Details: where it came from, the tries that disagreed, the diagnosis', blocks(
      block({
        kicker: 'Where it came from', period: false, allowEmpty: true, reserve: 100, headline: null, queries: () => [Q.question(qid), Q.keyHistory(qid)],
        what: 'How the question is used, where it came from, and the status of its golden.',
        draw: ([[q], revs], body) => (q ? put(body, facts([['Split', q.split ? `${SPLIT_LEAD[q.split] || q.split}` : null], ['What that means', q.split === 'holdout' ? HOLDOUT_WORDS : q.split === 'dev' ? 'The loop reads working questions, and their right answers, to choose a change.' : null], ['Measured', q.state === 'selected' ? 'Yes' : 'No: retired'], ['Came from', sourceWords(q.source)],
          ['Asked in the logs', q.asks ? `${plural(q.asks, 'time')}${q.users ? ` by ${plural(q.users, 'user')}` : ''}` : null], ['First and last asked', q.first_seen ? `${day(q.first_seen)} to ${day(q.last_seen)}` : null],
          ['Golden status', q.effective_status_label], ['Id', q.qid]])) : put(body, missing(`This recording holds answers to this question but no row describing it. Its id is ${qid}.`))),
      }),
      tableBlock({
        kicker: 'Runs where the two tries disagreed on it', queries: () => [Q.questionFlips(qid)], hideEmpty: true, open: { entity: 'run', key: 'workflow_run_id' },
        what: 'Each time the two tries on one model gave this question different verdicts, with the class the classifier gave it and who fixes that.',
        rows: ([rows]) => rows.map((f) => ({ ...f, verdicts: `${verdictWord(f.verdict_a)} → ${verdictWord(f.verdict_b)}`, why: `${cap(flipWords(f.cause) || 'not classified')}${f.dimension ? ` (${f.dimension})` : ''}`, who: OWNER[f.owner] || f.owner || '' })),
        columns: [{ key: 'workflow_run_id', label: 'Run', format: runName }, { key: 'verdicts', label: 'Try 1 → try 2' }, { key: 'why', label: 'Why' }, { key: 'who', label: 'Who fixes it' }],
      }),
      tableBlock({
        kicker: 'What the diagnosis said about it', queries: () => [Q.questionIssues(qid)], hideEmpty: true, open: { entity: 'measurement', key: 'run_id' },
        what: 'Each issue a diagnosis attached to this question: the kind of gap and who owns the fix.',
        rows: ([rows]) => rows.map((r) => ({ ...r, issue: issueWords(r.issue_id), kind: GAP_WORDS[r.code] || cap(String(r.code || '').toLowerCase().replace(/[-_]/g, ' ')), who: OWNER[r.owner] || cap(String(r.owner || '').replace(/[-_]/g, ' ')) })),
        columns: [{ key: 'run_id', label: 'Measurement', format: measurementName }, { key: 'issue', label: 'Issue' }, { key: 'kind', label: 'Kind of gap' }, { key: 'who', label: 'Who fixes it' }],
      }),
    )),
  ]
}

// ---- Latency ----
// Where a replayed query was answered from (words.js servedFromWords), with the stored table's name when one did.
// A stored_table that only names where it was served from (database, storage) is not a table's name: it is left out.
const answeredBy = (t) => (t.error ? '' : t.stored_table ? `${cap(servedFromWords(t.served_tier || (['database', 'storage'].includes(t.stored_table) ? t.stored_table : 'database')))}${['database', 'storage'].includes(t.stored_table) ? '' : `: ${t.stored_table}`}` : cap(servedFromWords(null)))
// A bar from `from` to `to` on a track that ends at `max`: a share of time, or the range of a query's timed runs.
const bar = (from, to, max, cls = '') => h('span', { class: `bar ${cls}`, 'aria-hidden': 'true' }, h('i', { style: { left: `${max ? (from / max) * 100 : 0}%`, width: `${max && to > from ? Math.max(1.5, ((to - from) / max) * 100) : 0}%` } }))
// The goal of the latency loop, in the words every latency page and run story uses.
// The goal of the latency loop, in one sentence. The rules, with this package's values, are on the Latency page.
const LATENCY_GOAL = 'The goal: a faster typical query (p50), faster slow queries (p95) and fewer runs over 1 second, with every answer unchanged and table builds within the build budget.'
// How the simulator forecasts, said once, on a candidate's page.
const FORECAST_METHOD = 'The simulator forecasts each workload query with and without the tables. A query a table answers is priced at the time to read that table; any other query keeps its replayed time. Each query counts as often as the workload runs it.'
const slowWords = (o) => secs(o.slow_query_ms ?? 1000)
const shareChange = (before, after) => (before == null || after == null ? null : `${pct(before)} → ${pct(after)}`)
const cadence = (o) => (o.refreshes_per_day == null ? null : o.refreshes_per_day === 1 ? 'Once a day' : o.refreshes_per_day === 24 ? 'Every hour' : o.refreshes_per_day > 1 ? `${Math.round(o.refreshes_per_day * 10) / 10} times a day` : `Every ${Math.round(1 / o.refreshes_per_day)} days`)
const sizeWords = (n) => bytes(n)
// A short time: "0.34 s" under a minute, "3 min 22 s" over it.
const span = (ms) => (ms == null ? null : ms < 60000 ? secs(ms) : dur(ms / 1000))
/** An option's build time for one refresh, and its day's total against the budget. */
function buildWords(o) {
  if (o.build_ms_per_day == null) return null
  if (!o.build_ms_per_day && !o.build_ms) return 'Nothing to build'
  const one = o.build_ms == null ? '' : `${span(o.build_ms)} a refresh; `
  const budget = o.max_build_ms_per_day == null ? '' : ` of the ${dur(o.max_build_ms_per_day / 1000)} a day budget`
  return `${one}${span(o.build_ms_per_day)} a day${budget}`
}
/** What one refresh of an option's tables costs the database: its time and the bytes it reads. */
function buildCost(o) {
  if (o.build_ms == null || (!o.build_ms && !o.build_bytes)) return null
  return [span(o.build_ms), bytes(o.build_bytes) && `${bytes(o.build_bytes)} read`].filter(Boolean).join(', ')
}
/** A set of tables' forecast for the whole workload: "typical query 1.08 s → 0.62 s, slowest 5% 4.17 s → 2.10 s, runs over 1 s 30% → 5%". */
const forecastWords = (o) => [secsChange(o.p50_before_ms, o.p50_after_ms) && `typical query ${secsChange(o.p50_before_ms, o.p50_after_ms)}`, secsChange(o.p95_before_ms, o.p95_after_ms) && `slowest 5% ${secsChange(o.p95_before_ms, o.p95_after_ms)}`,
  shareChange(o.slow_share_before, o.slow_share_after) && `runs over ${slowWords(o)} ${shareChange(o.slow_share_before, o.slow_share_after)}`].filter(Boolean).join(', ')
/** What a replay cost the database: its time, and its bytes only when the database reported them. */
function replayBytes(m) {
  const time = ['Database time, one run of each query', span(m.total_ms)]
  if (!m.bytes_recorded) return facts([time])
  return [facts([time, ['Bytes read, one run of each query', bytes(m.bytes_once)], ['Bytes read a day', bytes(m.bytes_weighted)]]), m.bytes_recorded < m.queries ? missing(`The database reported bytes for ${m.bytes_recorded} of ${m.queries} queries.`) : null]
}
// A change another run decided after its own run's facts were filled (a confirm written in another folder): its row
// says so (candidate_shown.facts_pending).
const CHANGE_FACTS_PENDING = 'This change was decided again after its facts were filled: another run recorded an event of it on a machine that holds that run only. Until its facts are filled again, its status and effect here may be out of date. python3 fill_facts.py over the whole record fills them.'
// A hosted run's own facts are written as it goes; those that need the target's other runs are not (record.write_facts).
const FACTS_PENDING = 'Some of this run’s facts are not filled yet: it was recorded on a machine that holds its own run only, or filling them failed. Until they are, a number or state worked out from other rows (each kept change’s number, the current search check, the recently asked window) may be missing or out of date. python3 fill_facts.py over the whole record fills them.'
/** What became of a simulated option, and why it was or was not chosen. `beside`: the other options of its simulation;
 * when they are given and none of them was chosen, nothing was chosen over it. */
function optionOutcome(o, beside = null) {
  if (isTrue(o.hand_written) && !isTrue(o.chosen)) return o.option === 'baseline' ? 'The model as it is, with no table: what every set of tables is compared with.' : 'Not one of the sets a run chooses from: it needs a source the model does not have, which a person writes. The run wrote it down by hand to predict it.'
  if (isTrue(o.chosen)) return `Chosen by a change: ${writerStatus(o) || 'a change wrote it'}.`
  if (o.infeasible_because) return `Not chosen: ${plainReason(o.infeasible_because).replace(/^./, (c) => c.toLowerCase())}.`
  if (o.feasible === 'false' || o.feasible === 'no') return 'Not chosen: it could not be built.'
  if (o.option === 'baseline') return 'The model as it is, with no table: what every set of tables is compared with.'
  const slow = noForecastGain(o)
  if (slow) return `Not chosen: ${slow}`
  if (beside && !beside.some((x) => isTrue(x.chosen))) return 'No change has written it.'
  return 'Not chosen: another set of tables was predicted faster, or as fast with fewer tables.'
}
const optionName = (key) => String(key ?? '').split('|').slice(1).join('|') || String(key ?? '')
const optionRow = (o, _, beside) => ({ ...o, builds: spaced(o.kind), over: spaced(o.source), p50: secsChange(o.p50_before_ms, o.p50_after_ms) || '', p95: secsChange(o.p95_before_ms, o.p95_after_ms) || '',
  slow: shareChange(o.slow_share_before, o.slow_share_after) || '', build: buildWords(o) || '', cost: buildCost(o) || '', refreshed: o.option === 'baseline' ? '' : cadence(o) || '', size: sizeWords(o.stored_bytes) || '', outcome: optionOutcome(o, beside) })
const OPTION_COLUMNS = [{ key: 'key', label: 'Tables', format: optionName }, { key: 'builds', label: 'What it stores or builds' }, { key: 'over', label: 'Over these sources' }, { key: 'covered', label: 'Queries a table answers', align: 'right' },
  { key: 'p50', label: 'Typical query (p50), before → after' }, { key: 'p95', label: 'Slowest 5% (p95), before → after' }, { key: 'slow', label: 'Runs over 1 second, before → after' },
  { key: 'build', label: 'Build time, against the budget' }, { key: 'cost', label: 'Build cost, one refresh (time, bytes read)' }, { key: 'refreshed', label: 'Refreshed' }, { key: 'size', label: 'Stored size' }, { key: 'outcome', label: 'Chosen or not, and why' }]
/** One simulation's option rows as a table, the model as it is first: each row opens the option's page. */
const optionsTable = (rows) => plainTable(rows.map(optionRow).sort((x, y) => (y.option === 'baseline') - (x.option === 'baseline')),
  OPTION_COLUMNS.map((c) => ({ label: c.label, cell: (r) => (c.format ? c.format(r[c.key]) : r[c.key]), num: c.align === 'right' })), { open: (r) => ['option', r.key] })
/** The newest simulation's option rows (`by_option` lists the newest first). */
const newestOptions = (opts) => arr(opts).filter((o) => o.simulation_id === proposedOptions(arr(opts))[0].simulation_id)
const OPTION_WHAT = `Every set of tables the simulator scored in the same simulation. A stored copy keeps a source as it is and reads it from a table; a rollup stores a measure already added up by a few fields. The times are forecasts for the whole workload, before and after. Build time is one refresh, and a day of refreshes against the budget. Chosen means this candidate wrote it. ${FORECAST_METHOD}`
/** Every fact of one option: what it builds, what it is predicted to do, and what a refresh costs. */
const optionFacts = (o) => facts([['Tables', optionWords(o.option)], ['Its id', o.option], ['What it stores or builds', spaced(o.kind)], ['Over these sources', spaced(o.source)], ['Rolled up by', spaced(o.grain)], ['Measures kept', spaced(o.measures)],
  ['Queries a table answers', o.covered], ['Queries predicted faster', o.faster_queries],
  ['Typical query (p50), before → after', secsChange(o.p50_before_ms, o.p50_after_ms)], ['Slowest 5% (p95), before → after', secsChange(o.p95_before_ms, o.p95_after_ms)], [`Runs over ${slowWords(o)}, before → after`, shareChange(o.slow_share_before, o.slow_share_after)],
  ['Build time, against the budget', buildWords(o)], ['Refreshed', o.option === 'baseline' ? null : cadence(o)], ['One refresh reads', o.build_ms ? bytes(o.build_bytes) : null],
  ['Database time a day with it (its queries and its builds)', o.warehouse_ms_per_day == null ? null : span(o.warehouse_ms_per_day)], ['Bytes read a day with it (its queries and its builds)', bytes(o.warehouse_bytes_per_day)], ['Stored size', sizeWords(o.stored_bytes)]])
const LATEST = Symbol('the newest replay')
/** One replay's queries, the one that takes the largest share of its time first. `id` is a replay, or LATEST. */
function queryTimes(id, { hideEmpty = false } = {}) {
  const KICKER = 'Where the time goes, query by query'
  return block({
    kicker: KICKER, period: false, allowEmpty: true, reserve: 420, queries: () => (id === LATEST ? [Q.latestTimings] : id ? [Q.timings(id)] : []),
    what: `Each workload query, replayed cold (no result cache), one at a time, ${rule('timed_repeats')} times. Its time is the median of those; the range is the fastest to the slowest of them. ${plainOf('Noise band')} Share of time is the query’s time, multiplied by how often the workload runs it, out of the replay’s total. Bytes read, when the database reports it, is what it read to answer the query once and over a day of the workload. Answered by names the stored table that answered it, or says it ran live (raw data). Open a query for its text, its time in every replay and whether it can get faster.`,
    headline: (rs) => {
      const rows = rs[0] || []
      if (!rows.length) return null
      const top = rows.slice(0, 10).reduce((n, t) => n + (t.share || 0), 0)
      const stored = rows.filter((t) => t.stored_table).length
      const failed = rows.filter((t) => t.error).length
      return [id === LATEST && rows[0].run_id ? `In the newest replay, ${measurementName(rows[0].run_id)}: ` : '', b(plural(rows.length, 'query', 'queries')), rows.length > 10 ? `; the 10 that take the most time take ${pct(top)} of it. ` : '. ', stored ? `${stored} answered from a stored table` : 'None was answered from a stored table', failed ? `; ${failed} failed.` : '.']
    },
    draw: (rs, body) => {
      const rows = rs[0] || []
      body.closest('.block').dataset.guide = 'replay-queries'
      if (!rows.length) return hideEmpty ? hide(body) : put(body, state('No replay has been measured for this package yet, so there is no query to list. A measure-latency or improve-latency run records one.'))
      const counted = rows.some((t) => t.times_run != null)
      const known = bytesKnown(rows.map((t) => t.bytes))
      const weighed = known !== 'none'
      const maxBand = Math.max(...rows.map((t) => t.max_ms ?? t.median_ms ?? 0), 1)
      const maxShare = Math.max(...rows.map((t) => t.share || 0), 1e-9)
      const filters = [{ key: 'all', label: 'All', test: () => true }, { key: 'slow', label: 'Slowest 10', pick: (list) => [...list].filter((t) => t.median_ms != null).sort((a, z) => z.median_ms - a.median_ms).slice(0, 10) },
        { key: 'errored', label: 'Failed', test: (t) => Boolean(t.error) }, { key: 'stored', label: 'Answered from a stored table', test: (t) => Boolean(t.stored_table) }]
      const holder = h('div')
      const chips = h('div', { class: 'chips' }, h('span', { class: 'chips__label', text: 'Show' }))
      const choose = (f) => (f.pick ? f.pick(rows) : rows.filter(f.test))
      const paint = () => {
        const on = filters.find((f) => f.key === (picked.get(KICKER) ?? 'all')) || filters[0]
        chips.querySelectorAll('button').forEach((x) => x.setAttribute('aria-pressed', String(x.dataset.key === on.key)))
        const list = choose(on)
        holder.replaceChildren(list.length ? plainTable(list, [
          // Query text is code: the page check reads `!= null` in it as a value the page failed to fill.
          { label: 'Query', cell: (t) => h('code', { class: 'qline', text: queryLine(t) }) },
          counted ? { label: 'Runs in the workload', cell: (t) => t.times_run ?? '', num: true } : null,
          { label: 'Median time', cell: (t) => secs(t.median_ms) ?? '', num: true },
          { label: 'Range of its timed runs (fastest to slowest)', cell: (t) => (t.max_ms == null && t.min_ms == null ? '' : t.min_ms == null ? secsRange(null, t.max_ms) : h('span', { class: 'withbar' }, bar(t.min_ms, t.max_ms ?? t.median_ms, maxBand, 'bar--band'), secsRange(t.min_ms, t.max_ms))) },
          { label: 'Share of the replay’s time', cell: (t) => shareCell(t.share, maxShare, t.share) },
          weighed ? { label: 'Bytes read, one run', cell: (t) => bytesCell(t.bytes), num: true } : null,
          weighed ? { label: 'Bytes read a day', cell: (t) => bytesCell(t.weighted_bytes), num: true } : null,
          { label: 'Answered by', cell: answeredBy },
          { label: 'Error', optional: true, cell: (t) => errorText(t.error) },
        ], { open: (t) => ['query', t.query_id], limit: 25, attrs: (t) => ({ 'data-query': t.query_id }) }) : state(on.key === 'stored' ? 'No query in this replay was answered from a stored table: every one ran live (raw data).' : on.key === 'errored' ? 'No query failed in this replay.' : 'No query to show.'))
      }
      for (const f of filters.filter((x) => x.key === 'all' || choose(x).length)) chips.append(h('button', { type: 'button', class: 'chip', 'data-key': f.key, onclick: () => (picked.set(KICKER, f.key), paint()) }, f.label, h('span', { text: String(choose(f).length) })))
      put(body, counted ? null : h('p', { class: 'missing', text: 'How often the workload runs each query was not stored with this replay (an older run did not record it), so each query counts once.' }),
        known === 'some' ? h('p', { class: 'missing', text: SOME_BYTES_NOTE }) : null, chips, holder)
      paint()
    },
  })
}
// Why no table of an option answers a query, in a few words.
const notCovered = (o) => o.missed_because || 'its tables are over another source, or keep other fields than this query reads'
// A change's short name, "Latency change 1", for a set of tables it chose.
const shortChange = (id) => candidateName(id).split(':')[0]
const queryTitles = new Map()
function queryPage(s) {
  const id = String(s.id)
  const latest = (rows) => rows.at(-1)
  const top = head({ crumbs: () => [['latency', null, 'Latency'], ['latency-queries', null, 'Queries']], title: () => queryTitles.get(id) || id })
  return [
    top,
    blocks(
      block({
        kicker: 'What happened to it', period: false, allowEmpty: true, reserve: 200, queries: () => [Q.query(id)],
        what: 'The query’s time at the first replay that ran it and at the latest, and what answers it now: a stored table, or the raw data (live). A time is the middle of three cold runs. Its text, and its time in every replay, are below.',
        headline: ([rows]) => {
          const t = latest(rows)
          if (!t) return 'This query is not in any recorded workload.'
          if (t.error) return [b('It failed'), ` at the latest replay: ${errorText(t.error)}`]
          const first = rows[0]
          const change = rows.length > 1 ? `${secsChange(first.median_ms, t.median_ms)} from the first replay to the latest` : `${secs(t.median_ms)} at its only replay`
          return [b(`${cap(change)}.`), ` ${t.stored_table ? 'A stored table answers it now.' : 'It still runs live, on the raw data.'}${rows.every((r) => r.stable !== false) ? ' Its rows were the same every time.' : ''}`]
        },
        draw: ([rows], body) => {
          const t = latest(rows)
          body.closest('.block').dataset.guide = 'query-story'
          if (!t) return put(body, h('p', { class: 'lead2__say' }, 'No replay in this recording ran it. ', link('latency-queries', null, 'Every query that was replayed'), ' is on the Queries page.'))
          const text = rows.findLast((r) => r.query_text)?.query_text
          queryTitles.set(id, text && text.trim().length <= 70 ? text.trim() : queryShort({ ...t, query_text: text }) || id)
          const name = top.querySelector('h1')
          if (name) name.textContent = queryTitles.get(id)
          put(body, plainTable(rows, [{ label: 'Replay', cell: (r) => stamp(r.measured_at, measurementTitle(r.measurement_label) || '') || r.run_id }, { label: 'Time', cell: (r) => secs(r.median_ms) ?? '', num: true },
            { label: 'Range of its timed runs', cell: (r) => secsRange(r.min_ms, r.max_ms) ?? '' }, { label: 'Answered by', cell: answeredBy }, { label: 'Where it ran', cell: hostWords }, { label: 'Error', optional: true, cell: (r) => errorText(r.error) }], { open: (r) => ['measurement', r.run_id] }),
            more('Its text, and its facts', text ? h('pre', { class: 'text', text }) : missing('Its text was not stored: these replays are older ones that did not record it.'),
              facts([['Reads the source', t.source_name], ['Runs in the workload', t.times_run], ['Share of the latest replay’s time', t.share == null ? null : pct(t.share)],
                ['Bytes read, one run', bytes(t.bytes)], ['Bytes read a day', bytes(t.weighted_bytes)], ['Rows changed between repeats', t.stable === false ? 'Yes: its answer is not stable' : null], ['Id', t.query_id]])))
        },
      }),
    ),
    fold('Could it get faster, and every call each replay sent', blocks(
      block({
        kicker: 'Can this query get faster?', period: false, allowEmpty: true, reserve: 220, queries: () => [Q.query(id), Q.optionRows(id), Q.options],
        what: `For this one query: its forecast time with each set of tables the newest simulation scored. A set covers the query when one of its tables can answer it; otherwise it runs live (raw data), and the row says why. The set a candidate wrote is marked as chosen. An older simulation stored how many queries a set of tables covers and not which ones: for it, the sets of tables over this query’s source are listed instead, and one of them may not cover it.`,
        headline: ([rows, pred]) => {
          if (!rows.length) return null
          const { mine, byHand } = queryForecasts(pred)
          const faster = (o) => o && isTrue(o.covered) && o.saves_ms > 0
          const person = faster(byHand[0]) ? [b(`It could, with a source a person writes: ${secsChange(byHand[0].before_ms, byHand[0].predicted_ms)} predicted`), `. ${mine.length ? 'None of the sets of tables the simulator proposed is predicted to make it faster. ' : ''}The source is ${spaced(byHand[0].option_source)}, which the model does not have yet.`] : null
          if (!mine.length && person) return person
          if (!mine.length) return 'The simulations so far did not store each query’s predicted time.'
          const covering = mine.filter((o) => isTrue(o.covered))
          // Two changes may choose the same set: the one that was kept speaks for it.
          const chosen = mine.filter((o) => isTrue(o.chosen)).sort((x, y) => Number(/^kept/i.test(writerStatus(y) || '')) - Number(/^kept/i.test(writerStatus(x) || '')))[0]
          const best = covering.filter(faster).sort((a, z) => a.predicted_ms - z.predicted_ms)[0]
          if (faster(chosen)) return [b(`Yes: ${secsChange(chosen.before_ms, chosen.predicted_ms)} predicted`), ` with the tables ${chosen.candidate_id ? shortChange(chosen.candidate_id) : 'a change'} chose.`]
          if (chosen && best) return [b('Not with the chosen set of tables'), `: no table ${chosen.candidate_id ? shortChange(chosen.candidate_id) : 'the change'} chose makes it faster. ${optionWords(best.option)} is predicted to take it from ${secs(best.before_ms)} to ${secs(best.predicted_ms)}.`]
          if (best) return [b(`It could: ${secsChange(best.before_ms, best.predicted_ms)} predicted`), ` with ${optionWords(best.option).replace(/^[A-Z]/, (x) => x.toLowerCase())}, which no change chose.`]
          if (person) return person
          // A query a stored table already answers is not "not faster": say what answers it now (readthrough T-19).
          const now = rows.at(-1)
          if (now?.stored_table) return [b('It already reads a stored table'), `: ${secs(now.median_ms)} at the latest replay. No set of tables simulated is predicted to make it faster than that.`]
          return [b('Not with any set of tables simulated'), covering.length ? ': the tables that could answer it are not predicted faster than running it live.' : `: none of the ${plural(mine.length, 'set of tables', 'sets of tables')} builds a table that answers it.`]
        },
        draw: ([rows, pred, opts], body) => {
          if (!rows.length) return hide(body)
          const { mine, byHand } = queryForecasts(pred)
          const handPart = byHand.length ? part('With a source a person would write: its predicted time', h('p', { class: 'text text--prose', text: 'The run wrote these tables down by hand to predict them. The model has no such source, and a person has to write it, so they are not among the sets of tables a run chooses from.' }),
            plainTable(byHand, [{ label: 'Tables', cell: (o) => h('span', { title: o.option, text: optionWords(o.option) }) }, { label: 'The source to write', cell: (o) => spaced(o.option_source) }, { label: 'This query, now → predicted', cell: (o) => secsChange(o.before_ms, o.predicted_ms) ?? '' }], { open: (o) => ['option', o.option_key], limit: 12 })) : null
          if (!mine.length && handPart) return put(body, handPart)
          if (!mine.length) {
            const shown = proposedOptions(opts)
            const src = latest(rows)?.source_name
            const over = shown.filter((o) => o.simulation_id === shown[0]?.simulation_id && src && String(o.source || '').split(',').includes(src)).map(optionRow)
            put(body, missing('The simulations of this package are older ones: they stored how many queries a set of tables covers, not which ones, so no query’s predicted time under each set of tables is known.'))
            if (!over.length) return put(body, state(opts.length ? `No set of tables of the newest simulation builds a table over ${src || 'this query’s source'}, so nothing was predicted to make this query faster.` : 'No set of tables has been simulated for this package yet. An improve-latency run scores sets of tables before it writes one.'))
            return put(body, h('div', { class: 'options' }, part(`Sets of tables over ${src}, the source it reads (one of them may not cover this query)`, plainTable(over, [{ label: 'Tables', cell: (o) => h('span', { title: o.option, text: optionWords(o.option) }) }, { label: 'What it builds', cell: (o) => o.builds }, { label: 'Queries it covers', cell: (o) => o.covered, num: true },
              { label: 'Typical query of the workload (p50), before → after', cell: (o) => o.p50 }, { label: 'Build time, against the budget', cell: (o) => o.build }, { label: 'Refreshed', cell: (o) => o.refreshed }, { label: 'Chosen or not, and why', cell: (o) => o.outcome }], { open: (o) => ['option', o.key], limit: 10 }))))
          }
          const mark = (o) => (isTrue(o.chosen) && o.candidate_id ? [`${shortChange(o.candidate_id)}’s tables`, ' ', tone('✓ chosen', 'good')] : h('span', { title: o.option, text: optionWords(o.option) }))
          const outcome = (o) => optionOutcome({ ...o, infeasible_because: o.option_infeasible_because }, mine)
          const covering = mine.filter((o) => isTrue(o.covered)).sort((a, z) => a.predicted_ms - z.predicted_ms)
          const not = mine.filter((o) => !isTrue(o.covered))
          const builds = (o) => `${spaced(o.option_kind)}${o.option_source ? ` over ${spaced(o.option_source)}` : ''}`
          body.classList.add('options')
          put(body, h('p', { class: 'lead2__say', text: `From the simulation of ${when(mine[0].simulated_at)}: ${plural(mine.length, 'set of tables', 'sets of tables')}, ${covering.length} with a table that answers this query.` }),
            part('Sets of tables that cover it: its predicted time with each', covering.length ? plainTable(covering, [{ label: 'Tables', cell: mark }, { label: 'What it builds', cell: builds }, { label: 'This query, now → predicted', cell: (o) => secsChange(o.before_ms, o.predicted_ms) ?? '' },
              { label: 'Answered by', cell: (o) => (o.stored_table ? h('span', { title: `Stored table ${o.stored_table}`, text: 'A stored table' }) : 'One of its tables') }, { label: 'Build time, against the budget', cell: (o) => buildWords(o) ?? '' }, { label: 'Refreshed', cell: (o) => cadence(o) ?? '' }, { label: 'Chosen or not, and why', cell: outcome }],
            { open: (o) => ['option', o.option_key], limit: 12 }) : missing('No set of tables builds a table that can answer this query.')),
            handPart,
            not.length ? part('Sets of tables that do not cover it, and why', plainTable(not, [{ label: 'Tables', cell: mark }, { label: 'What it builds', cell: builds }, { label: 'Why no table of it answers this query', cell: (o) => plainReason(notCovered(o)) }], { open: (o) => ['option', o.option_key], limit: 8 })) : null)
        },
      }),
      tableBlock({
        kicker: 'Before and with the tables a change built', queries: () => [Q.queryPairs(id), Q.names], hideEmpty: true, open: { entity: 'candidate', key: 'candidate_id' },
        what: `Each latency candidate’s After replay of this query against the base replayed beside it. ${plainOf('Noise band')}`,
        rows: ([rows]) => rows.map((p) => ({ ...p, cand: candidateName(p.candidate_id), replay: measurementName(p.candidate_run_id), moved: pairWords(p) ?? errorText(p.candidate_error || p.base_error) ?? '',
          rowsSame: p.base_ms == null || p.candidate_ms == null ? '' : isTrue(p.same_rows) ? 'Same' : 'Changed', answered: cap(servedFromWords(p.candidate_tier)), passedOver: passedOver(p.candidate_skipped) })),
        columns: [{ key: 'cand', label: 'Change' }, { key: 'replay', label: 'After' }, { key: 'moved', label: 'Before → with it' }, { key: 'rowsSame', label: 'Rows' }, { key: 'answered', label: 'What answered it' }, { key: 'passedOver', label: 'Tables passed over, and why' }],
      }),
      tableBlock({
        kicker: 'Each call a replay sent', queries: () => [Q.calls(id), Q.names], hideEmpty: true, open: { entity: 'measurement', key: 'run_id' },
        what: 'Every call each replay sent for this query, in order: a warm-up that is not timed, then the timed repeats, and any call sent again. Server time is what the server reports it took; a replay from before it was kept per call leaves it empty. Round trip is the whole call, network included. The id is the one the database job carries, to find it in the database’s own history.',
        rows: ([rows]) => rows.map((c) => ({ ...c, replay: measurementName(c.run_id), what: CALL_ROLE[c.role] || c.role, server: secs(c.ms) ?? '', from: c.role === 'warmup' ? '' : cap(servedFromWords(c.tier || (c.table_id ? 'database' : null))), trip: secs(c.round_trip_ms) ?? '', failed: errorText(c.error) ?? '' })),
        columns: [{ key: 'replay', label: 'Replay' }, { key: 'seq', label: 'Call', align: 'right' }, { key: 'what', label: 'What it was' }, { key: 'server', label: 'Server time' }, { key: 'trip', label: 'Round trip' }, { key: 'from', label: 'Answered by' }, { key: 'failed', label: 'Error' }, { key: 'correlation_id', label: 'Id' }],
      }),
    )),
  ]
}
function optionPage(s) {
  const key = String(s.id)
  let title = optionName(key)
  const top = head({ crumbs: () => [['latency', null, 'Latency'], ['latency-options', null, 'Options simulated']], title: () => title })
  return [
    top,
    blocks(
      block({
        kicker: 'What it was predicted to do', period: false, allowEmpty: true, reserve: 200, queries: () => [Q.option(key), Q.optionQueries(key)],
        what: `A set of tables the simulator scored before anything was built: its forecast for the whole workload, and the queries one of its tables would answer. ${FORECAST_METHOD}`,
        headline: ([[o], rows]) => {
          if (!o) return 'This set of tables is not in the history.'
          const covered = rows.filter((r) => isTrue(r.covered)).length
          return [b(`Predicted: ${forecastWords(o) || 'no forecast stored'}.`), rows.length ? ` ${covered} of ${plural(rows.length, 'query', 'queries')} answered by its tables.` : '']
        },
        draw: ([[o], rows], body) => {
          if (!o) return put(body, state('This set of tables is not in the history this version of the app reads. It may have been simulated after this version was built.'))
          title = optionTitle(o, o.candidate_id ? shortChange(o.candidate_id) : null)
          const name = top.querySelector('h1')
          if (name) name.textContent = title
          const covered = rows.filter((r) => isTrue(r.covered)).sort((x, y) => (y.saves_ms || 0) - (x.saves_ms || 0))
          put(body, h('p', { class: 'lead2__say' }, optionOutcome(o), o.candidate_id ? [' ', link('candidate', o.candidate_id, `Open ${shortChange(o.candidate_id)}`), ' for what was measured once it was built.'] : ''),
            covered.length ? part(`The ${plural(covered.length, 'query', 'queries')} its tables answer`, plainTable(covered, [{ label: 'Query', cell: (r) => r.query_id }, { label: 'Now → predicted', cell: (r) => secsChange(r.before_ms, r.predicted_ms) ?? '' },
              { label: 'Runs in the workload', cell: (r) => r.times_run ?? '', num: true }, { label: 'The table that answers it', cell: (r) => (r.stored_table ? cap(r.stored_table) : 'One of its tables') }], { open: (r) => ['query', r.query_id], limit: 15 }))
              : rows.length ? missing('None of its tables answers a workload query.') : missing('This set of tables was simulated by an older run that stored no per-query predictions.'))
        },
      }),
    ),
    fold('The queries it leaves live, and its build cost', blocks(
      block({
        kicker: 'The queries it leaves live, and why', period: false, allowEmpty: true, reserve: 120, queries: () => [Q.optionQueries(key)],
        what: 'Every workload query no table of this set answers, grouped by the reason the simulator gave. A query left live runs on the raw data, at the time it has now.',
        headline: ([rows]) => { const n = rows.filter((r) => !isTrue(r.covered)).length; return n ? `${plural(n, 'query', 'queries')} left live.` : null },
        draw: ([rows], body) => {
          const live = rows.filter((r) => !isTrue(r.covered))
          if (!live.length) return hide(body)
          put(body, h('ul', { class: 'story' }, leftLive(live).map((g) => h('li', {}, b2(plural(g.n, 'query', 'queries')), `: ${g.reason}`))),
            more('Each of them', plainTable(live, [{ label: 'Query', cell: (r) => r.query_id }, { label: 'Reads the source', cell: (r) => r.source_name ?? '' }, { label: 'Time now', cell: (r) => secs(r.before_ms) ?? '' }, { label: 'Why no table answers it', cell: (r) => plainReason(notCovered(r)) }], { open: (r) => ['query', r.query_id], limit: 40 })))
        },
      }),
      block({
        kicker: 'What it would build, and what that costs', period: false, allowEmpty: true, reserve: 160, headline: null, queries: () => [Q.option(key)],
        what: 'What the set stores or builds, over which sources, its build time against the day’s budget, how often it is refreshed, and its size.',
        draw: ([[o]], body) => (o ? put(body, optionFacts(o), h('p', { class: 'lead2__say' }, 'Simulated in ', link('run', o.workflow_run_id, runName(o.workflow_run_id)), o.run_id ? [', on the replay ', link('measurement', o.run_id, measurementName(o.run_id))] : '', '.')) : hide(body)),
      }),
    )),
  ]
}

// ---- Targets by source ----
// Each published source (a `domain` in storage) against its freshness and slow-query targets.
const freshWords = (r) => `at most ${r.freshness_hours} hours; ${r.staleness_hours == null ? 'answered live, so always current' : `up to ${r.staleness_hours} hours (refreshed ${cadenceWords(r.refreshes_per_day) || `every ${r.staleness_hours} hours`})`}`
const tailWords = (r) => `${secs(r.p95_ms) ?? 'no runs'} (${r.p95_basis === 'measured' ? 'measured' : 'forecast'}), target ${secs(r.tail_ms)}`
const reportWords = (r) => (r.slowest_report ? `${r.slowest_report}: ${r.report_tiles} tiles, about ${secs(r.report_load_ms)} to load; slowest tile ${secs(r.slowest_tile_ms)}` : 'No report')
const meetsWords = (r) => (isTrue(r.meets) ? tone('Yes', 'good') : [tone('No', 'bad'), `: ${r.target_missed_because || 'no reason recorded'}`])
// After the build, a replay measured the domain again: it meets, it misses where the forecast said it would meet
// (the forecast was wrong), or it still misses as forecast.
const measuredVerdict = (r) => (isTrue(r.measured_meets) ? tone('Meets', 'good') : isTrue(r.meets) ? tone('Forecast wrong', 'bad') : tone('Still misses', 'bad'))
const measuredWords = (r) => (r.measured_p95_ms == null ? '' : [measuredVerdict(r), `: measured ${secs(r.measured_p95_ms)} slowest 5%${r.measured_report_load_ms == null ? '' : `, report about ${secs(r.measured_report_load_ms)}`}`])
// ---- How it works: the landing page ----
// The story first, then the two loops as rings of steps. Nothing moves by itself: the two loops run at different
// times and have different steps, so stepping them together would say they are linked. A step lights when the
// pointer is over it; a click, a tap or keyboard focus picks it, so its words and link stay while the pointer moves
// to the link. Every word a newcomer may not know is defined below the rings, before the first number.
const HOW_IT_WORKS = 'how-it-works'
/** One loop as a ring: the steps around it, the shown step's words in the middle, and a hint under it. */
function loopRing(name, steps) {
  let picked = 0
  let pointed = null
  const phases = ringPhases(steps)
  const buttons = steps.map((s, i) => h('button', { type: 'button', class: 'ring__link', 'aria-pressed': 'false',
    onclick: () => pick(i), onfocus: () => pick(i), onmouseenter: () => point(i) },
  h('span', { class: 'ring__n', text: String(i + 1) }), h('span', { class: 'ring__say', text: s.say })))
  const items = buttons.map((btn, i) => h('li', { class: 'ring__step', style: { '--i': i, '--n': steps.length } }, btn))
  const middle = h('div', { class: 'ring__middle', 'aria-live': 'polite' })
  const el = h('section', { class: 'ring', 'aria-label': name },
    h('h2', { class: 'ring__name', text: name }),
    h('div', { class: 'ring__circle' }, h('ol', { class: 'ring__steps', onmouseleave: () => point(null) }, items), middle),
    h('p', { class: 'ring__hint', text: RING_HINT }),
    // The parts of a run the steps fall into, each with its steps: only a loop whose steps name one (quality).
    phases.length ? h('ul', { class: 'ring__phases' }, phases.map((p) => h('li', { 'data-phase': p.key }, h('strong', { text: p.label }), ` (${stepsWords(p.from, p.to).toLowerCase()}): ${p.words}.`))) : null)
  function pick(i) { picked = i; pointed = null; paint() }
  function point(i) { pointed = i; paint() }
  function paint() {
    const at = ringShown(picked, pointed)
    items.forEach((li, k) => li.classList.toggle('is-on', k === at))
    buttons.forEach((btn, k) => btn.setAttribute('aria-pressed', String(k === picked)))
    const s = steps[at]
    const phase = s.phase && phaseOf(s.phase)
    middle.replaceChildren(h('p', { class: 'ring__step-n', text: `Step ${at + 1} of ${steps.length}${phase ? ` · ${phase.label}` : ''}` }), h('p', { class: 'ring__more', text: s.more }),
      h('p', { class: 'ring__see' }, h('a', { href: store.linkTo(...s.page), text: `See it in this recording: ${s.pageName || pageTitle(s.page)} →` })))
  }
  paint()
  el.refresh = paint
  return el
}
/** A page's name for a step's link: "Quality › Questions", "Life of a question", a candidate's or a run's name. */
function pageTitle([page, id]) {
  const d = DETAIL_PAGES.find((x) => x.id === page)
  if (d) return crumbText(d)
  if (page === 'candidate') return candidateName(id)
  if (page === 'run') return runName(id)
  if (CHANGES_OF[page]) return `${CHANGE_KINDS[CHANGES_OF[page]]} changes`
  return { quality: 'Quality', latency: 'Latency', 'life-of-a-question': 'Life of a question', 'life-of-a-stored-table': 'Life of a stored table' }[page] || cap(page)
}
function howPage() {
  const quality = QUALITY_LOOP.map((s) => ({ ...s }))
  const latency = LATENCY_LOOP.map((s) => ({ ...s }))
  const rings = [loopRing('Quality: are the answers right?', quality), loopRing('Latency: are the answers fast?', latency)]
  // The steps that show one candidate or one run open this target's newest kept one, once the rows say which.
  kitQuery(Q.candidates).then((cands) => {
    const q = newestKept(cands, 'quality')
    const l = newestKept(cands, 'latency')
    const fill = { 'quality-candidate': q && ['candidate', q.candidate_id], 'quality-run': q && ['run', q.workflow_run_id], 'latency-candidate': l && ['candidate', l.candidate_id], 'latency-run': l && ['run', l.workflow_run_id] }
    for (const s of [...quality, ...latency]) if (s.from && fill[s.from]) s.page = fill[s.from]
    whenNamed().then(() => {
      for (const ring of rings) {
        if (!ring.isConnected) continue
        ring.refresh()
      }
    })
  }, () => {})
  // The story says what this record holds, of its own package: quality, latency or both, from the measurements the
  // names list. Until they are in, only the line that holds for any record.
  const story = h('div', { class: 'how__story' }, storyLines().map((t) => h('p', { text: t })))
  const examples = h('p', { class: 'how__examples' })
  examples.hidden = true
  const pages = { question: () => link(LIFE_OF_A_QUESTION, null, 'Life of a question'), table: () => link(LIFE_OF_A_TABLE, null, 'Life of a stored table') }
  whenNamed().then(() => {
    const kinds = new Set([...names.measurement.values()].map((m) => m.kind))
    const held = { quality: kinds.has('quality'), latency: kinds.has('latency') }
    story.replaceChildren(...storyLines({ target: TARGET, ...held, recording: Boolean(document.documentElement.dataset.recording) }).map((t) => h('p', { text: t })))
    const ex = examplesLine(held)
    if (ex) {
      examples.replaceChildren(ex.say, ...ex.links.flatMap((k, i) => [i ? ' and ' : '', pages[k]()]), '.')
      examples.hidden = false
    }
  })
  // Where to go next, under the story: the Overview first. A word the reader does not know is underlined where it is
  // used, and the glossary is one link away, so no list of definitions stands between the reader and the first page.
  return [pageHead('How it works', 'What this app records, before any number.'),
    story,
    h('section', { class: 'how__guides', 'aria-label': 'Show me around' }, h('h2', { class: 'how__guides-title', text: 'Show me around' }),
      h('p', { class: 'how__guides-say', text: 'A short guided walk through this app, on a real example from this record. It points at what to look at, and what to click.' }), guideChoices(guide)),
    h('p', { class: 'how__start how__start--top', 'data-guide': 'how-start' }, h('a', { href: store.linkTo('overview'), class: 'how__go', text: 'Start with the Overview →' }), ' ', link('glossary', null, 'What the words mean')),
    h('p', { class: 'how__loops', text: LOOPS_LINE }),
    h('div', { class: 'rings' }, rings),
    examples]
}

// The first time a page shows a word from words.js TERMS, it is underlined and says its plain meaning on hover or
// focus. Display only: it splits a text node around the word and wraps it, never touching a value's text. Links,
// buttons, code, charts and the glossaries are left alone.
const SKIP_TERMS = 'a, button, pre, code, select, option, svg, nav, header, dfn, .back, .self-check, [data-terms="off"], .chips'
function defineTerms() {
  const main = document.querySelector('#main')
  if (!main) return requestAnimationFrame(defineTerms)
  let timer = null
  const pass = () => {
    const have = new Set([...main.querySelectorAll('dfn.term')].map((d) => d.dataset.term))
    const want = TERMS.filter((t) => !have.has(t.term) && plainOf(t.term))
    if (!want.length) return
    const walk = document.createTreeWalker(main, NodeFilter.SHOW_TEXT, { acceptNode: (n) => (n.parentElement?.closest(SKIP_TERMS) ? NodeFilter.FILTER_REJECT : NodeFilter.FILTER_ACCEPT) })
    const nodes = []
    while (walk.nextNode()) nodes.push(walk.currentNode)
    for (const t of want) {
      if (have.has(t.term)) continue
      for (const n of nodes) {
        if (!n.isConnected) continue
        const m = t.re.exec(n.data)
        if (!m) continue
        const word = n.splitText(m.index)
        word.splitText(m[0].length)
        const plain = plainOf(t.term)
        word.replaceWith(h('dfn', { class: 'term', tabindex: '0', title: plain, 'data-term': t.term, 'data-plain': plain, text: m[0] }))
        have.add(t.term)
        break
      }
    }
  }
  new MutationObserver(() => { clearTimeout(timer); timer = setTimeout(pass, 120) }).observe(main, { childList: true, subtree: true })
}

// ---- Glossary ----
// The address the glossary was opened from, for its back link: the last page before it, kept across a reload.
let cameFromHash = sessionStorage.getItem('history-app-back') || ''
window.addEventListener('hashchange', (e) => {
  const old = new URL(e.oldURL).hash
  if (!/^#\/?glossary\b/.test(old)) { cameFromHash = old; sessionStorage.setItem('history-app-back', old) }
})
const glossaryPage = () => [h('p', { class: 'backlink' }, h('a', { href: backFromGlossary(cameFromHash), text: '← Back to the page you came from' })), pageHead('What the words mean', 'The few words the app cannot avoid. The eval loop’s workflows use the same words.'),
  h('dl', { class: 'glossary' }, GLOSSARY.map((g) => h('div', {}, h('dt', { text: g.term }), h('dd', { text: g.plain }))))]

// ---- Start ----
// An entity is a thing with a page. Its filter's values are given empty, so the kit asks the model for nothing at
// load; an id from the address reaches a query only as an escaped literal.
const ENTITIES = { run: ['workflow_run_id', 'Run', runName], measurement: ['run_id', 'Measurement', measurementName], answer: ['answer_key', 'Answer', answerName], question: ['qid', 'Question', questionText],
  candidate: ['candidate_id', 'Change', candidateName], query: ['query_id', 'Query', (id) => `Query ${id}`], option: ['option_key', 'Tables', (id) => `Tables ${optionName(id)}`] }
// The app starts at once: nothing is asked of the model before the first page is drawn. The names every page uses
// are one query, sent beside the page's first ones. With no target in the address, one query first asks which
// targets there are, and the page opens on the most recently run one.
function start() {
  if (!TARGET) {
    Publisher.query(MODEL, Q.targets).then((rows) => {
      const first = (rows || []).map((r) => r.target).find(Boolean)
      if (first) location.replace(targetHref(first, location.hash.replace(/^#\/?/, '')))
      else draw()
    }, draw)
    return
  }
  draw()
}
function draw() {
  const page = (id, title, render, more = {}) => ({ id, title, render, period: false, filters: false, ...more })
  dataApp({
    title: 'Optimize history', sub: TARGET, theme: 'terminal', model: MODEL, source: 'workflows', date: null, recordNoun: 'runs', metrics: {},
    filters: Object.entries(ENTITIES).map(([key, [field, label]]) => ({ key, field, label, hidden: true, values: [] })),
    entities: Object.fromEntries(Object.entries(ENTITIES).map(([key, [field, label, name]]) => [key, { field, label, name }])),
    defaults: { period: 'all', compare: 'none' },
    glossary: GLOSSARY.map((g) => ({ term: g.term, match: [g.term.toLowerCase(), ...(g.match || [])], plain: g.plain })),
    sources: { history: { name: 'Optimize history', by: 'The optimize workflows', what: 'What each run recorded with record.py, in this environment’s storage, read through this package’s index.malloy.' } },
    pages: [
      // How it works is first, so it is the page #/ opens: the story before any number.
      page(HOW_IT_WORKS, 'How it works', howPage), page('overview', 'Overview', overview), page('quality', 'Quality', qualityPage, { lists: 'question' }), page('latency', 'Latency', latencyPage, { lists: 'query' }),
      // A tab, so every page has one click to the list of runs.
      page('runs', 'Runs', runsPage, { lists: 'run' }),
      // Reached by links, not tabs.
      page('candidates', 'Candidates', () => candidatesPage(), { lists: 'candidate', hidden: true }),
      ...Object.entries(CHANGES_OF).map(([id, kind]) => page(id, `${CHANGE_KINDS[kind]} changes`, () => candidatesPage(kind), { lists: 'candidate', hidden: true })), page('glossary', 'What the words mean', glossaryPage, { hidden: true }),
      page(LIFE_OF_A_QUESTION, 'Life of a question', questionLifePage, { hidden: true }), page(LIFE_OF_A_TABLE, 'Life of a stored table', tableLifePage, { hidden: true }),
      // The old pages' addresses, still linked from older replies: each opens the page that holds it now.
      page('set', 'Quality', qualityPage, { hidden: true }), page('questions', 'Quality', qualityPage, { hidden: true }), page('use', 'Latency', latencyPage, { hidden: true }), page('domains', 'Latency', latencyPage, { hidden: true }),
      page('run', 'Run', runPage, { entity: 'run' }), page('measurement', 'Measurement', measurementPage, { entity: 'measurement' }), page('answer', 'Answer', answerPage, { entity: 'answer' }),
      page('question', 'Question', questionPage, { entity: 'question' }), page('candidate', 'Change', candidatePage, { entity: 'candidate' }), page('query', 'Query', queryPage, { entity: 'query' }),
      page('option', 'Tables', optionPage, { entity: 'option' }),
      // Each card's detail page (words.js DETAIL_PAGES), reached from the Quality and Latency pages.
      ...DETAIL_PAGES.map((d) => page(d.id, crumbText(d), DETAIL_RENDER[d.id], { hidden: true })),
    ],
    footer: 'Times are UTC. This app shows every golden: keep a private history behind a gateway that admits only the people optimizing.',
  })
  recordingBanner()
  drawTheRest()
  defineTerms()
  mountGuide()
}

// The kit draws a block only as it nears the screen (kit/blocks.js), which is right for a dashboard but left a page
// here saying Loading below the fold on a first visit, and kept ?check=1 waiting a minute for blocks nobody scrolled
// to. These pages are read whole, by a person or by an agent reading the text. So once every block that started has
// drawn, the rest start too, through the kit's own queue of four queries at a time; the page in view still goes first.
function drawTheRest() {
  const main = document.querySelector('#main')
  if (!main) return requestAnimationFrame(drawTheRest)
  let timer = null
  const later = () => { clearTimeout(timer); timer = setTimeout(tick, 150) }
  function tick() {
    const all = [...main.querySelectorAll('.block')]
    if (all.some((c) => c.__loaded && !c.dataset.loaded && !c.querySelector('.state--error'))) return later()
    for (const c of all) {
      if (!c.__load || c.__loaded) continue
      const load = c.__load
      c.__load = () => {} // the kit's observer calls it once more when the block scrolls in: drawn already
      load()
    }
  }
  new MutationObserver(later).observe(main, { childList: true })
  later()
}
// The rule numbers and outcome words every page shows come from rules.json (written by the history model from the
// rules' homes); nothing is drawn before it is read.
fetch(new URL('rules.json', import.meta.url)).then((r) => {
  if (!r.ok) throw new Error(`rules.json: HTTP ${r.status}`)
  return r.json()
}).then((rules) => { setRules(rules); start() }, (e) => {
  document.body.textContent = `The app could not read its rules (rules.json): ${e.message}. Build the history package again.`
})

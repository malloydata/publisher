## Events

Every line in `events.jsonl` is **flat**: `{ "kind": ..., <fields> }`, one
JSON object per line, with an optional `at` ISO timestamp. Case-scoped kinds
(`attempt`, `tool_call`, `score`) carry `qid`, `sample`, `phase` on the line;
run-level kinds do not. (An earlier draft of this document nested fields under
a `payload` with a `caseId`; no writer ever did that, and 23 run directories
exist in the flat shape, so the flat shape is the contract.) `kind` is one of:
`attempt`, `tool_call`, `score`, `retrieval_score`, `candidate`,
`acceptance_check`, `checkpoint`. The three kinds Diagnose writes, `issue`,
`issue_status` and `diagnoser`, have the same shape and live in the run's
`findings.jsonl` instead (`ledger.read_findings`).

### `attempt`

| Field | Type | Notes |
|---|---|---|
| `qid` | string | |
| `sample` | int or null | Which repeat. Required even when null. |
| `phase` | string | `baseline` / `loop` / `blind_gate` / `canary` / `final`. `phase` lives here, on the attempt, not in run config. |
| `question_sha` | string | Hash of the exact text the answerer saw, so two runs can be compared on whether they asked the same thing. A case may carry `questionSha`, the seal stamped at conversion, and that wins when present; the ecommerce set writes a 16-char prefix of it, and a set without one left this null. Neither form proves the question was not edited, since both follow the case as it now reads: that comparison is check 6 of `verify_goldens.py`. |
| `submitted` | bool | False when there was no final query. Not a wrong answer. |
| `final_query` | string or null | Required to replay. A named view is recorded as the Malloy it stands for, `run: <source> -> <view>`, so every consumer sees one shape and the query re-executes. |
| `final_query_source` | string or null | How `final_query` was chosen: `declared` (the answer printed it), `last_ok` (the last call the server answered) or `last`. `last` is a warning: a trailing sanity probe may be standing in for the answer's own query. |
| `final_givens` | object or null | The `givens` (Publisher runtime parameters, `{name: value}`) the call behind `final_query` was sent with. A query written against a given returns unfiltered rows when re-run without it. Null when the call passed none. |
| `final_model_path` | string or null | The model file the call behind `final_query` was sent to. A query replay (`query_replay.py`) runs the query there. Null on runs recorded before it was kept, and when the call named none: the run's `modelPath` applies. |
| `servedRevision` | string or null | From the package actually queried. |
| `n_get_context` / `n_execute` / `n_execute_errors` | int | |
| `host_tool_uses` | int | EVERY tool use the host logged, MCP calls included. It counted only the non-MCP ones until 2026-09-03, which made the under-report check below true of almost every clean attempt. |
| `mcp_tool_uses` | int or null | The MCP subset: `get_context` plus `execute_query`. Null on a run written before the split. |
| `reported_calls` | int | MCP calls the answerer claimed. `reported_calls > host_tool_uses` is the under-report floor from `skill:eval-answer`: the answerer cannot have made more calls than the host logged. `validate_run` warns on it, and only for runs that carry `mcp_tool_uses`, because the field meant something narrower before. |
| `contaminated` | bool or `"unknown"` | `"unknown"` when no host log exists. Read it with `ledger.is_contaminated`, never for truthiness: runs written before 2026-09-03 carry the strings `"true"`/`"false"`, and `bool("false")` is True. `ledger.event` now rejects those strings on write; `validate_run` grandfathers them on read as a warning. |
| `contamination_reasons` | list | Empty when clean. |
| `input_tokens` / `output_tokens` / `cache_read_tokens` / `cache_write_tokens` | int or null | Answerer token usage, the four counts that reprice a run from its own ledger. Null when the host does not report it. `cost_usd` beside them comes from the CLI's `total_cost_usd`, which prices cache reads and writes at their rates, so it was always cache-inclusive; what was missing was the breakdown that reproduces it. `cache_write_tokens` (`cache_creation_input_tokens` upstream) was never captured before 2026-09-15, and on one analysed run cache writes were 44% of the agent's cost, the single largest line. **Read `input_tokens` with care:** it counts only the tokens after the last cache breakpoint. One run recorded 224 for 24 questions beside 2.4M cache reads; the 224 is not the context volume, and a token total that omits the cache columns is not a size. |
| `cost_usd` | float or null | Answerer cost for this attempt. |
| `num_turns` / `wall_seconds` | int, float or null | |
| `recovered_from` | object, absent unless recovered | Present on an attempt that is a case's second, made by `run --recover`. `reason` is `truncated` or `contaminated`, `cost_usd` and `num_turns` are the first attempt's, `breaches` is what breached, and `max_turns` is the cap this attempt ran under (double the run's for a truncated case). The run's `answererCostUsd` counts both attempts. |
| `answer_text` | string or null | The answer the judge scored. Kept so a verdict can be re-read without the transcript. |
| `skills_invoked` | list of string | The skills the answerer invoked through the `Skill` tool, deduplicated and sorted, counted from its own transcript. Always a list on a run that recorded it, so an EMPTY list is the finding: the arm granted a manifest and the agent reached for none of it. Absent on runs written before 2026-09-15, which is why every reader takes `or []`. Only explicit `Skill` calls are counted, and only skills the arm granted -- one outside `--answerer-skills` is a contamination breach and lands in `contamination_reasons` instead. What it is for: a manifest names what an arm GRANTED, and comparing two arms' doctrine is meaningless if the doctrine never loaded. |
| `transcriptPath` | string | The answerer's transcript under `artifacts/`. |
| `answer_captured` | bool | Whether the SOURCE of this attempt could carry the agent's prose at all. Absent or true for every spawned run. False only for a transcript rebuilt from a host's request logs, where the tool calls were recorded and the answer was not. **Not the same fact as an empty `answer_text`**: that says the agent produced no prose, this says nobody wrote it down, and conflating them scores a limit of the measurement as a result. False forces `verdict: null` with reason `no_answer_captured`, and it also means `contaminated` is `"unknown"`, because a source that did not see the prose did not see a `Read` of a gold CSV either. |

Token counts sit here rather than being derived later because the claim a
semantic model makes is about cost as well as correctness -- that a documented
model reaches a good answer in fewer turns and tokens than working from raw
schema. A ledger that counts calls but not tokens can state half of that.

### `tool_call`

One event per MCP `get_context` or `execute_query` the attempt made.

| Field | Type | Notes |
|---|---|---|
| `tool` | string | `get_context` or `execute_query`. |
| `traceId` | string or null | `get_context` only; look up in your host's trace store. |
| `targets` | string, list or null | **What the answerer asked for**: the search terms it sent to `get_context`, each `"<target_type>: <search_text>"`. A target with no text is dropped. Null for `execute_query`. |
| `target_shapes` | list or null | `get_context` only: one `{type, has_text}` per target, the bare ones included. |
| `search_targets` | list or null | `get_context` only: the targets as sent, one `{target_type, search_text, example_values?}` each, in request order, `search_text` null on a bare target. What `score_targets.py` pairs with a case's `searchTargets`. Absent on runs written before it existed; the scorer then reads `targets` and `target_shapes`, which lose `example_values`. `--rebuild` re-derives it from the transcripts. |
| `rankedSummary` | object | Copied at capture so evidence survives trace eviction: `entityIds` (identity, in response order), `hits` (one row per entity: `entity_id`, `source`, `relevance`, `matched_targets`, `position`, `position_in_source`), `resultCount`, `docTokens`. On a current Publisher the response order is the ranking (sources best first, each card's entities best first), so `position` orders by source and then by entity, and `relevance` is null: no score is sent. A run against an older server has `relevance` set, and its `position` interleaves cards, because that server sorted globally and then bucketed into cards; ask rank questions of `relevance` there. |
| `rankedSummary.hits[].matched_targets` | list or null | Which of the caller's search targets matched this entity (with the server's own relevance on an older server; null on a current one). **`null` means no attribution was published**, which is not the same as `[]`: the server attaches it to entities only (a source card's attribution is discarded before an entity object exists) and only on the semantic path, because a lexical score is relative to its own query and comparing two of them means nothing. A lexical run therefore cannot say which target found what, and a reader must report that as unavailable rather than as "never asked". |
| `retrieval_mode` | string or null | `get_context` only: the `retrieval` field of the response that answered, `semantic` or `lexical`. Null when the server named none, which means no embedding provider. Recorded per call because the semantic path can fall over partway through a run. |
| `query` | string or null | `execute_query` only: the Malloy the call sent, so the final query can be chosen by which call the server actually answered. |
| `modelPath` | string or null | `execute_query` only: the model file the call named. A source does not resolve outside the file that declares it, so re-execution needs this. |
| `givens` | object or null | `execute_query` only: the `{name: value}` runtime parameters the call was sent with. Part of the same fact as `query` and `modelPath`: the text alone, re-run without them, returns a different population. |
| `filterParams` | object or null | `execute_query` only: values for the model's legacy `#(filter)` source filters, a separate mechanism from `givens`. The harness captures `givens`; this stays allowed for records that carry it. |
| `error` | string or null | |

Never persist `execute_query` result rows or credentials. `givens` are recorded because they decide what the query means; they are filter values, not secrets, so do not put a credential in one.

`targets` records the request; `rankedSummary` records the response. Without
both, a low per-attempt recall has two readings that cannot be told apart: the
answerer searched for the wrong thing, or it searched well and retrieval ranked
the right entity too low. Those have opposite owners -- `agent-skill` and
`retrieval` -- so a ledger holding only the response cannot attribute the
failure, and any recall computed from it is a blend of answerer behaviour and
retrieval quality.

That blend is also why per-attempt recall is **not** comparable across arms: a
stronger answerer searches better and scores higher retrieval recall without
retrieval having changed. Use it for attribution within an arm. Comparing
retrieval itself between engine versions is `eval-retrieval`'s job, with fixed
terms, and is not something a customer run reports.

### `score`

The answer judge's verdict for one attempt (protocol in
`skill:eval-judge`). Every attempt in a scored run gets exactly one.

| Field | Type | Notes |
|---|---|---|
| `verdict` | string or null | `match` / `near_match` / `no_match` / `needs_human`; null when the attempt is not scorable. Which is a pass, a fail or neither, and which count toward a total, is `score_rules.outcome` and `score_rules.counts` (eval-loop scripts/boxes/score_rules.py). |
| `reason` | string | Why, from the judge; for a null verdict, why not scorable, and it is ALWAYS one of these: `not_submitted`, `answerer_truncated`, `environment_failure: <error>`, `no_answer_captured`, `contaminated`, `judge_unparseable`, `no_saved_verdict`, `judge_error: <text>`, or `golden_<status>` -- `golden_missing`, `golden_provisional`, `golden_invalid`, `golden_ambiguous`, `golden_verified_wrong`. A null verdict never arrives without one: a nulling that does not say which of these it was is indistinguishable from the field being dropped on the write path, and was read as exactly that from a real run. The `golden_*` reasons, `answerer_truncated` and `no_answer_captured` are decided before the judge is called, so neither an unestablished key, a cut-off attempt, nor an attempt whose source never recorded the prose costs a judge call. |
| `confidence` | int or null | 1 to 10. At or below `score_rules.UNSURE_CONFIDENCE` it forces `needs_human` for a single vote; for several, when every vote of the majority is. Null when code or the veto scored it. |
| `scorer` | string | `llm` (the judge), `code`, or `veto`. `code`: `run_baseline.code_score` found every value of a `scalar` or `rows` key in the re-executed rows (by the one number comparison, `score_rules.states_value`) and in the answer at the precision the answer states, with no rubric (or the golden's `"scorer": "code"`), and no judge was called. Code only ever says `match`. `veto`: a `must_not_use_hits` hit decided `no_match` before any judge was asked. |
| `judge_votes` | string or null | Every judge vote in order, comma-joined (`no_match,match,match`), each as the judge wrote it. How many and why: skill:eval-judge, "Confidence, and being asked again" (`score_rules.rejudge_reason`); `verdict` is the majority's (`needs_human` with no majority). Null when code or the veto scored it. |
| `judge_agree` | bool or null | The votes agreed. Null for one vote. `false` is the judge's noise, reported apart from the answer's. |
| `rejudge_reason` | string or null | Why the judge was asked again: `low_confidence` or `verdict_changed`. |
| `column_pairing` | object or null | The judge's named gold-to-prediction column correspondence. |
| `judge_version` / `rubric_sha` | string | Pins which rubric produced this verdict. |
| `golden_revision` | int | From the case at score time. |
| `contaminated` | bool or `"unknown"` | Copied from the attempt; true or unknown means `verdict: null`. |
| `must_not_use_hits` | list or null | Entries of `golden.mustNotUse` a script found in the final query. A hit forces `verdict: no_match`. Decided by `check_must_not_use.py`, never by the judge: it is a question about query text. Only a BARE name vetoes; an entry with a connective (`X as ...`, `X through ...`) objects to a use of X rather than to X, and goes to the judge with the prose entries and a path's bare leaf. |
| `judge_verdict` | string or null | What the judge said when contamination voided the verdict. Null otherwise, and null under a `must_not_use_hits` veto: since 2026-12-11 the veto decides before any judge is asked, so there is no judge's read to keep (an older run's vetoed rows hold one). |
| `artifactPath` | string | The full judge output under `artifacts/`. |
| `judge_doubt` | string or null | The judge's word about the golden, and only that: `verified` / `verified_benign` / `suspect` / `verified_wrong` (`golden_rules.JUDGE_GOLDEN_DOUBTS`). Null when no judge read the answer (code or the veto scored it, or the verdict was refused before judging). A word outside the four is not stored here: it goes in `judge_doubt_unknown`, and the run prints it. `verified_wrong` takes the answer out of every total (`score_rules.counts`); `suspect` and `verified_wrong` route to the golden side door as `dataset` issues, never to improve. A row written before 2026-12-11 may hold the case's own `golden.status` here when the judge gave none. |
| `golden_status` | string or null | The case's own `golden.status`, as the set states it (the Golden box's word). Written since 2026-12-11; before, it was copied into `judge_doubt` when the judge gave none. |
| `judge_doubt_unknown` | string or null | A `judge_doubt` the judge wrote outside its four words, kept so it is reported rather than dropped. |
| `judge_doubt_note` | string or null | The judge's evidence for a non-`verified` status: the two values, or the model line against the rubric sentence. Null when `verified`. |
| `model_gap` | list or absent | Terms the answer depended on that the model does not define, or defines in competing versions (`skill:eval-judge` rule 15), a few words each, never a golden's value. `diagnose.py` writes one `UNDEFINED-TERM` issue per term, whatever the verdict. Absent when there is none. |

A `golden_*` reason means the ANSWER KEY is not something a verdict can be
issued against: Golden's rule (`golden_rules.scorable` in `skill:eval-loop`) says
which statuses are scored, and every other one is refused, as is a case with
no golden at all. A golden with NO `status` reads as provisional, so it is
refused too. A golden holding no value is not refused for that: that is how a
`kind: unanswerable` case and a `kind: criteria` golden are written. This
matters most for an imported set, because `skill:eval-import` stamps
`provisional` on every golden it writes and enforces it -- so a set is
unscorable by construction until its goldens are re-derived, and `run_baseline`
refuses to spend at all when every case in a set is in that state.

`not_submitted` means the attempt produced NOTHING to judge: no answer text and
no query. An attempt that wrote prose without querying **is judged**, and
against a golden that holds a value an answer containing none of it is
`no_match` (`skill:eval-judge`, `reference/refusal.md` rule 10). Excusing those
as unscorable dropped a confident refusal on an answerable case out of the pass
rate, which is the one thing the answerable-sounds-unanswerable cases exist to
measure. A refusal is exempt only where `golden.kind` is `unanswerable`, and
there naming the gap is the pass and a confident number is the fail.

`answerer_truncated` means the answerer hit the run's `maxTurns` cap and the
CLI returned whatever it had, which is usually a sentence stopping mid-thought.
It is refused BEFORE the golden gate and before a saved verdict is reused, so
`--rebuild` over a run made without this re-derives the right ledger from its
transcripts. A cap is a harness setting, so a case cut off by one says nothing
about whether the model could answer it: measured on one 29-case arm, four
attempts ended at exactly 31 turns and each was judged as a wrong answer, one
of them on the text "Let me build the correct monthly trend query."

`contaminated` means the attempt breached isolation (`contamination_reasons`
names how) and the verdict is withheld rather than lost. The judge's own read
moves to `judge_verdict`. Before this reason was written, a voided verdict kept
the judge's prose in `reason` beside `verdict: null`, and a run report
reasonably concluded the ledger was dropping the field -- it recovered nine
"lost" verdicts by re-parsing the stored judge replies, every one of which had
been voided on purpose.

`environment_failure: <error>` means the environment failed under the answer:
the answerer errored, or the server was not there (the MCP server did not
connect, or a probe before the attempt found it down). It is never called
`contaminated`, even when the attempt also lists the dead server among its
`contamination_reasons`: the error is read first (`skill:eval-loop`'s
`scripts/boxes/measure_rules.py`, `void_kind`).

All three are HARNESS-owned, not model-owned, and a run containing any of them
reports `status: incomplete` in `run.json` and **prints no pass rate**.
`--recover` answers each such case once more, a truncated one at double the
cap, and marks
the new attempt `recovered_from` (why the first was voided, what it cost, the
cap this one ran under). It is the only time an answerer is run twice: a voided
attempt is not evidence about the model, so a second one is not picking the
better of two answers. A case voided twice is left out of the rate and named,
and the run is recorded, unless more than half the cases are voided. `unscorable`
(no established golden) does not suppress the rate: it is a dataset state no
arm can fix. `judge_unparseable` and `judge_error` do not suppress it alone,
but they count with the voided cases: when the voided and unjudged cases are
more than half, the run is `incomplete`. The routine also reports no number
when no case was decided.

Aggregates count decided verdicts only. `match` and `no_match` are the pass and
the fail; **`near_match`, `needs_human` and null are none of the above** and stay
out of acceptance arithmetic. `near_match` is excluded because it means "defensibly
different", and an arguable verdict that moves a pass rate is a measurement
artefact rather than a result (`skill:eval-judge` rule 7). Report its count:
it rising is how a set tells you its rubrics are going vague.

This applies to `score`. On `retrieval_score` below, `near_match` **is** counted
towards recall and precision, because an overlapping entity is a genuine
retrieval success. The two are different questions that share a word.

### `retrieval_score` (written by `eval-retrieval`, not by a customer run)

One per term judged in a fixed-term replay (run-level; no `caseId`).

| Field | Type | Notes |
|---|---|---|
| `intentId` / `term` / `entityType` | string | From the term file. |
| `in_scope` | bool | Does THIS model version represent the concept? False is a coverage gap, not a retrieval failure. |
| `judgments` | list | Per returned entity: `entityId`, `rank`, `level` (`match` / `near_match` / `no_match`), `confidence`, `why`. Empty when nothing returned. |
| `judge_version` / `rubric_sha` | string | |
| `traceId` | string or null | The `get_context` call judged. |

Run-level metrics fall out by counting:

- `coverage` = in-scope terms / valid terms -- a property of the model and its
  data, reported on its own, never as a retrieval number.
- `recall` (on in-scope terms) = fraction whose judgments contain a `match`.
- `precision@N` = `match` judgments / judged, with N stated.

### `issue`

| Field | Type | Notes |
|---|---|---|
| `issue_id` | string | Stable across status events. |
| `qids` | list | Affected cases. |
| `primary_code` / `contributing_codes` | string / list | From `skill:eval-diagnose`, verbatim. A run written before the codes were renamed is converted once with eval-loop's `convert_record.py`, which rewrites `COVERAGE` as `MISSING`, `NO-DISAMBIG` as `AMBIGUOUS` and `CONVENTION` as `RULE_UNWRITTEN`; nothing reads the old names. |
| `component` | string | `dataset` / `agent-call` / `get_context/model` / `get_context/retrieval` / `construction` / `model-definition`. |
| `owner` | string | One of eval-diagnose's owners (`OWNERS` in `eval-loop/scripts/boxes/diagnose_rules.py`, the one list). Environment failures stop the run; they are never diagnosed, so there is no environment owner. |
| `subject` | string or absent | What the cause is about: a field, a term or a source. With the code and component it names the same finding in every run (`issue_key`). |
| `severity` / `confidence` | string | |
| `sufficiency` | string | `sufficient` / `insufficient` / `unknown`. |
| `traceIds` | list | |
| `diagnosis` | string | Written before any edit exists. |

### `diagnoser`

One per diagnosis pass: `model`, `manifest` (the skills it held, or null) and
`cost_usd` (each per-case agent and the clustering call).

### `issue_status`

`issue_id` plus `status`: `open` / `batched` / `fixed` / `rejected` /
`deferred`. Readers take the latest event for that `issue_id`. Do not invent
a status column.

### `candidate`

Written by `eval-improve`, for every proposed edit, accepted or not. A
rejected direction keeps its record.

| Field | Notes |
|---|---|
| `issue_ids` | |
| `files` | Paths the edit touched. |
| `diffSummary` | One line per file. |
| `probes` | Query and result for each factual claim. May be empty for a `class: skill` candidate that asserts nothing about the data: a guide making no factual claim has nothing to probe. Empty is not a missing receipt there; a guide that DOES quote a number still needs one. |
| `meaningChanged` | Entities whose *meaning* the edit changed; `[]` for a docs-only edit. |
| `goldenSuspect` | Each `{qid, entity, stored, rederived}`: a golden this edit may have invalidated. Reported by the improver, never repaired by it. **Non-empty halts the acceptance check** until adjudicated through the golden side door. |
| `goldenAudit` | The set's `verify_goldens.py` run against the edited model: `{ran, clean, model, tail}`. Catches drift and rubric-vs-model contradictions only; a golden whose value silently moved is invisible to it, which is why `goldenSuspect` exists alongside. |

### `acceptance_check`

Called `gate` before 2026-09-03. `ledger.py` reads the old kind as this one, so
run directories written earlier still validate and nothing rewrites them.

Written by `eval-loop`, one per acceptance check decision, BEFORE any checkpoint commit.

| Field | Notes |
|---|---|
| `issue_ids` | |
| `decision` | `accepted` / `rejected`. |
| `class` | `docs` / `definition` / `skill` / `retrieval`: what kind of edit was decided. `skill` is an edit to a package skill in the package's `default` skill set. Every class takes the same keep rule; none is kept on a `get_context` probe instead of measured runs. |
| `baselineRunId` / `finalRunIds` | Plural: acceptance needs two independent runs. |
| `regressions` | Case ids whose verdict got worse vs baseline. An accepted edit may have some: a lost question that always passed, or a `critical` one, is kept only with a written reason, stored in `reason`. |
| `holdoutDelta` | Confident-verdict delta on the holdout slice. |
| `reason` | Why it was decided so, including any written reason the keep rule asked for (`R decide --explain`). |

### `checkpoint`

Written by `eval-loop` after an accepted acceptance check, or when a restore runs. The
model bytes live in git, not in this payload.

| Field | Notes |
|---|---|
| `action` | `created` / `restored`. |
| `label` | |
| `modelGitSha` | The commit this checkpoint names (create), or the commit restored to. |
| `issueIds` | Issues the accepted edit closed. Empty on restore. |

## `judge-regressions.jsonl`

Append a line whenever a human overrules a judge verdict: the case or intent,
the judge's verdict, the human's, and why. Re-run this file against the judge
whenever `skill:eval-judge` or the judge model changes; a rubric change that
flips old human-settled verdicts is a judge regression, not new truth.

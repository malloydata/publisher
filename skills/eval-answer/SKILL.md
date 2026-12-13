---
name: eval-answer
description: 'Score one analytical answer against a verified golden, and score which of the entities the golden depends on retrieval delivered to the answerer. Run the contamination checklist, re-execute the submitted query yourself, then spawn a judge subagent per skill:eval-judge. Append attempt, tool_call, score, and retrieval_score events to the file ledger (reference/ledger-schema.md). Never explain the failure (eval-diagnose) or edit the model (eval-improve). Use when asked whether an answer was correct, to score a run, or to baseline a model.'
---

# Evaluate One Answer

One user intent, answered once. This skill decides whether that answer was
correct, records the evidence, and stops. Verdict and events only: no
diagnosis, no model edit.

In a scripted run (`eval.py run`, eval-loop's `run_baseline.py`) the script
does every step below. Follow them by hand only for an attempt you score
yourself.

## The unit

A chat is not the unit. Segment by user intent. Feedback ("break it out by
region") is a revision inside the same answer; grade the final accepted
revision.

Take the question from the stored case (`evals/<set>/cases.jsonl`), never from
memory or a truncated console line. Record `question_sha` of the exact text
the answerer saw. Record `servedRevision` from the package's serving state
(`GET …/packages/{pkg}/status`, or the `reload_package` result), not the
package name.

## Step 1: Contamination check, before any score

A scripted run checks every attempt (`run_baseline.py`, `breaches`; items 2
and 3 are also `scripts/check_contamination.py` over a JSON log). By hand, read
the host-side tool-use log you kept for the answerer: Publisher traces do not
see a Read or Shell call. An attempt is contaminated when its log shows any of:

1. a tool the answerer should not have held: a host tool outside the allow
   list, or an MCP tool outside its allowed tools;
2. a file tool (Read, Write, Edit, Grep, Glob, Shell, Bash) touching the set's
   folder, a golden path (`evals/`, `gold/`, `held-out/`, `cases.jsonl`,
   `set.json`, `events.jsonl`, ...), or the model file under test. These path
   rules apply to file tools only: the `modelPath` of an `execute_query`, or a
   search for "gold tier", is not contamination;
3. a tool call naming a package other than the target, the history package,
   `<target>-opt`, or a stored table (`opt_...`);
4. a skill invoked that is outside the answerer's manifest;
5. any of these in a follow-up's earlier turns, which the judged turn resumed.

A server that was not there (MCP did not connect, server unreachable) is not
contamination: the attempt is void as `failed`.

A contaminated attempt gets `verdict: null` and `contaminated: true`, and is
left out of the run's totals. With no host log, mark `contaminated: "unknown"`
on the attempt and its score event, and do not treat it as a clean pass.

## Step 2: Re-run the submitted query

A scripted run re-executes every final query. By hand: never score the agent's
reported rows. Execute its final query with `execute_query` and write a
prediction CSV under the run's `artifacts/`. A named view is a submitted query:
record it as `run: <source> -> <view>`.

`submitted: false` when there is no final query. That is not a wrong answer,
and not by itself a reason to withhold a verdict. No verdict is issued
(`verdict: null`, with the reason) when the attempt produced neither a query
nor any answer text, when the golden is missing, provisional, invalid, ambiguous,
or needs review (its two derivations disagreed, until a person accepts it), or
when a verified golden that holds a value has no local artifact to compare.
Which statuses a run scores is in eval-loop `reference/set-states.md`. A
`criteria` golden needs no artifact: its clauses are the whole comparison. An
attempt that wrote prose and ran nothing IS judged.

## Step 3: Judge the answer

Start one fresh judge per attempt, following `skill:eval-judge` (the rubric,
anchors and output shape live there). Give it the question, the golden, the
re-executed rows, the canonical query when present, and the relevant source
and field definitions. The judge is never the answerer, and its verdict never
reaches an answerer.

- `needs_human` is neither pass nor fail, and there is no near match: close is wrong. How outcomes and
  the pass rate are counted is in eval-loop `workflows/concepts.md` "What
  counts as scored"; the keep rule is in eval-loop `reference/keep-rule.md`.
- When a person overrules a verdict, append the case to
  `evals/<set>/judge-regressions.jsonl`.
- Large row sets are still the judge's job. There is no scripted row oracle.
- **The `mustNotUse` veto runs before the judge.** Run
  `scripts/check_must_not_use.py` over the final query first. A bare field name
  from `golden.mustNotUse` found there forces `no_match` and records
  `must_not_use_hits`; no judge is paid, so `judge_verdict` stays empty. An
  entry with a connective (`X as ...`, `X through ...`), an entry naming no
  field, and a path's bare leaf go to the judge as prose. How to write one is
  in eval-judge `reference/writing-rubrics.md`.

## Step 4: Score what retrieval delivered

Per attempt, mechanically, from the ledger: `scripts/score_retrieval.py`. Each
case names the entities its answer depends on (`expectedEntities.required`,
and `requiredAnyOf` groups where the model offers more than one route). An
entity was delivered (`score_rules.delivered`) when it came back as a ranked
entity under its id (`exact`), under the same type and name on a sibling
source (`alias`), or by name inside a returned source's documentation
(`in_docs`). Only `missing` is a retrieval miss. Exact recall is the headline;
credited recall (all three routes) is shown beside it.

- Recall 1.0 with a wrong answer clears retrieval: everything arrived. The row
  reads `delivered, wrong`; who owns it is `eval-diagnose`'s call.
- Recall below 1.0 with `coverage: covered`: the entity exists and search did
  not surface it. eval-diagnose names the cause and owner (usually
  `NOT-RETURNED`, owner model).
- `derivable` or `absent`: there was nothing to surface.

It uses the search terms the answerer chose, so it attributes a failure within
a run and does not compare retrieval across runs. For that, replay fixed
requests (eval-loop `reference/retrieval-replay.md`).

Where a case names golden `searchTargets`, `scripts/score_targets.py` scores
the attempt one target at a time, in order:

1. **Did the agent ask for the right things?** Each golden target is paired
   with the agent's targets of the same type that share a content word with it,
   or that returned its entities. Asked under another type: a type mismatch.
   Never asked: a decomposition miss. Agent targets matching no golden target
   are listed as extras.
2. **Did search return the right entities?** For each golden target asked
   for, recall and precision over the entities that target returned (from the
   server's `matched_targets`, kept to the kinds the target's type can
   return), then per attempt over everything returned. A target never asked
   for gets only whether its entities arrived some other way.
3. **Did it get the answer right?** The judge's verdict, split by whether the
   attempt asked for every golden target.

`run_baseline.py` prints the three lines when any case has `searchTargets`.

### Coverage: does the model hold the concept at all

`scripts/check_coverage.py` reads the model text (no answerer, no judge, no
goldens, no warehouse) and gives each case one of `eval-diagnose`'s codes
(`MISSING`, `AMBIGUOUS`, `RULE_UNWRITTEN`, `UNDERSPECIFIED`), or `MODELLED`.
It writes nothing to the set. It is cheap enough to run on every published
version and read as a trend.

```
python3 check_coverage.py --set evals/ecommerce --model model.malloy --version 0.0.58
```

Use `--model <file-or-dir>` for a local package or `--publisher <url>
--package <pkg>` for a served one. Hand the report to the run with
`run_baseline.py --coverage <report>`: its verdict beats the case's authored
`coverage` label in retrieval attribution, and each retrieval row says whether
`measured`, `authored` or `none` charged the failure.

- `--repeat N` takes the majority of N samples: default 1 for a set, 3 for
  `--self-check`. A tie goes to the gap; two different gaps tying leave the
  case undecided and out of the denominator.
- `--self-check` runs the shipped fixture. Run it after editing the prompt,
  the verdict words, or the fixture.
- The `--out` report records `compiledSurface`: `read`, or why the compiled
  field list was not read. Check it before comparing two runs. A `--model` run
  never has it.
- `--compare-labels` prints where the verdict and the authored labels differ.
- Undecided cases are left out of the percentage and reported on their own
  line. Read it.

**Read `reference/coverage-limits.md` before quoting a coverage number.** It
is a rough signal over many cases, not a verdict on one. Do not narrow
`--model` to one file to get under the size limit.

## Validate the definitions, not every answer

A golden must not be derived through the definitions the question TESTS. It may
reuse everything the question does not turn on (joins, base sources, date
handling). `scripts/verify_definitions.py` checks each definition once against
the layer beneath it, and every case depending on it inherits the result. A
golden is trustworthy if it was derived independently, or if every definition
it tests has been validated. `verify_goldens.py --definitions <ledger>` applies
that rule at the gate. **Read `reference/definition-ledger.md` before building
or quoting one.**

## Step 5: Distrust the golden

The judge decides whether it believes the golden (`judge_doubt`, eval-judge
`reference/suspect-goldens.md`). Carry its `judge_doubt` and
`judge_doubt_note` onto the score event unchanged. The case's own
`golden.status` goes in `golden_status`, never in `judge_doubt`. An answer
scored by code or by the veto has no `judge_doubt`.

Do not encode a rewrite of a bad golden into the model. A `suspect` or
`verified_wrong`, or a `no_match` whose why indicts the golden, is a
**dataset** issue: settle it before improve runs, by eval-loop
`reference/auditing-a-golden.md`.

## Step 6: Append events, then stop

Append to `<workdir>/runs/<runId>/events.jsonl` with `caseId` set (the run
directory `eval.py run` printed). Shapes are in
`reference/ledger-schema-events.md`.

1. `attempt`: qid, sample, phase, question_sha, submitted, final_query,
   served revision, call counts, contamination verdict, transcript path.
2. `tool_call`: one per `get_context` or `execute_query`, with `traceId`, the
   `search_targets` sent, and the `rankedSummary` of what came back. Do not
   copy full traces.
3. `score`: the judge's verdict object plus `judge_version`, `rubric_sha`,
   `golden_revision`, `contaminated`, `judge_doubt`, and the judge output's
   path.

A stage never rewrites another stage's fields. End-of-run numbers come from
counting events. Answer each case once per run; the keep rule pools several
runs (eval-loop `reference/keep-rule.md`).

## Re-score after a golden repair

After a golden repair, this skill runs again **without a new answerer**: the
same stored `final_query` (or its saved prediction CSV), the new golden, a
fresh judge, a new `golden_revision` on the `score` event. A clean attempt
needs no new contamination check. Never ask the original answerer to try again
with the new golden in context.

## Related skills

- `skill:eval-diagnose`: why it failed, after this record exists.
- `skill:eval-improve`: smallest model edit, model-owned issues only.
- Step 5 of the `malloy-analysis` skill: checks before you trust a result you ran.

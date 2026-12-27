---
name: eval-report
description: 'Write the summary a person reads after an evaluation run: what ran and scored, which failures were the model and which the eval itself, and what to do next, each claim linked to its evidence. Use at the end of any run, before quoting a number.'
---

# Report a Run

A run directory is JSONL and a console summary that scrolls away. This skill
turns it into something a person can open. It is the last step of every run,
including one that failed.

**Scope:** report what the run's files already say. Do not score an answer (the
eval-answer skill), decide who owns a failure (`skill:eval-diagnose`), or edit a
model. A number that is not in the run's files does not go in the report.

**Report the model, not the harness.** The reader asked what their model scored.
Unless the user asked you to work on the harness:

- Read harness source only when a number you must report cannot be explained
  otherwise, and stop when it can.
- Propose no harness fixes, refactors or flags, in the report or in chat.
- A harness defect that changed this run's number gets one sentence in "Eval
  failures": what the number should be and why. Not the mechanism or the fix.
- A defect that changed nothing stays out of the report. Mention it once in chat.

## Step 1: build the artifacts, before writing a word

```bash
python3 skills/eval-loop/scripts/eval.py package --set <set-dir> --label <label>
```

It builds a Malloy package over the run's CSVs, registers it with no restart,
and prints the two URLs below. It registers on the TRUTH server, because the
package holds the goldens and the answerer must not reach it. If the truth server
is not running it prints the `curl` to run once it is. A set with no truth server
gets no registration: add a `[truth]` section and run `eval.py serve truth`, or
pass `--on-model-server`, which prints the `curl` and the `DELETE` to run before
the next run.

It refuses a run with no diagnosis. Run `eval.py diagnose` first; when the run
skipped diagnosis on purpose, pass `--without-diagnosis` and say in the report
that it has no clusters. Pass `--run` more than once to put two runs side by side.

| Artifact | What it is | URL |
|---|---|---|
| The case matrix app | Every question, its verdict, which needed entities retrieval delivered, and a drawer per case holding the golden, the judge's reasoning, the re-executed rows and every query the answerer ran | `<publisher>/environments/<env>/packages/eval-<label>/` |
| `run_report.malloy` | The aggregate tables: pass rate, effort, cost, most-missed entities, the backlog | `<publisher>/<env>/eval-<label>/run_report` |

The two URLs are in different path spaces: the app is a `public/` file under
`/environments/<env>/packages/<pkg>/`, and the report is a model the Console
renders at `/<env>/<package>/<model path>`. Do not put one under the other's
prefix.

A query replay (`eval.py query-replay`) packages the same way, into
`speed-<label>`: `speed_report.malloy` for timings per replay and per source, and
an app showing each query's time before and after, changed rows first. Give the
baseline replay first: `eval.py package --set <set> --run <runs>/perf-01 --run
<runs>/perf-02`. Answer runs and replays do not mix in one package.

## Step 2: write the report

Write it as `RESULTS.md` in the repository beside the set. Name each run by
`runId` and package version; the run itself stays out of git. Take every number
from `events.jsonl` and `run.json`, never from memory or the console. Inside an
`R` workflow run (between `R begin` and `R end`), those files are closed to the
conductor (the golden audit counts them): write the report after `R end`, or
from `R show` and the history app.

**About 80 lines; 120 at most** for a run with several distinct failures. A
reader who wants detail opens the case matrix. Spend the lines on your judgement:
what broke, why, and what to do. Leave out restated numbers, explanations of a
table before showing it, and sections that say nothing happened (except "Eval
failures", where "None." is the point).

**Define each term the first time it appears**, in the same sentence:
"`needs_human`, which is neither a pass nor a fail".

### The template

```markdown
# <set> -- <label>

<one sentence: what was being measured, against what, and why now>

## What ran

- Set `<name>` v`<datasetVersion>`, N cases (N working, N holdout, N test), and what that size supports, in the set audit's words (the eval-loop skill's `reference/sizing-a-set.md`)
- Target `<env>/<package>`, model `<modelPath>`, pinned `<modelSha or targetVersion>`
- Answerer `<model>`, judge `<model>`, cap `<maxTurns>` turns
- Steps run: scrape/run, eval<, diagnose><, improve>
- Cost $X answerer + $Y judge, N turns median / N p90, N entities delivered per answer

## The result

<the "search found" line the run printed, as written>
**<the `score` line the run printed, as written>**   <-- or: **No pass rate.** See "Eval failures" below.

| qid | question | verdict |
|---|---|---|

[case matrix](<url>) - [aggregate tables](<url>)

## Coverage, retrieval, accuracy, cost

<coverage N of M; entity recall N%; then the cascade block the run printed>

## Search targets          <-- only when a retrieval replay ran (the eval-loop skill's `reference/retrieval-replay.md`)

## Model failures

## Eval failures

## Query errors

## What this run taught us

## What to do next
```

### The result

Open with what search found, copying the run's `search found` line (stored in
`run.json` as `retrievalSplit`) word for word, then the `score` line. Each search
group has its own owner:

| Search found everything the golden names? | Answer | What it means |
|---|---|---|
| yes | pass | nothing to fix |
| yes | fail | the answerer's construction or reading |
| no | pass | luck, or the golden names more than the answer needs |
| no | fail | a retrieval or model documentation gap |
| yes or no | neither | a person reads the answer beside the golden |

A case whose golden names no entity is "not checkable", counted apart. Never
print a golden's value, or which entities a golden names: the report covers
holdout and test questions.

### Coverage, retrieval, accuracy, cost

What coverage, recall, `never asked` and `not retrieved` mean is in eval-answer
SKILL.md, step 4. What the writer must do:

- **Coverage first.** Without it a pass rate cannot tell a bad model from an
  unanswerable set. A run does not measure it: `check_coverage.py` does
  (eval-answer skill, "Coverage"). If nobody ran it, write `unmeasured`, never
  leave the row out, and list it under "Eval failures".
- **Paste the cascade block the run printed** (`cascade_lines()` in
  `run_baseline.py`). Do not re-derive it. Every step is over all N cases, never
  over the survivors of the step above, and the passes include
  `passed_not_covered` and `passed_not_retrieved`: a finer measurement must never
  shrink the headline.
- **Give recall per case and per entity, labelled.** Split the misses by cause
  (`never asked`, `not retrieved`): they have different owners.
- **Report rank, not entity precision, as the quality of search.** Precision is
  payload: how much context the agent was handed against what it needed. Give it
  as a cost if at all.
- **A miss on a passing case is still a miss**: name the route the answer took
  instead. A passing case with recall below 1.0 is usually a golden that names
  one path of two.
- **Read the misses together, beside what was asked for.** They are rarely
  independent (an agent that sends no `measure` target cannot get any measure
  back).
- **Cost is a result**: dollars, turns, calls and entities per answer.

### What search returned

For each answer, the verdict's search status, in the words the record uses
(found, missed, nothing to find, routes are stale, not checkable), and for a
miss the needs of the golden's closest route that search did not return or
was never asked for. "Nothing to find" and stale routes are not search
misses: the first is a definition the model lacks or a thing the data does
not have (say which), the second a finding against the set. A question the
data does not cover in full has a route and a status like any other.

### Model failures and eval failures

Keep them apart: a wrong answer is work for the model owner, a broken
measurement is work for whoever runs the harness.

**Model failures:** cases fairly asked and answered wrong. One entry each: what
the answer said, what was right, the mechanism in one sentence, the link. Write
what it got wrong, not a cluster id.

**Eval failures:** only what cost a verdict or made one untrustworthy. A
`-dirty` pin, a warning that cost no case, or a defect you worked around does not
appear. "**None.**" is a complete answer. Report each that occurred with its count
and qids, and say they are not evidence about the model:

| What happened | How it reads in the run's files | Who fixes it |
|---|---|---|
| Answerer ran out of turns | `reason: answerer_truncated`, and `run.json` `truncated` | answer them again in place with `eval.py run --set <set> --label <run> --rebuild --recover`; if one is cut off twice, raise `--max-turns` for the set |
| Isolation breached | `reason: contaminated`, `contamination_reasons` on the attempt | harness config; the answerer held a tool it should not |
| Harness or server failed | `reason: environment_failure: <what>`, and `run.json` `failed` | fix the environment, then answer them again with `--rebuild --recover` |
| Golden not established | `reason: golden_provisional` / `_invalid` / `_ambiguous` / `_missing` | derive the golden (the eval-import skill), or the golden side door |
| Judge reply unreadable | `reason: judge_unparseable` | it already retried; read `artifacts/<qid>/judge.md` |
| No verdict saved | `reason: judge_error: <what>` or `no_saved_verdict`, and `run.json` `judgeErrors` | judge it again: `eval.py run --set <set> --label <run> --rejudge` |
| Judge doubted the golden | `judge_doubt` `suspect` / `verified_wrong`, `run.json` `doubtedGoldens` | the repair agent (the eval-loop skill's `reference/repair-agent.md`; for a set kept as files, `reference/golden-side-door.md`), NOT improve |
| Rubric quoted a stale figure | `verify_goldens.py` check 2 review items | repair the rubric against its own golden rows |
| Run stopped early | `run.json` `status: aborted`, with `abortReason` | `four_strikes` (answers in a row failed, were cut off or found the server dead) `max_cost` (the cost cap) or `model_moved` (the served model changed while it ran); fix and re-run |

**If any of the first three occurred and those cases were not answered a second
time, there is no pass rate to quote.** The run prints `INCOMPLETE` and withholds
it; so does the report. Give the counts and the re-run command. After
`--recover`, a case still void is left out of the rate and named, and the rate
stands (the eval-loop skill's `reference/measurement.md`, "Voided answers").

### Query errors

Malloy the answerer wrote that would not compile or run, passing case or not
(`error` on `tool_call` events). Report the count, the distinct kinds, and for
each whether a skill already covers it: a documented fix in a skill the answerer
did not open is a finding about the skills. Diagnose reads failing cases only, so
say these were not triaged.

### What to do next

Walk this list in order, and put every row that fires into the section, with its
command, so nothing is skipped silently:

| If the run shows | Then the next step is |
|---|---|
| `coverage: unmeasured` | run `check_coverage.py` on the set; until then the score cannot tell a model gap from a bad answer |
| `goldenCheck: skipped`, or no `truthPackage` | build one with `init_truth_package.py` where raw data exists; until then nothing checks the model's own definitions |
| any golden still `provisional` | run `verify_goldens.py --set <set> --promote` |
| a stale entity name warning | fix `expectedEntities` (here only, not as a section) |
| a passing case with recall below 1.0 | check whether `required` over-specifies one path |
| a golden search target never asked, or asked as the wrong type, on several cases | an `agent-skill` finding for `malloy-phrase-detection` |
| an asked golden target with recall below 1.0 | send it as written with `check_findable.py`; if that misses too, fix the target or the docs before blaming the agent |
| `truncated` not empty | `eval.py run --set <set> --label <run> --rebuild --recover` |
| diagnose did not run | run it, or say the failures have no owner yet |
| a cluster with `owner: model` or `package-skill` | the eval-improve skill, then the acceptance check |
| a cluster with `owner: agent-skill` | **edit that skill**: name it, the rule to add or change, and who owns it |
| a cluster with `owner: dataset` | the repair agent (the eval-loop skill); for a set kept as files, the golden side door |
| only one run exists | no noise band has been measured for this set yet |

Say what did not run and why: improve does not run when no cluster is owned by
`model` or `package-skill`, and that says the model is not at fault.

### Write it for someone who was not there

- **Never make a bare count carry the meaning.** Not "the only cluster is
  `owner: agent-skill`", but "the one wrong answer came from the agent picking
  the wrong kind of field, so the fix is in the analysis skill, not the model."
- **Do not open a section with a negation of something you just reported.** Lead
  with the wrong answer and what closes it.
- **Findings and ideas apart.** A finding carries its evidence. An idea is a
  proposal, tagged with its owner (the model, the golden, the analysis skills,
  the harness), ranked by how many cases it would move. "Nothing" is a valid
  answer.
- **State facts, do not instruct.** "This set has one run, so no noise band
  exists for it", not "do not quote 90% until X".

## Make the links clickable

- **Absolute paths**, written bare (`/abs/path/to/file`), not as `file://`
  markdown links, which are often inert.
- **The served URL** with the real host and port.
- Per case, link files, not directories: `artifacts/<qid>/answer.md`,
  `artifacts/<qid>/judge.md`, `artifacts/<qid>/answerer.jsonl`.
- **Move the run somewhere durable first.** A run under `/tmp` or a session
  sandbox is deleted when the session ends. Move it to the set's workdir, or
  export it (`eval.py export`; the eval-loop skill's `reference/sharing-runs.md`).
  Never copy it into the repository.
- Never format a run label or a qid as though it were a path.

## Related skills

- The eval-loop skill: conducts the run this reports on.
- The eval-answer skill: the verdicts and the file shapes this reads.
- `skill:eval-diagnose`: owners and clusters, when it ran.

---
name: eval-loop
description: 'Run the quality and latency loop on a Malloy package: score answers against goldens, diagnose failures, keep only the model edits the keep rule supports. Use to score, improve or speed up a model over a set of questions. Not for one answer (eval-answer) or one stored table (malloy-materialization).'
---

# The Evaluation Loop

You conduct the loop: pick the workflow that fits the request, then follow its
file step by step with `R`. `R` is `scripts/record.py`. It runs each step,
stores what happened, refuses a step out of order and prints the next command
as `Next:`.

The eval skills and the record they write are experimental: the record's shape
can change in any release, and an older record is refused, not converted.

## Pick the workflow

| The request | Follow | First command |
|---|---|---|
| "How good is this model?" Measure quality | `workflows/measure-quality.md` | `R begin --task measure-quality --target <package>` |
| Fix wrong answers, one or many | `workflows/improve-quality.md` | `R begin --task improve-quality --target <package>` |
| The same, with nobody watching | `workflows/improve-quality.md`, "One command" | `python3 <eval-loop>/scripts/eval.py optimize --set <set> --budget-usd <N>` |
| "How fast is it?" Time its queries | `workflows/measure-latency.md` | `R begin --task measure-latency --target <package>` |
| Make its queries faster | `workflows/improve-latency.md` | `R begin --task improve-latency --target <package>` |
| Add the questions people asked, from the logs | `workflows/sample-logs.md` | `R begin --task sample-logs --target <package>` |
| Sample the logs, measure and improve, in one run | `workflows/optimize-quality.md` | `R begin --task sample-logs --target <package>` |
| Store a person's decisions about goldens | `workflows/review-set.md` | `R begin --task review-set --target <package>` |
| Rebuild the history app on its own | `workflows/build-history-app.md` | `R begin --task build-history-app --target <package>` |

`sample-logs` and `optimize-quality` need a host's question logs.
`measure-quality` begins with `sample-logs`; with no logs, use the set as it is.

**One wrong answer.** First see whether the set holds the question. This prints
no golden; do not open the file itself, which may still hold the held-out ones:

    jq -r '[.qid, .split, .question] | @tsv' <set>/cases.jsonl

- It is a working question (`dev`): run `improve-quality` and aim the edit at it. The
  whole set is still measured, because an edit that fixes one question can
  break another.
- It is a `holdout` or `test` question: no edit may aim at it. Add a working
  question on the same thing, as below.
- It is not there: add it first, with a verified golden (`skill:eval-import`).
  Then start `improve-quality` in a fresh session: whoever wrote a golden does
  not edit the model against it.
- You only want to know whether the answer is right: `skill:eval-answer`
  scores one answer against a golden, with no run.

## Before the first command

1. **Read** `workflows/concepts.md` whole, then the workflow's file. Read
   `reference/recording.md` before the first `R` command.
2. **Have a set**: a folder with `cases.jsonl`, `set.json` and `eval.toml`
   (`find . -name cases.jsonl` lists them; `[model] package` in `eval.toml`
   names the package). With none, or one that has never run, start at
   `reference/setting-up-a-set.md`.
   `eval.py check --set <set>` names every gap, free.
3. **Have the servers up.** On a laptop, `reference/optimizing-locally.md` has
   the setup: `eval.toml`, then one server for the model and one for the truth
   package, both watching. `R begin` refuses an improve run whose model server
   does not watch the target.
4. **Tell `R` which set and which run.** Set both before the agent session
   starts, or put them in front of each command in a session already open:

       export R_SET=<set> R_OUT=<work>/opt

   `R <verb> [flags]` is then `<eval-loop>/scripts/R <verb> [flags]`, the verb
   first. `<eval-loop>` is this skill's folder.

Then run the first command. After it, `R show` says where the run stands and
what comes next, and a refusal ends in a `Fix:` line that says what to do.

## Rules that hold everywhere

- **The answerer stays blind.** It gets the question and the Malloy tools,
  nothing else ("Roles" below). There are no eval MCP tools, because the
  answerer inherits your tools and any eval tool would be a path to the golden.
- **With `R`, you read working goldens only**, never a holdout or test one. From
  `R begin` on, a shell command that names a place where they are kept voids the
  run, so write notes with a file tool (`workflows/concepts.md`, "Who reads
  which golden").
- **Diagnose before you edit.** Score first, then find the cause and its owner
  (`skill:eval-diagnose`), then make the smallest edit (`skill:eval-improve`).
  Do not explain a failure while scoring it: the explanation ends up in the
  score.
- **You never accept your own edit.** `R decide` applies the keep rule:
  `reference/keep-rule.md` for quality, `reference/latency-concepts.md` for
  latency.
- **Edit the model repository only**: a `.malloy` file, or a package skill in
  the package's `default` skill set. No question text, question ids or expected
  values in any name, doc or comment. Do not write an unsettled golden into the
  model.
- **A wrong or doubted golden is repaired, never worked around.** Start the
  repair agent (`reference/repair-agent.md`). Never edit a golden by hand in a
  set `R` stores, and never reword an ambiguous question.
- **When something breaks, clear it if you can, and stop if it breaks the same
  way twice.** A harness failure is never the model's number
  (`workflows/concepts.md`, "When something is stuck"). Answers the harness
  stopped are answered once more; when a run has no pass rate is in
  `reference/measurement.md`, "Voided answers".
- **You are measuring a model, not reviewing this harness.** Read a script only
  to explain a number you must report. A defect that changed a number gets one
  sentence in the report; fixing it is a separate task a person starts.
- **Do not merge, and do not publish to your host.** A run ends in a pull request
  or a record, and a person takes it from there. `eval.py publish` to your own
  local server is part of the work.
- When a subagent disagrees with you, run a query that settles it. When a rule
  here is wrong, change this file and note it on the run.

## Roles

| Role | Sees |
|---|---|
| **Answerer** | The question and the Malloy tools (`get_context`, `execute_query`). Never the golden, the set's folder, the model file, or any hint it is being evaluated. |
| **Judge** | The golden and the answer. One fresh agent per verdict (`skill:eval-judge`). Never answers or edits. |
| **You (conductor)** | With `R`, the working questions' goldens only (`workflows/concepts.md`, "Who reads which golden"). Without `R`, everything. |
| **Acceptance check** | The edit and the evidence, never the improver's self-assessment alone. |

An LLM judge decides whether an answer is right, with one exception: a
plain-number golden whose re-run rows and prose hold every value is passed by
code. That code can only pass an answer, never fail one.

Every agent role and what it reads: `reference/roles.md`.

## Checkpoint

A checkpoint is a git commit of the model repository after an edit is kept. It
is not a report, and a published version is not one.

**With `R`**, you commit each kept edit, whether kept at search or by
`R decide`, before the next `R candidate`: one commit of the model's files,
with the candidate id in the message. `R` stores the edit with its diff, and
its commit once it sees one, when the next candidate opens or at `R end`; it
says so when it finds none. `R pr` stores the pull request. Write no
`checkpoint` event.

**Without `R`:**

1. Commit the current model before the first edit, if no commit pins it.
2. After the acceptance check keeps an edit, commit the model files in one
   commit, with the run's label, `runId` and the closed issue ids in the
   message (`eval.py accept` prints one).
3. Append the `checkpoint` event (`action: created`, label, `modelGitSha`,
   issueIds). It rides in the next commit.
4. Confirm `git status` is clean for the model files.

To restore: `git checkout <sha> -- <model files>` (or `git revert` the
checkpoint commits), then `eval.py publish` (bump the package's version first
if the server publishes versions), then append a `checkpoint` event with
`action: restored` and the sha. If a reload reports `mode: reinstalled`, the
package was fetched again and may have overwritten the restored files; use a
watched package for this loop.

## Where the rest lives

Read the file when you reach the moment.

| When | Read |
|---|---|
| the set does not exist yet, or has never run | `reference/setting-up-a-set.md` |
| sizing, splitting or growing a set | `reference/sizing-a-set.md` |
| cases from production logs | `reference/log-scrape.md` |
| what is true, how a try is scored, the failure groups, the kinds of edit, who signs off | `reference/framework.md` |
| a golden is wrong, doubted, or out of step with the model | `reference/auditing-a-golden.md`, `reference/repair-agent.md` |
| deciding whether an edit stays | `reference/acceptance-check.md`, `reference/keep-rule.md` |
| quoting a number, voids, the A/A band, an unstable question | `reference/measurement.md` |
| you changed the judge's instructions or its inputs | `reference/checking-the-judge.md` |
| does `get_context` return the right fields, with no answerer | `reference/retrieval-replay.md` |
| query speed, simulating a table | `reference/query-performance.md` |
| cost and bytes; what a stored latency number means | `reference/cost-model.md`, `reference/latency-data.md` |
| querying what past runs stored | `reference/querying-the-record.md` |
| keeping or sharing runs, comparing package versions | `reference/sharing-runs.md` |
| scoring a session that ran on another host | `reference/replaying-a-logged-session.md` |
| the boxes (`box.py`) | `reference/boxes.md` |
| the run finished | `skill:eval-report` |

## Without `R`: `eval.py`, one step at a time

`scripts/eval.py` runs single steps from the set's `eval.toml` and keeps the
ledger as plain files (`skill:eval-answer`'s `reference/ledger-schema.md`). Use
it to try an edit on a few questions, or to measure on a schedule. It has no
workflow run, so nothing enforces the order for you.

- **Try an edit on a few questions**: `reference/team-workflow.md`, "A slice".
- **A scheduled measurement, one command**: `eval.py routine --kind quality
  --set <set>` checks, verifies the goldens, answers and scores every case,
  diagnoses and packages. `--kind speed` times the stored queries. It edits
  nothing and stops at the first step that fails. Its exit codes are in
  `reference/team-workflow.md`.
- **Every command in order**: `reference/running-a-run.md`. Read
  `reference/before-you-start.md` before the first run on a set, and again when
  the set, the server or the repository changes.

The steps, and what each one writes:

| Step | Job | Writes |
|---|---|---|
| **a. scrape / run** | Put cases in the ledger (`skill:eval-import`); a blind answerer answers each | cases; `attempt`, `tool_call` |
| **b. eval** | Judge the answer: its outcome and its route. Score whether search returned what one route of the golden needs (`skill:eval-answer`) | `score` |
| **c. diagnose** | Why it failed and who owns it. Working cases only, after the score exists. No edit | `issue` / `issue_status` in the run's `findings.jsonl` |
| **d. improve** | One smallest model edit that states its kind, for `owner: model` or `owner: package-skill`. Then the acceptance check | improve writes `candidate`; you write `acceptance_check`. Revert when it is dropped |
| **e. checkpoint** | Commit the kept edit ("Checkpoint" above) | the commit and a `checkpoint` event |

People ask for these by name: `measure` is a and b (`eval.py package` then needs
`--without-diagnosis`), `triage` adds c, `improve` adds d and e. Say which one
you are running before the first question. Step d is never a hand edit followed
by another full run: without its events the change cannot be traced. A golden is
repaired outside these steps (`reference/golden-side-door.md`).

To answer one question by hand, start a fresh agent with only the question text
and the Malloy analysis tools, and tell it to follow the `malloy-analysis`
skill. Do not mention eval, goldens, scoring or this skill. Keep a log of its
tool calls (name, input path or command, MCP tool name): `skill:eval-answer`
checks it for contamination.

### Which server answers

| Target | Model under test | Data | Can edit and re-test? |
|---|---|---|---|
| **Local (direct)** | your working files | local, or a direct warehouse connection | yes |
| **Local (proxied)** | your working files | the platform's connection, through a proxy connection | yes |
| **Remote** | the published version, through the platform's hosted tools | the platform's | no |

- Choose it before the first question. You and the answerer use the same one,
  and a run that includes improve needs a local one.
- Pin the version it served. Every run records `packageVersion` in `run.json`,
  so scores line up by version (`eval.py versions`). A watched local package is
  a working copy: its `id` is null and `baseVersion` is its publisher.json
  version, and its commit is recorded only when `--model-repo` names the
  repository.
- To score a published version locally, publish it and pass `--target-version
  <v>`. It must be the version serving `latest`. A run during which `latest`
  moves is left `incomplete` and exits 1.
- `--mcp-url`, and the checks before a platform run: `reference/targets.md`.

## Out of scope

- Do not decide a verdict by comparing row text in place of the judge.
- Do not wait for a bigger set to measure. A working group and a holdout on what
  exists is enough.
- No eval MCP tools or eval API.

## Related skills

- `skill:eval-import`: questions from outside become a set.
- `skill:eval-answer`: contamination, the judge protocol, events, the ledger
  contract. `skill:eval-judge` is the judge.
- `skill:eval-diagnose`: cause, owner, issue events. No edit.
- `skill:eval-improve`: the smallest model edit, with a query behind each claim.
- `skill:eval-report`: the run package and the write-up.
- The `malloy-analysis` skill: what the blind answerer follows, installed from
  the `analysis` manifest group.

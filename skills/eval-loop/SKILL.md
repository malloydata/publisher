---
name: eval-loop
description: 'Conduct a local Publisher evaluation loop in five steps: scrape/run, eval, diagnose, improve, checkpoint. You are the conductor: import cases into the file ledger, spawn a blind answerer, then run eval-answer, eval-diagnose, and eval-improve. Persistence is plain files: the set beside the model package in its repository, runs in the set''s workdir, never in git; checkpoints are git commits of the model repo. `eval.py` runs each step from the set''s eval.toml. Use to score a model, diagnose failures, improve behind an acceptance check, or roll back a bad direction.'
---

# The Evaluation Loop

You conduct this loop. There is no batch orchestrator to start, no eval API,
and no eval MCP tools. The ledger is plain files: the set in the model
package's git repository, and each run in the set's workdir
(`reference/ledger-schema.md` in `skill:eval-answer` defines every file and
event). `scripts/eval.py` runs each step from the set's `eval.toml`;
`reference/running-a-run.md` has the commands. Scoring is an LLM judge you spawn per case. There is no
scripted scorer, and there will not be one: a script that can pass a wrong
answer is worse than none. The scripts under `scripts/` run the loop -- they
answer, re-execute, spawn the judge, compare runs, and write the ledger -- but
none of them decides whether an answer was right.

```
scrape/run  ->  eval  ->  diagnose  ->  improve  ->  checkpoint
```

**This skill conducts; it does not restate.** Scoring lives in
`skill:eval-answer`. Components and owners live in `skill:eval-diagnose`.
Edit rules live in `skill:eval-improve`.

Do not merge **eval** into **diagnose**. A conductor who scores while
explaining writes the explanation into the score. Do not skip the **acceptance
check** inside improve. The acceptance check decides whether *this* edit
stays. **Checkpoint** decides whether a *sequence* of kept edits can be
undone.

## Where the rest of this lives

This file is the procedure. What it used to carry inline is in the files below,
each read at the moment it is needed, not on every run.

| When | Read |
|---|---|
| deciding what to run next: an experiment on a slice, or a record of the whole set | `reference/team-workflow.md` |
| the set does not exist yet, or has never run | `reference/setting-up-a-set.md` |
| sizing, splitting or growing a set | `reference/sizing-a-set.md` |
| about to run one | `reference/running-a-run.md` |
| choosing where the answerer's tools come from, or running against a hosted platform | `reference/targets.md` |
| scraping cases out of production traffic | `reference/log-scrape.md` |
| scoring a session that ran on another host | `reference/replaying-a-logged-session.md` |
| a golden is wrong, doubted, or out of step with the model | `reference/golden-side-door.md` |
| auditing a golden you doubt, or a set you did not author | `reference/auditing-a-golden.md` |
| you are the repair agent an optimize workflow started | `reference/repair-agent.md` |
| deciding whether an edit stays | `reference/acceptance-check.md` |
| quoting a number, setting the band, or an unstable question | `reference/measurement.md` |
| measuring whether `get_context` returns the right fields, with no answerer | `reference/retrieval-replay.md` |
| keeping runs, sharing them with a team through a store, or comparing package versions | `reference/sharing-runs.md` |
| the user asks to optimize the model: the objective, what to measure, the options, and going back a step | `reference/optimization-loop.md` |
| timing queries, simulating a table before building it, or speeding queries up with a rollup, a materialization or an extract | `reference/query-performance.md` |
| what a day costs, where each table is priced, extracts, bytes | `reference/cost-model.md` |
| what a stored latency number means: its unit, who writes it, what null means | `reference/latency-data.md` |
| measuring production: ingesting logs, judging a sample of real turns, or checking a prediction after a change shipped | `reference/optimization-loop.md` § The optimization package |
| running an optimize workflow (measure or improve quality or latency, review a set) | `workflows/concepts.md` and `reference/recording.md`, then the workflow's file |
| optimizing on a laptop with a local Publisher, with no host | `reference/optimizing-locally.md` |
| the run finished and someone has to read it | `skill:eval-report` |
| you changed judge doctrine or its inputs | `reference/checking-the-judge.md` |

Read the file, do not work from the summary here. The acceptance-check rules and
the golden side door are both places where acting on a half-memory of the rule
produces a confident wrong answer rather than an error.

## The five steps

| Step | Job | Writes |
|---|---|---|
| **a. scrape / run** | Put cases in the ledger; spawn a blind answerer | cases; `attempt`, `tool_call` |
| **b. eval** | Judge the answer; score which required entities retrieval delivered | `score` |
| **c. diagnose** | Why it failed, who owns it | `issue` / `issue_status`, in the run's `findings.jsonl`. Stop. Do not edit. |
| **d. improve** | One smallest model edit, then the acceptance check | improve writes `candidate`; you write `acceptance_check`. Revert on reject. |
| **e. checkpoint** | Git commit after an acceptance check that kept the edit | `checkpoint` event, then the commit |

Every run then **reports** (below). A run whose result exists only as JSONL and
a scrolled-away console summary has not been delivered.

**scrape** and **run** share a letter but are not the same job. Scrape writes
cases. Run writes attempts. Do not invent questions and score
them in one breath.

**Step d is `skill:eval-improve`, not a hand edit plus another arm.** This has
happened: edits made by hand and published, then checked by re-running the
whole arm, with the golden repaired at the same time. The ledger had no
`candidate`, `acceptance_check` or `checkpoint` event, so the change could not
be traced to the model, the golden or the answerer. The acceptance check replaces
that re-run: it answers every question and scores the edit on the working
ones, for less than the arm.

### Scrape, minimally

Freeze each case's `split` (`dev`, `holdout`, or `test`) when you import. The rest, and scraping from production logs: `reference/scrape-minimally.md`.

### Mode aliases

Older mode names still work as aliases for how far one run walks:

| Alias | Steps |
|---|---|
| `measure` | scrape/run + eval (`eval.py package` then needs `--without-diagnosis`) |
| `triage` | plus diagnose |
| `improve` | plus improve + acceptance check + checkpoint on accept |

Say which alias (or which steps) you are running before the first question.
Record it in `run.json`. Do not mix steps in a way that lets the answerer see
gold, issues, or the model file.

Most runs should stop after eval. Diagnose when you need a histogram of
components and owners. Improve only for diagnosed *model* gaps, one batch at
a time. Checkpoint only after the acceptance check **accepts**.

## Roles

| Role | Sees |
|---|---|
| **Answerer** | The question and the Malloy tools. Never the golden, `evals/`, the model file, or any hint it is being evaluated. |
| **Judge** | The golden and the prediction. Never conducts, never answers, never edits. One fresh subagent per verdict (`skill:eval-judge`). |
| **You (conductor / improver)** | In this five-step loop, everything. In an optimize workflow (`workflows/`), the dev questions' keys, rubrics and truth, never a holdout or test golden: those are sealed in the set's `held-out/` folder (`workflows/concepts.md`, "Who reads which golden"). |
| **Acceptance check** | The edit and the evidence. Never the improver's self-assessment alone. |

The answerer stays blind. That is not optional. A grader-visible answerer
writes toward the expected answer, and the score is fiction.

There are no eval MCP tools on purpose. The answerer inherits your tools,
including Shell and Read, so any eval convenience surface would also be a
gold path for it. Blindness is prevention plus detection, not a guarantee:
`eval-answer` runs the contamination checklist on every attempt, which is
why you keep a host-side tool-use log per answerer.

## Pick the target first

Both a local model server and a hosted platform expose the same two tools the
answerer needs, `get_context` and `execute_query`, so the loop runs against
either. What differs is which model is answering and whose data it reads, and
those are two separate axes:

| Target | Model under test | Data | Can edit and re-test? |
|---|---|---|---|
| **Local (direct)** | your working files | local (for example duckdb), or a direct warehouse connection | yes |
| **Local (proxied)** | your working files | the platform's connection, through a proxy connection type | yes |
| **Remote** | the published version, through the platform's hosted `get_context`/`execute_query` | the platform's | no, publishing is not an eval action |

The middle row is the one worth knowing about: it decouples the two axes, so you
can evaluate a model you are still editing against the customer's real data. It
is a connection configuration, not a feature.

Three rules hold on every target. Each guards against a mistake that produces confident
nonsense rather than an error:

- **The answerer and the conductor must hit the same target.** If the answerer
  queries the published model and you re-execute its query against your edited
  local copy, the score describes neither. Decide the target before the first
  question and record it.
- **Pin the version the target actually served, not the one you happen to have.**
  A local target pins a commit; a platform target pins the published version.
  Recording a local commit for a run that queried a published model is a pin
  that means nothing.
- **Every run records which package version answered**, as `packageVersion` in
  `run.json`, the same shape on a laptop and on a host, so scores line up by
  version (`eval.py versions`). A local package is a working copy unless the
  server runs with `PUBLISHER_PACKAGE_VERSIONING=on` and the package was
  published. A working copy records `id: null` and its publisher.json
  `baseVersion`: that is the normal case for a replay or a targeted run while
  you edit. To score a published version locally, publish it, then pass
  `--target-version <v>`. Locally that must be the version serving `latest`,
  because the local MCP tools cannot pin one, and a run during which `latest`
  moves is left `incomplete` and exits 1. A full run is the one to pin to a
  version: it is the record of how that version scored.

Where the answerer's tools come from (`--mcp-url`: a local Publisher, an
extension's bridge, or a hosted endpoint), which target suits which job, and
the checks before a platform run: `reference/targets.md`. In short, a run
that includes **improve** needs a local target.

## Before you start

Read `reference/before-you-start.md` before the first question of a run:
before the first run on a set, and again when the set, the server or the
repository changes. Its seven steps cover where the model and the set live
in git and where runs go, the server and its health check, loading the set
and counting the cases that can take a verdict, the pins `eval.py run`
freezes, and making each answerer prompt from the stored case.

## Per question

1. Health-check again.
2. Spawn a *fresh* blind subagent. Give it only the question text and the
   Malloy analysis tools. Tell it to follow the `malloy-analysis` skill. Do not
   mention eval, gold, scoring, or this skill.
3. Keep a host-side tool-use log for that subagent (name, input path or
   command, MCP tool name). Publisher traces see MCP only; a Read of a gold
   CSV is invisible server-side.
4. `skill:eval-answer`: contamination first, then re-execute, then the judge,
   then events.
5. `skill:eval-diagnose` only when this run includes diagnose, only on dev
   cases, and only after the score event exists.
6. `skill:eval-improve` only when this run includes improve, and only for
   `owner: model`. Then run the acceptance check. On accept, checkpoint.

## Report the run, or nobody can read it

A run directory is JSONL. It is a record, not a result, and the console summary
scrolls away. **Every run ends by producing something a person can open**, and
that job is `skill:eval-report`: it builds the servable run package (the case
matrix app and the aggregate report) and gives the template for the write-up.

Read it at the end of every run, including a run that failed. The standing
complaint about this loop is that "a bunch of stuff happens and it is hard to
know the actual results", and a ledger nobody renders is why.

Two rules from it are worth repeating here, because they are the ones a
conductor skips:

- **Separate a MODEL failure from an EVAL failure.** A wrong answer and a
  broken measurement look identical in a pass rate and have nothing else in
  common. An arm holding a truncated, contaminated or environment-failed
  attempt has no rate to quote at all.
- **Say when a step did not run, and why.** `improve` not running because every
  cluster came back `owner: agent-skill` is a RESULT, and it reads identically
  to having forgotten unless it is written down.

Keep the write-up in the repository beside the set, not in a chat log and not
in `~/Downloads`.

## Checkpoint

A checkpoint is a git commit of the model repository, taken after an acceptance check
accepts, so a bad improve direction can be rolled back. It is not a report,
and it is not a remote publish.

1. Commit the model files in one commit; put the run's label and `runId` and
   the closed issue ids in the message (`eval.py accept` prints one). The run itself stays in the workdir
   (and wherever you export it); the message is what ties the commit to it.
2. Append the `checkpoint` event (`action: created`, label, `modelGitSha`
   from the commit you just made, issueIds). The event line itself rides in
   the next commit; append-only logs trail by one commit and that is fine.
3. Confirm `git status` is clean for the model files.

**Restore**: `git checkout <sha> -- <model files>` (or `git revert` the
checkpoint commits), then `eval.py publish` (with versioning on, bump the
version first: a published version never changes), then append a `checkpoint`
event with `action: restored` and the sha. Readers return to the model that
existed before the bad direction.

Take a checkpoint of the current model *before* the first improve batch if no
commit pins it yet. Rolling back by hand is guesswork.

If reload reports `mode: reinstalled`, the package was re-fetched from its
install location and may have overwritten the restored files. Prefer in-place
/ watch-mounted packages for this loop.

## Out of scope

The ledger is files and the checkpoints are git commits of the model
repository. A server, local or hosted, only serves the model being measured;
it is never where a checkpoint or a score is kept. Do not:

- treat a published version as a checkpoint or a learning curve. A score
  belongs to a run in the ledger, and a checkpoint is a commit
- write a script that decides what to do next. `eval.py routine` is the one
  scripted pass, and it runs a fixed sequence with its own stops (the turn
  cap, `--max-edits`, `--max-rejected`, `--max-cost-usd`). It never chooses
  which step comes next from a result. When a result needs a judgement (is
  this golden right, is this failure the model's, is this edit safe), you
  make it, or the routine stops and writes it down for a person
- score by string-diffing rows instead of judging them, or reintroduce a
  scripted row oracle: one that can pass a wrong answer is worse than none
- wait for a bigger gold set before the loop can run; dev/holdout on what
  exists beats waiting
- register eval MCP tools or stand up an eval API
- encode unsettled goldens into the model

## Prime directives

- Improve edits the model repo and nothing else: a `.malloy` file, or a package
  skill in the package's `default` skill set. No
  question text, qids, or expected values in any name, doc, or comment.
- **You are measuring a model, not reviewing this harness.** Read a script when
  a number you have to report cannot be explained otherwise, and stop there. Do
  not audit the scripts, propose fixes to them, or hand back tooling critique
  in place of a result -- a run that ends in harness feedback has not answered
  the question it was asked. A defect that changed a number gets one sentence
  in the report; a defect that changed nothing gets one line in chat, once.
  Fixing it is a different task, and the user starts it.
- When the environment misbehaves, stop. Never diagnose a sick system. The
  harness is part of the environment: a known-broken measurement does not
  become quotable by being finished. Measured against this directive, an arm
  already paid for gets quoted anyway -- it happened three times in one run,
  once with the confound stated in the same message that started the arm -- so
  the harness now enforces the parts it can. A run with a truncated or
  contaminated attempt prints no pass rate and records `status: incomplete`,
  and `flip_table.py` names what one arm left unscored that the other did not.
  `run --recover` answers each such case once more (a truncated one at double
  the cap) and keeps the first attempt; with `--rebuild` it finishes a run that
  ended incomplete, in place. A case voided twice is left out of the rate and
  named. The routine passes `--recover`.
  Read `run_error` on the attempts
  and the INCOMPLETE line before quoting any number.
- When a subagent disagrees with you, probe. Do not win by authority.
- When a rule here is wrong, change this file and note it on the run.

## Related skills

- `skill:eval-answer`: contamination, judge protocol, events. Its
  `reference/ledger-schema.md` is the file contract; `skill:eval-judge` is
  the judge.
- `skill:eval-diagnose`: component, owner, issue events. No edit.
- `skill:eval-improve`: smallest model edit, probe receipts, no self-accept.
- `skill:eval-report`: the run package and the write-up a person reads.
- The `malloy-analysis` skill: what the blind answerer follows. It is installed
  from the `analysis` manifest group, not the `eval` group.

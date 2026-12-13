---
name: eval-loop
description: 'Conduct a local Publisher evaluation loop in five steps: scrape/run, eval, diagnose, improve, checkpoint. You are the conductor: import cases into the file ledger, spawn a blind answerer, then run eval-answer, eval-diagnose, and eval-improve. Persistence is plain files: the set beside the model package in its repository, runs in the set''s workdir, never in git; checkpoints are git commits of the model repo. `eval.py` runs each step from the set''s eval.toml. Use to score a model, diagnose failures, improve behind an acceptance check, or roll back a bad direction.'
---

# The Evaluation Loop

You conduct this loop. There is no batch orchestrator, no eval API, and no
eval MCP tools. The ledger is plain files: the set in the model package's git
repository, and each run in the set's workdir (`skill:eval-answer`'s
`reference/ledger-schema.md` defines every file and event). `scripts/eval.py`
runs each step from the set's `eval.toml`; `reference/running-a-run.md` has
the commands.

The scripts answer, re-execute, compare runs and write the ledger. Whether an
answer is right is decided by an LLM judge per case, with one exception: a
plain-number golden whose re-run rows and prose hold every value is passed by
code. That code can only pass an answer, never fail one; anything else goes to
the judge.

```
scrape/run  ->  eval  ->  diagnose  ->  improve  ->  checkpoint
```

Scoring lives in `skill:eval-answer`, causes and owners in
`skill:eval-diagnose`, edit rules in `skill:eval-improve`. Do not merge eval
into diagnose: a conductor who scores while explaining writes the explanation
into the score. Do not skip the acceptance check inside improve.

## Where the rest of this lives

Read the file when you reach the moment, not the summary here.

| When | Read |
|---|---|
| choosing what to run next | `reference/team-workflow.md` |
| the set does not exist yet, or has never run | `reference/setting-up-a-set.md` |
| sizing, splitting or growing a set | `reference/sizing-a-set.md` |
| about to run one | `reference/running-a-run.md` |
| where the answerer's tools come from; a hosted platform | `reference/targets.md` |
| cases from production logs | `reference/log-scrape.md` |
| scoring a session that ran on another host | `reference/replaying-a-logged-session.md` |
| what is true, how a try is scored, the failure groups, the kinds of edit, who signs off | `reference/framework.md` |
| a golden is wrong, doubted, or out of step with the model | `reference/golden-side-door.md`, `reference/auditing-a-golden.md` |
| you are the repair agent | `reference/repair-agent.md` |
| deciding whether an edit stays | `reference/acceptance-check.md`, `reference/keep-rule.md` |
| quoting a number, voids, the band, an unstable question | `reference/measurement.md` |
| does `get_context` return the right fields, no answerer | `reference/retrieval-replay.md` |
| keeping or sharing runs, comparing package versions | `reference/sharing-runs.md` |
| optimizing the model, the optimization package, production logs | `reference/optimization-loop.md` |
| query speed, simulating a table | `reference/query-performance.md` |
| cost and bytes; what a stored latency number means | `reference/cost-model.md`, `reference/latency-data.md` |
| an optimize workflow | `workflows/concepts.md`, `reference/recording.md`, then the workflow's file |
| optimizing on a laptop, no host | `reference/optimizing-locally.md` |
| the boxes (`box.py`) | `reference/boxes.md` |
| which agent reads what | `reference/roles.md` |
| the run finished | `skill:eval-report` |
| you changed judge doctrine or its inputs | `reference/checking-the-judge.md` |

## The five steps

| Step | Job | Writes |
|---|---|---|
| **a. scrape / run** | Put cases in the ledger; spawn a blind answerer | cases; `attempt`, `tool_call` |
| **b. eval** | Judge the answer: its outcome and its route. Score whether search returned what one route of the golden needs | `score` |
| **c. diagnose** | Why it failed, who owns it | `issue` / `issue_status` in the run's `findings.jsonl`. Do not edit. |
| **d. improve** | One smallest model edit that states its kind (`skill:eval-improve`), then the acceptance check | improve writes `candidate`; you write `acceptance_check`. Revert on reject. |
| **e. checkpoint** | Git commit after the acceptance check kept the edit | the commit; a `checkpoint` event only outside `R` ("Checkpoint" below) |

Scrape writes cases; run writes attempts. Do not invent questions and score
them in one breath. Step d is never a hand edit followed by another full run:
without the `candidate`, `acceptance_check` and `checkpoint` events the change
cannot be traced. Every run then reports (`skill:eval-report`).

Scraping: freeze each case's `split` at import (`skill:eval-import`); sizes
and groups are in `reference/sizing-a-set.md`; production logs in
`reference/log-scrape.md`.

### Mode aliases

| Alias | Steps |
|---|---|
| `measure` | scrape/run + eval (`eval.py package` then needs `--without-diagnosis`) |
| `triage` | plus diagnose |
| `improve` | plus improve + acceptance check + checkpoint on accept |

Say which alias you are running before the first question and record it in
`run.json`. Most runs stop after eval. Improve only diagnosed model gaps, one
batch at a time.

## Roles

| Role | Sees |
|---|---|
| **Answerer** | The question and the Malloy tools (`get_context`, `execute_query`). Never the golden, `evals/`, the model file, or any hint it is being evaluated. |
| **Judge** | The golden and the answer. One fresh subagent per verdict (`skill:eval-judge`). Never answers or edits. |
| **You (conductor / improver)** | In this five-step loop, everything. In an optimize workflow, the working questions' goldens only (`workflows/concepts.md`, "Who reads which golden"). |
| **Acceptance check** | The edit and the evidence, never the improver's self-assessment alone. |

The answerer stays blind, or the score is fiction. There are no eval MCP tools
because the answerer inherits your tools, so any eval surface would be a path
to the golden. Keep a host-side tool-use log per answerer; `eval-answer`'s
contamination check reads it. Every agent role and what it reads:
`reference/roles.md`.

## Pick the target first

| Target | Model under test | Data | Can edit and re-test? |
|---|---|---|---|
| **Local (direct)** | your working files | local, or a direct warehouse connection | yes |
| **Local (proxied)** | your working files | the platform's connection, through a proxy connection | yes |
| **Remote** | the published version, through the platform's hosted tools | the platform's | no |

- The answerer and the conductor hit the same target. Decide it before the
  first question and record it.
- Pin the version the target served: the published version on a platform.
  Locally the run records the model's commit only when `--model-repo` names
  the repository; otherwise it is null.
- Every run records `packageVersion` in `run.json`, so scores line up by
  version (`eval.py versions`). A local package is a working copy (`id: null`
  and its publisher.json `baseVersion`) unless the server runs with
  `PUBLISHER_PACKAGE_VERSIONING=on` and the package was published. To score a
  published version locally, publish it and pass `--target-version <v>`; it
  must be the version serving `latest`, and a run during which `latest` moves
  is left `incomplete` and exits 1.

`--mcp-url` and the checks before a platform run: `reference/targets.md`. A
run that includes improve needs a local target.

## Before you start

Read `reference/before-you-start.md` before the first run on a set, and again
when the set, the server or the repository changes.

## Per question

1. Health-check again.
2. Spawn a fresh blind subagent with only the question text and the Malloy
   analysis tools. Tell it to follow the `malloy-analysis` skill. Do not
   mention eval, goldens, scoring, or this skill.
3. Keep a host-side tool-use log for it (name, input path or command, MCP
   tool name). Publisher traces see MCP only.
4. `skill:eval-answer`: contamination, re-execute, judge, events.
5. `skill:eval-diagnose` only when this run includes diagnose, only on working
   cases, and only after the score event exists.
6. `skill:eval-improve` only when this run includes improve, and only for
   `owner: model`. Then the acceptance check; on accept, checkpoint.

## Checkpoint

A checkpoint is a git commit of the model repository after an acceptance
check accepts. It is not a report and not a remote publish. In a workflow run
(`R`), you commit each kept edit, whether kept at search or by `R decide`,
before the next `R candidate`: one commit of the model's files, with the
candidate id in the message. R stores the kept edit with its diff, and its
commit once it sees one, when the next candidate opens or at `R end`; it says
so when it finds none. `R pr` stores the pull request. Write no `checkpoint`
event there; the steps below are for a run without `R`.

1. Commit the model files in one commit, with the run's label, `runId` and the
   closed issue ids in the message (`eval.py accept` prints one).
2. Append the `checkpoint` event (`action: created`, label, `modelGitSha`,
   issueIds). It rides in the next commit.
3. Confirm `git status` is clean for the model files.

**Restore**: `git checkout <sha> -- <model files>` (or `git revert` the
checkpoint commits), then `eval.py publish` (with versioning on, bump the
version first), then append a `checkpoint` event with `action: restored` and
the sha.

Commit the current model before the first improve batch if no commit pins it.
If reload reports `mode: reinstalled`, the package was re-fetched and may have
overwritten restored files; use watch-mounted packages for this loop.

## Out of scope

- A published version is not a checkpoint. Scores live in the ledger.
- No script decides what to do next. `eval.py routine` runs a fixed sequence
  with its own stops (the turn cap, `--max-edits`, `--max-rejected`,
  `--max-cost-usd`) and stops for a person when a result needs judgement.
- No string-diffing rows in place of the judge.
- Do not wait for a bigger set; working and holdout on what exists is enough.
- No eval MCP tools or eval API.
- Do not encode unsettled goldens into the model.

## Prime directives

- Improve edits the model repo only: a `.malloy` file, or a package skill in
  the package's `default` skill set. No question text, qids or expected values
  in any name, doc or comment.
- You are measuring a model, not reviewing this harness. Read a script only to
  explain a number you must report. A defect that changed a number gets one
  sentence in the report; fixing it is a separate task the user starts.
- When the environment misbehaves, stop. A run with a truncated or
  contaminated attempt prints no pass rate and records `status: incomplete`;
  read `run_error` and the INCOMPLETE line before quoting any number.
  `run --recover` and `--rebuild` are in `reference/measurement.md`, "Voided
  answers".
- When a subagent disagrees with you, probe. Do not win by authority.
- When a rule here is wrong, change this file and note it on the run.

## Related skills

- `skill:eval-answer`: contamination, judge protocol, events, the ledger
  contract. `skill:eval-judge` is the judge.
- `skill:eval-diagnose`: cause, owner, issue events. No edit.
- `skill:eval-improve`: smallest model edit, probe receipts, no self-accept.
- `skill:eval-report`: the run package and the write-up.
- The `malloy-analysis` skill: what the blind answerer follows, installed from
  the `analysis` manifest group.

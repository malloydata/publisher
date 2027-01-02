<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Release plan: <minor>

Copy this file to `docs/plans/<minor>-plan.md` and open it as a PR, so its review is on record.
Fill every part. [release-process.md](../release-process.md) explains how the plan is reviewed and
run. The plan has sixteen parts; the three design reviews are sections of part 2, not parts of
their own. Decisions are settled on the open plan PR through its daily digest, and the PR merges
once, at kickoff, never as a draft. After kickoff, parts 1 to 15 change only through a reviewed
edit, logged under Decisions.

`node scripts/release/plan-check.mjs docs/plans/<minor>-plan.md` reports, for each row of Part 4,
whether it is ready to start and ready to land. When the plan merges, its `--generate` mode turns
each row into a ledger step on the `release-state/<minor>` branch (the version without dots, such
as `release-state/0290`), a tracking issue and an agent brief; Part 16 adds the steps that are not
PR rows.

- **Tracking issue:** #
- **Milestone:**
- **Author:**
- **Reviewer:**

This repository is public. The plan names consumer steps and PR numbers, but no deployment cell
names, customer names or metric values. Those live in the consumer's private records, linked by
reference.

## People do

Every step only the maintainer can take, so agents know what they wait on and the maintainer knows
what to expect. An agent that finds a step only a person can take, and that is not listed here, adds
it in the plan PR. `plan-check.mjs` requires this section in a plan for 0.31.0 or later.

| Step                                               | When                             | Agents wait on it to              |
| -------------------------------------------------- | -------------------------------- | --------------------------------- |
| Approve the annotation, API and security-path rows | On the plan PR, before kickoff   | Start those rows                  |
| Approve the protected conformance deployment       | When its run asks                | Finish the conformance run        |
| Override DCO on a sync from `main`                 | When a sync PR's DCO check fails | Merge the sync                    |
| Change a ruleset or repository setting             | When a row or step needs it      | Merge what needs it               |
| Give the landing approval                          | When the release branch is green | Land the release branch on `main` |
| Decide `skip_gates`, if asked                      | Before the release is dispatched | Dispatch the release              |

## 1. Scope

Each item's outcome for a user or operator, and its issue. Then what was deferred.

| Item | Outcome | Issue |
| ---- | ------- | ----- |
|      |         |       |

Deferred:

-

## 2. Design

An approved design doc or decision record for each behavior change. Nothing left as "TBD".

| Behavior change | Design doc or decision | Approved by |
| --------------- | ---------------------- | ----------- |
|                 |                        |             |

### 2.1 Design-doc diff

Where this plan, or the code it touches, disagrees with the design docs that exist:
[architecture.md](../architecture.md), [publisher-v1.md](../publisher-v1.md) and
[design/server-structure.md](../design/server-structure.md) (with
[design/server-domain.md](../design/server-domain.md)). For each, the edit to that doc this plan
PR carries, or a decision under part 10 to accept the gap. Write "none" only if the plan changes no
design; the reviewer checks that claim.

| Design doc and section | Disagreement | Edit carried, or decision | Approved by |
| ---------------------- | ------------ | ------------------------- | ----------- |
|                        |              |                           |             |

### 2.2 The five lines, or the drafter's assumptions

The resources, their owners, the invariants, and what must not change. A reviewing engineer other
than the maintainer writes them before `design-drafter` drafts 2.3 to 2.5. When the maintainer is
the only reviewer, the drafter takes them from the PR rows and the code instead, and lists here
each assumption it made, for the maintainer to correct.

-

### 2.3 API review

The release's one list of API changes: each new or changed endpoint, wire field, setting, reason
value, error code and message, read against the API spec and
[consumer-contract.md](../consumer-contract.md). The maintainer signs the whole list once, on the
plan PR, rather than each change as it lands.

| Endpoint, field, reason or error | What it produces or changes | Owning surface | Public | What a consumer one version older can still do | Consumers row |
| -------------------------------- | --------------------------- | -------------- | ------ | ---------------------------------------------- | ------------- |
|                                  |                             |                |        |                                                |               |

API surface signed:

<!-- One line, `API surface signed (YYYY-MM-DD): <maintainer>`, added by the maintainer when the
list above is final. A later change to the list needs a new line. -->

### 2.4 Architecture review

A diagram of what calls what after this release, then each new responsibility, call, dependency,
background loop or stored state, with its owner and what happens when a dependency is down or the
two sides are one deploy apart.

| New responsibility or dependency | Owner | When the dependency is down | One deploy apart | Rollback |
| -------------------------------- | ----- | --------------------------- | ---------------- | -------- |
|                                  |       |                             |                  |          |

### 2.5 Domain-model review

The concepts this release adds or alters, where each fact is held, the lifecycle states and who
moves them, and the invariants.

| Concept | Type and owner | Where each fact is held (once) | States and who moves them | Invariants |
| ------- | -------------- | ------------------------------ | ------------------------- | ---------- |
|         |                |                                |                           |            |

## 3. Breaking changes

Who is affected, the drafted upgrade-guide row, and the deprecation-register entry
([deprecations.md](../deprecations.md)).

| Change | Who is affected | Upgrade-guide row | Register entry |
| ------ | --------------- | ----------------- | -------------- |
|        |                 |                   |                |

## 4. PR breakdown

One feature per PR, the dependencies between PRs, and the order. Each row is one unit of work: one
ledger step, one tracking issue and one agent brief, generated when the plan merges.

- **Domains:** the domain directories the row changes, from the target tree in
  [design/server-structure.md](../design/server-structure.md#2-target-tree) (such as
  `service/materialization/` or `storage/`), or `none`. Split a row that crosses more than one.
- **Size:** the files it is likely to change, then the changed lines (`40 files, 3,000 lines`; `plan-check.mjs`
  reads the first number as the files). Split a row likely over 100 files, CodeRabbit's limit, or about
  5,000 changed lines: rows that build the new code beside the old, a small row that switches it on,
  and one or more rows that delete the old code. The switch never ships.
- **Depends on:** real code dependencies only, naming other rows by their Order (`PR 3`, `M0`), or
  `none`. An ordering preference is a note below the table, not a dependency.
- **Design, Reservations:** the part 2 rows or decisions the row relies on, and its part 5 claims,
  or `none`. With the Feature cell, these make the row **ready to start**.
- **Consumers, Rollout, Monitoring:** its part 6 row, part 14 stage check and part 15 signal, or
  `none`. These make a row that is ready to start **ready to land**.

A cell left empty, `TBD`, `unknown`, `unset`, `pending`, `to confirm` or ending in `?` is not
filled; `none` is. A row whose PR cell starts `deferred`, `dropped` or `moved` is skipped.

A minor has at most one large change, its theme; a second one goes to the next minor.

The first row updates Malloy to its newest version. If that also moves DuckDB, it is the minor's one big theme
([the rule](../release-process.md#1-plan-the-release)).

| Order | PR  | Feature | Domains | Size | Depends on (real code dependency) | Design | Reservations | Consumers | Rollout | Monitoring |
| ----- | --- | ------- | ------- | ---- | --------------------------------- | ------ | ------------ | --------- | ------- | ---------- |
|       |     |         |         |      |                                   |        |              |           |         |            |

Critical path:

## 5. Reservations

Store migration numbers, setting keys, error codes and API fields, each claimed once. Check open
PRs as well as this plan.

| Kind | Name or number | Claimed by (PR) |
| ---- | -------------- | --------------- |
|      |                |                 |

## 6. Consumers

Each change a downstream consumer must absorb, the consumer PR that absorbs it, who confirms it,
and the step it must be confirmed before. A removal also needs a production usage scan showing nothing depends on it.
[consumer-contract.md](../consumer-contract.md) lists what a consumer reads. A breaking change's exact old and new form
[goes to the consumer before its code is written](../consumer-contract.md#a-breaking-change-goes-to-the-consumer-before-the-code).
The consumer's own
steps are rows in the ledger; for Credible they are the bump steps in the Credible service repository.

| Change | Consumer PR | Confirmer | Before | Usage scan (removals) |
| ------ | ----------- | --------- | ------ | --------------------- |
|        |             |           |        |                       |

## 7. Deploy order

For each wire or schema change, which side deploys first. Every change that crosses a service
boundary, or changes a schema, must keep working with each neighbor one deploy older, in both
directions.

| Change | Deploys first | Works with the neighbor one deploy older (both directions) |
| ------ | ------------- | ---------------------------------------------------------- |
|        |               |                                                            |

## 8. Test plan

Each PR's test tiers, whether it is platform-sensitive, its real-warehouse rows, and what the
upgrade test expects.

| PR  | Tiers | Platform-sensitive | Real-warehouse rows | Checkpoint |
| --- | ----- | ------------------ | ------------------- | ---------- |
|     |       |                    |                     |            |

Upgrade test expects:

-

Heavy jobs, from 0.31.0 ([Heavy test jobs](../release-process.md#heavy-test-jobs)). Priority is 1 for
the release's final checks, 2 for fixes in review, 3 for work for later releases.

| Job | When | Owner | Time limit | Priority |
| --- | ---- | ----- | ---------- | -------- |
|     |      |       |            |          |

Major engine upgrades (DuckDB, Malloy, Bun), from 0.31.0, or "none": each with its PR row, and the
job above that compares generated queries on the old and the new version before it merges
([section 2](../release-process.md#2-build-the-release-branch)).

-

## 9. Risks and rollback

What can go wrong, how we would know, and what rolling back means. State the rollback floor: the
oldest release that can still serve what this release wrote, and the test that proves it.

| Risk | How we would know | Rollback |
| ---- | ----------------- | -------- |
|      |                   |          |

Rollback floor:

<!-- One line, `Rollback floor: vX.Y.Z`: the upgrade gate on this minor's release branch reads it
and skips its downgrade step when the last release is below it (docs/release-process.md,
"Roll out"). -->

Proven by (test):

## 10. Decisions

Each open question with a recommended answer, an owner and the rows it blocks. Mark each "settle
before kickoff" or "the agent may take the default". Every open question goes into the plan PR's
daily digest, ordered by the rows it blocks; the answer is written back here the same day.

| Question | Recommended answer | Owner | Blocks (rows) | Marking |
| -------- | ------------------ | ----- | ------------- | ------- |
|          |                    |       |               |         |

## 11. Autonomy

What the agent decides alone, what it asks, and what it never does. Start from the defaults in
[release-process.md](../release-process.md#what-the-agent-decides-and-what-it-asks) and add this
release's own.

- **Decides and logs:**
- **Asks:**
- **Never:**

## 12. Budget and release trigger

The target date, what must be true to release on it, the caps, and external dependencies. No effort
estimates. When something is late, it moves, not the date
([the rule](../release-process.md#1-plan-the-release)). A cap left as `default` takes the
default given.

| Cap or trigger            | Value                                                                                                                                                                                                                                                                                                                 |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Target date               | Set at the start. The scope closes three days before it                                                                                                                                                                                                                                                               |
| Release trigger           | The conditions the release must meet on that date, such as "the gates pass on the branch's tip; the previous minor is released and the consumer runs it"                                                                                                                                                              |
| Scope cap                 | default: a row not landed when the scope closes moves to the next minor's plan, with two exceptions ([the rule](../release-process.md#1-plan-the-release)); no new row after kickoff without a reviewed plan edit; after the scope closes, only blockers (fix PRs, with no row), or what the maintainer agrees to add |
| Linux CI minutes          | default: no cap beyond the [Costs](../release-process.md#costs) rules                                                                                                                                                                                                                                                 |
| Windows and macOS minutes | default: the heavy tier only                                                                                                                                                                                                                                                                                          |
| Tokens                    | default: no cap; the ledger records each run                                                                                                                                                                                                                                                                          |
| Concurrent agents         | default: one per ready row                                                                                                                                                                                                                                                                                            |
| Review rounds per PR      | default: one full review and at most two delta reviews; a third goes to the maintainer                                                                                                                                                                                                                                |
| External dependencies     |                                                                                                                                                                                                                                                                                                                       |

## 13. Done

What must be true before the merge to `main`. Each criterion is checked by a script or a named
person. From 0.34.0 two of them are limits: the memory a start needs, and the time of a usual restart.

| Criterion | Checked by |
| --------- | ---------- |
|           |            |

## 14. Rollout

Each stage after the release, with its validation, watch window, promoter and rollback trigger. The
stages are the downstream deployment's; see the consumer's runbook (for Credible, the rollout
practice in the Credible service repository).

| Stage | Validation | Watch window | Promoter | Rollback trigger |
| ----- | ---------- | ------------ | -------- | ---------------- |
|       |            |              |          |                  |

## 15. Monitoring

The signals each stage is judged by: runnable log queries, metrics, dashboards and probers, each
with a threshold and a baseline from the previous release tag. Each breaking change has a signal
showing it works. The queries themselves live with the consumer; link them.

| Signal | Source (link to the runnable query) | Fails when | Previous-tag baseline | Stage |
| ------ | ----------------------------------- | ---------- | --------------------- | ----- |
|        |                                     |            |                       |       |

## 16. Steps

The steps that are not PR rows (kickoff, checkpoints, the landing, the release, each rollout
stage), each with its dependencies, inputs and done check. Each PR row of part 4 is a step already,
`pr-<order>`, generated with it. The consumer's rollout steps are rows here too. A step id is one
token (`kickoff`, `checkpoint-storage`); Depends on names step ids or PR rows (`PR M0`), comma
separated, or `none`. From 0.31.0 one step is the first full load test (`load-test-halfway`). Its
Depends on names the rows expected to be the first half; run it once any half of the rows have merged.

From 0.32.0 two more steps are here:

- `early-speed-check`, if the minor has a large change: the main-thread check and a short load test on
  it. Its Depends on names the last row that builds the new code, not the one that switches it on. It
  is done at the latest before the review of the PR that switches the change on.
- `sync-release-branch`: the one sync of `main`, after the last large PR and before the final test
  runs. Its Depends on names the last large PR's row.

From 0.34.0 three more are here:

- `restart-check-halfway` and `restart-check-scope`: the memory a start needs and the time of a usual restart, measured beside the
  halfway load test and again before the scope closes, against the limits part 13 names
  ([section 2](../release-process.md#2-build-the-release-branch), step 9).
- `upgrade-before-scope`: the upgrade run that comes before the maintainer is asked about the scope
  ([section 1](../release-process.md#1-plan-the-release)). Its done check is the written record of what users see and do.

With part 4 this table seeds the ledger
(`plan-check.mjs --generate`); status, leases, outputs and evidence are kept there, not here.

| Step | Depends on | Inputs | Done check |
| ---- | ---------- | ------ | ---------- |
|      |            |        |            |

## Rubric

The reviewer marks each of the sixteen parts pass or fail. Kickoff is gated per PR row, by
`plan-check.mjs`, not by the whole rubric: a row starts as soon as it is ready to start (Scope,
Design, Reservations), and lands only once it is ready to land (Consumers, Rollout, Monitoring).
The release review needs every part passing, the three design reviews included.

| Part               | Passes when                                                                                                                                                                                                                                                                   | Pass/fail |
| ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------- |
| Scope              | Every item has an outcome and an issue; the deferred list exists                                                                                                                                                                                                              |           |
| Design             | No behavior change lacks a linked, approved design; the design-doc diff is present or "none" holds                                                                                                                                                                            |           |
| Breaking changes   | Every breaking item has its upgrade row and register entry                                                                                                                                                                                                                    |           |
| PR breakdown       | No PR holds two features, crosses two domains or is likely over 100 files or about 5,000 changed lines; the minor has at most one large change; every dependency is a real code dependency; the critical path is named                                                        |           |
| Reservations       | No number or name is claimed twice, here or in open PRs                                                                                                                                                                                                                       |           |
| Consumers          | Every consumer change names its consumer PR, confirmer and date; every removal has a usage scan                                                                                                                                                                               |           |
| Deploy order       | Each change works with its neighbor one deploy older, in both directions                                                                                                                                                                                                      |           |
| Test plan          | Every PR has its tiers; every platform-sensitive or storage change has a checkpoint; from 0.31.0, each heavy job has an owner, a time limit and a priority, and each major engine upgrade has its comparison                                                                  |           |
| Risks and rollback | The floor is stated: the oldest version that can serve what this release wrote, proven by a test                                                                                                                                                                              |           |
| Decisions          | None marked "settle before kickoff" is open; each names the rows it blocks                                                                                                                                                                                                    |           |
| Autonomy           | The ask list and the never list are written down                                                                                                                                                                                                                              |           |
| Budget and trigger | The target date is set; the trigger is written as conditions; each cap is set or `default`; no effort estimate                                                                                                                                                                |           |
| Done               | Each exit criterion can be checked by a script or a named person                                                                                                                                                                                                              |           |
| Rollout            | Every stage has a validation, a watch window, a promoter and a rollback trigger                                                                                                                                                                                               |           |
| Monitoring         | Every signal is a runnable query with a threshold and a previous-tag baseline; each breaking change has a signal showing it works                                                                                                                                             |           |
| Steps              | Every step has its dependencies, inputs and done check; from 0.31.0, the first full load test is a step at the halfway point; from 0.32.0, so are the early speed check of a large change and the one sync of `main`; from 0.34.0, the two restart checks and the upgrade run |           |

The three design reviews, marked with part 2:

| Review       | Passes when                                                                                                                             | Pass/fail |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------- | --------- |
| API          | Every endpoint is placed by its resource, spec-first; every wire change has a Consumers row; the maintainer signed the list once        |           |
| Architecture | No responsibility has two owners; every new dependency has a failure mode and a rollback; no boundary in server-structure.md is crossed |           |
| Domain model | Every concept has one type and one owner; no fact is stored twice or inferred from another system's state                               |           |

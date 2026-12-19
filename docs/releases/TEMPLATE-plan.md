<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Release plan: <minor>

Copy this file to `docs/releases/<minor>-plan.md` and open it as a PR, so its review is on record.
Fill every part. [release-process.md](../release-process.md) explains how the plan is reviewed and
run. After kickoff, parts 1 to 15 change only through a reviewed edit, logged under Decisions. Part
16, Steps, is the ledger on the `release-state/<minor>` branch.

- **Tracking issue:** #
- **Milestone:**
- **Author:**
- **Reviewer:**

This repository is public. The plan names consumer steps and PR numbers, but no deployment cell
names, customer names or metric values. Those live in the consumer's private records, linked by
reference.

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

## 3. Breaking changes

Who is affected, the drafted upgrade-guide row, and the deprecation-register entry
([deprecations.md](../deprecations.md)).

| Change | Who is affected | Upgrade-guide row | Register entry |
| ------ | --------------- | ----------------- | -------------- |
|        |                 |                   |                |

## 4. PR breakdown

One feature per PR, the dependencies between PRs, and the boarding order.

| Order | PR  | Feature | Depends on (real code dependency) |
| ----- | --- | ------- | --------------------------------- |
|       |     |         |                                   |

## 5. Reservations

Store migration numbers, setting keys, error codes and API fields, each claimed once. Check open
PRs as well as this plan.

| Kind | Name or number | Claimed by (PR) |
| ---- | -------------- | --------------- |
|      |                |                 |

## 6. Consumers

Each change a downstream consumer must absorb, the consumer PR that absorbs it, and who confirms it
by when. A removal also needs a production usage scan showing nothing depends on it.
[consumer-contract.md](../consumer-contract.md) lists what a consumer reads. The consumer's own
steps are rows in the ledger; for Credible they are the bump steps in the Credible service repository.

| Change | Consumer PR | Confirmer | By  | Usage scan (removals) |
| ------ | ----------- | --------- | --- | --------------------- |
|        |             |           |     |                       |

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

## 9. Risks and rollback

What can go wrong, how we would know, and what rolling back means. State the rollback floor: the
oldest release that can still serve what this release wrote.

| Risk | How we would know | Rollback |
| ---- | ----------------- | -------- |
|      |                   |          |

Rollback floor:

## 10. Decisions

Each open question with a recommended answer, an owner and a deadline. Mark each "settle before
kickoff" or "the agent may take the default".

| Question | Recommended answer | Owner | Deadline | Marking |
| -------- | ------------------ | ----- | -------- | ------- |
|          |                    |       |          |         |

## 11. Autonomy

What the agent decides alone, what it asks, and what it never does. Start from the defaults in
[release-process.md](../release-process.md#what-the-agent-decides-and-what-it-asks) and add this
release's own.

- **Decides and logs:**
- **Asks:**
- **Never:**

## 12. Budget and dates

Caps on CI minutes, tokens and concurrent agents; the target date; external dependencies.

| Cap or date               | Value |
| ------------------------- | ----- |
| Linux CI minutes          |       |
| Windows and macOS minutes |       |
| Tokens                    |       |
| Concurrent agents         |       |
| Review rounds per PR      |       |
| Target date               |       |
| External dependencies     |       |

## 13. Done

What must be true before the merge to `main`. Each criterion is checked by a script or a named
person.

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
with a threshold. Each breaking change has a signal showing it works. The queries themselves live
with the consumer; link them.

| Signal | Source (link to the runnable query) | Fails when | Stage |
| ------ | ----------------------------------- | ---------- | ----- |
|        |                                     |            |       |

## 16. Steps

The work as steps an agent can pick up, each with its dependencies, inputs and done check. The
consumer's rollout steps are rows here too. This table seeds the ledger; status, leases, outputs and
evidence are kept there, not here.

| Step | Depends on | Inputs | Done check |
| ---- | ---------- | ------ | ---------- |
|      |            |        |            |

## Rubric

The reviewer marks each part pass or fail. The train starts only when every row passes.

| Part               | Passes when                                                                                      | Pass/fail |
| ------------------ | ------------------------------------------------------------------------------------------------ | --------- |
| Scope              | Every item has an outcome and an issue; the deferred list exists                                 |           |
| Design             | No behavior change lacks a linked, approved design                                               |           |
| Breaking changes   | Every breaking item has its upgrade row and register entry                                       |           |
| PR breakdown       | No PR holds two features; every dependency is a real code dependency                             |           |
| Reservations       | No number or name is claimed twice, here or in open PRs                                          |           |
| Consumers          | Every consumer change names its consumer PR, confirmer and date; every removal has a usage scan  |           |
| Deploy order       | Each change works with its neighbor one deploy older, in both directions                         |           |
| Test plan          | Every PR has its tiers; every platform-sensitive or storage change has a checkpoint              |           |
| Risks and rollback | Rollback is stated for every breaking change                                                     |           |
| Decisions          | Every question has a recommendation; none marked "settle before kickoff" is open                 |           |
| Autonomy           | The ask list and the never list are written down                                                 |           |
| Budget and dates   | Caps and the target date are set                                                                 |           |
| Done               | Each exit criterion can be checked by a script or a named person                                 |           |
| Rollout            | Every stage has a validation, a watch window, a promoter and a rollback trigger                  |           |
| Monitoring         | Every signal is runnable and has a threshold; each breaking change has a signal showing it works |           |
| Steps              | Every step has its dependencies, inputs and done check                                           |           |

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Release brief: <minor>

Copy this file to `docs/plans/<minor>-brief.md` and open it as a PR. One page, never more: a brief
that does not fit is two minors. [release-process.md](../release-process.md#the-brief-and-the-simplification-review)
explains the order: this brief, then the simplification review, then the maintainer's go, and only
then the plan.

- **Author:**
- **Tracking issue:** #

## Problem

What is wrong, for whom (users, operators, the downstream consumer), with the evidence: issues,
incidents, numbers.

## What ships

The breaking changes, plus one big theme. One line per future PR row: the feature and the outcome it gives.

-

## Not ready yet

Items that could not go into the release before because their design was not settled or something blocks them
([the rule](../release-process.md#the-brief-and-the-simplification-review)). One enters this minor's plan only
once it is ready.

| Item | Waits for |
| ---- | --------- |
|      |           |

## Out

What this minor explicitly does not do, by name, and where each item goes instead (`main`, when it is
ready; a later minor; nowhere).

-

## Breaking changes

Each change a consumer one version older would notice, or "none".

-

## People do

Every step only the maintainer can take in this minor: the step, when, and what the agents wait on.
The plan copies this table and keeps it current.

| Step | When | Agents wait on it to |
| ---- | ---- | -------------------- |
|      |      |                      |

## Upgrade, as run

What users saw and had to do when `main` was started on the previous release's store, and again with each
database a package depends on away: the commits, and the result in a few lines
([the rule](../release-process.md#1-plan-the-release)).

-

## Open questions

At most five, each with a recommendation. More means the brief is not finished.

| Question | Recommendation |
| -------- | -------------- |
|          |                |

## Reopen if

The evidence that would reopen this scope after the go: a new incident, a dependency that ships
differently, a row that turns out larger than one PR.

-

## Decisions

The simplification review's proposals and the maintainer's go, each dated and in the maintainer's
own words.

-

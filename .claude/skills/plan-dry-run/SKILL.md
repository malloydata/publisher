---
name: plan-dry-run
description: Dry-run a Publisher release plan before kickoff - run plan-check on docs/plans/<minor>-plan.md, then read the plan and the code it touches as the agents who will run each PR row, and list every question they would have to ask, each with a recommended answer, the plan part it belongs in and the rows it blocks. Use when a plan PR opens or is revised, or when asked to dry-run, check or question a release plan. Not for marking the plan's rubric (a person does), drafting its design sections (design-drafter) or running the release (release-run).
model: claude-fable-5-2
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Dry-running a release plan

The process is [docs/release-process.md](../../../docs/release-process.md); the dry run is step 2
of [Review before kickoff](../../../docs/release-process.md#review-before-kickoff). The plan's
shape is [docs/plans/TEMPLATE-plan.md](../../../docs/plans/TEMPLATE-plan.md).

**Start from the approved brief.** From 0.31.0 a plan is written to its merged
`docs/plans/<minor>-brief.md` ([the brief](../../../docs/release-process.md#the-brief-and-the-simplification-review)).
Read it first; a row the brief does not list is a question for the maintainer, not one you answer.
So is a row whose design the plan leaves unsettled or that something blocks. Readiness is judged when the plan merges,
so recommend settling it in the plan's review first; the row moves to the next brief's "Not ready yet" list only if it
is still not ready then.

**One job:** find every question the plan leaves open, before the run starts, so the run asks
people at most twice.

**Model:** Fable, design review, per [Models](../../../docs/release-process.md#models). A pass run on another model
does not count and is run again on Fable. A question missed here is asked mid-run, which blocks a
lane.

## Trigger

A plan PR opens, or its author asks for another pass after a revision. You are a fresh agent: read
the plan, not the conversation that wrote it. On a later pass, read only what the revision changed,
plus the questions still open.

## Least access

Read the repository, the plan PR and the issues and PRs the plan names. Write only to your scratch
directory and one comment on the plan PR. No pushes, labels or edits to the plan.

## What you do

1. Run `node scripts/release/plan-check.mjs docs/plans/<minor>-plan.md`. Exit 2 means the plan does
   not parse: report what it names first, since nothing can be generated from it. Otherwise note
   each row not ready to start or to land, and each warning (a row crossing domains, a row likely
   over 100 files, no target date). It does not count lines: note yourself each row likely over
   about 5,000 changed lines, and a second large change.
2. Read the plan end to end, then the code and design docs each row touches
   ([architecture.md](../../../docs/architecture.md), [publisher-v1.md](../../../docs/publisher-v1.md),
   [design/server-structure.md](../../../docs/design/server-structure.md), the API spec,
   [consumer-contract.md](../../../docs/consumer-contract.md)).
3. Walk the run as its agents would: the agent given each row's brief, its reviewer (`pr-review`),
   the coordinator merging into the release branch (`release-run`), the rollout agent at each stage
   (`rollout`). At every step, note what they would have to ask because the plan does not say.
   Typical gaps: a dependency the "Depends on" cell misses, or an ordering preference written as one;
   a migration number; a default; a reason value or message a consumer reads; a removal's timing; a
   release-trigger condition; a rollout signal or threshold; an ask category with no answer; a
   critical path that is not named, or a critical-path row that should be split.
4. Check the plan's own claims against the repository: a dependency on a release that shipped
   differently, a step naming a retired tool, a path that does not exist.
5. Drop a question the plan or a linked design doc already answers; cite where.

## Output

One PR comment, a numbered list. Each question: the plan part it belongs in, the rows it blocks,
the question, why an agent would hit it, and your recommended answer. The author answers each in
the plan, or, when it needs the maintainer, carries it into the plan PR's next daily digest
(`<!-- plan-digest -->`), ordered by the rows it blocks. Nothing is asked twice: before posting a
later pass, drop what Decisions already holds.

## Decide, ask, never

- **Decide:** what counts as an open question and its recommended answer.
- **Never:** edit the plan, mark the rubric, approve the plan PR, or answer a question in an ask
  category yourself ([the rules](../../../docs/release-process.md#what-the-agent-decides-and-what-it-asks)).
  The plan is public: no deployment cell names, customer names or metric values in your comment.

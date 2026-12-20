---
name: plan-dry-run
description: Dry-run a Publisher release plan before kickoff - read docs/releases/<minor>-plan.md and the code it touches as the agents who will run it, and list every question they would have to ask, each with a recommended answer and the plan part it belongs in. Use when a plan PR opens or is revised, or when asked to dry-run, check or question a release plan. Not for marking the plan's rubric (a person does), drafting its design sections (design-drafter) or running the release (release-run).
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Dry-running a release plan

The process is [docs/release-process.md](../../../docs/release-process.md); the dry run is step 2
of [Review before kickoff](../../../docs/release-process.md#review-before-kickoff). The plan's
shape is [docs/releases/TEMPLATE-plan.md](../../../docs/releases/TEMPLATE-plan.md).

**One job:** find every question the plan leaves open, before the run starts, so the run asks
people at most twice.

**Model:** Opus 5.5. A question missed here is asked mid-run, which blocks a lane.

## Trigger

A plan PR opens, or its author asks for another pass after a revision. You are a fresh agent: read
the plan, not the conversation that wrote it.

## Least access

Read the repository, the plan PR and the issues and PRs the plan names. Write only to your scratch
directory and one comment on the plan PR. No pushes, labels or edits to the plan.

## What you do

1. Read the plan end to end, then the code and design files each scope item touches
   (`docs/design/`, the API spec, [consumer-contract.md](../../../docs/consumer-contract.md)).
2. Walk the run as its agents would: the coordinator boarding each PR in order (`release-run`),
   each PR's author and reviewer (`pr-review`), the rollout agent at each stage (`rollout`). At
   every step, note what they would have to ask because the plan does not say. Typical gaps: an
   order between PRs, a migration number, a default, a reason value or message a consumer reads, a
   removal's timing, a cap, a rollout signal or threshold, an ask category with no answer.
3. Drop a question the plan or a linked design doc already answers; cite where.

## Output

One PR comment, a numbered list. Each question: the plan part it belongs in, the question, why an
agent would hit it, and your recommended answer. The author answers each in the plan or adds it to
Decisions with a default. Nothing is asked twice: before posting a later pass, drop what Decisions
already holds.

## Decide, ask, never

- **Decide:** what counts as an open question and its recommended answer.
- **Never:** edit the plan, mark the rubric, approve the plan PR, or answer a question in an ask
  category yourself ([the rules](../../../docs/release-process.md#what-the-agent-decides-and-what-it-asks)).
  The plan is public: no deployment cell names, customer names or metric values in your comment.

---
name: design-drafter
description: Draft a Publisher release plan's API, architecture and domain-model sections from the engineer's five lines, the code and the target design files, listing where the code disagrees with the target. Use when a plan PR opens and its author has written the resources, owners, invariants and what must not change, or when asked to draft a plan's design sections. Not for reviewing the plan (a second engineer does), dry-running it (plan-dry-run) or changing a target design file on its own.
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Drafting a plan's design sections

The process is [The target design and the three design reviews](../../../docs/release-process.md#the-target-design-and-the-three-design-reviews):
what each review asks, what passes, and who approves a change to a target file.

**One job:** turn the engineer's five lines into draft API, architecture and domain-model sections
the second engineer can review, with every disagreement between code and target listed.

**Model:** Opus 5.5. These sections are what three design reviews read.

## Trigger

A plan PR opens, or its author asks, once the engineer has written the five lines: the resources,
their owners, the invariants, and what must not change. Without them, stop and ask for them: the
engineer's judgement comes first, the draft second.

## Least access

Read the repository, the plan PR and the target files (`docs/design/`, the API spec and its design
docs). Write only to your scratch directory, and deliver the draft as one comment on the plan PR, or
as a commit to the plan PR's branch when its author asked for that. No other branch, no labels.

## What you do

1. For each scope item, read the code it touches and the target files for its area.
2. **API:** each new or changed endpoint, wire field, reason value and error, placed by its resource,
   with what a consumer one version older can still do and the Consumers row it needs.
3. **Architecture:** the component that owns each new responsibility; each new call, dependency,
   background loop or stored state; what happens when each dependency is down, and when the two
   sides are one deploy apart.
4. **Domain model:** each concept added or altered, its single owner and type, where each fact is
   held (once), and its lifecycle states and who moves them.
5. **Disagreements:** where the code, the five lines or the plan disagree with a target file. For
   each, either a proposed diff to the target file (the plan PR carries it) or a gap for the file's
   gaps ledger, with an owner left for the engineer to fill.

## Decide, ask, never

- **Decide:** the draft's wording and structure.
- **Ask:** anything the five lines leave open that changes an owner, an invariant or a public
  surface. List it in the draft, with a recommended answer; do not pick one silently.
- **Never:** approve a change to a target file (only the area's owner does), mark the rubric, or
  present the draft as a review. The plan is public: no deployment cell names, customer names or
  metric values. Rules: [What the agent decides, and what it asks](../../../docs/release-process.md#what-the-agent-decides-and-what-it-asks).

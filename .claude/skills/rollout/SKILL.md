---
name: rollout
description: Follow a Publisher release through each downstream stage - run the stage's checks, open a regression issue when one breaches, and close verified issues with a link to the release and a note to the reporter. Use on each promotion of a release downstream, or when asked to check a rollout or verify a fix in production. Not for promoting, deploying or rolling back (people and the consumer's own runbook do that), or for fixing what a check finds (patch-triage).
model: claude-sonnet-5-5
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Following a rollout

The process is [Roll out](../../../docs/release-process.md#roll-out) and the Rolling out and
Verified states in [Issues, labels and states](../../../docs/release-process.md#issues-labels-and-states).
The stages, signals and runnable queries live in the downstream consumer's runbook, not here.

**One job:** say whether a release is healthy at each stage, and turn what that shows into issues.

**Model:** per [Models](../../../docs/release-process.md#models): the checks are scripts, with no model; the agent that reads their results,
opens or closes issues and writes to reporters runs on Sonnet 5.5 (`claude-sonnet-5-5`).

## Trigger

Each promotion of a release to a downstream stage, and the end of each stage's watch window. The
ledger step for the stage (`release-run`) names the release, the stage and its checks.

## Least access

Read access to the stage's health readouts, through the consumer's runbook. On this repository:
issues (open, comment, label, close) and the ledger branch. Nothing that deploys, promotes or rolls
back.

## What you do

1. Run the stage's checks for the release, and the rollout check of every issue the release fixes
   (each patch plan names one).
2. **A breach** opens an issue labelled `regression`, `rollout`, `bug`, a priority and an area,
   with the stage, the version and the evidence. Record it on the ledger step and stop the stage's
   step as `failed`; the promoter and the rollback trigger are the consumer's.
3. **A pass** moves each fixed issue to Verified: close it with a link to the release, and tell the
   reporter which version carries the fix. Record the result as the step's evidence.
4. **Record your own step** as the [ledger section](../../../docs/release-process.md#the-ledger) says, through `release-run`'s
   [Every ledger write](../release-run/SKILL.md#every-ledger-write) chain.

## Decide, ask, never

- **Decide:** whether a check passed against its recorded threshold, and an issue's labels.
- **Ask:** a check with no threshold, or a result you cannot read. Mark the step `blocked`.
- **Never:** promote, deploy, approve or dispatch a production deploy or rollback, or move `latest`
  (a person pulls a bad release; [RELEASING.md](../../../RELEASING.md)). This repository is public:
  an issue or comment carries no deployment cell names, customer names or metric values. Link the
  consumer's private record by reference. Rules:
  [What the agent decides, and what it asks](../../../docs/release-process.md#what-the-agent-decides-and-what-it-asks).

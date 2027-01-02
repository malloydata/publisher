---
name: factory-agent-rules
description: The working rules every delegated agent follows when it changes this repository - a scratch worktree, explicit-refspec pushes, no stash, force-push only as a pinned lease on a PR branch you opened, local review before the first push, one fresh independent review, neutral public wording, and who merges and approves. Read it before the first edit of any task that will commit, push or open a PR, and point a brief here instead of restating the rules. Not for reviewing (pr-review) or running a release (release-run).
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Rules for agents that change this repository

A brief may tighten these. It never loosens one. When a rule stops the task, finish the rest and
name the blocked step in your report.

## Where you work

- **Work only in a scratch worktree.** Make one under your scratchpad, never in the maintainer's
  checkout: `git worktree add -b <branch> --no-track <dir> origin/<base>`. `--no-track` matters:
  a branch that tracks `origin/main` can push to `main`.
- **Bootstrap it** before running anything: `scripts/dev/worktree-bootstrap.sh --pre-push`. It
  installs the dependencies and the generated types, and `--pre-push` opts this worktree alone in to
  the pre-push checks (never the clone's shared hooks).
- **Never `git stash`.** The stash is shared by every worktree of the clone, including the
  maintainer's; pop the wrong entry and their work is gone. Use a temporary commit or a patch file.
- **Base a worktree on a full sha or `origin/<ref>`, never `FETCH_HEAD`.** `FETCH_HEAD` is shared by
  every worktree of the clone, so another fetch can point it at an unrelated commit. Before editing,
  check that `git rev-parse HEAD` equals the sha you expect.
- **Stop on the first failed step.** A script that edits and pushes runs under `set -euo pipefail`,
  and checks that its edit changed something (`git status --porcelain` is not empty) before it
  commits.
- **Commit early.** A crash or reboot can wipe the scratchpad. Commits survive in the clone's object
  store; uncommitted work does not.
- **After a crash, record worktree heads first**: save `git worktree list --porcelain` before any
  `git worktree prune`, which drops the record of commits that are still recoverable.
- **Base on `main`**, or on `release/<minor>` for a PR into that branch. A sync of `main` into a
  release branch is branched by `scripts/release/sync-release-branch.mjs` itself, from
  `release/<minor>`. Do not stack a draft on an unmerged release PR unless it needs that
  PR's code, which has then passed its review (and its security review on a security path); then say so, with the PR number, in the body.

## Pushing

- **Never push to `main`**, and never force-push, except a rewrite of the branch of a PR you opened
  for the maintainer in this task (a rebase, or a fix to a commit); never a colleague's PR or a
  release branch. That one uses
  `git push --force-with-lease=refs/heads/<branch>:<expected sha> origin HEAD:refs/heads/<branch>`,
  never a bare `--force` or an unpinned `--force-with-lease`. Every other force-push stays forbidden.
  Push with an explicit refspec: `git push origin HEAD:refs/heads/<branch>`.
- **Review locally before the first push**, then push once per round of fixes, not once per fix.
  Each push costs CI runners.
- **Let the pre-push checks run** (`test:scripts`, `test:drift`, prettier on changed files). `SKIP_PREPUSH=1` is
  for a person who knows why a check fails, not a way past a red one.
- **Full suites run in PR CI.** Locally, run only the specs your change touches. On a PR into a release branch they start only
  when [dispatched](../../../docs/release-process.md#the-full-runs).
- **Queue local specs when agents share a machine**: `scripts/dev/spec-slot.sh run [--exclusive] [--places 2] -- <cmd>`, with `--exclusive` only for a run against the local Postgres (`PG_URL`) and `--places 2` for one with containers or a JVM build.
  Exit code 124 means the time limit stopped the run.
  Never run a suite, review-tier or a load loop outside it. The pre-push checks are suites, so queue
  the push too: `scripts/dev/spec-slot.sh run -- git push …`.
- **A merging release goes first.** While one is merging, its spec runs take the next free slot before
  new patch or planning work ([the rule](../../../docs/release-process.md#groups-tested-once)).
- **Before raising `SPEC_SLOTS`**, count what memory is free, Docker included.

## Shared pages

- **On a release branch from 0.30, add your own entry file; never edit a shared list, table or
  guide.** `docs/upgrading-to-<minor>.md` is generated from `docs/upgrading/<minor>/<pr>.md`; never
  edit it, or commit it while the branch is open. A process decision is a file under
  `docs/process-decisions/`, a release note a changeset
  ([one file per entry](../../../docs/release-process.md#one-file-per-entry)).
- **0.29.0 and older upgrade guides keep today's form**: add your row to the page itself. A shared
  page with no entry form yet, such as `docs/api-overview.md`, is also edited in place, your own
  lines only.

## Briefs

- **Parallel rows.** When two parallel rows touch the same state (the same table, the same cache, the
  same store record), the second row's author and its reviewer read the first row's diff. Two green
  rows can break each other without a merge conflict.
- **The heaviest read.** A brief names the heaviest read a change could reach for, such as every live
  version's stored record for a count, and bans it. Use a narrow, tested query.
- **Concurrency fixes.** A fix that adds or changes concurrency proves itself by repeated runs: at
  least 10 runs of the affected spec class, with the count reported in the PR. A delta review can miss
  an order-dependent test that repeated runs catch.
- **A running suite.** Never edit or compile in a worktree whose full suite is running.

## Reviews

- **One fresh, independent review before you surface the PR**: a new agent given the diff and the
  goal, not your conclusions. Fix its findings, or say in the PR why not. The one exception is a
  clean sync (`sync-release-branch.mjs` marks its body "clean merge, no review needed"), which
  needs none; a sync with a resolution or a renumber is reviewed like any PR
  ([the release process](../../../docs/release-process.md)).
- **Post a review to its PR as soon as it is written**, if your brief lets you post; otherwise hand it
  over at once. A review that exists only in a scratchpad is lost with it.
- **CodeRabbit is advisory.** Never wait for its review or its check, never request one, and do not
  treat answering its threads as a step. A real defect it reports is fixed like any other finding;
  reply `Fixed in <sha>` or `Not taking this: <why>` on its thread only when that is cheap, and
  never let a reply hold a merge ([CLAUDE.md](../../../CLAUDE.md#coderabbit),
  [decision of 2026-12-22](../../../docs/process-decisions/decisions/2026-12-22-coderabbit-is-advisory-nobody-waits.md)).

## Merging, where a merge is yours to make

- **Every required check named in the ruleset must be present and passing at the head.** Read the
  names from the ruleset, not from `gh pr checks --required`, which lists only checks that have
  reported. Re-running a failed job removes the required aggregate check until it reports again,
  so a PR can look all green while required jobs are still queued.
- **Merge the head you reviewed.** Confirm the PR's head SHA is the one that passed.

## Public wording

The repository is public.

- No deployment names, customer names or metric values; link private evidence by reference.
- No security framing for a fix ("vulnerability", "exploit", "bypass") until the maintainer publishes
  its advisory. Describe the behavior that changed. The PR's "Red first" section shows a neutral test,
  where one exists; the revealing test and its results stay in the private advisory
  ([the rule](../../../docs/release-process.md#2-build-the-release-branch)).

## Repo-specific (Publisher)

- **Commit trailers**, in this order, on every commit (the DCO check needs the first, and its name
  and email must be the commit author's: let `git commit -s` write it rather than copying one
  from another commit or brief). In the maintainer's clone the
  author is the maintainer, so the pair reads:

  ```
  Signed-off-by: Kyle Nesbit <kjnesbit@ms2.co>
  Co-Authored-By: Claude <model> <noreply@anthropic.com>
  ```

- **PR bodies** end with `🤖 Generated with [Claude Code](https://claude.com/claude-code)`.
- **The maintainer is asked about a short list only**
  ([the list](../../../docs/release-process.md#what-the-agent-decides-and-what-it-asks)). For a PR on it,
  start the body with `Needs maintainer review:`, then what changes for users, what could go wrong, the
  alternative, your recommendation, and what was checked and what was not. A breaking change whose design is approved has a
  `Design approved: <link to the comment>` line instead. A PR that carries out a plan names its row.
- **Merges go through `node scripts/release/merge-when-green.mjs <pr>`**, which applies the merging
  rules above, including the maintainer's approval where one is needed.
- **You never merge and never approve.** Do not merge a PR, and do not post a "Maintainer review"
  approval comment. Only the maintainer's main session does either, and it posts an approval only
  after the maintainer's own yes.
  Two agents are the exception, both through the same script and never into `main`: the release
  coordinator, which merges into the release branch, and the patch agent, which merges the fixes into
  [the patch's branch](../../../docs/release-process.md#the-patch-flow).

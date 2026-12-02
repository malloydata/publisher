---
name: publisher-release
description: Work with Malloy Publisher's release process - write a changeset or a PR title that releases correctly, see what the next release holds, ship a release now or hold one, land a breaking change, backport a fix to the previous line, or recover a failed publish. Use when asked to release, cut a release, ship a version, publish Publisher to npm/Docker, write release notes, or decide whether a change is breaking.
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Releasing Publisher

Releases are automatic; [RELEASING.md](../../../RELEASING.md) is the authority, and
`.github/workflows/CONTEXT.md` (*Publishing*) says what the workflows do. Read RELEASING.md before
acting. This skill is the short list of what an agent is asked to do and how.

## The model in five lines

- Every merge that changes shipped code publishes an npm `canary` within minutes and is in the next
  release. Nothing has to be remembered for a change to ship.
- A release is tags on a commit already on `main`. The gates (macOS/Windows, the main-thread check)
  run on `main` as it moves, one run at a time on the newest commit (`release-gates.yml`), and mark
  each commit they test with commit statuses; daily at 07:00 UTC the release tags the newest commit
  since the last release whose marks pass and publishes `latest`, the Docker image and the GitHub
  Release from it.
- The "Next release" issue (label `release-preview`) shows what the next release would publish.
- Publisher is pre-1.0: a patch is everything that is not breaking; a minor is a breaking release.
  A breaking change is a `!` PR into `main` with its migration note, and the next release is a minor.
- `package.json` versions read `0.0.0-dev`; there is no `CHANGELOG.md`. Nobody sets a version or
  creates a release tag by hand.

## Write the PR title

The squash commit is the PR title, and the release reads it. Conventional, always:

- `feat(scope): …` for something new, `fix(scope): …` for a fix, `perf:`, `refactor:`, `chore:`,
  `docs:`, `test:`, `ci:`, `build:`, `style:`, `revert:` for the rest.
- `!` before the colon only for a breaking change, always with a changeset.
- Judge "breaking" by RELEASING.md's *What counts as breaking*: something that worked fails or
  behaves differently without the user changing anything. Read what the change does, not how big the
  diff is.

## Write a changeset, when the title is not enough

A behavior users will notice, a new feature worth explaining, a deprecation, a migration step: add
`.changeset/<any-name>.md`.

```md
---
"@malloy-publisher/server": patch
---

Title: what changed, for a user

The note: what they will notice, what to do, where the docs are.
```

- Name the package whose users notice the change; the release adds the packages the PR's paths
  touch. `patch` always, except `minor` for a breaking change. Never `major`.
- A breaking change must carry one; its note is the migration step.
- To give an already-merged PR the note it lacked, add a changeset in a new PR ending
  `Covers #<that PR>`. It replaces that PR's entry before the release.
- A routine change needs none: it ships listed by its title.

## A breaking change

Open it into `main` with a `!` title and a `minor` changeset whose note is the migration step; the
next daily release is a minor, with the break first in its notes. Split out anything in the PR that
is not breaking (a fix, an additive field), so it is not read as part of the break.

## Ship now, or hold

- **What ships next:** read the "Next release" issue, or run
  `node scripts/release/next-release.mjs` for the plan of `HEAD`.
- **Now, from what already passed:** run the `Release` workflow by hand with task `release`. It
  takes the newest commit whose `publisher/cross-platform` and `publisher/main-thread` statuses (from
  the CI evidence App, `malloy-publisher-ci-evidence[bot]`) are successes.
- **Now, including a commit that has not been gated yet:** run `release-gates.yml` by hand on
  `main` (about an hour for the macOS and Windows legs), then task `release`.
- **Hold:** add the `hold-release` label to the "Next release" issue. Remove it to resume.
- A commit's statuses are its record: which gates it passed, its canary, and which release published
  it.

## Backport to the previous line

Only a security or critical fix, only to the line just before the current one.

1. Fix it on `main` first.
2. If `release/0.N.x` does not exist, run the `Release` workflow with task `release-branch` and line
   `0.N`. It creates the branch at that line's newest tag; nothing else can create one.
3. Open a `fix:` PR into it cherry-picking the change. The `Release` check refuses a breaking one.
4. Merging it runs the gates on the branch and, once they pass, tags `v0.N.M` there and publishes
   under `release-0.N.x`, never `latest`. Only the Publisher packages are released from a branch.

## Recover a failed run

Re-run the failed jobs. Every publish step skips what already exists. Never cut a new version, edit
versions, or re-tag to work around a failure.

- npm can lag a publish by minutes in either direction; `publish-npm.mjs` asks npm before publishing,
  so a re-run is safe whatever a read said.
- A run nobody re-ran is finished by the next release run: it finds the tag without a GitHub Release
  and completes that release before anything new.
- A gate failing holds nothing: the release takes the newest commit that passed. Fix the cause on
  `main`; the gate run the fix's push starts marks it. To gate a commit now, run `release-gates.yml`
  by hand.
- npm's trusted publishing cannot move a dist-tag. Moving `latest` back after a bad release is a
  person with npm rights acting by hand; otherwise fix forward.
- Never delete a GitHub Release or a release tag: the next run treats a tag without a Release as
  unfinished and recreates it.

## Check your work

- `bun run test:scripts` runs the release scripts' specs.
- `node scripts/release/check.mjs --base origin/main --base-branch main --title "<title>"` runs the
  `Release` check locally.

---
name: publisher-release
description: Work with Malloy Publisher's release process - write a changeset or a PR title that releases correctly, see what the next release holds, ship a release now or hold one, land a breaking change, or recover a failed publish. Use when asked to release, cut a release, ship a version, publish Publisher to npm/Docker, write release notes, or decide whether a change is breaking.
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

> For how a minor is planned and built on a release branch, and how agents ship patch fixes, see
> [docs/release-process.md](../../../docs/release-process.md). This skill covers the release machinery.

# Releasing Publisher

Releases are automatic; [RELEASING.md](../../../RELEASING.md) is the authority, and
`.github/workflows/CONTEXT.md` (_Publishing_) says what the workflows do. Read RELEASING.md before
acting. This skill is the short list of what an agent is asked to do and how.

## The model in five lines

- Every merge that changes shipped code is in the next release, and in a `canary` (npm and Docker, one version) when a maintainer builds one. Nothing has to be remembered for a change to ship.
- A release is tags on a commit already on `main`. The gates (Windows, the main-thread check,
  the upgrade test, `release-gates.yml`) run only on release candidates, dispatched, never on a
  push (`gh workflow run release-gates.yml --ref main -f commit=<sha>`), and mark each commit they
  test with commit statuses; a release, dispatched by a repository admin (`release.yml`,
  `task=release`, usually `-f commit=<sha>`), tags that commit, or the newest one since the last
  release whose marks pass, and publishes `latest`, the Docker image and the GitHub Release from
  it. Nothing releases on a schedule.
- The "Next release" issue (label `release-preview`) shows what the next release would publish.
- Publisher is pre-1.0: a patch is everything that is not breaking; a minor is a breaking release.
  A breaking change is a `!` PR into the next minor's `release/<minor>` branch with its migration note.
- `package.json` versions read `0.0.0-dev`; there is no `CHANGELOG.md`. Nobody sets a version or
  creates a release tag by hand.

## Write the PR title

The squash commit is the PR title, and the release reads it. Conventional, always:

- `feat(scope): …` for something new, `fix(scope): …` for a fix, `perf:`, `refactor:`, `chore:`,
  `docs:`, `test:`, `ci:`, `build:`, `style:`, `revert:` for the rest.
- `!` before the colon only for a breaking change, always with a changeset.
- Judge "breaking" by RELEASING.md's _What counts as breaking_: something that worked fails or
  behaves differently without the user changing anything. Read what the change does, not how big the
  diff is.

## Write a changeset, when the title is not enough

A behavior users will notice, a new feature worth explaining, a deprecation, a migration step: add
`.changeset/<date>-<short-title>.md`, dated today (`.changeset/2026-12-02-sql-server-connections.md`),
so the directory sorts by date.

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

Open it into the next minor's `release/<minor>` branch, never straight into `main`, with a `!` title and
a `minor` changeset whose note is the migration step; the minor's notes list the break first. Split out anything in the PR that
is not breaking (a fix, an additive field), so it is not read as part of the break.

## Ship now, or hold

A patch is cut only for a serious problem, and not while a minor is close
([the rules](../../../docs/release-process.md#4-patch-releases)).

- **What ships next:** read the "Next release" issue, or run
  `node scripts/release/next-release.mjs` for the plan of `HEAD`.
- **Now, from what already passed:** run the `Release` workflow by hand with task `release`. It
  takes the newest commit whose `publisher/cross-platform`, `publisher/main-thread` and
  `publisher/upgrade` statuses (from
  the CI evidence App, `malloy-publisher-ci-evidence[bot]`) are successes.
- **Now, a named commit** (repository admins only; a patch releases the commit its ledger's
  `gates-on-main` step names, so `main` may move on): `gh workflow run release.yml --repo malloydata/publisher --ref main -f task=release -f commit=<sha>`.
  The plan refuses a commit that is not on `main`'s first-parent line since the last release, or
  that lacks the three marks; the notes and version count only up to it.
- **Now, including a commit that has not been gated yet:** gate it,
  `gh workflow run release-gates.yml --repo malloydata/publisher --ref main -f commit=<sha>` (about an
  hour; it also starts the Mac tests, which hold nothing), then task `release` with `-f commit=<sha>`.
- **Now, at a version chosen by hand** (repository admins only; the Publisher line only): `gh workflow run release.yml --repo malloydata/publisher --ref main -f task=release -f version=0.19.1`.
  The plan refuses a version that is not plain `X.Y.Z`, is not above npm `latest` and every
  Publisher tag, or is already a tag, GitHub Release or npm version. The breaking notes stay as they
  are; the plan, job summary and tag record name the computed and the chosen version. A release
  tagged but unfinished keeps its recorded version, and a dispatch naming another fails, as does one
  while `hold-release` is set. Preview it
  with `node scripts/release/next-release.mjs --version 0.19.1`.
- **Hold:** add the `hold-release` label to the "Next release" issue; a dispatch then releases
  nothing, and one naming a `commit` or `version` fails. Remove it, then dispatch, to release.
- A commit's statuses are its record: which gates it passed, its canary, and which release published
  it.

## A fix for an older line

Only the current line is supported, so there are no backports: the fix ships from `main`, and users
on an older line upgrade to get it.

## Recover a failed run

A release stages everything in a draft GitHub Release (built, packed, checked, signed), then tags,
then publishes only what it staged. Never cut a new version, edit versions, or re-tag to work around
a failure.

- Failed before its tag: nothing was claimed. The next dispatched run deletes the draft and stages
  again.
- Failed after its tag: the commit's `publisher/release` mark is a failure linking the run. Re-run
  the failed jobs, or leave it: the next release run finishes it from its draft before anything new.
  Every publish step skips what already exists.
- npm can lag a publish by minutes in either direction; `publish-npm.mjs` compares npm's integrity
  for the version with the staged tarball, so a re-run is safe whatever a read said, and a publish
  npm took though the run saw it fail counts as done.
- Never publish or edit the draft by hand: a release is finished only by its own last step's
  `publisher/release` mark, so the next run finishes it regardless.
- A tagged release that keeps failing to finish, of which nothing shipped: run the `Release`
  workflow with task `abandon` and the tag. Its draft is deleted and the tag kept; the next release
  takes the next version and lists the abandoned one's changes. `abandon` refuses a release that
  shipped anything; finish that one instead.
- A gate failing holds nothing: the release takes the newest commit that passed. Fix the cause on
  `main`, then dispatch the gates on the fixed commit
  (`gh workflow run release-gates.yml --ref main -f commit=<sha>`); no push starts them.
- A bad release: run the `Release` workflow with task `set-latest` and the last good release's tag
  (`v0.19.3`, or `@malloy-publisher/skills@<version>`). It moves npm `latest`, the scaffolder pinning
  that server, the image's `latest` and `0.N`, and GitHub's latest release, and holds releases when
  it moves them back. Merge the fix, then remove `hold-release`. It refuses while a release is
  unfinished.
- Never delete a published GitHub Release or a release tag: a tag claims its version for good, and
  the release is the record of what shipped.

## Merge a PR

Merge with `node scripts/release/merge-when-green.mjs [--dry-run] [--base release/<minor>] <pr>...`, not `gh pr merge` by hand
(the coordinating agent has [one exception](../../../docs/release-process.md#merging-into-a-release-branch-with-administrator-rights), into a release branch only).
It pins the head, waits for any queued or running run of a workflow that reports a required check,
then for every check the base branch's rules require (passed or skipped), retries through GitHub
outages, exits 2 naming what is still pending after `--wait-timeout` minutes (default 90), and refuses a PR
[the maintainer is asked about](../../../docs/release-process.md#what-the-agent-decides-and-what-it-asks), or anyone else's PR into `main` that
touches a `.github/CODEOWNERS` path, until the maintainer approved the pinned head (an approving review on that
commit, or a comment whose first line is exactly `Maintainer review (YYYY-MM-DD): approved at
head <the full 40-character sha>`). It merges with `--squash --admin --match-head-commit`, so a push after pinning is
refused. Into a release branch it waits on `DCO` only, needs the reviewer's
result block from `review-tier.mjs --run`, `<!-- review: pass @<full head sha> tier: <tier> checks: <check>=pass,... -->` (the tier never below what the diff needs, the checks exactly the ones it derives at that sha) (and the security
review's on a security path), and holds the PR while the branch is red (Linux or Windows; [never a Mac](../../../docs/release-process.md#mac-failures-that-do-not-hold-a-release)) unless it is labelled `branch-fix`; a
landing needs the branch's tip green, release gates included
([docs/release-process.md](../../../docs/release-process.md#2-build-the-release-branch)). It exits 1
if any PR was held, a failed required check included: it never reruns one, so record a flake on its
`ci:flake` issue first. It does nothing about labels or releases.

## Check your work

- `bun run test:scripts` runs the release scripts' specs.
- `node scripts/release/check.mjs --base origin/main --title "<title>"` runs the `Release` check
  locally.

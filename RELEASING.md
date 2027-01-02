<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Releasing Publisher

Every merged change to shipped code is in the next release. A release, dispatched by a repository
admin, tags a commit that passed the release gates and publishes it.
A release is tags on a commit already on `main`: nothing is committed to make one, and no PR waits
to merge. Nothing you can forget decides whether a change ships, and an optional changeset adds the
story. A breaking change is declared in its PR and released as a minor, with its migration note.
Where a review is required, an agent gives it; the maintainer's approval is posted only by
their main session ([Permissions](#permissions)).

The short version:

- **A maintainer builds a `canary` prerelease on demand** (`gh workflow run release.yml -f task=canary`):
  `main`'s newest commit, to npm and as the Docker image, under one version. Nothing builds one on a
  schedule. The comment on each PR names the canary that contains it, when one is built.
- **Every merged change to shipped code is in the next release, and in its notes.** A release is a
  patch unless it is a breaking release, and the PR's conventional title (`feat:`, `fix:`, …) says
  where its entry goes in the notes.
- **A changeset is optional.** It is a small file in `.changeset/` that gives a change a narrative
  release note. Without one, the change is listed by its PR title.
- **The release gates run on release candidates** (the whole suite on Windows, the
  main-thread check and the upgrade test), not on every push: a release branch's tip and its
  landing commit, for a minor or a patch, each
  dispatched by the release's agent. They mark
  each commit they test with the result. A commit that fails a gate is never released; nothing on
  the merge path waits for a gate.
- **A patch releases when its gates are green on its landing commit and the release is announced on #2227; the approval of that landing is the only one it needs.** Then a repository admin lifts `hold-release` and dispatches `release.yml` with `task=release` and `commit=<that sha>`, with no waiting window; the hold goes back on as soon as the release is confirmed. `release.yml` has no schedule, so nothing releases without that dispatch, and a dispatch naming a commit fails while the hold is on.
  The release tags that commit and publishes `latest`, the Docker image and the GitHub Release from it.
- **The "Next release" issue** shows what a release would publish now and what still waits on the
  gates, rewritten on every push, after every gate run and after every release.
  A `hold-release` label on it holds the release.
- **A breaking change is a `!` PR with a migration note**, and the next release is a minor. Only
  the current line is supported: a fix ships from `main`, and the fix for an older line is to
  upgrade.
- **The repository holds no version numbers and no changelog.** Package versions read `0.0.0-dev`;
  a release's versions come from its tags, and its notes live on its GitHub Release. Nobody creates
  a release tag by hand.

## What gets published

| Package                                                                                               | Registry   | Version line                                                                                                                                               |
| ----------------------------------------------------------------------------------------------------- | ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@malloy-publisher/sdk`, `@malloy-publisher/app`, `@malloy-publisher/server`, `@malloy-publisher/cli` | npm        | One shared version: a change to any of them releases all four at the same number. "The Publisher version" means this one.                                  |
| `ms2data/malloy-publisher`                                                                            | Docker Hub | The Publisher version.                                                                                                                                     |
| `@malloy-publisher/skills`                                                                            | npm        | Its own line, released when a merge changes it.                                                                                                            |
| `@malloy-publisher/create-malloy-package`                                                             | npm        | Its own line, released with every Publisher release and when a merge changes it: the workspaces it scaffolds pin the Publisher version released beside it. |

The sdk, app, server and CLI share a version because they are tested and run together. Each version
line has its own tags: `v0.19.4` for the Publisher version, and `@malloy-publisher/skills@0.2.3` and
`@malloy-publisher/create-malloy-package@0.0.85` for the other two. A line's last release is its
newest tag.

### What counts as shipped

Everything in the repository counts as shipped except these paths, which cannot reach a user:

- tests: `**/*.spec.*`, `**/*.test.*`, `**/tests/**`, `e2e/`, `hammer/`
- CI and repository tooling: `.github/`, `.claude/`, `.changeset/`
- repository docs: `docs/`, `changelog/`, and Markdown files at the top level

The rule runs that way round on purpose. A path nobody thought to classify, such as the
`Dockerfile`, the root `bun.lock` or a new top-level directory, counts as shipped, so a mistake costs
an unneeded patch release instead of a change that ships unannounced. A shipped path is attributed
to a package by where it lives: `packages/skills/` and `skills/` to skills,
`packages/create-malloy-package/` to the scaffolder, and everything else to the Publisher version.
Two server sources the skills build loads, `skill_files.ts` and `compare_text.ts`, count for both.

`examples/` is shipped too: a release's server and image fetch the bundled sample packages at the
release's own tag, which the release creates before it publishes, so a release serves the examples
it was tested with. A canary fetches `main`'s, which is what it is built from.

## Channels

| Channel | npm dist-tag | Docker tags                      | GitHub Release | Published when                                                                           | Version looks like                      |
| ------- | ------------ | -------------------------------- | -------------- | ---------------------------------------------------------------------------------------- | --------------------------------------- |
| Canary  | `canary`     | `canary`, plus the exact version | No             | On demand, by a maintainer, from `main`'s newest commit                                  | `0.19.5-canary.20261215183012.g3f2a9c1` |
| Latest  | `latest`     | `latest`, `0.19`, `0.19.4`       | Yes, `v0.19.4` | When a repository admin dispatches it, from the pinned commit whose release gates passed | `0.19.4`                                |

A prerelease version is the version the next release will have, then the commit's merge time and its
short hash. It sorts below the release it leads to, and prereleases sort in the order their commits
merged. Merges do not wait for one another's prereleases, and a tag only moves forward: a prerelease
that finishes after a newer one is published without moving the tag, under the `build` dist-tag,
since npm sets a tag on every publish. A release publishes no canary,
so after a release `@canary` keeps naming the last canary until a maintainer builds a newer one.

The canary is on demand, not hourly or per push, because nothing downstream uses it, and every npm version is permanent (npm allows an
unpublish only within 72 hours) and every install reads a package's whole version list, and because
the image, a multi-arch build and a signature, is the expensive part. One run publishes both, so the
npm canary and the image share one version string, and the image's `canary` tag moves only when
npm's has moved to the same version, so it only moves forward too. Nothing installs a prerelease
unless it asks for the `canary` tag or names an exact prerelease version.

## Titles, levels and changesets

### Versions while Publisher is pre-1.0

Publisher versions as `0.MINOR.PATCH`. **A minor is a breaking release; everything else is a
patch**, features included. npm's caret already reads 0.x that way: `^0.19.0` means
`>=0.19.0 <0.20.0`, so a range, Dependabot, Renovate and the Docker tag `:0.19` all mean "no
breaking changes" with nothing extra to configure. The one exception is a narrow breaking fix a
maintainer ships in a patch because hosts need it promptly
([below](#what-counts-as-breaking)): it is marked `[breaking]` in the release notes and has its
own `(x.y.z)` row in the minor's upgrade guide, so read each patch's notes before taking it.

1.0 is a milestone, not a schedule: it comes when the maintainers commit to Publisher's REST, MCP and
configuration surfaces as stable. From 1.0 on, the scheme becomes standard semver, with features in
minors and breaking changes in majors, and nothing else in this process changes.

### The PR title sets the level

The repository squash-merges, so a PR's title becomes the commit on `main`, and its
[conventional](https://www.conventionalcommits.org) type decides two things: whether the change is
breaking, and where its entry goes in the notes.

| PR title                                     | Level           | In the notes            | Examples                                                                                                                                      |
| -------------------------------------------- | --------------- | ----------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `feat: …`                                    | patch           | Features                | A new connection type or opt-in behavior that changes no API surface; in a minor, also a new endpoint, MCP tool, response field or config key |
| `fix: …`, `perf: …`                          | patch           | Fixes                   | A wrong status code corrected to match the docs; a faster query path                                                                          |
| `refactor: …`, `chore: …`, or any other type | patch           | Other changes           | A dependency bump; an internal restructuring                                                                                                  |
| Any type with `!`, such as `feat!: …`        | minor, breaking | Breaking changes, first | Defined [below](#what-counts-as-breaking)                                                                                                     |

**Which release a feature rides.** The level is the same either way; the vehicle is not. A feature
that changes no surface the [patch gates](docs/release-process.md#limits) check ships in the next
release, whichever that is; no patch is cut for it. One that adds or changes API (an endpoint, a wire field, an MCP tool, a setting or its
default, an error code, a reason value, a message text) waits for the next minor's plan, as one of
its PR rows, and ships in that minor with its `feat:` title
([How features ship](docs/release-process.md#1-plan-the-release)).

The level only applies when the PR changes shipped code; a PR that touches only tests releases
nothing. Choose the type by what users experience, not by how much code moved: a large refactor
that changes no behavior is a `refactor:`. Reviewers check the title like any other part of the PR,
and can correct it before merging, including on a PR from a fork.

### How the version number is chosen

The level belongs to a PR; the version belongs to a release. A release bumps the version once, by
the highest level among the PRs that changed shipped code since the last release. Starting from
`0.19.4`:

| Merged since `0.19.4`             | Next release                          |
| --------------------------------- | ------------------------------------- |
| `fix:`, `feat:`, `chore(deps):`   | `0.19.5`: one patch, however many PRs |
| A `!` PR, plus anything else      | `0.20.0`                              |
| Only tests, CI or repository docs | No release                            |

A release held for three days becomes one release.

There is no separate build number. A canary carries the version the next release
would have, plus its merge time and commit hash: `0.19.5-canary.<time>.g<hash>`, sorting above every
earlier prerelease and below `0.19.5`. After `0.19.5` ships, the next one is `0.19.6-canary…`, and
after a `!` PR merges, `0.20.0-canary…`.

`skills` and `create-malloy-package` follow the same rule on their own lines, counting only the PRs
whose paths are theirs.

#### Choosing the version by hand

A repository admin can give the next Publisher release a version of their own instead of the
computed one, for example to ship `0.19.1` though `main` carries a `!` PR:

```bash
gh workflow run release.yml --repo malloydata/publisher --ref main -f task=release -f version=0.19.1
```

The `version` input applies only to the task `release`, and only to the lockstep Publisher line (the
sdk, app, server and cli packages, their tag, the Docker image and the bundled examples it pins);
`skills` and `create-malloy-package` keep their own rule. The plan refuses it, and releases nothing,
unless it is a plain `X.Y.Z`, above npm's `latest` of every Publisher package and above every
Publisher tag, finished or not, and not already a tag, a GitHub Release or a version on npm. Anyone
but an admin is refused, a re-run included. The notes are unchanged: a breaking change is still
listed under _Breaking changes_, and each package's `CHANGELOG.md` is stamped with the chosen
version. The plan (`plan.json`'s `override`), the job summary and the tags' record all name the
computed version and the chosen one.

A version chosen this way is claimed by its tag like any other. A release that fails after its tag
is finished at the version its record holds, never recomputed; a dispatch naming a different
`version` while it is unfinished fails, and so does one while releases are held (`hold-release` on
the "Next release" issue). A release dispatched with no `version` takes the computed one.

### A changeset adds the story

Write a changeset when a change deserves more than its title: a behavior users will notice, a new
feature worth explaining, a deprecation, a migration step. Write the file by hand, in the format
[Changesets](https://github.com/changesets/changesets) uses. Name it
`.changeset/<date>-<short-title>.md`, dated the day you write it, so the directory sorts by date;
this one is `.changeset/2026-12-02-sql-server-connections.md`. Nothing checks the name, so any
unique one still works:

```md
---
"@malloy-publisher/server": patch
---

SQL Server connections

A connection of `type: "sqlserver"` reaches Microsoft SQL Server through
`@malloydata/db-sqlserver`. The Console's connection dialogs offer it, and the schema browser
lists the schemas that own a table or a view. See
[docs/connections.md](docs/connections.md#sql-server-type-sqlserver).
```

- **The first line is the title.** It becomes a heading on the release page, so it says what changed
  for a user, not what the code did.
- **The rest is the note**, as long as the change needs: what users will notice, what to do, where
  the docs are.
- **The packages it names are added to the ones its paths imply.** A change whose code is in the
  server but whose effect is in the Console can name `@malloy-publisher/sdk` too. A changeset that
  names several packages still appears once in the notes.
- **The level is `patch`**, or `minor` for a breaking change. A feature is a `patch` too, although
  the Changesets tool calls `minor` a feature: the `Release` check refuses `minor` unless the title
  carries `!`, and `major`, which would make 1.0.0. The narrow breaking fix that a maintainer ships
  in a patch stays at `patch` ([below](#landing-a-breaking-change)).
- **A breaking change must carry one.** The note is the migration step, and the `Release` check
  refuses a `!` title without a changeset.

A changeset belongs to the first release whose commit includes the PR that added it, and the
release reads it as it stands on that commit, so a later PR can fix its wording until then. A
follow-up PR can also give an earlier PR the note it lacked: end the changeset with `Covers #1234`,
and it replaces #1234's entry in the notes. A released changeset is never read again, so deleting
one changes nothing: any PR can prune old ones when the directory grows long.

### The `Release` check

Every PR runs the `Release` check, on `pull_request` and `merge_group` and with no secrets. It fails
when:

- the title has `!` and the PR carries no changeset;
- a changeset is `minor` and the title has no `!`, or a changeset is `major`;
- a changeset does not parse, or names a package that does not exist.

A title it cannot read as `type(scope): subject` only warns: the release lists it under Other
changes, as a patch. Any lowercase word is a type, so `skills(malloy-analysis): …` is read, and
sorted under Other changes like any type other than feat, fix and perf.

Apart from a breaking change, nothing in it asks whether a changeset exists, because a missing one
changes nothing about what ships.

## How a release happens

```text
 your PR ─────merge─────▶ main ──┬──▶ status comment on every PR in the push: next release
  (title sets level,             ├──▶ "Next release" issue rewritten
   changeset optional)           ├──▶ on demand (task=canary) ──▶ npm @canary and Docker :canary,
                                 │       one version; mark publisher/canary; comment on its PRs
                                 │
                                 └──▶ gates, dispatched on a ──▶ mark publisher/cross-platform,
                                      release candidate          publisher/main-thread,
                                                                 publisher/upgrade
                                         │
                                         ▼
                     on dispatch: the named commit, or the newest since the last release whose marks pass
                                         │
                                         ▼
                stage: build, pack, check, sign ──▶ draft GitHub Release (nothing released)
                                         │
                                         ▼
                commit: tags ──▶ publish what was staged: npm @latest, Docker :latest,
                                 the draft published as the GitHub Release
                       (each step marks the commit: publisher/npm, /docker, /release)
```

Agents merge a PR, into `main` or a release branch, only with `merge-when-green.mjs`, an admin merge pinned to the reviewed head; a
person uses the merge queue, which may land several PRs in one push. The jobs live in
`.github/workflows/release.yml`, and the gates in `.github/workflows/release-gates.yml`.

1. **On every push**, each PR the push carries gets a release-status comment saying the next release
   contains it (or that it ships nothing), and the "Next release" issue is rewritten. **On demand**
   (`task=canary`), the canary publishes its newest commit to npm
   under `canary`, at the version the next release would give it, and builds and signs its image
   under the same version, then marks the commit `publisher/canary`. Each shipping PR since the last
   canary gets the version it published, or the failure and its run link.
2. **On a release candidate**, the gates run on it: the whole test suite on Windows (pull
   requests run it on Linux only), the main-thread regression check against the anchor release, and
   the upgrade test, in which the last release (npm's `latest`) builds stored tables and the
   commit's build must keep serving them from the same server root (`hammer/upgrade/run.ts`), and
   then the last release, started again on what the commit's build wrote, must still read it,
   always on `main`, and on a release branch unless its plan declares a rollback floor above it
   ([release-process.md](docs/release-process.md#roll-out)).
   Each marks the commit it tested with a commit status, `publisher/cross-platform`,
   `publisher/main-thread` and `publisher/upgrade`, success or failure. A gate passes only when its own jobs ran and passed:
   every Windows job, not just a green run. The gate run also starts the Mac tests, which hold nothing: the mark and the
   release name each Mac job that has not passed. The gates run only when dispatched, never on a push:
   `gh workflow run release-gates.yml --ref main -f commit=<sha>` gates that commit on `main` (a
   patch's candidate, or a minor's landing merge commit), and `--ref release/<minor>` gates a
   release branch's tip, which posts no marks but records its result, so the landing commit, with
   the same tree, is marked from it without running the suites again (`gate-reuse.mjs`). `main`
   never waits for a gate run, and gets none between candidates: a macOS, Windows or upgrade break
   that merges is found at the next candidate. A flagged patch PR runs macOS and Windows before it
   merges ([#2939](https://github.com/malloydata/publisher/pull/2939)).
3. **The release takes the pinned commit, which must carry all three marks as successes.** A patch releases when its gates are green on its landing commit and the release is announced on #2227; the approval of that landing is the only one it needs. Then a repository admin lifts `hold-release` and dispatches `release.yml` with `task=release` and `commit=<that sha>`, with no waiting window; the hold goes back on as soon as the release is confirmed. Nothing releases on a schedule: `release.yml` has no cron ([docs/process-decisions.md](docs/process-decisions.md), 2026-12-21), and a dispatch naming a commit fails while the hold is on.
   It lists every
   PR between the last published release and that commit. A PR with a changeset is described by it; a
   PR without one is listed by its title, at the level its title implies, for the packages its paths
   touch. A line with nothing shipped since its last release is not released, and with nothing to
   release, the run ends. If the newest gate run failed, the release takes an earlier commit that
   passed, so a red run still releases what was green.
4. **It stages the release, with nothing released yet.** It builds that commit with each package's
   version written in, checks the packages (the scaffolder's smoke test among them) and packs them
   into the tarballs npm will get. It builds the multi-arch Docker image, pushes it under a
   `stage-<version>` tag only, and signs and verifies it with cosign. Then it puts the tarballs, the
   plan and the notes into a draft GitHub Release. Anything that can fail because
   of the commit fails here.
5. **It tags the commit** (`v0.19.4`, and `@malloy-publisher/skills@0.2.3` for an independent
   package that changed). This is the release's point of no return: the tag claims the version. Each
   tag is annotated with the release's record: the commit, each staged tarball's integrity hash and
   the signed image's digest.
6. **It publishes only what was staged,** in order: the tarballs go to npm with trusted publishing
   and provenance, then the version and floating tags are pointed at the signed image digest, then
   the draft becomes the GitHub Release. It adds `Released in v0.19.4` to the release-status comment on every
   PR the release includes. Each step marks the commit as it finishes: `publisher/npm`,
   `publisher/docker`, `publisher/release`. Last, the "Next release" issue is rewritten.

**A commit's marks are its record.** Its commit statuses say which gates it passed, which canary it
is, and which release published it. The release reads them before it tags anything, and the job that
tags reads them again. A mark counts only when the CI evidence App posted it. Anyone with write
access can post a status, and a workflow on any branch can post one with its own token, but only
workflows on `main` can use that App, and it can do nothing else.

**A failed release either claimed nothing or is finished from its draft.** A run that fails while
staging (step 4) released nothing (only a `stage-<version>` image tag is visible); the next run deletes its draft and stages afresh, from the
newest passing commit. A run that fails after tagging left a draft that holds everything already
built and checked, and marks the commit `publisher/release` failed. A release is finished only when
its last step marks the commit `publisher/release` with its tag, not when its GitHub Release is
published, so leave the draft alone: publishing or editing it by hand changes nothing about what
the release publishes, and the next release run still finishes it. That run finishes the release
from its draft, or from its published release, before anything new; a tag it has not created yet is
created then. It trusts the draft only as far as the tag's
record: anyone with push access can edit a draft, so every tarball has to match its recorded hash,
the image is the recorded digest, and the commit has to be the tag's, on `main`, with its gates
passed. The steps it repeats skip what already
exists: a version npm already has with the same contents (by its integrity hash), a tag already on
the signed digest, a release already published. **Re-run failed jobs** finishes it sooner. Never cut
a new version to work around a failure.

**One release runs at a time.** A release run that starts while another is going waits for it, then
finds what the first one left. Only one run waits: a third replaces the waiting one, which is fine,
since each run finds the same state. The run that plans is the only one reading or changing the drafts and
tags.

**Provenance names the release run.** npm's provenance for a release's packages names the release
workflow run that published them, and so the commit that run started on, which is `main`'s head at
the time; the tag names the commit the packages were built from. Images are signed by
`docker-image.yml` run from `main`.

**Staging leaves tags on Docker Hub.** A release's image is pushed under `stage-<version>` before it
is signed, and canaries under one rolling `stage-canary` tag. They are never pulled by anything; only
a signed digest gets a version, `latest`, `0.N` or `canary` tag.

**Names only move forward.** npm's `latest`, the Docker `latest` and `0.N` tags and GitHub's latest
release are moved only to a version newer than every other tag, so a run re-run after a newer
release publishes its version without moving them back.

Signing is verified when the image is staged, and again before a tag names it. A registry can take
a moment to serve a new signature, so verifying retries for about two and a half minutes before it
fails.

## Minor releases: release branches

From 0.29.0 a minor is built on a release branch, `release/<major>.<minor>`: its PRs squash-merge
into it with an agent review, the reviewer's clean local run, and the full Linux build and connection
tests dispatched on the PR's head (CI also runs on each merge, watched by `scripts/release/branch-watch.mjs`), `main` is merged into it once, at the end,
and the branch lands on `main` as one merge commit after a single release review.
[docs/release-process.md](docs/release-process.md#2-build-the-release-branch) is the process;
`scripts/release/merge-when-green.mjs` merges and `scripts/release/surface-report.mjs` writes the
review's surface report.

## Minor releases: the merge train

> **Retired** for every minor from 0.29.0, replaced by release branches (above). This section and
> `scripts/release/train.mjs` stay until 0.28's train branch is gone.

A minor release lands many PRs that were built and reviewed apart. Merging them one by one through
the queue runs every PR's CI again on each rebase and the gates again on every push. The merge train
tests the whole set once, as one tree, and then lands it PR by PR so that `main` ends on exactly the
tree that was tested. `scripts/release/train.mjs` does the git and GitHub work, the same way for a
person or an agent.

1. **Build the train.** From a clean worktree:
   `node scripts/release/train.mjs build --base origin/main --prs 2701,2702,2710 --branch train/0.28.0`.
   It merges each PR's head onto the base in the order given, one merge commit per PR whose message
   ends with `[skip ci]`, then one empty commit without it. A conflict stops it with the step and
   its files: resolve them, `git add`, `git commit --no-edit`, and run `build --resume`. The manifest
   (`MANIFEST.json` and `MANIFEST.md`, under `.git/train/<branch>/` unless `--dir` says otherwise)
   records each step: PR, PR head, train commit, tree, and whether it was resolved by hand.
2. **Review each resolution.** `train.mjs interdiff --step <k>` prints where step k's diff differs
   from the PR's own diff. A step merged cleanly usually prints nothing; a resolved step prints
   exactly what the resolution changed, which is what the review reads.
3. **Test it once.** Push the branch (`git push origin HEAD:refs/heads/train/0.28.0`), open a draft
   PR from it for Linux CI (`build.yml`), and dispatch the gates on it once:
   `gh workflow run release-gates.yml --ref train/0.28.0`. That run is every release gate for
   the release (`GATES` in `scripts/release/statuses.mjs`); off `main` it posts no marks, it
   records them. Run the hammer on it once too (`gh workflow run hammer-nightly.yml --ref
train/0.28.0`).
4. **Fix and rebuild.** A failure is fixed on the PR it belongs to, then the train is rebuilt
   (`build` again). A rebuild runs Linux CI only; dispatch the gates again only on the final train.
5. **Merge.** `train.mjs verify` reports any PR whose head moved since the build (rebuild if one
   did). `train.mjs merge --dry-run` prints every command; `merge --execute` runs them.

The safety rules, which `merge --execute` enforces:

- **Releases are held while the train lands.** `merge --execute` (and `replay --execute`) refuses
  to start unless the "Next release" issue carries `hold-release`; it finds the issue as
  `release.yml` does (`preview.mjs`: the open issue labelled `release-preview` that starts with
  its marker). Set it with
  `GH_TOKEN=… node scripts/release/preview.mjs hold --reason "merge train landing"` (or
  `gh issue edit <n> --add-label hold-release`). It is checked once, at the start, and a failed
  lookup refuses too. The hold stays on until the maintainer cuts the minor; a dry run says so.
- **Nothing merges until the full train is green**: a successful `build.yml` and
  `release-gates.yml` run on the train's head, and every PR head as built.
- **Each step's tree must match.** Before step k, `main`'s tree must be step k-1's (the base's for
  the first). The PR's branch is pushed (an explicit refspec, never forced) to a commit with step
  k's tree whose parents are `main`'s head and the train commit, so the squash merges exactly that
  step; it is merged with `gh pr merge --squash --admin --match-head-commit`; then `main`'s tree
  must be step k's. The first mismatch stops the train: someone else merged, or a head moved.
- **`main` ends on the tested tree**: after the last step, `main`'s tree must be the train's head's.
  Nothing pushes to `main` directly, and nothing force-pushes.
- **A stop is fixed forward.** Someone merging to `main` mid-train shows up as a mismatch after
  that step has landed (the squash cannot be undone); stop, and land the rest as a new train on the
  new `main`. Never revert to make the trees match.
- At the end it dispatches `release-gates.yml` on `main`, so `main` is gated (by reuse) even when the
  last PR changes only paths the gates ignore.

The cost rules:

- Step commits, the commits pushed to PR branches and every squash merge but the last carry
  `[skip ci]`, so landing N PRs starts CI once, not N times.
- Rebuilds run Linux CI only. The gates (macOS, Windows, the main-thread check, the upgrade test)
  run once, on the full train, through the `release-gates.yml` dispatch, and the hammer once
  beside it.
- When the last PR lands, `main`'s head has the train's tree, so its gate run reuses the train's run
  (`gate-reuse.mjs`) and marks `main` without running the suites again. The upgrade gate is reused
  only while npm's `latest` is the version the train run upgraded from; a release in between makes
  it run again.
- `train.mjs costs --runs <id,id,...> --branch train/0.28.0` sums job-minutes by OS for those runs
  (from the Actions jobs API, each job rounded up to a minute) and records them in the manifest's
  Costs section.

### Boarding a train one PR at a time

From 0.29.0 the train opens when the first PR is ready, and PRs board it one at a time instead of
in one `build`. The commands keep the same manifest (`.git/train/<branch>/`, local to this
clone). Their own merges and commits run with `-c rerere.enabled=true -c rerere.autoupdate=true`;
nothing is written to the repository's config, which every worktree of the clone shares. A conflict
is resolved once, when its PR boards, and `replay` teaches rerere every resolution again from the
train's merges, so a resolution committed without rerere (by hand, or `build --resume`) still
counts.

1. **Board a PR.** With `train/<v>` checked out in a clean worktree:
   `node scripts/release/train.mjs add 2801 --branch train/0.29.0`. It merges the PR's current
   head onto the train's tip as a merge commit whose subject carries `[skip ci]` and whose
   trailers name the PR and head (`Train-PR`, `Train-PR-Head`), and records the boarding (PR,
   head, time, train commit, tree, resolved files). The first `add` opens the train at `--base`
   (default `origin/main`). It refuses a PR whose checks are not all green (`--force` overrides,
   with a warning), a head that is already its latest boarding, and a new head that does not
   contain the boarded one (a force-push: rebuild the train, or `--force`). A conflict stops it: resolve the files,
   `git add` them, and run `add --resume`. Push with `git push origin HEAD:refs/heads/train/<v>`.
2. **Board a fix.** A fix goes to its PR and its review, then `add` again: the newer head boards
   only its delta. The replay uses the PR's latest boarded head, at its first boarding's position.
3. **Stay in step with `main`.** After a patch release, merge `origin/main` into the train once.
4. **Record a checkpoint.** After the heavy tier passes on the train,
   `train.mjs checkpoint [--sha <commit>]` (default `origin/train/<v>`) checks that `build.yml`
   and `release-gates.yml` passed on that commit and records it with its tree.
5. **Replay.** `train.mjs replay` rebuilds the squash sequence on the current `origin/main` in a
   scratch worktree: one merge per PR, in boarding order, each at its latest boarded head. It
   first teaches rerere every resolution the train's own merges made (its first-parent merges,
   up to the checkpoint, as `contrib/rerere-train.sh` does, replacing any older recorded
   resolution of the same conflict), so an expired or stale rerere cache does not matter. Run it
   in the clone that boarded the train: the manifest is local. A conflict the train never had
   (a fix boarded as a delta now merges before a PR it conflicted with) stops it with a scratch
   worktree left in place: resolve there, `git add`, `git commit --no-edit`, and run `replay`
   again, which teaches rerere that commit's resolution before it starts. rerere repeats a
   resolution only inside the files a merge conflicted on, so the replay also carries what the
   train changed beyond git's own merge: for each commit on the train's first-parent history,
   its tree minus `git merge-tree --write-tree` of its parents (a commit straight on the train:
   minus its parent), outside the files that merge conflicted on. That is a cross-PR fix, a
   renumbered migration, a regenerated golden. A PR's first boarding carries its changes at its
   own step; a delta boarding, `main` merged in, or a straight commit carries them at the step of
   the last PR boarded before it. Each is applied with `git apply --3way` (binary-safe, renames
   included), skipping a file already as the train has it; one that does not apply stops the
   replay, naming the step and the files. A conflict whose inputs (base, ours and theirs blobs)
   are exactly those of a conflict the train resolved takes the train's result, whatever rerere
   made of it. The plan's log, and the manifest's "Last replay" table, say how many files each
   step carried. It then checks that the final tree equals the last checkpoint's (or
   `--checkpoint <commit|tree>`) and prints the plan. It is a dry run unless `--execute`.
6. **Land it (the maintainer).** `train.mjs replay --execute` is run by the maintainer with their
   own credentials; agents and the dev box's token do not run it. Like `merge --execute`, it
   refuses to start unless the Next release issue carries `hold-release`, which stays on until
   the minor is cut. It lands the replay with the
   same mechanics, checks and `gh pr merge --squash --admin --match-head-commit` commands as
   `merge --execute`, and the same safety rules above. It requires a checkpoint commit (not a bare
   tree) with passing runs, every PR open, based on `main`, not from a fork, and at its boarded
   head. `[skip ci]` goes on every squash but the last. A stop part-way is fixed forward, as for
   `merge`: the manifest does not record the steps that landed.

A train built with `build` can board more PRs with `add`; from then on, `merge` refuses it, and
`replay` lands it, with the built steps first.

## Breaking changes

### What counts as breaking

Something that worked on the previous release fails, or behaves differently, without the user
changing anything:

- A package that loaded no longer loads: an annotation newly refused, or a model newly rejected,
  including by a Malloy upgrade.
- An endpoint, response field, query parameter, MCP tool, tool argument, CLI command or flag, config
  key or environment variable is removed or renamed, or changes meaning.
- A default changes, for a config key, a request parameter, an SDK component prop, or a tool argument.
- A status code changes for a request that was succeeding.
- A failure changes how it is reported: the HTTP status or the `reason` of an existing error changes,
  or a reason stops being sent. Hosts and routers branch on both. In 0.25, folding
  `EXTRACT_EXPIRED`, `EXTRACT_AWAITING_BUILD` and `EXTRACT_REFUSED` into `409 SOURCE_REFUSED` was
  breaking, and so is answering a package-load timeout `504 PACKAGE_LOAD_TIMEOUT` where it answered
  `503 ADMISSION_REFUSED` (#2473, shipped in the 0.25.1 patch; see below). A new `reason` for a new condition, or a `reason` added to an
  error that had none, is not breaking. Nor is a status corrected to the one the docs already
  promised (a `500` that the docs said answers `400`): that is a fix, below.
- A response field is removed, even one documented as optional, and even from an error or a
  `/status` problem entry: a client that read it gets nothing and no error. 0.25 removed
  `loadErrors[].sources` from `/status` this way.
- The minimum Node.js version rises.

Not breaking: additions, new warnings, new optional fields, a fix that makes behavior match what
the docs already said (say so in a changeset), and anything documented as **experimental**.
Experimental surfaces can change in any release; that is what the label is for.

### Landing a breaking change

A breaking change is a PR into the next minor's `release/<minor>` branch, never straight into `main`,
which stays releasable as a patch. It has a `!` title and a changeset whose note is the migration
step: what stops working, and what to do instead. The minor's notes list the break first.

A maintainer may ship a narrow breaking fix in a **patch** when hosts need it promptly, and approves
it by name. Its title has no `!` and its changeset's level is `patch`, because either one would make
the release a minor. Its changeset is still marked `[breaking]`, and the change gets a row, marked `(x.y.z)` with the patch's
version, in the upgrade guide of the minor it belongs to. 0.25.1 is the example: it shipped such
fixes, each with a `(0.25.1)` section or row in `docs/upgrading-to-0.25.md`. Split anything in the PR that is not breaking, such as a fix or an additive field,
into its own PR, so it ships as a patch and is not read as part of the break.

### Fixes for older versions

**Within a line, the fix is to upgrade.** A user on 0.19.2 when 0.19.6 is current gets the fix by
moving to 0.19.6, which breaks nothing 0.19.2 relied on, except a narrow breaking fix a patch
marks `[breaking]` (see its release notes). Releases are cut from `main`, so a fix
always ships from `main`.

**Only the current line is supported.** A breaking release can follow any day, so the fix for an
older line is to upgrade, and there are no backports. For a user who cannot move yet, the maintainer
can make a one-time exception for one release, dated and
[on file](docs/process-decisions/older-lines/README.md).

## Release notes

- **The GitHub Release is the changelog.** Each release's page has install lines for npm and Docker,
  then its notes: each changeset as a heading with its note, breaking changes first, and every other
  PR as a line under **Features**, **Fixes** or **Other changes**. Every entry links its PR and
  credits its author. Notes too long for GitHub's 125,000-character limit are cut to an index of
  their headings, and the full notes are attached to the release as `RELEASE-NOTES.md`.
- **Each published package carries its release's notes** as `CHANGELOG.md` in its tarball, with a
  link to every other release.
- **Releases up to 0.18** are in `changelog/RELEASE_NOTES.md`, the file the repository kept before.
- **The "Next release" issue** shows the notes of the release to come.

## Permissions

A push to `main` can publish, and a release tag decides what is published. Each therefore has a
ruleset. Repository admins can bypass `main`'s; the tags' lets the release App create a tag and
nobody move or delete one:

| Ref                                   | Who creates it         | How it changes                                                                                                                            | Who deletes it |
| ------------------------------------- | ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- | -------------- |
| `main`                                | —                      | Squash-merged PRs with every required check green, including `Release`, and a release branch's landing as one merge commit; no force push | Nobody         |
| Tags `v*` and `@malloy-publisher/*@*` | The release GitHub App | Never                                                                                                                                     | Never          |

- **A PR of ours needs a passing review marker at its head, and the maintainer's approval only for
  [what they are asked about](docs/release-process.md#what-the-agent-decides-and-what-it-asks); anyone
  else's PR into `main` that touches a [code-owned](.github/CODEOWNERS) path needs that approval.** The ruleset also asks
  for one approving review on every PR into `main`; the admin merge `merge-when-green.mjs` makes
  bypasses that one. Only the maintainer's main session posts the maintainer's approval or a marker; a landing is approved
  as [section 3](docs/release-process.md#3-release) says. A reviewing agent puts its verdict and
  marker block in its report and never approves or posts one
  ([pr-review](.claude/skills/pr-review/SKILL.md)). Agents open PRs as the
  maintainer, so that approval is a PR comment naming the head.
- **Tags never move, and only the release App creates them.** A release tag is the release: it names
  the commit that was published and is where the next release counts from. Each release's pinned
  example URLs and its record point at it, so a tag that moved would make them wrong.
- The `Release` check runs on `pull_request` and `merge_group` and uses no secrets, so a PR from a
  fork gets the same check as one from a branch here.
- Publishing runs only in `release.yml`, and only in the `release` environment, which only `main`
  can deploy to. npm accepts publishes from that workflow through trusted
  publishing, and lets it set dist-tags, which `set-latest` needs: each package's trusted publisher
  names `release.yml` and the `release` environment, with "Allow npm dist-tag" on. Naming the
  environment means a run from any other branch cannot publish, even from its own copy of
  `release.yml`. There is no npm token in this repository.
- **Two GitHub Apps do the bot work, each installed on this repository only.** The **release App**
  creates the tags and the GitHub Releases, and writes the release-status comment on each PR; it can
  write contents, pull requests and workflows. Workflows is only for tagging: GitHub refuses an App
  a tag or a release at a commit whose workflow files differ from `main`'s without it, and a release
  is often a commit behind `main`. The **CI evidence App** posts the marks and can write commit
  statuses and nothing else.
  They are separate so the job that publishes cannot vouch for its own checks. The "Next release"
  issue is written by the workflow's own token. npm publishing, image signing and provenance use
  GitHub's OIDC tokens rather than either App.
- The release App's key and the Docker Hub token are secrets of the `release` environment, and the
  CI evidence App's key is the `ci-evidence` environment's. Both admit only `main`, so no other
  branch's workflow can read them.
- Images are signed keyless by the reusable `docker-image.yml` workflow, which is the identity the
  certificate names. To verify an image:

  ```bash
  cosign verify ms2data/malloy-publisher:0.19.4 \
    --certificate-identity-regexp '^https://github\.com/malloydata/publisher/\.github/workflows/docker-image\.yml@' \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com
  ```

## FAQ

**My PR merged. When can I use it?**
If it changed shipped code, the next release contains it (a maintainer can build a canary sooner). The release bot keeps one comment
on your PR up to date: queued at the merge, then the canary's exact version with the `npm i` line to
install it, and the Docker image of the same version, if one is built. Every PR merged before it shares it. If
your PR changed nothing that ships, the comment says so instead. When the release that includes your PR ships, the same comment gains a `Released in
vX.Y.Z` line.

**My PR's canary failed.**
The comment links the failed run, and re-running the failed run
(by a maintainer or an agent) tries again. Every canary built after your merge contains your
change. `npm view @malloy-publisher/server@canary version` shows
the newest one.

**`canary` broke. Which change did it?**
Its version ends in the hash of the commit it was built from, and the canary before it names the
last good one: the change is among the PRs merged between the two, each of which has a comment
naming that canary's version.

**I need a release now.**
A patch is cut only for a serious problem
([Patch releases](docs/release-process.md#4-patch-releases)). For one, run the `Release` workflow by hand with the task `release`: it releases the newest commit that
already passed the gates. If that commit is older than the change you need, gate the commit you
need (`gh workflow run release-gates.yml --ref main -f commit=<sha>`), then release it with
`-f commit=<sha>`.

**What would the next release contain?**
The "Next release" issue splits `main` in two. "Ships in the next release" is the newest commit that
passed the gates, with the packages, versions and notes a release of it publishes, or says that
nothing can release. "Waiting on the release gates" lists each commit after it with what its gates
say: failed, running or queued, each linking its run, or no run of its own. From a checkout of
`main`, `node scripts/release/preview.mjs show --creator 'malloy-publisher-ci-evidence[bot]'`
prints the same (with `GH_TOKEN` set).

**How do I hold a release?**
Add the `hold-release` label to the "Next release" issue. No run releases anything while it is
there; remove it to resume. A run that cannot read the label fails rather than releasing. Closing the
issue drops the hold, since the release reads only the open issue.

**The release gates failed.**
The commit's statuses show which gate failed and link its run. Nothing waits on it: canaries keep
publishing, and the release takes the newest commit that passed. A failure that is the code's fault
is fixed on `main` like any other, and the gates are dispatched again on the fixed commit
(`gh workflow run release-gates.yml --ref main -f commit=<sha>`), which marks it. No push starts a
gate run, so the "Next release" issue lists most commits after the last passing one with no run of
their own.

**A release failed.**
If it failed before its tag, nothing was claimed: the next dispatched run stages again, and nothing
else needs doing. If it failed after its tag, the commit's `publisher/release` mark says so and links the run.
Re-run the failed jobs, or leave it to the next release run, which finishes it from its draft before
anything new; steps that already succeeded skip themselves. Do not tag, merge or edit anything to
work around it.

**A tagged release keeps failing to finish.**
After a tag, only the registries and GitHub can fail a release, since everything was built and
checked before it. If one keeps refusing it anyway, and nothing of the release shipped, run the
`Release` workflow with the task `abandon` and that tag. It deletes the release's draft and keeps
the tag, so the version is never reused: the next release takes the version after it, and its notes
list the abandoned version's changes. It refuses a release that finished, and one that shipped
anything (a version on npm, or the image's version tag), naming what shipped: that one is finished,
not abandoned.

**A fix has to ship today.**
When [the rules for a patch](docs/release-process.md#4-patch-releases) allow it, merge it, then dispatch the release gates on its commit
(`gh workflow run release-gates.yml --ref main -f commit=<sha>`). Once they pass, run the `Release`
workflow with the task `release` and the fix's commit as `commit`, which releases it now. A
dispatch with no `commit` before the gates pass releases the newest earlier commit that passed,
without the fix. If the gates
cannot pass for reasons that are not the code, an admin can skip them ("A gate keeps failing", below). If the workflow itself is what is broken, fix it with a PR the same way: there is no path around it, since
a version published by hand carries no tag or record, and the next release would choose it again.

**What about the nightly stress and mixed-version tests?**
They run on `main` every night, and a red run opens a `ci:red-run` issue for the triage agent
(`.github/workflows/red-run-issue.yml`), but they gate no
release: a release takes a commit that passed the release gates (Windows, the
main-thread check and the upgrade test). The stress test stays informational, since one flaky night
should not hold a release. The upgrade test used to run nightly too; it is a gate since
[#2223](https://github.com/malloydata/publisher/issues/2223), and a commit marked before then lacks
`publisher/upgrade`, so it cannot release. Neither the main-thread check nor the upgrade test has a skip switch of its own, on purpose: while
one fails, the release takes the newest commit that passed it (an admin's `skip_gates` skips every
gate at once; see "A gate keeps failing", below).

**A release is bad.**
Move `latest` back, then fix forward. Run the `Release` workflow with the task `set-latest` and the
last good release's tag, such as `v0.19.3`. It points everything named latest at that release: npm's
`latest` for the Publisher packages and for the scaffolder version that pins that server, the
image's `latest` and `0.19` tags, and GitHub's latest release. Moving back also adds `hold-release`
to the "Next release" issue, because the next release would ship the same change again; merge the
fix, then remove the label. A bad skills release is moved back the same way, with
`@malloy-publisher/skills@<version>`. `set-latest` refuses while a release is tagged but not
finished, since finishing it would move the names forward again. The bad version stays on npm and
Docker Hub under its own number, and the image's tag for a bad minor line (`0.20` after a bad
`0.20.0`) keeps naming it. Do not delete the GitHub Release or the tag: the release stays the record
of what shipped.

**A gate keeps failing for reasons that are not the code.**
Re-run the gate run; the newest mark on a commit wins. A run's test jobs are the
six Windows ones, the main-thread check and the upgrade test. A job that waits too long for a runner is cancelled ("The job
was not acquired by Runner of type hosted"), which fails the run, so a runner outage on Windows holds
releases until it ends, minors too. Nothing on macOS holds one: the Mac tests are a run of their own, and the gate's mark
names each Mac job that has not passed
([Mac failures that do not hold a release](docs/release-process.md#mac-failures-that-do-not-hold-a-release)). If a fix cannot wait, a repository admin can release past the gates, on the
maintainer's explicit yes for that one release, with the failing tests fixed right after it: run the
`Release` workflow with the task `release` and `skip_gates` checked. It releases `main`'s newest
commit without its gate marks, and the release notes say so and name who started it. Everything
else runs as always: the hold, staging, signing, the record. Anyone else's `skip_gates` run fails,
a re-run included: the check is of whoever started the attempt, not the original dispatcher.

**I didn't write a changeset.**
Nothing is lost: the change ships in the next release, listed by its PR title. If it deserves a
narrative, add a changeset in a follow-up PR that ends with `Covers #<your PR>`.

**My PR's title had the wrong type.**
The type only decides where the entry is grouped in the notes, unless it is breaking: that needs a
changeset. A follow-up changeset can give the entry a better title and note before the release.

**A note that already shipped is wrong.**
Edit the GitHub Release. If users need to know about the correction, add a changeset that says so.

**How do I stay on one line?**
Use `@malloy-publisher/server@^0.19.0` on npm, or the `ms2data/malloy-publisher:0.19` Docker tag.
Both take every patch and never cross into 0.20.

**I'm on an older line and need a fix.**
Upgrade to the current line; fixes ship from `main` only. If the upgrade is blocked by a breaking
change, open an issue that names it.

**When is 1.0?**
When the maintainers commit to Publisher's REST, MCP and configuration surfaces as stable. Note
that `@malloy-publisher/sdk@1.0.0` and `1.0.1` were published by mistake long ago, and npm never
reuses a version number, so the first 1.x release of the Publisher packages will be 1.1.0.

**How does this compare with `malloydata/malloy`?**
Both publish through npm trusted publishing and create a GitHub Release for every version they
publish to `latest`. Malloy publishes its `0.0.N` line when a maintainer dispatches its release
workflow.

**Why tags, and not a release PR?**
A release PR has to land on a branch that keeps moving, so what it was tested as and what lands can
differ, and a merge queue that lands several PRs at once makes "the push that is the release" hard
to pick out. A tag names one commit, tested and marked before it is tagged, and publishing reads
everything it needs from that commit and its tags.

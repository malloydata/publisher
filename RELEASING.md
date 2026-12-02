<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Releasing Publisher

Releases here are automatic. Every merge that changes shipped code publishes a prerelease to npm,
and every day the release tags the newest commit that passed the release gates and publishes it.
A release is tags on a commit already on `main`: nothing is committed to make one, and no PR waits
to merge. Nothing you can forget decides whether a change ships, and an optional changeset adds the
story. A breaking change is declared in its PR and released as a minor, with its migration note;
the repository can also hold breaking changes to a fixed six-week schedule. No step waits on a
particular person: where a review or an approval is required, a maintainer or an agent acting for
one can give it.

The short version:

- **Every push to `main` that changes shipped code publishes its own `canary` prerelease** to npm
  within minutes. A push is one PR, or the few the merge queue landed together, so a broken `canary`
  names the push that broke it. The `canary` Docker image follows at most hourly.
- **The `next` channel is the next breaking release as it stands**, built nightly: `main` with every
  pending breaking change switched on.
- **Every merged change to shipped code is in the next release, and in its notes.** A release is a
  patch unless it is a breaking release, and the PR's conventional title (`feat:`, `fix:`, …) says
  where its entry goes in the notes.
- **A changeset is optional.** It is a small file in `.changeset/` that gives a change a narrative
  release note. Without one, the change is listed by its PR title.
- **The release gates run on `main` as it moves** (the whole suite on macOS and Windows, and the
  main-thread check), one run at a time on the newest commit, and mark each commit they test with
  the result. Every day the release takes the newest commit since the last release whose marks
  pass, tags it, and publishes `latest`, the Docker image and the GitHub Release from it. A commit
  that fails a gate is passed over; nothing on the merge path waits for a gate.
- **The "Next release" issue** shows what the next release would publish, rewritten on every push.
  A `hold-release` label on it holds the release.
- **A breaking change is a `!` PR with a migration note**, and the next release is a minor. With
  **windows** switched on, breaking changes instead wait for a breaking release every six weeks,
  behind an opt-in or a deprecation listed in `pending-breaks.json` until then.
- **With windows on, the previous line gets security and critical fixes until the next breaking
  release ships**, released from a `release/0.N.x` branch by the same workflow. With windows off,
  only the current line is supported.
- **The repository holds no version numbers and no changelog.** Package versions read `0.0.0-dev`;
  a release's versions come from its tags, and its notes live on its GitHub Release. Nobody creates
  a release tag by hand.

## What gets published

| Package | Registry | Version line |
|---|---|---|
| `@malloy-publisher/sdk`, `@malloy-publisher/app`, `@malloy-publisher/server`, `@malloy-publisher/cli` | npm | One shared version: a change to any of them releases all four at the same number. "The Publisher version" means this one. |
| `ms2data/malloy-publisher` | Docker Hub | The Publisher version. |
| `@malloy-publisher/skills` | npm | Its own line, released when a merge changes it. |
| `@malloy-publisher/create-malloy-package` | npm | Its own line, released with every Publisher release and when a merge changes it: the workspaces it scaffolds pin the Publisher version released beside it. |

The sdk, app, server and CLI share a version because they are tested and run together. Each version
line has its own tags: `v0.19.4` for the Publisher version, and `@malloy-publisher/skills@0.2.3` and
`@malloy-publisher/create-malloy-package@0.0.85` for the other two. A line's last release is its
newest tag.

### What counts as shipped

Everything in the repository counts as shipped except these paths, which cannot reach a user:

- tests: `**/*.spec.*`, `**/*.test.*`, `**/tests/**`, `e2e/`, `hammer/`
- CI and repository tooling: `.github/`, `.claude/`, `.changeset/`
- repository docs: `docs/`, `changelog/`, and Markdown files at the top level
- the registry of pending breaking changes, `pending-breaks.json`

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

| Channel | npm dist-tag | Docker tags | GitHub Release | Published when | Version looks like |
|---|---|---|---|---|---|
| Canary | `canary` | `canary`, plus the exact version, at most hourly | No | npm: a merge to `main` changes shipped code. Docker: hourly, when `main` has moved | `0.19.5-canary.20261215183012.3f2a9c1` |
| Latest | `latest` | `latest`, `0.19`, `0.19.4` | Yes, `v0.19.4` | Daily, from the newest commit whose release gates passed | `0.19.4` |
| Next | `next` | `next`, plus the exact version | No | Nightly, while breaks are pending: `main` with the next breaking release's changes switched on, or a `window/0.N` branch once one exists | `0.20.0-next.20261215021500.3f2a9c1` |
| Previous line | `release-0.18.x` | `0.18`, `0.18.12` | Yes, not marked latest | A fix merges to `release/0.18.x` and passes the gates ([fixes for older versions](#fixes-for-older-versions)) | `0.18.12` |

A prerelease version is the version the next release will have, then the commit's merge time and its
short hash. It sorts below the release it leads to, and prereleases sort in the order their commits
merged. Merges do not wait for one another's prereleases, and a tag only moves forward: a prerelease
that finishes after a newer one is published without moving the tag. A dist-tag is only ever set by
a publish, because npm's trusted publishing cannot move one, so after a release `@canary` keeps
naming the last canary until the next push publishes a newer one.

The npm canary is published for every push; the Docker canary is the expensive part, a multi-arch
build and a signature, so an hourly job publishes the newest `main` commit when it has changed since
the last image. A canary image's tag is the same version string as the npm canary built from that
commit.

The `next` build is built nightly from the head of `main`, with a different default: every entry in
`pending-breaks.json` for the next breaking release is switched on, as if each were opted into in
`publisher.config.json`. An operator's own `behaviors` still override any single one. It is built
only while breaks are pending. Once `window/0.N` exists, normally in the cycle's last week, `next` is
built from that branch instead. The breaks already made there are simply part of the code, and any
still pending are switched on the same way.

Every version on npm is permanent; npm allows an unpublish only within 72 hours. Prereleases are
cheap to publish and harmless to leave behind, because nothing installs them unless it asks for the
`canary` or `next` tag or names an exact prerelease version.

## Titles, levels and changesets

### Versions while Publisher is pre-1.0

Publisher versions as `0.MINOR.PATCH`. **A minor is a breaking release; everything else is a
patch**, features included. npm's caret already reads 0.x that way: `^0.19.0` means
`>=0.19.0 <0.20.0`, so a range, Dependabot, Renovate and the Docker tag `:0.19` all mean "no
breaking changes" with nothing extra to configure.

1.0 is a milestone, not a schedule: it comes when the maintainers commit to Publisher's REST, MCP and
configuration surfaces as stable. From 1.0 on, the scheme becomes standard semver, with features in
minors and breaking changes in majors, and nothing else in this process changes.

### The PR title sets the level

The repository squash-merges, so a PR's title becomes the commit on `main`, and its
[conventional](https://www.conventionalcommits.org) type decides two things: whether the change is
breaking, and where its entry goes in the notes.

| PR title | Level | In the notes | Examples |
|---|---|---|---|
| `feat: …` | patch | Features | A new connection type, endpoint, MCP tool, response field, config key, or opt-in behavior; a deprecation |
| `fix: …`, `perf: …` | patch | Fixes | A wrong status code corrected to match the docs; a faster query path |
| `refactor: …`, `chore: …`, or any other type | patch | Other changes | A dependency bump; an internal restructuring |
| Any type with `!`, such as `feat!: …` | minor, breaking | Breaking changes, first | Defined [below](#what-counts-as-breaking). With windows on, allowed only into a `window/0.N` branch |

The level only applies when the PR changes shipped code; a PR that touches only tests releases
nothing. Choose the type by what users experience, not by how much code moved: a large refactor
that changes no behavior is a `refactor:`. Reviewers check the title like any other part of the PR,
and can correct it before merging, including on a PR from a fork.

### How the version number is chosen

The level belongs to a PR; the version belongs to a release. A release bumps the version once, by
the highest level among the PRs that changed shipped code since the last release. Starting from
`0.19.4`:

| Merged since `0.19.4` | Next release |
|---|---|
| `fix:`, `feat:`, `chore(deps):` | `0.19.5`: one patch, however many PRs |
| A `!` PR (with windows on, only through a `window/0.20` merge), plus anything else | `0.20.0` |
| Only tests, CI or repository docs | No release |

A release held for three days becomes one release.

There is no separate build number. Each push's prerelease carries the version the next release
would have, plus its merge time and commit hash: `0.19.5-canary.<time>.<hash>`, sorting above every
earlier prerelease and below `0.19.5`. After `0.19.5` ships, the next one is `0.19.6-canary…`. A
`next` build is always numbered for the next breaking release: `0.20.0-next.<time>.<hash>` throughout
the 0.19 cycle.

`skills` and `create-malloy-package` follow the same rule on their own lines, counting only the PRs
whose paths are theirs.

### A changeset adds the story

Write a changeset when a change deserves more than its title: a behavior users will notice, a new
feature worth explaining, a deprecation, a migration step. Write the file by hand, in the format
[Changesets](https://github.com/changesets/changesets) uses; any unique name in `.changeset/` works:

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
- **The level is `patch`**, or `minor` for a breaking change (with windows on, only a `window/0.N`
  branch accepts one). `major` would make 1.0.0, so the `Release` check refuses it.
- **A breaking change must carry one.** The note is the migration step, and the `Release` check
  refuses a `!` title without a changeset.

A changeset belongs to the first release whose commit includes the PR that added it, and the
release reads it as it stands on that commit, so a later PR can fix its wording until then. A
follow-up PR can also give an earlier PR the note it lacked: end the changeset with `Covers #1234`,
and it replaces #1234's entry in the notes. A released changeset is never read again, so deleting
one changes nothing.

### The `Release` check

Every PR runs the `Release` check, on `pull_request` and `merge_group` and with no secrets. It fails
when:

- the title is not a conventional commit title;
- the title has `!` and the PR carries no changeset;
- with windows on, the title is breaking, or a changeset is `minor`, and the PR is not into a
  `window/0.N` branch (or that branch's own landing on `main`);
- a changeset is `major`;
- a PR into a `release/0.N.x` branch is breaking;
- a changeset does not parse, or names a package that does not exist;
- the PR is a window's landing on `main` while `pending-breaks.json` still promises a break for that
  window's line ([below](#with-windows-on-breaking-releases-come-every-six-weeks)).

Apart from a breaking change, nothing in it asks whether a changeset exists, because a missing one
changes nothing about what ships.

## How a release happens

```text
 your PR ──merge queue──▶ main ──┬──▶ canary job ──▶ npm @canary, mark publisher/canary,
  (title sets level,             │                   status comment on every PR in the push
   changeset optional)           ├──▶ "Next release" issue rewritten
                                 │    hourly ──▶ Docker :canary    nightly ──▶ @next
                                 │
                                 └──▶ gates, one run at a time ──▶ mark publisher/cross-platform,
                                      on the newest commit         publisher/main-thread
                                         │
                                         ▼
                     daily 07:00 UTC: newest commit since the last release whose marks pass
                                         │
                                         ▼
                       tags ──▶ npm @latest ──▶ Docker :latest ──▶ GitHub Release
                       (each step marks the commit: publisher/npm, /docker, /release)
```

PRs reach `main` through a merge queue, which may land several PRs in one push. The jobs live in
`.github/workflows/release.yml`, and the gates in `.github/workflows/release-gates.yml`.

1. **On every push**, the `canary` job publishes the npm `canary` at the version the next release
   would give it, and marks the commit `publisher/canary`. It keeps a release-status comment on every
   PR the push carries up to date: building when it starts, then the version it published, or the
   failure and its run link. The "Next release" issue is rewritten from the same plan. An hourly job
   publishes the `canary` Docker image of the newest commit when `main` has moved, and a nightly job
   publishes `next` while breaks are pending.
2. **As `main` moves**, the gates run on it: the whole test suite on macOS and Windows (pull
   requests run it on Linux only) and the main-thread regression check against the anchor release.
   Each marks the commit it tested with a commit status, `publisher/cross-platform` and
   `publisher/main-thread`, success or failure. A gate passes only when its own jobs ran and passed:
   macOS and Windows both, not just a green run. A run takes about an hour, so only one runs at a
   time: a push that arrives meanwhile waits, a newer push takes its place, and when the run ends
   the next one tests the newest commit, which holds every change since. A push that ships nothing
   starts no run, and `main` never waits for one.
3. **Every day at 07:00 UTC, the release takes the newest commit since the last release that carries
   both marks as successes.** It lists every PR between the last release's tag and that commit. A PR with a
   changeset is described by it; a PR without one is listed by its title, at the level its title
   implies, for the packages its paths touch. A line with nothing shipped since its last tag is not
   released, and with nothing to release, the run ends. If the newest gate run failed, the release
   takes an earlier commit that passed, a run or a few earlier, so a red run still releases what was
   green.
4. **It tags that commit** (`v0.19.4`, and `@malloy-publisher/skills@0.2.3` for an independent
   package that changed) before anything publishes, then builds that commit with each package's
   version written in: every workspace package not on npm yet is published with npm trusted
   publishing and provenance, and the multi-arch Docker image is built, pushed and signed with cosign.
   It creates the GitHub Release, and adds `Released in v0.19.4` to the release-status comment on
   every PR the release includes. Each step marks the commit as it finishes: `publisher/npm`,
   `publisher/docker`, `publisher/release`. Last, the "Next release" issue is rewritten.

A push to `release/0.N.x` runs steps 2 to 4 at once for that branch, gating that commit ([fixes for older
versions](#fixes-for-older-versions)).

**A commit's marks are its record.** Its commit statuses say which gates it passed, which canary it
is, and which release published it. The release reads them before it tags anything, and the job that
tags reads them again. A mark counts only when the CI evidence App posted it. Anyone with write
access can post a status, and a workflow on any branch can post one with its own token, but only
workflows on `main` and `release/0.N.x` can use that App, and it can do nothing else.

**Publishing is idempotent.** Each step skips what already exists: a tag already on the commit, a
version already on npm, an image already on Docker Hub, a release already created. A run that fails
partway is recovered with **Re-run failed jobs**. If nobody re-runs it, the next run finds the tag
without a GitHub Release and finishes that release, at its tagged commit and versions, before
releasing anything new; it checks the commit's gate marks again first, and only finishes a tag on
the branch's own history. Never cut a new version to work around a failure.

**One release runs at a time** per branch. A release run that starts while another is going waits
for it, then finds its tags in place.

Signing is verified before the release is created. A registry can take a few minutes to serve a new
signature, so the verify step retries for up to ten minutes before it fails.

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
- The minimum Node.js version rises.

Not breaking: additions, new warnings, new optional fields, a fix that makes behavior match what
the docs already said (say so in a changeset), and anything documented as **experimental**.
Experimental surfaces can change in any release; that is what the label is for.

### Windows: off or on

The `RELEASE_WINDOWS` repository variable decides how a breaking change reaches users. It is off
(unset) by default.

- **Off:** a breaking change is a PR into `main` with a `!` title and a changeset whose note is the
  migration step. The next daily release is a minor, with the break first in its notes. Breaking
  releases come whenever a break merges, so only the current line is supported.
- **On (`RELEASE_WINDOWS` set to `true`):** breaking changes wait for a breaking release every six
  weeks, as below. The `Release` check holds them to a `window/0.N` branch, and the previous line
  gets security and critical fixes.

Either way the version, the notes and every other part of a release work the same. Switching is a
repository setting, not a code change. Turning windows on also needs a `v0.N` milestone with a due
date; with windows off, the window job does nothing whatever milestones exist.

### With windows on, breaking releases come every six weeks

Each breaking release has a GitHub milestone, `v0.N`, whose due date is the release day. The milestone
collects the pending breaks for that release. A window with nothing pending is skipped; there are no
empty breaking releases.

Between breaking releases, a breaking change lands in a form that breaks nothing:

- **New behavior behind an opt-in, old default kept.** For example, a new `includeAll` argument
  defaults to `false`. Operators who want the next breaking release's behavior now turn it on with
  `"behaviors": { "include-all-default": true }` in `publisher.config.json`, or run `next`, which
  has every pending break switched on.
- **Or a deprecation.** The old thing keeps working and says it is going: a `Deprecation` response
  header, a one-time log line, or a warning in the Console.

Either way it is an ordinary patch-level PR, and it registers the break in `pending-breaks.json`:

```json
{
  "id": "include-all-default",
  "breaksIn": "0.20",
  "summary": "`includeAll` defaults to true",
  "adopt": "Set behaviors.include-all-default to true in publisher.config.json",
  "tracking": "https://github.com/malloydata/publisher/issues/1234"
}
```

The code that changes at the breaking release carries a `PENDING-BREAK(include-all-default)` comment,
and so does any test that exists only to cover the old behavior. `bun run pending-breaks` lists the
work for the next breaking release.

The registry is enforced in two places:

- `scripts/release/pending-breaks.spec.ts` holds every registered id to at least one
  `PENDING-BREAK` marker in the code, and every marker to a registered id.
- The `Release` check refuses `window/0.20`'s landing on `main` while an entry still names 0.20. Each
  break promised for 0.20 is made in the window, or moved to 0.21 by editing its `breaksIn` with a
  sentence in the PR saying why.

### The window

The window runs from the milestone's due date; the release App does the scheduled steps.

1. **A week before the due date**, the App branches `window/0.N` from `main`. A maintainer can create
   it earlier for a change that cannot sit behind an opt-in, such as a higher minimum Node.js
   version or a breaking Malloy upgrade. Each break gets its own PR into `window/0.N` with a `!`
   title. The PR flips the default or removes the deprecated path, deletes the registry entry and its
   markers, and adds a changeset whose note is the migration step. From then on, `next` is built
   from `window/0.N`, so by the due date `next` is the release exactly as it will ship.
2. **`main` keeps releasing** patches as usual. Each day the App opens a PR merging `main` into
   `window/0.N`, reviewed and merged like any other; one that conflicts goes to its author, a
   maintainer or an agent, to resolve.
3. **On the due date**, the App opens the PR merging `window/0.N` into `main` and turns on
   auto-merge. Once it lands, the next release is `0.N.0`, its notes open with the migration notes,
   and the next day's run releases it like any other once the gates pass on it. In its notes, each
   break's changeset is credited to the window's landing PR, which is the commit that brings it to
   `main`.

### Fixes for older versions

**Within a line, the fix is to upgrade.** A user on 0.19.2 when 0.19.6 is current gets the fix by
moving to 0.19.6, which breaks nothing 0.19.2 relied on. `main` releases every day, so a fix always
ships from `main`.

**With windows on, the previous line gets security and critical fixes until the next breaking
release ships.** When 0.20.0 releases, 0.19.x is supported until 0.21.0, which gives users one full
cycle, six to twelve weeks, to migrate. Older lines get nothing. With windows off, a breaking release
can follow any day, so only the current line is supported and the fix is to upgrade. A backport
works like this:

1. The fix lands on `main` first.
2. If `release/0.19.x` does not exist yet, run the `Release` workflow with the task
   `release-branch` and the line `0.19`. It creates the branch at 0.19's newest tag. Only the line
   just before the current one can get a branch, and nothing else can create one, so a release
   branch never holds a commit that was not released or reviewed.
3. A PR into `release/0.19.x` cherry-picks the change. The `Release` check refuses a breaking one
   there.
4. The merge into `release/0.19.x` runs the gates on it, and once they pass, `release.yml` tags it
   `v0.19.7` and publishes it. A release branch releases only the Publisher packages, and publishes
   no prereleases.

A release from a `release/0.N.x` branch never moves anything that points at the current line:

| Surface | From `main` | From `release/0.19.x` |
|---|---|---|
| npm dist-tag | `latest` | `release-0.19.x`; never `latest`, which `npm publish` would otherwise set |
| Docker tags | `latest`, `0.20`, `0.20.1` | `0.19`, `0.19.7`; never `latest` |
| GitHub Release | Marked latest | Created with `--latest=false` |
| npm packages | Publisher, skills, scaffolder | Publisher only: the scaffolder's `latest` pins the current line |

A release branch runs the `release.yml` it was cut with. A later fix to the workflow on `main`
reaches the branch only if it is cherry-picked there too.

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

A push to `main` or `release/0.N.x` can publish, and a release tag decides what is
published. Each ref therefore has a ruleset that applies to admins too:

| Ref | Who creates it | How it changes | Who deletes it |
|---|---|---|---|
| `main` | — | Squash-merged PRs through the merge queue only, with an approving review and every required check green on the PR and in the queue, including `Release`; no force push | Nobody |
| `window/*` | The release GitHub App, on the milestone's schedule, or a maintainer | PRs only, with the same review and checks; no force push | The release GitHub App, once it has merged |
| `release/0.*` | The release GitHub App, through the `release-branch` task, at the line's newest tag | PRs only, with the same review and checks; the `Release` check refuses breaking changes; no force push | Admins, once that line's support ends |
| Tags `v*` and `@malloy-publisher/*@*` | The release GitHub App | Never | Never |

- **Branch creation is restricted** because a push to `release/0.N.x` publishes and a `window/0.N`
  branch lands on `main`. Only the release App creates a `release/` branch, and only at a release
  tag, so no branch can look like a release line without being one. The release App or a
  maintainer can create a `window/` branch, which reaches `main` only through a reviewed PR.
- **Every PR needs one approving review.** A maintainer or a reviewing agent can give it; the
  reviewer is never the identity that opened the PR.
- **Tags never move, and only the release App creates them.** A release tag is the release: it names
  the commit that was published and is where the next release counts from. Each npm package's
  provenance and each release's pinned example URLs point at it, so a tag that moved would make all
  of them wrong.
- The `Release` check runs on `pull_request` and `merge_group` and uses no secrets, so a PR from a
  fork gets the same check as one from a branch here.
- Publishing runs only in `release.yml`, and only in the `release` environment, which only `main`
  and `release/0.*` can deploy to. npm accepts publishes from that workflow through trusted
  publishing. There is no npm token in this repository.
- **Two GitHub Apps do the bot work, each installed on this repository only.** The **release App**
  creates the tags and the GitHub Releases, opens the window's PRs and turns on their auto-merge,
  and writes the release-status comment on each PR; it can write contents, pull requests and
  workflows. The **CI evidence App** posts the marks and can write commit statuses and nothing else.
  They are separate so the job that publishes cannot vouch for its own checks. The "Next release"
  issue is written by the workflow's own token. npm publishing, image signing and provenance use
  GitHub's OIDC tokens rather than either App.
- The release App's key and the Docker Hub token are secrets of the `release` environment, and the
  CI evidence App's key is the `ci-evidence` environment's. Both admit only `main` and `release/0.*`,
  so no other branch's workflow can read them.
- Images are signed keyless by the reusable `docker-image.yml` workflow, which is the identity the
  certificate names. To verify an image:

  ```bash
  cosign verify ms2data/malloy-publisher:0.19.4 \
    --certificate-identity-regexp '^https://github\.com/malloydata/publisher/\.github/workflows/docker-image\.yml@' \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com
  ```

## FAQ

**My PR merged. When can I use it?**
If it changed shipped code, the npm `canary` of the push that landed it publishes a few minutes
later. The release bot keeps one comment on your PR up to date with that run: building, then the
exact version with the `npm i` line to install it. That is the first canary containing your change;
when the merge queue lands several PRs together, they share it. The Docker image of it, or of a
later commit, follows within the hour. If your PR changed nothing that ships, the comment says so
instead. When the release that includes your PR ships, the same comment gains a `Released in
vX.Y.Z` line.

**My PR's canary failed.**
The comment links the failed run, and re-running it (by a maintainer or an agent) moves the comment
back to building, then to the version. You don't have to wait for that, though: every canary built
after your merge contains your change too. `npm view @malloy-publisher/server@canary version` shows
the newest one.

**`canary` broke. Which change did it?**
The push in the version: each npm prerelease is one push to `main`, and its version ends in that
commit's hash. Its status comment names every PR the push carried.

**How do I try the next breaking release?**
Install `@malloy-publisher/server@next`, or run `ms2data/malloy-publisher:next`. It is last night's
`main` with every break planned for the next breaking release switched on. `bun run pending-breaks`
lists them, and each entry's `adopt` line says what to change on your side.

**I need a release now.**
Run the `Release` workflow by hand with the task `release`: it releases the newest commit that
already passed the gates. If that commit is older than the change you need, wait for the gate run
that is testing it, or run `Release gates` by hand on `main`, then release.

**What would the next release contain?**
The "Next release" issue lists its packages, versions and notes as of `main`'s head.

**How do I hold a release?**
Add the `hold-release` label to the "Next release" issue. The daily run releases nothing while it is
there; remove it to resume.

**The release gates failed.**
The commit's statuses show which gate failed and link its run. Nothing waits on it: canaries keep
publishing, and the release takes the newest commit that passed. A failure that is the code's fault
is fixed on `main` like any other, and the gate run its push starts marks the fixed commit.

**A publish failed partway.**
Re-run the failed jobs; steps that already succeeded skip themselves. A run nobody re-runs is
finished by the next one, which sees the tag without its GitHub Release. Do not tag, merge or edit
anything to work around it.

**A release is bad.**
Fix forward: the fix ships in the next release, and a dispatched `release` ships it as soon as its
gates pass. Moving `latest` back to an older version takes someone with npm rights acting by hand
(`npm dist-tag add`); the workflow cannot move a dist-tag. Do not delete the GitHub Release or the
tag. A deleted GitHub Release is recreated by the next run, which finds its tag unfinished.

**A gate keeps failing for reasons that are not the code.**
Re-run the gate run; the newest mark on a commit wins. A runner outage on macOS or Windows holds
releases until it ends. There is no way to release past the gates, on purpose.

**I didn't write a changeset.**
Nothing is lost: the change ships in the next release, listed by its PR title. If it deserves a
narrative, add a changeset in a follow-up PR that ends with `Covers #<your PR>`.

**My PR's title had the wrong type.**
The type only decides where the entry is grouped in the notes, unless it is breaking: that needs a
changeset, and with windows on the `Release` check holds it to a window. A follow-up changeset can
give the entry a better title and note before the release.

**A note that already shipped is wrong.**
Edit the GitHub Release. If users need to know about the correction, add a changeset that says so.

**Why windows, and why every six weeks?**
Windows batch breaking changes, so users migrate once a cycle instead of whenever a break merges.
Six weeks is long enough for an opt-in to be tried and a deprecation to be noticed, and for one
migration to be absorbed before the next, and short enough that no break waits more than a cycle.
They are off by default; `RELEASE_WINDOWS` turns them on.

**How do I stay on one line?**
Use `@malloy-publisher/server@^0.19.0` on npm, or the `ms2data/malloy-publisher:0.19` Docker tag.
Both take every patch and never cross into 0.20, including backports to the previous line.

**I'm on the previous line and need a fix.**
Open an issue that names the version. If it is a security or critical fix and your line is still
supported, it is backported to `release/0.N.x` once it is fixed on `main`. Otherwise the fix is to
upgrade.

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

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# GitHub Actions Workflows, AI Guide

CI and release machinery. Read the YAML for mechanics; this covers what is not visible there: which
workflow owns what, and the publishing rules that bite.

## CI

`build.yml` is the entry point (pushes and PRs, a push to a release branch, `release/**`, as for
`main` but coalesced, one group per branch and never cancelled, so every merge is covered by a run,
while a PR into a release branch starts nothing here: this workflow and `connection-integration-tests.yml` are dispatched
on its branch, and `merge-when-green.mjs` needs both passed on the head it merges,
and the retired merge train's tip: a push to `train/**`, or a
dispatch whose `checkpoint` input also starts `release-gates.yml` and `hammer-nightly.yml` on the
train; docs/release-process.md). It does not run the test suites itself: it holds
`lint` (typecheck), `lint_format` (prettier, eslint, and the DuckDB/pg version-consistency guards),
`runtime_test` (starts the built server bin under both `npx` with the Node shebang and a direct
`bun run` on the bundle), `docker_smoke_test`, and `cross_platform_test`, which calls
`cross-platform-tests.yml`.

`cross-platform-tests.yml` is `workflow_call`-only and is where the tests actually run: the SDK and
Console suites (plus the SDK's two time-zone runs), the server unit, component and integration
suites, the skills, examples, scripts, CLI and create-malloy-package tests, and the Linux-only CLI
integration and scaffolder e2e suites. Its callers pick one of two shapes with its inputs:

- **`linux: true`** (`build.yml`, every PR and every push to `main`): the whole suite on Linux, split
  into parallel jobs: `Linux: server component (1/3..3/3)`, `Linux: server unit (1/5..5/5)`,
  `Linux: server integration`, and `Linux: SDK, Console, skills, examples, scripts, CLI, scaffolder`. On the PR that introduced the split each ran 6-9 minutes, about 2 of them setup, and a PR waited about 12 minutes in all, against about 29 for the single Linux leg before.
  A gate job, `Platform: (ubuntu-latest)`, needs all of them and fails unless every one passed. It
  is the **only** required check for the suite (`Cross Platform Tests / Platform: (ubuntu-latest)`,
  the name the single Linux leg had before the split), so regrouping or resharding never touches
  branch protection. Do not make the individual groups required.
- **`macos_windows: true`**: the whole suite on macOS and Windows, split the same way, with the
  Windows Defender, `D:` profile and time-zone handling it needs, in nine jobs of one matrix:
  `Platform: (<os>) server (N/M)`, five shards on Windows and three on macOS, each running its shard
  of the unit, component and integration suites side by side, and the client suites (SDK, Console,
  skills, examples, scripts, CLI), in a job of their own on Windows and in the last server shard
  on macOS, `Platform: (macos-latest) server (3/3), SDK, Console, skills, examples, scripts, CLI`
  (with two shards the first ran past its 45 minutes and was cancelled while passing).
  On macOS a shard's unit specs run as two processes in turn, `unit-1` and `unit-2`, because one
  process ran out of threads or memory near its end and Bun crashed. Each writes its own JUnit file.
  On both systems a unit, component or integration process that writes none fails the job by name.
  A roll-up, `Platform: (macOS, Windows)`, needs every job that was asked for
  and fails unless every one passed (a cancelled or skipped job fails it); `release-gates.yml`
  marks the commit from the Windows one alone, so resharding never touches the gate. In one job per OS the
  server suites alone took 40 (Windows) to 51 (macOS) minutes. Not run on PRs by default.
  `release-gates.yml` runs its Windows jobs (`macos: false`) on a release candidate, as a release gate, and marks
  each commit it tests with the result (see _Publishing_); `release-macs.yml` runs its Mac jobs alone
  (`windows: false`, roll-up `Platform: (macOS)`) on the same commit. `cross-platform-nightly.yml` runs it on
  `workflow_dispatch` against any ref. On a push to `release/**` whose coalesced diff (from the last
  passed push run's commit) the shared rule matches, it runs the Windows jobs only (`macos: false`): merges into a
  release branch ignore the Macs
  ([Mac failures that do not hold a release](../../docs/release-process.md#mac-failures-that-do-not-hold-a-release)).
  The roll-up is then named `Platform: (Windows)`, so nothing that needs `Platform: (macOS, Windows)`, such as a
  flagged PR, takes that run for a Mac pass. On a PR into `main` it never runs on a push: its
  `select` job labels a ready PR whose diff the rule matches `cross-platform`, for display only, and
  the suite runs once per flagged PR, on its reviewed head. `merge-when-green.mjs` runs the same
  rule on the diff at the pinned head and, with no run of `Platform: (macOS, Windows)` on that
  commit, dispatches the workflow on the PR's branch: at the pin, beside that head's Linux CI, when
  the review marker names the full pinned sha, otherwise once Linux passes. It refuses the merge unless the check passes there (a pass at an
  older head counts for nothing; a diff the rule cannot read is refused). The rule is data, `scripts/ci/cross-platform-rules.json`:
  path globs, and patterns matched against the changed lines of code files (paths as text, file
  URLs, links, processes and signals, permissions, renames and syncs, DuckDB `ATTACH`, wall-clock
  limits), each naming the release-gate failures it comes from; `cross-platform-match.mjs` applies
  it in both lanes, and its spec pins it against those failures. The label is display only: removing it
  opts nothing out, since `merge-when-green.mjs` runs the rule itself and `select` labels a match
  again on the PR's next event; only a PR the rule does not match and nobody labelled skips the
  platform run. None of the others is a required check, which is what lets
  an unlabelled PR merge without them. The free plan runs at most five macOS jobs at a time
  across the organization and GitHub's macOS capacity is the scarcer (a macOS job that waits
  too long for a runner is cancelled: "The job was not acquired by Runner of type hosted"), so
  macOS gets three jobs to Windows' six. Such a cancellation in a gate run is retried
  (`rerun-preempted.yml`); one in `release-macs.yml` holds nothing and is rerun by hand (see _Publishing_). The Windows shards are the long pole; all three
  suites are balanced by Linux's `shard-timings.json`, so refreshing it (below) is
  how to rebalance these too. It cannot help a slow machine: the same Mac shard has taken from 25 to
  more than 45 minutes, and a Windows shard of materialization specs takes nearly twice as long as on
  Linux, so the limit is 120 minutes for a macOS server shard and 90 for a Windows one.

`landing-dry-run.yml` runs on each push to a release branch and runs no suite: it runs
`scripts/release/landing-report.mjs --dry-run` for the branch, writes the report to the job summary,
and fails only on a conflict with `main` or a report that did not run. It reads the branch's own
runs and the release gates' record at the tip and never dispatches the gates. Its check, `Landing
dry run`, is advisory (`IGNORED` in `branch-watch.mjs`); docs/release-process.md, "The landing dry
run".

The setup every test job shares (Bun, a frozen install, API types, the build that also bakes the
DuckDB extensions) is the local composite action `.github/actions/setup-workspace`. The SDK time-zone
runs and the example tests are `scripts/ci-sdk-tests-in-zone.sh` and `scripts/ci-example-tests.sh`,
shared by the Linux job and the macOS/Windows legs; each script's header says why it is shaped the
way it is.

**A failed test job names its failed specs.** Each bun-test step in `cross-platform-tests.yml` also
writes JUnit (`--reporter=junit --reporter-outfile="$RUNNER_TEMP/junit/<layer>.xml"`), and the
local action `.github/actions/test-report` closes the job: it uploads those files as a
`junit-<job>` artifact and runs `scripts/ci/junit-failures.mjs`, which lists the failed and timed-out
specs in the job summary and as `::error` annotations on the check run, so a log GitHub cut off still
says which spec failed. `scripts/release/watch-ci.mjs` prints those annotations under each failed
check. A layer whose bun died before finishing (a spec that failed to load, a crash, a hang until
the job timeout), or that had no test to run, writes no file; the summary says so by name. Where the job kept that layer's log
(the unit and component suites on macOS and Windows), it also names the last file started (or says that none was), how many
files never ran and which tests had failed; bun prints no list of the files it has not reached. A hang inside one test is named by
bun's own per-test timeout (the `--timeout` in each package's `test` script, or bun's 5 s default);
leave those alone, some are long on purpose. Not covered: the SDK (its script chains several
`bun test` runs), the example `node --test` runs, and the `bun test` steps of
`connection-integration-tests.yml`.

**The server shards are balanced by time.** `bun test --shard=N/M --timings=…` places files by the
per-file durations in `packages/server/tests/shard-timings.json`; a file it does not list (a new
spec) still runs, placed without a weight. Test counts say nothing about the balance: a shard of
many quick tests holds more of them. Each Linux server job uploads what it measured as a
`shard-timings-<suite>` artifact. When the shards drift apart, download those artifacts from a
green run and merge them into the file:

```bash
gh run download <run-id> -p 'shard-timings-*' -D /tmp/timings
jq -s '{version: 1, files: (map(.files) | add | to_entries | sort_by(.key) | from_entries)}' \
  /tmp/timings/*/shard-timings.json > packages/server/tests/shard-timings.json
```

Raise a shard count (the matrix and the `/M` in the same job) when a group's slowest shard passes
about ten minutes of tests; the build in front of it is about two more.

### Flake quarantine

A test flakes when it fails and then passes on a rerun of the same commit. The sequence:

1. **Sighting.** Rerun the failed jobs only, once, and record the flake:
   `bun scripts/ci/flake.mjs sighting <run-url> --spec <path> --test <name> --error-file <file>`.
2. **Issue.** The script opens the test's `ci:flake` issue (`ci:flake: <spec> — <test>`), or finds
   the open one, and adds the sighting as a comment. Only sightings posted by the maintainer or an
   allowlisted agent account count, and the run link must be one of this repository's Actions
   runs. The issue carries `agent-ok` from creation when the first sighting's run, read from
   GitHub, is a push or a dispatch on `main` or a release branch of this repository, or a
   scheduled run on `main`, and the named job (or an attempt of the run) failed; a later sighting never adds it
   ([Issues, labels and states](../../docs/release-process.md#issues-labels-and-states)). The
   daily triage agent picks up every open
   `ci:flake` issue before other work, reproduces it with a stress run and hands it to the patch
   agent with priority ([patch-triage](../../.claude/skills/patch-triage/SKILL.md)). Most flakes
   are fixed here, overnight.
3. **Second sighting.** A second sighting of the same test within 7 days labels the issue `bug`
   and opens a PR adding the spec file to
   [`packages/server/tests/quarantine.json`](../../packages/server/tests/quarantine.json): one
   entry per file, with its `issues` (each `{issue, test}`), owner `patch-agent`, `quarantinedAt`
   and an `expiresAt` 7 days out. A second flaky test in a listed file adds its issue to the
   entry, with the expiry unchanged. A security test is never quarantined: the script comments
   that it stays blocking and is fixed first, and the list refuses such an entry. A spec is a
   security test ([`scripts/ci/flake-security.mjs`](../../scripts/ci/flake-security.mjs)) when it
   is under `SECURITY_TEST_PATHS`, lies under or is named for a `SECURITY_PATHS` entry, or its
   path holds one of `SECURITY_KEYWORDS` (`authoriz`, `given`, `secret` and the rest; describe
   names are not read). A spec that directly imports a security-path module other than the
   `HUB_MODULES` (`errors.ts`, `logger.ts` and the like) can be quarantined only with a comment
   reading `Security-review: approved` from a security reviewer on the quarantine PR, which says
   so; the `Release` check (`scripts/ci/quarantine-review.mjs`) refuses the PR until then, and
   again in the merge queue. A comment does not rerun the check, and there is deliberately no
   `issue_comment` trigger, which would run privileged on the default branch: after approving, the
   approver reruns the failed check with `gh run rerun <run id> --failed`, the command its failure
   message prints. Until agent identities land (#2933), agents and the maintainer share one
   account, so the code cannot tell who approved: only the maintainer's own session posts
   `Security-review: approved`, as with maintainer approval comments, never an agent.
4. **Quarantine plus the overnight fix.** The fix PR follows red first (the spec flaking at its base
   under a stress run, passing every run at its head) and runs
   `bun scripts/ci/flake.mjs release <issue>`, which takes the issue off the entry in the fix's own
   commit. The entry goes only once every issue on the file has closed.
5. **Expiry.** From `expiresAt` on, the required runs stop skipping the spec, so it blocks again,
   and the drift tier (`scripts/ci/quarantine-drift.spec.ts`) fails naming the issues until the
   entry is removed. Quarantine is the backstop, not the plan.

A quarantined spec still runs and reports, but no longer fails required CI. The server unit,
component and integration jobs, on Linux and on macOS and Windows, pass the list to `bun test` as
`--path-ignore-patterns` (`scripts/ci/quarantine.mjs ignore-args`). The `Linux: quarantined tests
(not required)` job runs just the listed files; a test failure there is a warning annotation and
a line in its job summary. The job is `continue-on-error` and not among the `Platform:
(ubuntu-latest)` gate's needs, so even a hang or a setup failure leaves the required checks and
the workflow run's conclusion green. A quarantined file is not measured into
`shard-timings.json` while it is out; it balances by default when it comes back. A malformed list (a missing file, a path that is not
normalised or does not match the tree's case exactly, no issues, no owner, an expiry more than 7
days out, a security test) fails the required jobs instead, so a typo can neither skip the wrong tests nor quietly run none.

Quarantine is per file, because `bun test` selects files, not tests: `--test-name-pattern` only
includes, and the required runs splice the list in unquoted. Each of the entry's `issues` names
its flaky test for the fix. It covers the server suites only. A file leaves quarantine in the
PR that fixes the flake, which closes the issue; a fix shows as the quarantine job passing on that
PR.

The Postgres-gated server specs (`PUBLISHER_TEST_POSTGRES_URL` and the rest) skip in these jobs and
run against real services in `connection-integration-tests.yml`. That workflow runs as parallel
jobs, each with its own services and setup and a 15-minute limit (25 for the Postgres-gated
integration job), because one job kept hitting its limit
on slow runners: the connection and warehouse specs (Postgres, MySQL, Trino, BigQuery), the admin
catalog specs, the Postgres-gated materialization, component and integration specs, and the
conformance fixture's extract variant, each on a Postgres of its own. A final `Connection Integration
Tests` job passes only when all of them passed (or all were skipped, on a fork PR). Every gated spec
runs in exactly one job, except that the `Postgres store` job runs the crash matrix, and the version and
run route specs, again with the server's store in Postgres (`store.backend=postgres`); a new Postgres-gated spec goes in the job whose step it
fits, and a part that again nears 15 minutes is split the same way. The `Postgres store` job names
its specs one by one: add a new version or run route spec to its list, or it runs on `publisher.db` only.

**A red scheduled or `main` run opens an issue.** `red-run-issue.yml` runs on `workflow_run` when a
watched workflow's run completes: every workflow with a schedule, and `build`. For a run on this
repository's `main`, from its schedule or a push, `scripts/ci/red-run-issue.mjs` opens or updates
one issue per workflow (`CI: <workflow file> is red on main`, labelled `ci:red-run` and `triage`,
found by that title and label) naming the failing jobs, the first red run of the streak, how many in
a row and the last green run, and closes it with a comment when the workflow's newest counted run is
green. A later red run reopens the newest closed issue with that title and label, so a flaky
workflow keeps one issue. It reads the workflow's run history (one page of 100 `main` runs) rather than trusting the
run that woke it, so runs that finish out of order cannot close an issue a newer red opened. A
`failure`, `timed_out` or `startup_failure` is red; a cancelled or skipped run says nothing. A run
that fails at startup (an invalid workflow file, an event an Actions policy blocks) has no job and
shows no check, and does not fire `workflow_run` (`red-run-issue.mjs` cites the run that showed it), and most workflows that fail
that way are unwatched or run on a pull request event. So the workflow's second job,
`startup_failures`, runs after `report` whenever a watched run completes on `main`
(`red-run-issue.mjs --startup-failures`). It reads this repository's own runs only, never a fork's,
per workflow and event: any pair with a `startup_failure` in the last seven days, on any branch, or
with its startup issue open, is read, and one whose last 3 completed runs on that event all failed
at startup gets one issue, `CI: <workflow file> fails at startup on <event>` (same labels; the body
holds the file path and links, no run-supplied text), closed once its newest run on that event
starts, or closed as not planned once the file on `main` no longer runs on that event (comments
aside), since a retired trigger never runs again to close it. A sweep opens at most 5 and logs the rest. A broken workflow it reports cannot
stop it, since it runs from this trigger. Pull request runs and release-branch runs
are left to their PR and the branch watcher. `workflow_run` runs with main's token, which is safe because it checks out only
`main`'s own tree and reads the run's fields as data. `red-run-issue.spec.ts` covers each decision
and fails when a scheduled workflow is missing from the watched list.

**Workflow files are linted.** `actionlint.yml` runs [actionlint](https://github.com/rhysd/actionlint),
pinned by version and tarball SHA-256, with the runner's shellcheck, on every pull request that
changes `.github/workflows/**`, and in the merge queue. A shellcheck finding it accepts gets a
`# shellcheck disable=<code>` on the line before it, with the reason, never a file-wide ignore. It
is not a required check.

**Community pull requests are labelled in two steps.** GitHub blocks `pull_request_target` in public
repositories by default (from 2026-12-02), so `pull-request-opened.yml` runs on `pull_request`
into `main` (opened, reopened, and pushed to, since a pull request with a merge conflict gets no run
until the push that resolves it) with no permissions and does nothing, and `label-community.yml` runs
on its `workflow_run`, looks the pull request into `main` up by head, and labels it from the pull
request's own record, once: a pull request already labelled gets no second review request.
A fork's first-time contributor's run waits for approval, and the label with it.

A release does not re-run the suites: it releases a commit already on `main`, whose PR passed them,
and `stage-npm` builds and checks the packages from that commit (Publishing, below).

`app-playwright.yml` runs the browser suite on every PR, whatever its base (a PR stacked on another
PR's branch included), against a server where every package outside the authoring environments is a
published version. The model viewer's specs get a pass of their own, against a server started
with `PUBLISHER_MODEL_PAGE=viewer` (`EXPECT_MODEL_PAGE=viewer`),
because the suite's server shows the default model page, the Explorer.

The suite runs in three shards, `Playwright shard (1/3..3/3)`. Each shard is on its own runner with
its own Publisher, and runs on one worker inside the shard, because specs share server state. The
spec files each shard runs are listed in `packages/app/tests/playwright/shards.json`, balanced by
measured per-file durations. Shard 2 carries the least and also runs the model viewer pass.
`shards.mjs check` runs first in every shard. It fails the shard when a spec is in no group, is in
two, or a group names a file that is gone, so **a new spec must be added to `shards.json`**.
A gate job, `Playwright (packages/app)`, needs every shard and fails unless all of them passed. It is the
**only** required check for the suite, under the name the single job had before the split, so
regrouping never touches branch protection. Do not make the shards required, and do not give one
that name. Chromium's headless shell is cached under `PLAYWRIGHT_BROWSERS_PATH`, keyed on the
`@playwright/test` version. Credible's image has Chromium's system packages, so apt runs there only
if the browser is missing a library. GitHub's image does not have them all, so it takes `--with-deps`.

**Not every publish workflow is purely a publish workflow, so a red check on a PR that touches one
package can come from its own file rather than from `build.yml`.** Know which job:

- `skills-npm.yml`'s `check_pack` runs on PRs and on pushes to `main` that touch `skills/**`,
  `packages/skills/**`, `packages/server/src/service/skills/skill_files.ts`,
  `packages/server/src/compare_text.ts` (both loaded by path by the skills build), or the
  workflow file. It only builds and tests the package; publishing is `release.yml`'s (see
  _Publishing_).
- `release-check.yml` (`Release`) runs on every PR and queue entry; see _Publishing_.

`hammer-nightly.yml` runs the hammer scenario suite (`hammer/README.md`) against a real server,
a throwaway Postgres in the runner's Docker and a local DuckLake, nightly and on
`workflow_dispatch`. It is not a pull-request check and nothing depends on it. It runs as one
job and uploads its logs as an artifact.

`upgrade-test.yml` runs `hammer/upgrade/run.ts`: the latest released server builds a fixture
package's materializations, then the commit's build must serve them unchanged from the same server
root and data, and then the released server, started again on what the commit's build wrote, must
still read it (on a release branch, skipped below a plan's `Rollback floor:`,
`hammer/lib/rollback_floor.ts`; on `main`, always).
`release-gates.yml` calls it as a release gate (see _Publishing_). It also runs on a push to a
minor's release branch (`release/<x.y>`, with `--target x.y.0`, marking nothing), and by hand on
`workflow_dispatch`, from npm's `latest` or a given release.

`nightly.yml` holds the nightly checks of issue #1897 other than the hammer and the upgrade test, on a
schedule (06:41 UTC) and `workflow_dispatch`. Its `mixed-version` job runs
`hammer/mixed-version/run.ts`, the rolling-deploy direction: `main`'s build writes a manifest and the
latest released server, bound to it, must serve every stored table from it (its in-process
counterpart, a frozen copy of the release's manifest loader, runs on every pull request in
`test:component`). None of `upgrade-test.yml`, `nightly.yml` and `hammer-nightly.yml` holds a
secret or is a pull-request check. Each job writes its job summary from a JSON report (`hammer-report.json`, `upgrade-report.json`,
`mixed-version-report.json`) that is uploaded with the logs (the hammer's on every run, the others'
when they fail); post a result from that report, never from raw logs.

`store-migrations.yml` is a pull-request check, run only when a pull request changes
`packages/server/src/storage/**`, the store fixtures or tests, `hammer/store/**`, `hammer/upgrade/**`
or `hammer/lib/**` (and on `workflow_dispatch`, with an optional release). Its `upgrade` job runs
`hammer/upgrade/run.ts`, as the upgrade gate does, against the pull request's build; its `downgrade` job runs
`hammer/store/downgrade.ts`: the pull request's build writes a store, the latest released server must
start on it without re-initializing and serve the same, and the pull request's build then reopens it
without applying a migration. Each release below the rollback floor must refuse the store. Both run on a
`publisher.db` and a Postgres store, with a secrets key set. Its `hammer` job runs the `store-migrations` hammer scenarios against the pull
request's build, with the store in `publisher.db` and again in Postgres: a server stopped, its store read and edited, moved to another mount path and started on other
ports, refused and repaired. Together they are the release-to-release half of `docs/migrations.md`;
the in-process half (every migration against every release's schema, three released stores upgraded by
a second process) runs on every pull request in `test:unit` and `test:integration`.

`main-thread-regression.yml` is the main-thread regression check
(`packages/server/tests/perf/main-thread/README.md`): a storm-lite A/B of two server builds on
one runner, added after Publisher 0.13.1 pinned the worker's main thread
(https://github.com/ms2data/service/issues/7795). On a PR that touches `packages/server/**`
or `bun.lock` it compares the PR's head with its merge base; as a gate in `release-gates.yml` it
compares a commit on `main` with the anchor release in `anchor.json`, and the gate marks that commit
with the result. It holds no secret but stays on GitHub-hosted
`ubuntu-latest`, where its absolute budgets were calibrated, and it is **not a required check yet**: its flake rate on PRs decides
that. It path-filters, which is only safe because it is not required (see below).

`load-test.yml` runs the fleet load test (`docs/load-test.md`): any of its scenarios (`tenants`, `scale`,
`churn`, `duckdb`, `storage`), or the old-versus-new comparison. A throwaway Postgres holds the catalog, so
it can count catalog statements per request, and the managed database of the `duckdb` scenario's extract. It runs by hand (`workflow_dispatch`) or from `nightly.yml`
(`workflow_call`). It holds no secret and runs only on Credible's on-demand runners.

`nightly.yml` is the one nightly suite (#1897). On its schedule only `mixed-version` runs today. Its
other jobs are hooks, each off on the schedule until its repository variable is `'true'`:
`load-test` (`NIGHTLY_LOAD_TEST`, the load test's regression profile, #2903), `soak`
(`NIGHTLY_SOAK`, an hour of churn after an hour's baseline), `hammer` (`NIGHTLY_HAMMER`, which calls `hammer-nightly.yml`; set
it only with that file's own cron removed), `upgrade` (`NIGHTLY_UPGRADE`, which calls
`upgrade-test.yml`), `goldens` (`NIGHTLY_GOLDENS`, the characterization goldens, which skip unless `PUBLISHER_TEST_NIGHTLY=true` once #2919 lands) and `released-smoke` (`NIGHTLY_RELEASED_SMOKE`, a placeholder until it is
written). A dispatch can run any of them. Turning one on is setting its variable, with no change to
the file.

Two workflows hold real warehouse credentials, and each should be treated as such when edited:
`connection-integration-tests.yml` (the full connection matrix) and `warehouse-conformance.yml`
(materialization conformance on BigQuery and Snowflake: nightly, on demand, and on a same-repo PR
carrying the `warehouse-conformance` label). The second uploads an artifact from a public repository,
so it names the `warehouse-conformance` environments for its secrets (main only, or a reviewer's
approval for a labelled PR), uploads only the spec's scrubbed report, and fails the job rather than
upload a file holding any piece of either key, the Snowflake account, or the BigQuery key's project
or account. Both environments exist with those rules. The BigQuery key,
`WAREHOUSE_CONFORMANCE_BQ_KEY` (a service account used by this workflow alone), is held only in
them. The `SNOW_CI_*` secrets are still read from outside them, so the environments protect the
Snowflake key only once those are moved in.

Every workflow a pull request triggers shares one `concurrency:` rule: runs for a PR are grouped by
its number and a new push cancels the one in flight. A push to `main` is grouped by its ref in the
workflows that run on it and mark nothing (see _Runner load_), so a newer push cancels the older
one; every other event (`workflow_run`, schedule, dispatch, the queue) is grouped by its own run id,
so it is never cancelled or replaced. `app-playwright.yml` keeps a draft's runs apart from a
ready PR's, so marking a draft ready does not cancel the draft run on the same commit, and
`cross-platform-nightly.yml` runs only its labelling job on a PR, so a new push cancels it freely. `push:` triggers are `main` only (and `train/**` for `build.yml`), so a PR branch runs
once, through `pull_request`. Path filters are not used on `build.yml` or `app-playwright.yml`:
their jobs are required status checks on `main`, and a filtered-out workflow leaves a required check
pending forever.

**A test gate lets the suites skip while their required checks still pass.** Both workflows start
with a `Test gate` job: a checkout with full history, then the local action `.github/actions/test-gate`
(`scripts/ci/test-gate.mjs`), which outputs `skip` and a one-line `reason`. It skips for two reasons:

- **A documentation-only change**, on a pull request or in the queue (`scripts/ci/docs-only.mjs`):
  every file is a Markdown file at the top level or under `docs/`, `changelog/`, `.changeset/` or
  `.github/`, added or modified. `.coderabbit.yaml` and `.coderabbit/` run the suites, which check
  them (`scripts/coderabbit-config.spec.ts`). A deleted or renamed doc, Markdown
  under `skills/`, `packages/` or `examples/`, and the docs a spec reads (`CHECKED_DOCS`: the root
  `README.md` and five under `docs/`) all run the suites. `scripts/ci/checked-docs.spec.ts` fails
  when a spec reads a top-level or `docs/` Markdown file that `CHECKED_DOCS` leaves out. The diff is from the pull request's base
  (the merge's first parent, as the `Release` check reads it) or the queue's `base_sha`. In the
  queue that base is `main` or, when entries are queued ahead, the entry ahead, so the diff holds
  only this entry's changes. The skip relies on the queue's ALLGREEN grouping (the `main-2`
  ruleset), under which every entry ahead passes its own run; revisit it before any move to
  HEADGREEN.
- **In the merge queue only, a run the pull request already did.** A `pull_request` run tests the
  head merged with its base as it was then, which is the head's own tree only when that merge added
  nothing. The run records it: its `Test gate` job runs a step, "Tested the head's own tree", only
  when the merge's tree is the head's (`HEAD^{tree}` equals `HEAD^2^{tree}`). The queue reuses this
  workflow's newest `pull_request` run at the queued head when three things hold: the queue commit's
  tree is the head's tree, that step succeeded, and every job the workflow names succeeded in the
  run's latest attempt. Then the run tested exactly the content being queued. A head that never had
  a base commit X, tested together with X, is not reused even after X is reverted on `main`. The run
  and its jobs and steps are read through the Actions API (`actions: read`), not from check runs by
  name, which any token with `checks: write` could post. Each workflow names only jobs that test:
  `build.yml` the Linux groups, `Typecheck`, `Lint and check formatting`, `dlt child contract`, `Docker smoke test`,
  `npx test` and `bun-direct test` (in a run that tested, those two are `runtime_test`), and
  `app-playwright.yml` the shards. The two gates, `Platform: (ubuntu-latest)` and
  `Playwright (packages/app)`, also pass on the skip path, so they prove nothing for reuse.

When it skips:

- `Typecheck`, `Lint and check formatting`, `dlt child contract` and `Docker smoke test` are skipped by their `if:`, which
  a required check counts as passed.
- `npx test` and `bun-direct test` come from `runtime_test_skipped`, which passes without running.
  A matrix job skipped by `if:` reports its name unexpanded (`${{ matrix.runtime }} test`), which
  would leave the required `npx test` pending, so `runtime_test` is skipped and this job takes the
  names.
- `cross-platform-tests.yml` takes `skip_tests: true`: the Linux groups skip and
  `Platform: (ubuntu-latest)` passes. The Playwright shards skip and `Playwright (packages/app)`
  passes.
- `Release` and `DCO` are untouched: they run on every change.

**A draft pull request runs a quick tier.** While `github.event.pull_request.draft` is true, only
`Test gate`, `Docs checks`, `Typecheck`, `Lint and check formatting` and the five server unit shards
test; `Release`, `DCO` and the Trivy source scans run as always. Every other test job is skipped by
its `if:`: `npx test` and `bun-direct test` come from `runtime_test_skipped`, `cross-platform-tests.yml`
takes `unit_only: true` (its gate then requires only the unit shards), and the Playwright gate passes
without shards. The connection, image-scan, store-migration and skills-npm jobs skip too. Each of these
workflows lists `ready_for_review` in its `pull_request` types, so marking the PR ready starts the full
run on the same head; its check runs replace the draft run's. The queue never reuses a draft run because
named jobs a draft skips (`Docker smoke test`, `dlt child contract`, the Linux groups, the Playwright
shards) are not `success` there, so keep such a job in each `checks:` list. `Lint and check formatting`
also runs the drift tier (`bun run test:drift`, the specs that cross-check the whole codebase), so a
draft catches a stale code map, ratchet or generated reference. A `cross-platform` label runs
nothing on a PR's push, draft or ready: macOS and Windows run once, at merge. A heavy new `pull_request` workflow follows the same pattern.

One step of `npx test`, the dlt-sync lifecycle against this build, is scoped by the gate job's `dlt_live`
output: it runs when the diff reaches `skills/dlt-sync/` or the admin load, connection read and `sqlQuery`
code it drives (the pattern is in `test_gate`), and on a push or a diff the gate cannot read. A `paths:` filter
would leave the required `npx test` pending instead. `Setup uv` sits directly before it, after the DuckDB CLI
install, which skips whenever uv is on PATH: earlier, uv would stop the pinned CLI being installed on a hosted runner.

Two more slow steps are scoped the same way, by the gate job's `slow_steps` step: "Run skills Python
tests" in `Lint and check formatting` (about 12 minutes; output `skills_python`) and "History model
through Publisher" in `npx test` (about 15 minutes; output `history`). The skills Python tests run when
the diff reaches `skills/`, `examples/`, `manifests/`, `docs/dlt-child-protocol.yaml`, the root
`package.json`, or the server files they cross-check (`src/constants.ts`, `src/settings/registry/`,
`src/service/package_sources/`, `src/service/ingest/`, `src/retrieval/`, `src/logs-package/`). The
history model runs when it reaches `skills/`, anything under `packages/server/` but its specs and
`tests/`, `bun.lock`, a `package.json`, or `scripts/duckdb-version.js`. Both also run when `build.yml`
or `.github/actions/setup-workspace/` changes, on every push, and on a diff the step cannot read. A
skipped step leaves its job, and so the required check, passing. `scripts/ci/slow-steps.spec.ts` runs
the step over file lists, and fails when a skills Python test names a repository path the pattern
misses.

The action runs `test-gate.mjs` and `docs-only.mjs` as the target branch has them: the merge's first
parent on a pull request, and `main` itself (`origin/<base_ref>`) in the queue, never an entry queued
ahead. So neither a pull request nor an entry ahead can edit the gate to skip tests: an edit takes
effect once it merges, and a target branch without the gate runs everything. The action file and the workflows come from the change, like every workflow edit, so
they rest on review.

Every gated job uses `!cancelled() && needs.test_gate.outputs.skip != 'true'`, so a failed gate leaves
`skip` empty and everything runs, as does anything the script cannot resolve (no pull request number,
an unfetchable head, no run of the workflow at the head, a job missing or not green): it fails
closed. A push to `main` always runs
everything. Another workflow behind a required check reuses the gate the same way, naming the jobs
that test in the action's `checks` input. A new required check needs the same treatment, and
a new spec that reads a top-level or `docs/` Markdown file adds it to `CHECKED_DOCS`
(`checked-docs.spec.ts` fails until it does).

The merge queue runs the required checks again on the queue's own commit, `main` with the PRs
queued ahead and the PR itself, before it merges. So every workflow behind a required check
(`build.yml`, `app-playwright.yml`) also triggers on `merge_group:`, and a new required check
needs that trigger too, or the queue waits on it until it times out. A queue run is grouped by
its run id, like a push to `main`, so it is never cancelled by a PR push.

A queue run that loses a runner fails its required gate, and the queue drops the PR at once, so
`rerun-preempted.yml` leaves a `merge_group` run alone: there is no group left to retest. The
author queues the PR again. On the donated runners preemption is routine, so expect this.

`DCO` is a GitHub App that reads a PR's commits and reports nothing on the queue's commit;
`merge-queue-dco.yml` reports `DCO` there instead, passing only when the queued PR's own `DCO`
check passed. For the queue to count it, the required `DCO` check's source must be any, not the
DCO App. That has a cost: the queue runs workflows from its own commit, which carries the queued
PR's changes, so a PR that edits `merge-queue-dco.yml`, or adds any job named `DCO`, can pass the
gate for itself. Review of workflow edits is then what guards sign-off, so an edit under
`.github/workflows/` should need a maintainer's approval (a CODEOWNERS entry with code-owner review
required).

### Runner load

Three rules keep the runners for the newest work, and `scripts/ci/runner-load.spec.ts` holds each
of them:

- **A superseded run on `main` is cancelled.** `build.yml`, `connection-integration-tests.yml`,
  `image-scan.yml`, `security-scan.yml` and `skills-npm.yml` group a push to `main` by its ref with
  `cancel-in-progress`, so when `main` moves, the older commit's suites stop (or never start) and the
  newer commit, which holds everything the older one did, is tested. A red `main` is therefore found
  at the newest commit, not at each one: bisect when two merges landed close together. None of these
  posts a release mark, so a patch's ledger-named commit (its `gates-on-main` step) loses no
  evidence: the three marks come from `release-gates.yml` alone, which runs only when dispatched on a
  release candidate and never cancels a started run (a ledger names a commit only once its gates
  passed), and the workflows it calls never cancel outside a pull request. `release.yml`'s release chain never
  cancels either. A train branch's `build.yml` runs still debounce without cancelling, since
  `train.mjs checkpoint` needs a finished run on the tip. `rerun-preempted.yml` reruns a push run only
  while it is its workflow's newest push run on the branch, since a rerun joins main's group and would
  cancel the newer commit's run.
- **A documentation-only change skips the suites, and every required check still reports.** The
  test gate (below) decides it for `build.yml` and `app-playwright.yml`, which carry every required
  check but `DCO`; `Release`, `DCO`, `Docs checks` and the Trivy source scans still run. The spec
  checks that both workflows trigger on every pull request and queue entry with no path filter, and
  that each required check comes from a job that is skipped by its `if:` (which counts as passed) or
  runs on the skip path, a matrix job having a stand-in of the same name. `image-scan.yml`, not
  required, skips the same documentation with `paths-ignore`, since its scan reads only the image's
  packages. The other heavy workflows (`connection-integration-tests.yml`, `store-migrations.yml`,
  `main-thread-regression.yml`, `skills-npm.yml`) already run only on the paths they test. Markdown
  under `skills/` is not documentation here: the skills bundle ships it.
- **A draft runs the quick tier** (below). The spec lists every workflow a pull request triggers as
  one whose suites wait for `ready_for_review` (each of its jobs but the quick tier, gates and
  stand-ins guards on `github.event.pull_request.draft`) or one that runs on a draft as on a ready PR
  (the `Release` check, the Trivy source scans, `cross-platform-nightly.yml`, whose only PR job
  labels, and the label-driven `warehouse-conformance` suite), so a new heavy workflow has to choose.
  A draft that needs the full run is marked ready; macOS and Windows run on a flagged PR's reviewed
  head, or by `gh workflow run cross-platform-nightly.yml --ref <branch>`.

These rules serve throughput, not only cost: agents run independent work in parallel and start a
step when its inputs are ready, and use the scarce runners once, at a reviewed head
([Throughput](../../docs/release-process.md#throughput-keep-work-moving)).

### Pinned driver resolutions

Some root `resolutions` in `package.json` hold a database driver below what its Malloy connector's
range admits, because a newer release broke a connection the integration jobs make. Each has a
reason and a condition that retires it:

- **`mysql2` at `3.25.0`.** `@malloydata/db-mysql` declares `^3.24.6`, and `3.26.0` (2026-11-30)
  makes retrieving the server's RSA public key without TLS opt-in (`allowPublicKeyRetrieval`, off
  by default). A MySQL 8 user on `caching_sha2_password` over a plain connection then cannot sign
  in, which fails `MySQL conformance` in `connection-integration-tests.yml`. Neither
  `@malloydata/db-mysql` nor Publisher's MySQL connection config passes `allowPublicKeyRetrieval`
  or `ssl` through today. Retire the pin when one of them does (Malloy's connector forwarding the
  option, or Publisher exposing it on a MySQL connection), and move to the newest release then.

### Credible's donated runners

Credible runs self-hosted Ubuntu 24.04 x64 runners for the `malloydata` organization (4 vCPU / 16 GB,
Docker, one job at a time per machine, machines reused between jobs), which do not count against
GitHub's 20-concurrent-job limit. A job
opts in with:

```yaml
runs-on: ${{ vars.CREDIBLE_RUNNERS == 'true' && 'credible-ubuntu-24.04' || 'ubuntu-latest' }}
timeout-minutes: 30
```

The organization variable `CREDIBLE_RUNNERS` is the kill switch: set it to `false` and every such job
goes back to GitHub's runners with no PR. On them: `build.yml`'s jobs, every Linux job of
`cross-platform-tests.yml` (seven test jobs and the gate per PR), `app-playwright.yml`, the Trivy jobs in `security-scan.yml` and
`image-scan.yml` (amd64 build only), `skills-npm.yml`'s tarball check,
`hammer-nightly.yml`, and every job of `connection-integration-tests.yml` except `connections`, which
reads secrets. `load-test.yml` runs only there, on the on-demand label with no fallback, since it holds
a machine for hours.
`docker_smoke_test` reads a registry layer cache there and writes it only from
`main`, through the `layer-cache-writer` identity bound to `main`'s OIDC subject.

**Keep off them:** any job that uses a repository or organization secret, holds `id-token: write`
for anything but the layer cache, publishes, or runs on `pull_request_target` (the runners refuse
those); and macOS, Windows, and arm64 jobs. Publishing jobs, which stay on GitHub's runners, restore no
Actions cache (setup-bun's `no-cache: true`): any `main` job, here or on GitHub's runners, can write
`main`'s cache entries. Every job moved there needs a `timeout-minutes`. `credible-ubuntu-24.04` is spot
(a reclaimed job fails "The operation was canceled." and a rerun covers it);
`credible-ubuntu-24.04-ondemand` is the label for a job that must not be interrupted. Package
installs go through pull-through caches whose credentials last an hour from job start. Jobs there
restore no Bun install cache: its steps run only where `runner.environment == 'github-hosted'`, since on
Credible's runners that cache downloads through the farm's NAT while `bun install` reads the npm mirror
inside GCP.

**Every `bun install` runs through `scripts/ci-install-with-retry.sh`**, in the composite action and
in each workflow that installs on its own. The npm mirror intermittently answers a tarball GET with
401 or 403 well inside that hour (one was seen 35 seconds after the job-started hook set it up), and
with about seven installing jobs per PR, one such answer failed a PR or `main` often. The script
re-runs the same command, unchanged, up to three attempts (15 s, then 45 s apart), against the same
registry: it adds no fallback registry and touches no runner configuration, so a retried install
resolves exactly what the first would have, which is why the publishing jobs use it too. A retry that
rescues a job leaves a `Package install retried` warning annotation on the run, so a mirror that is
getting worse stays visible instead of being absorbed; report a run of those to the runners' owners.
A new install step should use the script too.

## Publishing

`RELEASING.md` at the repository root describes the process; this section covers what the workflow
files do and the rules that bite. Everything that publishes is in `release.yml`, driven by the
scripts in `scripts/release/`, whose specs run on every PR (`bun run test:scripts`, in `build.yml`).

| Packages                                        | Registry   | Version                                                                     | Tag                                              |
| ----------------------------------------------- | ---------- | --------------------------------------------------------------------------- | ------------------------------------------------ |
| `@malloy-publisher/sdk`, `app`, `server`, `cli` | npm        | One version                                                                 | `v0.19.4`                                        |
| `@malloy-publisher/skills`                      | npm        | Its own line, bumped when a merge changes it                                | `@malloy-publisher/skills@0.2.3`                 |
| `@malloy-publisher/create-malloy-package`       | npm        | Its own line, bumped with every Publisher release, since it pins the server | `@malloy-publisher/create-malloy-package@0.0.85` |
| `ms2data/malloy-publisher`                      | Docker Hub | The Publisher version                                                       | —                                                |

A release is tags on a commit. Every `package.json` in the repository reads `0.0.0-dev`; a build
writes the versions it publishes with `scripts/set-version.mjs`, every package's (published or not,
since a dependency range names the dependency's version), and `build-packages.sh` pins the
scaffolder to the server's. A line's last release is its newest tag, and its next release counts the
first-parent commits from the merge base of that tag and the commit being released
(`scripts/release/git.mjs`). Tags made before this process sit on commits beside `main`, which is why
it is the merge base and not the tag.

### The workflows

- **`release-check.yml`** is the `Release` check, on `pull_request` and `merge_group`, with no secret.
  `scripts/release/check.mjs` holds the rules: a breaking change carries a changeset; a `minor`
  changeset needs a breaking title; and changesets parse and name real packages. A title it cannot
  read only warns, since the release lists it under Other changes, as a patch.
- **`release-gates.yml`** runs the gates: `cross-platform` calls `cross-platform-tests.yml` (Windows),
  `main-thread` calls `main-thread-regression.yml`, and `upgrade` calls
  `upgrade-test.yml`, from npm's `latest`. It runs only on `workflow_dispatch`, on a release
  candidate, never on a push or a schedule (docs/process-decisions.md, 2026-12-21): a patch's
  candidate (`gh workflow run release-gates.yml --ref main -f commit=<sha>`), a minor's
  release-branch tip (`--ref release/<minor>`), and the landing merge commit
  (`--ref main -f commit=<merge sha>`). `reuse` resolves the commit to test: the `commit` input, a full sha that
  must be on the ref's history (`git merge-base --is-ancestor`, or the run fails and nothing is
  marked), else `github.sha`. The one commit off `main` it takes is an older line's that an entry in
  `docs/process-decisions/older-lines/` on `main` names (`older-line.mjs gate`); its upgrade gate
  starts from that line's last release, and its platform gate runs without the flake quarantine and
  the test report, which that tree does not have. `release.yml` releases it on the same entry. Each gate checks that commit out (the called workflows' `ref` input)
  and runs it under the gate workflows of the ref's head, and **`mark`** marks that commit
  `publisher/cross-platform`, `publisher/main-thread` and `publisher/upgrade` with the result. The
  run's name, `Release gates on <sha>`, names the commit it tested, and its `concurrency` group
  (`release-gates-<ref>-<sha>`, `cancel-in-progress: false`) is that commit's, so two dispatches of
  one commit run one after the other (the second reuses the first) and dispatches of different
  commits do not displace each other. Its **`macs`** job starts **`release-macs.yml`**, the Mac tests of the
  same commit, as a run of their own, once per commit and not when the platform gate is reused. Nothing waits for it, and
  failing to start it fails neither the job nor the run. `release-macs.yml` takes only a full sha on its ref's history,
  by the gates' own check. `mark` names each Mac job that has not passed in the platform mark
  (`unavailable-macs.mjs`; [the rule](../../docs/release-process.md#mac-failures-that-do-not-hold-a-release)). A
  cancelled gate leaves no mark, and so does a gate whose
  every job that did not pass, beside the roll-up over them, was cancelled because GitHub found no
  runner for it ("The job was not acquired by Runner of type hosted"): none of them ran a test. A job
  cancelled any other way (a timeout, a person, `concurrency`), or one that failed, marks the gate
  failed. **`rerun-preempted.yml`** reruns a run whose every job that did not pass lost its runner,
  up to twice (one shortage on 2026-12-15 outlasted the first rerun), and only while no other gate
  run of the same commit (by run name) on the branch is queued or running. The rerun's `mark` then
  marks the commit. A run with any other failure or cancellation in it is never rerun. When a run
  on `main` ends, **`preview`** rewrites the "Next release" issue from `main`'s head. It is
  `continue-on-error` and outside `release.yml`'s `release-preview` group, so neither its failure
  nor a cancellation reads as the gates'. The hourly catch-up (`release-gates-catchup.yml`), which
  dispatched the gates on a `main` head a skipped push had left untested, is retired with the push
  trigger: no commit is gated unless someone names it. So `main` gets no macOS, Windows,
  main-thread or upgrade run between candidates; a break that merges is found at the next
  candidate, and a flagged patch PR runs macOS and Windows before merge (#2939).
  Off `main`, `commit` must be the ref's head: the run's check runs land on that head, and a
  landing reads them there. A gate `reuse` skipped still gets its roll-up check run
  (`Gate (Windows) / Platform: (Windows)` and the like) posted on the commit by
  `mark`, with the reused run's link, off `main` only, so a tip with an earlier run's tree does not
  leave a landing waiting.

  **`reuse`** then looks for an earlier run to reuse (`scripts/release/gate-reuse.mjs find`): it
  lists the completed runs of this workflow from the last 14 days (one page of 100, at most 5
  records read) that tested a commit with this commit's git tree (the commit in the run's name, or
  its head commit for a run from before the name carried one). It reads only runs of `main` or a
  release branch (`release/<x.y>`), a cheap first filter, whose head commit is in the tested
  commit's history (`git merge-base --is-ancestor`): the branch a run reports is whatever its
  dispatcher named (a tag called `release/9.9`, a new `release/*` branch), and only history the
  tested commit holds ran reviewed code. A landing's tip is a parent of its merge commit. For each such run it hashes `release-gates.yml`, every local workflow it calls, and the code
  that writes and reads the record (`RECORD_CODE`: `gate-reuse.mjs`, `github.mjs`, `statuses.mjs`, `unavailable-macs.mjs`) at
  the run's head commit, from git, never from the run's record, and skips the run unless that hash
  and the record's both equal the hash of this run's own checkout (a head commit the clone cannot
  read skips it too). Then it reads each one's `gate-marks` artifact and, for each context, picks
  the newest success whose record names the same tree. A gate job whose context it found is skipped (each gate job `needs: reuse` and tests its own
  context in `if`; `gate-reuse.spec.ts` holds that to `GATES`), and `mark` marks the commit from the
  reused run: success, the reused run's link, and "(reused: same tree)" after its description.
  `publisher/upgrade` also depends on npm's `latest`, which a release moves, so it is reused only
  when its description names that baseline ("success from 0.27.3") and it equals
  `@malloy-publisher/server`'s `latest` now, and the downgrade ran and passed (`; downgrade passed`;
  a release branch's run under a rollback floor skips it, and `main` always runs it); a description
  with no baseline is never reused. Any
  lookup error reuses nothing and every gate runs. Equal trees and gate workflows hashed here mean the
  earlier run tested these files with this code, so its record is as trustworthy as a run here
  would be. Every run's `mark` records what it decided (`gate-reuse.mjs record`, the `gate-marks`
  artifact, kept 14 days); only a run on `main` posts statuses. On another branch `mark` runs
  without the `ci-evidence` environment (its `environment` is empty off `main`) and skips the App
  token, so a dispatch on a release branch is gated and recorded, and the run on the landing's
  merge commit reuses it, since the merge has the tip's tree after a last sync of `main`
  (docs/release-process.md, section 3; `merge-when-green.mjs` refuses the landing until the tip
  carries the three gates' roll-ups, `GATE_CHECKS`). The retired merge train's `train/<v>` worked
  the same way.

- **`release.yml`** routes each event to its jobs (`route`):

  | Event                                  | Jobs                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
  | -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
  | push to `main`                         | `push-comment` (the status comment on every PR in the push: queued, or ships nothing), `preview` (the "Next release" issue)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
  | `workflow_dispatch` with `task=canary` | `canary-plan`; then `canary-build` (no key), `canary-npm` (publishes, installs nothing) and `canary-image` (`docker-image.yml`); then `canary-image-tag` (moves the image's `canary` only when `canary-npm` gave npm's `canary` the same version), `canary-comment` and `mark-canary` (`publisher/canary`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
  | `workflow_dispatch`                    | `release` (`plan`, then `deprecation-gate`, then `stage-npm`, `stage-docker` and `stage-draft`, then `tag`, then `publish-npm`, `publish-docker`, `github-release` and `mark-release`, from the marks `release-gates.yml` left; nothing runs it on a schedule; with `skip_gates`, a repository admin releases `main`'s newest commit without its gate marks, and the notes say so; with `version`, a repository admin numbers the Publisher line by hand, checked by `overrideProblems` and recorded in the plan, the job summary and the tags' record; with `commit`, a repository admin releases that commit instead of the newest marked one, which `chooseCandidate` refuses unless it is on `main`'s first-parent line since the last release and carries every gate mark), `canary`, `abandon` (delete an unfinished release of which nothing shipped, so the next release moves past it), or `set-latest` (point the latest names at a finished release, and hold releases when that moves them back) |

The release chain, in three phases: stage (nothing public), commit (the tags), publish (only what
was staged).

- **`plan`** stops if the "Next release" issue carries `hold-release`, and fails if it cannot tell
  (the check runs under pipefail and takes only `true` or `false`). Otherwise
  `release-candidate.mjs` reconciles what the last run left, then plans. A tag is finished only when
  its commit carries the `publisher/release` success mark naming it, which only `mark-release`
  posts (`record.mjs`, `finishedTags`); a GitHub Release published by hand does not count. Marks are
  read per line only down to its newest finished release, since every older tag counts as finished,
  so the reads do not grow with the number of releases. A tag with a record that did not finish and
  has no release left was abandoned, unless part of it is on npm: then its release was deleted by
  hand, nothing can resume it, and the plan fails until a person finishes it. A draft
  release whose tag does not exist is a staging that never reached its tag, and is deleted. A
  release, draft or published, whose tag carries a record and is not finished is resumed, trusting the draft only as far as the tag's
  record (`record.mjs`): every tag it lists that exists must carry the record, on one commit on
  `main`, and each tarball downloaded from the release must match its recorded integrity. The commit, tags and image
  digest come from the record alone; nothing is staged again. Only drafts the release App created
  count, and drafts are addressed by id (`draft.mjs`), never by tag name. Otherwise it takes the newest of `main`'s last 200
  first-parent commits since the newest release tag whose gate marks are all successes (or the one commit a dispatch's `commit` names), and plans it
  with `next-release.mjs`, counting the notes from the last finished release (so an abandoned
  version's changes are listed) and the version past the newest tag. A dispatch's `version` replaces
  the Publisher line's computed version once `overrideProblems` passes it (an admin, plain `X.Y.Z`,
  above npm `latest` and every Publisher tag, claimed by no tag, GitHub Release or npm version); the
  plan's `override` and the `computed_version` output carry both versions, and `tag` writes them
  into the record (`override <computed> <chosen>`). A resumed release keeps its record's version,
  and a `version` that differs from it fails the plan. Under `hold-release` a dispatch with `version`
  fails, where any other release run stops green. A `version` that an entry in
  `docs/process-decisions/older-lines/` on `main` names is that older line's, and `older-line.mjs`
  decides instead: an admin, the entry's commit named by hand, the head of a protected
  `release/<line>`, the line's next patch and all three marks. It releases the Publisher packages
  alone, under the dist-tag `release-<line>`, and `latest` moves nowhere. Only a token that can write
  contents sees drafts, so this job holds the release App's token; it installs nothing.
- **`deprecation-gate`** runs before both stage jobs, which need it: it checks out the planned
  commit and runs `PUBLISHER_RELEASE_VERSION=<version> bun test
./packages/server/src/deprecations/expiry.spec.ts`, which fails while a register entry is at or past
  its `removeIn`. A failure stages no package and no image; the fix is the removal or a dated slip
  (`docs/deprecations.md`). A resume skips it with the stage jobs, and a release with no Publisher
  version passes it. It installs nothing and holds no key.
- **`stage-npm`** checks out the planned commit, writes every package's version and the notes,
  builds and checks the packages (`build-packages.sh`, with the scaffolder's smoke test), and packs
  them (`pack-npm.mjs`). It holds no key at all.
- **`stage-docker`** calls `docker-image.yml` with a `stage-<version>` staging tag and no other
  tags: it builds, pushes, signs and verifies the image, and returns the signed digest. With
  `update_description` (off for an older line) it then copies the commit's `README.md` to the `ms2data/malloy-publisher`
  page on Docker Hub, with a one-line description naming Credible, so the page is written with the
  image and says what that commit's README says. A canary leaves the page alone; a failed write
  leaves the image as it is.
- **`stage-draft`** creates the draft GitHub Release with the tarballs, the plan and the notes as
  assets, and outputs its id.
- **`tag`** reads the commit's gate marks again before a fresh release tags; a resumed release is
  tagged already, so a later gate re-run cannot hold it. A fresh release creates its tags,
  annotated with the record (`record.mjs tag`): the commit, each staged tarball's integrity and the
  signed image's digest, the first tag first. A tag that already exists with the same record is
  fine; any other fails the job. A resumed release's tags must already carry the record, on the
  commit the plan resumes, and any tag the record lists that a failed run did not create is created
  from the record (`record.mjs tag --from-tag`). Everything that can fail because of the commit has run by now.
- **`publish-npm`** publishes the staged tarballs (`publish-npm.mjs`). It installs nothing.
- **`publish-docker`** runs only after `publish-npm` succeeds, so a release whose npm publish fails
  moves no Docker tag. It verifies the staged digest again and points the version tag, and the floating
  ones `forward.mjs` allows, at it (`tag-image.sh`).
- **`github-release`** checks the draft's files against the record (a tarball must match its
  recorded integrity; anything the release did not stage is removed) and publishes the draft, by its
  id, at the record's tag and commit, whatever the draft says. It then adds the released line to each
  PR's comment and rewrites the "Next release" issue, both best-effort, so neither keeps the release
  from being marked finished.
- **`mark-release`** marks the commit `publisher/npm` and `publisher/docker` for the steps that
  finished, and `publisher/release` success, or failure with the run's link when the release is
  tagged but not finished.

The release keeps `plan.json` and `notes.md` beside its tarballs: a run that resumes it reads them
from there, and a published release is immutable (the repository's release setting), so none of its
files can be removed afterwards. Publishing a resumed release that is already published is a no-op.

The whole chain runs in one workflow-level `concurrency` group (`release-chain`), so
a second dispatched release, an `abandon` or a `set-latest` waits for the one running instead of
racing it. The release has no schedule: a repository admin dispatches it, by commit for a patch
(docs/release-process.md, "The patch flow"), and nothing in the chain assumes a cadence. Canaries
and pushes are outside the group, and so are `main`'s gates, which run in `release-gates.yml`. `plan` relies on the group: it alone reads and changes the drafts and tags.

**A job that installs dependencies holds no key.** `canary-build` and `stage-npm` run `bun install`
and the build, and only produce files: no App token, and no `id-token`, so no dependency can publish
or move a dist-tag. `canary-npm` and `publish-npm` publish those files and install nothing; the PR comments, tags,
GitHub Release and marks are written by jobs that check out the scripts and run nothing else. Each
App token is minted with only the permissions its job needs (`permission-*` inputs of
`create-github-app-token`).

### Marks

A mark is a commit status the CI evidence App posts. `statuses.mjs` reads only that App's (a
status's `creator`, `EVIDENCE_BOT` in `release.yml`), newest per context: anyone with write access
can post a status under any name, and a workflow on any branch can post one with `GITHUB_TOKEN`.
Marks are posted from jobs of their own (`release-gates.yml`'s `mark`, `mark-canary`, `mark-release`) in the
`ci-evidence` environment, which hold no other key. Reading them needs no key: `plan` and `tag` read
them with `GITHUB_TOKEN`.

The gates' `mark` judges a gate by its jobs, not by the called workflow's result: a called workflow
whose jobs were skipped still reports success, so `publisher/cross-platform` is a
success only when the `Platform: (Windows)` job ran and passed. A gate whose every job that did not pass, beside the roll-up, was cancelled because GitHub found
no runner for it gets no mark rather than a failure: the commit was not tested, and the rerun marks
it. Any other cancellation marks the gate failed.

A gate `reuse` found (see `release-gates.yml` above) is marked from the earlier run of the same tree:
its target URL is that run, so a mark's link says which run tested the files.

| Context                    | Posted by           | Means                                                                                                                                                                                                                                                                      |
| -------------------------- | ------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `publisher/cross-platform` | `release-gates.yml` | The Windows suite passed (or failed) on this commit; its description names each Mac job that had not passed                                                                                                                                                                |
| `publisher/main-thread`    | `release-gates.yml` | The main-thread check passed (or failed) on this commit                                                                                                                                                                                                                    |
| `publisher/upgrade`        | `release-gates.yml` | The upgrade test, from npm's `latest` to this commit, passed (or failed); its description names that baseline (`success from 0.27.3`), since the result holds only for it; `reuse` reads it, and reuses an upgrade result only when that baseline is npm's `latest` of now |
| `publisher/canary`         | `mark-canary`       | This commit's npm canary published, and its version                                                                                                                                                                                                                        |
| `publisher/npm`            | `mark-release`      | This commit was published to npm, and its tags                                                                                                                                                                                                                             |
| `publisher/docker`         | `mark-release`      | This commit's release image was pushed                                                                                                                                                                                                                                     |
| `publisher/release`        | `mark-release`      | This commit is the release named, with its GitHub Release                                                                                                                                                                                                                  |

No branch ruleset requires a mark, so a gate never holds up a merge.

### Secrets and identities

- **The release App** (`vars.RELEASE_APP_CLIENT_ID`, `secrets.RELEASE_APP_PRIVATE_KEY`, in the
  `release` environment) writes the tags, the GitHub Releases and the release-status comments. It
  needs Contents, Pull requests and Workflows, read and write. Only `stage-draft` and `tag` ask for
  Workflows: GitHub refuses an App a draft release or a tag ref at a commit whose `.github/workflows/`
  differ from `main`'s without it, and the commit a release takes is often behind `main`.
- **The CI evidence App** (`vars.CI_EVIDENCE_CLIENT_ID`, `secrets.CI_EVIDENCE_PRIVATE_KEY`, in the
  `ci-evidence` environment) posts the marks. It needs Commit statuses, read and write, and nothing
  else. Both Apps are installed on this repository only.
- **The `release` environment** holds the release App's key and `DOCKERHUB_TOKEN`
  (`docker-image.yml`'s jobs run in it; their Docker Hub description step needs the token's
  Read, Write, Delete scope); **`ci-evidence`** holds the CI evidence App's key. Both
  admit only `main`, so no other branch's copy of a workflow can read them, and no other branch can
  post a mark that counts.
- The "Next release" issue is written with `GITHUB_TOKEN`, which reads the gate runs (`actions: read`) and
  marks (`statuses: read`) it shows.
- **npm is trusted publishing.** There is no npm token.

### Rules that bite (not guessable from the YAML)

- **Trusted publishers match the top-level workflow file.** npm matches the workflow a run started
  from, not a reusable workflow it calls ([npm's docs](https://docs.npmjs.com/trusted-publishers)),
  and the environment the entry names. Every package's entry names `release.yml` and the `release`
  environment, which only `main` can enter, so a job that publishes or moves a dist-tag must run in
  it. Renaming or splitting `release.yml` stops every publish until each package has an entry for
  the new name. A package can hold up to 10 entries, so one can be added before the old one is
  removed. A new entry expires unless it publishes within 2 days.
- **OIDC auto-enables provenance, which requires `repository.url`** in each published
  `package.json`. A package without it fails with a `422 ... provenance` error.
- **Publish steps need scripts enabled.** `prepack` copies `skills/` into the skills package and
  builds the scaffolder's `dist/` from the `src/scaffold.ts` that `pin-scaffolder.mjs` just pinned. A
  publish with scripts off ships a package with its contents missing and exits 0.
- **A dist-tag moves on a publish, or by `set-latest`.** A publish sets its `--tag`. Trusted
  publishing also authenticates `npm dist-tag` from npm 11.21.0, for an entry with "Allow npm
  dist-tag" on, so the `set-latest` task moves `latest` back without a token. Its job installs npm
  11.21.3, since the runner's own npm may be older.
- **A floating name only moves forward,** except when `set-latest` moves it, on purpose. Canary runs do not wait for one another, and a release can
  be re-run after a newer one, so `publish-npm.mjs --forward-only` reads where the dist-tag points
  right before publishing, and publishes an older version under the `build` dist-tag instead. Two
  runs racing through that check can leave `canary` one prerelease behind until the next one is built. The
  Docker `latest` and `0.N` tags and GitHub's latest release follow `forward.mjs`: only a version
  newer than every `v` tag moves them. The image's `canary` follows npm's: `canary-image-tag` moves it
  only when `canary-npm` gave npm's `canary` the image's version, which `publish-npm.mjs` reports as
  `tagged`. It does not read npm back: the registry can lag a publish by several minutes.
- **The tag exists before npm has the version.** The published server fetches its bundled examples
  at its own tag, so `tag` runs before `publish-npm`. That is why staging comes first: once the tag
  claims a version, only the registries and GitHub can fail the release.
- **npm is asked about contents, not only versions.** `publish-npm.mjs` skips a version npm already
  has when npm's integrity for it matches the staged tarball, which finishes a release whose publish
  npm took though the run saw it fail. Different contents fail the run: a person decides.
- **A release's push to a tag starts nothing.** Tags are created through the API by the App, and
  `release.yml` has no tag trigger, so tagging never starts a second run.
- **A GitHub Release is found by listing, not by tag.** The skills and scaffolder tags contain a
  `/`, and drafts cannot be looked up by tag, so `release-candidate.mjs` lists every release.

### Docker image signing

`docker-image.yml`'s `merge` job pushes the manifest list under a staging tag (`stage-<version>` for
a release, `stage-canary` for a canary), signs it with cosign, keyless, and verifies the signature.
Only then does any other tag name it: the caller's `tags` (a canary's exact version), then
`canary-image-tag` (`canary`), or for a release the `publish-docker` job after the release is
tagged. `tag-image.sh` reads each tag back and fails if it
names any other digest. Things that are not obvious from the YAML:

- **The digest comes from `imagetools create --metadata-file`, not from a tag.** A signature binds to
  one digest; resolving `:latest` or the version tag afterwards would sign whatever the tag points at
  by then.
- **The certificate names `docker-image.yml`, not `release.yml`.** Fulcio's subject for GitHub
  Actions is `job_workflow_ref`, the reusable workflow, so the identity a consumer verifies is
  `https://github.com/malloydata/publisher/.github/workflows/docker-image.yml@refs/heads/main`.
  Renaming or moving `docker-image.yml` changes that identity and breaks every consumer pinned to
  it; treat the filename as a public contract.
- **`id-token: write` has to be granted twice.** The `merge` job requests it, and `release.yml`'s
  `stage-docker` and `canary-image` jobs must grant it, since a called workflow cannot hold more
  than its caller grants. Dropping it from a caller fails that job before any step starts.
- **One signature covers the attestations.** The manifest list references each platform image and
  its BuildKit SBOM and provenance attestation manifests by digest, so signing the list binds all of
  them. The attestations themselves are not separately signed.
- **A signing failure leaves only the staging tag.** The staging tag names unsigned bytes; no
  version or floating tag does, and a release has not tagged anything yet. The next release run
  stages again. A Sigstore outage (Fulcio or Rekor) shows up here the same way.
- **The verify retries "no signatures found", and only that.** Docker Hub can take a moment to
  serve a signature it just accepted (0.15.0 and 0.16.0 both failed verify two seconds after the
  push, and passed on a re-run), so the verify step retries that one error with backoff, 6 attempts
  over about 2.5 minutes, logging each retry. Any other error, an identity or issuer mismatch
  included, fails at once, and the step never re-signs: a second `cosign sign` adds a second
  signature rather than repairing the first.
- **The ref in the identity is the branch that published.** `release.yml` publishes only from
  `main`, so a release image carries `@refs/heads/main`, and `verify-image.sh` accepts exactly that
  identity. A signature proves who built an image, not which release it is, so every check also
  names the exact digest: from `stage-docker` in the same run, or from the tag's record on a resume.

### Adding a published package

Publish the first version by hand: npm will not accept a trusted-publisher entry until the package
exists. Then add the `repository` field, register its trusted publisher naming `release.yml` and
the `release` environment with "Allow npm dist-tag" on, and publish through it within 2 days or the
entry expires. Set its `version` to `0.0.0-dev`, add it to `RELEASED_PACKAGES`, `DIRS` and `LINES`
in `scripts/release/paths.mjs` (and its path rule there), and to `build-packages.sh`. A new line
with no tag counts from npm's `latest` until its first release.

### Recovering a failed release

Re-run the failed jobs of the run. Every step skips what is already done: a version already on npm, a
version whose image is already on Docker Hub, a tag already on the commit, a release already made. A run nobody re-runs is finished by the next release run, which finds the tag
without its GitHub Release. Never cut a new version or create a tag by hand to work around a failure.

- **npm says a version is missing right after a publish.** Registry reads can lag a publish by
  minutes in either direction. `publish-npm.mjs` asks npm whether each version exists before
  publishing it, so a re-run is safe whatever the registry said.
- **No commit passes the gates.** `plan` ends with nothing to release and says so. The gate runs'
  marks link their runs; fix the cause on `main`, and the next gate run marks the fixed commit.
- **`publish` fails on a tag naming another commit.** Two runs planned the same version from
  different commits, and the other one tagged first. Nothing was published by this run; the next
  run counts from the tag the other made.

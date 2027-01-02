<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The release process: plan, release branch, patch

This page holds the rules in force, and nothing else. Why a rule exists, and what it replaced, is in [the
decision log](process-decisions.md). How a script works is in the comment at its top.
[RELEASING.md](../RELEASING.md) covers the release machinery: PR titles, changesets, the release gates, the
`hold-release` label and recovering a failed run. [CONTRIBUTING.md](../CONTRIBUTING.md) covers contributions
from outside the team. The skills in `.claude/skills/` are the agents' briefs. Each rule is stated in one of
these files, and the others link to it.

1. **Plan.** The maintainer says go to a one-page brief. Then the engineer writes the plan, which gets three
   design reviews and an agent's dry run.
2. **Build.** PRs merge into the minor's release branch, `release/<major>.<minor>`, each after an independent
   agent review and its own full test runs.
3. **Release.** One human review of the whole minor, then the branch lands on `main` as one merge commit and
   is published.
4. **Roll out** through the downstream stages, then **close out**. A serious problem found later ships as [a
   patch](#4-patch-releases).

People review in three places: the plan and the design docs, the landing of a minor, and the few things [the
maintainer is asked about](#what-the-agent-decides-and-what-it-asks).

**What a PR needs to merge.** All of it is read at the head being merged, and a push voids every marker and
approval.

| PR | Needs | Merged as |
| --- | --- | --- |
| Ours, into `main` | The required checks; the independent review's marker; on a [security path](#security-paths), the security review's marker, unless the maintainer approved that head; the maintainer's approval when it is [asked about](#what-the-agent-decides-and-what-it-asks) | a squash |
| Anyone else's, into `main` | The required checks; the code owner's approval when a changed file is in [`.github/CODEOWNERS`](../.github/CODEOWNERS) | a squash |
| Ours, into a release branch | `DCO`; [the full runs](#the-full-runs), unless it is documentation only; the independent reviewer's marker with [the tier](#review-depth) and the checks; on a security path, the security review's marker; the maintainer's approval when it is asked about; a branch that is [not red](#the-branch-watcher), unless the PR is labelled `branch-fix` | a squash |
| Anyone else's, into a release branch | The same, and always the maintainer's approval | a squash |
| A sync of `main`, `sync/<minor>-<sha10>` | `DCO` and the full runs; a review only of what differs from a clean merge. A red branch does not hold a clean one | a merge commit |
| A release branch into `main`, the landing | [Section 3](#3-release) | a merge commit |

- **`node scripts/release/merge-when-green.mjs <pr>...` is the only way an agent merges a PR,** into `main` or
  a release branch. `merge-group.mjs` lands [a group](#groups-tested-once) through it. No agent runs
  `gh pr merge` by hand. `--dry-run` prints the decisions only.
- **Markers** are `<!-- review: pass @<sha> ... -->` and `<!-- security-review: pass @<sha> -->`, with the
  full 40-character sha. The newest one that names the head decides, and anything that is not exactly a pass
  is a fail. Their forms, and whose comments count, are in `scripts/release/markers.mjs`.
- **Only the maintainer's main session posts a marker or an approval.** The reviewer puts its block in its
  report. No other agent and no App posts one, and changing that is one reviewed decision that changes these
  docs and the script together.
- **An approval** is a review on the commit, or a comment whose first line is exactly
  `Maintainer review (YYYY-MM-DD): approved at head <the full 40-character sha>`. An edited or hidden comment
  never counts: post a new one. The main session writes it, with the sha, after the maintainer's yes.
- **Watchers share one poller:** run one `pr-poller.mjs` per machine, and start each watcher with
  `merge-when-green.mjs --poller`.

## Issues, labels and states

Work comes from an issue, and an agent reports back on it. Nothing is worked from a chat thread or a private
list.

**Labels** follow one scheme, in [.github/labels.yml](../.github/labels.yml): a source, a type, one priority,
an area, and the working labels. `bun scripts/sync-labels.ts --apply` syncs them. An issue filed through a
form starts with its type and `triage`.

| State | Meaning | Who moves it on |
| --- | --- | --- |
| New | Filed, unread | The triage agent |
| Triaged | Labelled, deduplicated, reproduced or marked `needs-info` | The triage agent routes it; a person for security or a product decision |
| Ready for agent | Reproduced, routed, labelled `agent-ok` | The fix agent claims it |
| In fix | One PR open, with the failing test first | The reviewer, then whoever may merge it |
| In release | Merged to `main` or a release branch; a row in a release ledger | The release coordinator |
| Rolling out | The release carrying it is moving through the downstream stages | The rollout agent |
| Verified | Its rollout check passed in production | The rollout agent closes it and tells the reporter |
| Closed | Done, declined, duplicate or stale | |

A fix goes to `main`, a patch or the next minor ([section 4](#4-patch-releases)). **A security problem leaves
this flow:** a person handles it privately, as [SECURITY.md](../SECURITY.md) describes, never on a release
branch.

**`agent-ok` lets an agent fix an issue.** The bar: the cause is known or can be reproduced; the fix passes
the [patch gates](#limits), whether or not a patch is cut; and it changes no API, annotation, stored state,
dependency, lockfile, workflow, or build and publish configuration. It is set when the issue is created:

- An agent sets it on an issue that comes from the agents' own work and meets the bar. An issue that passes on
  an outside report is an outside issue.
- A maintainer sets it when filing their own. The box on the bug form is a note, and applies no label.
- The `ci:flake` and `ci:red-run` scripts set it, only for a failed run of this repository's own `main`, or
  for a flake also of its release branches. A `ci:red-run` issue never gets it for a workflow that fails at
  startup, or for the security and image scans (`scripts/ci/flake.mjs`, `scripts/ci/red-run-issue.mjs`).
- **On every outside issue a person sets it.** The daily triage proposes it.

The fix still needs its review and markers. A fix that must touch a dependency, a lockfile, a workflow, or
build and publish configuration goes to a person.

## 1. Plan the release

A plan is good when agents have few questions left. It is written only to [an approved
brief](#the-brief-and-the-simplification-review).

It is `docs/plans/<minor>-plan.md`, a PR from [the template](plans/TEMPLATE-plan.md), and one plan covers
Publisher and its downstream consumer. The consumer's own plans are in `docs/plans/` of its repository. It is
public: no deployment cells, customers or metric values. It merges on the maintainer's review, and so does a
later edit that changes what it promises ([Plan edits](#what-the-agent-decides-and-what-it-asks)).

- **One row per PR,** in part 4. A row becomes one ledger step, one tracking issue and one agent brief.
- **A PR changes at most about 5,000 lines.** A row is also split when it is likely over 100 files, or crosses
  more than one domain directory of [server-structure.md](design/server-structure.md#2-target-tree). A larger
  change is several rows: the new code beside the old, a small row that switches it on, and one or more that
  delete the old code. The switch never ships.
- **"People do":** the plan starts with a table of every step only the maintainer can take, when, and what the
  agents wait on. Typical ones are approvals of annotation, API and security-path rows, the protected
  conformance deployment, a DCO override, repository settings, the landing and `skip_gates`. An agent that
  finds another adds it, after kickoff in a reviewed plan edit.

**A fixed date and a small scope**
([decision](process-decisions/accepted/2026-12-25-a-minor-keeps-its-date-and-closes-its-scope.md)). A minor
holds its breaking changes, one big theme, and small API additions while its scope is open. The theme is its
only large change. An engine upgrade is a theme, and gets its own release.

- **The plan sets a target date.** When something is late, it moves to the next minor, not the date. Late
  means not landed when the scope closes. Moving a whole late row needs no new yes, unless a landed row
  depends on it or it holds a security fix. The move is logged under the plan's Decisions and is on [the
  status page](#throughput-keep-work-moving). A plan has no effort estimates, and its caps default to
  [Costs](#costs).
- **The scope closes three days before that date.** Then a blocker goes in as a fix PR with no plan row, and
  nobody is asked about the scope. Anything else needs the maintainer's yes, and the request says how much
  time it costs. The rest of [the asked list](#what-the-agent-decides-and-what-it-asks) still holds.
- **Before the maintainer is asked about a release's scope, the upgrade is run, not read**
  ([decision](process-decisions/accepted/2027-01-02-six-rules-after-the-0-33-0-releases.md)), before or after
  the scope closes. An agent starts the release's code as it stands on a store the previous release wrote, and
  once more for each database a package depends on, with that database away. It writes down what users see and
  have to do. The request quotes that and names the commits. Before any of the release's code exists, it runs
  on `main`.
- **A blocker is new in this release:** wrong data, an access hole, a crash, or a package that stops loading
  without a note in the upgrade guide.
- **Older serious problems go to a later patch.** A rare case with a known limit in the guide goes along in
  one, and never causes one alone. Everything else goes to the next minor.

**How features ship.** A feature that changes no surface the [patch gates](#limits) check merges when it is
ready and ships with the next release. One that adds or changes the API (an endpoint, a wire field, an MCP
tool, a setting or its default, an error code, a reason value or a message text), a store migration or a
deprecation waits for the next minor's plan, as a row.

**Malloy stays current** ([decision](process-decisions/accepted/2026-12-25-malloy-is-updated-every-week.md),
[how](development.md#upgrading-malloy)).

- **Every week the newest Malloy is tried:** the full tests run, and the models it compiles from the same
  files are compared. A pass opens a PR, a failure an issue with the reason. The release's agent does it by
  hand.
- **Until a release saves compiled models,** an update with the same output merges when ready. Changed output,
  or a break for users, goes into the next minor.
- **From that release on,** every update raises the saved models' format number and goes into the next minor.
  An urgent fix for wrong data or an access hole follows the [patch rules](#4-patch-releases), and raises the
  number too.
- **Every minor starts on the newest Malloy,** as its plan's first row, and never updates it after the scope
  closes. An update that also moves DuckDB is an engine upgrade.
- **Never more than a month behind,** counted from the release date of the oldest version not yet taken,
  without an issue saying why.

### The brief and the simplification review

1. **Brief.** The engineer opens [the template](plans/BRIEF-TEMPLATE.md) as `docs/plans/<minor>-brief.md`, one
   page: the problem and who has it, what ships (a line per future row), what is out, the breaking changes,
   the "People do" steps, at most five open questions with a recommendation each, and what would reopen it.
2. **Simplification review.** A fresh agent reads the brief first, and proposes cuts and merges in one comment
   on the PR: each row that can drop, fold into another, or ship from `main` when ready, with the reason. It
   does not edit the brief.
3. **The maintainer's go.** The maintainer decides each proposal, one at a time. The author writes each
   answer, dated and in their words, under Decisions. The brief PR merges on the maintainer's review, and that
   merge is the go.
4. **The plan PR** comes only then. A row the brief does not list goes back to the maintainer as a brief edit.

**Only ready items go into the plan**
([decision](process-decisions/accepted/2026-12-23-only-ready-items-go-into-a-plan.md)): the design is settled
and nothing blocks it when the plan merges. Waiting for another row of the plan is an order, not a block. An
unmade decision is a block. The rest are listed under "Not ready yet" in the next minor's brief, each with
what it waits for. The maintainer can add one that becomes ready early.

### The design docs and the three design reviews

A plan is read against [architecture.md](architecture.md), [publisher-v1.md](publisher-v1.md),
[server-structure.md](design/server-structure.md), [server-domain.md](design/server-domain.md) and the API
spec. Where it disagrees with one, it carries the edit to that doc, or a decision to accept the gap (part
2.1). Every plan gets three design reviews before kickoff:

| Review | The reviewer asks | Passes when |
| --- | --- | --- |
| API | What does each new or changed endpoint, wire field, reason value and error produce? Is it public? What can a consumer one version older still do? Read against the spec and [consumer-contract.md](consumer-contract.md) | Every endpoint is placed by its resource, spec-first; every wire change has a Consumers row; the maintainer signed the list once |
| Architecture | Which component owns each new responsibility? What new call, dependency, background loop or stored state appears? What happens when each dependency is down, and when the two sides are one deploy apart? | No responsibility has two owners; every new dependency has a failure mode and a rollback; no boundary is crossed |
| Domain model | Which concepts does the change add or alter? Where is each fact held, and is it held once? What are the lifecycle states and who moves them? | Every concept has one type and one owner; no fact is stored twice or inferred from another system's state |

`design-drafter` drafts a section for each. A reviewing engineer other than the maintainer first writes five
lines: the resources, their owners, the invariants, and what must not change. When the maintainer is the only
reviewer, the drafter takes them from the rows and the code, and lists its assumptions in part 2.2. Part 2.3
is the release's one list of API changes, and the maintainer signs it once, on the plan PR.

### Review before kickoff

1. **Engineer review.** A second engineer marks the rubric on the plan PR, the design reviews included. The
   maintainer may review their own plan alone.
2. **Agent dry run.** A fresh agent (`plan-dry-run`) reads the plan and the code it touches, and lists every
   question it would have to ask. Each is answered in the plan, or added to Decisions with a default and the
   rows it blocks.
3. **Decisions, in one digest** a day on the plan PR, starting `<!-- plan-digest -->` and never one at a time
   in chat: numbered, with options, a recommendation and the rows each blocks, those that block the most
   first. The answers go into the plan the same day.
4. **Kickoff.** The plan PR merges once, at kickoff, on the maintainer's review, never earlier as a draft. A
   small PR adds `docs/upgrading/<minor>/GUIDE.md`, the upgrade guide's fixed text.
5. **Generate the run.** The coordinator runs `plan-check.mjs docs/plans/<minor>-plan.md --generate`, reads
   it, and runs it again with `--apply --ledger-dir <a worktree of release-state/<v>>`. That writes the ledger
   and opens an issue per row.

**Kickoff is per row, not per plan.** A row may start when its Feature, Design and Reservations cells are
filled and [its dependencies are met](#throughput-keep-work-moving). It may merge into the release branch when
its Consumers, Rollout and Monitoring cells are filled too: `plan-check.mjs <plan> --row <order> --stage land`
exits 0. `none` fills a cell; `TBD` does not. A row that lacks one is a `blocked` ledger step until a reviewed
plan edit fills it and step 5 is run again.

## 2. Build: the release branch

The release branch is cut from `main` at kickoff, and lands on `main` once, at release. `main` stays
releasable as a patch the whole time. PRs merge into the branch one at a time, or [as a
group](#groups-tested-once).

1. **Draft the PRs** against the release branch. A design-doc PR merges first when there is one. A PR is
   stacked on another only when it needs that code. No test starts by itself on a PR into a release branch, so
   green checks on its page say nothing about the tests.
2. **One independent review** by a fresh agent (`pr-review`), with fixes until no major finding remains, as
   deep as [the diff needs](#review-depth). **The reviewer, never the author, runs the local checks:**
   `review-tier.mjs <base>..<head> --run`, in a scratch worktree of the head it reviewed. It derives the
   checks from the diff and prints the marker. The merge script derives them again, and refuses a list that
   differs. A spec file that ran no test is `skipped`; it does not hold the merge, and the reviewer says what
   covers it. Posting the marker and marking the PR ready (`gh pr ready <pr>`) are one step.
3. **Merge it:** `merge-when-green.mjs --base release/<minor> <pr>`. Afterwards it checks that what landed is
   the tested merge: the pinned head, straight after the tip it read, with the tree of a clean merge. If not,
   it merges nothing more.
   - **A PR may merge behind the branch's tip,** unless the commits it lacks touch a file it touches, a
     lockfile, any `package.json` or a security path. Then it is rebased. Pages under `docs/` that several PRs
     edit are fine when GitHub reports no conflict, unless the page is renamed or is a security path. A sync
     must sit on the tip.
   - Conflicts are resolved on the PR. A PR moved from `main` to a release branch is rebased onto it first,
     and its marker comes after.
4. **Fix later problems the same way:** a new PR into the release branch, with its own review.
5. **Merge `main` in once, at the end,** after the last large PR and before the final test runs, not after
   each patch. If `main` moves again before the landing, the sync and the final runs are repeated.
   `sync-release-branch.mjs <minor>` makes the PR, and it is merged as a merge commit. Its review covers only
   the difference from a clean merge. A fix to a sync goes into the merge commit itself, before the first
   push: with a second commit it is reviewed and squashed like any PR.
6. **Watch the branch** from its cut until it lands ([the branch watcher](#the-branch-watcher)).
7. **Run the heavy tier** after a PR that touches processes, file paths, storage or locks merges, and once at
   release, on the tip that will land. No schedule starts it:
   `gh workflow run release-gates.yml --ref release/<minor>` and
   `gh workflow run hammer-nightly.yml --ref release/<minor>`. The hammer is the scenario suite that runs a
   real Publisher against a throwaway Postgres and a local DuckLake ([hammer/README.md](../hammer/README.md)).
8. **Load test early, on what ships.** The large change gets the main-thread check
   (`main-thread-regression.yml`) and a short load test as soon as it works end to end, at the latest before
   the review of the PR that switches it on. Publisher's own full [load test](load-test.md) first runs when
   half of the plan's rows have merged. The consumer's stays at the last heavy run. Every load test runs on
   the release image, or at least on its exact runtime version. Before the release, that image is built from
   the branch's tip, the way a release builds it. A result names the image, the runtime and its version, the
   number of runs and the machine's state (cores, memory, what else ran), or it does not count.
9. **Measure a restart twice before the scope closes:** the memory a start needs, and the time of a usual
   restart (on the store the same version left, with nothing to build). Once halfway, beside the first full
   load test, and again before [the scope closes](#1-plan-the-release), on the same image rules. The plan
   names the limits (part 13) and has both measurements and the first full load test as steps (part 16). A
   result over its limit is fixed, or the maintainer is asked, at that moment, never at the final check.

**Migration numbers are assigned at merge.** Authors write the next number they see. The merging agent runs
`renumber-migrations.mjs` after each merge into the branch, and with `--base origin/main` after `main` is
merged in. Nothing is pushed to the release branch directly: every commit there is a PR's squash or a sync's
merge. So a renumber is its own reviewed PR, merged before the next PR that adds a migration, or part of the
sync's merge commit, whose difference is then reviewed.

**Where a fix goes.** A patch-sized fix found while building a minor goes to `main` and arrives with the sync,
except in [the days before the minor](#4-patch-releases), when it goes to the release branch. Once the scope
is closed, any other change to shipped code merges to `main` after the minor lands.

**Red first, for a fix.** A `fix:` PR, into any branch, has a "Red first" section in its body: the new or
changed test failing at the base commit, the command and the output. Its reviewer runs that test again,
failing at the base and passing at the head, and records both ([REVIEW.md](../REVIEW.md), item 7).
Documentation, refactors and features with no bug are exempt.

**A public PR for a security fix stays neutral**
([decision](process-decisions/accepted/2026-12-25-a-public-security-fix-stays-neutral.md)). It says what
changes, but not that it is a security fix or how the problem could be used. Nor do its commits, changeset and
comments. "Red first" has a neutral test where one exists. The revealing test and its results stay in the
private advisory, where the reviewers read them. It joins the public tests when the maintainer publishes the
advisory, or in neutral form with the next release. Such a fix merges shortly before its release.

**A fault found during a release and not fixed in it** gets a GitHub issue the same day
([decision](process-decisions/accepted/2026-12-25-a-fault-not-fixed-in-a-release-is-recorded.md)): the
versions, what a user sees, a workaround if there is one, labels, and the milestone that will fix it. One that
can give wrong data is also under "Known problems" in the upgrade guide. A security fault goes only into a
private draft advisory, and until the maintainer publishes it, no issue, guide, PR, plan or ledger describes
it. The request for the landing approval lists them all, the security ones privately, and a release is not
published while one has no record.

**Rollback safety for stored state.** For a change to anything Publisher writes and a later process reads
(`publisher.db`, materialization and extract state, manifests, files under `publisher_data`, stored codes),
the reviewer asks whether the previous release can read what this one writes. When it cannot, the change is
staged across releases as add, move over, remove; the plan states its rollback floor; and the PR says so
([REVIEW.md](../REVIEW.md), item 5).

**Comparing engine versions.** Before a major upgrade of an engine (DuckDB, Malloy or Bun) merges, a few
thousand generated queries run on the old and the new version, over every file format Publisher reads and both
the stored and the live paths. Every difference is fixed, or listed in the upgrade guide, before the merge.
The PR says how many ran, how to run them again, and what became of each difference. The plan names the major
upgrades and their rows (part 8).

### Annotation and API changes

A PR into a release branch that changes the annotation or API surface follows the plan the maintainer approved
([decision](process-decisions/accepted/2026-12-23-code-owner-review-only-for-api-and-annotation-changes.md)).
[`.github/CODEOWNERS`](../.github/CODEOWNERS) lists the files that usually do that. The change counts, not the
file: an engine that is not listed can still change what an annotation accepts.

- **An approved plan** is the plan as merged on `main` with the maintainer's review, with the edits since that
  only record. An edit in the same PR or on the release branch does not count. A patch's plan never counts.
- **The independent reviewer says whether the PR matches it,** naming the row.
- **Outside the plan, a breaking change goes to the maintainer first.** A name, a wording or a small addition
  that changes nothing unless used does not; it is listed with the notable choices.
- **The maintainer reviews all of them with the release,** from the landing report.

<a id="merging-into-a-release-branch-with-administrator-rights"></a>

### The full runs

A PR merges into a release branch only when its own full Linux build and the connection integration tests
passed on the head being merged
([decision](process-decisions/accepted/2027-01-02-six-rules-after-the-0-33-0-releases.md)). Dispatch them on
the PR's branch, as soon as its head is the one under review:

```bash
gh workflow run build.yml --ref <branch>
gh workflow run connection-integration-tests.yml --ref <branch>
```

- **`merge-when-green.mjs` finds the runs** by workflow and commit, since GitHub does not list a dispatched
  run among a PR's checks. The newest dispatched run of each, on exactly the pinned head, decides. It refuses
  a missing, failed, cancelled or other-commit run, and waits for an unfinished one. One dispatched a moment
  ago may not be listed yet, so it looks three times before it calls a run missing (`merge-group.mjs` looks
  once). It starts none and reruns none.
- **Only a documentation-only PR needs none** ([the rule](#runner-load)). A sync, whatever it changes, a
  `branch-fix` and a revert need them. So does a PR that was only rebased.
- **In [a group](#groups-tested-once)** they run once, on the combined version, and count for each of its PRs.
- **A fork's branch cannot be dispatched.** Push its head to a branch here, only after its reviews passed: the
  runs can read this repository's secrets.

The script merges with administrator rights, because a release branch's ruleset refuses a direct merge, and
`main`'s queue would squash a landing. No agent uses those rights any other way: what the script refuses does
not merge.

<a id="batches-of-prs-that-share-files"></a>

### Groups tested once

One to five reviewed PRs may run their checks and [the full runs](#the-full-runs) once, together, and land as
exactly the version that was tested, on any release branch
([decision](process-decisions/accepted/2026-12-26-reviewed-prs-are-tested-and-merged-in-groups.md)). PRs that
share files land this way, and the coordinator plans the groups when the branch opens. Run `merge-group.mjs`
from a checkout of `main`, with the PRs in landing order.

1. **Make the combined version:** `merge-group.mjs --base release/<minor> <pr>...`. It prints the commit, and
   the commands that push it to `group/<its tree>` and dispatch its full runs. Delete that branch once the
   group has landed.
2. **Test it once.** The reviewer checks that commit out in a scratch worktree, builds it
   (`scripts/dev/worktree-bootstrap.sh --build`) and runs the same command with `--run`. The maintainer's main
   session posts the marker it prints on the group's last PR.
3. **Land it:** the same command with `--merge`. It stops unless the tip, the PRs, their heads and order, the
   tree and the checks are what was tested.

- **Each PR keeps its own gates** at its own head: review, security review, approval, `DCO`, a branch that is
  not red. Only the checks and the full runs move. One PR that is not ready holds the whole group. Its own
  marker may leave out `checks:`, but one that names any check names all. A sync is never in a group.
- **PRs of a group may share files,** lockfiles and security paths included, and one may land after a PR it
  would have to be rebased on alone. The tests cover the two together, and no reviewer does. One that lacks an
  older commit of the branch is still rebased first.
- **When more than one of them changes a security path,** the group also needs one security review of the
  combined version, `<!-- security-review: pass @<tree> -->` on its last PR.
- **If it stops in the middle,** what landed is the first PRs of the tested version. Run the same command
  again. If the rest can no longer land as tested, they are a new group on the new tip.
- **Nothing else merges into the branch meanwhile.** A merge that slips in is found right after, not before,
  and the branch's own CI covers it.
- **The release's test runs come first** in the [shared spec
  queue](../.claude/skills/factory-agent-rules/SKILL.md#pushing) while it is merging, and new patch or
  planning work takes no slot from them.

### Review depth

`node scripts/release/review-tier.mjs <base>..<head>` prints the tier and its reasons.

| Tier | The diff | What the PR needs |
| --- | --- | --- |
| low | docs and tests only | the result block of `review-tier.mjs --run` alone, no agent review |
| medium | code | a medium-effort independent review |
| high | a [security path](#security-paths), an annotation or API surface, a guide, a skill, a cache or an index beside that surface, a contract surface the patch gate reads, a migration, a workflow, or a file GitHub shows no diff for | a high-effort independent review and the agent security review |

A deleted test, a new skip, a new lint or TypeScript suppression, or an edited workflow moves a PR up one
tier. The merge script computes the tier again and refuses a marker that claims a lower one. A sync equal to
the clean merge has no tier; any difference is tiered like a PR, and holds on a red branch unless labelled
`branch-fix`.

<a id="a-pr-that-was-only-updated-from-its-base"></a>

**A PR that was only rebased needs its full list of checks again at the new head,** even when `git range-diff`
shows no change. [The rule that lets its specs
stand](process-decisions/accepted/2026-12-23-no-full-retest-after-a-pure-base-update.md) starts when the merge
script supports it; [the entry of
2027-01-02](process-decisions/accepted/2027-01-02-the-release-process-holds-only-current-rules.md) has its
steps.

### Security paths

`SECURITY_PATHS` in [`scripts/release/security-paths.mjs`](../scripts/release/security-paths.mjs) lists the
files that enforce access, keep secrets, or decide what merges and ships, this page included. Three controls
cover them:

- **An agent security review** by a fresh agent ([its brief](../.claude/skills/security-review/SKILL.md)). The
  merge script refuses a PR into a release branch, or a PR of ours into `main`, without its marker at the head
  being merged. Into `main`, the maintainer's approval of that head stands in for it. A marker posted after
  the merge does not repair it.
- **Scans on every merge.** CodeQL and the Trivy scans run on a release branch's pushes, a red one turns the
  branch red, and the landing needs every scan passed on the tip.
- **The release review reads them first,** PR by PR, in the surface report.

A change to the list itself waits for the maintainer.

### What runs where

| Tier | What runs | When |
| --- | --- | --- |
| Quick | Lint, typecheck, unit tests | Each push to a draft PR into `main` |
| PR | Full Linux CI, path-filtered, and the security scans | When a PR into `main` is ready, and each push after |
| Local | Drift, typecheck, lint, targeted specs, by the independent reviewer | Each PR into a release branch, at the head it reviews |
| Full | `build.yml` and `connection-integration-tests.yml`, dispatched | Each PR into a release branch, or its group, at the head it merges at |
| Branch | Full Linux CI, Playwright, scans, path-filtered suites, Windows when the change is [platform-sensitive](#windows-hazards); no Mac | Pushes to a release branch, coalesced: every merge covered, never cancelled |
| Dry run | [The landing report](#3-release) against `main`, advisory | Each push to a release branch |
| Heavy | The release gates (Windows, the main-thread check, the upgrade test), which also start the Mac tests, and the hammer | After a risky PR merges, and at release, by hand |
| Consumer | The consumer's load test and plan-diff against the release branch | At the last heavy run before release |

No automatic run covers warehouse conformance on a release branch
([#2952](https://github.com/malloydata/publisher/issues/2952)). [CONTEXT.md](../.github/workflows/CONTEXT.md)
has the workflows, and `release-branch-ci.spec.ts` holds this table.

### Red runs on `main`

Every red scheduled run, and every red `build` on a push to `main`, opens or updates one `ci:red-run` issue
for its workflow. The triage agent owns it, and the next green run closes it. A release branch's red run
belongs to its watcher, and a PR's to the PR.

### The branch watcher

The branch's push runs test what the merges give together. The coordinator keeps
`node scripts/release/branch-watch.mjs release/<minor> --act --worktree <scratch dir>` running in the
background from the branch's cut until it lands.

- **A red branch holds every merge** except a clean sync and a PR labelled `branch-fix`. So does a
  path-filtered suite that failed or has no verdict within reach, and that one holds a `branch-fix` too: the
  watcher prints the command that clears it.
- **It names the merge that caused the red,** by bisecting when a run covered several. A known flake is rerun
  once first.
- **A fix has 30 minutes from then to land,** as a `branch-fix` PR, reviewed like any other. After that the
  watcher opens a revert, also a `branch-fix` PR, which the agent merges. Both need [the full
  runs](#the-full-runs), which often take longer, so start them when each PR opens: the one that is ready
  first merges. Once a revert has merged and the branch is green, the watcher reopens the original PR.
- **Windows decides, a Mac never does.** A Mac failure is named in the report, and somebody looks at it before
  the final run.
- **A person takes over** when no passing run is within reach, when a revert does not apply cleanly, or when
  the branch is red 3 hours after the earliest suspect merged. Merges stay held.

### Flakes are diagnosed before a rerun

- **Before rerunning a failure it believes is unrelated,** an agent opens or updates a `ci:flake` issue with
  the run link, the failing test and the error excerpt. A second sighting adds its link.
- **Two sightings within 7 days** make it a fix to start at once, owned by the test's owner. Meanwhile the
  spec is quarantined for at most 7 days, never a security test ([the
  rules](../.github/workflows/CONTEXT.md#flake-quarantine)).
- **The exception:** a run that failed while `main` or the branch was red is rerun with a link to the fix,
  with no issue.

### Windows hazards

Linux CI does not see a path or line-ending bug. `scripts/ci/cross-platform-rules.json` decides what is
platform-sensitive.

- **A PR into `main` that matches** runs the macOS and Windows suite once, on its reviewed head, and merges
  only on a pass there. `merge-when-green.mjs` starts it. Adding the `cross-platform` label asks for it too;
  removing the label skips nothing. For Macs that never ran, see
  [below](#mac-failures-that-do-not-hold-a-release). A fork's head is pushed to a branch here first.
- **A push to a release branch that matches** runs the Windows suite.
- **The drift tier** runs `scripts/ci/windows-hazards.mjs`, which flags risky path, line-ending and `/tmp`
  code. A safe hit stays in its `ALLOWED` list with a reason.

### Runner load

Runners are shared, so CI spends them on the newest work ([the
mechanics](../.github/workflows/CONTEXT.md#runner-load)):

- **A superseded run on `main` is cancelled.** A release branch's runs and a started gate run never are.
- **The release gates run on release candidates only,** dispatched by hand, and in the heavy tier of a release
  branch. `main` gets no macOS, Windows, main-thread or upgrade run between candidates.
- **A documentation-only change skips the suites.** A doc a spec reads (`CHECKED_DOCS` in
  `scripts/ci/docs-only.mjs`), a deleted or renamed doc, and Markdown under `skills/`, `packages/` or
  `examples/` are not documentation-only.
- **A draft into `main` runs the quick tier only.** Marking it ready starts the full run.

### For PR authors

- Open the PR against `release/<minor>` for a minor, or the patch's own branch for a patch's fix. Keep it a
  draft until its review is done.
- Add your upgrade note and your migration as [one file per entry](#one-file-per-entry), with the next
  migration number you see.
- Run `bun run test:drift` and the specs for what you changed before every push. Drift cross-checks the whole
  codebase, so it fails on files you did not touch.
- Batch fixes into one push: each push voids the markers and the full runs, and needs a delta review.
- On a PR into `main`, add the `cross-platform` label yourself for a platform-sensitive change the rule
  misses: processes, signals, file paths, links or locks.
- A change to a wire field, reason value, message text or default needs a row in the plan's Consumers part,
  even when it looks harmless.

### One file per entry

**Add your own entry file. Never edit a shared list, table or guide,** so that two PRs do not conflict. Guides
of 0.29.0 and older are still edited by hand.

| Page | Add instead | Assembled |
| --- | --- | --- |
| `docs/upgrading-to-<minor>.md` | `docs/upgrading/<minor>/<pr>.md` ([format](upgrading/README.md)) | once, before the landing: `upgrade-guide.mjs <minor> --write` |
| the process-decision logs | `docs/process-decisions/<log>/<name>.md` ([format](process-decisions.md#adding-an-entry)) | never committed: `process-decisions.mjs` prints them |
| the release notes | a changeset in `.changeset/` | at release |

Do not commit the assembled upgrade guide while the branch is open. On a shared page with no entry form, such
as `docs/api-overview.md`, change only your own lines.

### Heavy test jobs

A load test, an engine comparison, a run of the heavy tier and a full suite on a shared machine are heavy
jobs. Each has an owner, a time limit and a priority, in part 8 of the plan, or in the ledger for a patch. The
owner reads the result, stops the job at its limit, and stops its containers. From a minor's first day, a full
suite run is split over four runners, by hand. When two jobs want the same machine, the order is:

1. the final checks of a release;
2. fixes in review;
3. work for later releases.

Start a job on a shared machine through [`scripts/dev/spec-slot.sh`](../scripts/dev/spec-slot.sh), with
`SPEC_SLOT_TIME_LIMIT` set to its limit in seconds. The script does not know priorities: the owner of the
lower one waits.

## 3. Release

A minor's second human review covers the release branch as a whole, as the review of the PR that lands it.

1. **Open the landing PR,** `release/<minor>` into `main`, after the last sync, so it has no conflict. First a
   PR into the release branch assembles the upgrade guide (`upgrade-guide.mjs <minor> --write`). The landing
   is refused while the guide is missing or stale, so an entry added later assembles it again in its own PR.
   The PR's body is the landing report, below, with links to steps 2 and 3.
2. **The surface report:** `surface-report.mjs <prevTag> origin/release/<minor> --out surface.md`, with
   `<prevTag>` the newest release the branch contains. It lists the security-path changes, then every change
   to a contract surface. Each must be intended, and carry its upgrade row and Consumers row.
3. **The release notes and the upgrade guide,** read as a whole, with the scope delivered and deferred against
   the plan, every deviation and the decision log. It names each PR that departed from the plan or touched
   public API, a removal, a security property or a consumer contract.
4. **Checks.** Every check of the tip's push run, every security scan and the release gates passed on the
   branch's tip. Dispatch the gates after the last sync. `merge-when-green.mjs` refuses the landing otherwise,
   and waits for [no Mac](#mac-failures-that-do-not-hold-a-release). The last heavy run is green. Every
   breaking changeset has an upgrade row, every register entry due is removed, and every consumer confirmation
   is recorded, or listed as a hold on the consumer's bump.
5. **The approval,** at the PR's head, by an engineer with write access who wrote or co-authored no commit on
   the branch.
   - When no such engineer can, the maintainer may approve a minor, with the independent review's summary and
     marker on the PR and an entry on `main`, `docs/process-decisions/exceptions/<pr>.md`, logged before the
     landing ([how](process-decisions.md#adding-an-entry)).
   - A patch's landing takes the maintainer's approval and the marker, with no entry. It is refused, whoever
     approves, when the branch has a breaking title (`!`) or a changeset above `patch`, or goes past [a
     patch's limits](#limits) without the maintainer's recorded yes.
6. **Land it.** Set `hold-release`, then `merge-when-green.mjs <landing PR>`, which makes a merge commit, so
   each PR keeps its own commit on `main`. It goes past `main`'s merge queue on purpose: the queue would
   squash the whole minor into one commit. Dispatch the gates on that commit:
   `gh workflow run release-gates.yml --ref main -f commit=<merge sha>`. A minor's run reuses the tip's
   results. Once the three marks (Windows, the main-thread check and the upgrade test) pass, the maintainer
   lifts the hold and dispatches the release with `-f commit=<merge sha>`.

**The landing report,** `node scripts/release/landing-report.mjs <minor or patch>`, is the landing PR's body.
It opens with what is flagged for the maintainer, who reads that rather than every diff: security-path,
annotation and API changes, migrations, `.github/` and named exceptions. Exit 1 lists gaps to close first, 3
says that something is flagged, 0 that nothing is. Its output is public; consumer rows and scan counts go only
into the local file of `--private-out`. Each push to a release branch runs it as **the landing dry run**
([`landing-dry-run.yml`](../.github/workflows/landing-dry-run.yml)), which is advisory. A conflict with `main`
it finds is resolved by a sync.

- Nothing reaches `main` from a release branch but the landing.
- No merges to `main` while a release runs: a merge during the run can abort it.
- A release refuses a landing that is not the clean merge of the release branch. Redo it as one, or fix the
  problem on the branch and land again.
- Settings this needs: the repository allows merge commits; `main`'s rulesets allow `merge` and `squash` and
  do not require linear history; the `release-branches` ruleset requires `DCO` only, with no approving review,
  and blocks non-fast-forward pushes. Every other PR into `main` is a squash. A landed release branch may be
  deleted, so no tool may need it.

### Roll out

A release is done when it is healthy in every downstream deployment, not when it is tagged. The consumer pins
its version, takes a release in one bump PR, and may hold at the previous one until its prerequisites are met.
It moves the release through its stages, each with a validation, a watch window, a promoter and a rollback
trigger. The steps are rows in the plan and the ledger; the signals and queries live in the consumer's
runbook.

A release that rebuilds stored tables is paced per deployment. The plan states the expected warehouse cost and
the **rollback floor**, the oldest release that can still serve what this one wrote, on a line of its own in
part 9: `Rollback floor: vX.Y.Z`. The upgrade gate starts the previous release again on what the new one
wrote, and fails when it cannot serve it. On a release branch a floor above the previous release skips that
step. On `main` no floor applies.

**Close out:** the agent records costs, closes the milestone, files follow-ups, and writes a short
retrospective of what the plan missed.

### Process review

After every minor, and after any patch with friction (a red `main`, a re-approval, a broken or bypassed check,
a rule exception, a step done twice), the agent lists what cost time and brings each proposed change to the
maintainer as one decision with a recommendation. An incident that costs a release time does not wait for the
review. An accepted change lands the same day, and a declined one is recorded with its reason. Both go into
[the decision log](process-decisions.md#adding-an-entry), with the evidence that would reopen them.

### Review cases

Every revert, escaped defect and review miss becomes a file in
[`.claude/review-cases/`](../.claude/review-cases/README.md), by the steps in [When a review
misses](../.claude/skills/pr-review/SKILL.md#when-a-review-misses). An agent role is trusted by how many cases
it catches when replayed (`review-cases.mjs check <dir>`) and how its live work holds up. A role that slips
gets a narrower brief or a stronger model, and a case it keeps missing gets a control of its own.

## 4. Patch releases

A fix or a small addition merges when it is ready, unless a minor's scope is closed, and ships with the next
release. When a patch is cut
([decision](process-decisions/accepted/2026-12-25-patches-only-for-serious-problems.md)):

- **Within about three days of a minor's [target date](#1-plan-the-release), no patches.** Fixes go to the
  minor's branch while its scope is open; once it is closed, only blockers do. The only exception is a patch
  the maintainer asks for by name, so an agent that finds a serious problem then tells them the same day,
  privately if it is a security problem.
- **Otherwise, only for a serious problem:** wrong data, an access hole, or a server that crashes or won't
  start.
- **After two failed review rounds** the author simplifies the fix, or it moves to the minor. A round fails
  when it finds a must-fix.

These rules do not change the level of a title or changeset. A person can stop any patch.

### Where issues come from

A rollout check that breaches its threshold opens an issue labelled `regression`, with the stage, the version
and the evidence. Anyone can report one on GitHub; the form asks for the version and how it is run.

A triage agent runs daily over new issues. It labels each, removes duplicates, and reproduces the report on
the reported version and on `main`. When something is missing it asks once, labels the issue `needs-info`, and
closes it after 14 days without a reply. Before a patch plan is written, it answers four questions with
evidence: does it really happen, who does it hurt, what is the case against fixing it, and is the fix safe on
the versions we still support ([the skill](../.claude/skills/patch-triage/SKILL.md), step 5). When it judges
an issue not worth fixing, it recommends closing or holding it, and a person decides.

### The patch flow

1. **Patch plan.** The issues, each fix, its regression test and its rollout check are steps in a
   `release-state/<version>` ledger, with a "People do" list or `none`. It needs no plan review unless a fix
   is on [the asked list](#what-the-agent-decides-and-what-it-asks). A patch is always built on its own
   branch, `release/<x.y.z>`, cut from `main`.
2. **Fix.** One PR per issue, [red first](#2-build-the-release-branch), with one full independent review.
3. **Merge** into the patch's branch under the rules of [section 2](#2-build-the-release-branch). Its
   changeset is a patch. A security fix has its security review there.
4. **Land, announce, then release.** The branch lands as a minor's does ([section 3](#3-release)). That
   approval is the patch's only one
   ([decision](process-decisions/accepted/2026-12-22-a-patch-needs-one-approval-at-its-landing.md)).
   - **Before asking,** run `patch-landing.mjs <x.y.z>`: on exit 1 the patch is changed, or the maintainer is
     asked about that exception first ([Limits](#limits)). Then run `landing-report.mjs <x.y.z>` for the
     branch, and `landing-report.mjs --patch <x.y.z> <prev-tag>..<the main commit the branch contains>` for
     the fixes already on `main`. Close the gaps. The request opens with everything flagged, security fixes
     included.
   - **If any code changes after the approval, ask again.**
   - **After the landing,** dispatch the gates on the merge commit,
     `gh workflow run release-gates.yml --ref main -f commit=<full sha>`, where they run in full. The ledger's
     `gates-on-main` step records the sha as `outputs.commit`.
   - **Release** when the three marks are on that commit and the release is announced on #2227. A repository
     admin lifts `hold-release` and dispatches `release.yml` with `task=release` and `commit=<that sha>`, with
     no waiting window. The hold goes back on as soon as the release is confirmed. A later merge waits for the
     next release.
5. **Confirm.** Watch the Mac tests to their end. When the rollout checks pass, the patch agent hands each
   issue to the rollout agent, which closes it with a link to the release and tells the reporter.
6. **An open minor gets the patch** with [its sync at the end](#2-build-the-release-branch).
7. **If the patch hit friction,** run the [process review](#process-review) before the next patch starts.

### Mac failures that do not hold a release

**No merge into a release branch, landing or release waits for a Mac,** patch or minor: not for one that
waits, runs, got no machine, was cancelled or failed
([merges](process-decisions/accepted/2026-12-28-macs-do-not-hold-merges-into-a-release-branch.md), [landings
and releases](process-decisions/accepted/2026-12-28-a-release-does-not-wait-for-the-mac-tests.md)). Windows,
Linux, the upgrade test and the main-thread check must pass, a Windows job that never started holds, and
publishing still needs the maintainer's yes.

- **The gate run starts the Mac tests** on the commit it gates, as a run of their own (`release-macs.yml`). A
  gate run that reuses an earlier one starts none.
- **Each Mac job that has not passed is named** at the landing, in the platform mark and in the release. No
  `skip_gates` is needed.
- **The coordinator watches them, after the release too,** until each has passed on that code. One that got no
  machine is run again (`gh run rerun <id> --failed`). For one that failed, the fix is opened at once and
  ships by [the patch flow](#the-patch-flow). An unreliable test is [diagnosed
  first](#flakes-are-diagnosed-before-a-rerun).
- **Look at a Mac failure the branch watcher names** before the final run.

**A platform-sensitive PR into `main` is stricter.** A Mac job that had not started when the rest of the run
finished is named, and does not hold the merge. One that ran and failed holds it until that job passes, on
later commits of the PR too.

### Limits

- **The patch gate** (`patch-gate.mjs`): the API spec, error codes, reason values, message texts and defaults
  are unchanged from the previous release ([consumer-contract.md](consumer-contract.md) maps them). A consumer
  may classify failures by message text. A fix that fails goes to the next minor, and a feature passes the
  same gate.
- **The consumer's plan-diff** against the patch is clean. It is run beside the gate, and no script here
  checks it.
- **A named exception,** recorded in the ledger's `namedExceptions`, is let through. It is for a fix that
  needs an additive, opt-in surface, never for a feature. It is not asked about: it is named in the patch's
  plan, listed with the notable choices, and carries a consumer row showing the consumer tolerates it. It
  lists its items, never a pattern.
- **At most five user-visible fixes,** whatever cap the ledger sets. Behaviour-preserving work that passes the
  gate rides without a slot, marked as [the schema](../.claude/skills/release-run/SKILL.md#the-ledgers-schema)
  says.
- **The gate and the five are checked before the maintainer is asked, and again at the landing,** which is
  refused when either fails (`patch-landing.mjs`). Anything past a limit that is not a named exception needs a
  waiver in the ledger that names the items and quotes the maintainer's yes. The ledger is public, so the
  waiver's reason stays in neutral words.
- **A patch does not land** with no ledger, with one that `ledger.mjs validate` refuses, or with one that has no
  `fix-` step. Each `fix` PR on the patch's branch must be the `outputs.pr` of a `fix-` step. A fix titled
  `perf`, `chore` or `hotfix` is not caught. Which fixes a user can see, and the fixes already on `main`, are
  what the ledger declares.
- A fix that fails its rollout check is reverted in the next release. A second failed fix for the same issue
  goes to a person.
- A patch carries a breaking change only as the exception in
  [RELEASING.md](../RELEASING.md#landing-a-breaking-change): approved by the maintainer by name, its title
  without `!`, its changeset at `patch` and marked `[breaking]`, with its `(x.y.z)` row.
- A patch never moves a downstream deployment by itself. Consumer bumps are human-reviewed, at most one a day.
- A bad release is pulled by moving `latest` back, which a person does.

Until a scheduled triage agent exists, `patch-triage` is run by hand each morning.

### Maintenance patches for a held version (exception)

Only the current line gets patches, with no backports. The one exception is a fix for a user held on an older
minor:

- The maintainer approves each one. Agents never start one.
- It is cut from the line's last release tag on a `release/<minor>` branch, with the same fix already on
  `main`. The branch is deleted when the user moves to the current minor.
- An entry on `main`, [`process-decisions/older-lines/<version>.md`](process-decisions/older-lines/README.md),
  names the line, the version and the commit, and allows that release alone.
- The commit is the branch's head, the version is the line's next patch, and every gate passed on that commit.
  `skip_gates` is refused. The check of [a patch's limits](#limits) does not run for it: it has no landing.
- It publishes the Publisher packages alone, under the npm dist-tag `release-<minor>`, and moves the image's
  `<minor>` tag. Every `latest` stays on the current line.

Once the fix has merged into `release/<minor>`:

1. Check that the branch's head is what was reviewed: its parent is the line's last release, and its tree
   (`git rev-parse <sha>^{tree}`) is the reviewed commit's. Merge the entry, naming the head's full sha, into
   `main`, with both results in its PR.
2. `gh workflow run release-gates.yml --ref main -f commit=<sha>`, and wait for the three marks.
3. A repository admin runs
   `gh workflow run release.yml --ref main -f task=release -f version=<x.y.z> -f commit=<sha>`. The same
   dispatch finishes a release that stopped after its tag; it cannot be abandoned. Until it is finished, do
   not run the gates on the commit again, merge into the branch or delete it.

## 5. Community contributions

PRs from outside the team follow [CONTRIBUTING.md](../CONTRIBUTING.md), not this process. A maintainer reviews
each one and decides whether it goes in and into which release. Labelling and the review request are
automatic. The triage agent does the intake. After acceptance, the community usher does the process work: the
changeset, the upgrade row, extra tests, docs, and the comment naming the release. The contribution then
merges like any other PR. No agent merges a community PR without the reviewer's acceptance, or runs a fork's
code with secrets.

## 6. How agents run it

Each agent has one job, one trigger and the least access that job needs. They hand work to each other only
through issues and ledger steps. Every agent that commits, pushes or opens a PR follows the
[`factory-agent-rules`](../.claude/skills/factory-agent-rules/SKILL.md) skill.

| Agent | Trigger | Does |
| --- | --- | --- |
| Triage | Daily, and on a new issue | Labels, deduplicates, reproduces, asks once, routes; the intake summary on a community PR |
| Design drafter | A plan PR opens | Drafts the plan's API, architecture and domain-model sections (`design-drafter`) |
| Plan dry run | A plan PR opens | Lists every question the plan leaves open (`plan-dry-run`) |
| Release coordinator | Kickoff | Runs the release branch: merges PRs, the sync, heavy runs, keeps the ledger (`release-run`) |
| Reviewer | A draft PR is complete | One full independent review, then delta reviews of the fixes (`pr-review`) |
| Security reviewer | A PR touches a security path | The agent security review (`security-review`) |
| Fix and patch | An issue is ready for an agent | Test first, one PR per issue; merges and releases patches on green gates (`patch-triage`) |
| Rollout | Each promotion downstream | Runs the stage's checks, opens regression issues, closes verified issues and tells the reporter (`rollout`) |
| Community usher | A community PR is accepted | Adds what the process needs, keeps the author informed (`community-usher`) |

### Throughput: keep work moving

Agents optimize for merges per hour and for the time from ready to merged to released, not only for cost. No
gate is skipped to go faster.

- **Independent work runs at the same time:** one fix agent per issue; reviews of independent PRs; the next PR
  prepared while the current one merges; the landing report and PR while the gates run.
- **A step starts when its inputs exist,** with no fixed waits, and no polling where a notification or a
  watcher exists.
- **Finished work starts the work it unblocks, and nobody has to ask for it**
  ([decision](process-decisions/accepted/2027-01-01-unblocked-work-starts-without-being-asked.md)). When
  something finishes, when a release's final commit is set, when a long wait begins, and when an agent has
  nothing left to do, the coordinator goes through everything that waits, and:
  1. reads what depends on it: the "Depends on" cells of every open plan, the ledger's `dependsOn`, and the
     open follow-up issues;
  2. starts everything in an agreed scope that is ready, in the order of the critical path. A plan row passes
     `plan-check.mjs <plan> --row <order>`; an issue that is no row carries `agent-ok`. An issue's own text
     never makes it ready;
  3. reports what it started, and what each thing that could not start waits for.
- **A wait holds one step and what depends on it**
  ([decision](process-decisions/accepted/2027-01-02-a-wait-holds-one-step.md)). "After the release" is no
  reason by itself: name the step that is held, and do every step before it now. Once a final commit is set, a
  next patch that [the rules](#4-patch-releases) allow is prepared, tested and reviewed on it locally; its
  branch is still cut from `main` after the landing, and its reviews cover the new head. The next minor's
  brief is written, and after [the go](#the-brief-and-the-simplification-review) its plan and the drafts of
  its texts.
- **A dependency is met** when its code has passed its independent review, and its security review on a
  security path, merged or not. The next row is built on that reviewed head, the next minor's rows included
  once its brief has the go.
- **A row that needs the maintainer's approval waits for it** (API, annotation, access or security path, a
  breaking change, a design choice on the asked list). The merged plan is that approval for what it describes.
  The go on the brief is not.
- **A row started early merges nowhere** until its own release branch is open and its plan has had its
  kickoff. Then it is rebased, and its review covers the new head.
- **Something outside any agreed scope** is proposed once, when it becomes possible.
- **The limits hold:** the run's caps, the machine's (the release closest to shipping goes first), work that
  belongs to someone else, and any limit the maintainer set. So do the merge order on a release branch, a
  green branch before a merge, the markers, the hold on releases and [the asked
  list](#what-the-agent-decides-and-what-it-asks).
- **Batch to save rounds:** one push per review round; never rerun a commit that has not changed. Keep GitHub
  API calls few: the rate limit stops every agent at once.
- **A public text never names private security work,** or says that something waits for it. That goes to the
  maintainer privately.

**Report on one page.** The coordinator keeps one current status page for the maintainer, private to them. It
names each open release, what it waits for, what was started, and what needs the maintainer. It also holds one
line per PR merged since the last release, saying what it changes for users, then the notable choices made
without asking; the request to publish a release carries that list too, and the maintainer can object to any
of it before the release ships. The page changes in place. The coordinator sends a message only for a
decision, a release or a problem; nothing merged into the release branch for six hours is a problem, sent with
the reason. No issue, PR, plan or ledger quotes or links the page.

### Decisions

- **Everything on [the asked list](#what-the-agent-decides-and-what-it-asks) waits for an answer.**
- **Any other reversible process decision takes its recommended default** 24 hours after it is asked, and is
  logged in [the decision log](process-decisions.md#adding-an-entry) as "default taken (<date>)". The
  maintainer can overturn it at any time. Reversible means a change to repo scripts, CI thresholds, or review
  or process docs that a single revert undoes, and that touches no published package, API, annotation, stored
  state, secret or permission.
- **Ask when it comes up,** not at the end of the release. Open questions stand on the status page, numbered,
  each with its options and a recommendation, answerable with "all recommended" or by number. In the evening
  the coordinator sends every pending one as one list. Before kickoff, planning decisions go into [the plan
  PR's digest](#review-before-kickoff).

### Standing reviews

One area a week, in rotation: governance; materialization and extracts; the MCP and REST surface; storage and
migrations; the Console and SDK; CI and the release scripts. The review reads the files changed since that
area's last one, and the open gaps list, as one batch job. The [security paths](#security-paths) are reviewed
every week. `standing-review.mjs --next` prints the files, and `--record` notes the review in its PR.

### What the agent decides, and what it asks

This is the one place that says when the maintainer is asked
([decision](process-decisions/accepted/2026-12-23-what-the-maintainer-is-asked-about.md)). The agent finishes
everything it can before it asks.

**The maintainer is asked about:**

- publishing a release, each time ([the landing approval](#3-release));
- a breaking change to an API or behavior, at the design stage, before the code;
- a design choice that shapes how the system works, at the design stage: where data is kept, which part owns a
  decision, a new mechanism. Not names, limits, or how approved behavior is implemented;
- a change to access rules or to how secrets are handled;
- what goes in a release, and moving a big item between releases, except as [the scope
  rules](#1-plan-the-release) say for a blocker and a late row;
- deleting something the agents did not create, or spending money (a reached cap included);
- a public statement in the maintainer's name, or a post on a colleague's PR;
- a change to whose approval counts or who may publish, or one that loosens a gate.

**Handled without asking:** merging a PR that passed its independent review and its tests; bug fixes, tests,
refactors and docs; small additions that change nothing unless used; carrying out an approved plan; names,
wording, limits and retry times; routine updates on our own PRs and issues.

**What the merge script checks.** For a PR of ours it needs the maintainer's approval when the PR is breaking
(a `!` title, a changeset above `patch`, or a title it cannot read) or changes a file in `ASK_PATHS`
([`security-paths.mjs`](../scripts/release/security-paths.mjs)). It cannot see the rest, so a reviewer makes
an unasked change on this list a blocking finding: a breaking change under a plain title, a design choice that
was not agreed, a revert of a breaking change, a removed changeset above `patch`, a contributor's commits on a
branch of ours.

**Plan edits.** An edit under `docs/plans/` is asked about when it adds or removes a row, moves one between
releases, or changes what a row promises to users. So is a plan added, removed or renamed. One that only
records is not: a late row's move that needs no new yes, a decision already made (with its date and the
maintainer's words), a status, a sha, a corrected fact. The reviewer says so by ending the review marker with
`plan: records-only`; without it the script asks.

**A design approval counts for a breaking change,** so it is asked about once. It is the maintainer's unedited
comment on an issue, whose first line is `Maintainer design approval (YYYY-MM-DD): <what changes>`, or on a
merged plan's PR, with that line or the approval the plan merged on. The PR's body links it:
`Design approved: <link to the comment>`. The reviewer compares, and ends the marker with
`design: <the comment's id>`. It never stands in for the approval of an `ASK_PATHS` file.

**How it asks.** A question says what changes for users, what could go wrong, the alternative, a
recommendation, and what was checked and what was not. It is never just a commit hash. When the maintainer
already agreed the behavior, it says only what is new since then, or that nothing is. It blocks only its own
PR. Answers are written back into the plan, so nothing is asked twice.

**Never:** admin actions outside `merge-when-green.mjs` and `merge-group.mjs`, a merge that goes past them,
cloud permissions, repository settings, a landing without the approval [section 3](#3-release) requires. Only
the maintainer's main session merges into `main`, and it posts an approval only after the maintainer's yes.

### The ledger

Agents run hours or days apart, so the state of a release is in a ledger, not in anyone's memory.

- **The plan stays fixed.** Parts 1 to 15 change only through a reviewed edit, logged under Decisions.
- **Each step records** its status (`pending`, `claimed`, `done`, `blocked`, `failed` or `deferred`), who
  claimed it and until when, its inputs, outputs and evidence.
- **One writer per step.** An agent claims a step with a two-hour lease and renews it while working. Another
  may take over a step whose lease expired, from its recorded outputs. Before it exits, the agent writes the
  step's outputs, evidence and status itself.
- **Every run starts the same way:** read the ledger, take the steps whose dependencies are done, do them,
  record the results, then stop or take the next. A row [started early](#throughput-keep-work-moving) stays
  `pending`, and a comment on its tracking issue, or on the plan PR, says who started it and on which head.
- **It lives on a `release-state/<version without dots>` branch,** such as `release-state/0290` for 0.29.0,
  committed with `[skip ci]`: `ledger.json`, and `SUMMARY.md` generated from it. The tracking issue mirrors
  the summary. One ledger covers both repositories. It is public: no deployment cells, customers or metric
  values.
- **The schema** is [the `release-run` skill's](../.claude/skills/release-run/SKILL.md#the-ledgers-schema),
  and so is [the chain for every write](../.claude/skills/release-run/SKILL.md#every-ledger-write).
  `ledger.mjs validate` runs before every push, and a failure stops it.

### Running unattended

The plan is written locally, and the run is handed to a coordinator agent on a long-running dev machine. The
maintainer checks in on [the status page](#throughput-keep-work-moving).

- **The run's own token** (contents and PRs on unprotected branches, Actions dispatch, issues) **cannot
  admin-merge.** The landing, and every merge into a release branch, run with the maintainer's credentials.
- **Only background agent sessions resume after a stop.** The coordinator starts the watchers again from the
  ledger.
- **Caps hold.** The plan limits concurrent agents and review rounds, and the ledger tracks CI minutes and
  tool calls. At a cap the coordinator stops and asks.

<a id="factory-prs"></a>

### Costs

- **CI runners.** A PR's CI runs once on its final head, or once for its group. macOS has 5 concurrent jobs
  for the whole organization, so it runs only on the commits the gates test and on a platform-sensitive PR
  into `main`. Rerun failed jobs only, after [the flake is recorded](#flakes-are-diagnosed-before-a-rerun).
- **AI tokens.** Agents never wait on CI: `watch-ci.mjs`, run by the coordinator, wakes them on a result.
- **Review rounds.** A PR gets one full review, then delta reviews of its fixes. A third counted delta review
  goes to the maintainer instead; a patch's fix stops after [two failed rounds](#4-patch-releases). A round
  counts unless every changed line is docs, comments or specs, or the reviewer names each code change and why
  it only narrows behavior. A change to a gate's decision always counts. Each delta summary says
  `Round counts: yes|no (<why>)`.
- **CodeRabbit is advisory,** on every PR: never requested, waited for or owed an answer. A real defect it
  reports is fixed like any other finding ([CLAUDE.md](../CLAUDE.md#coderabbit)).

### Models

This is the one rule for which model an agent runs on. A tier is named without its version; a skill's `model:`
key holds the exact model.

| Work | Model |
| --- | --- |
| **Mechanical:** watchers, rebases, ledger updates, doc moves, triage data gathering, cutting branches, the release coordinator's script loop, PR descriptions | Sonnet |
| **Code and code review:** writing code (fixes, features, conflict resolutions), and every code review: independent, delta and security | Opus |
| **Design review:** `design-drafter`, `plan-dry-run`, and a plan's three design reviews | Fable |

A review run on a lower tier than its row does not count and is run again. When in doubt, use the higher tier.
The coordinator starts each agent with its model set, and hands anything that needs code or design judgement
to that row's tier.

### Agent identities

With `PUBLISHER_AGENT_IDENTITY=apps` the scripts act through two GitHub Apps: one pushes branches and opens
PRs, the other merges into `release/*`, never `main`. Without it, agents act as the maintainer's account.
Setup is in [agents/github-apps.md](agents/github-apps.md).

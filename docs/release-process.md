<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The release process: plan, release branch, patch

A minor release runs end to end from one reviewed plan. Agents build it on a release branch, test it
in tiers, and roll it out. They ask people when a question comes up. A serious problem found
after a release ships as [a patch](#4-patch-releases), with the same pieces at a smaller scale.

This page is the maintainers' process. [RELEASING.md](../RELEASING.md) covers the release machinery
itself: PR titles, changesets, the release gates, the `hold-release` label and recovering a failed
run. [CONTRIBUTING.md](../CONTRIBUTING.md) covers contributions from outside the team. The
`release-run` and `patch-triage` skills in `.claude/skills/` are the agents' briefs. Each rule is
stated in one of these files, and the others link to it.

A minor's release branch is `release/<major>.<minor>`, such as `release/0.29` for 0.29.0. Ledger
branches write a version without its dots: 0.29.0's ledger is on `release-state/0290`.

At a glance:

1. **Plan.** An engineer writes a one-page brief, an agent proposes cuts, and the maintainer says go.
   Then the engineer writes the release plan. It is reviewed against a rubric, with an API, an
   architecture and a domain-model review, and an agent dry-runs it for questions.
2. **Build.** PRs target the minor's release branch and squash-merge into it as they become ready,
   each after an independent agent review whose reviewer also ran the local checks clean, and after the
   full Linux build and the connection tests passed on its head, with no human approval, except for [what the maintainer is asked about](#what-the-agent-decides-and-what-it-asks). Branch CI is coalesced, so every merge is covered by a run, and
   a watcher bisects, fixes or reverts whatever turns it red. `main` is merged into it once, at the end.
3. **Release.** One human review of the whole minor, from a generated surface report, the release
   notes and the upgrade guide, on a branch that is green at its tip, the release gates
   included. The release branch then lands on `main` as one merge commit under
   `hold-release`; lifting the hold and dispatching the release by commit cuts it.
4. **Roll out.** The release moves through the downstream deployment's stages, each checked against
   the plan's signals.
5. **Close out.** Costs, a short retrospective, and follow-ups. Serious problems found later ship
   as a patch.

People review in three places: the plan and design docs up front (section 1), one review of the
whole minor when its release branch lands on `main` (section 3), and the few PRs in
[what the maintainer is asked about](#what-the-agent-decides-and-what-it-asks). A PR that
touches a [security path](#security-paths) also gets an agent security review. A PR by a contributor
or a colleague into `main` still needs the code owner's approval when it changes a file
[`.github/CODEOWNERS`](../.github/CODEOWNERS) lists; into a release branch it always needs the
maintainer's.

`node scripts/release/merge-when-green.mjs <pr>...` is the only way an agent merges a PR, into `main` or a release
branch; `merge-group.mjs` lands [a group](#groups-tested-once) through its decisions. No agent runs `gh pr merge` by
hand. It pins each PR's head,
waits while any run of a workflow that reports a required check is queued, running or waiting for
that head, then waits until every check the base branch's rules require has reported by name and
passed or was skipped (`main`'s required checks; only `DCO` into a release branch, where it also reads
[the full runs](#the-full-runs) itself). It checks the
reviews that base needs at that same head, and merges with `--admin --match-head-commit`, the title
it checked as the squash's subject. A failed
required check holds the PR and exits 1 naming it, with no rerun: a flake gets its `ci:flake` issue
first. A GitHub outage is retried with backoff. A required check that never reports or stays
pending, or a run queued longer than `--wait-timeout` minutes (default 90), exits 2 naming it. A PR
found merged at a head other than the pin exits 1. A new push makes every earlier approval and
marker void. `--dry-run` prints the decisions only.

**One poller for every watcher.** Run one `node scripts/release/pr-poller.mjs` per machine and
start each watcher with `merge-when-green.mjs --poller <pr>...`. The poller reads every watched PR
in one GraphQL query a minute (pages of 25): the head, draft state, mergeability, labels, every
check of the head with whether it is required and its newest run, the head's workflow runs, the
CodeRabbit threads and whether a member with write access answered each, and each base branch's
latest commit status. It writes them to `state.json` atomically (a temporary file renamed over it)
in its directory (`--dir`, else `PUBLISHER_PR_POLLER_DIR`, else `<tmpdir>/publisher-pr-poller`;
every watcher must use the same one). A watcher registers a PR by a file in the directory's
`watch/` and removes it when the PR settles; the poller drops the file of a watcher that exited. A
waiting watcher reads the state, not GitHub, and keeps the rules it read at the start. When the
state shows anything but waiting (checks passed or failed, the head moved, the PR merged or
closed, a timeout), the watcher reads the rules and the PR from GitHub again and decides as it
does without a poller, so the same checks decide the same merges and the state never merges
anything on its own. A watcher whose PR's head moves exits with `head moved from <pin> to <new
head>` and unregisters. With no poller running, a stale state (older than three intervals) or a PR
whose read was cut short, the watcher reads GitHub every round as without `--poller`. A shell
watcher registers with `pr-poller.mjs register <pr> --head <sha>` and reads its PR with
`pr-poller.mjs show <pr> --head <sha>`: exit 0 prints the entry, 3 means no fresh entry (read
GitHub), and 4 means the head moved (the registration is removed). The budget: a watcher without
the poller makes about five calls a round per PR (the PR, two run listings, its checks, the rules),
so 25 PRs at a 60-second interval make about 125 calls a minute, past GitHub's 5,000 an hour; with
the poller they make one GraphQL query a minute (about 14 rate-limit points for 25 PRs) plus a few
calls per PR when it is decided.

| PR                                            | Needs at the pinned head                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Merged as                   |
| --------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------- |
| Ours, into `main` | The independent reviewer's `<!-- review: pass @<full head sha> -->`; on a security path, `<!-- security-review: pass @<full head sha> -->`, unless the maintainer approved that head; both in an unedited comment from the maintainer's account or the reviewer App; the maintainer's approval when it is one of [the few they are asked about](#what-the-agent-decides-and-what-it-asks) | a squash |
| Anyone else's, into `main`                                   | If a changed file matches a CODEOWNERS pattern: the code owner's approval, by a review on the commit or a PR comment whose first line is exactly `Maintainer review (YYYY-MM-DD): approved at head <the full 40-character sha>`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | a squash                    |
| Into `release/<minor>`                        | The maintainer's approval, for a PR of ours only when it is one of [the few they are asked about](#what-the-agent-decides-and-what-it-asks); `DCO` passed; [the full runs](#the-full-runs) passed on that head, unless the PR is documentation only; a write-access member's comment with the result block `<!-- review: pass @<full head sha> tier: <tier> checks: <each derived check>=pass -->`, the independent reviewer's verdict at the depth the diff needs ([Review depth](#review-depth)) and its clean run of the checks the diff derives ([section 2](#2-build-the-release-branch)), or, in [a group](#groups-tested-once), the group's one marker for the checks and its one pair of full runs; on a security path, also `<!-- security-review: pass @<full head sha> -->` (the agent security review). A marker names the head by its full 40-character sha. The newest marker naming the head decides, and one that is not exactly a pass, or that names only a prefix of the sha, reads as a fail. Held while the branch is red, unless labelled `branch-fix` ([the branch watcher](#the-branch-watcher)) | a squash                    |
| `sync/<minor>-<sha10>` into `release/<minor>` | The same markers and full runs: a sync merge, never held by a red branch                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | a merge commit              |
| `release/<minor>` into `main`                 | `main`'s required checks; every check on the branch's tip passed, the security scans and the release gates among them; the landing approval ([section 3](#3-release))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | a merge commit, the landing |

## Issues, labels and states

The issue is the queue: an agent picks work up from an issue and reports back on it, and nothing is
worked from a chat thread or a private list.

**Labels.** One scheme: a source (`page`, `rollout`, `telemetry`, `support`, `customer`, `internal`,
`community`), a type, one priority, an area, and the working labels `triage`, `needs-info`,
`regression` and `agent-ok` (and `ci:flake`, for the [flake quarantine](../.github/workflows/CONTEXT.md#flake-quarantine), and `ci:red-run`, for a [red run on `main`](#red-runs-on-main)). An issue filed through a form starts with its type and `triage`.
Every label and its meaning is in [.github/labels.yml](../.github/labels.yml), which
`bun scripts/sync-labels.ts --apply` syncs to the repository.

**States.** An issue moves through eight states, each with one owner for the step out of it.

| State           | Meaning                                                                | Who moves it on                                                         |
| --------------- | ---------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| New             | Filed, unread                                                          | The triage agent                                                        |
| Triaged         | Labelled, deduplicated, reproduced or marked `needs-info`              | The triage agent routes it; a person for security or a product decision |
| Ready for agent | Reproduced, routed, labelled `agent-ok`                                | The fix agent claims it                                                 |
| In fix          | One PR open, with the failing test first                               | The reviewer, then whoever may merge it                                 |
| In release      | Merged to `main` or a release branch; a row in a release ledger        | The release coordinator                                                 |
| Rolling out     | The release carrying it is moving through the downstream stages        | The rollout agent                                                       |
| Verified        | Its rollout check passed in production                                 | The rollout agent closes it and tells the reporter                      |
| Closed          | Done, declined, duplicate or stale                                     |                                                                         |

Routing decides where a fix goes: `main`, a patch or the next minor ([section 4](#4-patch-releases)). A security problem leaves
this flow and is handled privately by a person, as [SECURITY.md](../SECURITY.md) describes.

**`agent-ok` is set when an issue is created**, by its source, so the daily triage surfaces only
outside issues and those that fail the bar. The bar: the cause is known or can be reproduced; the fix
is patch-safe (it passes the [patch gates](#limits), whether or not a patch is cut); it changes no API, annotation or stored state; and it touches no dependency, lockfile,
workflow, or build and publish configuration. The automatic-patch limits below still hold.

| Source                                                                                                                                                                                | Who sets `agent-ok`, and when                                                                                                                                                                                                                                                                                                                                                                                                       |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| An agent files it for the maintainer (a review finding, a follow-up, a cross-team request)                                                                                            | The agent, at filing, when the issue meets the bar and comes from the agents' own work. An issue that passes on an outside report is an outside issue (the last row).                                                                                                                                                                                                               |
| A maintainer files it                                                                                                                                                                 | The maintainer adds it when filing. The bug-report form's "Admit for an agent fix" box is a note only and never applies the label.                                                                                                                                                                                                                                                                                                  |
| `scripts/ci/flake.mjs` opens a `ci:flake` issue on a test's first sighting                                                                                                            | The script adds it at creation when the sighting's run, read from GitHub, is the run its link names, of this repository, and a push or a `workflow_dispatch` on `main` or a `release/<x.y>` or `release/<x.y.z>` branch, or a scheduled run on `main`, and the named job (or, with no job named, an attempt of the run) failed. Never from a pull request's run or a fork's, and not when the run or job cannot be read or matched. |
| `red-run-issue.yml` opens a `ci:red-run` issue when a watched workflow's newest scheduled or push run on `main` is red, or when the startup sweep finds a workflow failing at startup | The script adds it at creation only to an "is red on `main`" issue whose newest red run, scheduled or a push, on this repository's `main`, ran and failed (not a startup failure, which is a workflow-file fault). Every startup-sweep issue opens without it. The Security Scan and Image Scan workflows (`security-scan.yml`, `image-scan.yml`) are never admitted, whatever the event.                                           |
| Anywhere else: community, support, customer, or a source not known                                                                                                                    | Unchanged: a person sets it; the daily triage proposes it to them.                                                                                                                                                                                                                                                                                                                                                                  |

For both CI sources a later run never adds the label and never removes it, and a fix still needs its
review tier, an independent review and the markers to merge. The CI rule reads the run from GitHub,
so an issue's own text cannot claim it. It admits only issues that this repository's own commits
and branches produced; an issue whose text a pull request or a fork could shape waits for a person,
like any outside issue.

An automatic patch may not touch dependencies, lockfiles, workflows, or build and publish
configuration; a fix that needs to goes to a person. Together with a person setting `agent-ok` on
every issue from an outside source, these keep a public issue from reaching an npm release with no
required human action.

## 1. Plan the release

The plan decides how often the release stops to ask a person. The goal is a plan good enough that
few questions are left.

From 0.31.0 a plan is written only to an approved brief
([below](#the-brief-and-the-simplification-review)); 0.30.0 and earlier are grandfathered.

The plan is a file, `docs/plans/<minor>-plan.md`, opened as a PR so its review is on record.
Plans live in `docs/plans/` in both this repository and the downstream service's. Copy
[the template](plans/TEMPLATE-plan.md). It has sixteen parts, from scope to the last production
check, and a rubric. After kickoff it is the record every agent reads. One plan covers a minor
across both Publisher and its downstream consumer, so it names consumer steps and PR numbers, but no
deployment cells, customers or metric values. `docs/plans/` is in
[`.github/CODEOWNERS`](../.github/CODEOWNERS): a plan merges on the maintainer's review, and so does a later edit that
changes what the plan promises; an edit that only records does not
([Plan edits](#what-the-agent-decides-and-what-it-asks)).

**The unit of work is a PR row.** Part 4 lists one row per PR: its feature, the domain
directories it changes, its likely size, its real code dependencies, and the cells that say what it
needs. A row is split when it crosses more than one domain directory of
[design/server-structure.md](design/server-structure.md#2-target-tree), or is likely over 100
files, CodeRabbit's limit, or about 5,000 changed lines. Each row becomes one ledger step, one tracking issue and one agent brief
when the plan merges.

**A pull request changes at most about 5,000 lines**
([decision of 2026-12-27](process-decisions/accepted/2026-12-27-smaller-steps-and-earlier-checks-in-a-minor.md)).
A larger change is planned as several rows: the new code is built beside the old, a small row switches it on, and
one or more rows delete the old code. The switch is temporary and never ships.

**People do.** From 0.31.0 a plan starts with a "People do" table: every step only the maintainer
can take, with when and what the agents wait on. Typical rows are the approval of annotation, API
and security-path rows, the protected conformance deployment's approval, a DCO override on a sync
from `main`, a ruleset or repository-setting change, the landing approval and a `skip_gates`
decision. `plan-check.mjs` refuses a plan for 0.31.0 or later without one (exit 2). When an agent
finds a step only a person can take that the table does not list, it adds the step to the table in
the plan PR, or in a reviewed plan edit after kickoff.

**A fixed date and a small scope** (from 0.31.0,
[decision of 2026-12-25](process-decisions/accepted/2026-12-25-a-minor-keeps-its-date-and-closes-its-scope.md)).
A minor holds its breaking changes, plus one big theme, and small API additions while its scope is open. The theme is
its only large change; a second one goes to the next minor. An engine upgrade is a theme and gets its own release.

- **The plan sets a target date at the start.** A plan without one is not ready to start (`plan-check.mjs`
  only warns). When something is late, it moves to the next minor, not the date. Late means not landed when the scope
  closes. Moving a whole late row needs no new yes, unless a row that landed depends on it or it holds a security
  fix. The move is logged under Decisions and is on [the status page](#throughput-keep-work-moving). A plan carries
  no effort estimate, and its caps default to the [Costs](#costs) rules.
- **The scope closes three days before that date.** After that, a blocker goes in as a fix PR with no
  plan row, and nobody is asked about the scope. Everything else on [the asked list](#what-the-agent-decides-and-what-it-asks),
  such as a change to access rules, is still asked about. Anything that is not a blocker needs the maintainer's yes, and the request says how much time it costs.
- **Before the maintainer is asked about a release's scope, the upgrade is run, not read**
  ([decision of 2027-01-02](process-decisions/accepted/2027-01-02-six-rules-after-the-0-33-0-releases.md)). The question is what goes in or
  out, before or after the scope closes. An agent starts the release's code as it stands on a store that the previous release
  wrote, and once more for each database a package depends on, with that database away. It writes down from those runs what
  users see and what they have to do. The request quotes that, and names the commits it ran. For a brief or a plan, when none
  of the release's code exists yet, it runs on `main`.
- **A blocker must be new in this release:** wrong data, an access hole, a crash, or a package that stops
  loading without a note in the upgrade guide. Older faults do not block.
- **A later patch** takes serious problems that are already in the current release. A rare case with a known limit in
  the guide goes along in such a patch, and never causes one alone. **The next minor** takes everything else, including anything not ready on time.

**How features ship.** A feature that changes no surface the [patch gates](#limits) check merges when
it is ready and ships with the next release, like a fix. A feature that adds or changes the API (an endpoint, a wire field, an MCP tool, a
setting or its default, an error code, a reason value or a message text), a store migration or a
deprecation waits for the next minor's plan, as a PR row. Triage routes it there.

**Malloy stays current** ([decision of 2026-12-25](process-decisions/accepted/2026-12-25-malloy-is-updated-every-week.md)).
`scripts/upgrade-malloy.sh` updates it, and `scripts/malloy-gaps.mjs` lists our copies of Malloy code that a new
version may replace ([how](development.md#upgrading-malloy)).

- **Every week the newest Malloy is tried:** the full tests run, and a check compares the models it compiles from the
  same files. A pass opens a pull request, a failure an issue with the reason. Until a scheduled job does this, the release's agent does it by hand.
- **Until a release saves compiled models,** an update with the same output merges when ready and ships with the next
  release. Changed output, or a break for users, goes into the next minor.
- **From that release on,** every Malloy update raises the saved models' format number, with no exceptions, and goes into the
  next minor. An urgent Malloy fix for wrong data or an access hole follows the [patch rules](#4-patch-releases) and
  raises the number too. Either way, servers compile everything once more, which costs one full start.
- **Every minor starts on the newest Malloy,** as its plan's first row, and never updates it after the scope closes.
  An update that also moves DuckDB is an engine upgrade: it is that minor's one big theme.
- **Never more than a month behind,** counted from the release date of the oldest Malloy version not yet taken,
  without an issue saying why.

### The brief and the simplification review

A minor starts with a one-page brief, never with its plan. In order:

1. **Brief.** The engineer copies [the brief template](plans/BRIEF-TEMPLATE.md) to
   `docs/plans/<minor>-brief.md` and opens it as a PR: the problem and who it is for, what ships
   (one line per future PR row), what is out, the breaking changes, the "People do" steps, at most
   five open questions with a recommendation each, and what would reopen it.
2. **Simplification review.** A fresh agent reads the brief, and nothing else first, and proposes
   cuts and merges, one comment on the brief PR: each row that can drop, fold into another, or ship
   from `main` when ready ([How features ship](#1-plan-the-release)), with the reason. It proposes; it does not
   edit the brief.
3. **The maintainer's go.** The maintainer decides each proposal, one at a time, in their own words,
   and the author writes each answer, dated, under the brief's Decisions. The brief PR merges on
   the maintainer's review ([CODEOWNERS](../.github/CODEOWNERS)); that merge is the go.
4. **The plan PR.** Only then is the plan written, its part 1 and part 4 rows from the approved
   brief, with `design-drafter` and `plan-dry-run` as below. A row the brief does not list comes
   back to the maintainer as a brief edit, not a plan row.

**Only ready items go into the plan.** An item goes into a release plan only when its design is settled and nothing blocks
it. This is judged when the plan merges, after its design reviews. Waiting for another row of the same plan is an order,
not a block; an unmade decision is a block. The rest go on a visible list, "Not ready yet" in the next minor's brief,
each with what it waits for. The maintainer can add one that becomes ready early
([decision of 2026-12-23](process-decisions/accepted/2026-12-23-only-ready-items-go-into-a-plan.md)).

### The design docs and the three design reviews

A review needs something to review against. It is read against the design docs that exist:
[architecture.md](architecture.md) (the components and what calls what),
[publisher-v1.md](publisher-v1.md) (the API and storage of record) and
[design/server-structure.md](design/server-structure.md) with
[design/server-domain.md](design/server-domain.md) (the domain modules, their layers and owners).
The API target is the API spec and its design docs. A plan that disagrees with one of them carries
the edit to that doc in the plan PR, or a decision to accept the gap; part 2.1 lists each. A plan
that lists none is saying it changes no design, and the reviewer checks that claim.

Every plan gets three design reviews before kickoff:

| Review       | The reviewer asks                                                                                                                                                                                                            | Passes when                                                                                                                      |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| API          | What does each new or changed endpoint, wire field, reason value and error produce? Is it public? What can a consumer one version older still do? Read against the API spec and [consumer-contract.md](consumer-contract.md) | Every endpoint is placed by its resource, spec-first; every wire change has a Consumers row; the maintainer signed the list once |
| Architecture | Which component owns each new responsibility? What new call, dependency, background loop or stored state appears? What happens when each dependency is down, and when the two sides are one deploy apart?                    | No responsibility has two owners; every new dependency has a failure mode and a rollback; no boundary is crossed                 |
| Domain model | Which concepts does the change add or alter? Where is each fact held, and is it held once? What are the lifecycle states and who moves them?                                                                                 | Every concept has one type and one owner; no fact is stored twice or inferred from another system's state                        |

The plan carries a short section for each, which `design-drafter` drafts from the PR rows, the code
and the design docs. A reviewing engineer other than the maintainer first writes five lines (the
resources, their owners, the invariants, and what must not change), so their judgement comes ahead
of the draft. When the maintainer is the only reviewer, the drafter does not wait for them: it takes
them from the rows and the code, and lists each assumption it made in part 2.2 for the maintainer
to correct. The API review (2.3) is the release's one list of API changes, which the maintainer
signs once, on the plan PR, rather than change by change.

The draft, the dry run and the three design reviews are design review, so they run on Fable
([Models](#models)); one run on another model does not count and is run again.

### Review before kickoff

1. **Engineer review.** A second engineer marks the rubric on the plan PR, including the three
   design reviews. The maintainer may review a plan they own alone and mark the rubric themselves,
   with no second engineer. This is the first of two human reviews; the second is the release
   review, when the release branch lands on `main` (section 3).
2. **Agent dry run.** A fresh agent (`plan-dry-run`) reads the plan and the code it touches, and
   lists every question it would have to ask. Each is answered in the plan, or added to Decisions
   with a default and the rows it blocks.
3. **Decisions, in one digest.** Planning decisions are collected on the open plan PR, never one at
   a time in chat: one comment a day starting `<!-- plan-digest -->`, numbered, each item with its
   options, a recommendation and the rows it blocks, ordered so the decisions that block the most
   rows come first. The maintainer answers "all recommended" or by number, and the plan's author
   writes each answer into the plan the same day. The 24-hour default applies only to reversible
   process decisions ([Decisions](#decisions)).
4. **Kickoff.** The plan PR merges once, at kickoff, on the maintainer's review, and never earlier
   as a draft: a decision is folded into the open PR, not into a follow-up. A small PR adds
   `docs/upgrading/<minor>/GUIDE.md`, the upgrade guide's fixed text
   ([one file per entry](#one-file-per-entry)).
5. **Generate the run.** On the merged plan, the coordinator runs
   `node scripts/release/plan-check.mjs docs/plans/<minor>-plan.md --generate` to see the run, then
   again with `--apply --ledger-dir <a worktree of release-state/<v>>`. That creates one tracking
   issue per PR row, its body the row's agent brief, and writes one ledger step per row
   (`pr-<order>`, depending only on the rows its "Depends on" cell names) plus part 16's steps,
   validated by `ledger.mjs` before anything is written; a cycle or an invalid existing ledger
   stops it (exit 2) with nothing touched. Each issue carries `<!-- plan-row: <release> <order> -->`,
   and the ledger is written after each, so a re-run reuses issues rather than duplicating them: an issue the ledger or the plan names is read
   back first and must be an open issue, not a PR, that the same account opened; if it is not, or
   is gone, the run stops (exit 2) naming the issue and row, with nothing edited or created for it.
   The search then takes only such issues with the marker. Apply never overwrites an issue body:
   it owns only the brief's section between `<!-- plan-brief: <release> <order> begin -->` and
   `… end -->` markers, in every issue. A new issue starts as that section alone; an existing one
   gets it appended once and replaced in place after that, and every byte outside the markers is
   kept. Markers that are not exactly one begin before one end (doubled, a second pair, one
   alone) are refused: the issue is not edited, the row stays blocked and the run exits 1 naming
   it, to fix by hand. It prints the commit command; it never pushes.

**Kickoff is gated per PR row, not per plan.** `plan-check.mjs` reports each row of part 4:

- **ready to start:** its Feature, Design and Reservations cells are filled;
- **ready to land:** it is ready to start, and its Consumers, Rollout and Monitoring cells are
  filled.

A row starts as soon as it is ready to start and [its dependencies are met](#throughput-keep-work-moving),
whatever the rest of the plan's state. A row that is not ready to start
is a `blocked` ledger step naming what it lacks, and a later reviewed plan edit plus another
`--generate --apply` moves it to `pending`. A row's PR merges into the release branch only once
the row is ready to land (`plan-check.mjs <plan> --row <order> --stage land` exits 0). A cell
counts as filled when it says something, `none` included; empty, `TBD`, `unknown`, `unset`,
`pending`, `to confirm` and a trailing `?` do not. The script warns on a row that names more than
one domain or is likely over 100 files. Exit codes: `0` every row ready to land (with `--row`, that
row ready for `--stage`); `1` the plan parsed and something is not ready; `2` the plan could not be
parsed, so it fails closed: a plan missing part 4, its table or one of the template's columns, a row
of the wrong width or an order listed twice is never read as "nothing to check".

## 2. Build: the release branch

Each minor has a release branch, `release/<major>.<minor>` (`release/0.29` for 0.29.0), cut from
`main` at kickoff. The minor's PRs target it and merge into it one at a time as each is ready, except PRs that share
files, which are [tested once and land as a group](#groups-tested-once).
`main` stays releasable as a patch the whole time, and the release branch lands on `main` once, at
release (section 3).

1. **Draft the PRs** against the release branch. A design-doc PR merges first when there is one. A
   PR is stacked on another only when it needs that code. No test starts by itself on a PR into a release branch
   (only `DCO` and the cheap `Release` title check report), so green checks on its page say nothing about the tests:
   [the full runs](#the-full-runs) are dispatched. The branch's push runs test the combination once it is merged, the
   path-filtered suites included.
2. **Get each PR ready on its own:** one independent review by a fresh agent (`pr-review`), with
   fixes until no major finding remains; CodeRabbit is advisory and not waited for. **The reviewer, not the
   author, runs the local checks**, on a scratch worktree of the head it reviewed. The diff derives
   them: `bun run test:drift`, the typecheck and lint, always; the specs it touches; each changed
   module's own spec; the specs that import a changed module, one hop out (a static scan of
   their imports); the golden specs that reach one through test helpers; and the specs that compare
   a changed materialization golden (`scripts/release/golden-specs.mjs`, for a head whose tree has
   that file). For a changed file that is no module (an API document, a page, a golden, a fixture), at every tier,
   they are also the specs that read it from disk, by a path in their own text or a test helper's
   (`scripts/release/read-specs.mjs`, for a head whose tree has that file). A spec that builds the path when it
   runs is included when it may be that file, and the output names it as undecided. The full suites are [the full runs](#the-full-runs). `review-tier.mjs <base>..<head> --run` runs
   them and prints the result block: the sha, the tier, and each check with its result. Every agent
   pushes as the maintainer, so an author's own run is self-reported and counts for nothing; the
   author may run them too. The reviewer's summary at that head carries the block as its marker,
   `<!-- review: pass @<full head sha> tier: <tier> checks: drift=pass,typecheck=pass,lint=pass,spec:<path>=pass -->`.
   Only the maintainer's main session posts it, as it alone posts approvals; the reviewer puts the
   block in its report.
   A block too long for one comment is printed in parts, `part: <i>/<n>` after the tier (after the tree in
   a group's marker): each goes in a comment of its own, in order, and carries every other field (a `plan:`
   or `design:` added by hand too). They count as one marker once all are there; until then, and when one
   is missing, repeated, out of order or differs from the others in a field, the marker reads as a fail.
   Posting it also marks the PR ready (`gh pr ready <pr>`), in the same step, so a marked PR is
   never left as a draft.
   The merge check derives the list again at the pinned sha and refuses a marker whose checks differ
   from it or whose results are not all `pass`. A spec file that ran no test (all skipped, or none in
   it) is `spec:<path>=skipped`, never `pass`. It does not hold the merge, since a spec that needs a
   warehouse's credentials skips on every reviewer's machine; the run, the merge check and the landing
   report print its name, and the reviewer says in the report what covers it. The merge check refuses
   it for a file that holds a test and in which nothing can skip. The block is the reviewer's run, from its own
   scratch worktree, never the author's, so a low-tier PR, which merges on the block alone, still
   merges on someone else's run. No agent posts a marker: not the author, the reviewer or the
   coordinator. With the agent Apps on (`PUBLISHER_AGENT_IDENTITY=apps`), the merge check takes a
   marker only from a maintainer by user id or the reviewer App's bot (`trustedMarkerAuthor`,
   [docs/agents/github-apps.md](agents/github-apps.md)), and the reviewer App posts none; off, from
   any member with write access.
   Adding a reviewer App as a poster later is one reviewed decision that changes these docs and the
   gate's trusted-author check together. A file GitHub shows no diff for (large or binary) makes the
   PR high tier. How deep the review goes is set by the diff ([Review depth](#review-depth)).
   A PR touching a [security path](#security-paths) also gets the agent security review
   (`security-review`).
3. **Merge it.** `merge-when-green.mjs --base release/<minor> <pr>` squash-merges it into the release branch once `DCO` and [the full runs](#the-full-runs) passed
   and its markers name its head, with the maintainer's approval only for a PR that
   is not ours and for [what the maintainer is asked about](#what-the-agent-decides-and-what-it-asks). The `release-branches`
   ruleset requires `DCO` only and no approving review, so the script, not GitHub, holds the rest. After the merge it checks
   that what landed is the tested merge: the PR at its pinned head, straight after the branch's tip that it read, with the
   tree a clean merge of the two gives. If not, it says how it differs, merges nothing more and exits 1. A PR whose head is behind the branch merges
   behind, and branch CI and the watcher catch the combination, unless the commits it lacks could
   change what its marker's checks ran on. The merge check then refuses it ("rebase onto
   release/<minor>", naming the reason) when those commits touch a file it touches, a lockfile
   (`bun.lock`, `package-lock.json`, any `package.json`) or a security path; a compare it cannot
   read, or one at GitHub's 300-file cap, is a refusal too. A shared file that is a Markdown page
   under `docs/`, not a security path, and renamed by neither the PR nor those commits, refuses only
   when GitHub does not report the PR `MERGEABLE` (a merge follows a rename, so an edit to a renamed
   page can land outside `docs/`): `CONFLICTING` needs the rebase, and `UNKNOWN`, which GitHub
   reports while it recomputes after the branch moves, usually clears when the merge is run again. Rows that each
   add an entry to one upgrade guide so merge behind each other, and a docs spec a combination
   breaks turns the branch red. A lacked commit to another file in the
   same package, or a high-tier PR, merges behind: a red branch holds every merge but the fix until
   it lands ([decision of 2026-12-22](process-decisions.md)). A sync merge must sit on the branch's
   tip. Conflicts are resolved on the PR, while the change is fresh. Retargeting a PR to a release
   branch means rebasing it onto that branch; its marker is run after the rebase. `review-tier.mjs` reads a PR's changes
   from its merge base with the branch, and warns when the head lacks the branch's tip. While the
   branch is red, only a
   `branch-fix` PR or a clean sync merge merges ([the branch watcher](#the-branch-watcher)).
4. **Fix later problems the same way.** A fix to a merged PR is a new PR into the release branch,
   with its own review. A CI break the branch watcher reports is fixed forward, or its squash is
   reverted, the same way.
5. **Merge `main` in once, at the end.** After the last large PR has merged and before the final test
   runs, an agent syncs `main` into the release branch, not after each patch. If `main` moves again before the
   landing, the sync is repeated, and so are the final test runs. It is a PR from a `sync/<minor>-<first 10 of main's sha>` branch
   (one per sync, so two never collide; `markers.mjs` defines the name) whose head merges that `main`
   commit into the release branch, resolving any conflicts, into `release/<minor>`, merged as a merge
   commit, never a squash, so `main`'s commits stay
   ancestors of the release branch and the landing does not conflict again. Its review covers only
   the difference from a clean merge (`git merge-tree` of its two parents against its head): a
   head equal to the clean merge carries no tier; any difference (a conflict resolution, or a
   change of its own) is tiered like any PR, needs the security review's marker when it touches a
   security path, and is held while the branch is red unless the PR is labelled `branch-fix`.
6. **Watch the branch.** The agent building the minor keeps `branch-watch.mjs` running on it for as
   long as the branch is open ([the branch watcher](#the-branch-watcher)).
7. **Run the heavy tier** on the release branch after a PR touching processes, file paths, storage
   or locks merges, and once at release, on the tip the landing will merge (no schedule starts it):
   `gh workflow run release-gates.yml --ref release/<minor>` and
   `gh workflow run hammer-nightly.yml --ref release/<minor>` (the hammer's scenario suite; the
   gates' upgrade check runs only its upgrade scenario).
8. **Load test early, on what ships** (from 0.31.0). The large change gets the main-thread check
   (`main-thread-regression.yml`) and a short load test as soon as it works end to end, and at the latest
   before the review of the pull request that switches it on.
   This comes in addition to the full load test and the final runs. Publisher's own [load test](load-test.md) first
   runs in full when half of the plan's PR rows have merged, not at the end, so there is time to fix
   what it finds. The consumer's load test stays at the last heavy run.
   Every load test runs on the release image, or at least on that image's exact runtime version,
   never on whatever runtime the machine has. Before the release, that image is built from the
   release branch's tip, the way a release builds it. A result names the image, the runtime and its version,
   the number of runs and the machine's state (its cores and memory, and what else was running). A
   result without all four does not count. The plan has the first run as a step (part 16).
9. **Measure a restart twice before the scope closes:** the memory a start needs, and the time of a usual restart (on
   the store the same version left, with nothing to build). Once halfway through the minor, beside the first full load
   test, and again before [the scope closes](#1-plan-the-release), on the same image rules. The plan names the
   limits (part 13). A result over its limit is fixed, or the maintainer is asked, at that moment, never at
   the final check. Both are steps of the plan (`restart-check-halfway`, `restart-check-scope`, part 16;
   [decision of 2027-01-02](process-decisions/accepted/2027-01-02-six-rules-after-the-0-33-0-releases.md)).

**Migration numbers are assigned at merge.** Authors keep writing the next number they see, so two
PRs can both add `0034`. The merging agent runs `node scripts/release/renumber-migrations.mjs` after
each merge into the release branch (default base: the commit before the merge), and with `--base
origin/main` after `main` is merged in. It renumbers the migrations the base does not hold to
follow the base's highest, updating each file's `id`, its name, `index.ts` and `checksums.ts`, and
refuses to move one a `v*` tag holds. Its `--check` form runs in `bun run test:drift`, so a shared or
skipped number fails locally and in the lint job.

It does not stage or commit, and nothing is pushed to the release branch directly: every
first-parent commit there must be a PR's squash or a sync's merge, or the landing report fails. A
renumber after a PR merges goes out as its own PR into `release/<minor>` (one signed-off commit,
reviewed like any PR, at the high tier because migrations are a security path), and merges before
the next PR that adds a migration. A renumber after `main` is merged in joins the sync's merge
commit (`sync-release-branch.mjs` does this), which makes that sync differ from the clean merge, so
its PR needs the review of a resolution.

**The `release-branches` ruleset** (id 30069080, on `refs/heads/release/*`) requires the `DCO` check
only. Its other required checks (`Lint and check formatting`, `npx test`, `Typecheck`,
`Cross Platform Tests / Platform: (ubuntu-latest)`, `Docker smoke test`,
`Playwright (packages/app)`) are gone, since none of them starts on a release branch's PRs; `merge-when-green.mjs` holds
a PR for [the full runs](#the-full-runs) instead; non-fast-forward
stays blocked, and no approving review is required. A landed release branch may be deleted on merge
(the ruleset's admin bypass lets an admin merge delete it), so tooling must not assume it exists
afterwards.

A PR that opened against `main` before its minor's release branch existed is retargeted with
`gh pr edit <n> --base release/<minor>`; its review markers must then name its head again after the
rebase, if any. A patch-sized fix found while building a minor goes to `main` and arrives on the
release branch by the sync merge at the end, never the other way round, except in the [days before the minor](#4-patch-releases), when it
goes to the release branch. Once the scope is closed, any other change to shipped code merges to `main` after the
minor lands: the last sync would carry it in.

**Red first, for a fix.** A `fix:` PR, into a release branch or into `main`, shows its
bug before it fixes it: the PR body has a "Red first" section with the new or changed test failing
at the base commit, the command and the failing output. Its independent reviewer runs that test
again in its scratch worktree, failing at the base and passing at the head, and records both in its
summary at that head ([REVIEW.md](../REVIEW.md), item 7). Documentation-only changes, refactors and
features with no bug are exempt.

**A public pull request for a security fix stays neutral**
([decision of 2026-12-25](process-decisions/accepted/2026-12-25-a-public-security-fix-stays-neutral.md)). It says what
changes, but not that it is a security fix or how the problem could be used, and neither do its commits, changeset
and comments. It keeps its "Red first" section, with a neutral test of the changed behavior where one exists. The revealing
test, the one that shows how the problem could be used, stays with its results in the private advisory, where the reviewers read
them. It joins the public tests when the maintainer publishes the advisory, or in neutral form with the next release if they do
not. The code itself is public, so such a fix merges shortly before its release.

**A fault found during a release and not fixed in it** gets a GitHub issue the same day, before the work moves on
([decision of 2026-12-25](process-decisions/accepted/2026-12-25-a-fault-not-fixed-in-a-release-is-recorded.md)). It has the versions affected, what a user sees, a workaround if
there is one, labels from [the scheme](#issues-labels-and-states), and the milestone of the release that will fix it.
A fault that can give wrong data is also listed under "Known problems" in the release's upgrade guide. A security
fault, one that gives wrong data included, goes only into a private draft security advisory
([SECURITY.md](../SECURITY.md)). Until the maintainer publishes it, no issue, upgrade guide, pull request, plan or ledger describes the fault.
The request for the landing approval lists them all, the security ones privately, and a release is not published
while one has no record.

**Rollback safety for stored state.** A change to anything Publisher writes and a later process
reads (`publisher.db` tables, columns, and enum or status strings; materialization and extract
state; manifests; files under `publisher_data`; stored codes) gets one more review question: can the
previous release read what this one writes? When it cannot, the change is staged as add, move over,
remove, across releases; the release plan states its rollback floor (the oldest release that can
still run on the data); and the PR says so ([REVIEW.md](../REVIEW.md), item 5). The upgrade gate
also starts the previous release again on the data the new one wrote ([Roll out](#roll-out)).

**Comparing engine versions** (from 0.31.0). Before a PR with a major upgrade of an engine (DuckDB,
Malloy or Bun) merges, a few thousand generated queries run on the old version and on the new one,
and their answers are compared. They cover every file format Publisher reads, and the paths that
store data as well as the live ones. Every difference is fixed, or listed in the upgrade guide,
before the merge. The PR says how many queries ran, how to run them again, and what became of each
difference. The plan says which upgrades count as major and which PR row each one is (part 8).

### Annotation and API changes

A PR into a release branch that adds or changes the annotation surface or the API surface follows the
plan the maintainer approved. [`.github/CODEOWNERS`](../.github/CODEOWNERS) lists the files whose
typical change does that
([decision of 2026-12-23](process-decisions/accepted/2026-12-23-code-owner-review-only-for-api-and-annotation-changes.md)).
The change counts, not the file: an engine that is not listed, such as the extract or rollup planner,
can still change what an annotation accepts or refuses, and then this section applies to it.

- **An approved plan is the plan as merged on `main` with the maintainer's review,** with the
  edits since that only record. An edit to it in
  the same PR, or on the release branch, does not count until it merges there. A patch's plan, which
  gets no such review, never counts.
- **The independent reviewer says whether it matches,** naming the plan's row. No tool checks this.
- **Outside the plan, a breaking change goes to the maintainer first.** A name, a wording or a small
  addition that changes nothing unless used does not
  ([the split](#what-the-agent-decides-and-what-it-asks)); it is listed with the notable choices.
- **The maintainer reviews all of them with the release,** from the landing report, which flags the
  ones that change a listed file and lists the rest with every other PR.

<a id="merging-into-a-release-branch-with-administrator-rights"></a>

### The full runs

A PR merges into a release branch only when its own full Linux build and the connection integration tests passed on the head
being merged ([decision of 2027-01-02](process-decisions/accepted/2027-01-02-six-rules-after-the-0-33-0-releases.md)). Dispatch them on the PR's branch, as
soon as its head is the one under review:

```bash
gh workflow run build.yml --ref <branch>
gh workflow run connection-integration-tests.yml --ref <branch>
```

- **`merge-when-green.mjs` finds the runs** by workflow and commit, since GitHub does not list a dispatched run among a PR's
  checks. The newest dispatched run of each on exactly the pinned head decides. It refuses a missing or failed one, a
  cancelled one and one of another commit, and waits for one that is not finished. One dispatched a moment ago may not be
  listed yet, so it looks three times before it calls a run missing (`merge-group.mjs` looks once). A push needs new runs. It never starts a
  run, and never reruns a failed one ([Flakes](#flakes-are-diagnosed-before-a-rerun)).
- **Only a documentation-only PR needs none** ([the rule](#runner-load)). A sync merge, whatever it changes, a `branch-fix` and a revert need them.
- **In [a group](#groups-tested-once)** they run once, on the combined version, and count for each of its PRs.
- **A fork's branch cannot be dispatched.** Push its head to a branch here, only after its reviews passed: the runs can
  read this repository's secrets.

The script merges with administrator rights, because a release branch's ruleset refuses a direct merge, and `main`'s queue would
squash a landing. No agent uses those rights any other way: no agent merges past it, and what it refuses does not merge.

<a id="batches-of-prs-that-share-files"></a>

### Groups tested once

On any release branch, one to five reviewed PRs may run their checks and [the full runs](#the-full-runs) once, together, and land as
exactly the version that was tested
([decision of 2026-12-26](process-decisions/accepted/2026-12-26-reviewed-prs-are-tested-and-merged-in-groups.md), for every
release branch since [2027-01-02](process-decisions/accepted/2027-01-02-six-rules-after-the-0-33-0-releases.md)). PRs that share files (the API spec, `errors.ts`, the errors golden) land this way, so
that they do not each make the others rebase and be reviewed again; the coordinator plans the groups from the plan's rows when the branch opens.
`merge-group.mjs` does it. It lives on `main`: run it by its path from a checkout of `main`, with the PRs in landing order.

1. **Make the combined version:** `merge-group.mjs --base release/<minor> <pr>...`. From the branch's tip, each PR is one squash
   commit, in order. A conflict stops it. It prints the commit to check out, and the commands for its full runs: they push the
   commit to the branch `group/<its tree>` and dispatch both workflows there. Delete that branch once the group has landed.
2. **Test it once.** The reviewer checks that commit out in a scratch worktree, builds it
   (`scripts/dev/worktree-bootstrap.sh --build`) and runs the same command there with `--run`. The checks are the ones every PR in
   the group derives, read on the combined version. It prints one marker, which the maintainer's main session posts on the group's
   last PR: `<!-- group-checks: pass base: <branch>@<tip> prs: #<pr>@<head>,... tree: <tree> checks: drift=pass,... -->`.
3. **Land it:** the same command with `--merge` (`--dry-run` first shows each decision). It makes the combined version again and
   stops unless the tip, the PRs, their order and heads, the tree and the checks are the marker's, and both full runs passed on
   that tree. Each PR is then squashed by the
   command a single merge uses, and the branch must hold that step's tree before the next one merges.

- **Each PR keeps its own gates** at its own head: its review marker with the tier, the security review, the maintainer's
  approval, `DCO`, a branch that is not red. Only the checks and the full runs move: a group's PR may leave `checks:` out of its marker. A
  marker that names any check must name all the PR derives, as for a single merge. A draft or any failed check on one PR holds
  the whole group before anything lands. A sync merge is never in a group.
- **PRs of one group may share files,** lockfiles and [security paths](#security-paths) included, since the combined version
  was tested. A PR that lacks an older commit of the branch is refused as it is alone.
- **One case is refused alone and accepted in a group:** a PR that changes no security path and lands after one that does.
  Alone, it must first be rebased. In a group the tests cover the two together, and no reviewer does. The same holds after a PR
  that changes a lockfile or one of the same files.
- **Each security review saw only its own head.** So when more than one PR of the group changes a security path, the same or
  not, the group also needs one security review of the combined version: `<!-- security-review: pass @<tree> -->` on its last PR,
  naming the combined version's full tree sha. Making the combined version says so, and the tool refuses the group without it.
  The landing report shows a gap for a group that landed without it. If the group stopped, a security review of the next
  group's tree, which holds what landed, counts there too.
- **If it stops in the middle,** what landed is the first PRs of the tested version, in order, and it says which. Run
  the same command again: it checks those against their tested trees and goes on. If the rest can no longer land as tested, they
  are a new group on the new tip, with a new check run. The landing report then takes the new group for the landed ones
  too, when it starts straight after them. Otherwise each of them is a gap there until its checks have run at its merged head.
- **Nothing else merges into the branch meanwhile.** GitHub cannot merge on condition of the base's commit, so a merge that slips in
  between is found right after, not before: the tool stops, and the branch then holds a version no local run tested, as after
  any single merge behind the tip. The branch's own CI covers it.
- **The release's test runs come first.** While a release is merging, its runs go ahead of others in
  the [shared spec queue](../.claude/skills/factory-agent-rules/SKILL.md#pushing), and new patch or
  planning work takes no slot from it.

### Review depth

The diff sets the depth: `node scripts/release/review-tier.mjs <base>..<head>` prints the tier and
its reasons (`--json` for a script).

| Tier   | The diff                                                                                                                                                                                                     | What the PR needs                                                  |
| ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------ |
| low    | docs and tests only                                                                                                                                                                                          | the result block of `review-tier.mjs --run` alone, no agent review |
| medium | code, in one area (a package or a top-level server area) or in several                                                                                                                                       | a medium-effort independent review                                 |
| high   | a [security path](#security-paths), a code-owned annotation or API surface, a guide, a skill, a cache or an index beside it (`BESIDE_ANNOTATIONS` in `review-tier.mjs`), a contract surface the patch gate reads (the REST and v1 specs, the goldens, settings, deprecations), a migration, or a workflow | a high-effort independent review plus the agent security review    |

A deleted test (a spec removed, or fewer test cases in one, a tests-only diff included), a new
`.skip`, `.todo` or `xit`, a new lint or TypeScript suppression, or an edited workflow moves the PR
up one tier. The marker names the tier: `tier: low` is the result block alone, `tier: medium` the
block in the review's summary, and `tier: high` the same beside a `security-review` marker.
`merge-when-green.mjs` computes the tier again from the PR's diff and refuses a marker that claims a
lower one. A sync merge's review covers the difference from a clean merge only, and a sync merge
equal to the clean merge carries no tier; any difference is tiered as above. The merge check
confirms it is one: a `sync/<minor>-<sha10>` branch of this repository, into
`release/<minor>` of the same minor, whose head is a merge commit with exactly two parents, the
first on the release branch and the second the `main` commit its name carries, and it compares the
head's tree with `git merge-tree --write-tree` of those parents. Anything else,
whatever its name (an extra commit on top, another minor, `main` itself), is reviewed at its tier
and squashed.

### A PR that was only updated from its base

A reviewed PR into a release branch that is rebased onto the branch's newest commit, with its own changes identical, does
not need its specs run again. `git range-diff <old base>..<old head> <new base>..<new head>` must show every commit as equal (`=`).

- **Drift, typecheck and lint run on the new head,** and so do [the full runs](#the-full-runs).
- **A security change always gets the full checks again,** and its security review at the new head: a PR that touches a
  [security path](#security-paths), or that fixes a security problem in any other file.
- **The review's summary says which checks ran at which head,** in one line above the marker:
  `Checks: drift, typecheck and lint at <new sha>; specs at <old sha>, range-diff equal`.
- **A clash found on the branch after such a merge is counted in the release's ledger,** in the evidence of that PR's
  step. The rule is looked at again after two minor releases.

**The merge script does not support this rule yet, so it changes nothing today.** `merge-when-green.mjs` derives the full
check list at the new head and refuses a marker that leaves a spec out, and a marker never lists a spec that did not run
at the head it names. Until the script supports the rule, every rebased PR still needs its full list at the new head
([decision of 2026-12-23](process-decisions/accepted/2026-12-23-no-full-retest-after-a-pure-base-update.md)).

### Security paths

Most PRs merge with no per-PR human review, so changes that weaken what Publisher
enforces or keeps secret get three other controls:

- **Scans on every merge, and they gate the landing.** CodeQL and the Trivy scans
  (`security-scan.yml`, `image-scan.yml`) run on the pushes to a release branch, coalesced so every
  merge is covered by a run, not on its PRs. A red scan turns the branch red, so the [branch watcher](#the-branch-watcher) maps it to
  the squash that caused it and that squash is fixed or reverted; and the landing needs every scan
  passed on the branch's tip (section 3).
- **An agent security review.** A PR touching a path on the `SECURITY_PATHS` list in
  [`scripts/release/security-paths.mjs`](../scripts/release/security-paths.mjs) needs a fresh
  agent's security review ([its brief](../.claude/skills/security-review/SKILL.md)), posted as a
  comment with `<!-- security-review: pass @<full head sha> -->` naming the head. `merge-when-green.mjs`
  refuses a PR that has no such marker at the head being merged, on a release branch as on `main` (into `main`, the maintainer's approval of
  that head stands in). A marker posted after the merge does not repair it: the landing report counts it, but the change was
  on the branch unreviewed. The list covers access
  control (the gates, the SQL sites and what discovery shows), givens taken from requests,
  redaction, secrets and connection credentials, path traversal and the sandbox, the report write,
  CI and the release scripts that merge, mark or publish, the image, migrations, and the listener
  and MCP boundaries, and the factory gate's own files: `review-tier.mjs`, this list,
  `branch-watch.mjs`, the ledger, REVIEW.md, the `pr-review` and `release-run` briefs and this
  document. Gate files from PRs not merged yet are in `PENDING_SECURITY_PATHS`, which count already
  and move to the main list when they land. Additions follow the 24-hour default rule
  ([Decisions](#decisions)).
- **The release review reads them first.** The surface report opens with every security-path
  change, PR by PR (section 3).

A reported vulnerability is still handled privately by a person, as [SECURITY.md](../SECURITY.md)
describes, never on a release branch.

### What runs where

| Tier     | What runs                                                               | When                                                                        | Rough cost                                           |
| -------- | ----------------------------------------------------------------------- | --------------------------------------------------------------------------- | ---------------------------------------------------- |
| Quick    | Lint, typecheck, unit tests                                             | Each push to a draft PR                                                     | about 66 Linux minutes, about 24 minutes of waiting  |
| PR       | Full Linux CI, path-filtered, and the security scans                    | When a PR into `main` is ready, and each push after                         | about 237 Linux minutes                              |
| Local    | Drift, typecheck, lint, targeted specs, by the independent reviewer     | Each PR into a release branch, at the head it reviews                       | minutes on a dev box, no runner                      |
| Full     | `build.yml` and `connection-integration-tests.yml`, dispatched          | Each PR into a release branch, or its group, at the head it merges at       | as the PR tier                                       |
| Branch   | Full Linux CI, Playwright, scans, path-filtered suites, Windows, no Mac | Pushes to a release branch, coalesced: every merge covered, never cancelled | about 135 Linux minutes                              |
| Dry run  | The landing report against `main`, advisory; no suite and no gate       | Each push to a release branch                                               | a few Linux minutes                                  |
| Heavy    | Windows, the upgrade test, the hammer; the Mac tests on the final code  | After a risky PR merges, and at release (by hand)                           | about 150 Windows and macOS minutes, plus the hammer |
| Consumer | The consumer's load test and plan-diff against the release branch       | At the last heavy run before release                                        | about 20 minutes on a Linux test machine             |
| Release  | The release gates on the branch's tip, reused on `main` for the landing | At release                                                                  | the gates' own run                                   |

`build.yml`, `app-playwright.yml` and the scans start nothing for a PR into `release/**`, and run on
every push to `release/**`, coalesced: every merge is covered by a run. Only the `Release`
title check (and a labelled platform run) starts on such a PR, and nothing waits on it; what the merge waits for is
[the full runs](#the-full-runs), which are dispatched. The
path-filtered suites (`connection-integration-tests.yml`, `main-thread-regression.yml`,
`store-migrations.yml`, `skills-npm.yml`) run on the branch's push instead, on the same paths and
coalesced the same way, so the branch watcher reads them and their red holds the branch like
`build`'s. A red one of them left behind newer merges that never ran it is still held: the watcher
carries the failed check onto those merges until the suite reports again (`stickyFailures` in
`scripts/release/branch-watch.mjs`). It does this for every workflow that runs on only some of a
release branch's pushes (`PATH_FILTERED_WORKFLOWS`: these four, `upgrade-test.yml` and
`image-scan.yml`, which take `paths-ignore`, and `cross-platform-nightly.yml`, whose suite runs only on
a merge `scripts/ci/cross-platform-rules.json` matches); `release-branch-ci.spec.ts` fails when a path-filtered one is left
out. A re-run in progress of a red run keeps the
red; a re-run of a green or cancelled run is no verdict until it finishes. It reaches 100 merges back
for a red one. A verdict out of reach, a red commit past that, or a re-run going reads as pending with
`held`: merges wait, a `branch-fix` PR included. The watcher prints each held suite, the commit it waits on and the command
that clears it (`gh workflow run <file> --ref <branch>`), and after 60 minutes held it opens an issue
for the branch with those lines, commenting when they change. `warehouse-conformance.yml` runs on neither, and no
automatic run covers a release branch until the release gates take it (#2952). `cross-platform-nightly.yml` runs its
Windows jobs on a matching push, and both platforms by hand; its nightly schedule is off. The landing needs the release
gates on the tip ([section 3](#3-release)). `scripts/release/release-branch-ci.spec.ts` holds all of this.

Two cheaper checks are planned to run earlier, and neither is built yet. An OpenAPI breaking-change
diff runs on every PR, and its result must match the changeset level and a Consumers row in the
plan. The consumer generates its client from the spec and type-checks it against the release branch
on every merge.

Not used: a [merge train](process-decisions/accepted/2026-12-20-release-branches-replace-the-merge-train.md) (a human
approval per PR), a maintenance branch (every patch fix a backport) and GitHub's merge queue (breaking changes
reach `main` before the minor ships).

### Red runs on `main`

A release branch's red run belongs to its branch watcher (below), and a pull request's to its PR.
Every other red run, a scheduled workflow's or `build`'s on a push to `main`, opens or updates one
issue for its workflow, titled `CI: <workflow file> is red on main` and labelled `ci:red-run` and
`triage`, so the triage agent owns it. The workflow's next green run closes it. Three startup failures in a row on one event open an
issue too ([CONTEXT.md](../.github/workflows/CONTEXT.md)).

### The branch watcher

Each PR was tested on its own head, not on the branch's tip, so the branch's push runs test the combination, and an agent watches them:
`node scripts/release/branch-watch.mjs release/<minor> --act --worktree <scratch dir>`, run in the
background by the agent building the minor (the coordinator, in a release run) from the branch's
cut until it lands.

- **Branch CI is coalesced.** A run tests one tip and covers every merge since the last run. A
  running run is never cancelled; merges that land during it are picked up by the next run, which
  starts when it finishes (one group per branch, `cancel-in-progress` off: GitHub keeps one waiting
  run and drops the older).
- **It reads the runs.** It walks the branch's first-parent history (each squash and each forward
  merge is one commit there) and takes the newest commit whose checks finished: all passed is
  green, any failed is red, and a failed check being re-run still counts as failed. A cancelled or
  skipped check is no verdict, and `CodeRabbit` and the quarantined `(not required)` job never
  decide. Nor do a pull request's runs: the open landing PR's head is the branch's tip, so its runs
  report on the same commit, and one fails there by design until the upgrade guide is assembled.
- **Windows decides a platform run, and macOS never does.** Whether a Mac job is missing, waiting,
  running, cancelled or failed, on this commit or an older one, the branch is not red, pending or held for
  it. The watcher judges the macOS and Windows roll-up by the Windows jobs, as soon as they are done.
  Each of them must have run and passed; one that failed (or hit its time limit) stays red until that
  same job passes. The report names each Mac job whose last result is a failure, "for information", so that
  somebody looks at it: a Mac failure starts no bisect, no revert and no issue, and the final code
  [gets its Mac run](#mac-failures-that-do-not-hold-a-release).
- **On red it names the culprit.** For the failed checks it finds the newest older commit where
  those same checks passed. When every merge between is accounted for, the oldest failing one is
  the culprit. When the red run covered several untested merges, it bisects them automatically,
  one run at a time, on the workflow that failed: first the merge that touched the failing spec
  files, then the oldest first. A bisect run is a dispatch on a `bisect/<sha>` ref, deleted once the
  culprit is named.
- **A Windows failure is never blamed on the tip.** When the commits before a failing Windows run
  never ran that suite, there is no passing run to bisect from: the watcher reverts
  nothing, opens a `branch-fix` issue for a person, and stops. The same holds for any red with no
  passing run within reach.
- **Merges into a red branch are held.** `merge-when-green.mjs` reads the same state and holds every
  PR into the branch (it waits, and merges once the branch is green again) except a sync merge
  or a PR labelled `branch-fix`. The red state is the hold: there is no label to set or clear.
- **A fix agent gets 30 minutes** (`FIX_WINDOW_MINUTES`, at the top of the script) from the moment
  the culprit is named, to land a fix-forward PR into the branch, labelled `branch-fix` and reviewed
  like any other. If a push run on a later commit is still going at minute 30, the revert waits for
  it to conclude: the fix may be in it. The fix needs [the full runs](#the-full-runs) on its head, and so does the revert.
  They often take longer than the window, so start them when each PR opens: the one that is ready first merges.
- **Then the script reverts.** Still red, it opens a revert of the culprit as a `branch-fix` PR into
  the branch (`git revert -m 1` for a merge commit, a plain revert for a squash, made in the scratch
  worktree), which the agent merges as any PR, after its own full runs. A revert that does not apply cleanly is
  left to a person, with the worktree cleaned. If the branch turns green while the revert PR is
  open, the script closes it with a comment. Once a revert has merged and the branch is green, it
  reopens the original PR: a new PR from its branch, recreated at the original head if it was
  deleted, with a comment carrying the failing job's link.
- **A known flake is rerun once first.** A failing spec an open `ci:flake` issue names by its full
  path gets one rerun and one sighting on the issue before the red counts as a break
  ([Flakes](#flakes-are-diagnosed-before-a-rerun)).
- **It survives a restart.** What it has done (bisect runs, flake reruns, posted issues, open
  reverts, PRs to reopen) is kept in a JSON file under the clone's git directory (`--state` names
  another), and each action also checks GitHub first, so a restarted watcher neither forgets nor
  repeats one.
- **The backstop: 3 hours.** A branch still red 3 hours after the earliest suspect merged
  (`RED_PAUSE_HOURS`) stops the watcher, which posts for the maintainer and exits 1; merges stay
  held.
- **The landing needs green at the tip** (section 3), and that includes the release gates.
  On the landing PR the newest run of each check name counts, and the PR's own runs share the
  tip's commit: they test the same tree once the last sync merge is in.

### Flakes are diagnosed before a rerun

- **Before rerunning a failure an agent believes is unrelated to the change**, it opens or updates
  a `ci:flake` issue with the run link, the failing test and the error excerpt.
- **A second sighting** of the same test appends its link to that issue.
- **Two sightings within 7 days** make it a fix to start at once, owned by the test's owner.
- **The exception:** a run that failed while `main` or the branch was red is rerun with a link to
  the fix that turned it green, and needs no flake issue.

The [branch watcher](#the-branch-watcher) does the same before it treats a red as a break: when an
open `ci:flake` issue names a failing spec by its full path (from the failed job's annotations), it
reruns each failed run once, records one sighting on that issue, and counts the fix window from the
rerun.

### Windows hazards

Linux CI does not see a path or line-ending bug, and the release gate's Windows run found #2918's only
after it reached `main`. One rule decides what is platform-sensitive in both lanes:
`scripts/ci/cross-platform-rules.json`, applied by `scripts/ci/cross-platform-match.mjs` (path globs
such as the scaffolder, shell scripts and compared fixtures, and patterns over the changed lines of code
files: paths compared as text, file URLs, links, processes and signals, permissions, renames and syncs,
DuckDB `ATTACH`, wall-clock limits; each rule names the release-gate failures it comes from).

- **A PR into `main`.** The workflow's `select` job labels a ready PR whose diff the rule matches
  `cross-platform`, for display only: removing the label opts nothing out, and a person may add it
  to ask for the run. The macOS and Windows suite does not run on the PR's pushes. It runs once per
  flagged PR, on its reviewed head: `merge-when-green.mjs` pins the head, runs the same rule on the
  PR's diff (refusing the merge when it cannot), and for a match or a label finds
  `Cross Platform Tests / Platform: (macOS, Windows)` on that commit. With none, it dispatches
  `cross-platform-nightly.yml` on the PR's branch: at the pin, beside that head's Linux CI, when the
  independent reviewer's `review` pass marker names the full pinned sha, and otherwise once Linux
  passes, so an unreviewed head never takes a macOS slot early. It then waits, timing out `--wait-timeout` after the dispatch if no run starts. A push voids the
  review, and so the run; it merges only on a pass at the pinned head, or on one that lacks only Macs that
  [never ran](#mac-failures-that-do-not-hold-a-release), refuses on a failure (any other
  cancelled run included), and a pass at an older head counts for nothing. The label, the check's name and its verdict on one commit are `markers.mjs`'s
  (`PLATFORM_LABEL`, `PLATFORM_CHECK`, `platformAtHead`, through the shared `checksVerdict`). A
  fork's branch cannot be dispatched: push its head to a branch here first.
- **A release branch.** A push run whose diff, from the commit of the last push run that passed, the
  rule matches also runs the Windows suite, as does one with no passed run before it. A run counts as
  passed here when every job of the Windows suite did. It runs no Mac, and its roll-up is named
  `Platform: (Windows)`, not `Platform: (macOS, Windows)`, so no gate or landing reads it as a Mac pass.
  The final code's Mac tests are started with the release gates (section 3).

And the drift tier (`bun run test:drift`) runs `scripts/ci/windows-hazards.mjs` over `packages/*/src`
and the specs. It flags a `path.relative`, `path.join`, `path.resolve`, `path.dirname` or
`fileURLToPath` result compared with or split on a `"/"` string without normalizing, a `.split("\n")`
on file or process output (read just above, held in a name assigned it earlier, or returned by a
helper in the file), and a hard-coded `/tmp` handed to the filesystem. A safe hit stays in its
`ALLOWED` list with a reason.

### Runner load

Runners are shared by every PR, `main` and the gates, so CI spends them only on the newest work
([.github/workflows/CONTEXT.md](../.github/workflows/CONTEXT.md#runner-load) has the mechanics):

- **A superseded run on `main` is cancelled.** When `main` moves, the older commit's Linux suites,
  connection tests and scans stop and the newer commit is tested.
- **The release gates run on release candidates only**, never on a push: a release
  branch's tip and its landing commit, for a minor or a patch, each dispatched with
  `gh workflow run release-gates.yml` ([section 3](#3-release), [the patch flow](#the-patch-flow)).
  A started gate run is never
  cancelled. So `main` gets no macOS, Windows, main-thread or upgrade run between candidates: a
  platform break or an upgrade break that merges is found at the next candidate's gate run, not
  at its merge. What covers the gap is the flagged patch PR's macOS and Windows run before it
  merges ([#2939](https://github.com/malloydata/publisher/pull/2939)), and on a
  release branch its own CI and the heavy tier.
- **A documentation-only change skips the suites.** Every required check still reports, so the PR
  can merge; a doc a spec reads (`CHECKED_DOCS` in `scripts/ci/docs-only.mjs`) and Markdown under
  `skills/`, `packages/` or `examples/` are not documentation-only and run everything.
- **A draft runs the quick tier only.** Marking it ready starts the full run on the same head.

### For PR authors

- Open the PR against `release/<minor>`, not `main`. A fix for a patch goes to the
  patch's own branch ([the patch flow](#the-patch-flow)).
- Give a new store migration the next number you see. It is settled when the PR merges
  ([section 2](#2-build-the-release-branch)).
- From 0.30, add your upgrade note as your own file under `docs/upgrading/<minor>/`, never to the
  guide ([one file per entry](#one-file-per-entry)). 0.29.0 and older guides keep today's form: add
  your row to `docs/upgrading-to-<minor>.md` itself, under its existing sections.
- Keep a PR as a draft until its full review is done. A draft into `main` runs the quick tier
  only; on a PR into a release branch nothing starts by itself: dispatch [the full runs](#the-full-runs) on its final head.
- Run `bun run test:drift` before every push, beside the specs for what you changed. It runs the
  specs that cross-check the whole codebase (code maps, ratchets, generated references, goldens, the
  API and MCP surfaces, doc links), which fail when a file they do not name changes without updating
  them, so a targeted run misses them. It takes under a minute locally, and the quick tier runs it too.
- Stack a PR on another only when it needs that code.
- Batch fixes into one push: each push voids the review markers, and needs a delta review.
- On a PR into `main`, the `cross-platform` label comes from the rule; add it yourself for a
  platform-sensitive change it misses (processes, signals, file paths, links or locks). macOS and
  Windows then run once, on the reviewed head. A PR into a release branch gets no such run: the
  branch's push run after the merge runs them when the rule matches.
- A change to a wire field, reason value, message text or default needs a row in the plan's
  Consumers part, even when it looks harmless. A consumer may classify some failures by message text
  and forward only known reason values.

### One file per entry

**On a release branch from 0.30, add your own entry file. Never edit a shared list, table or guide.**
Two PRs that edit one page conflict, so each merge would make every other one rebase and be reviewed
again. A generator assembles the page. 0.29.0 and older guides keep today's form, edited by hand.

| Page                                       | Add instead                                                                         | Assembled                                                                                       |
| ------------------------------------------ | ----------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| `docs/upgrading-to-<minor>.md`, from 0.30  | `docs/upgrading/<minor>/<pr>.md` ([format](upgrading/README.md))                    | once, before the landing: `node scripts/release/upgrade-guide.mjs <minor> --write` ([section 3](#3-release)) |
| the process-decision logs                  | `docs/process-decisions/<log>/<name>.md` ([format](process-decisions.md#adding-an-entry)) | never committed: `node scripts/release/process-decisions.mjs` prints them                       |
| the release notes                          | a changeset in `.changeset/`                                                        | at release                                                                                      |

Do not commit the assembled upgrade guide with your entry while the branch is open.
`upgrade-guide.mjs --check`, in `test:drift` and the docs checks, refuses an entry it cannot read and
a committed guide that differs from its entries. A shared
page with no entry form yet, such as `docs/api-overview.md`, is still edited in place: change only
your own lines.

Unchanged: independent review, changesets deciding the version, the release gates and the
`hold-release` label, and patch releases merging one PR at a time.

### Heavy test jobs

From 0.31.0, every heavy test job has an owner, a time limit and a priority, listed in part 8 of the
plan (in the ledger, for a patch). A heavy job is a load test, an engine comparison, a run of the
heavy tier, or a full suite run on a shared machine. From a minor's first day, a full suite run is split over four
runners; no script in this repository does the split yet. The owner reads the result and stops the job
at its time limit. When two jobs want the same machine or runners, the higher priority goes first:

1. the final checks of a release;
2. fixes in review;
3. work for later releases.

Start a job on a shared machine through
[`scripts/dev/spec-slot.sh`](../scripts/dev/spec-slot.sh). It stops the
processes the job leaves in its process group. Containers the job started are the owner's to stop.
The owner sets `SPEC_SLOT_TIME_LIMIT` to the job's time limit, in seconds (three hours if unset).
The script does not know priorities: the job with the lower one waits until its owner starts it.
The script's header has the details.

## 3. Release

Every PR had its agent review, so a minor's second human review covers the release branch as a whole,
once, as the review of the PR that lands it on `main`.

1. **Open the landing PR**, `release/<minor>` into `main`, after [the sync merge of `main`](#2-build-the-release-branch), so
   it has no conflict. Its body links the three things the review reads. First, from 0.30.0, a PR
   into the release branch assembles the upgrade guide
   (`node scripts/release/upgrade-guide.mjs <minor> --write`). `merge-when-green.mjs` reads the guide
   and its entries from the landing's pinned commit, whatever the checks say, and refuses the landing
   when the guide is missing or stale. An entry added after that runs `--write` in its own PR.
2. **The surface report.**
   `node scripts/release/surface-report.mjs <prevTag> origin/release/<minor> --out surface.md`,
   with `<prevTag>` the newest release the branch contains, attached to the PR. It opens with every
   [security-path](#security-paths) change, PR by PR, then lists every consumer-contract surface
   change across the minor (the REST and v1 specs, MCP tools, settings, codes, reasons, messages,
   deprecations, migrations, the errors golden), the same surfaces the patch gate reads, each to be
   intended and to carry its upgrade row and Consumers row.
3. **The release notes and the upgrade guide**, read as a whole, with a report of scope delivered and
   deferred against the plan, every deviation, and the decision log. From the agent reviews it lists
   each PR that departed from the plan or touched public API, a removal, a security property or a
   consumer contract, so the review is spent there.
4. **Scripted checks.** The branch is green at its tip: every check of the tip's push run, the
   security scans, and the release gates (`Gate (Windows)`, `Gate (main thread)` and
   `Gate (upgrade)`, `GATE_CHECKS` in `merge-when-green.mjs`) passed on that commit (after the last
   sync merge, dispatch them: `gh workflow run release-gates.yml --ref release/<minor>`).
   GitHub does not list a dispatched run among a pull request's checks, so `merge-when-green.mjs` reads
   the gates from the runs of `release-gates.yml` on that commit. Of each gate job the one that started
   last decides, so re-running one job of an old run renews no other result, and a check of the same name
   from anywhere else counts for nothing. A gate that a run reused is read from the run that its posted
   roll-up names, and waits when there is no such roll-up. The image scan must pass on every platform
   `image-scan.yml` lists.
   `merge-when-green.mjs` refuses the landing otherwise. It waits for no Mac, and names each Mac job that
   [has not passed](#mac-failures-that-do-not-hold-a-release). That run is the release's gate run: off
   `main` it posts no marks, but it records its result, and the landing commit, which has the tip's
   tree, is marked from it. The last heavy run is green on the branch's head. Every breaking
   changeset has an upgrade row. Every register entry due is removed. Every consumer confirmation is
   recorded, or listed as a hold on Credible's bump.
5. **The approval.** The landing PR is approved at its head by an engineer who wrote no commit on the
   release branch. Agents push as the maintainer, so the maintainer approving is the author
   approving. The exception: when no other eligible engineer can, the maintainer may approve, only
   with the independent agent review's summary posted on the PR (with
   `<!-- review: pass @<full head sha> -->`), and each such approval is logged before the landing as
   its own file, `docs/process-decisions/exceptions/<pr>.md`
   ([how to add one](process-decisions.md#adding-an-entry)). `merge-when-green.mjs` checks both: a
   non-author's approving review at the head, or the maintainer's approval, the marker and the PR's
   exception file on `main`. An approver or marker counts only from someone with write
   access, and a commit's `Co-authored-by` trailers count as its authors. The exception path rests
   on trust: agents post as the maintainer, so nothing in the tooling can tell the maintainer's own
   approval from an agent's. That is why the log is code-owned and on the security paths, and why
   each use is a file a person can audit. A patch's landing (`release/<x.y.z>`, z above 0) takes the
   maintainer's approval and the marker at the head with no exception file: that approval is the
   patch's only one, and the comment on the landing PR is its record. The branch's name alone does not
   make a patch: `merge-when-green.mjs` refuses the landing, whoever approved it, when a commit on the
   branch has a breaking title (`!`) or a changeset it adds or changes is above `patch`, or when the patch goes past
   [a patch's limits](#limits) without the maintainer's recorded yes. An edited or
   hidden approval comment never counts, here or for a code-owned path, because anyone with write
   access can edit it; post a new one instead.
6. **Land it.** Set `hold-release`, then `merge-when-green.mjs <landing PR>`: it lands the branch as a
   **merge commit** (`gh pr merge --merge --admin --match-head-commit <sha>`; `LANDING_METHOD` in the
   script), so each PR's squash keeps its title, number and revertable diff on `main`, and bisect
   reaches it. `main`'s ruleset merges through a squash
   merge queue, which the admin flag bypasses on purpose, since the queue would squash the whole
   minor into one commit. Then dispatch the release gates on the landing merge commit:
   `gh workflow run release-gates.yml --ref main -f commit=<merge sha>`. It has the tip's tree, so
   the run reuses the tip's gate run and marks the commit in minutes, running no suite again
   (`gate-reuse.mjs`); a gate whose tip result cannot be reused (the upgrade gate, when npm's
   `latest` moved since) runs again. Once the three marks pass, the maintainer lifts the hold and
   dispatches the release with `-f commit=<the landing's sha>` to cut the minor. The release branch
   may be deleted on merge, so the planner does not need it: it reads the landed commits from the
   merge itself (`<merge>^1..<merge>^2`), and with the branch gone it accepts the landing only when
   the landing PR's head (`refs/pull/<n>/head`) is exactly the merge's second parent.

**The landing report.** `node scripts/release/landing-report.mjs <minor or patch>` builds the landing PR's
body for `release/<minor>` into `main` from GitHub and git; `--patch <version> <prev-tag>..<commit>`
builds the same report for a patch on `main`. It opens with **Flagged for the maintainer**:
[security-path](#security-paths) changes (`security-paths.mjs`), annotation- and API-surface changes
(the `.github/CODEOWNERS` patterns), migrations, changes under `.github/`, and named exceptions
(from `--exception`, and the ledger's `waivers` with `--ledger`). The maintainer reads that section
rather than every diff. Then come the PRs (security-path, then surface, then the rest, each with its
review marker's verdict, tier and checks), reverts, fix-forwards and sync merges, migrations with
their final numbers, changesets and upgrade rows, and the CI runs and gate marks on the tip (a
patch reads the commit statuses the gates post on `main`; off `main` the gates post none, so a
release branch reads the `gate-marks` record of the newest completed run of `release-gates.yml`,
listed by that file and not by its name, on its tip, trusted only when it names the tip's tree. That
run settles the marks even when it failed or was cancelled, and the report says so; an older
passing run never stands in for it, so re-run the gates). It reads
the merge guard's markers (`markers.mjs`), from the same authors: a PR needs a passing
`<!-- review: … -->` marker naming its merged head, and a security-path PR a passing
`<!-- security-review: … -->` one. A sync merge is recognised by its `sync/<minor>-<main sha10>` name
for this branch's minor and its shape (one commit of its own, a merge whose second parent is that
main commit), and is clean when `git merge-tree` of its two parents gives its tree, the same check
`merge-when-green.mjs` makes before it exempts one; the PR body is never read for this. A clean sync
needs no review; any other needs a passing review marker at its head.
A batch record (below) stands in for both markers of the PRs it names. A commit is a PR's squash
only when GitHub's merge commit for the PR its subject names (`(#N)`) is that commit; the subject
alone is a claim. PR titles and commit subjects are escaped in the output, so none can plant a marker. The
report exits 1 listing the gaps (a PR without its markers, a batch record refused, a sync with an unreviewed resolution, a
sync whose merge into the branch is not the clean merge, a first-parent commit that is neither a
PR's squash nor a sync's merge, a PR number two commits name, a PR merged into the release branch
that no first-parent commit is the squash of, a commit without a DCO sign-off, a tip whose latest
CI is not green, a gate mark missing or failing, a release branch's tip that does not merge cleanly
into `main`); otherwise 3 (`flagged for the maintainer`) when anything
is flagged and 0 (`nothing flagged`) when nothing is. For a release branch it also names the open
landing PR, or says none is open, and says when the release gates have not been dispatched for the
tip. A gate run is never CI to the report: its verdict is its marks. The output is public. `--private-out <path>`
writes a private appendix, the consumer rows (`--consumer-rows <path>`) and scan counts, to a local
file only, never to GitHub.

**The batch record.** No new batch is made: [groups](#groups-tested-once) replaced them. The report still reads the record of an
older one. Those PRs were stacked on one another and checked once, together, on
the combined commit, so no run exists at each PR's own head for a marker to name. One comment records
the batch instead. It is the whole body of a comment on the batch's last PR, by an author whose marker
would count, one line per PR in merge order (`formatBatchRecord` in `markers.mjs`):

```text
Batch record (release/<minor>): checks ran once, on the combined commit, not at each PR's head
commit <full sha the checks ran on>
tree <that commit's full tree sha>
#<PR> reviewed <full head sha its review read> merged <full head sha it merged at> security <none|pass>
#<PR> reviewed <full sha> merged <full sha> security <none|pass>
checks drift=pass,typecheck=pass,lint=pass,spec:<path>=pass
```

Only the maintainer's main session posts one, as with markers, and only the landing report reads it:
`merge-when-green.mjs` still needs each PR's own markers. The report counts it only when all of this
holds, read from git and GitHub:

- Each PR merged into this branch as a squash, at the head the record names, one straight after
  another in the record's order.
- The tested commit is on GitHub with the tested tree, and the branch's tree after the batch's last
  squash is that same tree.
- Each PR has its own passing review marker naming the full reviewed head, and GitHub's timeline shows
  that the PR had that head.
- Each PR whose squash changes a [security path](#security-paths) says `security pass`, and has its own
  passing security-review marker at the reviewed head.
- The checks include every one the batch's whole diff derives (`review-tier.mjs`), and all passed; a
  spec file that ran no test says `skipped`.
- No review or security-review marker at a reviewed or merged head, or at the tested commit, says
  anything but pass, and neither does a PR's newest marker of each kind, whatever head it names.

Otherwise the record is a gap and covers no PR, so each one needs its own markers. The newest record
on the PR decides, and one not in the exact form voids the older, as does a comment that begins
`Batch record withdrawn`. A withdrawal stays a gap until each PR has its own markers at its merged head
and both the withdrawal and the record are hidden; hiding the withdrawal alone brings the record back.
Two things are the poster's word:
that the merged head is the reviewed change moved onto the new tip, and what the check run concluded.

**The landing dry run.** Each push to a release branch, `release/<minor>` or a patch line's
`release/<x.y.z>`, runs [`landing-dry-run.yml`](../.github/workflows/landing-dry-run.yml): the
landing report for that branch, `landing-report.mjs <line> --dry-run`, so a problem surfaces at the
merge that caused it rather than at the landing.
- **It runs no gate and no suite.** The branch's own CI runs its suites, Windows among
  them on an OS-sensitive push ([Windows hazards](#windows-hazards)); the dry run reads those runs at the tip as they
  stand, still going or done, and never reruns or waits for one. It reads the release gates' record
  the same way and never dispatches them: until they are dispatched for the candidate, the report
  says so and lists the marks as missing.
- **Against the landing PR, or the tip.** It names the branch's open landing PR into `main`, or
  says none is open, and checks that the tip merges into `main` cleanly (`git merge-tree`); a
  conflict is resolved by a sync merge before the landing.
- **The report goes to the job summary.** The job fails only for what blocks the landing now: a
  conflict with `main` or a `git merge-tree` error, each reported as what it is (exit 1), or a
  report that did not run. Every other gap (a marker missing,
  CI still running, the gates not yet dispatched) and anything flagged exits 3, and passes; nothing
  at all exits 0. It posts no commit status.
- **It is advisory.** No ruleset requires it, and the branch watcher and `merge-when-green.mjs`
  leave its check out (`IGNORED` in `branch-watch.mjs`): no revert on the branch fixes a conflict
  with `main`. The landing still needs its own green tip, gates and report (above).
- **One group per branch.** A started run is never cancelled, as for the branch's other push runs;
  a newer push replaces only a run still waiting, so the newest tip is always reported.

The rules that keep this safe:

- `main` stays releasable as a patch until the minor ships.
- Nothing reaches `main` from a release branch but the landing, after the release review.
- Conflicts with `main` are resolved in the sync merge, so the landing itself has none.
- No merges to `main` while a release runs: a merge during the run can abort it.
- A release refuses a landing it cannot verify. The release readers (`scripts/release/git.mjs`)
  read a merge that names `release/<minor>` as the branch's PRs only when it comes from
  `malloydata`'s branch, its second parent is on `origin/release/<minor>`'s first-parent line and
  not already on `main`, and its tree is the clean merge of its parents, as
  `git merge-tree --write-tree` computes it (git 2.38 or newer). A landing that fails any check, a
  merge with a conflict resolution or a change of its own among them, fails the release's planning
  step and the gates' preview, naming the commit and the check. To recover, redo the landing as a
  clean merge of the release branch, or fix the problem on the branch (a PR, or a sync merge for a
  conflict) and land again.

**The repository settings the landing needs.** The repository allows merge commits
(`allow_merge_commit` is `true`), because sync merges and the landing are merge commits. `main`'s
rulesets allow two merge methods, `merge` and `squash` (rebase is off), and `main-1` does not
require linear history, which would refuse a merge-commit landing. Every other PR into `main` stays
a squash: `merge-when-green.mjs` refuses a merge commit into `main` unless the decision is a
release-branch landing, and the merge queue's method is squash.

### Roll out

A release is done when it is healthy in every downstream deployment, not when it is tagged. The
downstream consumer takes it in one bump PR and moves it through its own stages, each with a
validation, a watch window, a promoter and a rollback trigger. Its steps and signals are rows in the
plan and the ledger. The stages, signals and runnable queries live in the consumer's runbook, not here.

A Publisher release does not move a downstream consumer. Each consumer pins its version and may hold
at the previous release until its own prerequisites are met.

A release that rebuilds stored tables is paced per deployment, so a cold rebuild never hits every
warehouse at once. The plan states the expected warehouse cost and the rollback floor: the oldest
release that can still serve what this release wrote.

The upgrade gate (`publisher/upgrade`) proves the floor as well as the upgrade. After the commit's
build has served and rebuilt what the last release built, the gate stops it and starts the last
release again on the same server root and data: the store after the new build's migrations, run
records, manifests and stored tables. That release must reach `serving` with no load errors, read
the package and every run record, and answer every probe with an answer it could have given,
never an error. A failure fails the gate, and its description says so. The plan declares its floor on a line of its own in part 9, `Rollback floor:
vX.Y.Z`. On a `release/<x.y>` branch, where the gate also runs on
each push, it reads every plan between the last release and `x.y.0`. When the highest of their
floors is above the last release, the downgrade is skipped, and the gate's description and job summary say which plan declared it. On `main`
no floor applies and the downgrade always runs: `main` ships patches of the line npm's `latest` is
on until the minor lands, and a patch must stay readable by the release before it.

Close out: the agent records costs, closes the milestone, files follow-ups, and writes a short
retrospective of what the plan missed. That feeds the next plan's rubric.

### Process review

After every significant release, the agent proposes improvements to this process. A significant
release is every minor, and any patch that hit friction on the way: a red `main` after a merge, a
re-approval, a broken or bypassed check, a rule exception, or a step that had to be redone. The
agent lists what cost time, from the ledger and the release's PRs, and brings each proposed change
to the maintainer as one decision with a recommendation. An accepted change lands in this document,
the agent rules or the tooling the same day; a declined one is recorded with its reason, so it is
not proposed again without new evidence. Both are recorded in
[the decision log](process-decisions.md#adding-an-entry), with the evidence that would reopen each. Agents also propose a fix between releases when an
incident costs a release time, rather than waiting for the review.

### Review cases

Every revert, escaped defect and review miss becomes a review case: one file in
[`.claude/review-cases/`](../.claude/review-cases/README.md) with the diff that carried the defect,
the miss's class, the finding a correct review makes at its `path:line`, and the control now
guarding it. The steps are the `pr-review` skill's
([When a review misses](../.claude/skills/pr-review/SKILL.md#when-a-review-misses)), and the
service repository keeps its cases in the same shape.

An agent role is trusted by its record: how many cases it catches when replayed at each case's
`head_sha` (`node scripts/release/review-cases.mjs check <dir>` scores a replay), and how its live
work holds up. A role whose record
slips on the cases gets a narrower brief or a stronger model tier, and a case it keeps missing gets a
control of its own.

## 4. Patch releases

A fix or a small addition merges when it is ready, unless a minor's scope is closed, and ships with the next release.
No patch is cut for it alone. The rules for cutting one
([decision of 2026-12-25](process-decisions/accepted/2026-12-25-patches-only-for-serious-problems.md)):

- **While a minor is within about three days of its [target date](#1-plan-the-release), no patches.** Fixes go
  to the minor's branch while its scope is open; once it is closed, only blockers do. The only exception is a
  patch the maintainer asks for by name, so an agent that finds a serious problem in those days tells them the
  same day, privately if it is a security problem.
- **Otherwise, only for a serious problem:** wrong data, an access hole, or a server that crashes or
  won't start.
- **After two failed review rounds,** the author simplifies the fix or it moves to the minor. A round
  fails when it finds a must-fix.

They do not change the level of a title or changeset. A person can stop any patch.

### Where issues come from

- **Rollout checks.** A check that breaches its threshold in any rollout stage opens an issue
  labelled `regression`, with the stage, the version and the evidence.
- **Reported issues.** Anyone can file one on GitHub. The bug-report form
  ([#2796](https://github.com/malloydata/publisher/pull/2796)) requires the Publisher version and how
  it is run, so a report can be reproduced and matched to the release that fixes it.

A triage agent runs daily over new issues. It labels each one, removes duplicates, and reproduces
the report on the reported version and on `main`. When something is missing, it asks the reporter
once, labels the issue `needs-info`, and closes it after 14 days without a reply.

Before a patch plan is written for an issue, the agent answers four questions on it, with evidence:
does it really happen, who does it hurt, what is the case against fixing it, and is the fix safe on
the versions we still support. When it judges an issue not worth fixing, it recommends closing or
holding it, and a person decides. Step 5 of the
[`patch-triage` skill](../.claude/skills/patch-triage/SKILL.md) has the questions and where each
finding goes. A fix that passes the patch gates goes in a patch only when it is for a serious problem and
the rules above allow one. Any other ships with the next release.

### The patch flow

1. **Patch plan.** The agent records the issues in scope, each fix, its regression test and the
   rollout check that will confirm it, as steps in a `release-state/<version>` ledger. It starts
   with the same "People do" list as a minor's plan: each step only the maintainer can take, when,
   and what the agents wait on, or `none`. Patches need
   no plan review unless a fix touches an ask category. A patch is always built on its own
   release branch, `release/<x.y.z>` (such as `release/0.28.7`), cut from `main`
   ([decision of 2026-12-21](process-decisions/accepted/2026-12-21-a-patch-is-built-on-its-own-release-branch.md)).
2. **Fix.** One PR per issue. The test that reproduces the report is written first and fails before
   the fix, shown in the PR's "Red first" section and re-run by the reviewer at the base and the
   head ([section 2](#2-build-the-release-branch)). Each PR gets one full independent review and the checks of the
   branch it merges into; into `main`, that includes Windows and macOS if it is platform-sensitive.
3. **Merge.** A fix PR merges into the patch's branch under the rules of
   [section 2](#2-build-the-release-branch), and its changeset is a patch. A security fix needs its code
   review and its separate security review there. PRs merge one at a time.
4. **Land, announce, then release.** The patch's branch lands on `main` as a minor's does
   ([section 3](#3-release)): gates on its tip, a landing PR, its approval, a merge commit. **That approval is the patch's only
   one** ([decision of 2026-12-22](process-decisions/accepted/2026-12-22-a-patch-needs-one-approval-at-its-landing.md)).
   Before asking for it, the agent runs `node scripts/release/patch-landing.mjs <x.y.z>`, which checks the patch gate and the
   limit of five fixes ([Limits](#limits)). On exit 1 the patch is changed, or the maintainer is asked about that exception first;
   `merge-when-green.mjs` runs the same check and refuses the landing. The agent also runs `node scripts/release/landing-report.mjs <x.y.z>`: exit 1 means
   a gap to close first; exit 3, something is flagged; exit 0, nothing is. The request opens with
   everything flagged, security fixes included. That report covers the branch only, so the agent
   also runs `landing-report.mjs --patch <x.y.z> <prev-tag>..<the main commit the branch contains>`, for
   the fixes already on `main` that the patch ships. What it flags joins the list, and a PR it finds
   without its markers is a gap to close; CI and gate marks are read at the branch's tip instead. The approval names the landing PR's
   head: if any code changes after it, ask again. When the approver is the maintainer,
   `merge-when-green.mjs` also asks for the review marker at that head, and for no exception file. It
   refuses a branch that carries a breaking title, a changeset above `patch`, or more than the limits allow
   ([section 3](#3-release), step 5). After the landing, the agent
   dispatches the release gates on the candidate commit, that merge commit on `main`, where they
   run in full again (`gate-reuse.mjs` reuses only runs of `main` and `release/<x.y>`):
   `gh workflow run release-gates.yml --ref main -f commit=<full sha>`. No push starts them. Once
   its three marks pass, the agent records that commit's full sha in the ledger, as the
   `outputs.commit` of its `gates-on-main` step. A patch releases when its gates are green on
   that commit ([no Mac holds them](#mac-failures-that-do-not-hold-a-release)) and
   the release is announced on #2227. Then a
   repository admin lifts `hold-release` and dispatches `release.yml` with `task=release` and
   `commit=<that sha>`, with no waiting window; the hold goes back on as soon as the release is
   confirmed. The plan
   refuses a commit that is not on `main`'s first-parent line since the last release, or that lacks
   the three gate marks (unless `skip_gates`); a dispatch while `hold-release` is set, or while an
   older tagged release is unfinished, fails rather than releasing something else. The patch's
   notes and version count only the changes up to that commit, and a later merge waits for the
   next patch or minor.
5. **Confirm.** The agent watches the Mac tests of the release to their end and fixes what fails
   ([how](#mac-failures-that-do-not-hold-a-release)). The rollout checks for the fixed issues run as for a minor. When they pass, the
   patch agent hands each issue to the rollout agent, which closes it with a link to the release and
   tells the reporter.
6. **An open release branch gets the patch later,** with
   [the sync merge at the end of the minor](#2-build-the-release-branch), a step of the minor's ledger.
   That step, `sync-release-branch`, runs `node scripts/release/sync-release-branch.mjs <minor>`. It branches `sync/<minor>-<main's sha10>` from `release/<minor>`, merges
   `origin/main` into it with `git merge --no-ff` (never a rebase), runs
   `renumber-migrations.mjs` with that main commit as `--base`, `bun run test:drift` and `bun run typecheck`,
   pushes with an explicit refspec, and opens a PR into `release/<minor>` titled `chore(release):
merge main (<patch version>) into release/<minor>`. The body says what the gates will: it is
   marked "clean merge, no review needed" only when the merge commit is the clean merge of its
   parents (`git merge-tree`); otherwise (a renumber, a resolution) it is marked "independent
   review of the resolutions required" and lists every file the commit differs from that merge in
   (`git diff <merge-tree> HEAD`). On a conflict the script stops (exit 4) and leaves the
   conflicted merge in the working tree; the agent resolves and stages it and runs the script again
   with `--finish`, which refuses unless `MERGE_HEAD` is still the main commit the sync started
   from (or the merge was already committed outside the script, with that commit as its second
   parent), and that PR also lists the conflicted files. The script keeps its state until the PR is
   open, so a failure at any later step (the renumber, the commit, a check, the push, the PR) is
   resumed with `--finish`; a new start is refused while one is in progress, and a start for a main
   commit whose sync PR is open reports that PR. A start is refused while the sync branch is left
   locally, or on `origin` from a sync PR closed unmerged. The
   step is done with the PR's number (`ledger.mjs done sync-release-branch --pr <n>`). The script
   refuses to start while the repository's `allow_merge_commit` setting is off, and its branch has
   no upstream. A fix to a sync goes in the merge commit itself, amended before the first push
   (`git commit --amend --no-edit`), then `--finish`, which checks, pushes and opens the PR: a second
   commit makes the PR something other than a merge of `main`, so it is reviewed and squashed like
   any PR.
7. **Review the process.** If the patch hit friction, the agent runs the
   [process review](#process-review) before the next patch starts.

### Mac failures that do not hold a release

**No merge into a release branch, landing or release waits for a Mac,** patch or minor. A Mac job that waits, runs, got no
machine, was cancelled or failed holds none of them. Windows, Linux, the upgrade test and the main-thread check must
still pass, a Windows job that never started holds, and publishing still needs the maintainer's yes
([merges](process-decisions/accepted/2026-12-28-macs-do-not-hold-merges-into-a-release-branch.md) and
[landings and releases](process-decisions/accepted/2026-12-28-a-release-does-not-wait-for-the-mac-tests.md), decisions of
2026-12-28).

- **The Mac tests run once per commit the gates test.** The gate run starts them on that commit, as a run of their own,
  [`release-macs.yml`](../.github/workflows/release-macs.yml), so the gates end and post their marks without them. A gate
  run that reuses an earlier one's platform gate starts none: that run's Mac tests are the ones of this code. So a
  minor's landing commit runs none of its own, and a patch, whose landing commit is gated afresh, runs them on its
  branch's tip and again on `main`.
- **Each Mac job that has not passed is named** as running, waiting, missing, cancelled or failed
  (`scripts/release/unavailable-macs.mjs`): in the description of the `publisher/cross-platform` mark, in what
  `merge-when-green.mjs` says of a landing, and in `release.yml`'s warning. No `skip_gates` is needed.
- **The coordinating agent watches them, after the release too,** until each Mac job has passed on that code:
  `gh run list --workflow release-macs.yml`, then `gh run watch <id>`. One that got no machine is run again
  (`gh run rerun <id> --failed`). For one that failed, the agent opens the fix at once, and it ships by
  [the patch flow](#the-patch-flow). A test that is only unreliable is
  [diagnosed first](#flakes-are-diagnosed-before-a-rerun).
- **Look at a Mac failure the branch watcher names** before the final run: a break found only at the end has more merges to
  search.

**A platform-sensitive pull request into `main` is stricter.** It never waits for a Mac machine either: a Mac job that had
not started when every other job of the run had finished counts as unavailable, whether it is still queued or GitHub gave
it up, and `merge-when-green.mjs` merges without it and names it. But a Mac test that ran and failed counts: when a missing
Mac job failed the last time it ran on the pull request's branch, it holds until that same job runs and passes, in a run
of the pinned head's own workflow files. A Mac a person stopped while it ran is no result for a later run. The last 100
runs of each workflow are read.

### Limits

- **Patch gates.** The API spec is unchanged from the previous release. No error code, reason value,
  message text or default changes ([consumer-contract.md](consumer-contract.md) maps them). The
  consumer's plan-diff against the patch is clean. A consumer may classify some failures by message
  text and forward only known reason values, so a change that looks harmless here can break it. A
  fix that fails a gate goes to the next minor. An automatic patch's scope is limited further, as
  [Issues, labels and states](#issues-labels-and-states) says. A feature passes the same gates
  ([How features ship](#1-plan-the-release)). A named exception is for a fix
  that needs an additive surface, never a feature. It is not asked about, and is listed with the notable choices: it is additive and opt-in (such as an optional request field and one new
  error code, off unless the host sends it), named in the plan, and carries a consumer row showing
  the consumer tolerates it.
- At most five user-visible fixes in one patch, whatever cap its ledger sets. Only a change a user can
  see counts. Behaviour-preserving work (a refactor, dead-code removal, tests, docs) that passes the
  patch gates above rides without a slot, marked as
  [the ledger's schema](../.claude/skills/release-run/SKILL.md#the-ledgers-schema) says. A change that fails a gate
  is not behaviour-preserving.
- **Both are checked before the maintainer is asked, and again at the landing**, which is refused when either fails
  (`scripts/release/patch-landing.mjs`, from the release before it to the landing's head;
  [decision of 2027-01-02](process-decisions/accepted/2027-01-02-six-rules-after-the-0-33-0-releases.md)). A named exception
  above is an addition the gate lets through. Anything else past a limit needs a waiver in the patch's ledger that names it and quotes the
  maintainer's yes ([the schema](../.claude/skills/release-run/SKILL.md#the-ledgers-schema)). The ledger is public, so the
  waiver's reason stays in neutral words. A patch does not land with no ledger, with one that `ledger.mjs validate` refuses, or
  with one that has no `fix-` step. A named exception lists its items, never a pattern. Each `fix` pull request on the patch's branch
  must be the `outputs.pr` of a `fix-` step. Which fixes a user can see, and the fixes already on `main`, are what the ledger declares.
- A fix that fails its rollout check is reverted in the next release. A second failed fix for the same
  issue goes to a person.
- A patch carries a breaking change only as the exception that
  [RELEASING.md](../RELEASING.md#landing-a-breaking-change) allows: approved by the maintainer by name,
  its title without `!`, its changeset at `patch` and marked `[breaking]`, with its `(x.y.z)` row. The
  landing is refused when a title has a `!` or a changeset is above `patch`.
- A Publisher patch never moves a downstream deployment by itself. Consumer bumps stay
  human-reviewed, at most one a day.

To set up: the scheduled triage agent and the patch agent it
hands reproduced issues to (until then `patch-triage` is run by hand each morning); rollout checks that open issues when they breach. A bad release is
pulled by moving `latest` back, which a person does ([RELEASING.md](../RELEASING.md)).

### Maintenance patches for a held version (exception)

Only the current line gets patches, with no backports, with one exception. While a user is held on
an older minor, one fix may be released for that line:

- The maintainer approves each one. Agents never start one.
- It is cut from the line's last release tag on a `release/<minor>` branch, which the rules for
  release branches protect, with the same fix already on `main`.
- An entry on `main`, [`process-decisions/older-lines/<version>.md`](process-decisions/older-lines/README.md),
  names the line, the version and the commit. It allows that release and no other. Without it,
  the release and gate workflows take only `main`'s commits.
- The commit is the branch's head, the version is exactly the line's next patch, and every gate has
  marked that commit passed, the upgrade gate from the line's last release. `skip_gates` is refused
  (`scripts/release/older-line.mjs`). The check of [a patch's limits](#limits) does not run for it: it has no landing.
- It publishes the Publisher packages alone, under the npm dist-tag `release-<minor>`, and moves the
  image's `<minor>` tag. npm's `latest` and `build`, the image's `latest`, GitHub's latest release and
  the Docker Hub page stay on the current line.
- The branch is deleted when the user moves to the current minor.

The steps, once the fix has merged into `release/<minor>`:

1. Check that the branch's head is what was reviewed: its parent is the line's last release, and its
   tree (`git rev-parse <sha>^{tree}`) is the reviewed commit's. Then merge the entry, naming the head's full sha, into
   `main`, with both results in its pull request.
2. `gh workflow run release-gates.yml --ref main -f commit=<sha>`, and wait for the three marks. No Mac
   [holds them](#mac-failures-that-do-not-hold-a-release), as on `main`.
3. A repository admin dispatches the release:
   `gh workflow run release.yml --ref main -f task=release -f version=<x.y.z> -f commit=<sha>`.
   A release that stops after its tag is finished by the same dispatch. It cannot be abandoned. Until it is finished,
   do not run the gates on the commit again, merge into the branch or delete it: a failed mark or a moved head refuses
   that dispatch.

## 5. Community contributions

PRs from outside the team do not follow this process.
[CONTRIBUTING.md](../CONTRIBUTING.md) says what a contributor can expect: labelling, CI, triage, the
decision, the follow-up work and credit. A maintainer reviews each one and decides whether it goes
in and into which release. Labelling and the review request are automatic
([#2797](https://github.com/malloydata/publisher/pull/2797)).

Two agents work around it, and neither decides it. The triage agent does the intake (section 6).
The community usher, a separate agent, does the process work after acceptance: the changeset, the
upgrade row, extra tests, docs, and the comment naming the release
that carries the change. Accepted contributions then go into the minor's release branch or
`main` like any other PR. No agent merges a community PR without the reviewer's acceptance, or runs a fork's code
with secrets.

## 6. How agents run it

Each agent has one job, one trigger and the least access that job needs. They hand work to each
other only through issues and ledger steps. Every agent that commits, pushes or opens a PR follows
the [`factory-agent-rules`](../.claude/skills/factory-agent-rules/SKILL.md) skill (worktrees,
pushes, reviews, wording, who merges), so a brief links it instead of restating the rules.

| Agent               | Trigger                                     | Does                                                                                            |
| ------------------- | ------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| Triage              | Daily, and on a new issue                   | Labels, deduplicates, reproduces, asks once, routes; the intake summary on a community PR       |
| Plan dry run        | A plan PR opens                             | Lists every question the plan leaves open (`plan-dry-run`)                                      |
| Design drafter      | A plan PR opens                             | Drafts the plan's API, architecture and domain-model sections (`design-drafter`)                |
| Release coordinator | Kickoff                                     | Runs the release branch: merges PRs, sync merges, heavy runs, keeps the ledger (`release-run`)  |
| Reviewer            | A draft PR is complete                      | One full independent review, then delta reviews of the fixes (`pr-review`)                      |
| Security reviewer   | A PR touches a security path                | The agent security review and its marker (`security-review`)                                    |
| Fix and patch       | An issue is ready for an agent              | Test first, one PR per issue; merges and releases patches on green gates (`patch-triage`)       |
| Rollout             | Each promotion downstream                   | Runs the stage's checks, opens regression issues, closes verified issues and tells the reporter |
| Community usher     | A community PR is accepted                  | Adds what the process needs, keeps the author informed (`community-usher`)                      |

### Throughput: keep work moving

**The measure.** Agents optimize for merges per hour and for the time from ready to merged to
released, not only for cost.

**Parallel by default.** Independent work runs at the same time: one fix agent per issue; the
reviews of independent PRs; the next PR on a release branch (its rebase and its `review-tier.mjs`
review) prepared while the current one merges; the landing report written while the gates run on
the final tip; and the landing PR opened and reviewed while those gates run; a sync merge after that restarts them.

**Start as soon as the inputs are ready.** No fixed waits, and no polling loop where a notification
or a watcher exists. When a step's inputs exist, the step starts.

**Finished work starts the work it unblocks, and nobody has to ask for it**
([decision of 2027-01-01](process-decisions/accepted/2027-01-01-unblocked-work-starts-without-being-asked.md)).
The moments to do it are: something finishes (a build, a review, a merge, a test run, an answer from the maintainer);
a release's final commit is set (the one its gates run on); a long wait begins, such as the full tests or a publish; and an agent has nothing left
to do. At each of them, and before reporting, the coordinator goes through everything that waits, not only what the last
report names, and:

1. reads what depends on it: the "Depends on" cells of every open plan, the ledger's `dependsOn`, and the
   open follow-up issues;
2. starts everything in an agreed scope that is now ready, in the order of the critical path: its dependencies are
   met; for a plan row, `plan-check.mjs <plan> --row <order>` exits 0; and an issue that is not a plan row carries
   `agent-ok`, set as [Issues, labels and states](#issues-labels-and-states) says. An issue's own text never makes it
   ready;
3. names in its report what it started, and what each thing that could not start waits for. A public report or
   comment never names private security work, or says that something waits for it; that goes to the maintainer
   privately.

**A wait holds one step, not the whole piece of work.** "After the release" is no reason by itself. Name the step that is
held (the push, the merge, the publish, a decision) and what it waits for (in public, never private security work), and do now every step before it that its own rules
and the limits below allow. What depends on the held step waits with it. So, once a release's final commit is set and while
it is still being tested, a next patch that [the rules](#4-patch-releases) allow is prepared on that commit locally, tested
and reviewed; its branch is still cut from `main` after the landing, and its reviews cover the new head. The next minor's
brief is written, and once it has [the maintainer's go](#the-brief-and-the-simplification-review), its plan, and the drafts of
its guide and pull request texts.

A dependency is met when the code it needs has passed its independent review, and its security review on a
[security path](#security-paths), merged or not: the next row is then built on that reviewed head. This includes the next
minor's rows while the current minor is still being tested, once [the maintainer's go](#the-brief-and-the-simplification-review)
on its brief has merged. A row that needs the maintainer's approval (an API, annotation, access or security-path row, a
breaking change, or a design choice on the asked list) waits for it. The plan merged on the maintainer's review is that approval for what the plan
describes; the go on the brief is not, and anything the plan leaves open still waits after kickoff. A row started
early is not merged anywhere, `main` included, until its own release branch is open and its plan has had its kickoff. It is
then rebased, and its review covers the new head. An item outside any agreed scope is proposed once, when it becomes
possible, not when the maintainer asks.

Starting is not merging or publishing, and everything on [the asked list](#what-the-agent-decides-and-what-it-asks) is
still asked. These limits hold: the caps of the run, the machine's limits on agents and heavy tests (the release closest to
shipping goes first), work that belongs to someone else, and any limit the maintainer set on a piece of work.

**Serial only where a rule says so:** merge order on a release branch ([groups](#groups-tested-once)
included), a green branch before a merge, the review and security-review markers, the hold on releases, and the maintainer's
decisions. No gate is skipped to go faster.

**Batch to save rounds.** One push per review round, with its fixes batched; never rerun a commit
that has not changed.

**Cost guardrails.** Keep GitHub API calls
few: the secondary rate limit stops every agent at once.

**Report on one page.** The coordinator keeps one current status page for the maintainer, private to them
([decision of 2027-01-02](process-decisions/accepted/2027-01-02-six-rules-after-the-0-33-0-releases.md)). It names each release that is open, what it waits for, what was started, and what needs the maintainer. It changes in place when something changes. The
coordinator sends a message only for a decision, a release or a problem; nothing merged into the release branch for six hours
is a problem, sent with the reason. The page's address and content stay out of every public place: no issue, pull request, plan or ledger
quotes or links it.

### Decisions

**Reversible decisions take their default.** A reversible process decision takes its recommended
default 24 hours after it is asked, if unanswered, and is logged in
[the decision log](process-decisions.md#adding-an-entry) as "default taken (<date>)". The maintainer can
overturn it at any time. Reversible means a change to repo scripts, CI thresholds, or review or
process docs that a single revert undoes, and that touches no published package, API, annotation,
stored state, secret or permission.

**Everything in the asked list waits for an answer**
([What the agent decides, and what it asks](#what-the-agent-decides-and-what-it-asks)).

**Ask when it comes up.** A question goes to the maintainer when it is found, not collected for the end
of the release. What is still open stands on [the status page](#throughput-keep-work-moving), numbered, each with its
options and a recommendation, answerable with "all recommended" or by number. The coordinator
(`release-run`) keeps it there and applies the defaults. In the evening it sends the maintainer every
pending question as one list, so that a ready PR does not wait overnight. Before kickoff, planning decisions go into the
plan PR's own daily digest instead ([Review before kickoff](#review-before-kickoff)).

### Factory PRs

A factory PR changes only the factory the agents run on, never the product: CI workflows
(`.github/workflows/`), `scripts/`, the release and process docs (this file, `RELEASING.md`,
`REVIEW.md`, `docs/process-decisions.md` and its entries under `docs/process-decisions/`, the release plans in `docs/plans/`) and the process skills
in `.claude/skills/` (`factory-agent-rules`, `pr-review`, `security-review`, `release-run`,
`patch-triage`, `publisher-release`, `community-usher`, `design-drafter`, `plan-dry-run`, `rollout`,
`fix-scan-finding`). A PR that also touches anything else is not one. No PR waits for CodeRabbit
([Costs](#costs)).

### Standing reviews

The weekly standing review rotates by area, one area a week: governance; materialization and
extracts; the MCP and REST surface; storage and migrations; the Console and SDK; CI and the release
scripts. Each review reads only the files changed in its area since that area's last review, plus
the open gaps list, and runs as one batch job. The [security paths](#security-paths) are reviewed
every week, whatever the rotation. `node scripts/release/standing-review.mjs --next` (or
`--area <area>`) prints the list: the area's paths and the record of each area's last review are in
the script and `scripts/release/standing-reviews.json`, which the review's PR updates with
`--record`.

### What the agent decides, and what it asks

This is the one place that says when the maintainer is asked; every other page points here
([decision of 2026-12-23](process-decisions/accepted/2026-12-23-what-the-maintainer-is-asked-about.md)).
The agent finishes everything it can before it asks anything.

**The maintainer is asked about:**

- publishing a release, each time ([the landing approval](#3-release));
- a breaking change to an API or behavior, at the design stage, before the code;
- a design choice that shapes how the system works, at the design stage: for example where data is kept,
  which part owns a decision, or a new mechanism. Not names, limits, or how approved behavior is
  implemented;
- a change to access rules or to how secrets are handled;
- what goes in a release, and moving a big item between releases, except as
  [the scope rules](#1-plan-the-release) say for a blocker and a late row;
- deleting something the agents did not create, or spending money (a reached cap included);
- a public statement in the maintainer's name, or a post on a colleague's PR.

A change to whose approval counts or who may publish, or one that loosens a gate, is asked about too,
because this split rests on the gates.

**Handled without asking:** merging a PR that passed its independent review and its tests; bug fixes,
tests, refactors and docs; small additions that change nothing unless used; carrying out a plan the
maintainer approved, and starting each part of it as soon as [its dependencies are met](#throughput-keep-work-moving); names, wording, limits and retry times; routine updates on our own PRs and issues.

**What the merge script checks.** For a PR of ours, `merge-when-green.mjs` needs the maintainer's
approval at the head only when the PR is breaking (a `!` title, a changeset above `patch`, or a title
it cannot read) or changes a file in `ASK_PATHS`
([`security-paths.mjs`](../scripts/release/security-paths.mjs)). It cannot see the rest: a reviewer
who finds a change on the asked list that nobody asked about makes it a blocking finding: a breaking
change under a plain title, a design choice that was not agreed, a revert of a breaking change, a changeset above `patch` removed, or a
contributor's commits carried on a branch of ours. A PR by a contributor or a colleague keeps the code
owner's rule into `main`, and into a release branch always needs the maintainer's approval. A release
branch's landing keeps [section 3](#3-release)'s rule.

**Plan edits.** An edit under `docs/plans/` is asked about when it adds or removes a row, moves one
between releases, or changes what a row promises to users. An edit that only records is not: a
[late row's](#1-plan-the-release) move that needs no new yes, a decision already made, a status, a sha, a corrected fact such as a wrong number or link. The independent reviewer says which: the
review marker ends with `plan: records-only`, and with that field missing, or saying anything else,
the script asks. A plan added, removed or renamed is always asked about. The rule is the same into
`main` and into a release branch. A decision the maintainer gave in chat is recorded in the plan with
its date and their words, and that record is not a new question.

**A design approval counts for a breaking change,** so it is asked about once. The PR's body has a line
`Design approved: <link to the comment>`. The comment is the maintainer's, on an issue, with the first
line `Maintainer design approval (YYYY-MM-DD): <what changes>`; or it is on a merged plan's PR, with
that line or the approval the plan merged on. The independent reviewer compares the PR with it and, when
the PR is what was approved, ends the review marker with `design: <the comment's id>`. The script asks
when that field is missing or names other comments than the PR's body does, and refuses a comment by
another account, edited or hidden. It never stands in for an approval of a changed `ASK_PATHS` file. `plan:` and `design:` count
only in an unedited comment from the maintainer's account or the reviewer App.

**How it asks.** A question says what changes for users, what could go wrong, the alternative, a
recommendation, and what was checked and what was not. It is never just a commit hash; the main session writes the approval comment, with the
sha, after the yes. When the maintainer already agreed the behavior, as for an access or secrets change
a plan covers, the PR's question is short: it says only what is new since then, or that nothing is. A
question blocks only its own PR and is asked when it comes up
([Decisions](#decisions)). Answers are written back into the plan, so nothing is asked twice.

**The status list.** [The status page](#throughput-keep-work-moving), and the request to publish each release, hold one line per PR merged
since the last release, saying what it changes for users, then the notable choices made without asking.
The maintainer can object to any of them before the release ships.

**Never:** admin actions outside `merge-when-green.mjs` and `merge-group.mjs`, a merge that goes past them, cloud permissions, repository settings, a
release branch's landing without the approval section 3 requires. Only the maintainer's main session
merges into `main`, or posts a review marker or an approval, and it posts an approval only after the
maintainer's yes.

### The ledger

The phases run hours or days apart, in separate agent runs. None can rely on another's memory.

- **The spec stays fixed.** Plan parts 1 to 15 change only through a reviewed edit, logged under
  Decisions.
- **The steps are a ledger.** Each step records its status (`pending`, `claimed`, `done`,
  `blocked`, `failed` or `deferred`, for a PR row the plan has since deferred), who claimed it and until when, its inputs, its outputs (SHAs, run ids,
  tags, deploy ids) and its evidence.
- **One writer per step.** An agent claims a step with a two-hour lease and renews it while
  working. Another run may take over a step whose lease expired, resuming from its recorded
  outputs.
- **Every run starts the same way:** read the ledger, take the steps whose dependencies are
  done, do them, record the results, then stop or take the next. A row [started early](#throughput-keep-work-moving), on
  reviewed code that is not merged, stays `pending`, because the ledger refuses the claim. A comment on its tracking issue
  (on the plan PR when it has none yet) says who started it and on which head. It is claimed once its dependencies are done.
- **Where it lives.** The plan merges to `main` with the plan PR. The ledger lives on a
  `release-state/<minor>` branch, such as `release-state/0290` (`release-state/<version>` for a
  patch, such as `release-state/0281`), committed with `[skip ci]`, so its history is the audit
  trail and writes never start CI. The tracking issue mirrors a summary for people. One ledger covers both repositories: the consumer's steps are rows in it,
  with the consumer PR, the release brief and the health readouts as evidence. The repository is
  public, so the plan and the ledger carry no deployment cell names, customer names or metric
  values; those live in the consumer's private records, linked by reference.
- **Its files.** The ledger is `ledger.json`, with a readable `SUMMARY.md` generated from it, at
  the root of that branch. Its schema is the `release-run` skill's: the steps, plus a
  regression test and a rollout check per fix step, and per release the patch gates, the named
  exceptions (each with its adds list and consumer row), the fixes routed out to another release or
  to the backlog, and the waivers: each process rule the maintainer set aside for this release,
  with why, who approved it and when, and for [a patch's limits](#limits) what it covers and the maintainer's words. A done `gates-on-main` step records the commit the gates
  passed on, so the release is of a named commit.
  `scripts/release/ledger.mjs validate` runs before every ledger push, and a failure stops the
  push; `ledger.mjs summary` regenerates `SUMMARY.md`; `claim`, `done`, `route-out`, `except`
  (a named exception, recorded when its PR passes review) and `run` (an agent run, tagged with its PR,
  which `cost` prices) make the common edits and print the commit command
  ([the chain](../.claude/skills/release-run/SKILL.md#every-ledger-write)).
- **Each agent records its own step.** Before it exits, the agent working a step writes that step's
  outputs, evidence and status into the ledger, under its lease. CI is watched by
  `scripts/release/watch-ci.mjs`, which the coordinator runs, so the watcher outlives the agent.

### Running unattended

The plan is written locally and the run is handed to a coordinator agent on a long-running dev
machine. Shell watchers follow CI and wake it only on a result, so waiting costs no tokens. The maintainer
checks in on [the status page](#throughput-keep-work-moving).

- **The run's token cannot admin-merge.** It holds a fine-grained token for this repository
  (contents and PRs on unprotected branches, Actions dispatch, issues). The landing on `main` and
  every merge into a release branch are admin merges, made by [the merge script](#the-full-runs) with the
  maintainer's credentials.
- **Processes do not survive a stop.** Only background agent sessions resume, and watchers do not.
  The coordinator re-creates them from the ledger.
- **Caps hold.** The plan sets limits on concurrent agents and review rounds, and the ledger tracks
  CI minutes and tool calls. At a cap the coordinator stops and asks.

### Costs

- **CI runners.** A PR's CI runs once on its own head, or once for its group; a merge into the release branch runs the
  branch tier once. macOS, the scarcest runners (5 concurrent jobs across the organization), runs on the commits the release gates test and on a flagged PR into `main` only. The
  `cross-platform` label goes only on platform-sensitive PRs, and runs them once, on the reviewed head. Rerun failed jobs only, and only after
  the flake is recorded ([Flakes](#flakes-are-diagnosed-before-a-rerun)). A second sighting within
  7 days quarantines the spec, never a security test, for at most 7 days while the fix lands
  ([Flake quarantine](../.github/workflows/CONTEXT.md#flake-quarantine) has every rule).
- **AI tokens.** Agents never wait on CI; a shell watcher resumes them on a failure. Each PR gets one
  full review, then delta reviews of its fixes. After two counted delta reviews of a PR, a third
  goes to the maintainer instead of another agent round (`pr-review`); a patch's fix stops after
  [two failed rounds](#4-patch-releases). A round counts unless every
  changed line is docs, comments or specs, or the reviewer names each code change and why it only
  narrows behavior (fails closed); a change to a gate's decision (what passes, holds or merges)
  always counts. Every round still gets a delta review, and each delta summary says
  `Round counts: yes|no (<why>)`, a `no` listing the code changes it relies on. CodeRabbit is advisory: it is never
  requested or waited for, and its threads need no answer before a merge; a real defect it reports
  is fixed like any other finding ([CLAUDE.md](../CLAUDE.md#coderabbit)).

### Models

The one rule for which model an agent runs on. Every agent's card in `.claude/skills/` points here
rather than restating it. A tier is named without its version; a card's `model:` key holds the exact
model.

| Work                                                                                                                                                                                           | Model                            |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------- |
| **Mechanical:** watchers, rebases, ledger updates, doc moves, triage data gathering, cutting branches, the release coordinator's script loop, PR descriptions                                  | Sonnet                           |
| **Code and code review:** writing code (fix, feature and fix-forward agents, conflict resolutions), and every code review: the independent review, delta reviews and the agent security review | Opus                             |
| **Design review:** `design-drafter`, `plan-dry-run`, and a plan's API, architecture and domain-model reviews                                                                                   | Fable                            |

A review run on a lower tier than its row does not count and is run again. When in doubt, use the
higher tier. The coordinator dispatches each agent with its model set and hands anything that needs
code or design judgement to the tier that row names.

### Agent identities

Agents can act through two GitHub Apps of their own: an author App that
pushes branches and opens pull requests, and a reviewer App that merges into `release/*`, never
`main`. The scripts use them only when `PUBLISHER_AGENT_IDENTITY=apps` is set; until then agents act as
the maintainer's account. Neither App posts a
review marker or an approval: only the maintainer's main session does.
Adding a reviewer App as a poster later is one reviewed decision that changes these docs and the
gate's trusted-author check together. Setup,
permissions, the ruleset changes and how DCO sign-off works with an App pushing are in
[agents/github-apps.md](agents/github-apps.md).

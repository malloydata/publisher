<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Process decisions

The record of changes to [the release process](release-process.md): each one accepted or declined,
why, and the evidence that would reopen it, so a decision is not argued again without new evidence.
The [process review](release-process.md#process-review) adds to it after every significant release.
Below them is the log of exceptions the process allows only on the record.

## Decision log

One line per decision, newest first. The tables below carry the reasons and what would reopen the
larger ones.

- 2026-12-22: the 0.29.1 patch passes the patch gates through a named exception for #2824 and
  #2913 (the setting `store.secretsKey`; the error code `CONNECTION_SECRET_UNREADABLE`); neither
  adds a store migration. Logged below (Kyle).
- 2026-12-21: agents optimize for throughput and latency: parallel by default, start work when its
  inputs are ready (Kyle).
- 2026-12-21: only the maintainer's main session posts review markers and approvals, everywhere the
  docs describe it; no agent or App posts one. Adding a reviewer App as a poster is one reviewed
  decision that changes the docs and the gate's trusted-author check together (Kyle).
- 2026-12-21: a delta review round counts toward the two-delta limit unless every changed line is
  docs, comments or specs, or the reviewer names each code change and why it only narrows behavior
  (fails closed); a change to a gate's decision (what passes, holds or merges) always counts. Every
  round still gets a delta review, and every delta summary says `Round counts: yes|no (<why>)`, a
  `no` listing the code changes it relies on. Security-path and gate-loosening PRs still go to the
  maintainer at the end (retro, Kyle).
- 2026-12-21: posting a review marker on a release-branch PR also marks the PR ready
  (`gh pr ready`), in the same step, so a marked PR is never left as a draft (retro, Kyle).
- 2026-12-21: [factory PRs](release-process.md#factory-prs) (into `main`) no longer wait for CodeRabbit. One whose independent
  review and delta reviews passed merges once CI is green and every CodeRabbit thread is answered.
  When CodeRabbit did not review it (its quota), `@coderabbitai review` is posted after the merge
  and any finding becomes a follow-up PR (retro, Kyle).
- 2026-12-21: one cross-platform matcher (rules file) for both lanes; suite runs once per flagged PR
  on its final reviewed head (Kyle).
- 2026-12-21: `plan-check.mjs --generate --apply` never overwrites an issue body. In every issue,
  the ones it created included, apply owns only the row's brief section between
  `<!-- plan-brief: <release> <order> begin/end -->` markers: a new issue starts as that section,
  an existing one gets it appended once and replaced in place on later applies, and text outside
  the markers is kept byte for byte. Any other arrangement of markers is refused, not guessed. A
  marked section rather than a marked comment, because every reader already takes the brief from
  the issue body (Kyle).
- 2026-12-21, planning decision 8: design reviews run on Fable (`claude-fable-5-2`), and the whole
  model split is one table, [Models](release-process.md#models): Sonnet 5.5 for mechanical work
  (watchers, rebases, ledger updates, doc moves, triage data gathering, cutting branches, the
  coordinator's loop), Opus 5.5 for writing code and every code review (independent, delta and
  security), Fable 5.2 for design review (`design-drafter`, `plan-dry-run`, a plan's API,
  architecture and domain-model reviews). A review on a lower tier than its row does not count and
  is rerun; when in doubt, the higher tier (Kyle).
- 2026-12-21, planning decision 7: a feature that changes no patch-gate surface ships as a patch; one
  that adds or changes API waits for the next minor's plan. A named exception is for a fix, never a
  feature (Kyle).
- 2026-12-21, planning decision 6: a PR row is split when it crosses more than one domain directory
  (`docs/design/server-structure.md` §2) or is likely over 100 files (CodeRabbit's limit);
  `plan-check.mjs` warns on a row naming more than one domain (Kyle).
- 2026-12-21, planning decision 5: no target date in the plan template or rubric; part 12 states a
  release trigger (the conditions to cut the release) with a default scope cap. No effort or calendar
  estimates anywhere (Kyle).
- 2026-12-21, planning decision 4: planning decisions are collected in one daily digest comment on
  the plan PR, answered "all recommended" or by number; the plan merges once, at kickoff, never as a
  draft; `docs/plans/` is in CODEOWNERS for the maintainer (Kyle).
- 2026-12-21, planning decision 3: `design-drafter` drafts without the engineer's five lines when the
  maintainer is the only reviewer, taking them from the PR rows and the code and listing its
  assumptions; the API review is one list the maintainer signs once; design reviews read against the
  existing docs (`architecture.md`, `publisher-v1.md`, `design/server-structure.md`), with no empty
  target-design files (Kyle).
- 2026-12-21, planning decision 2: when the plan merges, `plan-check.mjs --generate` makes the run:
  one `release-state/<minor>` ledger step, one tracking issue and one agent brief per PR row; dry run
  by default, `--apply` to create (Kyle).
- 2026-12-21, planning decision 1: kickoff is gated per PR row by `scripts/release/plan-check.mjs`:
  a row starts when it is ready to start (scope, design, reservations) and lands when it is ready to
  land (consumers, rollout, monitoring); an unparsable plan fails closed (Kyle).
- 2026-12-21: `agent-ok` is set when an issue is created, by source: an agent proposes it when it
  reports an issue it filed and the maintainer answers; a maintainer adds it when filing; a
  `ci:flake` issue carries it from a failed push or dispatched run on `main` or a release branch of
  this repository, or a failed scheduled run on `main`, and a `ci:red-run` issue from a failed scheduled or push run on `main`
  (not a startup failure); outside issues are unchanged (maintainer; the CI rule is a
  security-path change).
- 2026-12-21: scheduled runs on `main` qualify for `agent-ok` at creation (a schedule runs only on
  the default branch), except the Security Scan and Image Scan workflows, excluded by workflow file
  (Kyle).
- 2026-12-21: Workflow files are linted with actionlint on change; startup failures on main open a
  red-run issue; the scheduled startup-failure watch is removed (maintainer).
- 2026-12-21: a release-branch PR behind its base is refused only on overlap (files or package),
  lockfiles, security paths or high tier (Kyle).
- 2026-12-21: no release window; one patch-release rule (Kyle).
- 2026-12-21: #2912 owns the sync-branch name (`sync/<minor>-<main sha10>`), the gate's comment
  markers (`scripts/release/markers.mjs`) and the one security-path list; #2909 imports them (Kyle).
- 2026-12-21: `release.yml` has no schedule: a release is dispatched by commit
  (`task=release`, `commit=`). A red scheduled or `main` run opens or updates (or reopens) one
  `ci:red-run` issue per workflow, labelled `triage`, and its next green run closes it
  (`red-run-issue.yml`; workflow review P7 and P9).
- 2026-12-21: The release gates (`release-gates.yml`) run on release candidates only, never on a
  push to `main`: a patch's `gates-on-main` commit, dispatched with `-f commit=<sha>`, and a minor's
  release-branch tip before the landing, whose run the landing merge commit reuses by tree.
  `release-gates-catchup.yml` is retired. Per-push gates cost about 15,000 weighted runner minutes a
  day and 64% of finished runs were red; flagged patch PRs run macOS and Windows before merge
  (#2939) and release branches run them in branch CI.
- 2026-12-20: the factory gate's own files are security paths (24-hour default).
- 2026-12-20: New nightly automation paused; the nightly cross-platform run ships off behind
  NIGHTLY_CROSS_PLATFORM.
- 2026-12-20: The security-path list is confirmed by the maintainer (81 paths, in
  `scripts/release/security-paths.mjs`); a drift spec fails an entry that names nothing in the
  tree. Additions follow the 24-hour default rule.
- 2026-12-20, optimization 4: reversible process decisions (repo scripts, CI thresholds, review or
  process docs; one revert undoes them; no published package, API, annotation, stored state,
  secret or permission) take their recommended default after 24 hours unanswered, logged as
  "default taken (<date>)"; everything else waits for an answer. Every pending decision goes into
  one numbered daily digest, answerable with "all recommended" or by number.
- 2026-12-20, optimization 12: the weekly standing reviews rotate by area, one a week (governance;
  materialization and extracts; the MCP and REST surface; storage and migrations; Console and SDK;
  CI and the release scripts), each reading only its area's files changed since its last review
  plus the open gaps list, as one batch job; the security paths are reviewed every week
  (`standing-review.mjs`).
- 2026-12-20, optimization 11: from 0.29.0 the release loop is driven by scripts and the ledger (watchers, merge-when-green, landing-report, ledger claim and record) with a Sonnet 5.5 coordinator that claims the next ready step and dispatches the agent it names. Exceptions go to an Opus agent or the maintainer: a red run past its window, a verdict of 'Needs eyes on the code' or 'Do not merge', a flagged section, or any decision. It starts once #2912, #2909 and #2928 merge.
- 2026-12-20, optimization 7: the reviewer's local checks are derived from the diff (drift,
  typecheck and lint always; the specs it touches; each changed module's own spec; the specs
  importing a changed module, one hop out). `review-tier.mjs --run` runs them and writes the result
  block the marker carries; the merge check derives the list again at the pinned sha and refuses a
  block that differs or records a failure. A low-tier PR merges on the block alone.
- 2026-12-20, optimization 6: branch CI is coalesced: one run per tip covers every merge since the
  last run, a running run is never cancelled, and every merge is covered by a run. On red the
  watcher bisects the covered merges (the one touching the failing spec first, then oldest first)
  and starts the fix-forward window only once the culprit is named.
- 2026-12-20, optimization 10: review depth is set from the diff: low (docs and tests: scripted
  checks only), medium (code: a medium-effort review), high (security paths, annotation or API
  surface, migrations, workflows: a high-effort review plus the security review). A deleted test,
  a new skip or suppression, or an edited workflow moves a PR up one tier.
- 2026-12-20: The one-patch-a-day rule is relaxed while the process settles; the 5-fix cap and the
  gates still apply.
- 2026-12-20: Flakes: a `ci:flake` issue before any rerun; 2 sightings in 7 days make it a patch fix.
- 2026-12-20: Rollback safety: a reviewer checks every stored-state change for rollback safety, and
  the upgrade gate also runs the previous release on the data the new one wrote (#2921), with a
  `Rollback floor:` line where a change raises it.
- 2026-12-20: Red first for `fix:` PRs: the reviewer runs the new test at the base and sees it fail
  before reviewing the fix.
- 2026-12-20: One shared verdict ladder for reviews, the landing report and the agents.
- 2026-12-21 (Kyle): the landing report keeps exit codes 1 (gaps), 3 (flagged) and 0 (nothing
  flagged), the messages "landing blocked", "flagged for the maintainer" and "nothing flagged",
  and the `anyFlagged` key; the "maintainer read required" wording is dropped.
- 2026-12-21 (Kyle): review and security-review markers count only from members with write access
  to the repository (with the agent Apps off).
- 2026-12-21 (Kyle): `landing-report.mjs`, `sync-release-branch.mjs` and
  `renumber-migrations.mjs` are security paths.
- 2026-12-20: One batch rule: a human reads only the flagged sections, once, at release; the
  maintainer's read of a patch's landing report is recorded either way, and with nothing flagged it
  covers no flagged section.
- 2026-12-20, improvement 14: the mechanical agents (watchers, rebases, ledger steps, doc moves)
  run on Sonnet 5.5; code, review and design stay on Opus.
- 2026-12-20, improvement 5: `main` is merged into each open release branch after each patch; the
  sync merge is reviewed only for its difference from a clean merge.
- 2026-12-20, improvement 4: the landing report is generated, with its flagged section first and
  exit 3 when anything is flagged.
- 2026-12-20, improvement 3: a 30-minute fix-forward window on a red release branch, then an
  automatic revert of the breaking merge and a reopen of its PR.
- 2026-12-20, improvement 2: macOS and Windows run on OS-sensitive merges, plus a nightly run and
  the Windows hazard lint in the drift tier.
- 2026-12-20, improvement 1: migration numbers are assigned when a PR merges into the release
  branch, not when it is written.
- 2026-12-20: Working rules: cancel CI that is doomed; wait while runs are queued; approve only
  green heads; one PR turns `main` green; read head shas from GitHub; no checkouts in the
  maintainer's own checkout; the merge script checks the review record; resume agents rather than
  start new ones; tag each agent run with its PR; and `ledger.mjs except` records an exception.
- 2026-12-20: Release branches with agent-only merges and no per-PR CI: a PR merges on `DCO` and the
  reviewer's marker with its local checks.

## Accepted

| Date       | Decision                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Why                                                                                                                                                                                                                      | Reopen if                                                                                                                                              |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 2026-12-20 | Release branches replace the merge train from 0.29.0. A minor's PRs squash-merge into `release/<minor>` with one independent agent review, and no human approval; `main` is merged forward after each patch.                                                                                                                                                                                                                                                                          | The train needed a human approval per PR to reach `main`, which made the maintainer the bottleneck, and a maintainer-run replay at release. Conflicts are cheap for agents to resolve in forward merges.                 | Forward merges cost more than a day of agent time in a minor, or a release branch's landing conflicts with `main`.                                     |
| 2026-12-20 | A release branch lands on `main` as a merge commit, through the admin bypass of `main`'s squash merge queue: one admin action per minor. The branch is kept afterwards.                                                                                                                                                                                                                                                                                                               | Each PR's identity (its title, number and independently revertable diff) must survive landing, and bisect must reach it. A squash of the branch would lose all three.                                                    | GitHub's merge queue gains a merge-commit landing for one PR, or a landing's merge commit breaks a release tool that reads `main`'s first-parent line. |
| 2026-12-20 | No per-PR human review on a release branch, security paths included. Instead: CodeQL and Trivy on every push to `release/**`, green at the tip before landing; a required agent security review, by marker, on any PR touching `SECURITY_PATHS`; and the surface report's security-path section, first and PR by PR, read at the release review.                                                                                                                                      | A per-PR human gate on security paths would keep the bottleneck for the PRs that touch the most-reviewed code anyway; the release review still reads every such change.                                                  | A security-relevant defect merges to a release branch past the agent security review and is found only at the release review or later.                 |
| 2026-12-20 | No CI on a PR into a release branch. It merges on `DCO`, the independent reviewer's verdict and the reviewer's own clean local run (drift, typecheck, lint, targeted specs) at the head, in one marker. CI runs on each push to the branch, never cancelled; a watcher finds the breaking merge, holds merges, gives a fix 30 minutes, then reverts it and reopens its PR; 3 hours red stops for the maintainer. The landing needs the tip green, nightly macOS and Windows included. | Per-PR CI spent most of the runners and waited hours per PR for checks the branch run repeats. The reviewer runs the local checks because every agent pushes as the maintainer, so an author's own run is self-reported. | A red branch costs more agent time than per-PR CI saved, or a break the local checks should have caught reaches the branch more than once a week.      |
| 2026-12-20 | The landing PR's approver wrote no commit on the release branch. When no other eligible engineer can, the maintainer may approve, only with the independent agent review's summary on the PR, and the approval is logged below.                                                                                                                                                                                                                                                       | Agents push as the maintainer, so the maintainer approving is the author approving.                                                                                                                                      | A minor lands with no eligible non-author engineer twice in a row: the exception has become the rule.                                                  |

## Declined

| Date | Proposal | Why declined | Reopen if |
| ---- | -------- | ------------ | --------- |

## Exceptions log

Each exception to the process, logged before it is used. `merge-when-green.mjs` reads this section
on `main` and lands a release branch on the maintainer's own approval only when its PR is named
here (`#<number>`), with the independent review's marker at the head.

| Date       | PR           | Exception                                                                                                                                                                                                                                                                                                                                                   | Why no other way                                                                                                                                                                                                                                     | Evidence                                         |
| ---------- | ------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| 2026-12-21 | #3002        | Maintainer approves the 0.28.6 landing                                                                                                                                                                                                                                                                                                                      | Agents push as the maintainer, so no engineer who wrote no commit on release/0.28.6 can approve                                                                                                                                                      | Landing report and independent review on #3002   |
| 2026-12-21 | #3026        | Maintainer approves the 0.28.7 landing                                                                                                                                                                                                                                                                                                                      | Agents push as the maintainer, so no engineer who wrote no commit on release/0.28.7 can approve                                                                                                                                                      | Landing report and independent review on #3026   |
| 2026-12-22 | #2824, #2913 | Named patch-gate exception for the 0.29.1 patch: #2824's setting `store.secretsKey`; #2824's error code `CONNECTION_SECRET_UNREADABLE` (`ConnectionSecretUnreadableError`); store migrations: none, since neither #2824 nor #2913 adds one (their changed files checked 2026-12-22), so any migration either gains before the patch needs its own exception | Option B (0.29.0 plan D18, D19) ships these expand halves in 0.29.1 so 0.30.0 keeps E1 and E2 at floor 0.29.1; the setting is opt-in, the error code appears only when a stored secret cannot be read, and nothing changes for anyone not using them | 0.29.0 plan D18 and D19; 0.30.0 plan D20 and D23 |

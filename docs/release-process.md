<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The release process: plan, train, patch

A minor release runs end to end from one reviewed plan. Agents build it on a train branch, test it
in tiers, and roll it out. They ask people only in batched rounds. Problems found after a release
ship as patch releases, with the same pieces at a smaller scale.

This page is the maintainers' process. [RELEASING.md](../RELEASING.md) covers the release machinery
itself: PR titles, changesets, the release gates, the `hold-release` label and recovering a failed
run. The `release-run` and `patch-triage` skills in `.claude/skills/` are the agents' briefs.

At a glance:

1. **Plan.** An engineer writes the release plan. A second engineer reviews it against a rubric, and
   an agent dry-runs it for questions.
2. **Build.** PRs board a train branch one at a time as they become ready. Tests run in tiers, with
   the heavy ones at checkpoints.
3. **Release.** A final review compares the result with the plan. The maintainer squash-merges the
   PRs to `main`, and the release is cut.
4. **Roll out.** The release moves through the downstream deployment's stages, each checked against
   the plan's signals.
5. **Close out.** Costs, a short retrospective, and follow-ups. Problems found later ship as patch
   releases.

## 1. Plan the release

The plan decides how often the release stops to ask a person. The goal is a plan good enough that a
minor completes with at most two rounds of questions.

The plan is a file, `docs/releases/<minor>-plan.md`, opened as a PR so its review is on record. Copy
[releases/TEMPLATE-plan.md](releases/TEMPLATE-plan.md). It has sixteen parts, from scope to the last
production check, and a rubric. After kickoff it is the record every agent reads and writes.

Review before kickoff:

1. **Engineer review.** A second engineer marks the rubric on the plan PR. The author revises until
   every row passes. The train starts only when every row passes.
2. **Agent dry run.** A fresh agent reads the plan and the code it touches, and lists every question
   it would have to ask. Each is answered in the plan, or added to Decisions with a default.
3. **Kickoff.** The plan PR merges. A small PR adds `docs/upgrading-to-<minor>.md` with its empty
   sections, so later PRs add rows instead of each creating the file.

## 2. Build: the train

The train is a branch, `train/<minor>`, where the release's PRs are tested together. PRs still
target `main`: the repository allows only squash merges, and we keep one squash per PR. The train is
a test vehicle and is never merged itself.

1. **Draft the PRs.** A design-doc PR merges first when there is one. A PR is stacked on another
   only when it needs that code. Draft pushes run the quick tier only.
2. **Open the train** when the first PR is ready, with a draft PR for its CI.
3. **Get each PR ready on its own:** one full review, CodeRabbit requested once, and full Linux CI
   green on its own head. A PR need not be up to date with `main` or the train.
4. **Board it.** `train.mjs add <pr>` merges the PR's head onto the train tip and resolves any
   conflict then, while the change is fresh. `git rerere` records each resolution.
5. **Board later fixes the same way.** A fix to a boarded PR is pushed to that PR, gets a delta
   review, and boards again.
6. **Stay in step with `main`.** When a patch release lands on `main`, `main` is merged into the
   train once.
7. **Run checkpoints.** The heavy tier runs on the train tip daily if it changed, after a PR touching
   processes, file paths, storage or locks boards, and once at release. A script bisects a failure
   over the boardings since the last green checkpoint.

`train.mjs` lives in `scripts/release/`. TODO: the `add` and `replay` subcommands, with `rerere`,
are still to be built; the bisect script too.

### What runs where

| Tier       | What runs                                                    | When                                                  | Rough cost                                           |
| ---------- | ------------------------------------------------------------ | ----------------------------------------------------- | ---------------------------------------------------- |
| Quick      | Lint, typecheck, unit tests                                  | Each push to a draft PR                               | about 10 Linux minutes                               |
| PR         | Full Linux CI, path-filtered                                 | When a PR is marked ready, and each push after        | about 237 Linux minutes                              |
| Train      | Full Linux CI                                                | Train tip after boardings, debounced                  | about 135 Linux minutes                              |
| Checkpoint | Windows and macOS, the upgrade test, the hammer              | Daily if changed, after a risky PR boards, at release | about 150 Windows and macOS minutes, plus the hammer |
| Consumer   | The consumer's load test and plan-diff against the train tip | At the last checkpoint before release                 | about 20 minutes on a dev box                        |
| Release    | Nothing new: the gates reuse the last checkpoint             | At release                                            | 0                                                    |

The consumer tier is new: before release, the downstream consumer runs its own checks against the
train tip, so a consumer break is found while the PR that caused it can still be fixed on the train.

TODO: the quick tier needs a small change to `build.yml`. Today every draft push runs the PR tier.
Its cost is an estimate.

We considered two alternatives. Merging breaking PRs straight to `main` and cutting patches from a
maintenance branch would make every patch fix a backport, and the release tooling assumes `main`.
GitHub's merge queue cannot keep breaking changes off `main` until the minor ships.

### For PR authors

- Reserve your store migration number in the plan before you write the migration.
- Add upgrade rows under the existing sections of the release's upgrade guide. Never create the
  file.
- Keep a PR as a draft until its full review is done. Drafts run the quick tier only.
- Stack a PR on another only when it needs that code.
- After your PR boards, tell the coordinator before you push, and batch fixes into one push.
- Add the `cross-platform` label for changes to processes, signals, file paths, links or locks.

Unchanged: independent review, changesets deciding the version, the release gates and the
`hold-release` label, and patch releases merging one PR at a time.

## 3. Release

Every PR was reviewed on its own, so the final review covers only what shows at the end:

- **Plan against result.** The plan's reviewer reads a report of scope delivered and deferred, every
  deviation from the plan, and the decision log.
- **Scripted checks.** The last checkpoint is green on the exact tree. Every breaking changeset has
  an upgrade row. Every register entry due is removed. Every consumer confirmation is recorded.
- **Combined text.** The upgrade guide, the release notes and the train's conflict resolutions, read
  as a whole.

Then the maintainer runs `train.mjs replay --execute`. It rebuilds the squash sequence from `main`
(`rerere` repeats every resolution). It checks that its tree equals the last passing checkpoint. It
squash-merges each PR back to back, with `[skip ci]` on all but the last. The release gates find the
checkpoint's run for the same tree and mark `main` without running again, and the release is cut.

The rules that keep this safe:

- `main` stays releasable as a patch until the minor ships.
- Nothing reaches `main` until a checkpoint on the exact final tree has passed, and `main` must end
  identical to that tree. Each replayed step is checked too.
- Conflicts are resolved once, when a PR boards. Code fixes go through the PR and its review, never
  directly onto the train.
- No merges to `main` while a release runs: a merge during the run can abort it.

### Roll out

A release is done when it is healthy in every downstream deployment, not when it is tagged. The
downstream consumer takes it in one bump PR and moves it through its own stages, each with a
validation, a watch window, a promoter and a rollback trigger. Its steps and signals are rows in the
plan and the ledger. The stages, signals and runnable queries live in the consumer's runbook (for
Credible, in the Credible service repository), not here.

A Publisher release does not move a downstream consumer. Each consumer pins its version and may hold
at the previous release until its own prerequisites are met.

A release that rebuilds stored tables is paced per deployment, so a cold rebuild never hits every
warehouse at once. The plan states the expected warehouse cost and the rollback floor: the oldest
release that can still serve what this release wrote.

Close out: the agent records costs, closes the milestone, files follow-ups, and writes a short
retrospective of what the plan missed. That feeds the next plan's rubric.

## 4. Patch releases

Problems found after a release are fixed by agents and shipped as patches: a short plan, a fix PR
with its review, the release gates, and rollout checks. A person can stop any patch, but does not
have to start one.

### Where issues come from

- **Rollout checks.** A check that breaches its threshold in any rollout stage opens an issue
  labelled `regression`, with the stage, the version and the evidence.
- **Reported issues.** Anyone can file one on GitHub. The bug-report form will require the
  Publisher version and how it is run, so a report can be reproduced and matched to the release that fixes it.

A triage agent runs daily over new issues. It labels each one, removes duplicates, and reproduces
the report on the reported version and on `main`. When something is missing, it asks the reporter
once, labels the issue `needs-info`, and closes it after 14 days without a reply.

| Finding                                              | What happens                                                              |
| ---------------------------------------------------- | ------------------------------------------------------------------------- |
| Reproduces, and the fix passes the patch gates below | The agent fixes it in a patch                                             |
| The fix changes behavior or API, or is breaking      | It goes into the next minor's plan                                        |
| A security problem                                   | A person handles it privately, as [SECURITY.md](../SECURITY.md) describes |
| Does not reproduce                                   | `needs-info`, then closed if no reply comes                               |

### The patch flow

1. **Patch plan.** The agent records the issues in scope, each fix, its regression test and the
   rollout check that will confirm it, as steps in a `release-state/<version>` ledger. Patches need
   no plan review unless a fix touches an ask category.
2. **Fix.** One PR per issue. The test that reproduces the report is written first and fails before
   the fix. Each PR gets one full independent review and the PR test tier, plus Windows and macOS if
   it is platform-sensitive.
3. **Merge.** The agent merges a fix PR to `main` only when its review passed, its CI is green, and
   its changeset is a patch. Patches merge one PR at a time. If a minor's train is running, `main` is
   merged into it as usual.
4. **Announce, then release.** Once the gates pass on `main`, the agent posts on the "Next release"
   issue that the patch, with its fixes, releases in two business hours (US Mountain time) unless
   someone holds it. Then it removes the hold and the release runs.
5. **Confirm.** The rollout checks for the fixed issues run as for a minor. When they pass, the agent
   closes each issue with a link to the release and tells the reporter.

### Limits

- **Patch gates.** The API spec is unchanged from the previous release. No error code, reason value,
  message text or default changes ([consumer-contract.md](consumer-contract.md) maps them). The
  consumer's plan-diff against the patch is clean. A consumer may classify some failures by message
  text and forward only known reason values, so a change that looks harmless here can break it. A
  fix that fails a gate goes to the next minor. An additive exception (an optional field or a new
  code) needs the maintainer's named approval in the PR and a consumer confirmation that it
  tolerates the addition.
- At most one patch a day, and at most five fixes in one.
- A fix that fails its rollout check is reverted in the next patch. A second failed fix for the same
  issue goes to a person.
- A patch never carries a breaking changeset; the release check refuses one.
- A Publisher patch never moves a downstream deployment by itself. Consumer bumps stay
  human-reviewed, at most one a day.

Done: the `regression`, `needs-info` and `community` labels exist on the repository.

TODO, to set up: issue forms that require the version (PR #2796); the scheduled triage agent
and the patch agent it hands reproduced issues to; the two-hour hold window on the "Next release"
issue; rollout checks that open issues when they breach.

### Maintenance patches for a held version (exception)

Only the current line gets patches, with no backports, with one exception. While a downstream
consumer is held on the previous minor, a defect hurting its production may be fixed in a
maintenance patch:

- The maintainer approves each one. Agents never start one.
- It is cut from the previous release's tag on a short-lived `maint/<minor>` branch, with the same
  fix already merged to `main`.
- It is published under a non-`latest` npm dist-tag.
- The branch is deleted when the consumer moves to the current minor.
- The release workflow releases only from `main`, so this is a manual release. Its steps are written
  down when first needed.

## 5. Community contributions

PRs from outside the team will not follow this process, and they should not have to. A Publisher
reviewer decides whether a contribution goes in and into which release. An agent then does the
process work around it and keeps the author informed.

1. **Intake.** A PR from someone outside the maintainers is labelled `community`. Within two
   business days the triage agent thanks the author, checks the DCO sign-off, and posts a summary:
   what the change does, whether it is breaking, and what the process still needs (tests, changeset,
   upgrade row, docs). It requests a review from the code owners.
2. **CI.** Workflows on a fork's PR run only after a maintainer approves them, and never with
   secrets. The quick and PR tiers run then. Real-warehouse, Windows and macOS runs wait until the
   contribution is accepted and its code has been read.
3. **Reviewer decision.** Within a week a reviewer records one of four outcomes on the PR: accept for
   a patch, accept for the next minor (it becomes a row in that release's plan), request changes, or
   decline with a reason. A change to behavior or design is first discussed in an issue.
4. **The agent ushers it.** After acceptance the agent adds what the process needs without rewriting
   the author's change: the changeset, the upgrade row, a migration-number reservation, extra tests,
   docs. It pushes to the author's branch only when the author allows maintainer edits and agrees.
   Otherwise it opens a follow-up PR built on theirs, with the author credited. Accepted
   contributions then board the train or ship in a patch like any other PR.
5. **Credit and close.** The release notes credit the author. When the release ships, the agent
   comments with the version that carries their change.

An agent never merges a community PR without a reviewer's acceptance, and never runs a fork's code
with secrets.

Done: automatic `community` labelling, and review routing: the labelling workflow (PR #2797)
requests the maintainer's review, so no CODEOWNERS file is needed.

TODO, to set up: a section in [CONTRIBUTING.md](../CONTRIBUTING.md) describing this path.

## 6. How agents run it

### What the agent decides, and what it asks

The agent finishes everything it can before it asks anything.

- **Decides and logs:** anything reversible inside one PR: names, wording, test fixes, refactors,
  conflict resolutions, CI flakes.
- **Asks:** public behavior, public API shape, a removal, a security property, a consumer contract,
  or a reached cap.
- **Never:** admin actions, cloud permissions, repository settings, merges to `main`, anything
  published in a person's name. Patch fixes are the one exception to merging to `main` (section 4).
- **How it asks:** a question blocks only its own PR. Open questions go into one digest on the
  tracking issue, each with a recommended answer, posted once a day or when every lane is blocked.
  Answers are written back into the plan, so nothing is asked twice.

### The ledger

The phases run hours or days apart, in separate agent runs. None can rely on another's memory.

- **The spec stays fixed.** Plan parts 1 to 15 change only through a reviewed edit, logged under
  Decisions.
- **The steps are a ledger.** Each step records its status (`pending`, `claimed`, `done`,
  `blocked` or `failed`), who claimed it and until when, its inputs, its outputs (SHAs, run ids,
  tags, deploy ids) and its evidence.
- **One writer per step.** An agent claims a step with a lease and renews it while working. Another
  run may take over a step whose lease expired, resuming from its recorded outputs.
- **Every run starts the same way:** read the ledger, take the first step whose dependencies are
  done, do it, record the result, then stop or take the next.
- **Where it lives.** The plan merges to `main` with the plan PR. The ledger is a JSON file and a
  readable summary on a `release-state/<minor>` branch (`release-state/<version>` for a patch),
  committed with `[skip ci]`, so its history is the audit trail and writes never start CI. The
  tracking issue mirrors a summary for people and carries the question digests. The train manifest
  is part of the ledger. One ledger covers both repositories: the consumer's steps are rows in it,
  with the consumer PR, the release brief and the health readouts as evidence. The repository is
  public, so the plan and the ledger carry no deployment cell names, customer names or metric
  values; those live in the consumer's private records, linked by reference.

TODO: the ledger's file names, JSON schema and lease length are not fixed yet. The `release-run`
skill uses a proposed shape until the tooling lands.

### Running unattended

The plan is written locally and the run is handed to a coordinator agent on a long-running dev
machine. Shell watchers follow CI and wake it only on a result, so waiting costs no tokens. Check in
by reading the tracking issue.

- **The run's token cannot admin-merge.** It holds a fine-grained token for this repository
  (contents and PRs on unprotected branches, Actions dispatch, issues). The maintainer runs the
  replay to `main` with their own credentials.
- **Processes do not survive a stop.** Only background agent sessions resume, and watchers do not.
  The coordinator re-creates them from the ledger.
- **Caps hold.** The plan sets limits on concurrent agents and review rounds, and the ledger tracks
  CI minutes and tool calls. At a cap the coordinator stops and asks.

### Costs

Most of the cost was in waiting and in re-running work nobody needed.

- **CI runners.** No CI on train steps or intermediate merges to `main` (`[skip ci]`). Windows and
  macOS, the scarcest runners, run at checkpoints only, and the gates on `main` reuse the checkpoint
  for an identical tree. The `cross-platform` label goes only on platform-sensitive PRs. Rerun failed
  jobs only. Quarantine a test that flakes twice.
- **AI tokens.** Agents never wait on CI; a shell watcher resumes them on a failure. Each PR gets one
  full review and at most two delta reviews. Full reviews of risky code (addressing, durability,
  locks, storage) use the strongest model. Delta reviews, CI triage, docs conflicts and PR
  descriptions use a cheaper one. Scripts do the mechanical work. CodeRabbit is requested once and
  never waited for.

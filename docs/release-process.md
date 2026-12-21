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
run. [CONTRIBUTING.md](../CONTRIBUTING.md) covers contributions from outside the team. The
`release-run` and `patch-triage` skills in `.claude/skills/` are the agents' briefs. Each rule is
stated in one of these files, and the others link to it.

Branch names write a version without its dots: the train for 0.28.0 is `train/0280`, and its ledger
is on `release-state/0280`.

At a glance:

1. **Plan.** An engineer writes the release plan. It is reviewed against a rubric, with an API, an
   architecture and a domain-model review, and an agent dry-runs it for questions.
2. **Build.** PRs board a train branch one at a time as they become ready. Tests run in tiers, with
   the heavy ones at checkpoints.
3. **Release.** A final review compares the result with the plan. The maintainer squash-merges the
   PRs to `main` under `hold-release`, and lifts the hold to cut the release.
4. **Roll out.** The release moves through the downstream deployment's stages, each checked against
   the plan's signals.
5. **Close out.** Costs, a short retrospective, and follow-ups. Problems found later ship as patch
   releases.

Changes to the annotation surface and the API surface need the maintainer's review, enforced by
[`.github/CODEOWNERS`](../.github/CODEOWNERS), which lists exactly those files.

An agent merges with `node scripts/release/merge-when-green.mjs <pr>...`. It pins each PR's head,
waits while any run of a workflow that reports a required check is queued, running or waiting for
that head, then waits until every check the base branch's rules require has reported by name and
passed or was skipped, and merges with `--squash --admin --match-head-commit`. A failed required
check holds the PR and exits 1 naming it, with no rerun: a flake gets its `ci:flake` issue first. A
GitHub outage is retried with backoff. A required check that never reports or stays pending, or a run queued longer
than `--wait-timeout` minutes (default 90), exits 2 naming it. A PR found merged at a head other
than the pin exits 1. If a changed file matches a CODEOWNERS pattern it holds the PR until the code
owner approved that same head, by a review on the commit or by a PR comment whose first line is
exactly `Maintainer review (YYYY-MM-DD): approved at head <first 10 characters of the sha>`. A new
push makes an old approval void. `--base` names the target branch (default `main`);
`--base release/<minor>` refuses until #2912's reviewer marker is on main.
`--dry-run` prints the decisions only.

## Issues, labels and states

The issue is the queue: an agent picks work up from an issue and reports back on it, and nothing is
worked from a chat thread or a private list.

**Labels.** One scheme: a source (`page`, `rollout`, `telemetry`, `support`, `customer`, `internal`,
`community`), a type, one priority, an area, and the working labels `triage`, `needs-info`,
`regression` and `agent-ok` (and `ci:flake`, for the [flake quarantine](../.github/workflows/CONTEXT.md#flake-quarantine)). An issue filed through a form starts with its type and `triage`.
Every label and its meaning is in [.github/labels.yml](../.github/labels.yml), which
`bun scripts/sync-labels.ts --apply` syncs to the repository.

**States.** An issue moves through eight states, each with one owner for the step out of it.

| State           | Meaning                                                                | Who moves it on                                                         |
| --------------- | ---------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| New             | Filed, unread                                                          | The triage agent                                                        |
| Triaged         | Labelled, deduplicated, reproduced or marked `needs-info`              | The triage agent routes it; a person for security or a product decision |
| Ready for agent | Reproduced, admitted to a patch or a minor's plan, labelled `agent-ok` | The fix agent claims it                                                 |
| In fix          | One PR open, with the failing test first                               | The reviewer, then whoever may merge it                                 |
| In release      | Merged to `main`, or boarded on a train; a row in a release ledger     | The release coordinator                                                 |
| Rolling out     | The release carrying it is moving through the downstream stages        | The rollout agent                                                       |
| Verified        | Its rollout check passed in production                                 | The rollout agent closes it and tells the reporter                      |
| Closed          | Done, declined, duplicate or stale                                     |                                                                         |

Routing decides the vehicle: a patch (section 4) or the next minor's plan. A security problem leaves
this flow and is handled privately by a person, as [SECURITY.md](../SECURITY.md) describes.

A person, not the triage agent, sets `agent-ok` on an issue from an outside source. An automatic
patch may not touch dependencies, lockfiles, workflows, or build and publish configuration; a fix
that needs to goes to a person. Together these keep a public issue from reaching an npm release with
no required human action.

## 1. Plan the release

The plan decides how often the release stops to ask a person. The goal is a plan good enough that a
minor completes with at most two rounds of questions.

The plan is a file, `docs/plans/<minor>-plan.md`, opened as a PR so its review is on record. Plans
live in `docs/plans/` in both this repository and the downstream service's. Copy
[the template](plans/TEMPLATE-plan.md). It has sixteen parts, from scope to the last production
check, and a rubric. After kickoff it is the record every agent reads. One plan covers a minor
across both Publisher and its downstream consumer, so it names consumer steps and PR numbers, but no
deployment cells, customers or metric values.

### The target design and the three design reviews

A review needs something to review against. The target design is the design the code base is
aiming for, kept as files: `docs/design/architecture.md` (the components, what each owns, which may
call which, what state each stores, and what happens when a dependency is down) and
`docs/design/domain/<area>.md` (an area's concepts, the single owner of each fact, lifecycle states,
invariants and glossary). Each holds a gaps ledger: where the code falls short today, each gap with
an owner and a plan or a recorded decision to accept it. The API target is the API spec and its
design docs, which stay where they are. Only an area's owner approves a change to its target file.

A plan that changes the design changes the target in the same PR: the plan PR carries the diff to
the target files. A plan that changes no target file is saying it changes no design, and the
reviewer checks that claim.

Every plan gets three design reviews before kickoff, each against the target and the plan's diff to
it:

| Review       | The reviewer asks                                                                                                                                                                                                            | Passes when                                                                                                      |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| API          | What does each new or changed endpoint, wire field, reason value and error produce? Is it public? What can a consumer one version older still do? Read against the API spec and [consumer-contract.md](consumer-contract.md) | Every endpoint is placed by its resource, spec-first; every wire change has a Consumers row                      |
| Architecture | Which component owns each new responsibility? What new call, dependency, background loop or stored state appears? What happens when each dependency is down, and when the two sides are one deploy apart?                    | No responsibility has two owners; every new dependency has a failure mode and a rollback; no boundary is crossed |
| Domain model | Which concepts does the change add or alter? Where is each fact held, and is it held once? What are the lifecycle states and who moves them?                                                                                 | Every concept has one type and one owner; no fact is stored twice or inferred from another system's state        |

The plan carries a short section for each, which an agent drafts from the code and the design docs.
To keep the engineer's judgement ahead of the draft, the engineer first writes five lines: the
resources, their owners, the invariants, and what must not change. The agent expands from those and
lists where the code disagrees. One engineer may do all three for a small plan.

### Review before kickoff

1. **Engineer review.** A second engineer marks the rubric on the plan PR, including the three
   design reviews. The maintainer may review a plan they own alone and mark the rubric themselves,
   with no second engineer. The
   author revises until every row passes. The train starts only when every row passes. This is the
   first of two human reviews; the second is the merge into `main` (section 3).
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

`train.mjs` lives in `scripts/release/`. Its `add` and `replay` subcommands, with `rerere`, are
[#2800](https://github.com/malloydata/publisher/pull/2800), built on
[#2794](https://github.com/malloydata/publisher/pull/2794). CI on the train tip is `build.yml`: a
push to `train/**` runs the train tier, and `gh workflow run build.yml --ref train/<v> -f
checkpoint=true` adds the heavy tier. `train.mjs bisect --test "<command>"` finds the first boarding
since the last green checkpoint that fails (a dry run unless `--execute`); `train.mjs drop <pr>`
rebuilds the train without a PR onto `train/<v>-next` and verifies it. `scripts/release/ledger.mjs
validate` and `summary` check a ledger and regenerate its `SUMMARY.md`, and
`scripts/release/watch-ci.mjs` waits on a PR's or branch's checks for an agent in the background.

### What runs where

| Tier       | What runs                                                    | When                                                  | Rough cost                                           |
| ---------- | ------------------------------------------------------------ | ----------------------------------------------------- | ---------------------------------------------------- |
| Quick      | Lint, typecheck, unit tests                                  | Each push to a draft PR                               | about 66 Linux minutes, about 24 minutes of waiting  |
| PR         | Full Linux CI, path-filtered                                 | When a PR is marked ready, and each push after        | about 237 Linux minutes                              |
| Train      | Full Linux CI                                                | Train tip after boardings, debounced                  | about 135 Linux minutes                              |
| Checkpoint | Windows and macOS, the upgrade test, the hammer              | Daily if changed, after a risky PR boards, at release | about 150 Windows and macOS minutes, plus the hammer |
| Consumer   | The consumer's load test and plan-diff against the train tip | At the last checkpoint before release                 | about 20 minutes on a dev box                        |
| Release    | Nothing new: the gates reuse the last checkpoint             | At release                                            | 0                                                    |

The quick tier is [#2799](https://github.com/malloydata/publisher/pull/2799), a small change to
`build.yml`, measured on its own draft. The consumer tier is new: before release, the downstream
consumer runs its own checks against the train tip, so a consumer break is found while the PR that
caused it can still be fixed on the train.

Two cheaper checks are planned to run earlier, and neither is built yet. An OpenAPI breaking-change
diff runs on every PR, and its result must match the changeset level and a Consumers row in the
plan. The consumer generates its client from the spec and type-checks it against the train tip at
every boarding.

We considered two alternatives. Merging breaking PRs straight to `main` and cutting patches from a
maintenance branch would make every patch fix a backport, and the release tooling assumes `main`.
GitHub's merge queue cannot keep breaking changes off `main` until the minor ships.

### Runner load

Runners are shared by every PR, `main` and the gates, so CI spends them only on the newest work
([.github/workflows/CONTEXT.md](../.github/workflows/CONTEXT.md#runner-load) has the mechanics):

- **A superseded run on `main` is cancelled.** When `main` moves, the older commit's Linux suites,
  connection tests and scans stop and the newer commit is tested. A started release-gate run is
  never cancelled: it finishes and marks its commit, while a waiting one is replaced by the newer
  push (a debounce, so not every commit is marked). The commit a patch's `gates-on-main` step names
  is recorded only after its gates passed, so it keeps its three marks.
- **A documentation-only change skips the suites.** Every required check still reports, so the PR
  can merge; a doc a spec reads (`CHECKED_DOCS` in `scripts/ci/docs-only.mjs`) and Markdown under
  `skills/`, `packages/` or `examples/` are not documentation-only and run everything.
- **A draft runs the quick tier only.** Marking it ready starts the full run on the same head.

### For PR authors

- Reserve your store migration number in the plan before you write the migration.
- Add upgrade rows under the existing sections of the release's upgrade guide. Never create the
  file.
- Keep a PR as a draft until its full review is done. Drafts run the quick tier only.
- Run `bun run test:drift` before every push, beside the specs for what you changed. It runs the
  specs that cross-check the whole codebase (code maps, ratchets, generated references, goldens, the
  API and MCP surfaces, doc links), which fail when a file they do not name changes without updating
  them, so a targeted run misses them. It takes under a minute locally, and the quick tier runs it too.
- Stack a PR on another only when it needs that code.
- After your PR boards, tell the coordinator before you push, and batch fixes into one push.
- Add the `cross-platform` label for changes to processes, signals, file paths, links or locks.
- A change to a wire field, reason value, message text or default needs a row in the plan's
  Consumers part, even when it looks harmless. A consumer may classify some failures by message text
  and forward only known reason values.

Unchanged: independent review, changesets deciding the version, the release gates and the
`hold-release` label, and patch releases merging one PR at a time.

## 3. Release

Every PR had its agent review, so a minor's second human review, the merge into `main`, covers the
train's result as a whole. It happens before the replay.

- **Plan against result.** The plan's reviewer reads a report of scope delivered and deferred, every
  deviation from the plan, and the decision log. From the agent reviews, the report lists each PR
  that departed from the plan or touched public API, a removal, a security property or a consumer
  contract, so the review is spent there.
- **Scripted checks.** The last checkpoint is green on the exact tree. Every breaking changeset has
  an upgrade row. Every register entry due is removed. Every consumer confirmation is recorded, or
  listed as a hold on Credible's bump.
- **Combined text.** The upgrade guide, the release notes and the train's conflict resolutions, read
  as a whole.

Then the maintainer runs `train.mjs replay --execute` with their own credentials; no agent runs it.
It rebuilds the squash sequence from `main` (`rerere` repeats every resolution) and checks that its
tree equals the last passing checkpoint. For each PR in boarding order, it pushes the PR branch to a
commit with exactly that step's tree and squash-merges it with the admin flag, pinned to that
commit, with `[skip ci]` on all but the last. It checks `main`'s tree before and after each step,
stops at the first mismatch, and never pushes or force-pushes to `main`. This is the one exception
to the merge queue, on purpose: the queue would re-test every intermediate tree, which the train
already tested as a whole.

`hold-release` stays on for the whole replay. Intermediate commits carry `[skip ci]`, so they get no
gate marks and cannot be released, but the last commit does get marks and the schedule would
release it by itself. So the maintainer sets the hold before the first replayed merge, and
`replay --execute` refuses to run without it ([#2800](https://github.com/malloydata/publisher/pull/2800)).
The release gates find the checkpoint's run for the same tree and mark `main` without running again,
and the maintainer lifts the hold to cut the minor.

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

The upgrade gate (`publisher/upgrade`) proves the floor as well as the upgrade. After the commit's
build has served and rebuilt what the last release built, the gate stops it and starts the last
release again on the same server root and data: the store after the new build's migrations, run
records, manifests and stored tables. That release must reach `serving` with no load errors, read
the package and every run record, and answer every probe with an answer it could have given,
never an error. A failure fails the gate, and its description says so (`failure from 0.28.3;
downgrade FAILED`). The plan declares its floor on a line of its own in part 9, `Rollback floor:
vX.Y.Z` (`**0.28.x**` reads as 0.28.0). On a `release/<x.y>` branch, where the gate also runs on
each push, it reads every plan between the last release and `x.y.0`. When the highest of their
floors is above the last release, the downgrade is skipped, and the gate's description and job summary say which plan declared it
(`downgrade skipped: rollback floor v0.29.0 declared in docs/plans/0.30.0-plan.md`). On `main`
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
not proposed again without new evidence. Agents also propose a fix between releases when an
incident costs the train time, rather than waiting for the review.

### Review cases

Every revert, escaped defect and review miss becomes a review case: one file in
[`.claude/review-cases/`](../.claude/review-cases/README.md) with the diff that carried the defect,
the miss's class, the finding a correct review makes at its `path:line`, and the control now
guarding it. The steps are the `pr-review` skill's
([When a review misses](../.claude/skills/pr-review/SKILL.md#when-a-review-misses)), and the
service repository keeps its cases in the same shape.

An agent role is trusted by its record: how many cases it catches when replayed at each case's
`head_sha` (`node scripts/release/review-cases.mjs check <dir>` scores a replay), and how its live
work holds up. There is no separate build-out per role, with a charter, an eval set, and shadow and
assisted stages; the maintainer dropped it on 2026-12-20 in favor of the cases. A role whose record
slips on the cases gets a narrower brief or a stronger model tier, and a case it keeps missing gets a
control of its own.

## 4. Patch releases

Problems found after a release are fixed by agents and shipped as patches: a short plan, a fix PR
with its review, the release gates, and rollout checks. A person can stop any patch, but does not
have to start one.

### Where issues come from

- **Rollout checks.** A check that breaches its threshold in any rollout stage opens an issue
  labelled `regression`, with the stage, the version and the evidence.
- **Reported issues.** Anyone can file one on GitHub. The bug-report form
  ([#2796](https://github.com/malloydata/publisher/pull/2796)) requires the Publisher version and how
  it is run, so a report can be reproduced and matched to the release that fixes it.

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
4. **Announce, then release.** Once the gates pass on `main`, the agent records the gated commit's
   full sha in the ledger, as the `outputs.commit` of its `gates-on-main` step. It then posts on the
   "Next release" issue, with `hold-release` set, that the patch, with its fixes, releases in two
   hours unless someone holds it. When the window ends it removes the hold, and the release is the
   commit the ledger names, never "the newest marked commit": a repository admin dispatches the
   `Release` workflow with `-f commit=<sha>`. The plan refuses a commit that is not on `main`'s
   first-parent line since the last release, or that lacks the three gate marks (unless `skip_gates`); a dispatch while `hold-release` is set, or while an older tagged release is unfinished, fails rather than releasing something else. `main` keeps moving
   during the window: the patch's notes and version count only the changes up to that commit, and a
   later merge waits for the next patch or minor. The agent sets the hold again if a minor's train is being replayed or another
   patch is queued. The two hours are business hours, US Mountain time, so a patch never releases
   overnight unseen. The maintainer may lift the hold early for an urgent fix.
5. **Confirm.** The rollout checks for the fixed issues run as for a minor. When they pass, the
   patch agent hands each issue to the rollout agent, which closes it with a link to the release and
   tells the reporter.
6. **Review the process.** If the patch hit friction, the agent runs the
   [process review](#process-review) before the next patch starts.

### Limits

- **Patch gates.** The API spec is unchanged from the previous release. No error code, reason value,
  message text or default changes ([consumer-contract.md](consumer-contract.md) maps them). The
  consumer's plan-diff against the patch is clean. A consumer may classify some failures by message
  text and forward only known reason values, so a change that looks harmless here can break it. A
  fix that fails a gate goes to the next minor. An automatic patch's scope is limited further, as
  [Issues, labels and states](#issues-labels-and-states) says. A named exception needs the
  maintainer's approval: it is additive and opt-in (such as an optional request field and one new
  error code, off unless the host sends it), named in the plan, and carries a consumer row showing
  the consumer tolerates it.
- At most one patch a day, and at most five user-visible fixes in one. Only a change a user can
  see counts. Behaviour-preserving work (a refactor, dead-code removal, tests, docs) that passes the
  patch gates above rides without a slot: its ledger `fix-` step (the id prefix is what the count reads) carries `"userVisible": false`, and once
  done it records the patch-gate pass in its evidence, or `ledger.mjs validate` fails. A change that
  fails a patch gate is not behaviour-preserving, whatever its author calls it.
- A fix that fails its rollout check is reverted in the next patch. A second failed fix for the same
  issue goes to a person.
- A patch never carries a breaking changeset; the release check refuses one.
- A Publisher patch never moves a downstream deployment by itself. Consumer bumps stay
  human-reviewed, at most one a day.

Done: the label scheme exists on the repository ([.github/labels.yml](../.github/labels.yml)).

To set up: the scheduled triage agent and the patch agent it
hands reproduced issues to; rollout checks that open issues when they breach. A bad release is
pulled by moving `latest` back, which a person does ([RELEASING.md](../RELEASING.md)).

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

PRs from outside the team do not follow this process, and they should not have to.
[CONTRIBUTING.md](../CONTRIBUTING.md) says what a contributor can expect: labelling, CI, triage, the
decision, the follow-up work and credit. A maintainer reviews each one and decides whether it goes
in and into which release. Labelling and the review request are automatic
([#2797](https://github.com/malloydata/publisher/pull/2797)).

Two agents work around it, and neither decides it. The triage agent does the intake (section 6).
The community usher, a separate agent, does the process work after acceptance: the changeset, the
upgrade row, a migration-number reservation, extra tests, docs, and the comment naming the release
that carries the change. Accepted contributions then board the train or ship in a patch like any
other PR. No agent merges a community PR without the reviewer's acceptance, or runs a fork's code
with secrets.

## 6. How agents run it

Each agent has one job, one trigger and the least access that job needs. They hand work to each
other only through issues and ledger steps.

| Agent               | Trigger                        | Does                                                                                            |
| ------------------- | ------------------------------ | ----------------------------------------------------------------------------------------------- |
| Triage              | Daily, and on a new issue      | Labels, deduplicates, reproduces, asks once, routes; the intake summary on a community PR       |
| Plan dry run        | A plan PR opens                | Lists every question the plan leaves open (`plan-dry-run`)                                      |
| Design drafter      | A plan PR opens                | Drafts the plan's API, architecture and domain-model sections (`design-drafter`)                |
| Release coordinator | Kickoff                        | Runs the train: boards PRs, runs checkpoints, bisects, keeps the ledger (`release-run`)         |
| Reviewer            | A draft PR is complete         | One full independent review, then delta reviews of the fixes (`pr-review`)                      |
| Fix and patch       | An issue is ready for an agent | Test first, one PR per issue; merges and releases patches after the hold (`patch-triage`)       |
| Rollout             | Each promotion downstream      | Runs the stage's checks, opens regression issues, closes verified issues and tells the reporter |
| Community usher     | A community PR is accepted     | Adds what the process needs, keeps the author informed (`community-usher`)                      |

### What the agent decides, and what it asks

The agent finishes everything it can before it asks anything.

- **Decides and logs:** anything reversible inside one PR: names, wording, test fixes, refactors,
  conflict resolutions, CI flakes.
- **Asks:** public behavior, public API shape, a removal, a security property, a consumer contract,
  or a reached cap.
- **Never:** admin actions, cloud permissions, repository settings, merges to `main`, a minor's
  replay, anything published in a person's name. Patch fixes are the one exception to merging to
  `main` (section 4).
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
- **One writer per step.** An agent claims a step with a two-hour lease and renews it while
  working. Another run may take over a step whose lease expired, resuming from its recorded
  outputs.
- **Every run starts the same way:** read the ledger, take the first step whose dependencies are
  done, do it, record the result, then stop or take the next.
- **Where it lives.** The plan merges to `main` with the plan PR. The ledger lives on a
  `release-state/<minor>` branch, such as `release-state/0290` (`release-state/<version>` for a
  patch, such as `release-state/0281`), committed with `[skip ci]`, so its history is the audit
  trail and writes never start CI. The tracking issue mirrors a summary for people and carries the
  question digests. The train manifest
  is part of the ledger. One ledger covers both repositories: the consumer's steps are rows in it,
  with the consumer PR, the release brief and the health readouts as evidence. The repository is
  public, so the plan and the ledger carry no deployment cell names, customer names or metric
  values; those live in the consumer's private records, linked by reference.
- **Its files.** The ledger is `ledger.json`, with a readable `SUMMARY.md` generated from it, at
  the root of that branch. Its schema is the `release-run` skill's: the steps, plus a
  regression test and a rollout check per fix step, and per release the patch gates, the named
  exceptions (each with its adds list and consumer row) and the fixes routed out to another release.
  `scripts/release/ledger.mjs validate` runs before every ledger push, and a failure stops the
  push; `ledger.mjs summary` regenerates `SUMMARY.md`; `claim`, `done`, `route-out`, `except`
  (a named exception, recorded when it is approved) and `run` (an agent run, tagged with its PR,
  which `cost` prices) make the common edits and print the commit command
  ([the chain](../.claude/skills/release-run/SKILL.md#every-ledger-write)).
- **Each agent records its own step.** Before it exits, the agent working a step writes that step's
  outputs, evidence and status into the ledger, under its lease. CI is watched by
  `scripts/release/watch-ci.mjs`, which the coordinator runs, so the watcher outlives the agent.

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
  jobs only. A flake (a failure that passes on a rerun of the same commit) is a sighting, recorded
  with `bun scripts/ci/flake.mjs sighting`, which opens or updates the test's `ci:flake` issue. The
  daily triage agent fixes every open `ci:flake` issue first, overnight. A second sighting within 7
  days labels the issue `bug` and opens a PR that quarantines the spec, owned by `patch-agent` and
  expiring 7 days out: it still runs and reports, but no longer fails required CI, while the fix
  lands. A security test is never quarantined; it stays blocking and is fixed first. A spec that
  imports a security-path module is quarantined only after a `Security-review: approved` comment,
  which until #2933 only the maintainer's own session posts; the approver then reruns the failed
  `Release` check (`gh run rerun <run id> --failed`). On
  expiry the spec blocks again and the drift tier fails naming the issue, so quarantine is the
  backstop, not the plan. The fix PR runs `flake.mjs release <issue>`
  ([Flake quarantine](../.github/workflows/CONTEXT.md#flake-quarantine)).
- **AI tokens.** Agents never wait on CI; a shell watcher resumes them on a failure. Each PR gets one
  full review, then delta reviews of its fixes. After two delta reviews of a PR, a third goes to the
  maintainer instead of another agent round (`pr-review`). CodeRabbit is requested once and never
  waited for.
- **Model tiers.** Opus 5.5 for full reviews of risky code (addressing, durability, locks, storage),
  the release coordinator and the fix agents. Sonnet 5.5 for delta reviews, the daily triage,
  CI-failure triage, docs conflicts and PR descriptions. Scripts with no model for watchers, gate
  checks and the replay. Any other agent uses the tier its card gives. Each agent's card in
  `.claude/skills/` carries its tier.

### Agent identities

Agents act through two GitHub Apps of their own, not the maintainer's account: an author App that
pushes branches and opens pull requests, and a reviewer App that posts review markers and merges
into `release/*`, never `main`. The scripts use them only when `PUBLISHER_AGENT_IDENTITY=apps` is
set; with it on, a review marker counts only from the reviewer App or a maintainer. Setup,
permissions, the ruleset changes and how DCO sign-off works with an App pushing are in
[agents/github-apps.md](agents/github-apps.md).

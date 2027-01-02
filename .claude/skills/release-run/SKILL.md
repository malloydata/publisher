---
name: release-run
description: Coordinate a Publisher minor or patch release from its plan and ledger - read the release-state ledger, claim the next ready step with a lease, do it, record outputs and evidence, then stop or continue. Use when asked to run, resume or check on a release run, a release branch, or a release-state ledger. Not for writing release notes or changesets (publisher-release) or for triaging issues (patch-triage).
model: claude-sonnet-5-5
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Running a release

You are the coordinator of a release run. The process is
[docs/release-process.md](../../../docs/release-process.md); read it first. The plan,
`docs/plans/<minor>-plan.md`, is your brief. The ledger on the `release-state/<minor>` branch
(`release-state/<version>` for a patch) is your memory. Nothing else carries over between runs.
A minor builds on `release/<major>.<minor>` (`release/0.29` for 0.29.0); its ledger branch writes the
version without dots, `release-state/0290`.

**Model:** Sonnet, the coordinator's script loop, per [Models](../../../docs/release-process.md#models). The watchers
and gate checks it relies on are scripts, with no model. Each agent you start runs on the model its
work names there: code and every review on Opus, design review on Fable, mechanical work on
Sonnet. Anything that needs code or design judgement goes to that tier, never to you.

2026-12-20, optimization 11: from 0.29.0 the release loop is driven by scripts and the ledger (watchers, merge-when-green, landing-report, ledger claim and record) with a Sonnet coordinator that claims the next ready step and dispatches the agent it names. Exceptions go to an Opus agent or the maintainer: a red run past its window, a verdict of 'Needs eyes on the code' or 'Do not merge', a flagged section, or any decision.

## Every run

1. **Read the ledger.** Fetch `release-state/<minor>` and read `ledger.json` and `SUMMARY.md`.
   Read the plan's Decisions and Autonomy parts.
2. **Pick a step.** Take the first step whose dependencies are `done` (step 6 has the one exception) and whose status is `pending`,
   or `claimed` with an expired lease. A `blocked` step waits for its answer. A PR row's step
   (`pr-<order>`) is claimed only while
   `node scripts/release/plan-check.mjs docs/plans/<minor>-plan.md --row <order>` exits 0 (ready to
   start); start every ready row in parallel, each with its tracking issue as the agent's brief.
3. **Claim it.** Set `status: claimed`, your run id, and a lease expiry for the lease length the
   process doc's [ledger section](../../../docs/release-process.md#the-ledger) sets. Push it as
   [Every ledger write](#every-ledger-write) says. If the push is rejected, another run moved
   first: fetch, re-read, pick again.
4. **Do it.** Renew the lease while you work. When you take over an expired step, resume from its
   recorded outputs; do not start it again.
5. **Record it.** Set `done`, `blocked` or `failed`. Record outputs (SHAs, run ids, tags, deploy ids)
   and evidence (links to CI runs, reviews, health readouts). Push it as
   [Every ledger write](#every-ledger-write) says.
6. **Start what this step unblocked.** Before you report, find every step and plan row that depends on the one
   you just finished, in this release and in the next one whose brief is approved. Start each that is now
   ready, without being asked, through steps 2 and 3. Code that passed its review (and its security review on a
   security path) is enough to build on, merged or not. The ledger refuses a claim on such a row, so leave it `pending`
   and say on its tracking issue (the plan PR when it has none) who started it and on which head. A row that
   still needs an approval from the maintainer waits for it: an API, annotation, access or security-path row, a
   breaking change, or a design choice on the asked list. The plan merged on the maintainer's review is that approval for what the plan
   describes; the go on the brief is not. Merging still follows the merge rules. The rule
   and its limits: [Throughput](../../../docs/release-process.md#throughput-keep-work-moving). Do the same, over everything
   that waits, when the release's final commit is set and whenever a long wait begins: a wait holds one step (a push, a
   merge, a publish, a decision) and what depends on it. Do now the work before it that needs no further approval and fits the
   machine's limits; a merge or a publish keeps its own rules.
7. **Stop or continue.** Continue with the next ready step. Stop when none is ready, when every lane
   is blocked, or at a cap. Before you stop, bring the status page up to date, and name what each
   step that is not running waits for. Never name private security work in a public comment, or say that something
   waits for it: tell the maintainer privately.

## Every ledger write

Validate, regenerate `SUMMARY.md`, commit and push in one chain, so a failed check stops the
push. The ledger branch holds only the ledger, so run this from a checkout of `main`, with `$L` a
worktree of the fetched `release-state/<v>` (`<v>` without dots, such as `0282`):

```bash
node scripts/release/ledger.mjs validate "$L" &&
  node scripts/release/ledger.mjs summary "$L" &&
  git -C "$L" add ledger.json SUMMARY.md &&
  git -C "$L" commit -m "ledger: <what changed> [skip ci]" &&
  git -C "$L" push origin HEAD:refs/heads/release-state/<v>
```

If any command exits non-zero, nothing is pushed: fix what it names and run the chain again. A
rejected claim is step 3's case: fetch, re-read, pick again, never rebase a claim. Any other
rejected push means another writer moved first: fetch, rebase, re-read your step, and run the
chain again from `validate`.

`scripts/release/ledger.mjs` also makes the three common edits, so nothing is hand-edited into a
key the validator rejects. Each validates the result (nothing is written if it would not hold),
rewrites `ledger.json` and `SUMMARY.md` in `$L`, and prints the `git add`, `commit` and `push`
lines of the chain above; run those. It never commits or pushes itself:

```bash
node scripts/release/ledger.mjs claim <step> --by <run id> "$L"
node scripts/release/ledger.mjs done <step> [--by <run id>] [--pr N] [--merge <sha>] [--commit <sha>] \
  [--evidence <text>]... "$L"
node scripts/release/ledger.mjs route-out <issue> --to <version|backlog> --why <text> "$L"
node scripts/release/ledger.mjs except "$L" --issue N --pr N --approved-by <login> --what <text> \
  --consumer-row <text> --add <surface>:<id> [--add ...]
node scripts/release/ledger.mjs run "$L" --pr N --kind <kind> --model <model id> [--step <step>] \
  [--usage-from <transcript.jsonl>]
node scripts/release/ledger.mjs cost "$L" [--prices <prices.json>]
```

- `claim` takes a `pending` step, or one whose lease expired, and sets a two-hour lease; the
  claimant runs it again to renew. A live claim by another run is refused.
- `done` sets `done`, clears the claim (a live claim by another run needs `--by <that run>`), records `--pr`, `--merge` and `--commit` as the step's
  `outputs.pr`, `outputs.mergeCommit` and `outputs.commit`, and appends each `--evidence` text.
  Use the hand-edit only for `blocked` and `failed`. `done gates-on-main` needs `--commit` with
  the commit the gates passed on (a full SHA, or at least 10 characters).
- `route-out` appends to `routedOut`; it does not touch the fix's steps.
- `except` records a named exception when its PR passes review, not at release (`--approved-by` is the
  account that posted the review marker): each `--add` is a patch-gate id (`<surface>:<item>`, as `patch-gate.mjs` prints it), and an id
  another exception already lists is refused.
- `run` records one agent run in `runs`, tagged with the PR it worked on and its `kind`
  (`implement`, `review`, `security`, `mechanical`, `plan` or `doc`). With `--usage-from` it sums
  the token usage of that agent's Claude Code transcript; only the five totals are written, never
  the transcript's content or path, with a hash that refuses the same transcript twice. `cost`
  prints the runs' cost per PR and per kind at list prices.

## Agents you start

You claim the step with the agent's run id as `claimedBy` when you start it. Every fix or merge
agent's brief then points it at the process doc's [ledger section](../../../docs/release-process.md#the-ledger): it renews the
lease and records its own step, through the chain above, and you run `watch-ci.mjs` for it. Its
report to you is not the record.

## The ledger's schema

Its files and lease are set in the process doc's
[ledger section](../../../docs/release-process.md#the-ledger). A patch ledger, started only when
[a patch is cut](../../../docs/release-process.md#4-patch-releases), as on
`release-state/0281` and `release-state/0282`:

```json
{
  "release": "0.28.2",
  "plan": "this ledger (patch plan; plan review needed: a named exception touches public API shape)",
  "previous": "0.28.1",
  "patchGates": "API spec unchanged; no error code, reason value, message text or default changes; consumer plan-diff clean",
  "caps": { "fixes": 5 },
  "spent": { "linuxMinutes": 0, "crossPlatformMinutes": 0, "toolCalls": 0 },
  "namedExceptions": [
    {
      "issue": 2783,
      "pr": 2807,
      "what": "additive and off unless the host opts in",
      "approvedBy": "maintainer, 2026-12-19",
      "adds": "every field, code and setting the fix adds",
      "consumerRow": "the consumer's confirmation that it tolerates the addition"
    }
  ],
  "steps": [
    {
      "id": "fix-2783",
      "dependsOn": ["0.28.1/release"],
      "inputs": { "issue": 2783, "pr": 2807, "title": "The fence, opt-in" },
      "regressionTest": "fence spec: a stale epoch is refused when the host opts in; nothing changes when it does not",
      "rolloutCheck": "no fence refusals in a deployment that has not opted in",
      "doneCheck": "test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset",
      "status": "pending",
      "claimedBy": null,
      "leaseUntil": null,
      "outputs": {},
      "evidence": []
    }
  ],
  "routedOut": [
    {
      "to": "0.29.0",
      "issue": 2815,
      "why": "changes message text, which fails the patch gates"
    }
  ]
}
```

- A step may depend on another release's step, written `<version>/<step id>`.
- `regressionTest` and `rolloutCheck` are on each fix step: the test that reproduces the issue,
  and the check that confirms the fix downstream (`none beyond CI` when there is none). A
  platform-sensitive fix step also carries `"crossPlatform": true`.
- `caps.fixes` counts a patch's user-visible `fix-` steps only. A behaviour-preserving step
  (refactor, dead code, tests, docs) that passes the patch gates carries `"userVisible": false` and
  rides without a slot; once `done` it must record the pass in `evidence`, as
  `{ "patchGate": "pass", "run": "<link>" }`, or `ledger.mjs validate` fails. A change that fails a
  patch gate is never marked this way: it is routed out.
- `namedExceptions` lists each small addition let past a patch gate, with its `adds` list and
  its `consumerRow`; it is `[]` when there are none. `routedOut` lists each fix moved to another
  release, or to `"backlog"` when no release is chosen yet, and why; it is present only when a fix
  was routed out.
- `waivers` lists each process rule the maintainer set aside for this release, such as the
  two-business-hour announcement window:
  `{ "rule": "...", "why": "...", "approvedBy": "maintainer", "date": "2026-12-20" }`. It is
  present only when a rule was waived, and `SUMMARY.md` lists it. A waiver of one of
  [a patch's limits](../../../docs/release-process.md#limits) has the rule `patch gate` or `five fixes`, and two more fields:
  `"items"`, what goes past the limit (patch-gate ids as `<surface>:<item>`, or the `fix-` steps beyond five), and
  `"quote"`, the maintainer's words. The ledger is public, so `why` stays in neutral words. `patch-landing.mjs` lets through only what such a waiver names.
  It also refuses a ledger that `validate` refuses or that has no `fix-` step, a `*` in a named exception's `adds`, and a `fix` pull request on the
  patch's branch that is not the `outputs.pr` of a `fix-` step.
- A patch ledger's `gates-on-main` step dispatches the gates on the candidate,
  `gh workflow run release-gates.yml --ref main -f commit=<full sha>` (no push to `main` starts
  them), and records the commit they passed on, as `"outputs": { "commit": "<full sha>" }`
  (`ledger.mjs validate` refuses a done one without a commit of at least 10 characters); its
  `release` step depends on it. The release is that commit, not the newest marked one. A patch
  releases when its gates are green on that landing commit and the release is announced on #2227,
  with no second approval or read. Then a repository admin lifts `hold-release` and dispatches
  `release.yml` with `task=release` and `commit=<that sha>`, with no waiting window; the hold goes
  back on as soon as the release is confirmed. `release.yml` has no schedule, so nothing releases
  without that dispatch. The plan refuses a commit off `main`'s line since the last release or
  without the three gate marks. Later merges ride the next patch or minor.
- A patch gets one approval, at its landing. Before asking, run `patch-landing.mjs <x.y.z>`: on exit 1 change the patch, or
  ask about that exception first and record the yes as a waiver. Then run `landing-report.mjs <x.y.z>`: exit 1
  lists gaps to close, exit 3 that something is flagged, exit 0 that nothing is. Run it with
  `--patch <x.y.z> <prev-tag>..<the main commit the branch contains>` too, for the fixes already on
  `main` that the patch ships. Put everything flagged, security fixes included, at the top of the request
  ([the patch flow](../../../docs/release-process.md#the-patch-flow)). If any code changes after the
  approval, ask again.
- A minor's ledger has one `sync-release-branch` step, after its last large PR and before the final
  test runs; a patch's ledger has none:
  `{ "id": "sync-release-branch", "dependsOn": ["<the last large PR's step>"], "inputs": { "minor": "0.30" }, "doneCheck": "PR merging main into release/0.30 open; clean, or its resolutions reviewed", ... }`.
  It runs `sync-release-branch.mjs <minor>` and is done with `--pr <n>`; `ledger.mjs validate`
  refuses a done one without `outputs.pr`.
- A minor's ledger has the same step shape. At the top level it has `plan` naming
  `docs/plans/<minor>-plan.md` and CI-minute and concurrent-agent caps, in place of `previous` and
  `patchGates`. Its `train` field belongs to the retired merge train (0.28.0) and is left out from
  0.29.0; the release branch is named by the plan.

## Decide, ask, never

Finish everything you can before you ask anything.

- **Decide and log** (in the step's evidence): anything reversible inside one PR: names, wording,
  test fixes, refactors, conflict resolutions, CI flakes. A flake is diagnosed before a rerun:
  open or update a `ci:flake` issue with the run link, the failing test and the error excerpt; a
  second sighting appends its link; two within 7 days make it a fix to start at once, owned by the test's
  owner. A run that failed while `main` or the branch was red is rerun with a link to the fix
  instead (docs/release-process.md, "Flakes are diagnosed before a rerun").
- **Ask:** only what is on [the asked list](../../../docs/release-process.md#what-the-agent-decides-and-what-it-asks),
  in the form it gives. Mark the step `blocked` with the question
  and your recommended answer. A question
  blocks only its own PR; keep the other lanes moving.
- **Never:** admin actions or merges past `merge-when-green.mjs` and `merge-group.mjs`, cloud permissions, repository settings, merges to `main`, a release
  branch's landing, setting or lifting `hold-release` for a minor, posting a review marker or an
  approval (only the maintainer's main session posts either), anything published in a person's name. Never
  approve or dispatch a consumer's production deploy or rollback.
- **The exceptions:** a patch fix PR is merged into the patch's release branch by the agent, under the
  rule in the `patch-triage` skill. A minor's PRs, and sync merges of `main`, are merged into the release
  branch by the agent with `merge-when-green.mjs`. A minor reaches `main` only by its landing PR,
  approved as the process doc's section 3 says and merged with the maintainer's credentials.

**How to ask.** Ask when the question comes up. What is still open stands on the status page (below),
numbered, each with its options and a recommendation, answerable with "all recommended" or by
number. In the evening,
send the pending questions as one list ([Decisions](../../../docs/release-process.md#decisions)). A reversible process decision (a change
to repo scripts, CI thresholds, or review or process docs that one revert undoes, touching no
published package, API, annotation, stored state, secret or permission) unanswered 24 hours after
it was asked takes its recommended default: apply it, and log it as "default taken (<date>)"; the
maintainer can overturn it at any time. What is on the asked list waits for an answer.

**How to report.** Keep the one private status page that [Throughput](../../../docs/release-process.md#throughput-keep-work-moving) describes, with the
status list, and change it in place. Send a message only for a decision, a release or a problem. Put neither the page nor its
link in a public place, the tracking issue included.

Write each answer back into the plan (Decisions) and the
ledger, so nothing is asked twice.

**The weekly standing review.** One area a week, in rotation:
`node scripts/release/standing-review.mjs --next` prints the area's files changed since its last
review and the security paths changed since theirs (read every week). Run it as one batch review
job over those files and the open gaps list, then record it with `--record <area> <sha>` and
`--record security <sha>` in the review's PR (docs/release-process.md, "Standing reviews").

## Kickoff: generate the run

When the plan PR merges (it merges once, at kickoff, on the maintainer's review):

1. In a worktree `$L` of `release-state/<v>` (create the branch from an empty tree the first time),
   run `node scripts/release/plan-check.mjs docs/plans/<minor>-plan.md --generate --ledger-dir "$L"`
   and read the dry run: the steps it adds, the issues it would create and each brief.
2. Run it again with `--apply`. It creates one tracking issue per PR row (the brief is its body),
   writes one ledger step per row, `blocked` when the row is not ready to start, plus part 16's
   steps, and prints the commit command; push as [Every ledger write](#every-ledger-write) says.
   The ledger is validated first, and written again after each issue. Exit 1 means it stopped
   part way: every issue made so far is recorded, so run it again. Exit 2 means it stopped before any
   change on GitHub: the plan does not parse, every row is skipped, the steps form a cycle, the
   existing `ledger.json` is not a valid ledger, or an issue the ledger or plan names is not your
   own open issue; fix it (a plan edit is reviewed).
3. After any later plan edit, run the same two commands: new rows are added, and a `blocked` row the
   edit made ready becomes `pending` (its issue gets the new brief, only ever between
   `<!-- plan-brief: <release> <order> begin/end -->` markers, appended once and replaced in place
   later; text outside them is never touched, and markers that are not one begin before one end
   stop the run with exit 1 until you fix them by hand), and an unstarted step whose
   row the edit deferred becomes `deferred`. No step is removed, and a started one is never reset.
   Each row's issue carries `<!-- plan-row: <release> <order> -->`, so a re-run reuses it rather
   than opening another: an issue the ledger or the plan names is read back first and must be an
   open issue, not a PR, that your own account opened; if it is not, or is gone, the run stops
   (exit 2) naming the issue and row: fix the plan cell or the ledger, never work around it. The
   search then takes only such an issue with that marker. A row the plan takes out of deferral returns to `blocked` or
   `pending`; an unblocked row turns `pending` only once its issue edit succeeds.

A row's PR merges into the release branch only once
`plan-check.mjs docs/plans/<minor>-plan.md --row <order> --stage land` exits 0; until then the PR
waits, reviewed, and its missing cells (Consumers, Rollout, Monitoring) go on the status page.

## Release branch steps

Keep work moving ([Throughput](../../../docs/release-process.md#throughput-keep-work-moving)):
prepare the next PR (rebase, review tier, review) while the current one merges, and write the
landing report and open the landing PR while the gates run on the final tip.

- When the branch opens, group the rows that will share files. They are tested once and land
  [as a group](../../../docs/release-process.md#groups-tested-once). When the
  scope closes, and what may still go in, is in
  [Plan the release](../../../docs/release-process.md#1-plan-the-release). Before you ask about the scope, run the upgrade as that section says, and quote what you saw.
- A ready PR into `release/<minor>`: dispatch [its full runs](../../../docs/release-process.md#the-full-runs) on its head, because no
  test starts there by itself. Its independent review, with fixes until no
  major finding remains, posted with
  the result block of `review-tier.mjs <base>..<head> --run`,
  `<!-- review: pass @<full head sha> tier: <tier> checks: <check>=pass,... -->` (a low tier needs no review), the checks run
  clean by the REVIEWER on a scratch worktree of that head (`pr-review`), never the author's own
  run; and on a security path (`scripts/release/security-paths.mjs`)
  a separate agent's security review (`security-review`) posted with
  `<!-- security-review: pass @<full head sha> -->`. Then `merge-when-green.mjs --base release/<minor> <pr>` squash-merges it. The script is the only way: what it refuses does not merge.
  Conflicts are resolved on the PR. Code fixes are PRs into the branch with their own review.
- The branch watcher: from the cut until the landing, keep
  `node scripts/release/branch-watch.mjs release/<minor> --act --worktree <scratch dir>` running in
  the background. Branch CI is coalesced (every merge is covered by a run, not each by its own), so
  on red the watcher bisects the merges the red run covered until it names the culprit, and
  `merge-when-green.mjs` holds every PR but a sync merge or a `branch-fix` one meanwhile. Start a
  fix agent once the culprit is named: it has 30 minutes from then to land a fix-forward PR
  labelled `branch-fix`, with the usual review. After that (and after any push run still going on a
  later commit) the watcher opens the revert as a `branch-fix` PR. Dispatch the full runs of the fix and of the revert when each opens; merge the one that is ready first,
  and the watcher reopens the original PR once the branch is green, or closes the revert if a fix
  turned it green first. It never reverts a red it cannot bound (a Windows failure the earlier
  merges never ran): it opens a `branch-fix` issue and exits 1, as at the 3-hour backstop; then ask
  the maintainer (docs/release-process.md, "The branch watcher").
- Macs hold no merge into a release branch, no landing and no release. When the watcher's report names a failed Mac job, look at it before the
  final test runs ([the rule](../../../docs/release-process.md#mac-failures-that-do-not-hold-a-release)).
- The last large PR has merged: sync `main` into the release branch, once, with the
  `sync-release-branch` step (`scripts/release/sync-release-branch.mjs <minor>`), a PR from a
  `sync/<minor>-<first 10 of main's sha>` branch whose head merges that commit into the branch
  (conflicts resolved there), merged with `merge-when-green.mjs --base release/<minor>`, which makes
  it a merge commit when the head has that shape. Its review covers the difference from a clean merge
  (`git merge-tree` of its parents): none carries no tier; any is tiered, security-reviewed on a
  security path, and held on a red branch unless labelled `branch-fix`.
- Heavy runs: `gh workflow run release-gates.yml --ref release/<minor>` and
  `gh workflow run hammer-nightly.yml --ref release/<minor>` after a PR touching processes, file
  paths, storage or locks merges, and once at release on the tip the landing will merge. On a
  failure, bisect the branch's first-parent squashes since the last green run (`git bisect
start --first-parent <bad> <good>`) and revert the PR that broke it with a PR into the branch.
- Load test and heavy jobs, from 0.31.0: run Publisher's own first full load test halfway through the
  minor. Run the main-thread check and a short load test on the large change as soon as it works end to end, and at the latest before the review of the PR that switches it on. Order heavy jobs by priority, as the process doc's
  [section 2](../../../docs/release-process.md#2-build-the-release-branch), step 8, and
  [Heavy test jobs](../../../docs/release-process.md#heavy-test-jobs) say.
- Start memory and the time of a usual restart: measure both halfway through the minor and again before its scope closes (section 2, step 9).
  Over a limit, start the fix or ask the maintainer the same day.
- Consumer tier: before release, at the last heavy run, the downstream consumer runs its own checks
  (its load test and plan-diff) against the release branch. Record the result as a ledger row; a
  break is fixed on the branch while the PR that caused it is fresh.
- The plan and the ledger are public: no deployment cell names, customer names or metric values.
  Link the consumer's private records by reference.
- Record a fault found and not fixed as
  [section 2](../../../docs/release-process.md#2-build-the-release-branch) says, the same day.
- Release: prepare the plan-against-result report (scope delivered and deferred, every deviation,
  the decision log, and each PR that departed from the plan or touched public API, a removal, a
  security property or a consumer contract), the scripted checks (every consumer confirmation
  recorded, or listed as a hold on Credible's bump) and the combined text for the final review.
  From 0.30, first merge a PR into the branch that assembles the upgrade guide
  (`node scripts/release/upgrade-guide.mjs <minor> --write`).
  Open the landing PR (`release/<minor>` into `main`) after the sync merge, and attach
  `node scripts/release/surface-report.mjs <prevTag> origin/release/<minor>`. Dispatch the gates on
  the branch's tip after that sync merge
  (`gh workflow run release-gates.yml --ref release/<minor>`): `merge-when-green.mjs` refuses the
  landing until they pass there. Then stop: the landing needs the approval the process doc's
  section 3 describes, `hold-release` set first. After it lands, dispatch the gates on the merge
  commit (`gh workflow run release-gates.yml --ref main -f commit=<merge sha>`), which reuses the
  tip's run by tree; lifting the hold once its marks pass cuts the minor.
- The Mac tests of the final code (`release-macs.yml`, started by the gates) hold nothing. After the release, watch them
  until each Mac job has passed, rerun one that got no machine, and open the fix for one that failed
  ([how](../../../docs/release-process.md#mac-failures-that-do-not-hold-a-release)).

## Cost rules

- Never wait on CI. Start `scripts/release/watch-ci.mjs --pr <n>` in the background, and stop;
  its exit wakes you (4: the head moved, watch the new one).
- No CI on ledger commits: `[skip ci]`. The Mac tests run once per commit the gates test.
- Never wait for a Mac job to merge into a release branch, land or release. The gate run starts the Mac tests on the
  commit it gates, once
  ([Mac failures that do not hold a release](../../../docs/release-process.md#mac-failures-that-do-not-hold-a-release)).
- Rerun failed jobs only. Quarantine a flaky test as the process doc's
  [Flakes section](../../../docs/release-process.md#flakes-are-diagnosed-before-a-rerun) says.
- Each PR: one full independent review, then delta reviews of its fixes, up to the cap in
  [Costs](../../../docs/release-process.md#costs). Past it, mark the step `blocked` for the
  maintainer.
- Set the model [Models](../../../docs/release-process.md#models) gives each agent you spawn; a review run on a lower tier does not count.
- CodeRabbit is advisory: never request it or wait for it.
- Add the `cross-platform` label only to platform-sensitive PRs.
- Record CI minutes and tool calls in the ledger. At a cap, stop and ask.

## Resuming after a stop

Processes do not survive a stop. Only a background agent session resumes (`claude --resume`);
shell watchers do not.

1. Read the ledger as in "Every run".
2. For each step you hold as `claimed`, check its recorded outputs against the world: does the
   branch, PR, run or tag exist, and what state is it in? Record what you find.
3. Re-create a watcher (`watch-ci.mjs` for CI) for every CI run or deploy the ledger says is in
   flight.
4. Steps another run claimed with a lease not yet expired are theirs. Leave them.
5. Continue with "Every run", step 2.

## Agent identities

When `PUBLISHER_AGENT_IDENTITY=apps` is set, push and open pull requests as the author App and
merge into `release/*` as the reviewer App, with tokens from
`node scripts/release/app-token.mjs <author|reviewer>` (stdout only; never echo or store one).
Commits keep `Signed-off-by: Kyle Nesbit <kjnesbit@ms2.co>`. Only the maintainer's main session posts
a review marker or an approval; no App posts one, and no App merges into `main`. Posting a marker on
a release-branch PR also marks the PR ready (`gh pr ready <pr>`) in the same step, so a marked PR is
never left as a draft.
Adding a reviewer App as a poster later is one reviewed decision that changes these docs and the
gate's trusted-author check together. See
[docs/agents/github-apps.md](../../../docs/agents/github-apps.md).

With `PUBLISHER_AGENT_IDENTITY=apps` set, `merge-when-green.mjs` and `landing-report.mjs` take a
marker only from a maintainer by user id or, until a follow-up removes it, the reviewer App's bot
(`trustedMarkerAuthor` in `identities.mjs`). The App posts none, so a marker from it is never part
of the process.

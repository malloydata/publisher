---
name: release-run
description: Coordinate a Publisher minor or patch release from its plan and ledger - read the release-state ledger, claim the next ready step with a lease, do it, record outputs and evidence, then stop or continue. Use when asked to run, resume or check on a release run, a merge train, or a release-state ledger. Not for writing release notes or changesets (publisher-release) or for triaging issues (patch-triage).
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
Branch names write the version without dots: `train/0290` and `release-state/0290` for 0.29.0.

**Model:** Opus 5.5. The watchers, gate checks and replay it relies on are scripts, with no model.
Delegate CI-failure triage, docs conflicts and PR descriptions to Sonnet 5.5, and reviews to
`pr-review`, which sets their tier.

## Every run

1. **Read the ledger.** Fetch `release-state/<minor>` and read `ledger.json` and `SUMMARY.md`.
   Read the plan's Decisions and Autonomy parts.
2. **Pick a step.** Take the first step whose dependencies are `done` and whose status is `pending`,
   or `claimed` with an expired lease. A `blocked` step waits for its answer.
3. **Claim it.** Set `status: claimed`, your run id, and a lease expiry for the lease length the
   process doc's [ledger section](../../../docs/release-process.md#the-ledger) sets. Push it as
   [Every ledger write](#every-ledger-write) says. If the push is rejected, another run moved
   first: fetch, re-read, pick again.
4. **Do it.** Renew the lease while you work. When you take over an expired step, resume from its
   recorded outputs; do not start it again.
5. **Record it.** Set `done`, `blocked` or `failed`. Record outputs (SHAs, run ids, tags, deploy ids)
   and evidence (links to CI runs, reviews, health readouts). Push it as
   [Every ledger write](#every-ledger-write) says.
6. **Stop or continue.** Continue with the next ready step. Stop when none is ready, when every lane
   is blocked, or at a cap. Before you stop, post the question digest if one is due.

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
node scripts/release/ledger.mjs route-out <issue> --to <version> --why <text> "$L"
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
  Use the hand-edit only for `blocked` and `failed`.
- `route-out` appends to `routedOut`; it does not touch the fix's steps.
- `except` records a named exception when the maintainer approves it, not at release: each
  `--add` is a patch-gate id (`<surface>:<item>`, as `patch-gate.mjs` prints it), and an id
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
[ledger section](../../../docs/release-process.md#the-ledger). A patch ledger, as on
`release-state/0281` and `release-state/0282`:

```json
{
  "release": "0.28.2",
  "plan": "this ledger (patch plan; plan review needed: a named exception touches public API shape)",
  "previous": "0.28.1",
  "patchGates": "API spec unchanged; no error code, reason value, message text or default changes; consumer plan-diff clean",
  "caps": { "fixes": 5, "patchesPerDay": 1 },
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
- `namedExceptions` lists each fix the maintainer let past a patch gate, with its `adds` list and
  its `consumerRow`; it is `[]` when there are none. `routedOut` lists each fix moved to another
  release, and why; it is present only when a fix was routed out.
- A patch ledger's `gates-on-main` step records the commit the gates passed on, as
  `"outputs": { "commit": "<full sha>" }`, and its `release` step depends on it. The release is that
  commit, not the newest marked one, so `main` may move during the two-hour window: dispatch the
  `Release` workflow with `-f commit=<that sha>` (repository admins only; the plan refuses a commit
  off `main`'s line since the last release or without the three gate marks). Later merges ride the
  next patch or minor.
- A minor's ledger has the same step shape. At the top level it has `plan` naming
  `docs/plans/<minor>-plan.md`, CI-minute and concurrent-agent caps, and a train
  (`"train": { "branch": "train/0290", "boarded": [] }`) in place of `previous` and `patchGates`.

## Decide, ask, never

Finish everything you can before you ask anything.

- **Decide and log** (in the step's evidence): anything reversible inside one PR: names, wording,
  test fixes, refactors, conflict resolutions, CI flakes.
- **Ask:** public behavior, public API shape, a removal, a security property, a consumer contract, or
  a reached cap. Mark the step `blocked` with the question and your recommended answer. A question
  blocks only its own PR; keep the other lanes moving.
- **Never:** admin actions, cloud permissions, repository settings, merges to `main`, a minor's
  replay, setting or lifting `hold-release` for a minor, anything published in a person's name.
  Never approve or dispatch a consumer's production deploy or rollback.
- **The exception:** a patch fix PR may be merged to `main` by the agent, under the rule in the
  `patch-triage` skill. A minor's PRs reach `main` only through the maintainer's
  `train.mjs replay --execute`, run with the maintainer's own credentials.

**How to ask.** Collect open questions into one digest on the tracking issue, each with a recommended
answer. Post it once a day, or when every lane is blocked. Write each answer back into the plan
(Decisions) and the ledger, so nothing is asked twice.

## Train steps

- Board a ready PR with `train.mjs add <pr>`. Resolve conflicts then; `git rerere` records them.
  Code fixes go to the PR and its review, never onto the train.
- A fix to a boarded PR: pushed to that PR, delta review, board again.
- A patch lands on `main`: merge `main` into the train once.
- Checkpoints: the heavy tier on the train tip daily if it changed, after a PR touching processes,
  file paths, storage or locks boards, and once at release. On a failure, bisect over the boardings
  since the last green checkpoint: `train.mjs bisect --test "<command>"` lists them, and with
  `--execute` finds the first that fails. Take a PR off the train with `train.mjs drop <pr>`, which
  rebuilds it onto `train/<v>-next`; that branch replaces the train once its CI is green.
- Consumer tier: before release, at the last checkpoint, the downstream consumer runs its own checks
  (its load test and plan-diff) against the train tip. Record the result as a ledger row; a break is
  fixed on the train while the PR that caused it is still open.
- The plan and the ledger are public: no deployment cell names, customer names or metric values.
  Link the consumer's private records by reference.
- Release: prepare the plan-against-result report (scope delivered and deferred, every deviation,
  the decision log, and each PR that departed from the plan or touched public API, a removal, a
  security property or a consumer contract), the scripted checks (every consumer confirmation
  recorded, or listed as a hold on Credible's bump) and the combined text for the final review.
  Then stop and hand the replay to the maintainer, who sets `hold-release` before the first replayed
  merge (`replay --execute` refuses without it) and lifts it to cut the minor.

## Cost rules

- Never wait on CI. Start `scripts/release/watch-ci.mjs --pr <n>` in the background, and stop;
  its exit wakes you (4: the head moved, watch the new one).
- No CI on train steps or ledger commits: `[skip ci]`. Windows and macOS run at checkpoints only.
- Rerun failed jobs only. Quarantine a flaky test as the process doc's
  [Costs](../../../docs/release-process.md#costs) says.
- Each PR: one full independent review, then delta reviews of its fixes, up to the cap in
  [Costs](../../../docs/release-process.md#costs). Past it, mark the step `blocked` for the
  maintainer.
- Use the model tier [Costs](../../../docs/release-process.md#costs) gives your role and each agent
  you spawn.
- Request CodeRabbit once; never wait for it.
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
Commits keep `Signed-off-by: Kyle Nesbit <kjnesbit@ms2.co>`. Only the reviewer App or a maintainer
may post a review marker that counts, and no App merges into `main`. See
[docs/agents/github-apps.md](../../../docs/agents/github-apps.md).

---
name: patch-triage
description: Triage new Publisher issues and community PRs daily (label regression, needs-info or community; remove duplicates; reproduce on the reported version and on main; ask once; close after 14 days without a reply), and fix reproduced issues as patch releases (patch plan, test-first fix, one PR per issue, patch gates, merge, announce with a hold window, confirm). Use when asked to triage issues, look at new bug reports or community PRs, or ship a patch fix. Not for running a minor release (release-run).
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Triage and patch

The process is [docs/release-process.md](../../../docs/release-process.md), sections 4 and 5. This
skill has two roles: the daily triage agent, and the patch agent it hands reproduced issues to. A
person can stop any patch, but does not have to start one.

## The triage agent (daily)

Run over issues and PRs opened or updated since the last run.

1. **Label.** `regression` for a rollout check that breached its threshold (it carries the stage,
   the version and the evidence). `community` for a PR from outside the maintainers. `needs-info`
   when something needed to reproduce is missing.
2. **Remove duplicates.** Close a duplicate with a link to the issue it duplicates.
3. **Reproduce** on the reported version and on `main`. Read the Publisher version and how it is run
   from the report (the bug-report form will require both; TODO). Record both results on the issue.
4. **Ask once.** When something is missing, ask the reporter one comment with every question, and
   label `needs-info`. Close the issue after 14 days without a reply.
5. **Route** by the finding:

| Finding                                         | What happens                                                                        |
| ----------------------------------------------- | ----------------------------------------------------------------------------------- |
| Reproduces, and the fix passes the patch gates  | Hand it to the patch agent                                                          |
| The fix changes behavior or API, or is breaking | Add it to the next minor's plan                                                     |
| A security problem                              | Stop. A person handles it privately, per `SECURITY.md`. Do not discuss it in public |
| Does not reproduce                              | `needs-info`, then close if no reply comes                                          |

**Community PRs.** Within two business days: thank the author, check the DCO sign-off, and post a
summary of what the change does, whether it is breaking, and what the process still needs (tests,
changeset, upgrade row, docs). Request a review from the code owners. Never approve a fork's
workflows, never run a fork's code with secrets, and never merge a community PR. After a reviewer
accepts it, add what the process needs without rewriting the author's change. Push to their branch
only when they allow maintainer edits and agree; otherwise open a follow-up PR built on theirs,
crediting them. When the release ships, comment with the version that carries their change.

## The patch agent

1. **Patch plan.** Record the issues in scope, each fix, its regression test, and the rollout check
   that will confirm it, as steps in a `release-state/<version>` ledger (see the `release-run`
   skill for the ledger loop). No plan review is needed unless a fix touches an ask category:
   public behavior, public API shape, a removal, a security property, or a consumer contract.
2. **Fix, test first.** One PR per issue. Write the test that reproduces the report first, and show
   it fails before the fix. Each PR gets one full independent review and the PR test tier, plus
   Windows and macOS (`cross-platform` label) if it is platform-sensitive.
3. **Check the patch gates** against the previous release (the checks are in
   [docs/consumer-contract.md](../../../docs/consumer-contract.md)):
   - the API spec is unchanged;
   - no error code, reason value, message text or default changes;
   - the consumer's plan-diff against the patch is clean.

   A consumer may classify failures by message text and forward only known reason values, so a
   change that looks harmless here can break it. A fix that fails a gate goes to the next minor.

4. **Merge.** You may merge a fix PR to `main` only when its review passed, its CI is green, and its
   changeset is a patch. This is the one exception to "never merge to `main`". Merge one PR at a
   time. If a minor's train is running, `main` is merged into it as usual.
5. **Announce, then release.** Once the gates pass on `main`, post on the "Next release" issue that
   the patch, with its fixes, releases in two business hours (US Mountain time) unless someone holds
   it. When the window passes with no hold, remove the `hold-release` label and the release runs.
   If someone holds it, stop and leave it to them.
6. **Confirm.** The rollout checks for the fixed issues run as for a minor. When they pass, close
   each issue with a link to the release and tell the reporter.

TODO: how the hold window is kept (the `hold-release` label set during the window, or another
marker) is not fixed yet.

### Limits

- At most one patch a day, and at most five fixes in one.
- A patch never carries a breaking changeset; the release check refuses one.
- A fix that fails its rollout check is reverted in the next patch. A second failed fix for the same
  issue goes to a person.
- A Publisher patch never moves a downstream deployment by itself. Consumer bumps stay
  human-reviewed, at most one a day.

## Cost rules

Never wait on CI; a shell watcher resumes you on a result. One full review and at most two delta
reviews per PR. Rerun failed jobs only. Request CodeRabbit once and never wait for it.

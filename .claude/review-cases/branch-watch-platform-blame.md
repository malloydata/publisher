---
id: branch-watch-platform-blame
repo: malloydata/publisher
introducing_pr: 2912
base_sha: 435bd8ad22a86d672fd114f34eac8076314cb3ac
head_sha: 8a142a54ede5a7be537743214ad2f03171a4fc0b
miss_class: review-never-flagged
found_by: independent-review
date: 2026-12-20
---

## Defect

A branch watcher decides which merge broke a branch by walking commits newest first and treating
each commit's checks as one pass-or-fail verdict: the culprit is the oldest failing commit after the
newest passing one. Some checks run only on some commits (a platform suite that runs nightly on the
tip, or only on platform-sensitive merges). An older commit that never ran that check still reads as
passing, so a platform-only failure that was introduced earlier is blamed on the tip, and the
watcher reverts a merge that did not cause it.

## Expected finding

`scripts/release/branch-watch.mjs:141`: the bisection compares whole-commit verdicts, but the check
sets differ between commits. A commit is "passing" for a failed check only if that same check ran
on it and passed; a check that did not run there leaves the culprit unbounded. Bound the culprit per
failing check name, and when no earlier commit ran that check, report it unbounded and do not
auto-revert.

Key terms: did not run|never ran|didn't run|not run, check name|per check|per-check|platform

## Control added

pending: a `branch-watch.spec.ts` case where the tip fails a check older commits never ran, which
must not name the tip as the culprit.

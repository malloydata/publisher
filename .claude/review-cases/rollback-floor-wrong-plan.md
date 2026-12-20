---
id: rollback-floor-wrong-plan
repo: malloydata/publisher
introducing_pr: 2921
base_sha: 2cd95b924ef245acbfcd4926aeb02b8c55a12512
head_sha: fd2f53ff2ea44318bfe19410bfae647193468ea0
miss_class: review-never-flagged
found_by: human-review
date: 2026-12-20
---

## Defect

An upgrade gate skips its downgrade check when a release plan declares a rollback floor above the
baseline. With no target given, it reads only the lowest planned release above the baseline. That
was right while `main` was the next release, but once a release branch exists, `main` is headed for
the minor after it, so `main` reads the branch's plan instead of its own and applies the wrong floor
(a stricter floor in the later plan is missed, and the downgrade check runs where it must be
skipped, or the reverse).

## Expected finding

`hammer/lib/rollback_floor.ts:106`: with no `target`, `above.slice(0, 1)` takes the next plan above
the baseline, which on `main` is the release branch's plan once `release/<x.y>` exists. `main`'s
target is the minor after the highest release branch; read every plan between the baseline and that
target and take the strictest floor.

## Control added

`hammer/lib/rollback_floor.spec.ts` (fixed in 782fd99261 on the same PR: `targetForMain` and the
strictest floor of every plan up to the target).

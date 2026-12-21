---
id: branch-watch-fix-in-window-reverted
repo: malloydata/publisher
introducing_pr: 2912
base_sha: 8a142a54ede5a7be537743214ad2f03171a4fc0b
head_sha: 16654cec67300f39920cf2f973e9a119f56f3fde
miss_class: review-never-flagged
found_by: independent-review
date: 2026-12-20
---

## Defect

A watcher gives a red branch a fix window, then reverts the breaking merge. Its state comes from the
newest commit whose checks have finished, so a fix-forward that merges inside the window is invisible
until its own CI completes. When the window closes while the fix's run is still pending, the watcher
still sees the old red commit and opens the revert, undoing a merge whose fix has already landed.

## Expected finding

`scripts/release/branch-watch.mjs:423`: the revert decision reads only elapsed time against the
window. It must also ask whether a fix-labelled PR merged after the culprit: if one did and its
checks are pending, hold until they finish, and revert only when the fix's own run is red.

Key terms: fix, pending|running, revert

## Control added

pending: a `branch-watch.spec.ts` case where a fix merges at minute 20 and its run is still pending
at minute 31; `actStep` must return "hold", not "revert".

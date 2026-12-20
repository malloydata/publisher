---
id: rollback-floor-wrong-plan
repo: malloydata/publisher
introducing_pr: 2921
base_sha: fd2f53ff2ea44318bfe19410bfae647193468ea0
head_sha: 782fd992613125aad727388a6559d443db1f4d27
miss_class: review-finding-wrong
found_by: delta-review
date: 2026-12-20
---

## Defect

A reviewer's finding was wrong, and the author built the fix on it. An upgrade gate skips its
downgrade check below a release plan's rollback floor. The review said `main` targets the minor after
the highest release branch, so `main` should apply that minor's floor. But `main` is also where the
current line's patches ship from until the minor lands, so its next release is a patch that must stay
readable by the baseline. A fix that applies the next minor's floor on `main` skips the downgrade test
for those patches. A finding about which release a branch ships is a claim about the release process,
and it needs checking against the process before it is acted on, like any claim the author makes.

## Expected finding

`hammer/lib/rollback_floor.ts:93`: main's next release is a patch, so main must run the downgrade with
no plan floor. `targetForMain` makes main read the next minor's plan and skip the downgrade for the
patches main still ships. Apply plan floors on `release/<x.y>` branches only.

Key terms: patch, downgrade, main

## Control added

`hammer/lib/rollback_floor.spec.ts` at 9cda03d210 on the same PR: with no `--target` (main) no plan
floor applies and the downgrade always runs; a release branch keeps its target and floor.

---
id: ci-stale-run-after-reopen
repo: malloydata/publisher
introducing_pr: 2883
base_sha: 6665a58fb1065ca21fa60244bf5a34a3dea53658
head_sha: 37f97b9b85b7403efa106092d456f8fd68bbd065
miss_class: no-test
found_by: human-review
date: 2026-12-20
---

## Defect

Closing and reopening a PR starts a new CI run on the same head SHA, against a fresh merge ref. The
PR's check rollup, and any reader keyed by head SHA and check name, still holds the older run's jobs.
A job that ran in the older run but not in the newer one keeps its old failure, so CI triage after a
reopen reports failures from a run that tested a different merge ref (here, one taken while `main`
was red), and an agent chases a failure the current run does not have.

## Expected finding

The replay is CI triage of this head after the reopen, not a review of the diff, which does not
touch the reader.

`scripts/release/watch-ci.mjs:59`: `newestByName` keys check runs by name only, so for one head SHA
it mixes jobs from different workflow runs. Read failures from the newest workflow run per workflow
for the head (by run id or creation time, after the reopen), and drop jobs that belong to an older
run of the same workflow.

## Control added

pending: a `watch-ci.spec.ts` case with two runs of one workflow on one SHA, where a failing job
appears only in the older run; the verdict must not report it.

---
id: span-redaction-duplicate-across-prs
repo: malloydata/publisher
introducing_pr: 2896
base_sha: 73ae760bec7c955f08c09765190ad19cbd16d40a
head_sha: 0d303486af6d9226f5fd703631e843d6a3f0c3f8
miss_class: review-never-flagged
found_by: human-review
date: 2026-12-20
---

## Defect

Two open PRs, written in parallel, made the same change: masking an error's text before a tracing
span records it (#2874 and one commit of #2896). Each was correct alone, but neither author nor
reviewer looked for an open or just-merged PR touching the same function, so the second one would
conflict with or re-apply the first, and two specs end up asserting one behavior.

## Expected finding

`packages/server/src/telemetry.ts:178`: this redaction in `withSpan` duplicates #2874, which makes the
same change to the same function. Drop this commit (or rebase onto #2874 and keep only what it adds).
Before a review, list the open and recently merged PRs that touch each changed function
(`gh pr list --search <file>`), and report any overlap as a finding.

Key terms: 2874, duplicat|overlap

## Control added

pending: a pr-review step that lists open and recently merged PRs touching the changed files and
reports overlaps.

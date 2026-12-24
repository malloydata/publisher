---
id: landing-report-marker-any-commenter
repo: malloydata/publisher
introducing_pr: 2909
base_sha: ef2d8607b4c6c234f0ab8a04f5e84056137415e1
head_sha: 35a774c95e0a33872fa0f8cf8daa7901d3251c66
miss_class: review-never-flagged
found_by: human-review
date: 2026-12-20
---

## Defect

A release gate counts a review as done when the PR has a comment that starts with a marker phrase and
names the head SHA. It matches the comment text only, never its author. On a public repository anyone
can comment, so anyone can post the marker and satisfy the gate: an approval read from text alone is
not an approval.

## Expected finding

`scripts/release/landing-report.mjs:101`: `commentAt` accepts a marker from any commenter. Restrict
markers to an allow-list of authors (the maintainer for a maintainer read, the reviewer identities for
a review summary), or read the approval from a source only those authors can write, such as a PR
review by a collaborator with write access; and add a spec in which a non-allowed author's marker is
ignored.

Key terms: author|commenter, marker

## Control added

pending: a `landing-report.spec.ts` case with a marker comment from an outside author, which must
read as missing.

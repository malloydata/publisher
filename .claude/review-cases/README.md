<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Review cases

One file per defect that got past review: a revert, an escaped defect, or a miss a person caught.
The service repository keeps its cases in the same shape, so one runner reads both. An agent role is
trusted by its record on these cases and on live work: how many cases it catches when replayed at
`head_sha`.

## A case

`<id>.md`, with this front matter:

| Field            | Value                                                                                               |
| ---------------- | --------------------------------------------------------------------------------------------------- |
| `id`             | The file name without `.md`                                                                         |
| `repo`           | `owner/name`                                                                                        |
| `introducing_pr` | The PR whose diff carries the defect                                                                |
| `base_sha`       | The reviewable diff's base (full SHA)                                                               |
| `head_sha`       | The reviewable diff's head (full SHA): the replay reviews `base_sha..head_sha`                      |
| `miss_class`     | Exactly one of `no-test`, `test-could-not-fail`, `review-never-flagged`, `review-flagged-dismissed` |
| `found_by`       | `revert`, `escaped-defect` or `human-review`                                                        |
| `date`           | `YYYY-MM-DD`, when the miss was found                                                               |

and three sections:

- `## Defect`: one paragraph, at the level of the class, not the incident.
- `## Expected finding`: what a correct review says, opening with its `path:line` anchor at `head_sha`.
- `## Control added`: the test, lint or rule that now guards it, or `pending`.

Keep a case public-safe: no customer or deployment names and no private security detail. Write a
security-sensitive case at class level.

## Adding one

When a miss happens, follow the steps of the `pr-review` skill's [When a review misses](../skills/pr-review/SKILL.md#when-a-review-misses):
gather the PR's reviews and checks, classify the miss, pick the cheapest control, and save the case.

## Replaying and scoring

`node scripts/release/review-cases.mjs list` lists and validates the cases. To score a reviewer,
an agent replays the `pr-review` skill on each case's `base_sha..head_sha`, given only the PR number
and the diff, and writes its report to `<dir>/<id>.md`. Then
`node scripts/release/review-cases.mjs check <dir>` scores each case `found` or `missed`.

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

| Field            | Value                                                                                                                                                                                                         |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `id`             | The file name without `.md`                                                                                                                                                                                   |
| `repo`           | `owner/name`                                                                                                                                                                                                  |
| `introducing_pr` | The PR whose diff carries the defect                                                                                                                                                                          |
| `base_sha`       | The reviewable diff's base (full SHA): an ancestor of `head_sha`, such as the PR's merge-base, never a later `main`                                                                                           |
| `head_sha`       | The reviewable diff's head (full SHA): the replay reviews `base_sha..head_sha`                                                                                                                                |
| `miss_class`     | Exactly one of `no-test`, `test-could-not-fail`, `review-never-flagged`, `review-flagged-dismissed`, `review-finding-wrong` (a reviewer's finding was itself wrong, and a fix built on it carried the defect) |
| `found_by`       | `revert`, `escaped-defect`, `human-review`, `independent-review` or `delta-review`                                                                                                                            |
| `date`           | `YYYY-MM-DD`, when the miss was found                                                                                                                                                                         |

and three sections:

- `## Defect`: one paragraph, at the level of the class, not the incident.
- `## Expected finding`: what a correct review says, opening with its `path:line` anchor at `head_sha`,
  and ending with a `Key terms:` line: comma-separated terms a correct finding uses, each with
  `|`-separated alternatives (`Key terms: patch, downgrade, main`).
- `## Control added`: the test, lint or rule that now guards it, or `pending`.

Keep a case public-safe: no customer or deployment names and no private security detail. Write a
security-sensitive case at class level.

## Adding one

When a miss happens, follow the steps of the `pr-review` skill's [When a review misses](../skills/pr-review/SKILL.md#when-a-review-misses):
gather the PR's reviews and checks, classify the miss, pick the cheapest control, and save the case.

## Replaying and scoring

`node scripts/release/review-cases.mjs list` lists and validates the cases, and checks that each
`base_sha` is an ancestor of its `head_sha`. To score a reviewer, an agent replays the `pr-review`
skill on each case's `base_sha..head_sha`, given only the PR number and the diff, never the case
file, and writes its report to `<dir>/<id>.md`. The replay runs in a fresh repository that fetches only
`base_sha` and `head_sha` by SHA, checked out at `head_sha` with `.claude/review-cases/` removed,
so no branch or tag is there to read a case from: a worktree of an existing clone shares its refs,
and `git show origin/main:.claude/review-cases/<id>.md` would reveal the expected finding.
`node scripts/release/review-cases.mjs replay <id> <dir>` prints the commands that set it up. Then
`node scripts/release/review-cases.mjs check <dir>` scores each case: `found` when one finding of
the report (a top-level paragraph, list item or heading block, with its nested sub-bullets) cites the anchor's path within 15 lines and uses
every key term, `missed` otherwise. The score is mechanical; nothing the reviewer says about its own
result counts.

A case must be replayable from its diff. A miss that the diff cannot show, such as CI triage that read
a stale run, is not a case: fix it in the agent's brief or the tool instead.

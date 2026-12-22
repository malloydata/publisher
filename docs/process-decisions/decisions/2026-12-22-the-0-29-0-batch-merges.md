---
date: 2026-12-22
---

2026-12-22: the remaining 0.29.0 PRs merge in two stacked batches. Only the rebase differences are
reviewed and the tests run once on each combined tree. The PRs still merge separately with
`--admin`, each pinned to its head, and the final tree equals the tested tree. Only
`merge-when-green`'s rebase check on the shared files is waived: `--admin` skips every check that
tool makes, so before each merge the coordinator confirms DCO, the review and security verdicts,
that the checks have finished and that the branch is not red. This covers 0.29.0's two batches only
([plan D22](../../plans/0.29.0-plan.md#10-decisions)). Kyle
answered "yes" on 2026-12-22 to merging the rest of 0.29.0 in two batches this way, after asking
"Feels like this is still taking too long -- can we do a quick process retrpospective". Reopen if a
third batch is wanted, or if a batch's final tree differs from the tested one (Kyle). Not part of
that yes: when a PR of a batch conflicts after the one before it is squashed, it is moved onto the new
tip, its tree must equal its tree in the tested stack, and it is then merged pinned to the new head.
This last rule takes effect with the maintainer's approval of #3048.

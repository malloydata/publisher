---
date: 2026-12-22
---

2026-12-22: the remaining 0.29.0 PRs merge in two stacked batches. Only the rebase differences are
reviewed and the tests run once on each combined tree. The PRs still merge separately with
`--admin`, each pinned to its head, and the final tree equals the tested tree. Only
`merge-when-green`'s rebase check on the shared files is waived: `--admin` skips every check that
tool makes, so before each merge the coordinator confirms DCO, the review and security verdicts,
that the checks have finished and that the branch is not red. This covers 0.29.0's two batches only
([plan D22](../../plans/0.29.0-plan.md#10-decisions)) (Kyle).

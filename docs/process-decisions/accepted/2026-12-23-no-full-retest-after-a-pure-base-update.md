---
date: 2026-12-23
decision: No full retest after a PR is only updated with the latest code of its base and its own changes stay identical, shown by a range-diff with every commit equal. Drift, typecheck and lint still run on the new head, and the full suites run on the release branch after the merge. A security change always gets the full checks again. Clashes found on the branch after such a merge are counted in the release's ledger. The rule is in [release-process.md](../../release-process.md#a-pr-that-was-only-updated-from-its-base), which says that the merge script does not support it yet, so the full list is still needed until it does. Agreed by the maintainer on 2026-12-23 and relayed by the consumer's agent.
why: The change was already tested, and the branch's own suites test the combination, so running every spec again on each update mostly costs time.
reopen: Two minor releases have shipped under it, when the counted clashes are looked at; or sooner, if a clash reaches a release.
---

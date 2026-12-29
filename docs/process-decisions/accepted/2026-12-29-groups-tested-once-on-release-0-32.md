---
date: 2026-12-29
decision: The reviewed pull requests of 0.32.0 may be tested and merged in groups of up to five on `release/0.32`, under the rules of [the decision of 2026-12-26](2026-12-26-reviewed-prs-are-tested-and-merged-in-groups.md). `release/0.32` joins `GROUP_BASES`. The maintainer answered "yes" on 2026-12-29 to "May I merge the change into `main` that allows 0.32.0's pull requests to be tested and merged in groups?"
why: The pieces of 0.32.0 were joined and tested as one version before their pull requests opened. A group lands exactly a tested version, and its checks run once.
reopen: The branch's tree after a group is not the tested tree, a defect gets through that a run per pull request would have caught, or 0.32.0 has shipped.
---

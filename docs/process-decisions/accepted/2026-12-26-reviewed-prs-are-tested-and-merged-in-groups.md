---
date: 2026-12-26
decision: On `release/0.31`, one to five reviewed pull requests may run their local checks once, on their combined version, and land as exactly that version. The maintainer approved "test and merge reviewed 0.31.0 pull requests in groups of up to five, with every check run once on the combined version". Every pull request keeps its own review, security review, approval and required checks at its own head. The rules are in [Groups tested once](../../release-process.md#groups-tested-once), and `scripts/release/merge-group.mjs` enforces them. A spec that cannot run without its database shows as `skipped`, and is named; before, it showed as passed. Another branch needs its own yes, and is then added to `GROUP_BASES`.
why: Each pull request ran the full derived checks alone, and each merge moved the branch, so the checks of the next one had not run on what landed. One run on the combined version costs less and tests what lands.
reopen: The branch's tree after a group is not the tested tree, a defect gets through that a run per pull request would have caught, or 0.31.0 has shipped.
---

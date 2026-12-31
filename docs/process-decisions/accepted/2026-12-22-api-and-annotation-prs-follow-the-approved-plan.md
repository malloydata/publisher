---
date: 2026-12-22
decision: Into a release branch, an annotation- or API-surface PR needs no separate approval when it matches a plan the maintainer approved. The independent reviewer says whether it matches, naming the plan's row. Anything outside the plan, such as a new name, code, field or behavior, goes to the maintainer first. The maintainer reviews all of them with the release, from the landing report. PRs into `main` keep the code owner's approval. The rule is in [Annotation and API changes](../../release-process.md#annotation-and-api-changes). Asked whether to drop the separate approval for PRs that match an approved plan, Kyle: "yes".
why: The plan's API and annotation lists are already approved once, and the release review reads every such change again, so a third approval per PR added a wait and no new check.
reopen: A change outside an approved plan reaches a release branch without the maintainer's answer, or the release review rejects one that a reviewer said matched the plan.
---

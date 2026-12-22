---
date: 2026-12-22
---

2026-12-22: a PR into a release branch merges behind it unless the commits it lacks touch a file
it touches, a lockfile or a security path; a lacked commit elsewhere in its package, or a high
tier, no longer refuses it. Nearly every row of a minor is a server change, so the package rule
made each merge send every other row back to rebase and re-review in series. Branch push CI and
the watcher catch a combination that breaks, and the fix goes forward. Reopen if a behind-merge
breaks the branch more than once in a release (Kyle).

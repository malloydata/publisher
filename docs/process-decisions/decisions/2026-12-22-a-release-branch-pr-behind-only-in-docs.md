---
date: 2026-12-22
---

2026-12-22: a PR into a release branch behind it whose only shared files are Markdown pages under
`docs/` merges behind when GitHub reports it `MERGEABLE`; `CONFLICTING` or `UNKNOWN` still
refuses. A shared page that the PR or a commit it lacks renames refuses too, as does one whose
rename information is missing: a merge follows the rename, so the edit can land in a file outside
`docs/`. A shared non-docs file, a lockfile, a security path (a docs page among them) and an
unreadable or 300-file compare refuse as before. Ten 0.29.0 rows each add an entry to
`docs/upgrading-to-0.29.md`, so every merge sent the others to rebase in series. A docs spec a
merged combination breaks turns the branch red, which holds the next merge. Reopen if a docs
behind-merge breaks the branch more than once in a release (Kyle).

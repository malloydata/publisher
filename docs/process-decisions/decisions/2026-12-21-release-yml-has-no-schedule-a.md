---
date: 2026-12-21
---

2026-12-21: `release.yml` has no schedule: a release is dispatched by commit
(`task=release`, `commit=`). A red scheduled or `main` run opens or updates (or reopens) one
`ci:red-run` issue per workflow, labelled `triage`, and its next green run closes it
(`red-run-issue.yml`; workflow review P7 and P9).

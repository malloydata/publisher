---
date: 2026-12-21
---

2026-12-21: The release gates (`release-gates.yml`) run on release candidates only, never on a
push to `main`: a patch's `gates-on-main` commit, dispatched with `-f commit=<sha>`, and a minor's
release-branch tip before the landing, whose run the landing merge commit reuses by tree.
`release-gates-catchup.yml` is retired. Per-push gates cost about 15,000 weighted runner minutes a
day and 64% of finished runs were red; flagged patch PRs run macOS and Windows before merge
(#2939) and release branches run them in branch CI.

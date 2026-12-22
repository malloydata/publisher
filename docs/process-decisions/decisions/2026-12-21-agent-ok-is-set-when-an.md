---
date: 2026-12-21
---

2026-12-21: `agent-ok` is set when an issue is created, by source: an agent proposes it when it
reports an issue it filed and the maintainer answers; a maintainer adds it when filing; a
`ci:flake` issue carries it from a failed push or dispatched run on `main` or a release branch of
this repository, or a failed scheduled run on `main`, and a `ci:red-run` issue from a failed scheduled or push run on `main`
(not a startup failure); outside issues are unchanged (maintainer; the CI rule is a
security-path change).

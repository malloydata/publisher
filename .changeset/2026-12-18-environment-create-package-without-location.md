---
"@malloy-publisher/server": patch
---

An environment create whose package has no location answers 400, not 404 `PACKAGE_NOT_FOUND`

**[fix] `POST /api/v0/environments` with a package that has no `location` is refused with `400`.** It answered `404` with `reason: PACKAGE_NOT_FOUND`, which says the environment does not hold the package, so a host branching on that reason misread a malformed request. **What to do:** nothing; give every package a `name` and a `location`.

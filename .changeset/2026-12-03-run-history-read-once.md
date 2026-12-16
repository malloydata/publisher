---
"@malloy-publisher/server": patch
---

A package's run history is read once between commits, and `?limit` on the run list is checked

**[fix] Each load, build commit, rebind and reclaim scan no longer re-reads and re-parses every run of the package (pre-existing, 0.18.10 and earlier).** A package's run history is now read from the store once per package (once per environment and package name) and kept in memory until a write that can change it: a run is created, updated (a status change, a commit, a reclaim or archive mark), or deleted, or a version or package or environment is published over, deleted or removed. A burst of loads between two commits reads the store once instead of once per load. What each caller computes is unchanged: it folds the same runs it folded before. Nothing to configure.

**[fix] `GET …/materializations?limit=` is checked.** `limit` must be an integer of at least 1, as the API spec already says. `?limit=abc` used to answer every run, `?limit=0` an empty list, and the legacy `/projects/…/materializations` route passed `NaN` to the query. Each now answers `400`. A request with no `limit`, or an empty `?limit=`, is unchanged, and so is the shape of every response.

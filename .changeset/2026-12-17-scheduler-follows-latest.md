---
"@malloy-publisher/server": minor
---

BREAKING: the scheduler fires a package-scoped schedule for `latest`, and re-arms it when `latest` moves

**[fix] A package-scoped schedule builds what serves.** The standalone scheduler (`PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED`) fired a `scope: "package"` schedule for the package's newest active version by semver. A package-scoped auto run of any version but `latest` is refused (`VERSION_NOT_LATEST`), so after `PUT …/latest` moved `latest` back to an older version, or with explicit promotion, every fire failed and the tables `latest` serves were never rebuilt on schedule. It now fires for `latest` (the newest active version only while the package has no `latest`), and status's `nextDueAt` names the same version. A move of `latest`, by `PUT …/latest` or a publish that promotes its version, re-arms the schedule at once, in memory: the version it moved from loses its arming, a sweep that read `latest` before the move fires nothing for it, and the next sweep arms the new `latest` from its own last scheduled fire. **Who is affected:** standalone deployments with the scheduler on and `scope: "package"` schedules whose `latest` is not their newest version. **What to do:** nothing; expect those schedules to fire for `latest`. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md#3-operators).

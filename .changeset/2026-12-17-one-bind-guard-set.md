---
"@malloy-publisher/server": minor
---

BREAKING: every bind of this server's own tables skips a host's binding

**[fix] One guard set for a bind of this server's own tables.** Each place that binds tables this server built (a run's commit, a rebind from the store, a load's restore) decided on its own whether a copy bound to a host manifest, a version a host owns, or simulated materialization stops it, and one did not check at all: `reloadAllModelsForPackage`, which recompiles a package's models over a run's database manifest, bound over a host's manifest or a host-owned version. Every such bind now applies the same guards, held in one table and enforced where the tiers are applied, so a host's binding is never replaced by this server's tables. **Who is affected:** a host embedding the server that calls `reloadAllModelsForPackage` on a package a host binds; no route calls it. **What to do:** nothing, unless you relied on it. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md#2-api-clients-and-hosts).

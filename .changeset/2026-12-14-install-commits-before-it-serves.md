---
"@malloy-publisher/server": minor
---

A reload from a location commits just before its copy serves

**[change] An install's manifest bind runs inside its rollback window.** A reload of an unversioned package from the location it was installed from used to commit right after its gates, before it bound the package's host manifest. So a bind that returned after the deadline, or after the client left, still installed the new copy and answered `200`. The install now commits just before its copy serves, as every other load does. A bind that is cancelled or runs past `packageLoad.timeoutMs` puts the previous tree back, the previous copy serves on, and the request answers `504 PACKAGE_LOAD_TIMEOUT`, or nothing for a client that left. A bind that simply fails (a manifest that cannot be fetched or read) still installs, and the copy serves live. A published version's same-version publish with a new manifest location is unchanged: it records the location before it binds, and its `504` says the location stays. **Who is affected:** a client whose location reload has a slow manifest fetch near the deadline. **What to do:** treat that `504` like any load timeout: the package serves what it served before. See [docs/deployment.md](https://github.com/malloydata/publisher/blob/main/docs/deployment.md).

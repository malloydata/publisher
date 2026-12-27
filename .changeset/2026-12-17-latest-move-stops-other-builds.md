---
"@malloy-publisher/server": minor
---

BREAKING: moving latest stops the package builds of every other version

**[breaking] When `latest` moves, every active auto-run of the package's shared tables (`scope: "package"`) for a version other than the new `latest` is stopped (SD-F9(ii)).** That covers `PUT …/packages/{pkg}/latest` and a publish that promotes its version. Under `scope: "package"` only `latest` builds the shared tables (another version's auto-run is refused `VERSION_NOT_LATEST` at its start), but in 0.26.x a build that had started for the old `latest`, or for any version while the package had no `latest`, went on and could commit into the tables the new `latest` serves. Now it settles `CANCELLED`, and `latest`'s next run rebuilds the tables.

Orchestrated runs, whose tables a host named, and `scope: "version"` runs, which build their own version's tables, are left running. **Who is affected:** deployments that move `latest`, or publish a promoting version, while a build of another version is running: that build now ends `CANCELLED`. See [docs/upgrading-to-0.27.md](../docs/upgrading-to-0.27.md#3-operators).

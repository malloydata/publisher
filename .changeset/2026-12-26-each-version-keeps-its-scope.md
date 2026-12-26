---
"@malloy-publisher/server": minor
"@malloy-publisher/cli": patch
"@malloy-publisher/skills": patch
---

Versions of one package may declare different materialization scopes

**[breaking] The refusal 409 `PACKAGE_SCOPE_CONFLICT` is gone, with its fields `packageScope` and `requestedScope`.** If your code handles this reason, remove that code. Since 0.27.0 a publish, an unarchive or a move of `latest` was refused when the version's `materialization.scope` differed from that of the package's `latest`, and the only way to change the scope was to delete the package and publish it again. Now each version keeps the scope it was published with, and the package's scope is that of its `latest`. To change the scope, publish a new version that declares the other one.

A version with `scope: "version"` builds, reads and drops only its own tables, and one with `scope: "package"` only the package's shared tables, so neither touches a table of the other. An auto-run and a schedule still build a `scope: "package"` version only while it is `latest`, whatever scope `latest` declares.

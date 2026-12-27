---
"@malloy-publisher/server": minor
---

BREAKING: a version whose materialization scope differs from the package's latest is refused

**[breaking] `scope` is one attribute of the package: its `latest` version's (SD-K-D5).** Until now each version read its own `materialization.scope`, so the versions of one package could disagree about whether they share their stored tables. Now:

- **A publish of a version that declares another scope than the package's `latest`** is refused with 409 `PACKAGE_SCOPE_CONFLICT`. The body carries `packageScope` (the latest's) and `requestedScope` (the refused version's); over MCP they are in the error's `details`. A version published again with its own content is not refused. A package with no `latest` yet (under `versionPromotion: explicit`, before the first `PUT …/latest`) is compared with its unarchived versions instead, so the first promotion cannot change the scope either.
- **Putting an archived version back in service** (`PATCH …/versions/{v}` with `archived: false`) is refused the same way when its scope differs from the latest's.
- **Moving `latest`** (`PUT …/latest`) to a version of the other scope is refused the same way.
- A version with no `materialization` block declares `package`, the default.

`scope` is not on the package resource in 0.27.0. **Who is affected:** anyone who switches a published package between `scope: "package"` and `scope: "version"` by publishing a new version, including to add a `schedule` the old way. **What to do:** to change a package's scope, delete the package and publish it again. A store that already holds versions of both scopes keeps serving them; only new publishes, unarchives and moves of `latest` are checked. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md).

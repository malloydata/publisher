---
"@malloy-publisher/server": patch
---

A rollup on a measure that reads a hidden column is built, and a companion that fails is a package warning

A `#(rollup)` on a public measure such as `birds is HOW_MANY.sum()` was never built when the source hid `HOW_MANY`, for example with `include { internal: * }`. The build plan listed it only under `omittedSources` (`rollup_companion_failed`), and only the server log said why. Now the rollup's build reads the hidden column, the way it already reads a hidden grain dimension, and the rollup is built and served. The column itself is not stored. A measure that reads a field `private` on a source in another file is still not built, with the `rollup-not-built` warning, reason `hidden_field`.

A rollup whose build reads a hidden column of a base that has its own `where:` is now answered from its table. Before, such a query was refused with 403 `INHERITED_FILTER_UNVERIFIED`: the check that an inherited `where:` still binds could not find the base's declaration. This also fixes a rollup whose grain holds an `internal` dimension over a base with a `where:`, which was refused the same way.

Every source the build plan leaves out because its generated companion did not compile is now also a package warning, `materialization-companion-failed`. It names the source and the compiler's reason. See [docs/preaggregation.md](docs/preaggregation.md#what-a-rollup-stores) and [docs/materialization.md](docs/materialization.md).

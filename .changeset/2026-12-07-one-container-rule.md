---
"@malloy-publisher/server": minor
---

A rollup's container follows the same rule as a `#(materialize)` table's

**[change] The schema, dataset or project a `#(rollup)` table is placed in is now read by the rule `#(materialize)` and `#@ persist` names already use: dot-separated segments of letters, digits, underscores and hyphens.** This covers a rollup's own `name=`, the deprecated `namespace=`, and the container a rollup inherits from its base's `name=`. What changes:

- A rollup container may now start with a digit (`name="2024_q1.orders"`) or a hyphen (`name="-proj.analytics.orders"`). Both were refused (`rollup-invalid`). `#(materialize)` and `#@ persist` names already accepted both.
- A rollup now inherits a base's container that starts with a digit or a hyphen (`#(materialize) name="2024_q1.orders"`). It was built in the connection's default schema, because such a container was not read.
- A rollup container holding `$` (`namespace="stage$1"`) now fails the load as `rollup-invalid`, as it already did on `#(materialize)`. This is the breaking case.

**What to do:** rename a rollup container that holds `$`. A rollup whose base's container starts with a digit or a hyphen is rebuilt once in that container. A rollup's table leaf keeps its own rule, since it starts the name Publisher gives the table.

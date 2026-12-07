---
"@malloy-publisher/server": patch
---

A rollup's container follows the same rule as a `#(materialize)` table's

**[change] The schema, dataset or project a `#(rollup)` `name=` (or the deprecated `namespace=`) places its table in is read by the rule `#(materialize)` and `#@ persist` already use: dot-separated segments of letters, digits, underscores and hyphens.** Two cases change. A rollup container may now start with a digit (`name="2024_q1.orders"`), which was refused. A container holding `$` (`namespace="stage$1"`) is now refused as `rollup-invalid`, as it already was on `#(materialize)`, and the package fails to load. **What to do:** rename a container with `$` in it; nothing otherwise. A rollup's table leaf keeps its own rule, since it starts the name Publisher gives the table.

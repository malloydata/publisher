---
"@malloy-publisher/server": patch
---

A source that inherits a `where:` from another file is answered once its rollup or stored view is built

When a source extends a source of another file that has a `where:`, and declares a `#(rollup)` or a stored view, a query in a file that imports only the extending file got 403 (`a where: it inherits from a source it is built from could not be verified here`) once the table was built. Before the build, the same query answered. It now answers from the table, with the `where:` applied. No caller was shown a row that the `where:` leaves out.

**What to do:** nothing.

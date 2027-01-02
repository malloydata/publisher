---
"@malloy-publisher/server": patch
---

A source that renames a row-filtered source of another file is answered once its rollup is built

When a file only renamed a source of a file it imports (`source: here is orders`), and that source had an `#(access_filter)` and a `#(rollup)`, a permitted caller got 403 (`Access denied for source "here"`) once the rollup was built. Before the build, the same query answered. It now answers from the rollup, with the caller's row filter applied. A query for a view of such a source, a report tile and the `execute_query` tool were refused the same way. No caller was shown a row that the filter excludes.

**What to do:** nothing.

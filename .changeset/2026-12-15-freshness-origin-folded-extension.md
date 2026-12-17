---
"@malloy-publisher/server": patch
---

`freshnessOrigin` names the table for a window an extension's keys fold into

**Who is affected:** hosts that read `freshnessOrigin` on serve verdicts and `materializationSummary` items, a field new in 0.26.0.

- **[fix] `freshnessOrigin` reads `package` only for the package default's window.** A table whose window came from an extension's deprecated `#@ freshness` keys, folded into its base's table, read `package` though its window was not the package default; so did a rollup that follows that table. It now reads `package` only when no declaration of the table (or of the base it follows) writes a window and the window equals the package default, and `table` otherwise. **What to do:** nothing.

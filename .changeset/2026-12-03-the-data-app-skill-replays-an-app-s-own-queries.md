---
"@malloy-publisher/server": patch
---

The data-app skill replays an app's own queries before publishing

**[skills] `malloy-html-data-apps` asks, for a package that materializes anything, that each query the app sends be run in simulation and its path report written down, so a query the author expects a table to answer that comes back live is found before publishing.** `malloy-materialization` and the data-app skill both say that simulation answers from live rows, so a table's read time is known only after a real build. `malloy-materialization`'s description is shortened to fit the 200-character budget a plugin build keeps, so the hosted Credible plugin can carry it whole.

Covers #2183

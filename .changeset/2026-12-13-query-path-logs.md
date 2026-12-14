---
"@malloy-publisher/server": patch
---

The query path's logs name the right fields, leave query text out, and show a gate that cannot attach

**[fix] Four server log lines on the query path.** "Rejected client-supplied given" logged the package under `environmentName`; it is `packageName` now. "Query parsing error" (warn) and "Query execution error" (error) logged the caller's whole query, literals included and untruncated, although a log at `info` otherwise leaves query text out; they log `queryLength` instead. "Row-level authorize attach failed; denying", which denies every query of that gate until it attaches, logged at `debug`, so a production log never showed it; it logs at `warn`. "A persisted-view variant did not compile" now carries an `errorCode` and the compiler's reasons as `error`, with every quoted identifier or literal cut and no file or line excerpt, so an operator can tell why a persisted view or query answers live while no model or query text reaches the log. **What to do:** a log query that read `query` on the two error lines should read `queryLength`, and one that read `environmentName` on the given line should read `packageName`.

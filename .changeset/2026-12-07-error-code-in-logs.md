---
"@malloy-publisher/server": patch
---

Logs carry an error's code, never its text, in materialization, package loading and query serving

**[change] Every log line an error reaches in materialization, the package load worker pool, model and query serving, and the run store's sweeps carries the error's code in the field `code`, never its message or stack.** A driver's message can quote SQL or a row value. The field `error` (the message) is gone from the lines that had it there: the load pool's worker and answer failures, the served-copy compile fallback, the storage close and run-sweep failures, and model serving's query parsing, query execution, live fallback, simulated-table, access-summary and unbound-given lines. `errorMessage` is gone from the query parsing and execution lines. In materialization logs, `errorCode` is now `code`, `destination` is now `destinationName`, and `table` is now `physicalTableName`. The value-cast warning names its finding as `finding`. Responses to callers are unchanged. **What to do:** move any log query or alert on `error`, `errorMessage` or `errorCode` in these lines to `code`.

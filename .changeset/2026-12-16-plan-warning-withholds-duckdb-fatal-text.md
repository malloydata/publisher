---
"@malloy-publisher/server": patch
---

A build plan that fails to derive again on a DuckDB INTERNAL or FATAL error warns in fixed words, not DuckDB's text

**[fix] The `materialization-plan-rederive-failed` package warning no longer quotes DuckDB's text on an INTERNAL or FATAL error.** When a run finds a source compiling to another address and the build plan cannot be derived again, the package warns with the reason. A DuckDB INTERNAL or FATAL error's text can quote a query value or a server file path, and the warning carried it as written. It now reads `INTERNAL Error:` or `FATAL Error:` with the same fixed words a build failure records (#2379); so does an extract destination's catalog read that fails that way, in the extract's status `problem` and its `EXTRACT_CATALOG_UNREADABLE` error. Any other error keeps its text. **Who is affected:** anyone who reads package warnings or extract status. **What to do:** nothing; match on the `INTERNAL Error:` / `FATAL Error:` prefix, not DuckDB's wording.

Refs #2379

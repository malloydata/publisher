---
"@malloy-publisher/server": patch
---

A query's 400, a package's load error and a compile diagnostic withhold DuckDB's INTERNAL or FATAL text, as a build does

**[fix] Three more answers no longer quote DuckDB's text on an INTERNAL or FATAL error.** That text can quote a value or a server file path, and 0.26.2 replaced it with fixed words on the build, extract and plan-warning paths only. A query whose DuckDB instance survives such an error (it is not a crash, so the query is not answered `DuckDBQueryCrashed`) answered `400` with DuckDB's text; it now reads `Query execution failed: INTERNAL Error: …` or `FATAL Error: …` with the fixed words. A package that fails to load or reload on such an error, including one a compile problem wraps (`Invalid SQL, INTERNAL Error: …`), recorded the text in `/status` `loadErrors` (and so in MCP `get_status`, `list_packages` and `get_context` notes) and in its extract findings; that record now keeps what precedes DuckDB's text and the fixed words in place of the rest. `compile_model` and `POST …/compile` diagnostics do the same. A build plan whose worker error wraps the text after a model path (`m.malloy: FATAL Error: …`) now warns in the fixed words too. Every other error keeps its text, as do statuses, codes and shapes. **Who is affected:** anyone who reads query errors, `/status` load errors or compile diagnostics. **What to do:** nothing; match on the `INTERNAL Error:` / `FATAL Error:` prefix, not DuckDB's wording.

Refs #2379

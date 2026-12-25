---
"@malloy-publisher/server": patch
---

A repeated query on a DuckDB connection skips Publisher's SQL check

Publisher parses every statement it sends to a locked-down DuckDB instance, to refuse what must not run there. With DuckDB 2.0 that parse can cost more CPU than a small query. A statement that has passed is now remembered by its SHA-256 digest, up to 5,000 of them, and is not parsed again. A statement seen for the first time is parsed once, where it was parsed twice; with query metadata on, a query whose SQL carries a fresh `query_id` gains only that. What is refused does not change, and no SQL text is kept.

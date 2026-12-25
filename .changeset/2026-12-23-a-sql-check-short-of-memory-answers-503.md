---
"@malloy-publisher/server": minor
---

A SQL check that runs out of memory answers a 503, not a 400

Publisher parses SQL for a DuckDB connection before it runs it. The parser could run out of memory, on one very large statement or on many at once, and a correct SELECT could be refused with a 400 saying "it is not a SELECT", or answered with a 500 when it was too large on its own. The check made as a statement runs could also answer that the query needed more memory than the server allows. Each check now answers a 503 with `reason: UNAVAILABLE`. If a client treats the 400 or the 500 as final, let it retry this 503: send the statement again; a statement that keeps failing is too large to check. A package load that meets it answers the same 503, or a compile error with the same words when the SQL is a `.sql()` source.

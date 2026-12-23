---
"@malloy-publisher/server": patch
---

A SQL check that runs out of memory answers a 503, not a 400

Publisher parses SQL for a DuckDB connection before it runs it. When many large statements arrived at once, the parser could run out of memory, and a correct SELECT could be refused with a 400 saying "it is not a SELECT". The answer is now a 503 with `reason: UNAVAILABLE`, to send again. A package load that meets it answers the same 503.

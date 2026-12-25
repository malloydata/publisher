---
section: clients
breaking: yes
situation: SQL on a DuckDB, DuckLake or MotherDuck connection that Publisher has no memory left to check, because the statement is very large or many are checked at once
before: a correct SELECT can answer 400 with "it is not a SELECT", or 500; the check made as a statement runs can answer that the query needs more memory than the server allows
after: each answers 503 with the reason `UNAVAILABLE` and no `Retry-After`. A package load answers the same 503, or a compile error with the same words for a `.sql()` source
action: retry the 503 shortly; if one statement keeps failing, it is too large to check, so make it smaller
---

---
"@malloy-publisher/server": patch
---

Discovery decides a source's lock the way a query does

**[fix] `get_context` and `GET …/models/{path}?givens=` now decide a source's `#(authorize)` lock with the same evaluator the query route uses.** A source is left out of discovery exactly when a query against it would be refused on the `#(secure)` givens supplied, including when a secure given arrives with a value of the wrong type. Plain givens and row filters still hide nothing.

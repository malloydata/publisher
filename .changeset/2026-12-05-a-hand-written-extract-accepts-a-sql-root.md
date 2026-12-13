---
"@malloy-publisher/server": patch
---

A hand-written `#(extract)` accepts a `.sql()` source and a source built on a query-shaped name

**[feature] `#(extract)` on a source not written as a query is copied as one when the compiler roots it on a query or a `.sql()` read.** `source: s is pg.sql("…") extend { … }` and `source: b is q extend { … }`, where `q` is itself a query-shaped source, are copied as `pg.sql("…") -> { select: * }` and `q -> { select: * }`, with the source's own extension applied over the copy, as a rewritten `storage=` declaration already was. Before, both failed the load with `extract-not-query`. A source rooted on a table, and one built on a name whose definition holds what a copy of its rows cannot carry (a measure, a view, a join and the like), still fail the load with `extract-not-query`. An origin that cannot be read at load never fails it: such a source is refused alone until its origin answers, while a generation bound at its address keeps serving.

**Who is affected:** packages that declared an extract over a `.sql()` source or a query-shaped source's alias. **What to do:** nothing; see docs/extracts.md, "Targets, and running them".

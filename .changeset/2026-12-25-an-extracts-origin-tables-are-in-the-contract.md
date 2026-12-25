---
"@malloy-publisher/server": patch
---

An extract's build no longer stores wrong rows after a column its query reads changes type

A published version's contract now holds every table an `#(extract)`'s own query reads, with each column the query uses, filters included (#3241). When one of those columns changes type or is gone, the extract's next build stops, `GET …/versions/{v}/inputs` names the input, and readers keep the last good copy. Before, such a table could be missing from the contract, nothing was reported, and the build succeeded with other rows. A publish or a reload also reads those tables' columns from the database again; it could compile the extract's query with the columns read earlier.

A version published before 0.30.1 must be published again to be checked, since it keeps its contract. If a column has already changed type, publish a version whose extract casts it: the same text compares the new type. From 0.30.1 a Malloy cast (`qty::number`) works for this, as well as a cast in a `.sql()` source.

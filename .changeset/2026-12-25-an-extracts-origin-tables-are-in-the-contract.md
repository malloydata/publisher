---
"@malloy-publisher/server": patch
---

An extract's build no longer stores wrong rows after a column its query reads changes type

**[breaking] An extract's build is refused when a table its query reads has changed, or was not read at the publish.** A published version's contract now holds every table an `#(extract)`'s own query reads, with each column the query uses, filters included (#3241). Of a `.sql()` source it holds the output columns, not the tables its text reads. When one of those columns changes type or is gone, the extract's next build stops, `GET …/versions/{v}/inputs` names the input, and readers keep the last good copy. Before, such a table could be missing from the contract, nothing was reported, and the build succeeded with other rows. Every extract that reads the table stops, even one that does not use the column; a live or stored source stops only if the version's models read that column. A publish or a reload also reads those tables' columns from the database again; it could compile the extract's query with the columns read earlier.

**A version published before 0.30.1 must be published again to be checked**, since it keeps its contract. Until then its extracts build as before, and the package warning `load-extract-unchecked` names each one that reads a table its contract lacks. A version published from 0.30.1 on while such a table could not be read gets the same warning, and builds of that extract fail with `code: source_refused` until it is published again. Where the table has a column whose type a contract cannot store, publishing again cannot help, so the extract builds as before and the warning names the table; the other tables it reads are checked.

If a column has already changed type, publish a version whose extract casts it: the same text compares the new type. From 0.30.1 a Malloy cast (`qty::number`) works for this, as well as a cast in a `.sql()` source.

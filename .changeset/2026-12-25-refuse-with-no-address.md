---
"@malloy-publisher/server": patch
---

`freshness.fallback="refuse"` no longer answers some queries live

A source, rollup, stored view or stored query declared `freshness.fallback="refuse"` is never to be answered from the live data: while no stored table of it serves, a query on it gets 409 `SOURCE_REFUSED`. Two kinds of query were answered live all the same. **These queries are now refused**, with the documented 409:

- A query that reads such a source through an extension that drops or hides fields (`except:`, `include { … }`), an extension in another file, one that a query or a join writes, or a join to an extension.
- A query that a `refuse` rollup, stored view or stored query covers, when Publisher could not work out which table it is stored in: it reads a `virtual()` source, or the database could not say what columns a table it reads has when the package loaded.

A stored view called on an extension or a renaming of its source, and a source built on a stored query, are never answered from the stored table, so they still answer live.

Nothing changes while the table serves, nor under `freshness.fallback="live"` or no fallback.

When no build is planned for a table, the message now says why and what to do. Columns that could not be read are not read again by themselves or by a build: once the database answers, reload the package and then build it. To have such queries answered live, declare `freshness.fallback="live"`.

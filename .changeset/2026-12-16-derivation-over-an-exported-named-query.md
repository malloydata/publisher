---
"@malloy-publisher/server": minor
---

A source derived from an exported named query is on the surface

**[breaking] A source the query text derives from a named query the model exports (`source: mine is top_customers extend { … }`), and a query that runs one further (`run: top_customers -> { … }`), now pass the query boundary (#1161), even when the source behind the query is hidden.** Running the exported query by name was already admitted, on the grounds that exporting a query publishes its result, but a source derived from it answered `404 Query target is not queryable.`, and so did running it further over a hidden source. Now they run. A refinement of the query's own stage (`top_customers + { … }`) still answers `404` over a hidden source, since it could read any of that source's fields. Every gate on the source behind the query still applies, exported or hidden: `#(authorize)` denies a caller it does not admit, `#(access_filter)` scopes the rows by the caller's givens, and a missing given is denied. A derivation whose output drops the field an `#(access_filter)` reads answers `403`, never unfiltered rows.

**Who is affected:** a client or test that expects the `404` for such a query. **What to do:** expect the query to run under the gates of the source behind the named query, or a `403` from one of them. See [docs/discovery-and-access.md](https://github.com/malloydata/publisher/blob/main/docs/discovery-and-access.md) and [docs/upgrading-to-0.27.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.27.md).

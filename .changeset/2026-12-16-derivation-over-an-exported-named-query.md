---
"@malloy-publisher/server": minor
---

A source derived from an exported named query is on the surface

**[breaking] A source the query text derives from a named query the model exports (`source: mine is top_customers extend { … }`) now passes the query boundary (#1161).** Running the exported query by name was already admitted, on the grounds that exporting a query publishes its result, but a source derived from it answered `404 Query target is not queryable.`. Now it runs. Every gate on the source behind the query still applies: when that source is exported too, `#(authorize)` and `#(access_filter)` read the caller's givens as they do for the source itself. When it is hidden and the model carries any gate, the gate cannot land through the derivation, so the query answers `403`, never unfiltered rows.

**Who is affected:** a client or test that expects the `404` for such a derivation. **What to do:** expect the query to run, or a `403` when a gate on a hidden source behind the query cannot be applied; export that source to serve it through a derivation. See [docs/discovery-and-access.md](https://github.com/malloydata/publisher/blob/main/docs/discovery-and-access.md) and [docs/upgrading-to-0.27.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.27.md).

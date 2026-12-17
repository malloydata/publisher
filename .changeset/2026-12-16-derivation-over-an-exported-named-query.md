---
"@malloy-publisher/server": minor
---

A source derived from an exported named query is on the surface

**[breaking] A source the query text derives from a named query the model exports (`source: mine is top_customers extend { … }`), and a query that runs one further (`run: top_customers -> { … }`), now pass the query boundary (#1161), even when the source behind the query is hidden.** Running the exported query by name was already admitted, on the grounds that exporting a query publishes its result, but a source derived from it answered `404 Query target is not queryable.`, and so did running it further over a hidden source. Now they run. A refinement of the query's own stage (`top_customers + { … }`) still answers `404` over a hidden source, since it could read any of that source's fields. Every gate on the source behind the query still applies, exported or hidden: `#(authorize)` denies a caller it does not admit, `#(access_filter)` scopes the rows by the caller's givens, and a missing given is denied. A derivation whose output drops the field an `#(access_filter)` reads answers `403`, never unfiltered rows.

**Who is affected:** a client or test that expects the `404` for such a query. **What to do:** expect the query to run under the gates of the source behind the named query, or a `403` from one of them. See [docs/discovery-and-access.md](https://github.com/malloydata/publisher/blob/main/docs/discovery-and-access.md) and [docs/upgrading-to-0.27.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.27.md).

## Upgrading

### API clients and hosts

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| Query text over a named query the model exports, on a package with a surface: a source it derives (`source: mine is top_customers extend { … }`), or a run further (`run: top_customers -> { … }`) | `404`, `Query target is not queryable.`, though running the named query by name was admitted. A run further answered the `404` only when the source behind the query was hidden | **Breaking:** on the surface, as running the query by name is, whether the source behind the query is exported or hidden. That source's gates still apply through the derivation: `#(authorize)` denies a caller it does not admit, `#(access_filter)` scopes the rows by the caller's givens, a missing given is denied. A derivation whose output drops the field an `#(access_filter)` reads is a `403`, never unfiltered rows. A refinement of the query's own stage (`top_customers + { … }`) over a hidden source stays a `404`. A join the caller's text adds to a hidden name (a hidden query or source) answers as one to a name that does not exist: `400`, `Reference to undefined object` (#1161) | Nothing, unless a client or test relied on the `404` |

### Check before you upgrade

- If a client or test expects `404` `Query target is not queryable.` for query text that derives
  from, or runs further, a named query the model exports, expect the query to run under the gates
  of the source behind it, or a `403` from one of them (#1161).

---
"@malloy-publisher/server": patch
---

An incremental `#(materialize)` source whose query computes a window field is refused, as `#@ persist` already was

**An incremental `#(materialize)` source whose query has a `calculate:` (a window or analytic function such as `lag()`) is no longer built.** A delta recomputes only the rows in its range, so a window that reaches outside that range could leave stored rows holding values later data changes. The incremental check missed the window because it read only the generated build query, a select over the source, rather than the source's own query. The source is now refused alone (`materialize-not-built`, reason `incremental_unsupported`) and answered live, as [docs/materialization.md](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#incremental-refresh) already said. The same check now also sees a window computed in any query-shaped source a source's query reads, for `#@ persist` too.

**Who is affected:** a package with an incremental source over a window function. **What to do:** use `refresh="full"`, or move the window into the query that reads the source.

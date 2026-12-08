---
"@malloy-publisher/server": patch
---

A `#(materialize)` source whose query reads the current time is refused under an access decision, and otherwise served as of its build

**A query-shaped `#(materialize)` source whose query reads the current time (`now`, or a relative filter string such as `f'last 7 days'`) is no longer built when it is gated, when an access decision reads it, or when it refreshes incrementally.** Its table held the rows as of its build, and nothing applied the query again at read, so a gated answer over it could keep a row (a grant, say) after the clock had passed it. It is now refused (`materialize-not-built`, reason `current_time`) and answered live, as a `#@ persist` source already was.

**Otherwise such a source is built and served as of its build, and rebuilt on every run.** Its build plan entry carries `asOfBuild: true`, and the package carries a new `materialize-reads-current-time` warning saying its answers are as of its last build. Before, it was carried forward as unchanged between runs, so it could serve the same rows indefinitely.

A `#(materialize)` source's own rolling window (`where: ts >= now - 7 days` in its extend block) is unchanged: it is applied again at every read. **Who is affected:** a package with a query-shaped `#(materialize)` source whose `->` stage reads the clock. **What to do:** to answer as of each query, move the window out of the query into the source's own extend block as a rolling window. See [docs/materialization.md](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#sources-that-read-the-current-time).

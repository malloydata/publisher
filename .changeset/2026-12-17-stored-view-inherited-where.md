---
"@malloy-publisher/server": patch
---

A stored view or rollup of a source whose imported base has a `where:` serves from its table again

Since 0.26.0, a stored view (`#(materialize)` on a view) or a `#(rollup)` of a source that extends a base declared in another file with a `where:` was refused with 403 `INHERITED_FILTER_UNVERIFIED` (`unresolved_declaration`) when the package's surface (`index.malloy`) did not export that base. The query compiles against the published surface, so the base is not a name callers can use, and the check that the stored table keeps the inherited `where:` looked for the base there too. That check, and the server's other checks over a compiled query (an `#(access_filter)` before a stored answer is served, the entry gates, a legacy `#(filter)` traced to the ancestor that wrote it), now see the model's own sources, unexported ones included. Callers still cannot name an unexported source. A query that declares its own source under such a name is still answered from the rollup.

The queried file must import the base's file (a bare `import` is enough). A base that only the extending file imports, or one in the same file as the source that extends it, is still refused.

The build golden this adds records the new hammer scenario 138. No build's SQL changes: the fix is in the checks that answer a query, so no stored address moves.

address: shape-only postgres

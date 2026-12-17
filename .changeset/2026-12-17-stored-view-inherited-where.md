---
"@malloy-publisher/server": patch
---

A stored view of a source whose imported base has a `where:` serves from its table again

Since 0.26.0, a stored view (`#(materialize)` on a view) of a source that extends a base declared in another file with a `where:` was refused with 403 `INHERITED_FILTER_UNVERIFIED` (`unresolved_declaration`) when the package's surface (`index.malloy`) did not export that base. The query compiles against the published surface, so the base is not a name callers can use, and the check that the stored table keeps the inherited `where:` looked for the base there too. That check now finds it among the model's own sources. Callers still cannot name an unexported source. The legacy `#(filter)` check finds its declaring source the same way.

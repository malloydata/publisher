---
"@malloy-publisher/server": minor
---

A join to a source that the caller may not see now tells only what the join itself says, and the names and types of its fields

A query through the join needs those names and types. A source is hidden when the package does not export it, when it is locked with `#(authorize) false`, and, in a read that sends `givens`, when its lock refuses them. The joined source's name, `#(doc)`, gates, table, SQL and connection are left out, with its fields' docs, classes and expressions, also where a view, a query or a field defined as another one returns one of those fields.

This holds in `get_context`, in `GET …/models/{path}` (`modelDef`, `modelInfo` and `sourceInfos`), in `GET …/packages/{pkg}/entities` and in the report read of a `.malloynb` (`GET …/packages/{pkg}/reports/{path}`), which also no longer lists a source locked with `#(authorize) false`. The text sent to an embedding or chat provider leaves out what a source locked with `#(authorize) false` says, wherever the package declares it. A caller who passes the lock of an exported source reads what they read before, and no query, row or permission changes. A source's stored one-line summary is replaced by the first line of its own doc for a caller whose `givens` the lock of a source it joins refuses.

**What to do:** a client that reads docs, classes or expressions through such a join takes them as absent, and goes on using the names and types. Where the package exports the source and its lock reads givens, the join tells all of it again to a caller whose own `givens`, as the tier that authenticates them sets them, pass the lock. Where the readers of a package need a description, its author writes a `#(doc)` on the join, or exports the source if callers may see it.

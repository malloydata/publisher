---
section: clients
breaking: yes
situation: A client that reads what a source's join says of the source it joins (its name, its `#(doc)`, and its fields' docs, classes and expressions), where the caller may not see that source: the package does not export it, it is locked with `#(authorize) false`, or the read sends `givens` that its lock refuses
before: `get_context`, `GET …/models/{path}`, `GET …/packages/{pkg}/entities` and the report read of a `.malloynb` can give some of it
after: such a join has what is written on the join itself, and the names and types of its fields, which a query through it needs. That holds also where a view, a query or a field defined as another one returns such a field. The report read of a `.malloynb` no longer lists a source locked with `#(authorize) false`. A caller who passes the lock of an exported source reads what they read before, and no query, row or permission changes
action: a client that reads those docs, classes or expressions takes them as absent, and goes on using the names and types. Where the package exports the source and its lock reads givens, the join tells all of it again to a caller whose own `givens`, as the tier that authenticates them sets them, pass the lock. Where readers need a description, write a `#(doc)` on the join, or export the source if callers may see it. See [Discovery and access](../../discovery-and-access.md#the-two-granularities)
check: Find joins to a source that its package does not export, or that has an `#(authorize)`, and see whether the join needs a `#(doc)` of its own.
---

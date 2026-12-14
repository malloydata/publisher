---
"@malloy-publisher/server": minor
---

A query naming an unexported source answers as for an unknown name

**[breaking] In a model that carries an `#(authorize)` or `#(access_filter)`, query text that names a source or query the model does not export, in a join or as the base of a source or query the text declares, now answers exactly as the same text naming a name the model does not declare.** The status, message and `problems` are the same, with only the name differing. For a join that is usually the compiler's `400` (`Reference to undefined object '…'`), where it was a `404` `Query target is not queryable.` A source the text declares over an unexported source and does not run is now refused with the `404` a missing base gets. This holds on the query route, MCP `execute_query` and report tiles, and at `append` scope on `/compile` and `compile_model` where a gate refuses the caller (`/compile` still reads an unexported source a gate does not refuse, as before).

**Who is affected:** a client or test that matches the `404` on a query that joins an unexported source. **What to do:** handle the `400` a missing name gets. See [docs/discovery-and-access.md](https://github.com/malloydata/publisher/blob/main/docs/discovery-and-access.md) and [docs/upgrading-to-0.26.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.26.md).

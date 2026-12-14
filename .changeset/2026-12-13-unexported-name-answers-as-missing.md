---
"@malloy-publisher/server": minor
---

Query text compiles against the published surface: an unexported name answers as an unknown one

**[breaking] Caller-written Malloy text now compiles against the package's published surface.** A source or query the model does not export is not a name the text can use, so it answers exactly as a name the model does not declare: the same status, message and `problems`, with only the name differing. For a join to an unexported source that is usually the compiler's `400` (`Reference to undefined object '…'`), where it was a `404` `Query target is not queryable.`. A `run:` target off the surface keeps its `404`. Text may also declare a source, query, join, field or output column under an unexported name: it is the text's own name, as any other. This holds on the query route, MCP `execute_query`, report tiles and stored answers, and at `append` scope on `/compile` and `compile_model`, which no longer read an unexported source's schema; scopes `file` and `package` are unchanged.

**Who is affected:** a client or test that matches the `404` on a query that joins an unexported source, or that compiles a hidden source at `append` scope. **What to do:** handle the `400` a missing name gets; compile a hidden source at scope `file` or `package`. See [docs/discovery-and-access.md](https://github.com/malloydata/publisher/blob/main/docs/discovery-and-access.md) and [docs/upgrading-to-0.26.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.26.md).

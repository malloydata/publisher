---
"@malloy-publisher/server": minor
---

BREAKING: ad-hoc Malloy text sent with a `sourceName` answers 400 on MCP too

**[breaking] MCP's `execute_query` refuses a `query` sent with a `sourceName`, as the REST query route already did.** MCP used to run the text and silently drop the `sourceName`; it now answers an `InvalidParams` error naming the field. Ad-hoc text names its own source and view, so a request is exactly one of: `query` alone; `sourceName` with `queryName` (a view); or `queryName` alone (a model-level named query). Anything else is refused on both transports with one message naming the stray or missing field, for instance ``` `sourceName` cannot be sent with `query` ```. The REST status is unchanged (400); its message is the new one.

The access record of such a refused request now says `adHoc: false`: only a well-formed ad-hoc request is recorded as ad hoc.

The shape is checked on both transports where the REST query route always checked it: after the model resolves, after the package's surface admits the file and source, and after `#(authorize)` admits the caller. So a malformed request to a model, package or environment that does not exist, to a file off the package's surface, or to a source whose `#(authorize)` denies the caller answers that 404 or 403 exactly as a well-formed request would, and a malformed request to a model that does not compile answers its compile error. A row-level gate (`#(access_filter)`) is decided after the shape check, as on the REST route before: a malformed request to a source it would deny answers the shape's 400. MCP used to refuse the arguments before looking the model up.

**`malloy_model_query_duration` counts MCP's malformed calls too.** A call refused for its shape, on either transport, is one sample with `malloy.model.query.status="rejected"`, labelled with the model it reached. MCP calls sending neither or both of `query` and `queryName` were never counted before; they are now, so the `rejected` series rises for an MCP-heavy deployment. A request refused before its shape is checked (a model that does not resolve, a file off the surface, a source whose `#(authorize)` denies the caller) is not counted as `rejected`.

**Who is affected:** an agent or MCP client that sends `sourceName` beside `query`, and anything that matched the old REST message (`Invalid query request. (Query AND !sourceName) OR …`) or MCP's old messages (`Either 'query' or both 'sourceName' and 'queryName' must be provided`, `Cannot provide both 'query' and 'queryName'`). **What to do:** send `query` without `sourceName` or `queryName`; to run a view by name, send `sourceName` and `queryName` without `query`. Match on the 400 (MCP `InvalidParams`), not on the text. See [docs/upgrading-to-0.24.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.24.md).

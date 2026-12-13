---
"@malloy-publisher/server": patch
---

A query for an unpublished source names it and lists what is published

A query that names a source the model does not publish, by `sourceName` or as its `run:` target, now answers 404 with `No published source named 'sites' in index.malloy. Published sources: observations, observations_coordinator. Fix: query one of those.` Before, it answered `No queryable source "sites".` or `Query target is not queryable.` over REST, and `Resource not found: <env>/<package>/<model>` over MCP, which read as if the model were missing. A hidden source and a name that does not exist get the same words, and the list holds only what the model read already shows the caller, with the same givens. MCP `execute_query` now passes the query boundary's 404 message through as REST sends it. Which queries are refused is unchanged, and a `#(authorize)` refusal keeps its own answer. See [docs/discovery-and-access.md](docs/discovery-and-access.md).

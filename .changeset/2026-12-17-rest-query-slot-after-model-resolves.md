---
"@malloy-publisher/server": minor
---

BREAKING: a REST model query takes its concurrency slot once the model resolves, as MCP does

**[breaking] At the query concurrency cap, `POST …/models/{path}/query` (and the legacy `/projects/…/query`) answers a request's own 400 or 404 before the cap's 503.** The slot used to be taken first, so every request at the cap answered 503 `ADMISSION_REFUSED`, whatever it named. It is now taken inside the query, once the environment, package and model are found, as MCP `execute_query` already took it: a malformed request answers its 400, an unknown environment, package or model its 404, and only a request whose model resolves is refused 503 `ADMISSION_REFUSED` at the cap. Memory back-pressure still refuses first, before anything is looked up. The access record of a refusal at the cap now carries the `version` that would have answered.

**[change] The slot is held only while the query runs.** Resolving the model, a cold package load included, holds no slot, and a request whose model does not resolve never takes one. A query whose client disconnects keeps its slot until the cancelled query settles, as on MCP, rather than giving it back at the disconnect, for at most twice the query's own timeout (the request's `timeoutMs`, else `query.timeoutMs`: 10 minutes at the default): a driver call that never settles (MySQL and Trino ignore the cancel; a dead connection answers nothing) gives its slot back then, with a warning, on REST and MCP alike. With timeouts off there is no bound. `publisher_query_concurrency_rejections_total` keeps its `http.route` label, and no longer counts a request that answers 404 at the cap.

**Who is affected:** a client or router that reads a 503 from a query route as the answer to any request at the cap. **What to do:** treat a 400 or 404 from the query route as the request's own answer, at the cap as anywhere; a router that retries only on 503 needs no change. See [docs/upgrading-to-0.27.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.27.md).

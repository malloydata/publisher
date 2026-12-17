---
"@malloy-publisher/server": minor
---

BREAKING: a REST model query takes its concurrency slot once the model resolves, as MCP does

**[breaking] At the query concurrency cap, `POST …/models/{path}/query` (and the legacy `/projects/…/query`) answers a request's own 400 or 404 before the cap's 503.** The slot used to be taken first, so every request at the cap answered 503 `ADMISSION_REFUSED`, whatever it named. It is now taken inside the query, once the environment, package and model are found, as MCP `execute_query` already took it: a malformed request answers its 400, an unknown environment, package or model its 404, and only a request whose model resolves is refused 503 `ADMISSION_REFUSED` at the cap. Memory back-pressure still refuses first, before anything is looked up. The access record of a refusal at the cap now carries the `version` that would have answered.

**[change] The slot is held only while the query runs.** Resolving the model, a cold package load included, holds no slot, and a request whose model does not resolve never takes one. A query whose client disconnects keeps its slot until the cancelled query settles, as on MCP, rather than giving it back at the disconnect, for at most twice the query's own timeout (the request's `timeoutMs`, else `query.timeoutMs`: 10 minutes at the default): a driver call that never settles (MySQL and Trino ignore the cancel; a dead connection answers nothing) gives its slot back then, with a warning, on REST and MCP alike. With timeouts off there is no bound. `publisher_query_concurrency_rejections_total` keeps its `http.route` label, and no longer counts a request that answers 404 at the cap.

**Who is affected:** a client or router that reads a 503 from a query route as the answer to any request at the cap. **What to do:** treat a 400 or 404 from the query route as the request's own answer, at the cap as anywhere; a router that retries only on 503 needs no change. See [docs/upgrading-to-0.27.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.27.md).

## Upgrading

### API clients and hosts

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| `POST …/models/{path}/query` (and the legacy `/projects/…/query`) at the query concurrency cap | 503 `ADMISSION_REFUSED` before anything else was checked, whatever the request named | the slot is taken once the model resolves, as MCP `execute_query` takes it: a malformed request answers its 400, an unknown environment, package or model its 404, and only a request whose model resolves is refused 503 `ADMISSION_REFUSED`. Memory back-pressure still refuses first, before anything is looked up | A router that retries every 503 elsewhere needs no change. Do not retry a 404 or 400 from this route as a capacity refusal: at the cap it is the request's own answer |
| The access record of a query refused at the concurrency cap | no `version` | `version`, the package version that would have answered, as every other record of a versioned package carries | none |
| A REST query whose client disconnects | its slot was given back at the disconnect, while the cancelled query was still settling | its slot is held until the cancelled query settles, as on MCP | none: a slot no longer frees before its database work stops |

### Operators

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| `query.maxConcurrent` (`PUBLISHER_QUERY_MAX_CONCURRENT`), on REST model queries | a REST query held a slot from arrival, through its package lookup and a cold package load | a REST query holds a slot only while it runs, from the moment its model resolves, as MCP queries already did; a request whose model does not resolve holds none | Size the cap for running queries alone. Package loads are bounded by the load worker and memory back-pressure, not by this cap |
| `query.maxConcurrent` (`PUBLISHER_QUERY_MAX_CONCURRENT`), a query whose driver call never settles (MySQL and Trino ignore the cancel; a dead connection answers nothing) | a REST query's slot was given back when its client disconnected; an MCP query's slot was held until the call settled, with no bound | a model query, REST or MCP, holds its slot until the call settles, at most twice its own timeout (the request's `timeoutMs`, else `query.timeoutMs`: 600000 ms, 10 minutes, at the default 300000), then lets it go with the warning `Releasing a query slot whose database call has not settled`. With `query.timeoutMs: 0` and no request timeout there is no bound, and such a query holds its slot until the call settles | On MySQL or Trino, or with connections that can die silently, expect slots held up to that bound; keep a query timeout set there, lower it to shorten the bound, and watch for the warning |

### Metrics

| Metric | After | What to do |
| --- | --- | --- |
| `publisher_query_concurrency_rejections_total` | not counted for a REST query whose environment, package or model does not resolve: it answers 404 (or 400) at the cap. A refused query keeps its `http.route` label, the route pattern | Expect fewer rejections where traffic names missing models; alerts on the rate need no change |
| `publisher_query_active_slots` | excludes REST queries still resolving their model (a cold package load) | none |

### Check before you upgrade

- **REST query clients and routers:** search your 503 handling for `…/models/{path}/query`. A client
  that took a 503 at the cap as the answer for any request now gets the request's own 400 or 404
  first; a router that retried only on 503 is unaffected.

---
"@malloy-publisher/server": minor
---

The store's readiness counts an aborted connection as an outage

Server code now reads every connection failure through one classifier, `isConnectionFailure` in `driver_errors.ts`. Readiness for a store on Postgres (`store.postgresUrl`) now counts `ECONNABORTED` as the store being unreachable: `/health/readiness` answers 503, `publisher_store_reachable` reads 0, and `store_unreachable` is logged until the store answers again, as already happens for `ENOTFOUND`, `ECONNREFUSED` and the other connection failures. A host name that does not resolve (`ENOTFOUND`) still is not a connection failure on the query path or a build's retry answer: it is a wrong host, which a retry will not fix.

Migration: nothing to change. A host or operator that acts on readiness sees a store whose connections are aborted as not ready, where 0.28.x kept it ready and answered each failed request with an error.

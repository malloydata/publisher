---
"@malloy-publisher/server": minor
---

The store's readiness counts an aborted connection as an outage

Server code now reads every connection failure through one classifier, `isConnectionFailure` in `driver_errors.ts`. Readiness for a store on Postgres (`store.postgresUrl`) now counts `ECONNABORTED` as the store being unreachable: `/health/readiness` answers 503, `publisher_store_reachable` reads 0, and `store_unreachable` is logged until the store answers again, as already happens for `ENOTFOUND`, `ECONNREFUSED` and the other connection failures. On an aborted connection, readiness goes from 200 to 503. Two other places read the same store classifier, so they gain `ECONNABORTED` too: Publisher's wait for another process's lock on the Postgres store, at startup, now retries on an aborted connection instead of failing startup; and a version publish whose commit ends in an aborted connection is treated as having an unknown outcome, so the version's files are kept until the next startup settles it. A host name that does not resolve (`ENOTFOUND`) still is not a connection failure on the query path or a build's retry answer: it is a wrong host, which a retry will not fix.

Migration: nothing to change. A host or operator that acts on readiness sees a store whose connections are aborted as not ready, where 0.28.x kept it ready and answered each failed request with an error.

---
"@malloy-publisher/server": patch
---

A query through a `publisher` proxy connection reports the bytes it scanned

**[fix] A BigQuery query run through a `publisher` proxy connection now reports `queryCostBytes`.** It was always `null`. The host runs the proxied SQL on its raw-SQL route, which streams on BigQuery, and the streamed answer dropped the query's run stats. The route's answer now carries `runStats` whether it streamed or not. The host Publisher, the one the proxy connection points at, must run this release.

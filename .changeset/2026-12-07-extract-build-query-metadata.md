---
"@malloy-publisher/server": patch
---

An extract's build carries query metadata on its warehouse reads

An extract's build now tags every warehouse read it sends (a passthrough read, full or incremental, and a staged read) with the same query metadata a stored build's statements carry: the origin connection's `queryMetadata` and `queryMetadataEnforced`, the package's declared `queryMetadata`, and the run's context, with `source` naming the extract's query. Operator labels and enforced billing or audit tags now reach the warehouse's query history (BigQuery job labels, Snowflake `QUERY_TAG`, a leading comment elsewhere) for extracts too. As for every metadata feature, it applies only with `query.metadataEnabled` on. The describe that reads an origin's column types, and the statements that write the copy, still carry none. See [docs/query-metadata.md](https://github.com/malloydata/publisher/blob/main/docs/query-metadata.md).

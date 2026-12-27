---
"@malloy-publisher/server": patch
---

An upstream-schema read that Publisher refused is read once, not retried

**[fix] An upstream-schema read that Publisher refused is no longer retried.** When Publisher itself refused the statement that reads an upstream table's columns, for example an extract-bound connection's statement gate turning away a `DESCRIBE`, the read was retried with backoff although each retry got the same refusal. It is now read once. The table still reads `catalog_query_failed`, and the sources that read it are refused `upstream_unread` until a read succeeds, as before. A transient database failure is still retried. **What to do:** nothing; this is internal, and the API does not change.

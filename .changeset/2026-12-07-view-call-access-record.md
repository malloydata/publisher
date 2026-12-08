---
"@malloy-publisher/server": patch
---

A call of an extract's view target is recorded under the source and view the caller named

**[fix] The access record and query metrics of a call of a view that an extract stores (`s -> v`, or `sourceName`/`queryName` over REST) name `s` and `v`.** They named the extract's copy, the generated query over its table, as the source, and no view; the metric labels `source` and `name` were empty. Responses are unchanged.

---
"@malloy-publisher/server": minor
---

An extract can read from a Trino connection

**[feature] Trino is an extract origin.** An extract whose query reads a `trino` connection was refused (`extract-origin-unsupported`). It now loads and builds. Its columns are described by `PREPARE` and `DESCRIBE OUTPUT` on a session of the extract's own, pinned to UTC, and its rows are read on that session with every number as its exact text and every timestamp at its full precision. A table is named as `catalog.schema.table`, split by Trino's identifier rules. An extract's address names the coordinator by its host, the port it is reached on and any path a gateway routes by, so two clusters with the same catalog name are two datasets. `map`, `varbinary`, `json` and an unnamed row field are refused (`extract-type-unmapped`); `char(n)` needs a cast to `VARCHAR` with `compare="exact"`; a timestamp or time finer than the microsecond fails its build (`extract-precision-lost`), whose fix casts to microseconds, which rounds on Trino. Naive `timestamp` and string watermarks are still refused. [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#origins) has the type mapping.

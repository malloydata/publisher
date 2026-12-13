---
"@malloy-publisher/server": minor
---

Databricks is an extract origin

**Who is affected:** anyone who declares an `#(extract)` over a Databricks connection. It was refused (`extract-origin-unsupported`) and answered live; it now builds. Its query is described with one `DESCRIBE QUERY` request, which runs nothing. A table read must name its catalog and schema. A string's collation is read from its described type: `UTF8_LCASE` and a `_CI`, `_AI` or `_RTRIM` modifier need `compare="exact"`, as does `char(n)`. `binary`, `map`, `variant`, `geography`, `geometry`, `interval` and `void` are refused, each with the expression that maps it. A build reads on a session of its own, set up as the connection's live session is and refused unless its time zone reads back as UTC, and writes each decimal, wide integer, float, date and timestamp as text at the origin, so the copy holds every value exactly. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#origins).

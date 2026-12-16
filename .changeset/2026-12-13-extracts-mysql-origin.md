---
"@malloy-publisher/server": patch
---

Extracts read from MySQL

**[feature] MySQL is an extract origin.** An `#(extract)` over a MySQL connection is described from one prepared statement on a session of its own (one statement only, never run, in a read-only transaction rolled back) and built through DuckDB's `mysql` extension, which the image now bakes. Integers keep their width and sign (`BIGINT UNSIGNED` is `UBIGINT`), `DECIMAL(p,s)` up to 38 digits, `YEAR` is `INTEGER`, `BIT(1)` is `BOOLEAN`, and `DATETIME` and `TIMESTAMP` are `TIMESTAMP` in UTC. `TIME`, `JSON` and a `DECIMAL` past 38 digits are refused with a `CHAR` or `DECIMAL(38,s)` cast, `BIT(n)`, `GEOMETRY` and binary strings with none. Text compares by its collation: a pad-insensitive one, and any Unicode collation but `_bin` (the `utf8mb4_0900_ai_ci` default and `utf8mb4_0900_as_cs` included), needs `compare="exact"`. A table is named `<database>.<table>`. A naive `timestamp` watermark is bounded in UTC. The read sets `group_concat_max_len` as Malloy's own MySQL sessions do, so a `string_agg` is held whole rather than cut at MySQL's default 1024 bytes. A build fails, writing nothing, on MySQL's zero date (`0000-00-00`) or when the server's global `sql_mode` holds `NO_BACKSLASH_ESCAPES`. The closed cast set a `publisher` proxy relays gains `CHAR` and `DECIMAL(p,s)`.

See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#origins) and [docs/upgrading-to-0.25.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.25.md).

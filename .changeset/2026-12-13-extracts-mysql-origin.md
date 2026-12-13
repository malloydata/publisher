---
"@malloy-publisher/server": minor
---

Extracts read from MySQL

**[feature] MySQL is an extract origin.** An `#(extract)` over a MySQL connection is described from one prepared statement on a session of its own (one statement only, never run, in a read-only transaction rolled back) and built through DuckDB's `mysql` extension, which the image now bakes. Integers keep their width and sign (`BIGINT UNSIGNED` is `UBIGINT`), `DECIMAL(p,s)` up to 38 digits, `YEAR` is `INTEGER`, `BIT(1)` is `BOOLEAN`, binary strings are `BLOB`, and `DATETIME` and `TIMESTAMP` are `TIMESTAMP` in UTC. `TIME`, `JSON` and a `DECIMAL` past 38 digits are refused with a `CHAR` or `DECIMAL(38,s)` cast, `BIT(n)` and `GEOMETRY` with none. Text compares by its collation: a case-, accent- or pad-insensitive one (the `utf8mb4_0900_ai_ci` default included) needs `compare="exact"`. A table is named `<database>.<table>`. A naive `timestamp` watermark is bounded in UTC. A build fails, writing nothing, on MySQL's zero date (`0000-00-00`) or when the server's global `sql_mode` holds `NO_BACKSLASH_ESCAPES`. The closed cast set a `publisher` proxy relays gains `CHAR` and `DECIMAL(p,s)`.

See [docs/extracts.md](docs/extracts.md#origins) and [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md).

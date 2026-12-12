---
"@malloy-publisher/server": minor
---

BREAKING: `managed: true` on a connection that is not DuckLake fails the configuration load

**[breaking] A connection of any type but `ducklake` that sets `managed: true` is refused when its configuration loads**, with an error naming the connection and its type. `managed` serves a DuckLake catalog of its own tables; on another type it was half-applied: raw SQL on the connection was restricted to a single `SELECT` as on a managed catalog, while materialization builds treated it as unmanaged. A config file with such a connection fails its environment's load (listed in `/status` `loadErrors`), and a create or update through the API is refused.

**Who is affected:** an operator or control plane whose configuration sets `managed: true` on a Postgres, DuckDB, BigQuery or other non-DuckLake connection. **What to do:** remove `managed` from that connection, or set it to `false`. If you relied on the single-`SELECT` rule for raw SQL there, restrict the connection's database role instead. See [docs/upgrading-to-0.24.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.24.md).

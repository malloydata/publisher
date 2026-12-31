---
"@malloy-publisher/server": patch
---

A server on a Postgres store takes the store's lock back before it writes again

With `store.backend=postgres`, one server at a time holds the store's lock. A server whose lock session dropped, as in a database failover or restart, logged it and kept writing without the lock. It now takes the lock back before its next write, and is not ready until it has. If another server took the store first, this one stops its materialization runs, refuses writes, and stays not ready until it is restarted. See [docs/local-state.md](docs/local-state.md#a-catalog-on-postgres).

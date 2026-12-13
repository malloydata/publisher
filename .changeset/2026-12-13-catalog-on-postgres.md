---
"@malloy-publisher/server": patch
---

`catalog.url` keeps the catalog in a Postgres database, and readiness fails while it cannot be reached

**[new] A new setting, `catalog.url` (`PUBLISHER_CATALOG_URL`, a secret, so no flag), keeps the catalog in Postgres instead of `publisher.db`.** Environments, connections, storage destinations, packages, versions, runs and the theme live in that database, in the connecting role's default schema, with the same migrations and a `schema_migrations` ledger of their own; nothing is written to both. What is rebuilt from the models (the search index) stays in `publisher.db`, and package files stay under `publisher_data/`. Unset, nothing changes. A boot that cannot reach the catalog waits for it, not ready and alive; while serving, a lost connection fails `/health/readiness` with `503` and `reason: CATALOG_UNREACHABLE` until the catalog answers again, and liveness stays `200` (`publisher_catalog_reachable`, `publisher_catalog_unreachable_total`). Five shipped migrations (0001, 0009, 0010, 0011 and 0016) are rewritten to run on Postgres as well; their earlier checksums stay accepted, so every existing store opens as before and a rollback still opens a store this release migrated. **What to do:** nothing, unless you want the catalog in Postgres; then set `PUBLISHER_CATALOG_URL` and see `docs/local-state.md`.

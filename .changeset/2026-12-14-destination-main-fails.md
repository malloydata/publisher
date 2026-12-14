---
"@malloy-publisher/server": minor
---

A storage destination that builds into main on a managed connection's catalog fails the load

**[breaking] A storage destination that shares its catalog with a managed connection must set its own `destinationSchema`.** One with none, an empty one, or `main` builds into the schema every managed connection reads as the database's own, where its tables (extracts and stored tables) would not be protected from other packages' model text. 0.25.1 warned `destination-builds-into-main`; the environment now fails to load, and a destination or connection update that would make that pair answers 400, naming both.

**What to do:** create a schema (`PUT /catalogs/{catalog}/schemas/{schema}`) and set it as the destination's `destinationSchema` before upgrading. See [docs/ducklake.md](docs/ducklake.md) and [docs/upgrading-to-0.26.md](docs/upgrading-to-0.26.md).

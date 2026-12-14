---
"@malloy-publisher/server": patch
---

Model text reads only its own package's extracts

**[breaking] A model no longer reads another package's extract, a stored table in a storage destination's schema, or any table at a version its package does not bind.** Such a read, by physical name in a `.table()` path, a `.sql()` source or a `sql_*` expression, applied none of the owning package's gates, so a package author could serve another package's gated rows to their own callers. It is now refused with `extract-read-out-of-scope`: a `.table()` fails the load, a `.sql()` its compile, and a `sql_*` expression each statement, so a caller of such a source gets the 400, never the rows. On a managed connection the package declares no extract into, any read of a destination's schema fails the load. Raw SQL routes are unchanged: who may call them is the gateway's to decide. The boundary holds on managed connections and the connections packages extract into; a connection that reaches a destination's catalog any other way (an operator-configured DuckLake or DuckDB connection, or a `setupSQL` attach) reads it as any reader of the database may, so keep it away from packages.

**[breaking] A storage destination that shares its catalog with a managed connection must set its own `destinationSchema`.** One with none, or `main`, built into the schema every managed connection reads as the database's own; the environment now fails to load, and a destination or connection update that would make that pair answers 400. Create a schema and set it as `destinationSchema` before upgrading.

**What to do:** model text cannot read another package's extracts. To share them, read through the owning package's sources, over its API. See [docs/extracts.md](docs/extracts.md#what-model-text-reads-in-a-destinations-schema) and [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md#model-text-reads-only-its-own-packages-extracts-0251).

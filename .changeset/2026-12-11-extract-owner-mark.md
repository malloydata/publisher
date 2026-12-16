---
"@malloy-publisher/server": minor
---

An extract's generation tables and their head table carry the package's ownership mark

An extract build now marks the generation table it writes, and the `<address>__head` table it claims, with the same `malloy-publisher:table owner=<environment>/<package>` comment a database-tier build writes, in the build's own transaction.

**Who is affected:** anyone who writes an extract's generation or head table through the admin API where the server does not know the table is a build's: an admin-only process (`role: admin`), which loads no environments, an environment that failed to load, or a write that arrives while environments are loading. Where the server serves the environment, the destination's schema is already refused with `409 SCHEMA_IS_DESTINATION`.

**Before:** the write succeeded, and the package then served what the caller wrote.

**Now:** the write answers `409 TABLE_OWNED_ELSEWHERE`. A build also fails, not retryable, when the address's head table no longer holds its one row.

**Migrate:** stop writing an extract's tables from outside its build: change the source and run the extract. An extract table an earlier release built carries no mark until a build of its address writes one: a head table at any build, an incremental generation table at its next generation. A full generation is written once, so a legacy full-generation table stays unmarked until a later generation replaces it and it is reclaimed; until then a write to it is still accepted.

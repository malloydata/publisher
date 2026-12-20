---
"@malloy-publisher/server": patch
---

A standalone build that crashed after its swap no longer has its generation minted again after a restart

When Publisher stopped after a standalone run swapped a new table in but before the run committed,
the cleanup after the restart dropped that table and forgot the generation it had been written at,
so the next run could take the same generation number again. The run now keeps that number, and
the next run mints the one after it. Nothing to do.

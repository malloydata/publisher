---
"@malloy-publisher/server": patch
---

A standalone build that crashed after its swap never has its generation minted again

Tested end to end: when a standalone run swaps a stored table in and then fails before its manifest
commits, the next run mints the generation after it, never the same number again. Publisher has
done this since 0.28.0, through each run's write records; this release adds the regression test.
Nothing to do.

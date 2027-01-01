---
"@malloy-publisher/server": patch
---

A version with many extracts starts and binds its stored tables with less work on the main thread

A bind of a version's stored tables, at a start or after a run, compiled the query of each of its extracts twice on the main thread, although it asked only where the extracts go. It compiles none now. The comparison of each extract with its live query is made in the load worker when the version is compiled, and the version's file keeps what it found, so a later load does not compare again.

What is refused, and what the refusal says, is as before.

**What to do:** nothing. A version that an earlier release compiled is compared at each load, as before, until it is compiled again.

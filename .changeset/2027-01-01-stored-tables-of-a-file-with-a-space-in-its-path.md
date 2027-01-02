---
"@malloy-publisher/server": patch
---

Stored tables of a model file with a space or an accent in its path are read

Where a URL escapes a character of a model file's path (`my models/orders.malloy`, `café.malloy`), its `#(materialize)` and `#(rollup)` tables were built, but most queries did not read them: those on its views, named queries and rollups, and those in any file that imports it. They were answered live, most of them under `freshness.fallback="refuse"` too, where others got a 409. Such a file's tables are now read as any other file's, and none is built again for it. A stored view, named query or rollup in a file that imports such a file, on a source that extends one of its stored sources, was refused or left out of the build: it is now built for the first time, by the next build.

**What to do:** nothing.

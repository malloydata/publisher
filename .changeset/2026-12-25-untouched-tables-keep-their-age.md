---
"@malloy-publisher/server": patch
---

A run of some sources no longer makes the package's other tables look fresh

**[breaking] A standalone run of named sources leaves the package's other stored tables as old as they are.** Before, its manifest gave each of them the time of the run, so a table past its freshness window counted as fresh and went on answering with old rows. Some tables will newly count as stale, and one past its limit answers live, or 409 `SOURCE_REFUSED` under `freshness.fallback="refuse"`.

**Who is affected:** packages with freshness windows whose runs name only some sources. **What to do:** build every source that declares a window. A time an earlier run already moved stays until that table is built again.

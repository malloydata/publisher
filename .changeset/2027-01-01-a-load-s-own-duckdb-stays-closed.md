---
"@malloy-publisher/server": patch
---

A load's own DuckDB stays closed once the load has ended

A read that was still waiting when a package's load ended could open the load's DuckDB again. Such a read is now refused.

**What to do:** nothing.

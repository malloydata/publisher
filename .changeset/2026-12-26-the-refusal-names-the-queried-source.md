---
"@malloy-publisher/server": patch
---

A refusal over a stored table names the source that was queried

When a query is refused because a stored table it reads cannot be used (409 `SOURCE_REFUSED`), the message names a source that the package publishes: the stored table's own, or otherwise the one that was queried. With neither, it says `This query`. The 503s that ask to retry a query over a stored table, or over an input whose check has not finished, name it in the same way. The status, the `reason` and the finding's code do not change.

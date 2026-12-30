---
"@malloy-publisher/server": patch
---

A source whose stored table fails is answered live again when another source of its file declares `freshness.fallback=refuse` (#3233)

When the read of a stored table failed, for example because the table was dropped, a query on a source that may answer live failed too if any other stored source in the same file declared `freshness.fallback=refuse`. Only the sources whose rows the query needs decide now.

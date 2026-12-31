---
"@malloy-publisher/server": patch
---

A stored source whose build reads an extract's address says it is never built

**[fix] The `upstream_unread` warning on a stored source whose build reads an extract's address no longer promises that a reload will plan it.** Such a source (an extension that writes only `#@ name=` over a `#@ persist` base that reads an extract, say) is never built: an extract's address names no table, and a reader reads the extract's bound generation. The warning now says so, and names the two fixes: read it without storing it, or store over the extract query's own source. It is still answered from the extract it reads, never from the extract's origin.

**Who is affected:** nobody's answers change. **What to do:** nothing.

---
"@malloy-publisher/server": patch
---

A busy database's message that starts with `Error: ` is read as busy

**[fix] A schema read whose driver message arrives as an error's string form (`Error: Too many connections`) is read as a busy database**, as the transient check already read it: the load answers 503 `DATABASE_BUSY` with Retry-After, and a refusal for lack of sessions is read again, instead of the load failing. **What to do:** nothing.

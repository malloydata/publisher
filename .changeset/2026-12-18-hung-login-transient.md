---
"@malloy-publisher/server": patch
---

A Postgres login that hangs answers a transient 502, not a 500

**[fix] A login whose setup never answers fails as a login timeout under a load's, publish's or bind's deadline too.** Such a caller waits past the 35 s bound on a whole login. When a login's connection setup hung (setupSQL blocked on a lock, a slow server), it was answered `500` as an internal error, and the load or bind recorded a permanent failure. It is now answered `502 CONNECTION_FAILED`, "did not finish logging in to its database", and retried as transient, as an interactive request already was. **What to do:** nothing.

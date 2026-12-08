---
"@malloy-publisher/server": patch
---

A Postgres connection opens one session pool, however many callers reach it first at once

**[fix] Concurrent first queries on a Postgres connection no longer each open a pool of their own.** Malloy's `PooledPostgresConnection` creates its pool after awaiting the connection's config, so callers that arrived together on a cold connection, such as a load's schema reads or two first queries, each created a pool, each with its own session cap. The connection could then open several times `PUBLISHER_POSTGRES_POOL_MAX` sessions against the database, and a role's `CONNECTION LIMIT` could refuse the extra logins. Those callers now share one pool. **What to do:** nothing.

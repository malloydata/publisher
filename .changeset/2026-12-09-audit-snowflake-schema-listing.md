---
"@malloy-publisher/server": patch
---

Snowflake schema listing finds a database configured in lower case

**[fix] A Snowflake connection whose `database` or `schema` is written in lower case, such as `database: "analytics"`, now lists its schemas.** The listing compared the name as written against the catalog, which stores an unquoted name in upper case, so it found nothing and answered an empty list. The configured schema is also marked as the default again in that case.

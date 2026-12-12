---
"@malloy-publisher/server": patch
---

A Snowflake extract with a `TIMESTAMP_TZ` column builds, and a Snowflake error that arrives as text is classified by its SQLSTATE

The read that carries a `TIMESTAMP_TZ` column out of Snowflake as a UTC instant read its offset's minutes with a `TZM` format mask on its own, which Snowflake refuses (`100038 (22018): Numeric value 'TZM' is not recognized`), so every build of such an extract failed while the same query ran live. The offset is now read from its `TZH:TZM` text. And a Snowflake error that reaches a build as text alone, as it does through the DuckDB passthrough, is now classified by the SQLSTATE in it, as one carrying the driver's fields is: a data exception or a compilation error is reported `retryable: false`, so a host stops retrying it.

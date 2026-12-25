---
section: operators
breaking: no
situation: The first refresh of an incremental table over `.sql()` or a raw SQL expression, or of one whose bound entry is not the build its boundary names
before: a delta
after: rebuilt in full once, which records the column types it read; after that, a delta, or a full rebuild when it finds an upstream column retyped. On Postgres, BigQuery and Snowflake it cannot see every type change in the output of a `.sql()` source
action: none; the first refresh after the upgrade can take as long as a full build. After a type change it cannot see ([the list](../../materialization.md#a-retyped-column-under-an-incremental-table)), the table can hold rows from before and after the change: rebuild it with `malloy-pub materialize --reseed`
---

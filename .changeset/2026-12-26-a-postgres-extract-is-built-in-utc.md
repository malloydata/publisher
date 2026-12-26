---
"@malloy-publisher/server": patch
---

An extract from a Postgres whose time zone is not UTC holds the live query's rows

A live query on Postgres always runs in UTC. The build of an `#(extract)` ran in the time zone that the server, the database or the connection's role sets. Where that is not UTC, the copy could hold other rows than the live query: a day, week, month, quarter or year of a `timestamp` under a `timezone:`, a filter that compares a `timestamptz` with a date or a time, a `timestamptz` compared with a `timestamp` or cast to text, and any cast between them in the SQL of a `.sql()` source. Rows could fall in another day, or be missing. Builds now run in UTC too. Tables made by `#(materialize)` and `#(rollup)` in Postgres itself were always built in UTC.

**Who is affected:** extracts from a Postgres connection (Redshift too, which connects the same way) where `SHOW timezone`, run in `psql` as the connection's user, answers something other than UTC or GMT. **What to do:** after the upgrade, rebuild those extracts in full, once: `malloy-pub materialize --environment <env> --package <package> --force-refresh --reseed`. An incremental refresh alone keeps the old rows.

**[breaking] A build fails if its Postgres sessions are not in UTC and cannot be opened in UTC,** for example behind a connection pooler that refuses the `options` startup parameter. The copy built before stays. Set the zone for the connection's role, `ALTER ROLE <role> SET timezone = 'UTC'`, and build again.

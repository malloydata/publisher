---
"@malloy-publisher/server": minor
---

Extracts from a Postgres are built in UTC, as they already are from 0.30.1

**If you come from 0.30.1 or 0.30.2 and rebuilt your extracts after that upgrade, or if your Postgres is in UTC, there is nothing to do.** 0.30.0 and earlier built an `#(extract)` in the time zone of the server, the database or the connection's role. Where that is not UTC, the copy could hold other rows than the live query, which always runs in UTC.

**[breaking] Coming from 0.30.0 or earlier, or from 0.30.1 or 0.30.2 without having rebuilt since that upgrade,** rebuild in full, once, the extracts from a Postgres or Redshift connection where `SHOW timezone`, run in `psql` as the connection's user, answers something other than UTC or GMT: `malloy-pub materialize --environment <env> --package <package> --force-refresh --reseed`. A build whose sessions cannot be opened in UTC fails, and its error says what to set. The upgrade guide has the rows that can be wrong, and each error.

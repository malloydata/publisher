---
section: operators
breaking: yes
situation: Coming from 0.30.0 or earlier, or from 0.30.1 or 0.30.2 without having rebuilt since that upgrade, an `#(extract)` from a Postgres or Redshift connection whose sessions are not in UTC ([what to do](#extracts-from-a-postgres-that-is-not-in-utc))
before: the build runs in the zone of the server, the database or the role, and the copy can hold other rows than the live query
after: the build runs in UTC, as the live query does. A build whose sessions cannot be opened in UTC fails and says so, and the copy built before stays
action: rebuild the extracts of such a connection in full, once, after the upgrade
check: Run `SHOW timezone` in `psql` as the user of each Postgres connection that an `#(extract)` reads. Any answer but UTC or GMT means that its extracts can hold wrong rows.
rollback: 0.30.0 or an earlier release builds in the zone of the server, the database or the role again. Set `ALTER USER <user> SET timezone = 'UTC'` before you roll back.
---

### Extracts from a Postgres that is not in UTC

0.30.0 and earlier releases have the fault. 0.30.1 has the fix too: if you rebuilt after that upgrade, there is nothing
to do here. A live query on Postgres always runs in UTC, but the build of an extract ran in the time zone that the
server, the database or the connection's role sets. **If your Postgres is already in UTC, there is nothing to do.**

**Who is affected.** Extracts from a Postgres connection where `SHOW timezone`, run in `psql` as the connection's
user, answers something other than UTC or GMT. From 0.30.1, each build from such a connection also logs
`postgres_build_session_in_utc` with the connection's name. A Postgres in UTC is not affected, and neither are the
tables that `#(materialize)` and `#(rollup)` make in Postgres itself.

A Redshift connection is read by the same code; the fix has not been tested on Redshift.

**Which rows can be wrong.** Those of an extract that has one of these:

- `now`, or a relative filter such as "last 7 days", on a column of any date or time type;
- a day, month, quarter or year of a `date` column;
- a day, week, month, quarter, year, date or hour of a `timestamp`, in a query with a `timezone:` other than UTC, and a
  filter on such a `timestamp`;
- a filter that compares a `timestamptz` with a date or a time, with no `timezone:` or with UTC;
- a `timestamptz` compared with a `timestamp`, or cast to text;
- SQL in a `.sql()` source that reads the session's zone, such as `now()::date`, or casts a `timestamptz` to a
  `timestamp` or a date, or back.

A row can fall in another day, so counts per day differ, or be missing. Nothing reports it.

**What to do.** After the upgrade, rebuild once in full:
`malloy-pub materialize --environment <env> --package <package> --force-refresh --reseed`. Without `--reseed`,
an incremental extract keeps the old rows and adds right ones to them. A host that orders the builds itself orders a `full` generation of each such extract.

**Before you upgrade,** `ALTER USER <user> SET timezone = 'UTC'` for the connection's user has the same effect on
builds. It also changes that user's other sessions. `PGTZ=UTC` in Publisher's environment has the effect too, for every
Postgres connection. Then rebuild in the same way.

**If the log has `postgres_build_time_zone_unread`,** the database refused a build's read of the time zone of the named
connection's sessions, and the build ran as in earlier releases. If those sessions are in UTC, the copy is right. If they are not, it can hold
the wrong rows listed above. Set the zone with the same `ALTER USER`, then rebuild in full.

**If a build fails with `Could not read the time zone`,** the connection was most likely lost during that read: build
again. A server whose error messages are translated also fails here, instead of logging the warning, when it refuses the read.

**If a build fails and names a time zone,** its sessions could not be opened in UTC, and the copy built before stays.
The error says why:

- A connection pooler can refuse the `options` startup parameter. Set the zone with the same `ALTER USER`.
- `PGTZ` in Publisher's environment names another zone, which Postgres takes over every other setting. Unset it, or set
  it to `UTC`.
- The connection names a libpq service file, whose own `options` would be lost. Set the zone with the same `ALTER USER`.

Then build again.

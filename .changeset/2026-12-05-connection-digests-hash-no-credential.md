---
"@malloy-publisher/server": minor
---

A connection's digest no longer hashes a credential or setupSQL, so some stored tables rebuild once

**[BREAKING] A stored table's address no longer depends on a password, token, secret key or a
connection's `setupSQL`.** A connection's digest is hashed into the address (`sourceEntityId`) of
every stored table built on it, and that address is returned by the API, kept in the run store and
logged. Some drivers hashed text that can carry a credential, so a credential's hash could reach
those places. Publisher now masks each credential in a connection string or URL before hashing,
and leaves a user's `setupSQL` out of the digest entirely. Host, port, database, user, path,
catalog and the other identifying fields are hashed as before.

The address moves, once, only for these connections without a `fingerprint`:

- **Postgres** with a password in its `connectionString` (in the userinfo or as a `password=`
  parameter, under any spelling of the name), or a secret setting in its `options`; or with a
  password and an `sslmode` (or the deployment's `PGSSLMODE`), which makes Publisher build a
  connection string with the password in it.
- **DuckDB** and **Databricks** connections with any `setupSQL`.
- **Trino** whose `server` URL carries a password.
- **Postgres reached through a `proxy`**, every one. Its digest hashed the local tunnel's address,
  whose port is chosen afresh each time the tunnel opens, so its address could move on any reopen.
  It now hashes the database it reaches (host, port, user, database) and the bastion's host, so it
  moves once and then holds.

**What to do.** Run a build after upgrading. A stored table on one of these connections is not
found at its new address until a build writes it there, and is then served as before. Connections
with a `fingerprint`, and every other connection (MySQL, SQL Server, Snowflake, BigQuery,
MotherDuck, DuckLake, the Publisher proxy, and the kinds above without those fields), keep their
addresses.

**Editing `setupSQL` no longer moves an address**, and neither does rotating a credential. After a
`setupSQL` edit that changes the data a connection reads (a different `ATTACH`, a secret, a search
path), run a full build, so no table built from the old data keeps serving.

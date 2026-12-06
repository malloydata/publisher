---
"@malloy-publisher/server": minor
---

A connection's digest no longer hashes a credential, so some stored tables rebuild once

**[BREAKING] A stored table's address no longer depends on a password, token or secret key.** A
connection's digest is hashed into the address (`sourceEntityId`) of every stored table built on
it, and that address is returned by the API, kept in the run store and logged. Some drivers hashed
free text that can carry a credential, so a credential's hash could reach those places. Publisher
now replaces each credential in that text with a fixed mark before hashing. Host, port, database,
user, catalog and the other identifying fields are hashed as before.

The address moves, once, only for a connection without a `fingerprint` whose digest inputs held a
credential:

- **Postgres** with a password in its `connectionString` (in the userinfo or as a `password=`
  parameter), or with a password and an `sslmode` (or the deployment's `PGSSLMODE`), which makes
  Publisher build a connection string with the password in it. This includes a Postgres
  connection reached through a `proxy`.
- **DuckDB** whose `setupSQL` holds a credential: a `CREATE SECRET` value other than `TYPE`,
  `PROVIDER`, `SCOPE`, `REGION`, `ENDPOINT`, `URL_STYLE`, `USE_SSL`, `ACCOUNT_NAME` or `CHAIN`; a
  `SET` of a secret setting such as `s3_secret_access_key`; or a URL with a password or a
  signature in it.
- **Databricks** whose `setupSQL` sets a secret setting.
- **Trino** whose `server` URL carries a password.

**What to do.** Run a build after upgrading. A stored table on one of these connections is not
found at its new address until a build writes it there, and is then served as before. Rotating the
credential no longer moves the address. Connections with a `fingerprint`, and every other
connection (MySQL, SQL Server, Snowflake, BigQuery, MotherDuck, DuckLake, the Publisher proxy, and
the kinds above with no credential in those fields), keep their addresses.

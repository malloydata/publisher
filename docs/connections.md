<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Connections

> What this is: how Publisher reaches databases and query engines — per-package DuckDB sandboxes,
> environment-level connections, naming rules, and the SSH-bastion proxy. For the config file itself,
> see [configuration.md](configuration.md).

Publisher uses **connections** to reach databases and query engines. Connections are defined per-environment in `publisher.config.json`; each one has a unique `name` and a `type` (`bigquery`, `snowflake`, `postgres`, `mysql`, `sqlserver`, `duckdb`, `trino`, etc.) plus type-specific configuration under a matching `*Connection` key.

For full setup details per connection type, see [docs.malloydata.dev/documentation/user_guides/publishing/connections](https://docs.malloydata.dev/documentation/user_guides/publishing/connections).

## SQL Server (`type: "sqlserver"`)

A SQL Server login or Microsoft Entra service principal over TCP, through `@malloydata/db-sqlserver`. The fields are the connector's own:

```json
{
  "name": "warehouse_mssql",
  "type": "sqlserver",
  "sqlserverConnection": {
    "server": "mssql.example.com",
    "port": 1433,
    "database": "analytics",
    "user": "publisher",
    "password": "…",
    "encrypt": true,
    "trustServerCertificate": false
  }
}
```

- `encrypt` is on when omitted, as the driver defaults it; a server that requires encryption refuses
  a connection with it off.
- `trustServerCertificate` accepts a certificate the client cannot verify, such as a self-signed one
  on a local container. Leave it off for a server you do not control: a certificate that does not
  verify then fails the connection, as a config fault rather than an unreachable server. It is not
  a retryable 502; a route answers as for any unclassified driver failure, the server log names the
  certificate, and `POST /connections/test` returns the driver's message, which names it.
- `hostNameInCertificate` is the name the certificate is issued to when it is not `server` (a server
  reached by IP address). `instanceName` locates a named instance through SQL Browser (UDP 1434);
  `port` is then not used. Either one left empty is read as not set.
- `port`, when given, must be an integer from 1 to 65535; anything else fails the config at load,
  naming the value.

`authentication` picks how the connection signs in: `sql` (the default) is the SQL Server login
above, and `azure-service-principal` signs in as a Microsoft Entra application, which Azure SQL and a
Microsoft Fabric warehouse or lakehouse SQL analytics endpoint require. No other kind is accepted: the
connector's `azure-default` and `azure-msi` would sign in as the Publisher host's own identity.

```json
{
  "name": "fabric_lakehouse",
  "type": "sqlserver",
  "sqlserverConnection": {
    "server": "<id>.datawarehouse.fabric.microsoft.com",
    "port": 1433,
    "database": "sales_lakehouse",
    "authentication": "azure-service-principal",
    "tenantId": "<directory (tenant) ID>",
    "clientId": "<application (client) ID>",
    "clientSecret": "…"
  }
}
```

The application needs at least Viewer on the Fabric workspace. `clientSecret` is secret like
`password`: never returned on a read, kept when an update leaves it out, and dropped when an update
switches the connection to a SQL login (as `password` is when it switches to a service principal). A
secret Entra refuses answers 424 like a wrong password.

A database holds schemas, `dbo` by default, and a table is addressed `schema.table`:
`warehouse_mssql.table('dbo.orders')`. The schema browser lists the schemas that own a table or a
view.

Every session Publisher opens on a SQL Server database comes from the connection's own pools, as for
Postgres ([sizing database sessions](#sizing-database-sessions)): a `query` pool
(`queryPoolSize`, default 4), a `build` pool (`buildPoolSize`, default 2), and a catalog connection
on the same login whose `query` pool carries its schema and catalog reads and its connection tests.
This replaces the driver's own pool of up to 4 per connection.

- **Size it against the instance.** SQL Server's `user connections` limit is the instance's, not a
  database's: sum every connection's pools (query + build + catalog query) over every Publisher
  process that reaches the instance, and leave headroom for its other clients. Azure SQL's session
  limits are per database or per elastic pool instead.
- **Reuse.** A session is reused and reset between callers with `sp_reset_connection`, which rolls
  back an open transaction and drops temporary tables and session settings, `SESSION_CONTEXT` and
  `CONTEXT_INFO` included, so nothing a statement sets reaches the next caller and no session is
  closed for it (a Postgres session that set a custom setting is). A session whose reset fails (one
  left inside `EXECUTE AS`, say) is closed, and the next caller gets a fresh one.
- **Lane settings.** A lent session carries a statement timeout (`sessions.queryStatementTimeoutMs`
  for a query, or its request's own `timeoutMs`; `sessions.metadataStatementTimeoutMs` for a catalog
  read; `sessions.buildStatementTimeoutMs` for an extract's read). A connection's own
  `requestTimeoutMs` (or its connection string's `Request Timeout`) wins when it is lower; a
  connection that sets none is not held to the connector's 10 min default, so a query runs to the
  `timeoutMs` it asked for, up to `query.maxTimeoutMs`. SQL Server has no server-side statement
  timeout, so Publisher times the whole statement on the wall clock, while its rows stream and while
  its reader is paused: at the deadline it fails with `ETIMEOUT`, an attention cancels it on the
  server, and the session is closed. A query that ends this way answers 504, as a timeout, like
  Postgres's statement timeout. A catalog read, on the catalog connection, also gets `SET
  LOCK_TIMEOUT 5000`. The pool and path go in `CONTEXT_INFO` (`malloy-publisher/query/query`, or
  `malloy-publisher/catalog/schema` for a catalog read), set again after the
  connection's `setupSQL` on every batch, since the program name (`APP_NAME()`, `program_name`) is
  fixed at login: it is `malloy-publisher` unless the connection sets an `applicationName`.
- **Cancel.** A cancelled statement's session is closed, not reused.
- **`pooler`** means nothing for SQL Server: `pooler: "transaction"` is ignored, with a warning, and
  sessions are reused and lent with their lane's settings as above.
- **From load.** A configured SQL Server connection joins the broker before its first statement,
  as a Postgres one does: `GET /api/v0/status` lists it under `connections`, with its environment.
  No session opens until a statement asks for one.
- **No federated builds.** DuckDB does not attach SQL Server, so a SQL Server connection holds no
  attach: an extract reads it from its `build` pool, one session per read.

A login the server refuses answers as rejected credentials (424, `CONNECTION_AUTH_FAILED`), and a
server that cannot be reached as unreachable (502, `CONNECTION_FAILED`). Two limits:

- The driver reports every login refusal the same way and drops the server's error number, so most
  refusals answer 424. Two kinds are read from the number the server sent instead. A refusal for
  lack of room (17809, or Azure SQL's 10928, 10929 or 10936) opens the database's breaker, and a
  statement that cannot get a session then answers `503 CONNECTION_POOL_EXHAUSTED` with a
  `Retry-After`, the one to back off on. An Azure SQL database being moved, throttled or not
  available (40197, 40501, 40613; a paused or resuming serverless database among them) answers as
  unreachable (502, `CONNECTION_FAILED`), never as rejected credentials. The driver retries those
  logins itself first, three times half a second apart. SQL Server 2022 answers 17809 by closing the
  socket during the login, so the breaker also opens when a connection that has logged in before is
  hung up on during a later login; a failover does that too, and the breaker's cool-down then holds
  logins back for 5 s.
- On the single-table lookup (`…/schemas/{schema}/tables/{table}`) the driver returns its failure as
  text with the code dropped. An unreachable server is still recognized from the text and answers
  502, and a table that does not exist answers 404, but a refused login answers as a plain driver
  error rather than 424, as it does for Postgres there.

The dialect is **experimental** upstream. Publisher accepts it on the author's behalf, so a model
needs no `##! experimental.dialect.sqlserver` pragma. The connection is **read-only**: a database
`#(materialize)` on a SQL Server source is refused at load with reason `connection_cannot_hold_table` and the
source serves live. The connector's README lists what the dialect does not translate yet (`nest:`,
a boolean used as a condition, `all()`/`exclude()`, regular expressions before SQL Server 2025).

## Databricks behind a private certificate authority (`type: "databricks"`)

Publisher checks the certificate of every server a Databricks connection reaches: the workspace, the
sign-in endpoint and the storage that result files download from. Only `NODE_TLS_REJECT_UNAUTHORIZED=0`
under Bun changes that, for statements (below). If your network re-signs TLS, or
the workspace is reached through a name with a private certificate, start Publisher with
`NODE_EXTRA_CA_CERTS` naming a PEM file that holds that authority's certificate; Node and Bun both
add it to the authorities they already trust. Without it the connection fails, and
`POST /connections/test` returns the driver's message, such as `unable to verify the first
certificate`.

Do not use `NODE_TLS_REJECT_UNAUTHORIZED=0` in place of it. Under Node it changes nothing here. Under
Bun (the Docker image, a clone) it turns the check off for statements only. Sign-in and result files
are checked all the same, so where those servers present the private certificate too, a connection
that signs in with OAuth fails, and so does a result large enough to come in files.

The Docker image already sets `NODE_EXTRA_CA_CERTS` to its Amazon RDS bundle
(`/etc/ssl/certs/rds-global-bundle.pem`), and the variable names one file. If you also connect to RDS,
point it at a file holding both.

## BigQuery default project

`defaultProjectId` is the project of a table name that does not give one, such as
`bigquery.table('dataset.table')`. Set it also where the credential would give the project. A
published version is refused when a table name leads to another project than it was published with,
and the server can tell that only from the settings
([inputs.md](inputs.md#when-a-connection-no-longer-fits-a-version)).

## BigQuery service-account impersonation

A BigQuery connection can run as a dedicated service account without holding any key
material, by naming the account to impersonate:

```json
{
  "name": "bigquery",
  "type": "bigquery",
  "bigqueryConnection": {
    "defaultProjectId": "tenant-project",
    "billingProjectId": "tenant-project",
    "impersonateServiceAccount": "sa-viewer@tenant-project.iam.gserviceaccount.com"
  }
}
```

Every BigQuery call the connection makes — query execution **and** schema discovery
(`/schemas`, `/tables`, `search_database_schema`) — then runs as that account, using
short-lived tokens minted through the IAM Service Account Credentials API. Publisher's own
credential (ambient ADC) is only the token minter, so in a multi-environment deployment each
environment can be pinned to an identity that can read only its own data: cross-environment
access fails at the IAM layer regardless of what the compiled query asks for, per-environment
access is revocable with a single IAM binding, and BigQuery Cloud Audit Logs record both
identities (`serviceAccountDelegationInfo`).

Operator prerequisites:

- `iamcredentials.googleapis.com` enabled in the project Publisher's credential belongs to.
- Publisher's credential granted `roles/iam.serviceAccountTokenCreator` **on each target
  service account** (a resource-level grant — no project-wide role needed).
- The target account holds the data-access roles (e.g. `roles/bigquery.dataViewer` plus
  `roles/bigquery.jobUser` in its project).

Constraints:

- Mutually exclusive with `serviceAccountKeyJson` — an auth client replaces the credential
  entirely, so a key alongside it would be silently ignored; Publisher rejects the
  combination at config load.
- `billingProjectId` is required: with an impersonated credential the SDK resolves the
  project through that credential, so the project that runs (and is billed for) jobs must be
  named explicitly.
- Not supported on DuckDB `attachedDatabases` entries or on federated materialization builds
  that read a BigQuery source through DuckDB — DuckDB's `BIGQUERY` secret authenticates with
  a service account key, not a token. Both cases are rejected with an explicit error.
- If you also set the connection-level `fingerprint`, make it vary with the impersonated
  identity: the fingerprint replaces the derived connection digest verbatim. A stored table's
  address does not read the fingerprint; its connection's stored identity incorporates the
  impersonation reference, so two environments with different identities never share
  persisted-table ids.

## BigQuery table and column descriptions (`dbmeta`)

Set `dbmeta` to copy BigQuery table and column descriptions onto the schema Malloy reads:

```json
{
  "name": "bigquery",
  "type": "bigquery",
  "bigqueryConnection": {
    "defaultProjectId": "my-project",
    "dbmeta": true
  }
}
```

Malloy annotates each described table and column with `#(dbmeta) description="..."`.
`description=` is the only key the route reads, so a `#(dbmeta)` written in a model with any other
key fails the load as `dbmeta-unknown-key`.
In `get_context`, a source, join or field with no `#(doc)` or `#"` doc string of its own takes its
table's or column's description, marked `docs_source` or `description_source` `"dbmeta"` in the
response. That text is doc text like any other: it is embedded when an embedding provider is
configured and sent to the LLM when one is (see [configuration.md](configuration.md)).
A join to a source locked with `#(authorize) false` carries no doc from that source.
Off unless set; it never changes query results.

## Per-package DuckDB sandboxes

Each loaded package automatically gets its own DuckDB connection named `duckdb`. These per-package sandboxes are how the bundled examples (`storefront`, `governed-analytics`, `html-data-app`) query the data files in each package without needing any user-defined connection. DuckDB reads Parquet, CSV, and Excel files in place, so `duckdb.table('data/customers.parquet')`, `duckdb.table('data/regions.csv')`, and `duckdb.table('data/budget.xlsx')` all work with no conversion step (`storefront` uses the first two). To select a sheet or pass other `read_xlsx` options, use a SQL source instead: `duckdb.sql("SELECT * FROM read_xlsx('data/budget.xlsx', sheet = 'Q2')")`.

You do not have to declare these sandboxes; they're created on package load. For the rest of the
package format, see [packages.md](packages.md).

## Environment-level DuckDB connections

You can also declare a top-level DuckDB connection at the environment level. Publisher owns the low-level DuckDB settings: the database file, working directory, filesystem and network policy, extension loading, temp directories, and resource limits. A connection declares only what the DuckDB instance should read, in one or both of two ways:

- **`attachedDatabases`** declares foreign databases (BigQuery, Snowflake, Postgres, GCS, S3, Azure) for the DuckDB instance to `ATTACH`, so queries can reference them. Publisher writes the `ATTACH` and the secrets for you.
- **`setupSQL`** is a script of DuckDB statements that runs when the connection is set up, for anything `attachedDatabases` does not cover, such as a DuckLake catalog kept in a local file. It is off by default; see below.

An env-level DuckDB connection must declare at least one of the two. If you need neither, you don't need an env-level DuckDB connection at all: each loaded package already gets a per-package `duckdb` sandbox automatically (see above), which covers the plain in-memory use case.

### `setupSQL`

`setupSQL` runs arbitrary DuckDB statements on the server, which can write files on the host and install and load extensions, so a deployment has to turn it on. Set `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL=true` ([configuration.md](configuration.md)) to accept it. Unset, a connection carrying `setupSQL` is refused at config load, on create and update, and by the connection test. Under `PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY=local-only` it is refused either way.

```json
{
  "name": "orca",
  "type": "duckdb",
  "duckdbConnection": {
    "setupSQL": "ATTACH 'ducklake:/srv/lake/orca.ducklake' AS lake (READ_ONLY);\nUSE lake.marts;"
  }
}
```

The script runs whenever the connection is opened, and again after it has been idle, so keep every statement safe to run more than once. A few things trip people up:

- **Put each statement on its own line.** The script is split into statements at a `;` followed by a newline.
- **Use absolute paths.** A relative path resolves against the directory the server was started from, not the environment directory. A read-write `ATTACH` of a path that does not exist there does not fail: DuckDB creates a new, empty database, and queries then run against no tables. Attach with `READ_ONLY` where you can, so a wrong path fails instead.
- **Don't name an attachment after the connection.** The connection's own database already has its name, so `ATTACH … AS orca` on a connection named `orca` fails with `database with name "orca" already exists`.
- **A `SET disabled_optimizers` adds to Publisher's list.** A connection runs without DuckDB 2.0's `type_pushdown` optimizer (except a MotherDuck connection that refuses the option, which the server log names once), with which a cast of a CSV column reads the file's text, not the column's value. A script that sets or resets the option keeps `type_pushdown` off.
- **Three settings keep SQL as it was in DuckDB 1.5, and a `SET` of yours wins.** A connection opens with `regex_match_operator_semantics='full'` (`~` matches the whole text), `error_on_division_by_zero=false` (`//`, `%`, `mod()` and `divide()` by zero answer null) and `lambda_syntax='ENABLE_SINGLE_ARROW'` (`x -> x + 1` is a lambda). They hold in the script too. Publisher warns of these forms in a package's SQL and not in the script, so search it yourself. A script that sets one changes it for its connection, and a `RESET` goes back to Publisher's value. DuckDB marks all three as deprecated, and a later release of Publisher drops them: see [what to write instead](packages.md#duckdb-sql-that-a-later-release-reads-otherwise). A MotherDuck connection that refuses one opens without it, and the server log says so once. A division by zero, or a lambda with `->`, then fails the query. Without the first, the connection refuses SQL that uses `~`, `!~` or `NOT ~`, the script and the SQL in `query('…')` included, because they would match any part of the text; `query()` then takes only one plain string. Publisher does not see what a view or a macro stored in the database holds, nor SQL that a function of MotherDuck's own runs: there `~` matches any part of the text with no error, so write `regexp_full_match(text, pattern)` in it.
- **The script is withheld from API responses**, as credentials are, since it may hold them. Reads list it in `withheldFields` as `duckdbConnection.setupSQL`. An update that leaves it out keeps the stored script; to remove it, send `"setupSQL": ""`. See [Credentials in API responses](#credentials-in-api-responses).
- **Editing the script does not move a stored table's address.** The script may hold credentials, so it is not part of the connection's digest, which every stored table's address hashes. This holds for a Databricks connection's `setupSQL` too. After an edit that changes the data the connection reads (a different `ATTACH`, a secret, a search path), run a full build, so no table built from the old data keeps serving. The same holds for a MotherDuck token that belongs to another account, and for a DuckLake catalog `connectionString` that names no database and changes host. See [materialization.md](materialization.md#what-moves-an-address).

## DuckLake connections (`type: "ducklake"`)

A `ducklake` connection attaches a [DuckLake](https://ducklake.select) lakehouse — a Postgres catalog plus an object-storage (S3/GCS) data path. Publisher attaches it lazily (on first use, never on the startup path), guarantees a derived catalog-format compatibility range, and can run fully offline. See **[ducklake.md](ducklake.md)** for the connection shape, the compatibility contract, and the DuckDB extension-provisioning / air-gapped story.

The same shape also describes a storage **destination** — where an extract's copy is built and served from — but a destination is **not** a connection and is declared in its own list. See [Storage destinations](#storage-destinations) below and [extracts.md](extracts.md).

A `ducklake` connection pairs a **catalog** — a metadata database, typically Postgres — with **storage** — a `bucketUrl` for the Parquet data (an `s3://`/`gs://` URL, or an Azure `abfss://<container>@<account>.dfs.core.windows.net/` URL, in the cloud, or a local directory for dev):

```json
{
  "name": "lake",
  "type": "ducklake",
  "ducklakeConnection": {
    "catalog": {
      "postgresConnection": {
        "host": "…",
        "port": 5432,
        "databaseName": "ducklake_catalog",
        "userName": "…",
        "password": "…"
      }
    },
    "storage": { "bucketUrl": "/path/or/s3://bucket/prefix" }
  }
}
```

Materialized data always lands as **Parquet** in the storage bucket (Publisher disables DuckLake small-table inlining on the write path, so it never accumulates in the catalog database).

The storage credential reaches only the catalog's data path. Publisher scopes the DuckDB secret it creates to `bucketUrl` (or, when the config leaves it out, to the path the catalog recorded), and on S3 turns off DuckDB's fallback to the host's `AWS_*` keys, so a read of any other object through this connection is unsigned. DuckDB's Azure extension has no such fallback: an Azure read no secret covers is unsigned, whatever `AZURE_*` variables the host sets. See [What the storage credential reaches](ducklake.md#what-the-storage-credential-reaches).

## Syncs (`syncs`)

A sync is a [dlt](https://dlthub.com) source with its settings and credentials, held by the environment: `syncs` is a sibling of `connections` and `storageDestinations`, keyed by `(environment, name)`. No connection holds one, and deleting a connection leaves the syncs. A sync is a record of its own, not part of any connection's configuration, and its name is the lake schema its streams land in. Nothing runs a sync, and a later release removes `syncs`: an ingest will be declared in the model instead ([ingest](ingest-design.md#appendix-m-removing-syncs)).

```json
{
  "name": "shop_env",
  "connections": [{ "name": "lake", "type": "ducklake", "managed": true, "ducklakeConnection": { "…": "…" } }],
  "syncs": [
    {
      "name": "orders",
      "source": "builtin:url",
      "package": "shop",
      "settings": { "format": "csv" },
      "secrets": { "url": "${ORDERS_CSV_URL}" }
    }
  ]
}
```

- `name` is lowercase letters, digits and underscores, starting with a letter, at most 63 characters, and not `main`, `memory`, `system`, `temp`, `information_schema`, `pg_catalog`, `materialized` or `staging`.
- `source` is `builtin:<name>`, a source the dlt child ships (`url` or `rest_api`; the name rule is `[a-z][a-z0-9_]*`). Anything else is refused with a 400 whose message names `source`: a path, `..`, an absolute path and a file source (`<name>.py:<function>`) included. A write may change `source`, and the stored sync takes the new one with none of its stored secrets, since a credential was given for the source it was given to: the entry sends the ones the new source needs.
- `package` is the package that owns the sync, a package name, required on a new sync (a 400 without, or with an empty one; a config file that omits it fails to load). It is not a secret and a read returns it. Nothing reads it.
- `settings` is an object of non-secret settings, returned on a read as written. A key that names a credential (`password`, `token`, `api_key`, …) is refused whatever it holds; so is a string, of any length, under a key that contains one or anywhere below one, in an object or a list (`stripe_api_key`, `db_password`, `dbpassword`, `api_tokens: ["…"]`), while a number or flag there (`bypass_cache: true`) is allowed. A short list of harmless compounds (`token_type`, `max_tokens`, `tokenizer`, `sasl_mechanism`, `cookie_domain`, `cookie_path`, `compass_mode`, `bypass_cache`, `bypass_ssl`, `passenger_type`, `cookie_name`, `token_location`, `api_key_location`, `api_key_in`, `credential_type`, `authorization_type`, `private_key_format` and `sasl_mechanisms`, in any spelling that normalises the same) is allowed with any value; the list is `HARMLESS_KEYS` in `packages/server/src/service/syncs/sync_service.ts`. `token_url` and `access_token_url` are allowed when they hold an http(s) URL. An object hint in a dlt `columns` map keyed by a column name that contains a secret's name (`password_hash: {"data_type": "text"}`) is allowed; a column named as a secret (`password`), or a string directly under a column name, is refused. A string that a redaction pass would mask (a token, a `password=…`, an `Authorization` value: any `Bearer …`, or a token-shaped `Basic …`, `Digest …` or `Token …`), a `value`, `header_value` or `val` beside a `name`, `key`, `header`, `header_name` or `param` that contains a secret's name, in any case (`{"name": "X-Api-Key", "value": …}`), the second of a pair whose first item contains a secret's name (`["X-Api-Key", …]`) when the pair is a list item or its name is hyphenated, or, under a key ending in `header` or `headers`, when its name is a credential's exact name (`Authorization`), and a URL with a query string, userinfo or fragment (`https://user:pw@host/…`, `user:pw@host`, `…?token=…`, `…#access_token=…`; a drive-letter path such as `C:/exports/x@1.csv` is not one) are refused too. Each is a 400 naming the key and pointing to `secrets`. The check is best-effort: redaction knows the shapes it knows and not a provider's own token prefix such as `sk_live_` or `ghp_`, so a credential belongs in `secrets` whatever the key.
- `secrets` is an object of credentials under the keys the source reads, whatever they are called but `__proto__`, `constructor` and `prototype` (a 400: a secret under one could not be stored). A value is at least 8 characters (use the source's API token or a longer secret) and at most 128 KiB less 64 bytes, the values total at most 1 MiB once merged with the stored ones, and none holds a NUL byte: a dlt child gets each one as an environment variable, and an event field that holds one is refused, which a shorter value would make impossible to tell from the data it guards. They are stored in the store's `secrets` table, named by the sync's `secret_ref`, and never in the sync's own row. They are write-only like a connection's credentials: no read returns them, `withheldFields` lists them (`secrets.account_sid`), and no log line or error message carries them.
- A sync has no `configEtag`: an entry that carries one is refused with a 400 naming it as a field a sync does not define. A serving push carries no secrets, so a host has no credential to see converge.

Secrets merge as a connection's credentials do ([how an update treats a credential it cannot read](#credentials-in-api-responses)): an entry that leaves `secrets` out (or sends `{}`) keeps them, one that sends a key replaces that key, an empty key is cleared, `secrets: null` clears them all, and a read sent back keeps them. An entry that changes `source` is the exception: it starts with no stored secrets. Removing a sync is accepted: it deletes the sync's stored secrets and leaves the tables it landed. The posture is a connection's: write access to a sync is as good as read access to its secrets, so a deployment that gates reads and writes separately should gate sync writes as tightly as it gates credential reads (the last paragraph of that section).

A sync reaches Publisher in `syncs` of the environment in `publisher.config.json`, or in `syncs` of an environment `POST` or `PATCH`. A `syncs` list the config file declares replaces the environment's syncs when the environment is first created from the file (a first boot, or `--init`) and at a reload alike, as a push's does: a sync it leaves out is removed with its secrets. A restart that finds the environment in the store keeps its stored syncs, as it keeps its connections and storage destinations, so a file edited to `syncs: []` takes effect at a reload. A file that declares none leaves the stored syncs as they are. A push to a running environment writes its `syncs`, `connections`, `storageDestinations` and `readme` in one transaction: if the store cannot save it, the request answers a `ConnectionSaveError` and none of it changed, and repeating the request converges. A connection or storage destination entry that carries `syncs` is refused with a 400. In a push, a `syncs` list replaces the environment's syncs; an entry merges into its stored sync by `name`, as a connection entry does: a `source` or `settings` it leaves out is kept, an entry that is exactly `{name}` keeps the sync whole, `settings: null` clears them, a new sync needs a `source` and a `package` (400 without), an entry that leaves out `secrets` keeps them, a key sent replaces that secret, a key sent as an empty string or `null` removes it, and `secrets: null` removes them all. Leaving `syncs` out keeps the syncs as they are. The environment's own `GET`, `POST` and `PATCH` show each sync without its `secrets`; `/status` and the environment list omit syncs.

**The sync's schema.** A [managed](ducklake.md) DuckLake connection reads a sync's streams from the schema the sync is named for, which the connection lists in `readableSchemas`. When a storage destination writes the same catalog, Publisher creates that schema if it is missing, as the environment loads and when a push adds the sync, before the managed connection attaches. It never alters a schema that exists. A schema that cannot be created is logged, and Publisher tries again on the next load or the next push that carries `syncs`, `connections` or `storageDestinations`.

## Storage destinations

An [extract](extracts.md)'s copy is built into, and served from, a
**storage destination** over its target catalog. A retired `storage=` declaration names a destination
too, and [fails the load](extracts.md#retired-storage-declarations), naming the `#(extract)` to write. Destinations are declared in
`storageDestinations`, a sibling of `connections`:

```jsonc
{
  "name": "examples",
  "packages": [ /* … */ ],
  "connections": [ /* the warehouses your models query */ ],
  "storageDestinations": [
    {
      "name": "lake",
      "type": "ducklake",
      "ducklakeConnection": {
        "catalog": { "postgresConnection": { /* … */ } },
        "storage": { "bucketUrl": "/path/or/s3://bucket/prefix" }
      }
    }
  ]
}
```

The entry has the same shape as a `ducklake` connection. What differs is which
list it lives in, and that difference is the point:

- **A destination is not resolvable from a model.** `connection.table(...)` /
  `connection.sql(...)`, a notebook cell, and query text all resolve against
  `connections`, so a model naming a destination does not compile — the name is
  not in scope. Only an extract's build and its readers resolve destinations.
- **A destination has no endpoint.** It is absent from
  `GET /connections` and `GET /connections/{name}` (404, exactly as for a name
  that does not exist), and the connection SQL endpoints cannot address it.
  The status endpoint reports each destination's `name` and `type` so an operator
  can confirm what a server picked up; the config itself is never returned.
- **Names are independent.** A connection and a destination may share a name and
  mean two different warehouses; neither shadows the other. Only `duckdb` is
  refused, since the per-package sandbox claims that name.
- **`type` is restricted to `ducklake`.** Every type admitted here is another way
  to define a warehouse that no connection endpoint audits.

Destinations persist in `publisher.db` like connections do, so one registered
over the API survives a restart. `storageDestinations` in the config file
seeds an environment that has none stored.

The two sources are read with different strictness, because one of them can be
told it is wrong. A `POST` or `PATCH` carrying `storageDestinations` replaces the
whole list, so a value that is not a list of usable destinations is refused with
HTTP 400 naming every defect, and none of it is applied — otherwise an entry the
server could not read would be silently un-registered by a write the caller was
told succeeded. On a `PATCH`, send an empty list to clear the destinations, and
omit the field to leave them untouched. In the config file, or in rows restored at boot, an
unusable entry is instead dropped with a warning: nothing can be asked to fix it
there, and one bad entry must not take an environment offline.

**A destination in use is not moved.** A `POST` or `PATCH` that would move a destination while a
published version reads its tables there answers 409 `DESTINATION_IN_USE`, with those versions in
`affectedVersions`, and any whose tables could not be looked up. That destination stays as it was, and the rest of the request is applied.
A move is a new `storage.bucketUrl`, S3 endpoint, Azure account, catalog database, `metadataSchema`
(unset is `public`) or `destinationSchema` and, where no `storage.bucketUrl` is set, a new host or port of the catalog's
server. A new password, role or SSL setting is not a move. Archive those versions first, or add the new
place as a destination of its own. Removing a destination is not refused. Neither is an edit of the
config file, which is read when the server starts.

### A managed connection writes with its destination's credentials

A stored source (`#(materialize)`, a rollup) on a `managed` DuckLake
connection is built inside that connection's catalog, where the connection reads it:
a bare `name=` in the catalog's `main`, a qualified one in `main` or a
`readableSchemas` schema. Publisher builds into `main` when asked, but a host may
refuse `main` as a build target and keep built tables in a schema of its own,
leaving `main` to users' own tables. The connection's serve attach is read-only, so its build,
the ownership mark that follows it and a drop of its tables run on a session of
their own that holds the catalog read-write. That session attaches with the
**catalog and storage credentials of the storage destination over the same
catalog** (matched as an extract's destination is: the catalog database's host,
port and `databaseName`, the `metadataSchema`, and the data path when both state
one). So a host can give the connection a catalog role that only reads, for
serving, and keep the writing role on the destination.

- Only the credentials are the destination's: its `postgresConnection` and its
  `storage` keys. Where the table lands is decided by the connection, never by the
  destination's `destinationSchema`. The data path is the connection's too: its
  `bucketUrl` when it states one, else the path the catalog recorded, never the
  destination's, so the files land where the catalog's own cleanup looks. A
  failed build's recorded reason is redacted against the destination's secrets
  as well as the connection's.
- With **no** destination over the catalog, the connection's own credentials are
  used, as in 0.19.0. A read-only role then fails the build (`permission denied
  for table ducklake_snapshot`), and the source answers live.
- With **more than one** destination over the catalog, Publisher picks the one that
  also states the connection's data path when exactly one does; it never picks by
  name. Otherwise that source alone is refused at build time: its
  `SourceFailure` carries `refused: true` and `refusalReason:
  managed_build_destination_ambiguous`, its message names the destinations, the
  rest of the run builds, and the source answers live. A drop or ownership mark of
  that connection's tables is refused the same way (HTTP 422,
  `MATERIALIZATION_REFUSED`).

A `storage=` declaration whose destination has no managed DuckLake connection over
its catalog fails the package's load (`extract-destination-unconfigured`). Nothing
falls back to a connection of that name: that would materialize a tenant's data
into a warehouse nobody chose.

## Connection naming rules

A few names are reserved or have special meaning. Picking the wrong name causes a clear error at server startup:

### `duckdb` (reserved)

You cannot define a top-level connection named `duckdb`. The name is claimed by the per-package sandbox described above. Publisher errors at startup:

```
Connection name 'duckdb' is reserved for per-package sandboxes. Choose a different name
for environment-level DuckDB connections (e.g. 'shared_duckdb').
```

Use any other name for an environment-level DuckDB connection.

### Uniqueness within an environment

Connection names must be unique within a single environment. Duplicate names after the first are silently ignored (later definitions don't override earlier ones), so prefer distinct, descriptive names.

## Publisher proxy connections (`type: "publisher"`)

A `publisher` connection does not talk to a warehouse directly. Instead it
**proxies SQL to a remote Publisher dataplane** (e.g. an environment on
Credible, the hosted engine built on Publisher), which runs the query against its own connection and returns the
rows. This is the local-dev authoring loop: run a local Publisher with
`--watch-env` to serve a package's `public/` app with live-reload, while queries
proxy to your real remote connection — no need to replicate warehouse
credentials locally.

It is the same connection type the Malloy CLI and the VS Code extensions use.

> **Disabled by default.** Because a `publisher` connection makes the server
> issue outbound HTTP requests to a configured `connectionUri`, it is a
> server-side request forgery (SSRF) surface in a hosted, multi-tenant
> deployment. The type is therefore **denied unless explicitly enabled**: set
> the environment variable `PUBLISHER_ALLOW_PROXY_CONNECTIONS=true` on the
> server process. Enable it only for trusted local `--watch-env` authoring —
> never in a shared/hosted deployment. With the flag unset, a `publisher`
> connection fails at config load with an actionable error.

To use it from the server, set `PUBLISHER_ALLOW_PROXY_CONNECTIONS=true` and add a
`publisher` connection block to the environment's `connections` in
`publisher.config.json`:

```json
{
  "name": "analytics",
  "type": "publisher",
  "publisherConnection": {
    "connectionUri": "https://org.data.credibledata.com/api/v0/environments/proj/connections/analytics",
    "accessToken": "<jwt>"
  }
}
```

- `connectionUri` (**required**) — the full URI of the remote connection.
- `accessToken` (optional) — Bearer token for the remote dataplane.

The remote dataplane owns authentication, access control, and read-only
enforcement; the proxy itself does not reject writes. A missing `connectionUri`
fails at startup with an actionable error rather than a generic
`Unsupported connection type`.

**Known limitation:** the `accessToken` is user-scoped and short-lived. The
server uses the token as configured and does not refresh it, so a long-running
`--watch-env` session can outlive the token. Token refresh/expiry is owned by the
CLI/extension today; re-issue the token and restart if queries start failing
auth.

## Table collations and stats

Two read-only reads describe a table from its connection's catalog. Neither
returns a row value: every statement behind them reads the catalog, or, on
DuckDB and MotherDuck, one `count(*)`.

```
GET /api/v0/environments/{env}/connections/{conn}/schemas/{schema}/tables/{table}?include=collations
GET /api/v0/environments/{env}/connections/{conn}/schemas/{schema}/tables/{table}/stats
```

Both also answer under `…/packages/{pkg}/connections/{conn}/…` (the
per-package `duckdb` sandbox) and on the legacy
`/api/v0/projects/{p}/connections/{c}/…` path. The `search_database_schema` MCP
tool returns both when given a `tableName`, but never counts rows: on DuckDB and
MotherDuck its stats answer DuckDB's own row estimate as a band from 0 to the
estimate (`unsupported` for a view or a foreign catalog), and the stats route
counts on request. DuckLake's stats never count, so the tool answers them too.

### Collations on the table read

`include=collations` on the table read (`get-table`) adds each column's
`nativeType` and `collation`, and the table's `defaultCollation`, `method` and
`asOf`. Without it the table read is exactly what it was, and no extra catalog
read runs. `include` takes a comma-separated list of parts; `collations` is the
only one, and any other value, or a repeated parameter, is a 400.

```json
{
  "resource": "public.orders",
  "source": "…",
  "columns": [
    { "name": "id", "type": "integer", "nativeType": "integer", "collation": null },
    { "name": "code", "type": "text", "nativeType": "text", "collation": "binary" }
  ],
  "method": "catalog",
  "asOf": "2026-11-28T12:00:00.000Z",
  "defaultCollation": "postgres:db|c|en_US.UTF-8|en_US.UTF-8||||"
}
```

- **`type`** keeps its meaning; **`nativeType`** is always the warehouse's own
  name for the column's type.
- **Collations** are the identities a materialization's column contract
  records: `binary` for byte order, else the engine's (`postgres:…`,
  `bigquery:und:ci`, `duckdb:nocase`). A column that is not a string reads
  `null`. A record's members carry neither field, except on BigQuery (below).
  The columns come from the same read a build's contract is captured from, so
  they answer what a build would record.
- **On a BigQuery table**, every field below a `STRUCT` column, or an array of
  one, is listed too, by dotted path (`hits.page.pagePath`), with its
  `nativeType` and, for a string, its own `collation`. A `STRUCT` carries no
  collation of its own. A field the plain listing leaves out is listed too: a
  name that is not a plain identifier, or a field nested deeper than the
  listing goes. It is typed as Malloy would type it (`sql native` for a type
  Malloy does not know), and it follows its record and the members listed
  under it. It is listed for its collation, and a query may not be able to
  name it by that path.
- **`relationKind`** says what the catalog says the relation is (`table`,
  `view`, `materialized_view`, `foreign_table`, ...). On BigQuery only a
  `table` reports collations; a view, a materialized view or an external table
  (`foreign_table`) answers `collationUnsupported` with its columns typed.
- **`collationRead`**, on BigQuery only, says where the collations were read:
  `information_schema` (the dataset's `INFORMATION_SCHEMA`, which a build
  reads) or `table_metadata` (the table's own metadata, for an account refused
  the dataset's `INFORMATION_SCHEMA`). A `publisher` proxy trusts a host's
  answer only when it says `relationKind: "table"` and
  `collationRead: "information_schema"`.
- **`collationUnsupported`** with a reason replaces `defaultCollation` when
  collations are not reported: the connection has no collation reader
  (Snowflake reports `nativeType` and this), the relation is not one the
  catalog lists (a DuckDB file path, a view), or the read failed, including a
  BigQuery table with a `STRUCT` column, or an array of one, whose fields
  could not be read. The rest of the table read still answers.

The collation read runs after the table itself was read, on the same path, and
is held to what the connection's own reads allow: a `managed` DuckLake
connection reads only its `main` schema, its `readableSchemas` and the schema
each storage destination over its catalog writes into, and a DuckDB
connection only a table or view its catalog lists as its own, never a file or
one of DuckDB's own relations.

### Stats

```json
{
  "status": "answered",
  "resource": "public.orders",
  "method": "catalog",
  "asOf": "2026-11-28T12:00:00.000Z",
  "rowCount": 1200,
  "rowCountBand": { "low": 1000, "high": 1200 },
  "bytes": 98304,
  "lastModified": null
}
```

- **`method`** says how the answer was read: `catalog` (the warehouse's
  catalog or metadata tables), `counted` (a `count(*)`), or `host` (relayed by a
  `publisher` proxy connection from its remote, which read it with its own
  credentials). `sampled` and `history` are reserved.
- **`rowCountBand`** appears only when `rowCount` is an estimate: on Postgres,
  the spread of `reltuples`, that value scaled to the table's current pages, and
  the statistics collector's live-row count; on DuckLake, where the catalog
  leaves deletes unaccounted, `rowCount` (those deletes counted as nothing) down
  to the most they could remove; on DuckDB and MotherDuck where the count is
  declined (`search_database_schema`), DuckDB's `estimated_size`, which no
  delete lowers, down to 0. It is not a confidence interval.
- **`status: "unsupported"`** with a `reason` answers what the connection
  cannot give: another dialect, or a relation with no size of its own (a view,
  an index, an external table). There is no separate capabilities call.

A table is read as the warehouse resolves it: an unquoted name is folded as the
dialect folds it (Postgres lower-cases, Snowflake upper-cases), a quoted one is
kept. It is held to the same scope as the collation read. The route is admitted
like a query, holding a query slot, and runs under the query timeout. On DuckDB
and MotherDuck, whose catalogs keep no exact row count, the answer counts the
table and writes an access record with `decision: "ungated"`, as raw SQL does.

A DuckLake connection never counts the table. It reads its catalog's metadata
tables, so the answer writes no access record; it still holds a query slot, since
it loads the metadata database every reader and writer of the lake shares. Each
read names the table by its id, and on a Postgres catalog runs in Postgres whole,
so only the totals cross. The row count is exact wherever the catalog accounts for every delete: the live data
files' `record_count`, less their live delete files' `delete_count`, plus the
live rows the catalog holds inlined, less its inlined deletes. (DuckLake's own
`ducklake_table_stats.record_count` counts rows written, which no delete
lowers, so it is not used.) A delete file with no `delete_count`, or an
inlined-delete table that does not read, makes it an estimate with a
`rowCountBand`. A catalog that cannot give the rows answers `unsupported`.
`bytes` are the live data and delete files' sizes, and `lastModified` is the
latest snapshot that wrote or retired any of the table's files or inlined rows,
or created it: every row change, and also a compaction or a flush of inlined
rows. After snapshot expiry (`ducklake_expire_snapshots`) it may be null, or
earlier than the true last write: a term whose snapshot is gone is dropped,
never replaced by a later snapshot that may be another table's.

| Connection                   | Collations                                                                                          | Stats                                                                                                                                    |
| ---------------------------- | --------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Postgres                     | `pg_attribute` types and collations; the database default; not for an index or a sequence          | `reltuples` (banded), total relation size, a partitioned table's partitions summed; a table, partitioned table or materialized view only |
| BigQuery                     | the dataset's `INFORMATION_SCHEMA`; the table's default collation; not for a view                   | the dataset's `__TABLES__`: exact rows, bytes, last modified; not for a view or an external table                                        |
| DuckDB, MotherDuck           | `DESCRIBE` and the table's definition; the session's default; a table the catalog lists             | `count(*)` (`method: "counted"`) of a table the catalog lists; declined, `estimated_size` (`method: "catalog"`, banded from 0)           |
| DuckLake                     | as DuckDB                                                                                           | the catalog's metadata tables (`method: "catalog"`): live rows net of deletes, file bytes, last row change; never a count                |
| Snowflake                    | `information_schema.columns` types; `collationUnsupported`                                          | `INFORMATION_SCHEMA.TABLES` `ROW_COUNT`, `BYTES`, `LAST_ALTERED`, for a base table                                                       |
| `publisher` proxy            | the remote's table read with `include=collations`, `method: "host"`                                 | the remote's stats route, `method: "host"`                                                                                               |
| any other                    | `collationUnsupported`                                                                              | `unsupported`                                                                                                                            |

BigQuery reads only the table's own dataset, never a region-wide view, so an
account scoped to that dataset can answer. When the dataset's
`INFORMATION_SCHEMA` or `__TABLES__` is refused too (an account with data
access only), both fall back to the table's `tables.get`, which needs only
`bigquery.tables.get`, and answer with the same identities and
`method: "catalog"`.

A `publisher` proxy reads its remote's `{connectionUri}/schemas/{schema}/tables/{table}?include=collations`
and `…/stats`. The remote's answer, read up to 1 MB, is relayed with its
documented fields only, each of its documented type and strings bounded; a
remote whose table read reports no collations answers `collationUnsupported`,
and one that does not serve the stats route answers `unsupported`.

## Reaching a database through an SSH bastion (`proxy`)

Any TCP database connection (postgres today) can carry an optional `proxy` block to
reach a database that is only routable from inside a private network. The server opens
an SSH connection to the bastion, stands up a local `127.0.0.1` forward, and points the
driver at it — the driver is unchanged. A bastion is for **reachability** into a private
VPC; it is not an IP-restriction mechanism (restrict the database directly for that).

> **Authorization & trust.** A proxy makes the server open an outbound SSH tunnel to a
> tenant-configured bastion, so it is authorized by whoever configures the connection. It
> is **not** behind an env-flag gate, and is deliberately kept separate from the
> `publisher` type's `PUBLISHER_ALLOW_PROXY_CONNECTIONS` (that flag is about
> publisher-to-publisher HTTP proxying, a different decision). **Host-key
> pinning** (below) is required on an SSH tunnel: without it the tunnel is refused
> unless the deployment opts out.

```json
{
  "name": "pg-via-bastion",
  "type": "postgres",
  "postgresConnection": {
    "host": "db.internal.vpc",
    "port": 5432,
    "databaseName": "analytics",
    "userName": "readonly",
    "password": "<secret>"
  },
  "proxy": {
    "type": "ssh",
    "ssh": {
      "host": "bastion.example.com",
      "port": 22,
      "username": "ec2-user",
      "privateKey": "-----BEGIN OPENSSH PRIVATE KEY-----\n…\n-----END OPENSSH PRIVATE KEY-----",
      "hostKey": "bastion.example.com ssh-ed25519 AAAA…"
    }
  }
}
```

- `postgresConnection.host`/`port` — the database address **as reachable from the
  bastion** (the in-VPC host). The connectionString form is not supported with a proxy.
- `proxy.ssh.host`/`port`/`username` — the bastion (jump host). The local forward port is
  chosen automatically; you never specify it.
- `proxy.ssh.privateKey` (+ optional `privateKeyPass`) — the customer generates the
  keypair, authorizes their own public key on the bastion, and provides the private key
  here. Public-key auth only.
- `proxy.ssh.hostKey` — **required** pinned bastion host public key(s), verified on every
  connect (fail-closed on mismatch). Provide one or more OpenSSH `known_hosts` lines (or
  bare base64 blobs), one per line; a load-balanced/HA bastion presents a different key per
  backend, so list every backend's key and any listed key is accepted. Both plain and
  hashed (`|1|…`, from `ssh-keyscan -H`) lines work — only the key blob is compared, never
  the hostname. **When omitted, the tunnel is refused**: an unverified host key means a
  MITM on the publisher→bastion hop cannot be detected, so the connection fails closed
  rather than connecting to whatever key the far end presents. A deployment that accepts
  that risk — typically because the bastion's inbound SSH is allowlisted to our egress —
  opts in with `PUBLISHER_ALLOW_UNVERIFIED_SSH_HOST_KEY=true`, which restores the unpinned
  connect and logs a warning each time. The SSH transport is encrypted either way.

A proxy makes the server open an outbound SSH tunnel to a tenant-configured host, so
connection configuration is the authorization boundary; host-key pinning is the trust
control on the tunnel itself, and is required unless the deployment opts out.

A tunnel that drops is detected, logged and rebuilt on the next query. Queries in flight at the
drop fail with a connection error. A query that was waiting for a free session when the tunnel
dropped waits out its 30 s and then fails with the "no free database session" error, which
blames load; the tunnel-closed warning in the log is the real cause, and a retry gets the
rebuilt tunnel.

### TLS to the database through the tunnel

A proxied connection sets its TLS mode per-connection via `postgresConnection.sslmode`
(a direct connection can set it too - see below). The driver connects to the
local forward endpoint (`127.0.0.1`), not the real database host, so the certificate
**hostname** can't be checked from the tunnel address alone. The supported modes:

- `no-verify` (**default** when a proxy is set) — encrypt without verifying. Chosen as the
  default so a force-SSL target (the common RDS case) isn't rejected for plaintext.
- `verify-ca` — validate the server cert **chain** against the trusted CA bundle
  (`NODE_EXTRA_CA_CERTS`, e.g. the baked Amazon RDS roots) while skipping the hostname
  check. Fails if no CA bundle is available.
- `verify-full` — validate the chain **and** the hostname against the real database host
  (sent as the TLS server name through the tunnel), trusting the runtime's bundled roots
  plus `NODE_EXTRA_CA_CERTS`. No bundle is required when the target's CA is publicly trusted.
- `disable` — no TLS.

An extract's build of a proxied source reaches it through its own tunnel with libpq rather
than the query driver, and every mode above keeps its meaning there: libpq dials the tunnel
endpoint as `hostaddr` while `host` stays the database's own name, so `verify-full` checks the
certificate against the real host through the tunnel, with the same trust set the query path
uses.

### TLS and statement timeout per connection

A direct (non-proxied) Postgres connection, a DuckDB `attachedDatabases` Postgres entry, and a
federated Postgres source accept the same two per-connection settings. A proxied connection also
applies `statementTimeoutMilliseconds`, the same way; its `sslmode` is described above.

- `sslmode` - the same four modes as above, applied against the configured host. When unset,
  the deployment's `PGSSLMODE` applies. When the connection is given as a `connectionString`,
  the string's own `sslmode` applies and the field is ignored, with a warning logged.
  A raw string is read by two parsers: node-pg on the query path and libpq on a DuckDB attach.
  `sslmode=no-verify` (encrypt without verifying; the form Credible's connection docs recommend)
  is accepted on both, since Publisher hands libpq `require` in its place. `require` itself
  means encrypt-only on an attach but full verification on queries, so prefer `no-verify` for
  a server with a private or provider CA.
  The query driver reads only a URI, so a key=value `connectionString` works for
  `attachedDatabases` and a DuckLake catalog but not a direct Postgres connection. On an attach,
  `ssl=true` and `ssl=1` mean encrypt-only, and the node-pg-only `uselibpqcompat` is dropped.
- `statementTimeoutMilliseconds` - the database cancels any statement that runs longer. An
  integer from 1 to 2147483647, Postgres's own limit. When unset, the database's own
  `statement_timeout` applies. The query driver sets it on each session with
  `SET statement_timeout`; a DuckDB attach passes it to libpq as a server option
  (`options='-c statement_timeout=N'`). When a `connectionString` already carries `options`, the
  timeout is merged into them, so its other server settings are kept; a `statement_timeout`
  already in them is replaced by this field, with a warning logged. A connection pooler in
  transaction mode may not carry a session setting from one statement to the next. The timeout
  bounds every statement on the connection, including persisted-source builds: a database
  materialization build and an extract's build run on sessions that carry it, so size it
  for the longest build, not only for interactive queries. It bounds a package load's schema
  reads too, and a schema read it cancels counts as a busy database (below).

When a package load reads a schema while its database has no room (this server's sessions for
the connection are all taken, or the database answers too many connections, out of shared
memory, starting up, shutting down or in recovery, or a statement timeout), or the session is
lost or the connect refused or timed out, the whole package fails to load with a
503, its models on other connections included: `reason` `CONNECTION_POOL_EXHAUSTED` when this server's
sessions for the connection were all taken, `DATABASE_BUSY` otherwise (the load's status is `database_busy`
either way). A package that is already
serving keeps serving the models it compiled before, reported stale, until a reload compiles.
A statement timeout shorter than the schema read never passes, so size it above that read.

Most of these are transient: the database out of sessions (`53300`), shutting down or not yet
accepting them (`57P01`, `57P02`, `57P03`), a session lost (`08003`, `08006`, `ECONNRESET`),
a connect refused or timed out (`08001`, `ECONNREFUSED`, a host such as `localhost` with
several addresses included, `ETIMEDOUT`, `EAI_AGAIN`), no free session in this server's own
pool, a DuckDB instance being replaced, or a lost DuckLake catalog. Work a transient error
stops is tried again in the background, with backoff (2 s, doubling to at most 60 s
apart), for about five minutes from the first failure: long enough for a Postgres restart
or a managed database's failover.

- A package's **first load**: until the window passes it is a load not yet done, listed as
  not serving, with nothing in `loadErrors`.
- A version's **rebind from the store** after its own run commits: the version keeps serving
  its previous binding (its files never change). A rebind before a run rewrites the tables
  several versions share takes the version out of service on any failure instead, so it never
  reads rows another definition built; it loads again, from the store, when next read.
- A **manifest bind**: the package serves as it did (`bind_failed`). That includes a bind whose
  read of the columns of a table it serves from a stored table now fails on a transient error:
  the bind applies nothing, so the tables bound before keep serving rather than answering live,
  and the whole bind is tried again (a new bind of a different manifest, not a retry, starts a window of its own). A
  refusable bind (`PUT …/versions/{version}/manifest`, or a `PATCH` naming a `manifestLocation`)
  answers 503 `MANIFEST_UNAVAILABLE` with `Retry-After` instead, with nothing applied, and is the
  caller's to send again. A table served live now binds as before, answering live until a read
  of it succeeds.
- A configured package's **boot publish** (the first load outside watch mode), from a local
  directory or a remote location (GitHub, `gs://`, `s3://`): until the window passes it is a load
  not yet done. A remote one is published again from the copy boot fetched, so the location is
  not fetched again, and that copy is removed once it publishes or fails for another reason.
- A **refresh** (`?reload=true`, or a publish) that cannot read a table a stored source was
  built from, on a transient error: that stored table keeps serving, and the table is read
  again in the background (and at the next manifest bind or rebind). A read that finds its
  columns changed then stops serving it. A refresh whose read fails for a permanent reason
  stops serving it at once.

Once the window passes, `/status` reports the work under `loadErrors` with `transient: true`,
`attempts` and `lastError`: on its own for a first load (the package is not serving), with
`stale: true` for a rebind or a bind (it still serves). Stored tables kept over an unread
upstream are reported the whole time they are kept, with `stale: true`, `transient: true`,
their `sources` and `lastError`. A wrong host or port reads as transient too, which is why the
retries stop: a lasting entry whose `lastError` is a refused or timed-out connect is most often
the connection's configuration. A refused login (`28xxx`), a database that does not exist
(`3D000`), a full disk (`53100`) and a statement timeout (`57014`) are never transient, and
fail at once.

### Sizing database sessions

Publisher keeps its sessions per Postgres or SQL Server **connection**, by its environment and
name: one connection's traffic never waits on another's, and nothing is shared per database, within
`sessions.total` (64 by default), this server's backstop across every connection: when it is reached
and no connection has an idle session to close, a statement of any connection waits, `pool.cause`
`total`. Each
connection has two pools, `query` (`queryPoolSize`, default 4) and `build` (`buildPoolSize`, default
2), each with a hard size and its own first-in, first-out queue, and a **catalog connection**: a
second set of sessions on the same login (the same credentials, role, `setupSQL`, SSL settings,
pooler and SSH tunnel) whose `query` pool, of the same size, carries the connection's schema,
catalog and collation reads and its connection tests, so catalog reads never wait behind queries or
builds. `sessions.queryPoolSize` and `sessions.buildPoolSize` are the defaults a connection's own
fields replace; `sessions.total` (default 64) caps every session one Publisher process holds. The
design is in [database-sessions.md](database-sessions.md).

A connection test always logs in fresh: it is never lent an idle session of a live connection with
the same login, so it proves the credentials it was given, and its session is closed after the
test. It takes one of its catalog connection's login tokens and no pool slot, so it never waits
behind the connection's queries, builds or catalog reads; with no token left it answers `503
CONNECTION_POOL_EXHAUSTED` at once, `pool.cause` `login_rate`. A draft connection under test gets a
throwaway catalog connection with a bucket of its own. A wrong password or an unreachable host still
answers `200` with `status: "failed"`.

A build's or an extract's DuckDB attach of a Postgres source reserves two slots of that
connection's `build` pool for as long as the build holds it: the attach's session (DuckDB's pool
for the attach is capped at 1) and a slot for the build's own statement, which runs under that
reservation, so a build never waits behind its own attach. At the default `build` pool of 2 one
federated build runs per connection and a second waits; at a pool of 1 a federated build is refused
at once with `sessions-cap-too-small`, naming the connection and `buildPoolSize`. A DuckDB
connection's attached Postgres database holds one session per host it may reach for as long as it
is attached, under the DuckDB connection's own name, held only to `sessions.total`: when the total
has no room within `sessions.waitMs`, the attach is refused at load with `sessions-cap-too-small`,
reported under the DuckDB connection in `/status` and on its environment's packages until it
attaches or the connection is removed. Not counted yet, so count them beside the pools: a
DuckLake catalog kept in Postgres (DuckDB opens at most 2 sessions to it), the admin API's DuckLake
table lock, and each admin catalog read running at once.

- **Pools.** A statement takes a slot of its connection's `query` pool, or of its `build` pool for a
  materialization or extract build; a catalog read takes its catalog connection's `query` pool. No
  pool lends past its size, and no pool borrows from another.
- **Reuse.** A session goes back to its connection after each statement, reset (Postgres: `ROLLBACK`,
  `DISCARD ALL`, the connection's setup again; SQL Server: `sp_reset_connection`, which rolls back
  an open transaction and drops temporary tables and session settings), and closes after 10 s idle
  (`sessions.idleMs`) or 30 min of life (`sessions.maxLifetimeMs`). Idle sessions are never lent to
  another connection, even one with the same login. A Postgres session on which a
  statement set a custom (dotted) setting
  (`set_config(...)`, `SET app.tenant = ...`) is closed instead of reset: Postgres keeps such a
  setting's name past `DISCARD ALL`, so the next caller would read `''` where a fresh session reads
  null. A setting set inside a function the statement calls is not seen. A connection behind a transaction-mode pooler (PgBouncer in
  transaction mode, a cloud proxy) sets `pooler: "transaction"`, which turns reuse and every
  per-session setting off, the connection's own setup (`setupSQL`, its statement timeout) included:
  a session setting would land on whichever backend the pooler hands the statement, then on no one.
  The log says so once for the connection.
- **Logins** go through a token bucket per connection, and another for its catalog connection: 5
  a second, a burst of 5 (`sessions.loginsPerSecond`, `sessions.loginBurst`). A failed login spends
  its token. A connection with `pooler: "transaction"` logs in to its pooler once per statement and
  skips the bucket; its pools and the breaker still apply to it.
- **Edits.** An edit that keeps a connection's session group (only its pool sizes or description
  change) keeps its pools and idle sessions. One that changes it (its login, host, port, database or
  SSL settings, or its `setupSQL`, `pooler` or `buildStatementTimeoutMs`) opens full pools for the
  new configuration at once
  while the old configuration's statements finish, never cancelled: until they do, the connection
  may hold up to twice its pool sizes.
- **Waiting.** A statement that finds no slot waits in its pool's queue, of at most 100
  (`sessions.queueMax`), up to 10 s (`sessions.waitMs`); a package load's, a publish's or a bind's
  catalog read waits until its own deadline instead, and a load or publish that reaches it answers
  `504 PACKAGE_LOAD_TIMEOUT`. Otherwise it fails with `503
  CONNECTION_POOL_EXHAUSTED` and a `Retry-After`, whose body's `pool` names the connection, the
  pool's `class` (`query` or `build`), `catalogConnection: true` for a catalog read, the pool's size
  in force (`cap`), its slots in use and
  statements waiting, the wait and its cause. `pool.cause` is a stable value to act on: `breaker`
  (the database refused this connection a login and no other is tried until the `Retry-After`;
  another server would meet the same database, so answer rather than retry elsewhere), `cap` and
  `queue_full` (the pool is full, or too many statements wait in it), `login_rate` (the login token
  bucket) and `total` (this server's sessions across every connection). The message always starts
  `Connection '<name>' has no free database session`. A statement whose own login to the database
  is still running at the deadline is not short of a session: it fails with `502
  CONNECTION_FAILED`, `Connection '<name>' did not finish logging in to its database within 10 s
  (sessions.waitMs)`, as an unreachable database does (a package load stops with `503
  DATABASE_BUSY`, and a build's failure is retryable). The login carries on, and its session joins
  the pool if it succeeds.
- **Refusals.** When the database refuses a login for lack of connections (Postgres `53300`, a
  role's `CONNECTION LIMIT` included, or a pooler's refusal; SQL Server 17809 for its `user
  connections` limit, and Azure SQL's resource limits 10928, 10929 and 10936), that connection's
  breaker opens (`sessions.breaker`): its two pools drop, in proportion, to the sessions it has open
  less one, at least one, and no other login is tried for it for a cool-down of 5 s. During it, a
  statement that can take a session of its connection that is idle or comes free gets one; one
  that would need a new login fails at once with `503 CONNECTION_POOL_EXHAUSTED` (cause `breaker`),
  its `Retry-After` the cool-down left. The pools climb back by one after each cool-down and with
  each login that succeeds. Another connection to the same database is not lowered: it trips its
  own breaker if it meets the refusal too.
- **Fixed timings and per-session settings.** A login gives up after 30 s from connect to ready (and
  is abandoned after 35 s with its setup); a session's reset or its settings after 10 s, the
  session then destroyed and its slot freed. A lent session gets `statement_timeout` by pool:
  `sessions.queryStatementTimeoutMs` for queries (30 s less than the query's timeout, so the
  database cancels it first, which answers `504` as a timeout: 270 s at the default 300 s; under 60 s,
  half; never under 1 s),
  `sessions.metadataStatementTimeoutMs` (30 s) for catalog reads, `sessions.buildStatementTimeoutMs`
  (60 min) for builds, which a connection's `buildStatementTimeoutMs` replaces, higher or lower (a
  build statement past it is cancelled on the database, its session destroyed, and the build fails
  as a timed-out build does), and a
  connection's own `statementTimeoutMilliseconds` when lower; `lock_timeout` 5 s and read-only on
  the catalog connection only; `idle_in_transaction_session_timeout` 60 s on every session; and an
  `application_name` naming its pool and path (`malloy-publisher/catalog/schema` for a catalog
  read). A session behind a transaction-mode pooler, or a connection test's, is lent none of these:
  its catalog reads run in a read-only transaction of their own with the catalog statement and lock
  timeouts set for it. A pooler's sessions run no setup of the connection's at all; a connection
  test's runs it.
  A SQL Server session's settings differ, as [SQL Server](#sql-server-type-sqlserver) says: its
  login gives up after 15 s, its timeout is a wall-clock deadline Publisher keeps on the whole
  statement, its catalog reads get `SET LOCK_TIMEOUT 5000`, and its pool and path go in
  `CONTEXT_INFO`.

`GET /api/v0/status` reports each connection under `connections` from when its environment loads,
before any statement, one entry per connection as `{ environment, connection, sessions }`, where
`sessions` holds its `query` and `build` pools (`open`, `inUse`, `waiting`, `size`, `sizeEffective`),
its breaker, and its catalog connection's `query` pool and breaker. The `publisher_db_session*`
metrics carry the same numbers, labelled by the connection's own name, `class` (`query` or `build`)
and `catalog` (`true` for the catalog connection).

**Size it against the database.** Sizing is the host's job; Publisher makes no database-wide check.
A database's total follows from its connections, the servers that run them and their pool sizes:

```
for each connection that reaches the database, per server:
    query + build + query (its catalog connection's; it opens no build sessions)
summed over connections and servers, plus build runners, the uncounted sessions above,
connection tests in flight (each a fresh login outside every pool, with no budget of its own:
headroom inside sessions.total), and headroom
    <=  max_connections  (and each role's CONNECTION LIMIT)
```

At the defaults that is 4 + 2 + 4 = 10 per connection per server: 3 connections on 2 servers can
hold 60. During a rollout old and new servers run together, so "servers" is the peak, and an edit
that changes a connection's login may hold twice that connection's sessions until its old
statements finish. When a database runs short, lower the connections' `queryPoolSize` and
`buildPoolSize` (or `sessions.queryPoolSize` and `sessions.buildPoolSize` for every connection), or
run fewer connections to it; statements beyond a pool wait in Publisher instead of being refused by
the database. For a large fleet, put a pooler in front of the database and let it hold the
connections. `sessions.perDatabase`, `postgres.poolMax` and `sessions.statementsPerDatabase`, and a
connection's `sessionLimit`, are retired in 0.27.0: warned about and ignored, nothing translated.

A DuckLake catalog connection given as fields applies `sslmode` (when unset, the deployment
`PGSSLMODE` applies) but not `statementTimeoutMilliseconds`.

#### Effect on persisted sources

A persisted source's identity includes its connection's identity. A connection that carries a
`fingerprint` uses it as that identity, so neither setting affects it. A connection without one
derives its identity from its configuration, and both settings are part of it: setting or
changing `statementTimeoutMilliseconds`, or an `sslmode` that changes the connection string,
gives that connection's persisted sources new identities, and they are built again on the next
build. A connection that sets neither keeps the identity it had before. Together with the build
bound above, this means raising a timeout that cancelled a build also rebuilds every persisted
source on a connection without a `fingerprint`.

## The principal and stored tables

A connection's user, role, impersonated service account or auth client is its principal. The principal a connection runs as is not part of a stored table's identity, so one stored table serves every principal on the connection, built with what its first builder could see. A connection whose principals see different rows (warehouse row-level security, masking policies, authorized views) must not use stored tables, or must be split into one connection per visibility class. See [materialization.md](materialization.md#one-stored-table-serves-every-principal-on-a-connection).

## Credentials in API responses

A connection's credentials are write-only. `password`, `connectionString`, `serviceAccountKeyJson`,
`privateKey`, `privateKeyPass`, `token`, `oauthClientSecret`, `accessToken`, `peakaKey`,
`secretAccessKey`, `sessionToken`, `secret`, `clientSecret`, `sasUrl`, a DuckDB connection's `setupSQL` and a [sync](#syncs-syncs)'s `secrets` are accepted when you create
or update a connection, and no read returns them. The connection, environment and status endpoints
return the non-secret fields only: host, port, database, user, region, an object store's key ID, a
bastion's public host key.

They are omitted rather than masked, so no client can round-trip a placeholder back into stored
config as if it were the real credential.

Each response lists what it withheld. `withheldFields` carries the dotted paths of the credentials
this connection has stored, names only and never a value, for example
`["postgresConnection.connectionString"]`. Without it a client cannot tell a credential that is set
from one that was never configured, which is the difference between an empty box that keeps
something and an empty box that leaves the connection with no credential at all. It is read-only and
ignored on write.

An update therefore does not have to resend a credential it cannot read. A `PATCH` that leaves one
out keeps the stored value, sending the field replaces it, and sending it empty clears it. The same
holds for credentials nested inside a DuckLake catalog or a DuckDB attached database, where entries
are matched by name rather than by position.

In the connection editor the credential boxes are always blank for an existing connection. Leave one
blank to keep the stored value.

Three things follow from this that are worth knowing before you rely on it:

Supplying a credential for one method drops the stored credential of the other, rather than keeping
both. Send a Postgres `password` and a stored `connectionString` is dropped; send a Snowflake
`password` and a stored `privateKey` is dropped, or a `privateKey` and a stored `password` is dropped;
send a Trino `password` and a stored `peakaKey` is dropped; point a DuckLake `storage` at GCS and a
stored S3 secret is dropped; send a Databricks `token` and a stored `oauthClientSecret` is dropped.
Each of those pairs is resolved by which one is present when the connection is opened (`peakaKey`
short-circuits before `password` is read, and the Databricks driver prefers OAuth over a token), so
keeping the old one would silently override the credential you just set.

Only a credential you actually send does this, and only a non-empty one. Editing a host, or saving a
form whose credential boxes you left alone, changes nothing about which method the connection uses.

Renaming a DuckDB attached database needs its credential re-entered. Entries are matched by name, so a
renamed entry has nothing to carry forward and the old secret is not recoverable through the API.

Write access to a connection is as good as read access to its credential. Anyone who can `PATCH` a
connection can point it at a host they control and have the stored credential sent there. Publisher
does not authenticate either operation, so this is not a new boundary on a bare Publisher, but a
deployment that gates reads and writes separately should gate connection writes as tightly as it
gates credential reads.

## Telling which database a table was built in (`targetTag`)

`targetTag` is a host's own name for the database a connection points at. Publisher stores it with
the connection and returns it on reads, and each build of a stored table on the connection copies it
to the table's manifest entry as `builtTargetTag`. A host that points a connection at another
database sends a new `targetTag` with that edit, and can then tell the tables built before it from
the tables built after it.

```jsonc
{
  "name": "warehouse",
  "type": "postgres",
  "targetTag": "orders-eu", // yours; each table built on it records it
  "postgresConnection": { "host": "db.internal", "password": "…" },
}
```

Publisher compares it with nothing. It is no part of a stored table's address or of any digest, so
setting or changing it rebuilds no table and takes none out of serving: what to do about a table
whose `builtTargetTag` is another is the host's to decide. An entry with no `builtTargetTag` says
nothing about its database: the connection had no tag, the table was built before 0.33.0, the entry
is known only from a run's `referenceManifest`, or it is an `#(extract)`'s, whose table is in a
storage destination.

**Send `targetTag` with every update of the connection, as you do `configEtag`.** After an upgrade from
0.32.x, send it again too: 0.32.x keeps a stored tag over any update that leaves it out, so the tag
may name a database that the connection has left.

An update that sends the tag sets it, and an empty one clears it. An update that leaves it out keeps
the stored tag, unless the update moves the addresses of the tables stored on the connection: then
the tag is cleared, since it may name the database before. Examples:

- **Cleared:** another host, port, database, catalog, schema, account, project or bucket. A host or
  port alone counts, though it may be a pooler in front of the same database.
- **Kept:** another password, token, key, user, role or warehouse, on a connection whose settings say
  which database it reads.

Where the settings do not say that, the tag is cleared more often than the database changes. Examples
are a MotherDuck connection, a Postgres host or URI with no database, and a keyword/value string
(`host=… dbname=…`): there a new `sessionLimit`, or a `configEtag` that is new or left out, can clear
the tag, and in a connection string a new password alone.

Publisher cannot see every move, and keeps the tag over one that it does not see. Known ones are a
MotherDuck token of another organization, an edit to `setupSQL` that attaches or selects another
database, a `proxy` that leads to another network, and some edits of a DuckLake catalog's or an
attached database's connection string, where it names no database or several hosts.

## Telling whether a Publisher still holds the config you sent (`configEtag`)

Because credentials are never returned, a system that distributes the same connection to several
Publishers cannot confirm from a read that one of them is still holding the credential it was last
sent. A read distinguishes a Publisher holding *some* password from one holding *none*; it cannot
distinguish one holding *last month's* password from one holding the current one.

`configEtag` closes that. It is an opaque string the writer owns: Publisher stores it with the
connection, returns it on reads, and never derives, validates or interprets it. Compute a tag over
the configuration you are about to send, send the two together, and compare the tag each Publisher
reports against the one you would send now — the same equality-only comparison an HTTP `ETag`
supports. A Publisher reporting a different tag, or none, has not been given that configuration.

```jsonc
{
  "name": "warehouse",
  "type": "postgres",
  "configEtag": "sha256:9f2b…",   // yours; Publisher echoes it back unchanged
  "postgresConnection": { "host": "db.internal", "password": "…" }
}
```

A write that does not carry a `configEtag` **clears** it. The tag describes the configuration the
writer that set it sent, so an update replacing that configuration without supplying a tag has
invalidated it. That also means an edit made outside your distribution system — someone changing the
connection through this API directly — drops the tag and shows up as a difference on your next
comparison, rather than hiding behind a tag that no longer describes what is stored.

Nothing in Publisher reads the value, so its format is entirely yours — a hash, a version string,
anything you can compare for equality.

**Choose it with the read path in mind.** The tag comes back on every read, so a plain digest over a
configuration that includes credentials does not reveal them but does *commit* to them: a reader who
can see the connection's other fields holds a preimage whose only unknown is the secret, and can test
guesses offline. That is fine when only your own control plane can read the connection, and not fine
when a tenant can. Use a keyed digest (HMAC under a secret only the writer holds) if it is readable
more widely, or keep the tag off the surface those readers reach.

Do not reach for `fingerprint` instead. That field identifies the *data* a connection reaches and
deliberately excludes credentials so that rotating one does not re-address the artifacts built
through it; two configurations differing only by password share a fingerprint, which is exactly the
case this field exists to catch. The two answer different questions and neither substitutes for the
other.

What a tag cannot tell you is whether a Publisher is still *behaving* the way the configuration it
echoes describes — an upgrade that changes how a stored config is parsed or defaulted moves the
effective configuration without moving the tag. It reports what was delivered, not what is in
effect.

## Example: mixed connections

```json
{
  "environments": [
    {
      "name": "my-env",
      "packages": [...],
      "connections": [
        {
          "name": "shared_duckdb",
          "type": "duckdb",
          "duckdbConnection": {
            "attachedDatabases": [
              {
                "name": "warehouse_pg",
                "type": "postgres",
                "postgresConnection": {
                  "host": "warehouse.example.com",
                  "port": 5432,
                  "userName": "publisher",
                  "databaseName": "analytics"
                }
              }
            ]
          }
        },
        {
          "name": "warehouse_bq",
          "type": "bigquery",
          "bigqueryConnection": { "defaultProjectId": "my-gcp-project" }
        }
      ]
    }
  ]
}
```

The package's own DuckDB sandbox (`duckdb`) remains available alongside `shared_duckdb` and `warehouse_bq`.

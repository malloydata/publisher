<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# DuckLake connections

> What this is: how Publisher attaches a [DuckLake](https://ducklake.select) catalog, the
> catalog-format compatibility it guarantees, and the DuckDB extension provisioning it relies on —
> including how to run offline / air-gapped. For the connection config file itself, see
> [connections.md](connections.md); for the env vars, see [configuration.md](configuration.md).

A **DuckLake** connection (`type: "ducklake"`) lets Publisher query a DuckLake lakehouse: a
Postgres **catalog** that records table metadata, plus a **data path** in object storage (S3 or GCS)
that holds the Parquet data. Publisher reaches it through DuckDB's `ducklake` extension.

```json
{
  "name": "lakehouse",
  "type": "ducklake",
  "ducklakeConnection": {
    "catalog": {
      "postgresConnection": {
        "host": "catalog.example.com",
        "port": 5432,
        "databaseName": "ducklake_catalog",
        "userName": "publisher",
        "password": "<secret>"
      }
    },
    "storage": {
      "bucketUrl": "s3://my-lakehouse/data",
      "s3Connection": {
        "accessKeyId": "<key>",
        "secretAccessKey": "<secret>"
      }
    }
  }
}
```

- `catalog.postgresConnection` (**required**) — the Postgres catalog database.
- `catalog.metadataSchema` — schema holding this catalog's `ducklake_*` metadata tables, passed to
  `ATTACH` as `METADATA_SCHEMA`. Absent uses DuckLake's default, `public`, whatever the catalog role's
  `search_path` names. See [Several catalogs in one database](#several-catalogs-in-one-database).
- `storage.bucketUrl` — the object-storage data path. Required unless the catalog already exists and
  records one; see [A catalog created elsewhere](#a-catalog-created-elsewhere-served-and-built-into).
- `storage.s3Connection`, `storage.gcsConnection` **or** `storage.azureConnection` — credentials for the
  data path.

On Azure Blob Storage the data path is written `abfss://<container>@<account>.dfs.core.windows.net/<path>`
(an ADLS Gen2, hierarchical-namespace, account) and `storage.azureConnection` names the account and how
requests are signed. No account key, connection string or SAS token is taken:

```jsonc
"storage": {
  "bucketUrl": "abfss://ducklake@mylakehouse.dfs.core.windows.net/data",
  "azureConnection": {
    "provider": "credential_chain",   // the host's identity: an AKS pod's workload identity
    "chain": "workload_identity",     // optional; default env;workload_identity
    "accountName": "mylakehouse"
  }
}
```

`provider: credential_chain` is gated by `allow.azureCredentialChain`, as the S3 chain is by
`allow.s3CredentialChain`. The default chain, `env;workload_identity`, leaves out `managed_identity`:
on a host with no managed identity, DuckDB waits about five minutes for that link to fail, on every read
of the catalog's files, and an interrupt does not end the wait. Name it in `chain` only where the host has
one. `provider: service_principal` signs as the Microsoft Entra application its
`tenantId`, `clientId` and `clientSecret` name. The identity needs **Storage Blob Data Contributor** on the
container to build, and **Storage Blob Data Reader** to serve.

In the Docker image, a local-path `bucketUrl` must be writable by uid 1000, the user the server runs
as. The image prepares `/publisher/ducklake_data` for it: a new named volume mounted there is seeded
writable, so point `bucketUrl` under that path. A named volume mounted anywhere else starts
root-owned, and the build fails with `No such file or directory` rather than a permission error.
[`packages/server/README.docker.md`](../packages/server/README.docker.md#the-server-runs-as-a-non-root-user)
gives three ways to prepare such a path.

## What the storage credential reaches

The storage credential is installed as a DuckDB secret scoped to the catalog's data path: the configured
`storage.bucketUrl`, or, when the config leaves it out, the path the catalog recorded at its creation, read
from the catalog once it is attached (the attach itself reaches the catalog database and no data file). A
read of any other object, through the catalog or through raw SQL on the connection, is unsigned and fails
(HTTP 403 from the bucket). On S3, DuckDB's fallback to a key seeded from the host's `AWS_*` environment is
turned off on the connection's DuckDB instance, so such a read is never signed by the host's key either.
Two consequences for models:

- A model that read an object outside the data path with the DuckLake connection's credential, such as
  `lake.table('s3://bucket/raw/x.parquet')`, now fails. Put the object under the data path, or read it
  through a `duckdb` connection whose `attachedDatabases` entry holds a credential for it; those secrets
  are not scoped.
- A `managed: true` connection attached read-only is scoped narrower, to the recorded paths of its `main`
  schema, of the schemas its `ducklakeConnection.readableSchemas` lists (bare lowercase names; `main`
  is always readable), and of the schema each storage destination of its environment over the same
  catalog writes into (its `destinationSchema`, which holds Publisher's stored tables and extracts,
  hidden from no reader): its storage secret, or on a local data path its file allowlist. Its SQL,
  table routes and listings reach the same schemas, read-only. A listed schema
  the catalog does not record, or whose path is not under the data path, is left out and logged. A
  listed schema's directory that also holds an unlisted schema's files (its path begins with the
  listed one's) refuses the attach, naming both, since the scope would reach those files; only a `main` that
  is the data path itself is exempt (a catalog migrated from DuckLake 0.2), and it attaches with a warning
  naming the schemas under it; any other `main` is held like a listed schema. A read
  outside the scope goes out unsigned, so the bucket must not allow anonymous reads. Changing the list
  opens the connection afresh at once; the previous instance finishes its in-flight queries. Create a
  schema in the catalog before listing it: a schema listed before it exists gets no file access until
  the connection is next edited or the server restarts. Removing a schema from the list takes effect
  for already-loaded packages only after they reload. `memory`, `information_schema`, `pg_catalog`,
  `temp`, `system` and any name starting with `__ducklake_metadata_` are refused (`main` is implicit).
  Its SQL is also held to those schemas before it runs, since DuckLake answers columns, row counts, file statistics
  and inlined rows from the catalog without opening a file: a model, or raw SQL, on a managed connection
  may name only `t`, `main.t`, `<connection>.t` or `<connection>.main.t`, or `s.t` or `<connection>.s.t`
  for a listed schema `s`, with a plain name (no path, glob or dot, so nothing a replacement scan reads
  as a file; a qualified name that still reached a replacement scan would be stopped by the file
  allowlist, which opens only the scoped paths), and is refused for any other schema or catalog, the metadata catalog, DuckDB's catalog
  views and functions, `DESCRIBE`, `SHOW`, `SUMMARIZE`, and table functions other than `range`,
  `generate_series` and `unnest` ([security posture](security-posture.md)). Its schema and table
  listings show `main` and the listed schemas only. So a model reads only those schemas' tables, with one
  gap: the check reads the names the query writes, not a view's body, so a DuckLake view in a listed
  schema can read an unlisted one, its catalog-held rows and statistics included (the storage scope
  still stops its files). List only schemas whose views read listed schemas. An extract's
  copy, which its storage destination writes in its own `destinationSchema`, is read through that
  destination's session. A model's own text reads a destination's schema more narrowly than raw SQL
  does: only its own package's extracts, through their targets, at the bound snapshot, and no
  other table there (`extract-read-out-of-scope`,
  [extracts.md](extracts.md#what-model-text-reads-in-a-destinations-schema)).

A catalog with nothing to scope to, a config with no `bucketUrl` whose catalog records no data path, is
not attached: the attach fails naming the catalog, and the next lookup retries it. A `publisher` proxy
connection to a DuckLake catalog is scoped by the upstream Publisher, which must run a release with this
behavior.

## Several catalogs in one database

By default a DuckLake catalog keeps its `ducklake_*` metadata tables in the catalog connection's
default schema, so two catalogs pointed at one database would share — and see — each other's
metadata. Give each its own `catalog.metadataSchema` and they stay separate; DuckLake creates the
schema on a read-write attach if it does not exist.

**Give each catalog its own `storage.bucketUrl` prefix too.** Separating the metadata does not
separate the data, and some DuckLake maintenance works from the data path rather than from the
catalog: `ducklake_delete_orphaned_files` lists `DATA_PATH` and removes whatever the attached
catalog does not reference. Run against one of two catalogs sharing a prefix, it treats the other
catalog's Parquet as orphaned. Publisher never deletes by prefix — its own sweeps enumerate through
the attached catalog — but the deletion is irreversible, so a metadata-schema-separated catalog
database is not on its own a reason to share a data path.

**This is an organizational boundary, not an access-control one.** What separates two catalogs is
which schema each configuration names. A configuration whose catalog role can reach a sibling schema
could name it and read that catalog's metadata, and therefore its data-file paths. Where catalogs
must be isolated from one another rather than merely kept tidy, give each its own role with `USAGE`
limited to its own schema; a database per catalog remains the strongest separation.

**It does not migrate an existing catalog.** Adding `metadataSchema` to a catalog whose metadata
already lives elsewhere does not move it. A read-write attach creates a _new, empty_ catalog in the
named schema and materializes into that, while a read-only attach fails because nothing is there
yet — so a typo surfaces as a confusingly empty catalog on the write path, and an attach failure on
the read path.

**Every server reading the catalog database must understand the option.** Configuration validation
ignores keys it does not recognize, so a Publisher predating `metadataSchema` accepts the config and
silently attaches the catalog connection's default schema instead. Where that default holds nothing
the attach fails loudly, which is safe; where it holds another catalog — the arrangement this option
exists to create — the older server reads that catalog's tables and a build materializes into it,
with no error either way. Roll the option out only once every server against the database is new
enough to honor it.

## How Publisher attaches a DuckLake catalog

**Read-only to serve.** Serving a query attaches the catalog `READ_ONLY`: it reads tables and never
writes catalog metadata. The lakehouse's own client owns writes. The one exception is a connection
configured with `ducklakeConnection.readOnly: false`, which attaches read-write and runs everything on
it read-write, user SQL included; set it only where something else decides who may run SQL there.

**Read-write only to build, and only for the build.** A build writes into the catalog, which needs a
read-write attach: an [extract](extracts.md) into its storage destination, and a
`#(materialize)` source on a `managed` connection into that connection's own catalog
([below](#a-catalog-created-elsewhere-served-and-built-into)). That attach is confined to a
transient build-scoped session and is dropped with it, so the serving path stays read-only.
An extract's destination is declared in `storageDestinations`, not in `connections` — see
[storage destinations](connections.md#storage-destinations) — so everything on this page applies to
a DuckLake declared in either list.
Neither mode ever sets `AUTOMATIC_MIGRATION`: a catalog whose recorded format is outside the
supported range fails the attach rather than being migrated in place by whichever server happened
to reach it first.

**An incremental refresh mutates a stored table in place**, rather than writing a new one: an
[incremental extract](extracts.md#incremental-extracts) has its delta applied inside one DuckLake
transaction, so the table is either at the old snapshot or the new
one and never between them. The read-only serving attach observes the new snapshot on its next query,
with no re-attach and no package reload — the catalog is consulted per transaction rather than pinned
at attach time. Note that this is a property of a **Postgres-backed** catalog, which is the supported
configuration; a DuckDB-file catalog attached read-only does not behave this way.

**Data inlining off on the catalogs Publisher creates.** DuckLake's default keeps a table of up to 10
rows as rows in the catalog database rather than as a file, and a reader confined to the catalog's files
(a managed connection's read-only view, a storage secret scoped to a prefix) still reads those rows. A
build session's `ducklake_default_data_inlining_row_limit=0` does not override a limit the catalog
records. So whenever Publisher creates a catalog, at a destination's first build or through the admin
API's `POST /catalogs`, it records `data_inlining_row_limit` 0 in the catalog
(`CALL <catalog>.set_option('data_inlining_row_limit', 0)`), and every writer's small tables land in
files. A `dataInliningRowLimit` on the `POST` is recorded after it, so an explicit limit still wins.

An existing catalog is the host's, and Publisher never changes its setting. An attach that finds it
recording a limit above 0 logs a warning with code `ducklake-data-inlining-on`, and each package that
stores a table there (an extract's destination, or its own DuckLake connection) carries a package
warning of the same code, from the attach on. Record 0 to clear it: `CALL <catalog>.set_option(
'data_inlining_row_limit', 0)`, or `PATCH /catalogs/{catalog}` with `"dataInliningRowLimit": 0`. A
catalog that records no limit is not warned about: Publisher's own builds and loads then write files,
but another writer using DuckLake's default would inline, so record 0 on it as well.

**The catalog's credentials live in a DuckDB secret.** Publisher puts the catalog role's user,
password and any client-key password (`sslpassword`) in a temporary DuckDB secret (never persisted, redacted when listed) and attaches with a
path that carries only the host, port, database and connection options. A `connectionString` in
either libpq form (keyword/value or a `postgres://` URI) is read and split the same way.

**Lazy, and never on the startup path.** The catalog is attached on the _first query_ that uses the
connection — not when the server boots and not when the environment config is built. This is a
deliberate isolation boundary: **a slow or unreachable catalog degrades only that connection's
serving, never worker startup or any other connection.** Building the environment configuration
issues no catalog SQL at all.

**Preflight is non-load-bearing.** Before the real attach, Publisher runs a lightweight
compatibility preflight (below). Any failure of the preflight _itself_ — missing metadata, a
timeout, an unreachable catalog — is logged and falls through to the normal attach, which remains
the source of truth for unrelated errors. The preflight only ever _adds_ a clearer error; it never
introduces a new failure of its own.

## Managing DuckLake catalogs: the admin API

Everything above is for a catalog that comes into being with its first build. The **admin API**
(`admin-api-doc.yaml`) manages catalogs as resources instead: create one deliberately, encrypted and
with the schemas you want; define a table, copy a file into one, or load rows into it; see what each
catalog holds and how many bytes and files; compact a table's files; drop tables; and reclaim the storage
behind old snapshots. It is a separate listener in the same
server, off unless configured:

```bash
PUBLISHER_ADMIN_PORT=4050 \
PUBLISHER_ADMIN_CATALOG_DATABASE="host=localhost port=5432 dbname=ducklake user=lake password=…" \
malloy-publisher --root .
```

`PUBLISHER_ADMIN_CATALOG_DATABASE` is the Postgres database your catalogs live in. For files in a cloud
bucket, add `PUBLISHER_ADMIN_STORAGE_PROVIDER` (`s3`, `s3_credential_chain`, `gcs`, or
`azure_credential_chain` with `PUBLISHER_ADMIN_STORAGE_ACCOUNT_NAME`) and its key variables
([configuration.md](configuration.md)); for a local directory, nothing more. No request carries
a credential and no response returns one. The listener binds `127.0.0.1` unless `PUBLISHER_ADMIN_HOST`
says otherwise (`PUBLISHER_HOST` does not move it), and it is unauthenticated: it can drop tables, so keep
it on loopback or behind an authenticating proxy.

It also refuses what a browser on another page could send. It answers only a `Host` of `localhost`,
an address in `127.0.0.0/8`, `[::1]` or a name in `PUBLISHER_ADMIN_ALLOWED_HOSTS` (comma-separated,
compared by name alone, in any case and with or without one trailing dot; an entry is a hostname, IPv4
address or bracketed IPv6 address, with no scheme, port or path), and answers any other `Host`
`403 HOST_NOT_ALLOWED`. A request with an `Origin` other
than its own, or a `Sec-Fetch-Site` other than `same-origin` or `none`, is `403 CROSS_ORIGIN_REFUSED`;
a request with neither header, as `curl`, a script or the control plane sends, passes. So a deployment
that widens `PUBLISHER_ADMIN_HOST` lists the names its callers use (a Kubernetes service name, or
`host.docker.internal` when a container reaches the host's listener); startup warns when it widens and
lists none. An empty `Host` is refused the same way, and HTTP/1.1 with no `Host` at all gets `400` from the HTTP parser. A request to
`/health*`, or to `/metrics` on an admin-only process, with neither header answers an IP-literal `Host`, for probes and scrapes by pod IP;
otherwise the listener's checks apply there too, so a DNS name that is not loopback or listed is refused on them as on any route. A browser
behind a TLS-terminating proxy is always refused, because its `Origin` is `https` and the listener's is
`http`, and a proxy that rewrites `Host` owns the host check.

**Running it on its own.** The catalog database's role reaches every catalog in it, which is fine when one
operator owns the server and every catalog. When the server serves other people's environments, keep the
two apart with two top-level settings (`adminApiEnabled`, `true` by default, and `role`, `serve` by default), given in `publisher.config.json`, as a
variable or as a flag ([configuration.md](configuration.md)): the serving deployment sets `"adminApiEnabled": false`, which
refuses to start if `PUBLISHER_ADMIN_PORT` or `PUBLISHER_ADMIN_CATALOG_DATABASE` is set, and the admin
deployment sets `"role": "admin"`, which runs only the admin listener, loads no environments
(watch mode is then absent) and refuses a config that declares any. An admin-only process serves
`/metrics` on the admin listener, since it has no main API to serve it from.

A catalog is found, not registered: every schema of that database holding DuckLake's
`ducklake_metadata` table is a catalog, named by the schema, and its data path, encryption and settings
are what it recorded when it was created.

```bash
A=http://localhost:4050/api/v0

# Create a catalog: encrypted (the default), its files under /srv/lake/sales.
curl -s -X POST $A/catalogs -H 'Content-Type: application/json' \
  -d '{"name": "sales", "dataPath": "/srv/lake/sales", "fileDeletionGrace": "1 day"}'

# Copy a CSV that sits under the data path into main.orders (201 created, 200 replaced;
# add `If-None-Match: *` to refuse a table that exists; with an `Idempotency-Key`, a resend of a create
# that committed answers 201 again instead of 412; a replace spelled in another case, `Orders`, answers
# 409 TABLE_NAME_CASE_CONFLICT rather than rename the table).
curl -s -X PUT $A/catalogs/sales/schemas/main/tables/orders -H 'Content-Type: application/json' \
  -d '{"source": {"uri": "/srv/lake/sales/uploads/orders.csv", "format": "csv"}}'

# Create a schema (201 created, 200 existed; `If-None-Match: *` refuses one that exists with
# 412 SCHEMA_EXISTS). Lowercase names only; `main`, `memory`, `information_schema`,
# `pg_catalog`, `temp` and `system` answer 400 SCHEMA_RESERVED. A load or a define may not target
# `main` either, and no table PUT, load or compaction may target the schema a storage destination builds
# into.
curl -s -X PUT $A/catalogs/sales/schemas/staging

# Define staging.charges empty, typed from a Parquet object's footer, so a package that names it
# compiles before the first load succeeds (201; `If-None-Match: *` is required, no `Idempotency-Key`).
curl -s -X PUT $A/catalogs/sales/schemas/staging/tables/charges -H 'Content-Type: application/json' \
  -H 'If-None-Match: *' \
  -d '{"columnsFrom": {"objects": ["/srv/lake/sales/uploads/run_0/charges-0.parquet"], "key": ["id"]}}'

# Apply Parquet objects under the data path to staging.charges, upserting by id and dropping rows
# older than the stored row's `created` (201 with the load's `id` and a `Location`, and the counts of
# rows inserted, replaced, unchanged, deleted and stale; 200 with the counts alone when nothing
# changed). `"mode": "replace"` with `maxDeletedRows` makes the table equal to the objects instead.
# A retry with the same `Idempotency-Key` replays the load.
curl -s -X POST $A/catalogs/sales/schemas/staging/tables/charges/loads -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: charges-run_1' \
  -d '{"commitMessage": "charges run_1", "mode": "merge", "key": ["id"], "cursor": "created",
       "objects": ["/srv/lake/sales/uploads/run_1/charges-0.parquet"]}'

# Read a load by the id it answered, or the table's loads, newest first.
curl -s $A/catalogs/sales/schemas/staging/tables/charges/loads/$LOAD_ID
curl -s "$A/catalogs/sales/schemas/staging/tables/charges/loads?limit=20"

# What it holds: the catalog, one schema's tables, or every table of every schema, each with its
# bytes and its data and delete file counts.
curl -s $A/catalogs/sales
curl -s $A/catalogs/sales/schemas/main/tables
curl -s $A/catalogs/sales/tables

# Compact a table's files when those counts grow; repeat until it answers zeros for both steps.
curl -s -X POST $A/catalogs/sales/schemas/staging/tables/charges/compactions

# Drop a schema and every table in it (204, also when it does not exist).
curl -s -X DELETE $A/catalogs/sales/schemas/staging

# Drop a table, then reclaim history from before a date, and the files only it held.
curl -s -X DELETE $A/catalogs/sales/schemas/main/tables/orders
curl -s -X POST $A/catalogs/sales/snapshot-expirations -H 'Content-Type: application/json' \
  -d '{"olderThan": "2026-10-01T00:00:00Z"}'
```

To read `sales` from a model, give the environment a DuckLake connection to the same catalog, with no
`bucketUrl` (next section): `sales.table('orders')`.

**Files.** A table PUT has two forms, and its body is exactly one of them (anything else is `400
INVALID_REQUEST`). A copy, `{"source": {…}}`, reads one CSV, Parquet, Excel or JSON object under the
catalog's data path, the only location its session can read, and rewrites the bytes as the catalog's own
Parquet in one DuckLake transaction, so an encrypted catalog stays encrypted and a reader sees the old
table or the new one. The rows never stay in the catalog database, even in a catalog that records a
`dataInliningRowLimit`: the write's inlined rows are flushed to Parquet straight after it. A copy takes
the table's lock and a load slot, as a load does (below). Its retry is safe, since it writes the whole table
again, and an `Idempotency-Key` replays a copy that committed under the rules of a load's. A copy of an
object that is missing, is not the format it claims or holds a value its column cannot is `422
OBJECT_UNREADABLE`, as a load's is: the request is well-formed but the named data cannot be applied, so
correct the object rather than retry.

A define, `{"columnsFrom": {"objects": […], "key": […]}}`, creates the table empty, with the columns a first
load of those Parquet objects would give it, so a package that names the table compiles before its first
load succeeds. The columns come from the objects' footers alone: no row is read or written. `key` names
columns the objects must hold, and the objects are checked as a load's are (`422 LOAD_COLUMN_MISMATCH`,
`OBJECT_UNREADABLE`, `400 OBJECT_OUTSIDE_DATA_PATH`). A define needs `If-None-Match: *`, since it never
replaces a table, and refuses an `Idempotency-Key` (`400`; a resend answers `412 TABLE_EXISTS`). It is
refused in `main` (`400 SCHEMA_RESERVED`) as a load is, takes the table's lock but no load slot, since it
writes no data, and answers `201` with the table and a `rowCount` of 0.

The snapshot of a copy or a define carries a record, `{"publisherTable":1,…}`, which is no load, so
`GET …/loads` never lists it. `GET …/tables/{table}` reports a table's partition spec as `partitionedBy`
(one a since-retired `partition=` build wrote, or any `SET PARTITIONED BY`), empty for an unpartitioned
table, and its `rowCount`: the live rows as of the read, exact, summed from the catalog's metadata in one
snapshot and never estimated or scanned, and absent when the metadata does not account for every row. A
table PUT answers with the count its own load took.

**Loads.** A table PUT copies one file, whatever it holds becoming the table, or defines an empty one. A
load (`POST …/tables/{table}/loads`) applies rows to a table under a contract, for a pipeline that delivers
a stream in batches:

- `merge` upserts by `key`. `replace` makes the table equal to the call's objects, by `key` or, with no
  key, as a whole; a replace that would delete more than `maxDeletedRows` rows writes nothing (`422
  LOAD_DELETE_LIMIT_EXCEEDED`), so an empty or truncated extract cannot empty a table. An absent
  `maxDeletedRows` is 0, for a merge and a replace alike (a merge deletes only the extra copies of a key
  stored more than once, which it counts as deleted even when the copies are identical, so a merge whose
  objects carry such a key is refused `LOAD_DELETE_LIMIT_EXCEEDED` unless `maxDeletedRows` covers the
  extra copies; a merge whose keys are each stored once is not affected). A merge may also take
  `maxReplacedRows`, the most stored rows it may rewrite because a column differs, counting the identical
  copy of a key stored twice (`422 LOAD_REPLACE_LIMIT_EXCEEDED`, with nothing written): 0 makes the merge
  append-only, and absent is no limit. A replace that names one is `400`;
  its guard is `maxDeletedRows`. A keyless replace compares whole rows as a multiset: a stored row with no
  identical row in the objects counts as deleted, an object row with no identical stored row as inserted
  (an edited row is one of each, and `rowsReplaced` is 0), and `maxDeletedRows` guards the deleted count.
- A load that changes no row and adds or widens no column, keyed or keyless, writes nothing and takes no
  snapshot, so a load retried after it committed writes nothing. It reports the same `rowCount` and
  `cursorMax` as the first call, with every row counted in `rowsUnchanged` (or, for a row a `cursor` dropped
  as stale, in `rowsStale`) and none inserted, replaced or deleted, and it answers `200`, with no `id`. A
  retry is safe because it finds nothing to change, provided no other load of the table committed in
  between; an `Idempotency-Key` (below) covers a load that committed, but not this one. When some row does
  change, a keyed load rewrites only the rows it changes, and a keyless replace rewrites the whole table, so
  there `rowsUnchanged` counts the rows matched, not rows left in place.
  Of two rows with one key, the later object in `objects` wins, then the later row of an object.
- A keyed load with a `cursor` drops each row of its objects whose key is stored with a strictly greater
  value of that column, counted in `rowsStale`, so a late or replayed batch does not overwrite newer data;
  a keyed replace does not delete the stored row of a stale key either. It applies when the table has the
  column too, and a NULL on either side is never stale. A row is stale only against the stored row of its
  key, and each row is checked against it first: among one load's rows of a key that survive, the later
  object, then the later row, wins, whatever their cursor values, so a cursor does not order the rows of
  one load's objects among themselves. `cursorMax` is the greatest value among the rows kept.
- `missingColumns` says what a column of the table that an object lacks does: `write_null` (the default)
  writes NULL for the rows the load writes, and `refuse` refuses the load as `422 LOAD_COLUMN_MISMATCH` with
  the violation `missing_column` when any one object lacks the column, even if another has it.
- A keyed replace may take a `scope`, `{column, values}` (`400` on a merge or a keyless load): it then makes
  the table equal to the objects only among the rows whose `column` holds one of `values`, and leaves every
  other row as it is, so a stream that delivers one partition at a time cannot delete the others. The column
  is a column of the objects and of the table, and a string, an integer type or `DATE`; each value must
  cast to the column's type and back to the same text (`'1.5'` is no INTEGER). A staged row with a NULL or
  other value in the column, or a staged key already stored with a value outside `values` (a row dropped
  as stale is not checked against its stored key), is `422 LOAD_COLUMN_MISMATCH` (`out_of_scope`), so no
  key is ever stored twice. `rowCount` and the delete
  limit's `rowsBefore` stay whole-table counts, and a stored row outside the scope is never counted as
  deleted.
- A load that commits records `commitMessage` (optional; `load <schema>.<table>` when absent) as its
  snapshot's message, with the author `publisher-admin`, or the request's `author` (1 to 255 characters)
  when it gives one; `GET …/snapshots` lists both as `commitMessage` and `author`. A load that changes
  nothing writes no snapshot, so records nothing.
- A load that commits is a resource: it answers `201` with an `id`, the `snapshotId` and `committedAt` of
  its snapshot, its `mode`, and a `Location` of `loads/{id}`. That includes a load that only adds or
  widens a column; it names the columns it added and widened as `columnsAdded` and `columnsWidened` (a load
  that creates the table, or writes the first rows of an empty table a define made, lists every column it
  wrote). The snapshot carries the load's record, so it is committed with the rows, readable by
  every replica, and kept in no table of its own. `GET …/loads/{id}` answers the load with the snapshot's
  `author` and `commitMessage` (`404 LOAD_NOT_FOUND` when there is none), and `GET …/loads` lists the
  table's loads newest first as `{items, nextCursor}`, paged by `limit` (1 to 1000, default 100) and the
  opaque `after`. Only a missing catalog is a `404` there: a table with no recorded loads, or none yet,
  lists as empty. A table dropped and created again under its name shares one history. A load is readable
  for as long as its snapshot: a snapshot expiry removes both.
- `Idempotency-Key` (optional, at most 255 characters) makes the retry of a load that committed safe even
  after other loads committed. A load that repeats a key an earlier committed load of this table was sent
  under, with the same body (`key` and `objects` in the order sent), writes nothing and answers that
  load's `201`, `Location` and body again, after checking that the files the load wrote are still in
  storage and flushing any rows the table holds inlined (so a retry still heals a load that failed
  after its commit; if the files are gone it answers `424 LOAD_FILES_LOST`, below). A `{source}` table PUT
  takes the key the same way: a resend of a copy that committed answers its first status (`201`, or `200`
  for a replace) and the table again, before `If-None-Match` is checked. The same key with a different
  body is `409 IDEMPOTENCY_KEY_REUSED`, and so is a key a load used, sent with a PUT, or the reverse. A key
  belongs to its table and does not outlive a table DELETE or a PUT that replaces it; the server keeps only
  its SHA-256.
  The key replays a load that committed, for as long as its snapshot is kept. A load that changed nothing
  stores no record, and a key whose snapshot an expiry removed has none, so either runs again: a retry
  of such a load, sent after another load committed, can revert it. A table with more than one writer
  therefore needs its loads serialized by the caller. A record is found by a text match on the snapshots'
  commit metadata, with no index, so each keyed load or keyed `{source}` PUT scans the catalog's snapshots
  since the table was created; expiring old snapshots (`POST …/snapshot-expirations`) bounds that cost, as it bounds
  the keys.
  The key differs from the v1 API's `Idempotency-Key` in two further ways: a record lasts as long as its
  snapshot, which may be shorter or longer than 24 hours (`POST …/snapshot-expirations` expires
  snapshots, and the keys with them); and a duplicate that arrives while the first is
  running waits for it, up to 30 seconds, then replays it if it committed (if it did not, the duplicate runs
  as a new write). Past that wait it answers `409 LOAD_IN_PROGRESS` with `Retry-After: 10`: resend the
  same request. `LOAD_BUSY` therefore never means that the key is running.
- A new column is added, even when no row changes. An existing one keeps its type when the objects type
  it the same or narrower, losslessly, and is widened to the objects' type when that is a lossless widening
  of the table's: a wider integer, a decimal with no fewer integer or fraction digits, an integer into a
  decimal or `DOUBLE` that holds all its digits, `FLOAT` into `DOUBLE`, a longer varying text. The widening
  commits with the rows and rewrites no file already written; a table's type never narrows. Objects that
  type one column differently (`BIGINT` in one, `DOUBLE` in another) must each widen losslessly into the
  type they are read together as. A column the objects lack is written NULL for every row the load
  writes, whatever `DEFAULT` the table gives it (a merge writes NULL for every key it touches), so a
  retry compares equal and changes nothing; a column the table holds `NOT NULL` that the objects lack, or
  hold a NULL in, is refused. A column that every object types NULL, as a Parquet writer writes an
  all-NULL column, is ignored; objects with no other column are refused. As the `cursor`, such a column
  reports `cursorMax: null` (with the table's type as `cursorType`, none on a first load), and as a `key`
  it is a NULL key. Anything else, a column of the table named `__publisher_…`, a NULL key, a `NOT NULL`
  violation, or a cursor that is not an integer, DATE or TIMESTAMP is `422
  LOAD_COLUMN_MISMATCH`, with a `detail` naming the column and the `violation`. An object that is
  missing, is not Parquet, or holds a value its column cannot is `422 OBJECT_UNREADABLE`; a storage
  failure is a `500` to retry.
- A table a define made is no contract until a load writes it. A load treats a table as absent only when
  the table is empty and its current incarnation was made by a define (the snapshot that created it carries
  a define record). Such a load takes the objects' own layout, a changed type or a dropped column
  included, and replaces the table when it writes rows or its layout differs, so a corrected file is not
  held to a layout an earlier, failed file chose. A table made any other way (DDL, a `{source}` copy) and
  a table a load emptied keep their columns: nothing changes for them. The rule has three limits. Only the
  first fails closed. (a) The define's record lasts as long as its snapshot (a snapshot expiry removes
  it), after which the table is an ordinary empty one and a corrected file
  meets `LOAD_COLUMN_MISMATCH`. (b) An `ALTER` does not end the record, so DDL added to a defined table
  before its first load (a partition spec, a column added, renamed or dropped) does not stop the load
  treating the table as defined: the load rebuilds the table from the objects, and that DDL is gone,
  with no refusal. Add such DDL after the first load. (c) Whether a table was defined is read before the
  load's transaction, so if out-of-band DDL drops and recreates the table between that read and the
  commit, a load that finds the new table empty replaces it as the defined table it replaced, and its
  columns are lost.
- One write of a table runs at a time across every replica (a Postgres advisory lock in the catalog
  database), and this server runs `PUBLISHER_ADMIN_LOAD_SLOTS` writes at once (`admin.loadSlots`, 1 by
  default): loads, `{source}` PUTs and compactions share those slots. A write waits up to 60 seconds for a
  slot, then answers `503 LOAD_BUSY` with `detail.cause` `slot` and writes nothing: retry, which behind a
  load balancer may reach a less busy replica. The table's lock is never waited on: a write that finds it
  held answers `503 LOAD_BUSY` with `cause` `lock` at once, and a define, which takes the lock and no
  slot, answers it the same way. A write whose lock connection is lost before it commits rolls back and
  answers `LOAD_BUSY` with `lost`; the lock is checked just before the commit, which narrows the window in
  which a lost lock goes unnoticed but does not close it. The lock is a session advisory lock, so the
  catalog database connection must be a session-mode one: a transaction-mode pooler such as PgBouncer does
  not hold it, and two loads of a table could then run together.
- Every write holds a catalog database connection for its lock, beside the connections of its DuckLake
  session, for as long as it runs. A request with an `Idempotency-Key` opens its lock connection before it
  waits and holds it for the whole wait: up to 30 seconds at its key, then up to 60 seconds for a slot. A
  request with no key takes its slot first and opens its connection after, so a busy slot holds none. A
  define, and a keyed request that replays a write, open both a lock connection and a DuckLake session
  without a slot, so `PUBLISHER_ADMIN_LOAD_SLOTS` does not cap them. Size the catalog database's Postgres
  `max_connections` for the writes that may run or wait together, not for the slots alone.
- A load, copy or compaction first ends any connection an earlier write of the table left open on the
  catalog database (`pg_terminate_backend(pid, timeout)`, found by the `application_name` Publisher gives
  each table's load sessions), so a commit that was in doubt is final before it reads; a keyed request that replays a write does the same before it checks the write's files. One that will not
  end is `503 LOAD_BUSY` with `cause` `predecessor`: retry. A request with an `Idempotency-Key` answers
  `409 LOAD_IN_PROGRESS` instead, since the connection may be its own first send's: resend the same
  request, and it replays the first send if that committed. A define takes no such step. This needs
  **PostgreSQL 14 or later** for the catalog database, and the lock's connection and the DuckLake
  connection to log in as the same role. Publisher sets the `application_name` of every catalog session
  it opens for the admin API (an `application_name` in `catalogDatabase` is replaced), so a pooler between
  Publisher and the catalog database must not rewrite it (PgBouncer's `application_name_add_host`, for
  one).
- A retry after a `500` is safe: a load never commits its rows twice, even when the reply to its commit
  was lost and the retry arrives while that commit is still in doubt. A load whose commit or flush may
  have gone through answers by what committed. The commit's reply being lost has a known cost: DuckLake
  then deletes the files the commit wrote (DuckLake issue 1985) although the catalog database kept the
  snapshot, so the table reads nothing but an error. That is `424 LOAD_FILES_LOST`, with the snapshot that lost the files (`detail.snapshotId`), the snapshot to
  restore from (`detail.lastGoodSnapshotId`) and, for a load, its `id` in `detail` when known (when a later compaction took the load's files and lost them, `snapshotId` is that compaction's), and so is every later load of the
  table, and a retry with the same `Idempotency-Key`, until the table is restored: have it exported from
  `detail.lastGoodSnapshotId` (with no `detail`, the snapshot before the one that lost its files), then rebuild it from that
  export. When the message names a `{source}` copy that created the table, it says instead to delete
  the table and send the copy again, since there is no earlier snapshot of it, and `detail` has no `lastGoodSnapshotId`. The export happens outside Publisher: DuckLake reads a table as of a snapshot
  (`AT (VERSION => n)`), so attach the catalog with DuckDB and write that read to a Parquet file under the
  catalog's data path. A `{source}` table PUT of that file then replaces the table. The export holds the
  table's rows in plain Parquet, even in an encrypted catalog, so delete it once the PUT answers. The
  rebuilt table is a plain one, with no partition spec. A retry does not cure it. `GET …/loads/{id}` still
  shows that load as committed. Do not expire snapshots before its `snapshotId` until the table is
  rebuilt. Any other failure after a commit that cannot be confirmed is a plain `500`, which a retry
  handles.
- The load reads the table inside the transaction that writes it, so a load that races a table PUT or
  DELETE of the same table (or a schema drop) on another replica is refused when it commits, `409
  LOAD_CONFLICT`: nothing is written, retry. A schema dropped before that transaction begins is a `404
  SCHEMA_NOT_FOUND`.
- A load runs in its own DuckDB session, bounded to `PUBLISHER_ADMIN_MEMORY_LIMIT` of memory (default 1.5 GB,
  or `PUBLISHER_DUCKDB_MEMORY_LIMIT` when that is set and lower, so a load needs both raised to use more) and
  `PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE` of spill (default 6 GiB) under the system temp directory. A server that runs both the admin listener and the serving API shares its CPU and
  memory between a load and user queries; run the admin listener on its own (`"role": "admin"`) when loads are large.
- A keyed load compares a table's columns in narrow passes rather than one join over every column: the
  keys first, then groups of columns sized so both sides of a group's rows fit in half the session's
  memory. A keyed replace or merge of 10 million rows by 21 columns stays within the 6 GiB spill limit
  (measured); spill grows with the stage's size plus the widest single column, so a column whose rows
  times width exceed that budget on its own may still spill past it. A keyless replace has no key to
  narrow by: every one compares whole rows of both sides, a full-width aggregate over the stored and the
  staged rows, split into passes (by a hash of the whole row) sized so each fits in half the session's
  memory; an empty extract, or an empty table, needs no compare. A load or table PUT that outgrows the
  memory or spill limit anyway answers `422 LOAD_TOO_LARGE` and writes nothing, and a retry fails the
  same way: give the load a `key`, split its objects across loads, or raise
  `PUBLISHER_ADMIN_MEMORY_LIMIT` and `PUBLISHER_DUCKDB_MEMORY_LIMIT` (the session uses the lower) or
  `PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE`. It is `422` because the work outgrew the session, not because
  the request body was too large. A failure after the load committed, and a full spill disk, are a
  `500`, to retry.

**History.** Dropping or replacing a table only retires its files: they stay readable at earlier
snapshots. `POST …/snapshot-expirations` expires snapshots and then deletes files that have been retired
longer than the catalog's `fileDeletionGrace` (`1 day` if it records none), so a reader mid-scan is never
cut off; files it retires go on a later call. It deletes only files the catalog recorded, never an
untracked file under the data path. The body is exactly one of two selectors:

- `{"olderThan": …}` expires every older snapshot but the latest and the tagged ones (extract
  generations' commits), on every listener.
- `{"snapshotIds": […]}` (1 to 1000) expires the listed snapshots but the latest and the protected ones.
  Which tagged snapshots are protected depends on the listener asked:

| Admin listener | Tagged snapshots it keeps |
| --- | --- |
| of a process that serves environments (`PUBLISHER_ADMIN_PORT` beside `serve`) | every one (`SERVING_LISTENER`) |
| admin-only (`role: admin`) | the newest one that changed each live generation table (`EXTRACT_GENERATION`) |

The answer is `{snapshotsExpired, expired, kept, notFound, filesDeleted}`. With `snapshotIds`, `kept` names
each listed snapshot this release keeps and why. With `olderThan` it names only the latest, when that is older
than the cut-off, and says nothing of the tagged ones it spares. The reasons:

- `LATEST`: the catalog's newest, which DuckLake never expires.
- `SERVING_LISTENER`: a tagged snapshot, asked of a process that serves environments. It stays one there, so
  use an admin-only server.
- `EXTRACT_GENERATION`: on an admin-only server, a live generation table's newest tagged snapshot. It can stop
  applying once that table has a newer generation commit or is dropped.

Reasons may be added; treat one you do not know as kept. `notFound` names the listed ids the catalog has no
snapshot for.

If deleting the retired files fails after the expiry committed, the answer is still `200`, with
`filesDeleted: 0` and `fileCleanupError: {reason, message}`, and a later expiry deletes the files. A
failure after nothing was expired is answered as an error. Repeating a call is safe: a listed id that is
already expired comes back in `notFound`.

So a combined-only server in orchestrated mode needs an admin-only process on that catalog to expire
extract generations. `auto` mode reclaims its own, with one limit: superseded incremental deltas are not
reclaimed until their chain goes.

On an admin-only server, beyond those two rules, the host's list is the only guard: it reads no manifest,
so a snapshot a server still reads is protected only by not being listed. Before expiring:

- Leave off the list every snapshot a stored or bound manifest names, and the `snapshot` each serving
  replica's `/status` reports ([extracts.md](extracts.md)). A replica that names none for an extract it has
  served (`awaiting_build` just after a rebind, `catalog_unreadable`, or `refused`) may still read one:
  expire none of that extract's until it does.
- After rewriting a manifest in place, wait until every replica reports the bound-manifest digest of the new
  bytes: one that restarts may bind what it last held.
- Leave off the snapshot with an address's newest fence epoch while an older owner may still run, or that
  owner's build is no longer refused ([the fence](host-integration.md#the-fence-an-epoch-per-placement)).
- After the last rebind, wait out running queries: the larger of `query.maxTimeoutMs`, `query.timeoutMs`
  and one hour. With `query.maxTimeoutMs` 0 a request may ask for longer, so set a limit or check that none
  still runs. Keep the previous generation if you want to roll back to it.
- Take the list from the snapshots older than any running build, which has committed one no manifest names
  yet.
- Never list the `extract.snapshot` of an entry a running build starts from (its base generation's, or an
  upstream extract's): the build reads it, even once no manifest names it.
- On a catalog others write, a list of every snapshot your manifests do not name includes theirs, so own
  that catalog's retention.
- A snapshot may carry a load's record and idempotency key, so expiring it ends `GET …/loads/{id}` and the
  replay of that load.

**Listing snapshots.** `GET …/snapshots` answers the newest `limit` (at most 1000), newest first, and
names an extract generation's snapshot in `extractGeneration` (`{address, generation}`). For older ones,
pass the lowest `id` received as `before`, and stop on a short page. A server without this parameter
answers the first page again, so also stop when a page brings no lower `id`.

A dropped table's files go once no surviving snapshot falls in that table's lifetime, from the commit that
created it up to the one that dropped it, whoever committed that snapshot. Deleting the newest
materialization rolls a package back to the one before it, which reads nothing once its snapshot is
expired. `DELETE …/snapshots?olderThan=` is the deprecated spelling of the first selector. It answers `500`
(`FILE_CLEANUP_FAILED`) where the `POST` answers `200` with `fileCleanupError`, and it also reads a date
with no time or zone, which the `POST` refuses.

**Compaction.** Many small loads leave many small files, and deletes leave files that are mostly dead rows.
`POST …/tables/{table}/compactions` repairs that layout and changes no row. It takes no body and no query
parameter (`400` otherwise) and ignores an `Idempotency-Key`, since a repeat is safe. It flushes the rows
the table holds inlined in the catalog database to files, rewrites the data files whose deleted rows pass
DuckLake's threshold (95% of a file's rows by default), then merges adjacent small files, and answers
`{filesRewritten, filesMerged, snapshotIds}`, the last the snapshots its rewrite and merge committed, oldest first (none for a step that changed nothing, and not the flush's, which carries no message). Run it when a table's `fileCount` or `deleteFileCount` (in the table
lists) grows. Each call merges a bounded number of new files, so repeat it until a call answers zero for
both `filesRewritten` and `filesMerged`. The file counts themselves do not fall to zero: a live table keeps
its data files, and the delete files under the rewrite threshold. A table with nothing to compact and no
inlined rows answers zeros and commits nothing. The rewrite has no per-call bound:
`PUBLISHER_ADMIN_MEMORY_LIMIT` caps it, and one that outgrows the memory or spill limit answers
`422 LOAD_TOO_LARGE`, so compact before the files pile up. It is let in as a load is, one write of a table
at a time: a load slot, waited on for up to 60 seconds, then the table's lock, never waited on
(`503 LOAD_BUSY`). It refuses a schema a storage destination writes (`409 SCHEMA_IS_DESTINATION`), `main`
included when a destination builds there, but not a sync's schema, and a table that does not exist is `404`.

A compaction commits up to three snapshots: the flush's own (no author or message, and only when the table
held inlined rows), then the rewrite's and the merge's, each by `publisher-admin` with the message `compact
<schema>.<table>`, both names in lower case. None carries a load record, so `GET …/loads` never lists one. Each step commits on its
own, so a `409 LOAD_CONFLICT` at the merge comes after the rewrite committed, and a retry is safe: it does
only what remains. The files it replaced stay readable at an earlier snapshot until a snapshot expiry
reclaims them. If a commit's reply is lost and DuckLake then deletes the files it wrote (DuckLake issue
1985), or the table's files were already missing, it answers `424 LOAD_FILES_LOST`. A compaction has no
load to name, so `detail` has no `id`; when one of its own commits lost the files, `detail.snapshotId` is that
snapshot, and the table is restored from `detail.lastGoodSnapshotId`, the one before it, as for a load. When its flush
lost them, `detail` has only `lastGoodSnapshotId`, the snapshot the flush started from.

**Ownership.** When the admin API's configured role is not a catalog schema's owner, every admin-API
session on that catalog acts as the owner (libpq `options=-crole=<owner>`), so a catalog an orchestrator
provisioned with its own role keeps that role's ownership and grants however it is managed. The owner
must be a plain role name (letters, digits, `_`, `-`); any other answers `409 CATALOG_OWNER_UNSUPPORTED`.
The configured connection string must not set `options` itself.

## A catalog created elsewhere, served and built into

Five settings on a DuckLake connection or storage destination serve a catalog the admin API (or any other
tool) created. Each is additive; a configuration that uses none of them behaves as before.

**Leave out the data path.** Without `storage.bucketUrl`, every attach uses the data path the catalog
recorded at its creation, and no attach may create a catalog: a build, a load or a read-write connection to
a catalog that does not exist fails with `Existing DuckLake … does not exist` instead of creating one
unencrypted with its own settings. The storage credential (`s3Connection` or `gcsConnection`) still goes
under `storage`. With a `bucketUrl`, the first build creates the catalog there, as it always has.
Servers before this release require `bucketUrl` and refuse the whole environment's connections without
it, so in a mixed-version deployment upgrade every server before any config leaves it out.

**Keep built tables apart from people's.** `ducklakeConnection.destinationSchema` on a storage
destination puts every table an extract's build writes in that schema (`materialized`, say) instead of
`main`, and the serve binding reads it from there. A table PUT may write people's own tables in `main` (an upload lands
there); a load may not, so loads, and the tables a load will later merge into, go in a schema you create with
`PUT /catalogs/{catalog}/schemas/{schema}`. A destination that shares its catalog with a managed
connection must set `destinationSchema` to a schema other than `main`, since every managed connection reads
`main`, and a build without one writes there, where its tables (extracts and stored tables) would not be protected
from other packages' model text. So the environment's load fails, and a destination or connection update that
would make that pair answers 400, naming both (0.25.1 warned `destination-builds-into-main` instead). One
catalog is the same catalog database and the same metadata schema; a side that leaves `metadataSchema` unset
is compared as `public`, where DuckLake keeps an unnamed catalog's metadata whatever the catalog role's
`search_path` names (from 0.26.0; earlier releases compared the declared names, so an unset one never matched
`public`). No build creates the schema: the catalog's owner does, and a build into a destination whose
`destinationSchema` the catalog lacks is refused with a message naming both.

Publisher builds the schema a storage destination builds into (`destinationSchema`, or `main` when it
sets none), so the admin API refuses a table PUT or a load there with `409 SCHEMA_IS_DESTINATION`, naming
the destination: a table a person wrote there would feed the rebuild of an incompatible table and could
be served as the build's. A table DELETE there is refused the same way (from 0.26.0; earlier releases
allowed it). The schema an environment's sync lands in (the sync's name) is refused the same way from 0.27.3, for a
table PUT, a load, a table DELETE and a schema DELETE, naming the environment and the schema; a compaction is allowed. While a run record of a package names the table (an extract's generation, or a stored table an
earlier release built there), drop it with the serving API's `drop-storage-materialized-table`, which checks
whether the package still serves it; that route answers `404 TABLE_NOT_FOUND` for a table no run record names,
which the admin table DELETE drops on an admin-only listener (`role: admin`), where no environment
is loaded and nothing refuses it.
A destination that builds into `main` therefore makes
`main` read-only to a table PUT, so give a destination that shares a catalog with people's tables a
`destinationSchema`. Only the storage destinations of the environments this server serves count, so an
admin-only listener (`role: admin`), which loads no environments, refuses nothing, and a
connection that carries `destinationSchema` is not a destination. A destination is on the catalog when its `catalog` names the
same host, port and database as `PUBLISHER_ADMIN_CATALOG_DATABASE`, whatever role, credentials or form
(a connection string or fields) it connects with, and has the catalog's name as its `metadataSchema`. A
write that arrives before the environments finish loading is not checked, and the check sees only the
destinations an environment holds, so it misses those of an environment that failed to load or whose stored
destinations could not be read (its list is not yet authoritative, `hasAuthoritativeStorageDestinations()`).
A schema DELETE is refused there too, since it would drop every build table. In any other schema, a schema
DELETE holds the schema's lock, which every table write holds shared, so while a write of one of its tables
runs the DELETE answers `503 LOAD_BUSY`, and a write that starts during the DELETE answers the same (0.26.0):
the CASCADE never drops a table a write is creating. A load also refuses `main`
itself, with `400 SCHEMA_RESERVED`: every managed connection reads `main`, and a destination with no
`destinationSchema` builds there.

The target is that the check no longer depends on which process answers: a destination records its claim
on its schema in the catalog itself, in a marker the build writes, and every writer of the catalog checks
the marker. Until then the check is only as complete as the memory of the process that receives the write.

A table a build wrote is refused whatever its schema: a table PUT that would replace a table, or a load into
one, answers `409 TABLE_OWNED_ELSEWHERE` when the table carries the ownership mark a database-tier build
writes as its comment ([whose table it is](materialization.md#whose-table-it-is)). The answer has no `detail`;
its message names the package that built the table, because the admin API is the operator's surface, while the
serving API's refusal of the same name ([the drop route](materialization.md#the-drop-route)) hides the holder.
This holds on an admin-only listener too, because it reads the mark from the catalog, not from the loaded
environments. Write another table. To drop the build's table, use the package's drop route on the serving
API, which checks whether the package still serves it; a table DELETE here does not, so a DELETE followed by a
write leaves the package serving the new rows. An extract's generation tables and each address's
`<address>__head` table carry the mark too, written in the build's transaction; the answer for a generation
table names the serving API's `drop-storage-materialized-table` route, which drops a head table once no
generation of its address is left (from 0.32.0). A table PUT that creates a
table, and a table PUT or load into a table whose comment is not a mark, are not affected.

Not covered: an extract generation or head table an earlier release built, which carries no mark until a build
of its address writes one (a head table at any build, an incremental generation table at its next delta). A full
generation is written once, so a legacy full-generation table stays unmarked until a later generation replaces it
and it is reclaimed; a table whose
build could not write its mark (the mark is best-effort); and a compaction or a schema DELETE, which only
`SCHEMA_IS_DESTINATION` refuses. The check is not atomic with the write, in two
ways. It is its own query before the write's transaction begins, with the session's setup (attach, settings,
lockdown) between them, so a build that replaces the table in that window is overwritten; a build that commits
after the transaction began fails a load with `409 LOAD_CONFLICT`, and a table PUT's commit failure answers
500. And a database-tier build writes its mark after it commits its table, best-effort, so a write in that
unmarked stretch passes, and the build's late mark then names the written table as the package's.

A connection's `readableSchemas` may not list a schema a storage destination of its environment builds
into, when both name the same catalog (database and metadata schema; a connection that only shares a data
path with the destination is warned about, not refused): a managed connection reads that schema already,
read-only, as the schema its destinations write into, so the entry is refused rather than kept. Saving such a connection (`POST` or `PUT` of a connection, or an environment create or
update that brings one, a config reload included) is refused with `400`, and the same pair in the
config at startup fails the environment's load. `main` is not refused, since a managed connection always
reads it: a destination that shares a catalog with such a connection must set `destinationSchema`. The
check sees the destinations of the same environment only, so a destination in another environment, and a
schema created later with `PUT /catalogs/{catalog}/schemas/{schema}`, are not seen.

**Serve the catalog to models.** Give the catalog a `connections` entry, with `managed: true`. Publisher
then sets the session's search path to the catalog's `main` after the attach, so `sales.table('orders')`,
which compiles to the bare table name, resolves: DuckDB never searches an attached catalog for an
unqualified name otherwise. `ducklakeConnection.readOnly` stays `true` (the default) unless you have
decided who may write through the connection. Its storage secret reaches only the `main`
schema's files; see [What the storage credential reaches](#what-the-storage-credential-reaches).

**Persist from the catalog into itself.** A `#(materialize)` source on that connection is a
database-tier build in it: it runs on a build-scoped session that attaches the catalog read-write under the
connection's name, writes its table into the catalog's `main` (or the schema its `name=` names, which must be
one the connection reads: `main` or a `readableSchemas` entry, else that source's build is refused), and is
served by the ordinary database binding. That session can write the catalog, so it runs only SQL Malloy
generated: a source carrying an `.sql()` source or a `sql_*` expression anywhere beneath it is refused, and so
is a table read from a file or URL (`lake.table('/x.csv')`), which that session would read with the catalog's
storage credential. Such a source, a `#(materialize)` source and a rollup included, is refused when the package
loads (`persist-not-built`, reason `managed_author_sql`) and answered live, rather than failing its
build. The session's attach reaches the whole catalog, so a build also reads only what the connection could
read itself: base tables, never a view (whose body is not held to the connection's scope), in a schema the
connection reads, each made only of data and delete files under the storage prefixes the connection's storage
secret was built with when it attached (`main` and the `readableSchemas` that existed then; a catalog writer
can register any file into a table with `ducklake_add_data_files`). A file path is matched byte for byte
against prefixes that end in `/`, so `main_evil/` never passes for `main/`, and a path with a `.` or `..`
segment, a backslash or a percent escape fails. A build that reads anything else, or SQL the check cannot
parse, is refused before anything is written.

**Meter it.** Each statement on a storage destination or a `managed` connection, and each admin-API load
or table PUT, emits one log record, `statement_usage`, and increments `publisher_statement_usage_total`. The
record names no sink; a log collector maps it. Its fields, each left out when the statement has none:

| Field | What it holds |
|---|---|
| `statement_id` | A UUID of the record's own, so a collector that delivers a record twice can count it once. |
| `environment` | The environment the statement ran in; empty for an admin load, table PUT or compaction. |
| `connection` | The connection or storage destination, by the name the environment gives it; the catalog's name for an admin load, table PUT or compaction. |
| `catalog` | The DuckLake catalog the statement ran on: the connection's `catalog.metadataSchema`, which is also the catalog's name on the admin API. It names the same catalog whatever a connection is called. |
| `surface` | `serve` (a model query or a notebook cell), `sql` (raw SQL on a `managed` connection) or `load` (an admin load, table PUT or compaction). |
| `package` | The package served or built. |
| `duration_ms` | Wall-clock milliseconds from the start of metering to the statement's settle: the wait for a DuckDB session **plus** the run. On a busy destination most of it can be the wait; `gate_wait_ms` and `exec_ms` split it. |
| `gate_wait_ms` | Of `duration_ms`, the time before the statement ran on its DuckDB session: everything before the first gate request (the connection lookup, a re-prepare, a cold open of the instance), plus each wait at the session's statement gate (DuckDB runs one statement at a time per session). A run that issues several statements sums them; acquires made in parallel inside one run add up their waits, capped at `duration_ms`. Left out, with the other fields below, when the statement ran on no DuckDB connection. |
| `exec_ms` | The rest of `duration_ms`, so `gate_wait_ms + exec_ms = duration_ms`. For a single statement it runs from the session's grant to the settle; a run of several statements also counts the JavaScript between them and the building of its result. It includes any wait for a worker of the process's native pool, which Publisher cannot see start: read it with `native_in_flight`. |
| `native_in_flight` | Blocking DuckDB native calls in flight across the process when the session was granted (the most seen, for a run of several statements). Approximate: a statement's run and its row fetch count as one call, and opening a native connection and the raw statements Publisher runs directly on an instance when it opens, shares or locks one are not counted. When it is at or above `native_pool`, `exec_ms` may include a wait for a native worker. |
| `native_pool` | The size of the native pool every blocking DuckDB call in the process runs on, as the runtime sizes it. Under Bun (the Docker image): `UV_THREADPOOL_SIZE` when it is an integer of at least 2, else `GOMAXPROCS` on the same terms, else the CPU count (which follows a container's CPU limit, rounded down) with a floor of 2. Under Node (`npx`): `UV_THREADPOOL_SIZE` as libuv reads it (its leading integer, clamped to 1–1024), else 4. Both are read from the environment when the process starts. |
| `instance` | An opaque number for the DuckDB instance the statement ran on, counted per process: two records of one `worker` with the same number ran on one instance. It names no path, catalog or credential. |
| `session` | An opaque number for the DuckDB session (connection) the statement ran on, counted per process like `instance`. Today each storage destination has one session per configuration generation. |
| `session_in_flight` | Statements already queued or running on that session when this one asked for it (the most seen, for a run of several statements). `0` means it did not queue. |
| `rows` | Rows returned or written, when the result reports a count. |
| `bytes_out` | UTF-8 bytes of the statement's result as Publisher serialized it for the caller, in the shape asked for: a model query's `result` (`serve`, full or compact; MCP's `execute_query` asks for compact), a notebook cell's `result`, raw SQL's `data` (`sql`). The envelope around it (the HTTP response's other fields, an MCP answer's metadata) is not counted. For Publisher's own MCP `execute_query`, it is the compact result the query returned to the tool, before the tool wraps it and trims rows to fit its size budget: the agent can receive fewer bytes than it counts. Absent on a build or a load, on a failed statement, and when a row or byte cap refused the result. The record of a statement that answered goes out once its result is serialized; `duration_ms` is still the statement's own. |
| `status` | `ok` or `error`. On `serve` or `sql`, `ok` without `bytes_out` means the statement ran but its result was never returned: a row or byte cap refused it (the caller got a 413), or a later step failed. A collector that counts completed answers should not count those. |
| `threads` | The `duckdb.threads` setting: the thread count a DuckDB instance of the process opens with. Left out under `off`, and when the cap could not be applied (a `@malloydata/db-duckdb` release that changed the internals Publisher patches, which Publisher logs at startup); a connection that sets its own `threads` is not reflected. |
| `worker` | The host name of the process that ran it: the pod's name in Kubernetes. |

A read of an extract's copy is recorded with `surface: "serve"` under its storage destination: `connection`
is the destination's configured name and `catalog` is the destination's own `catalog.metadataSchema`, the
catalog its attach was built from. Each statement is recorded once, under the one source it ran on. A table
served from a source's own connection (the database tier) runs on that connection and is recorded only when
the connection is `managed`.

A build is not recorded. Raw SQL on a `managed` connection is recorded when it runs; one refused
because it is not a single SELECT never ran and is not. A statement that fails is recorded too, with
`status: "error"`, since it spent the time; a collector that bills only completed work counts
`status: "ok"`.

The main API's storage-destination routes (`GET …/storageDestinations/{dest}/schemas/{schema}/tables`
and `POST …/fileCleanups`) were removed in 0.27.0: the admin API's catalog, table and snapshot resources
replace them. A table in a destination's build schema (its `destinationSchema`, or `main`
when it sets none) is dropped with `drop-storage-materialized-table` while a run record of a package names it
(an extract's generation, or a stored table an earlier release built there); the admin API's
`DELETE /catalogs/{catalog}/schemas/{schema}/tables/{table}` refuses it (`409 SCHEMA_IS_DESTINATION`, from
0.26.0; for a sync's schema, from 0.27.3) while an environment on that server holds the destination (or the sync), and drops one no run record names on an
admin-only listener (`role: admin`). A table in any other schema of the catalog is dropped with
that admin `DELETE`.

## Catalog-format compatibility

A DuckLake catalog records the on-disk **format version** it was written at. The `ducklake`
extension bundled with a given DuckDB engine attaches a bounded range of formats; a catalog outside
that range fails deep inside DuckDB with an opaque error.

This compatibility is a property of the **catalog format**, not the client that wrote it. Publisher
checks the format recorded at `ducklake_metadata.version` (e.g. `1.0`); the writing client is
recorded separately (`created_by`) and is never checked. A catalog written at a supported format by
a _newer_ DuckLake client still attaches — a client advances the catalog format only when it
genuinely breaks read-compatibility, not for a routine release.

Publisher derives the supported range from the **pinned DuckDB engine version**:

```
1.0  ≤  catalog format  ≤  (max format the pinned engine's ducklake extension attaches)
```

The lower bound is fixed at `1.0` — the 1.x DuckLake line does not attach older `0.x` catalogs
without an explicit in-place migration, which Publisher never performs in either attach mode
(`AUTOMATIC_MIGRATION` is never set). The upper bound moves with the engine.

This is derived from the engine on purpose. An enumerated "supported versions" list drifts silently
as the engine moves and has to be remembered on every bump; deriving the range from the pin keeps it
honest. A CI check fails the build if the pinned engine ever moves to a version whose maximum
catalog format has not been recorded, so the contract can't rot unnoticed.

**On a mismatch**, the runtime preflight produces a clear, actionable error — the format found, the
supported range, and a migration pointer — instead of an opaque engine failure. To attach a catalog
written at an older format, migrate it to a supported format with the DuckLake tooling first (see the
[DuckLake docs](https://ducklake.select/docs)); Publisher will not migrate it for you.

### The format of a catalog Publisher creates

From 0.32.0 Publisher creates its catalogs in format **1.1**, the format DuckDB 2.0's DuckLake creates.
0.30.x and 0.31.x read and write it too, and create format 1.0 by default. A server on DuckDB 1.5 (0.29.x
and older), or another tool on it, cannot attach a 1.1 catalog: if one must attach the catalogs you create,
set `PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT=1.0` (`ducklake.newCatalogFormat`), which every one of them reads
and writes.

It holds for each catalog Publisher creates: at the first read-write attach of a storage destination or a
`readOnly: false` connection that has a `bucketUrl`, and at the admin API's `POST /catalogs`. A catalog that
exists keeps its format, whatever the setting says. It is passed on that one `ATTACH` (`DUCKLAKE_VERSION`),
so an `ATTACH` in SQL of your own keeps DuckLake's default, 1.1; add `DUCKLAKE_VERSION '1.0'` to it if a
server on 0.29.x must read that catalog.

### What a 1.0 catalog does not hold

A format 1.0 catalog, which is what a server on DuckDB 1.5 made and what Publisher made by default before 0.32.0, takes
less than a 1.1 one:

- **Two column types.** An untyped `NULL` (alone, in a list, a struct or a map, or as an empty list) and a
  Parquet file's nanosecond UTC timestamp have types of their own in DuckDB 2.0. Publisher's builds,
  extracts and admin loads store them as DuckDB 1.5 did, in a catalog of either format: `INTEGER`, or
  `JSON` when the query reads a JSON file; and `TIMESTAMP WITH TIME ZONE`, with the digits past the
  microsecond cut. One difference is left: a `NULL` you write yourself in a query that reads a JSON file is
  stored as `JSON` too, where DuckDB 1.5 made it `INTEGER`; write `NULL::INTEGER` to keep that.
  SQL of your own that creates a table casts such a column itself.
- **Compaction** does not merge files written before a column was added with files written after it, as on
  DuckDB 1.5; a 1.1 catalog merges them. The rows are the same.
- **Macros** in SQL of your own: a parameter of a nested type, and a default that is not a plain constant,
  are refused, where DuckDB 1.5 took both.

A write the format refuses anyway fails with `The DuckLake catalog is format 1.0, which does not support …`
and writes nothing: cast the column to a type the catalog holds. `PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT`
does not help there, since it sets the format of new catalogs only.

## DuckDB extension provisioning

DuckLake needs several DuckDB extensions (`ducklake`, `postgres`, `aws`/`httpfs` for object storage).
The same provisioning applies to every DuckDB-backed connection (BigQuery, Snowflake, Postgres, and
cloud storage attachments), but it matters most here because DuckLake pulls in the widest set.

Publisher installs the extensions it needs **explicitly**, and controls whether the runtime may fetch
them from the network with the `PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY` environment variable:

- **`on-demand` (default)** — a missing extension is installed on first use. This is the right mode
  for local/standalone use, where a runtime `INSTALL` _is_ how you provision extensions. Behaviour is
  unchanged from earlier releases. (Publisher uses a plain `INSTALL`, which is local-first: it no-ops
  when the extension is already present, so a pre-provisioned/baked extension is never silently
  re-downloaded.)
- **`local-only`** — the server never runs `INSTALL` and disables DuckDB's implicit auto-install, so
  no code path reaches the network. Extensions already present on disk (however they were
  provisioned — a Docker image bake is one way) still load normally; a genuinely missing extension
  fails with a **loud, actionable error naming the extension and the policy**, rather than a silent
  fetch attempt. This is the mode for **air-gapped / pinned-image deployments**.

**`local-only` needs a pre-populated cache — pick your install route.** The bake runs during `build`
and writes to the DuckDB extension cache under `~/.duckdb/extensions/v<version>/<platform>/`, _not_
into the npm package. So an `npx` / `npm install` consumer starts with an **empty** cache and
genuinely needs a first-use `INSTALL` (i.e. `on-demand`) — raw `npx` cannot be made offline-safe.
`local-only` is offline-safe only where a platform-matched bake has already populated that cache: the
**published Docker image** (which copies the builder's cache into the final image) or a **from-source
`bun run build` on the target platform**. Air-gapped deployments should use one of those two routes.

Regardless of the policy, the DuckLake attach session disables DuckDB's _implicit_ auto-install for
itself — it only ever needs the curated set of extensions Publisher installs explicitly.

### Bundled extensions (what's available under `local-only`)

Publisher's published Docker image **bakes** a curated set of extensions at build time — they are
downloaded into the image's DuckDB extension cache during the build and copied into the final image —
so `local-only` works out of the box on that image with no network at runtime. The baked set is
exactly the extensions the server installs at runtime:

| Extension   | Kind      | Provides                                                                              |
| ----------- | --------- | ------------------------------------------------------------------------------------- |
| `httpfs`    | core      | HTTP(S) and S3/GCS/Azure object-storage access                                        |
| `aws`       | core      | AWS credential-chain resolution for S3                                                |
| `azure`     | core      | Azure Blob Storage access                                                             |
| `postgres`  | core      | Postgres connections, and the DuckLake Postgres catalog                               |
| `ducklake`  | core      | DuckLake catalog attach                                                               |
| `bigquery`  | community | BigQuery connections                                                                  |
| `snowflake` | community | Snowflake connections                                                                 |

In addition, DuckDB's **statically-linked built-ins** — `parquet`, `json`, `icu`, `core_functions`,
and `autocomplete` — are compiled into the engine, so they need no install and are always available
regardless of policy or network.

This baked set is defined in one place — the `EXTENSIONS` array in
[`packages/server/scripts/bake-duckdb-extensions.js`](../packages/server/scripts/bake-duckdb-extensions.js),
which mirrors the runtime install sites in `packages/server/src/service/connections/connection.ts`. The CI smoke
test loads every baked extension with the network disabled (`docker run --network none`), so the set
can't silently drift from what the server actually loads. On the **stock published image**, this is
what's pre-provisioned. Under `local-only` the boundary is not this list but **whatever signed
extensions are present in the DuckDB extensions directory on that host** — autoload stays on, so an
extension you place there out-of-band (e.g. running Publisher outside Docker, or in your own image)
also loads with no network. The network is the only thing `local-only` turns off; if you need an
extension that isn't present and can't pre-provision it, use `on-demand`.

See [configuration.md](configuration.md#environment-variables--cli-flags) for the `PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY` reference.

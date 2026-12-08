<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# BI tools reading Publisher's managed storage (design)

> **A design proposal. Nothing in it ships.** Every endpoint, annotation key, setting, code and
> component name below is a sketch until it is built, unless the text says it exists today. Phases
> and dependencies only, no estimates. It builds on [extracts](extracts.md),
> [materialization](materialization.md), [DuckLake connections](ducklake.md) and the
> [security posture](security-posture.md). Facts about outside projects were checked on 2026-12-08
> and carry their source in [Sources](#sources).
>
> **Open:** the questions in [section 10](#10-open-questions), each with a recommendation. Feedback
> is most useful there.

## 1. Goal

Let a BI tool (Power BI, Tableau, Looker, Omni) connect straight to the tables Publisher keeps in its
managed DuckLake storage, and query them with the tool's own SQL, without going through a Malloy
model.

The tables in scope are the ones Publisher writes and serves:

- an [extract](extracts.md)'s copy, built into a storage destination's `destinationSchema` as
  `<target>__x<hash>__g<generation>`;
- a stored source (`#(materialize)`, `#@ persist`, a `#(rollup)`) built into a `managed` DuckLake
  connection's own catalog ([connections.md](connections.md#a-managed-connection-writes-with-its-destinations-credentials)).

Why: a team that already reports in a BI tool wants the curated, refreshed tables a package defines
without re-modelling them in the tool, and without a second copy in another warehouse.

### Non-goals

- **Writes.** The endpoint is read-only. No DDL, no DML, no temporary tables a BI tool's extract
  feature would need beyond what a read-only session allows.
- **Malloy semantics over SQL.** A BI user gets tables and their columns, not a source's measures,
  joins, views or gates. Serving the semantic model to BI tools is a different design.
- **Tables in the author's own warehouse.** A `#(materialize)` table built in Snowflake, BigQuery or
  Postgres is already reachable by any BI tool with that warehouse's credentials. This design covers
  only the managed DuckLake catalog, which no BI tool can reach today.
- **Origins.** Nothing here exposes the tables an extract or a stored source reads from.
- **A gated table read past its gate.** See [section 6](#6-exposure-and-security).

## 2. What each BI tool needs

A BI tool reaches a database through a driver it ships, or through a connector the user installs.
For DuckDB data there are two ways in: the Postgres wire protocol, which every one of the four
tools speaks natively, and DuckDB's own drivers, which some can load.

| Tool | Postgres wire (built-in connector) | DuckDB driver | Notes |
|---|---|---|---|
| Power BI Desktop | PostgreSQL connector, GA, bundles Npgsql 4.0.17; Import and DirectQuery | DuckDB Power Query custom connector over the DuckDB ODBC driver (needs custom extensions enabled); MotherDuck now calls it legacy | Npgsql 4.1 and later are not supported by the connector, so the server must satisfy what Npgsql 4.0 asks of the catalog when it opens |
| Power BI Service | Same connector, through a cloud connection or an on-premises or VNet data gateway | Custom connector only through an on-premises gateway | |
| Tableau Desktop, Server | PostgreSQL connector | DuckDB JDBC driver plus the signed "DuckDB by MotherDuck" `.taco` connector | MotherDuck documents the JDBC route for these two |
| Tableau Cloud | PostgreSQL connector, with Require SSL | Only through Tableau Bridge, which MotherDuck now calls legacy | |
| Looker | PostgreSQL 9.5+ dialect (Supported, JDBC driver included) | None: DuckDB and MotherDuck are not in the original Looker dialect table | MotherDuck's guide requires `options=--compatibility-mode=looker`; without it "symmetric aggregate queries return incorrect results and PDT builds fail" |
| Omni | PostgreSQL connection: a user with `CONNECT`, `USAGE` on schemas and `SELECT` on tables; username and password; Omni's IP addresses allowlisted. An upload schema (`USAGE, CREATE`) is optional | A native MotherDuck connection (database, MotherDuck token, MotherDuck 0.10.2+), which reaches MotherDuck only, not a self-hosted DuckLake | Omni's docs name no catalog queries, and neither Omni nor MotherDuck documents Omni over MotherDuck's Postgres endpoint (MotherDuck's Omni page uses the native connection). Over a Postgres connection Omni writes Postgres-dialect SQL, which a DuckDB-backed server must accept; Duckgres's client suites do not include Omni. Unverified until phase 0 |

Two conclusions follow.

- **Postgres wire is the one way in that reaches all four tools, and all of their cloud forms.**
  Looker has no DuckDB route at all, and Omni's reaches MotherDuck only. Tableau Cloud and the Power
  BI Service reach a DuckDB driver only through a gateway or Bridge the customer runs. Omni and the
  cloud forms also connect from the vendor's network, so the endpoint must be reachable from there.
- **Speaking the protocol is the easy part; the catalog is the hard part.** Each tool introspects
  through `pg_catalog` and `information_schema` before it runs a query, and Looker's symmetric
  aggregates depend on Postgres functions behaving as Postgres does. PostHog's account of running a
  DuckDB-backed Postgres endpoint says it plainly: "each Postgres client expects its own niche
  behavior", and full compatibility was too costly to chase.

**Status of the evidence.** MotherDuck's Postgres endpoint is the existence proof that these tools
work against DuckDB over Postgres wire, and its docs are not consistent: the per-tool guides give
setup steps for Power BI (built-in PostgreSQL connector), Tableau Cloud and Looker, while its
third-party-tools page lists Tableau as "Planned" and Looker as "Planned, under evaluation".
Neither is a substitute for running the tools against our own endpoint, which is why
[phase 0](#9-phases) does exactly that.

## 3. The options

| | Option | What it is | Reaches | Catalog emulation | Maintenance and licence | Credentials a BI user holds | Names a BI user sees |
|---|---|---|---|---|---|---|---|
| A | **Postgres-wire sidecar over DuckDB** (Duckgres-style) | A separate process that speaks Postgres wire, runs DuckDB, and attaches the managed catalog read-only | All four tools, desktop and cloud | Whatever the server implements (below) | Depends on the server chosen (below) | A per-user endpoint login; never the catalog's or the bucket's | Whatever the sidecar exposes: stable views |
| B | **Direct DuckLake through the tool's DuckDB driver** | The BI tool's embedded DuckDB `ATTACH`es the catalog itself | Power BI Desktop, Tableau Desktop and Server; the cloud forms only through a gateway or Bridge; not Looker or Omni | DuckDB's own; no Postgres emulation needed | The DuckDB drivers and MotherDuck's connectors (MotherDuck calls both connectors legacy) | The catalog's Postgres role and the bucket's key, on every desktop | Physical names, every schema the role can read |
| C | **pg_duckdb** | Real Postgres with DuckDB's engine as an extension | All four tools, as real Postgres | Real Postgres catalogs, but DuckLake tables are not in them (probe below) | `duckdb/pg_duckdb`, MIT, v1.2.2 (2026-11-23), active | A Postgres login | Postgres views we create |
| D | **Quack** | DuckDB's own client-server protocol, shipped in DuckDB 2.0 | DuckDB clients only (CLI, Python, notebooks, DuckDB-Wasm) | Not applicable | DuckDB Labs, MIT; in DuckDB 2.0.0 (2026-10-21) and 2.0.1 (2026-11-20); supports querying DuckLake | A token; authorization allows everything unless the server's code replaces the callback, and there is no documented read-only mode | Whatever the server attaches |
| E | **MotherDuck's Postgres endpoint** | A hosted Postgres endpoint over MotherDuck databases | Per its docs, Power BI, Tableau and Looker; Omni connects to MotherDuck natively | Its own | Hosted service | A MotherDuck token | Its databases |

Option E is evidence, not a candidate: it serves databases in a MotherDuck account, so using it
would mean moving the catalog there. Option D is available today but does not reach BI tools, and its
shared-token, allow-everything defaults are no answer for end users as they stand; it is the later
answer for DuckDB-native users ([open question 10](#10-open-questions)).

### Postgres-wire servers for option A

| Server | Language | Licence | Activity (checked 2026-12-08) | Catalog emulation | Fit |
|---|---|---|---|---|---|
| **Duckgres** (PostHog) | Go | MIT | **Discontinued:** "As of October 8, 2026, PostHog is no longer developing duckgres", and issues and PRs are not reviewed. Last commit 2026-11-23. PostHog moved its warehouse off DuckDB (post of 2026-11-02) | The most complete found: `pg_class`, `pg_namespace`, `pg_attribute`, `pg_type`, `pg_database`, `pg_roles`, `pg_settings`, `information_schema` tables, columns, views and schemata, system functions, with the DuckLake variants sourced from `duckdb_tables()`/`duckdb_views()`; empty stubs for `pg_constraint`, `pg_policy` and others. Introspection query suites for Metabase, Grafana, Superset, Tableau, DBeaver, dbt; none for Power BI or Looker | DuckLake loaded by default; TLS required; statement timeout, session caps, login rate limiting; a read-only "project reader" mode enforced by its query gateway |
| **pgwire** | Rust | MIT / Apache-2.0 | Active: v0.43.0 on 2026-12-05 | None: a protocol library. `datafusion-postgres` adds a `pg_catalog` over DataFusion, not DuckDB; the DuckDB example moved to `pgwire-duckdb` (6 stars, last push 2025-12) | A base to build on, with the catalog written by us |
| **pg-gateway** (Supabase community) | TypeScript | MIT | Quiet: two commits in 2026 (both 2026-05-12, release-age protection), the rest 2024; "pre-1.0 so expect some breaking changes" | None: protocol lifecycle and auth hooks (cleartext, MD5, certificate; no SCRAM) | Same language as Publisher, but a protocol layer only |
| **Buena Vista** | Python | Apache-2.0 | Last commit 2024-12-06 | Some rewriting for DBeaver; not documented | Not maintained |
| **duckdb-pgwire** (`euiko/duckpg`, a DuckDB extension) | C++ | MIT | Last push 2024-11; "very experimental" | Not mentioned; simple query protocol only | Not viable |
| **go-duckpg** (`fantasticmao/go-duckpg`) | Go | MIT | v1.0.0-beta.1; last push 2026-11-05; no stars | None: its README says it implements neither `pg_catalog` nor the Postgres dialect. Cleartext password only (no SCRAM or MD5), optional TLS | Not viable |
| `ybrs/pgduckdb`, `yjhatfdu/duck_server` | Go | MIT | Last pushes 2024-01 and 2024-06; `duck_server` is a weekend project with no authentication | Neither mentions a catalog | Not viable |
| **pg_duckdb** (option C) | C/C++ (a Postgres extension) | MIT | Active | Real Postgres | See the probe |

**Does pg_duckdb read DuckLake?** Its docs do not mention DuckLake; a proof-of-concept DuckLake
table AM was closed and became a fork, `pg_ducklake` (relytcloud, MIT, v1.0.3 on 2026-10-19), which
keeps its own DuckLake catalog inside that Postgres rather than attaching one written elsewhere. We
probed it locally on 2026-12-08, in a throwaway container of the published image
`pgduckdb/pgduckdb:18-v1.2.2` (Postgres 18, pg_duckdb 1.2.2). The steps: `select
duckdb.install_extension('ducklake')`; in one `psql` session, `ATTACH 'ducklake:/tmp/lake/meta.ducklake'
AS lake (DATA_PATH '/tmp/lake/data')` through `duckdb.raw_query`, create `lake.orders` (10 rows) and
read it back with `duckdb.query`; then, in new sessions, read it without attaching, attach it
`(READ_ONLY)` and read it, select it as a Postgres relation, query `information_schema`, and create a
typed view over `duckdb.query(…)` and read it from a further new session. That probe found:

- `duckdb.install_extension('ducklake')` works, and `duckdb.raw_query($$ ATTACH 'ducklake:…' AS lake (READ_ONLY) $$)`
  attaches a catalog another client wrote. `duckdb.query($$ select … from lake.orders $$)` reads it.
- The attach lasts for **one backend session**. A new session fails with
  `Catalog Error: … schema "lake" does not exist`, and none of pg_duckdb's 28 `duckdb.*` settings
  runs SQL when a session's DuckDB instance starts.
- A DuckLake table is not a Postgres relation: `select * from lake.orders` fails, and
  `information_schema.tables` does not list it. A typed Postgres view over `duckdb.query(…)` does
  appear in `information_schema.columns` with Postgres types, but fails in any session that has not
  run the attach first.

So pg_duckdb gives BI tools real Postgres catalogs, but only over views whose backing attach every
session must run first. A BI tool opens its own sessions and cannot be relied on to run it (Tableau
has Initial SQL; Power BI's PostgreSQL connector documents no SQL run at session start). Making it work needs an attach hook in pg_duckdb,
or a wrapper we would own, and `duckdb.unsafe_allow_execution_inside_functions` suggests the
function route is one pg_duckdb discourages. It stays the fallback, with that gap stated.

## 4. Recommendation

**Option A: a read-only Postgres-wire sidecar attached to the managed DuckLake catalog.** It is the
only option that reaches all four tools and their cloud forms while keeping the catalog and bucket
credentials, and the physical names, inside a component Publisher controls.

- **A separate process, not part of the Publisher server.** It listens on its own port, holds its
  own DuckDB instance, and attaches the catalog `READ_ONLY` with a read-only catalog role and a
  read-only storage credential. A sidecar can be scaled, limited and restarted without touching
  serving, and its failure takes no package down.
- **Publisher owns what it exposes**: the exposure policy ([section 6](#6-exposure-and-security)),
  the stable names ([section 7](#7-naming)), and the manifest the sidecar reads them from. The
  sidecar decides nothing about which tables exist.
- **Credentials are per user and read-only**, issued by the control plane in the managed offering
  and listed by the operator in open source. Postgres wire cannot sit behind the HTTP gateway that
  fronts Publisher, so the sidecar authenticates its own connections
  ([open question 5](#10-open-questions)).

**What changed while checking the facts: Duckgres is discontinued.** PostHog stopped developing it
on 2026-10-08 and moved its warehouse off DuckDB. That does not change the architecture; it changes
what the production sidecar is built from. The plan is:

1. **Prototype on Duckgres unchanged** (MIT, still builds), because its catalog emulation is the
   most complete available and the prototype's whole question is whether the four tools'
   introspection passes.
2. **Choose the production base after the prototype** ([open question 4](#10-open-questions)):
   a fork of Duckgres trimmed to read-only standalone mode, which keeps its catalog work and its
   client test suites; or a server on pgwire (active, Rust) with a catalog we write, reusing
   Duckgres's MIT catalog views as the starting point. The recommendation is the fork, since the
   catalog is the expensive part, unless the prototype shows its code is too tied to PostHog's
   control plane to maintain.
3. **pg_duckdb is the fallback** if no wire server's catalog satisfies a tool that real Postgres
   would. Using it needs the per-session attach solved first.

**Option B is the simplest and is not recommended as the product path.** Handing a BI user the
catalog's Postgres role and the bucket's key puts both on every desktop that connects, shows every
schema the role can read under physical names that change on every rebuild, cannot reach Looker or Omni,
and reaches the cloud tools only through gateways the customer runs. It stays documented as what an
operator can already do by hand, with those costs stated.

## 5. How it fits together

```
BI tool ──Postgres wire, TLS──▶ sidecar ──READ_ONLY attach──▶ DuckLake catalog (Postgres) + data path
                                   ▲
                                   │ exposure manifest (poll)
                                   │
                              Publisher ── builds, binds, reclaims ──▶ same catalog
```

1. A package declares which of its extracts and stored tables are exposed
   ([section 6](#6-exposure-and-security)). The load checks each one.
2. On every bind (a build committed and bound, a new version loaded, a version archived),
   Publisher updates an **exposure manifest** per environment: for each exposed table, its stable
   name, the physical table it currently reads, its columns and types, and its `#(doc)` text.
   Sketch: `GET /api/v1/environments/{env}/exposures`.
3. The sidecar reads the manifest and keeps, in its own in-memory DuckDB database, one view per
   entry over the attached catalog: `CREATE OR REPLACE VIEW <package>.<name> AS SELECT <columns>
   FROM lake.<destinationSchema>.<physical>`, with `COMMENT ON` from the `#(doc)` text so the BI
   tool shows descriptions.
4. A BI user's session sees only those views. Everything else the attach could reach is refused
   ([section 6](#6-exposure-and-security)).

The views live in the sidecar, not in the DuckLake catalog, so Publisher's build path never writes
anything for BI, and a view never outlives the manifest that defined it.

The sidecar's DuckDB must attach the catalog's format: it pins a DuckDB whose `ducklake` extension
covers the formats Publisher's pinned engine writes ([catalog-format compatibility](ducklake.md#catalog-format-compatibility)),
and refuses to start otherwise.

## 6. Exposure and security

### Who may connect

A named person or a named service account, each with its own credential. No shared credential, and
no credential that reaches more than the views granted to it. In the managed offering the control
plane issues, rotates and revokes them, mapped from the organization's identity provider. In open
source the operator lists them in the sidecar's config as `${VAR}` secrets, with the same attributes.

Everyone who connects is trusted with every row of every view granted to them, unless the view is
filtered per credential ([below](#gated-tables)). That differs from today's raw-SQL route, and on
purpose. Publisher hides none of its own tables from raw SQL on a connection: a caller of that route
holds the connection's own credentials in the same environment, the copy was approved, and the
gateway decides who reaches the route (closed [#2313](https://github.com/malloydata/publisher/pull/2313);
[security posture](security-posture.md#operating-model-a-microservice-behind-your-gateway)). A BI
user is a different audience: an end user, with narrower credentials that see only what was chosen
for them. Both rules hold at once.

### The network

**The sidecar's port is reachable from the internet in most deployments.** Tableau Cloud, the Power
BI Service's cloud connection, Looker and Omni connect from the vendor's network, not the customer's.
Omni, for one, documents allowlisting its IP addresses. The only ways
to keep the port private are the vendor's own relays: an on-premises or VNet data gateway for Power
BI, Tableau Bridge for Tableau Cloud, and a customer-hosted Looker. Postgres wire also cannot pass
through Publisher's HTTP gateway. So the sidecar is the first Publisher component that faces callers
nobody in front of it has authenticated, and it must hold on its own: TLS required, SCRAM only, login
rate limiting, an IP allowlist where the tool has fixed ranges, and nothing reachable before
authentication but the startup handshake.

### Read-only

Read-only holds at three layers, each on its own:

- the catalog role the sidecar attaches with can only read, and the storage credential only reads
  the data path;
- the attach is `READ_ONLY`, and the DuckDB instance is locked after setup (sketch:
  `enable_external_access=false`, `lock_configuration=true`, no extension install or load), as
  Publisher already locks a storage destination's instance before serving from it;
- every statement is checked before it runs: one `SELECT` (or the catalog queries a tool sends),
  naming only views granted to the credential and the emulated catalog. Anything else is refused,
  including the attached catalog by name, `duckdb_*` functions, `read_parquet` and other table
  functions, `ATTACH`, `SET` beyond the session settings tools send, `COPY` and `AT (VERSION => …)`.

The statement check is not optional. DuckDB has no per-object grants: a session that can read a view
over `lake.x` can read `lake.x` itself unless the statement is refused, so the check is what keeps a
BI user to the views. Publisher already does this for a managed connection's SQL
([ducklake.md](ducklake.md#what-the-storage-credential-reaches)), and the sidecar needs the same rule
in its own language.

**The emulated catalog lists only the views granted to the credential.** Duckgres's DuckLake variant
builds `pg_class` and `pg_namespace` from `duckdb_tables()` and `duckdb_views()`, which would list
every `lake.*` table under its physical name, other packages' included. The sidecar's catalog views
filter to the credential's grants, and so do `information_schema`, the `pg_*` stubs that return
rows, and the size and statistics functions. Phase 0 checks this for each tool's catalog queries.

### Which tables

**A gate belongs to a source, not to the data.** `#(authorize)`, `#(access_filter)` and `#(secure)`
givens apply only when a query runs through the model, entering the gated source. An extract of a
gated source holds every row; its gates apply per caller over the copy
([extracts.md](extracts.md#gates-on-an-extracts-source)). A stored table of a gated source holds
every caller's rows ([security posture](security-posture.md#row-level-access-rows-are-protected-the-schema-is-not)).
So "the exposed source's own chain has no gate" is not enough. Two ungated sources that pass it
still hand gated rows to a BI user:

- an ungated source that reads a gated extract's copy by table name (`credible.table('orders')`),
  with its own `#(extract)` or `#(materialize)` on top;
- a second, ungated source over the same origin table as a gated one, in the same package or
  another.

The rule has to follow the data. An exposure is admitted only when all of these hold (sketch codes,
each an error that fails the load and names the cause):

1. **Declared** with `expose=true` on the `#(extract)` or `#(materialize)` (sketch):

   ```malloy
   #(extract) into="credible.orders" freshness.max="1d" expose=true
   #(carries) ["sales.internal", "none"]
   source: orders is pg.table('public.orders') -> { select: id, account_id, amount }
   ```

2. **Ungated, by data and not by source** (`expose-gated`). Every physical relation the table reads,
   transitively (each origin table, each `.sql()` text with its connection's identity, each upstream
   copy), is compared with the relations every gated source in the environment reads. Any overlap
   refuses the exposure, naming the gated source. This reuses what an extract's address already
   computes (its reads, by connection identity; [extracts.md](extracts.md#the-tables-name)) and the
   tables a stored source's build reads. It is checked again whenever any package in the
   environment loads, so a gated source added later withdraws an exposure that was admitted
   earlier, with a warning on both packages.
3. **On the published surface** (`expose-not-published`). A source that `index.malloy` or
   `explores` leaves off the package's surface
   ([discovery-and-access.md](discovery-and-access.md)) cannot be exposed: curation already said no
   caller reaches it.
4. **Classified** (`expose-unclassified`). The load does not know the access policy
   ([classification.md](classification.md)), so it cannot judge which classes may leave. It requires
   the exposed source to declare `#(carries)`, and the existing `#(carries)` check then refuses a
   field that carries a class not on the list, or no class. The manifest lists each column's
   classes, so the grant below is made knowing them. `#(carries)` is in preview and does not close
   every path ([its known gaps](classification.md)); here it reads only the target's output fields,
   which is the narrow case.
5. **Granted by the operator.** `expose=true` is the author's offer; the operator's grant decides
   which credentials see which exposed tables (sketch: a `bi.grants` list in the environment's
   config, or the control plane in the managed offering). Nothing is visible to a credential until
   it is granted. An author alone can never publish data to an outside audience.

Also unexposed, whatever the gates: **pair and multi-lane tables** of an `inline=` join_many
([materialization.md](materialization.md#the-served-copy-materialization-v2)). A parent counted with
`count(*)` instead of `WHERE __parent_row` is counted once per child, and a BI user who never read
that page gets wrong numbers with no error.

Rule 2 is the strict reading, and it refuses tables an operator might reasonably share (a source
gated only by `#(authorize)` for one audience, where a BI user is in that audience). That is what
per-credential views are for, and it is [open question 2](#10-open-questions).

### Gated tables

The database can enforce the table's own policy, per credential. The sidecar serves a gated table
through a per-credential view: `#(authorize)` decides whether the credential gets the view at all,
and the `#(access_filter)` becomes a `WHERE` with the givens fixed on the credential when it is
issued (the credential's attributes, as the gateway's givens are a caller's today). Only gates that
compile to a row predicate over stored columns qualify, and every gated source over the same data
(rule 2) must admit the credential and contribute its filter. Anything else stays refused.

This is a capability, so it belongs in open-source Publisher: the compile of a gate into a
per-credential predicate, and the sidecar's filtered views, with the operator listing each
credential's attributes in config. The managed offering only issues credentials whose attributes
come from the identity provider. It is a later phase, after the ungated path has users.

### Audit: the access record

The sidecar writes one [access record](access-record.md) per statement it runs or refuses, in the
same format: `event: access`, the credential's user as the caller, `decision: "ungated"` (or
`filtered` for a per-credential view), the views read, `rowCount`, `durationMs`, and an outcome for
a refusal. Sketch: a new `route: "bi"` so a record can be told from the raw-SQL route's. Catalog
introspection queries are counted, not recorded one by one, or a single Power BI refresh writes
hundreds of lines.

### Limits on query cost

A BI tool in DirectQuery or live mode sends a query per visual per interaction, and a user can
write any `SELECT`. **Power BI Import reads each table whole**, and a Tableau extract or a Looker
cache warm can too, so a cap on rows returned would break the mode that costs least to serve
afterwards. The sidecar therefore limits by time and bytes, not rows:

- statement time (Duckgres's `-statement-timeout` is unbounded by default; here a default is set);
- bytes read from object storage and bytes returned, per statement and per credential per hour;
- memory and threads of its DuckDB instance, as Publisher's `duckdb.destinationMemoryLimit` and
  `duckdb.destinationThreads` do for a destination;
- sessions per credential and in total, and the queue behind them;
- the catalog's Postgres backends, which each running statement holds one of
  ([configuration.md](configuration.md), `duckdb.sessionsPerDestination`).

A row cap stays available as a per-credential setting, for a credential that only ever runs
DirectQuery. The access record carries the `storageRead` figures where the sidecar can read them, as
an extract's access record does, which is what a per-credential byte budget is metered from.

### Changes to security-posture.md

When this ships, [security-posture.md](security-posture.md) gains a section for the sidecar:

- it authenticates its own connections (SCRAM over TLS), the one Publisher component that does;
- its port is usually internet-reachable, because cloud BI tools connect from their vendor's
  network; the private alternatives are the vendors' gateways and Bridge;
- a BI user reads every row of a view granted to them, unless it is a per-credential view; rule 2
  above is what keeps a gated source's rows out;
- what the statement check refuses, and that the emulated catalog lists only granted views;
- `#(carries)` is a review aid here as elsewhere, not an enforcement boundary.

## 7. Naming

A BI user sees **declared names, as stable views over the current generation, never physical
names**. A physical name such as `orders__x3f9c0e1d2a4b5c6d__g3` changes on every rebuild, and an old
one disappears when its generation is reclaimed, so a report built on it breaks on the next refresh.

| Postgres level | Is | Example |
|---|---|---|
| database | the environment | `prod` |
| schema | the package | `sales` |
| view | the declared name: an extract's `into=` table part; a `#(materialize)` `name=` table part, else the source's name; a persisted view `<source>_<view>`; a rollup its readable-name segment | `orders` |

So `credible.orders` extracted in package `sales` of environment `prod` is `prod`, schema `sales`,
view `orders`. Two packages can each expose `orders`. Two exposures in one package that would take
one view name fail the load (sketch code: `expose-name-collision`).

- **Which generation.** The view reads the generation the package's `latest` version is bound to,
  and moves only when `latest` binds a new one. It never points at a generation that is built but
  not bound ([open question 6](#10-open-questions)).
- **Columns** are the target's output fields under their Malloy names, which are already plain
  identifiers.
- **A removed exposure** drops the view at the next manifest version. A report built on it fails
  with "relation does not exist", which is the honest answer.

### Consistency

- **One snapshot per session.** A BI dashboard joins and compares several views, so they must agree.
  Each manifest version records, per view, the physical table and the DuckLake snapshot it was bound
  at. The sidecar pins a session to the manifest version current when the session starts, and
  re-pins it only between statements outside a transaction, so the queries of one refresh see one
  version. A view over a write-once generation (every extract generation, full or incremental) needs
  nothing more; a view over a stored table that a refresh writes in place reads `AT (VERSION =>
  <snapshot>)` from the manifest, which the statement check allows in the sidecar's own view
  definitions and refuses in a user's SQL.
- **Manifest lag is safe, not instant.** The sidecar long-polls the manifest (sketch:
  `?since=<version>`) and reports the version it serves. Until it moves, its views read the
  previous generation, which still exists. Publisher's reclaimer keeps every generation and snapshot
  that a version any sidecar still serves, or any session still pins, refers to, plus the sidecar's
  statement timeout. So lag costs freshness by at most one poll, and never a query.
- **Columns are a contract.** An Import model, a Tableau extract and a Looker explore all fix the
  columns they read. The manifest records each view's columns and types. A new version that adds a
  column changes the view in place. One that removes, renames or retypes a column fails the load
  (sketch: `expose-contract-changed`, naming the column), unless the author changes the exposed
  name, which publishes a new view and drops the old one, on purpose
  ([open question 11](#10-open-questions)).

## 8. Open source and the managed offering

The split follows the placement rule: capability in open-source Publisher, reliability and
operations in the managed offering.

| Open-source Publisher | Managed offering |
|---|---|
| `expose=`, its load checks (`expose-gated`, `expose-not-published`, `expose-unclassified`, `expose-name-collision`, `expose-contract-changed`) and the column contract | Issuing, rotating and revoking per-user credentials, with attributes mapped from the identity provider |
| The exposure manifest, its endpoint, and reclaim that honours what sidecars serve | The public endpoint: TLS certificates, DNS, load balancing across sidecars, connection draining |
| The sidecar itself: read-only attach, statement check, filtered catalog, session pinning, limits, access record | Scaling sidecars per organization, and per-organization limits |
| Grants and a static credential list with attributes, for a single-node deployment | Grants managed in the control plane |
| Per-credential filtered views for gated tables, when built | Usage metering on the access records |

PostHog's experience is the reason the endpoint operations sit on the managed side: Postgres
connections are long-lived, hard to load-balance, and harder to scale than HTTP.

## 9. Phases

**Phase 0: prototype against the four tools.** Duckgres, unchanged, in read-only mode, attached to
a managed DuckLake catalog that holds a few extract and stored tables, with hand-written views in
the sidecar's database. Run:

- Power BI Desktop, PostgreSQL connector, Import and DirectQuery; Power BI Service through a cloud
  connection;
- Tableau Desktop and Tableau Cloud, PostgreSQL connector, live and extract;
- Looker, PostgreSQL 9.5+ dialect, a model with a fan-out join so symmetric aggregates run, without
  PDTs;
- Omni, PostgreSQL connection with no upload schema: schema and column discovery, a topic with a
  join and a fan-out measure, a date-truncated time series and a filter on a string. Omni names no
  catalog queries in its docs, so log what it sends, and every Postgres-dialect function in the SQL
  it generates that DuckDB rejects or reads differently.

For each: does it connect, list schemas, views and columns with the right types, show the view's
comment, list nothing but the granted views (no `lake.*` table in any catalog query's answer), and
return correct numbers, Power BI Import of a large table within the byte and time limits, including Looker's symmetric aggregates checked against a
Malloy query of the same data. Record every catalog query each tool sends. Alongside, check
option B with Tableau's DuckDB `.taco` and Initial SQL, to document what it costs; and if a tool
fails on catalog emulation, retry it on pg_duckdb with a hand-run attach to see whether real Postgres
catalogs fix it.

Exit: which of the four tools pass, the catalog queries each one needs, and the production base chosen
([open question 4](#10-open-questions)).

**Phase 1: the exposure declaration and the manifest** (open source). `expose=`, its load checks,
the column contract, the manifest built on bind with its versions and snapshots, its endpoint, and
reclaim that keeps what a sidecar serves. Depends on extracts' binding ([extracts.md](extracts.md))
and on the `/api/v1` surface ([publisher-v1.md](publisher-v1.md)) for the endpoint's shape.

**Phase 2: the production sidecar** (open source). The chosen base, read-only at all three layers,
the statement check, the catalog filtered to granted views, session pinning, the views from the
manifest, grants, limits, the access record, a static credential
list, and the catalog-query suites from phase 0 as its tests. Depends on phases 0 and 1.

**Phase 3: the managed endpoint.** Credential issuance and revocation, the public endpoint, scaling,
metering. Depends on phase 2.

**Phase 4, only on demand: gated tables through per-credential views** (open source; the managed
offering maps credential attributes from identity). Depends on phase 2.

**Later: Quack for DuckDB-native clients.** Quack ships in DuckDB 2.0 and reads DuckLake, so the
blocker is not availability but its defaults: a shared token, and authorization that allows
everything. A Quack front would use the server's authentication and authorization callbacks to
check the same per-user credentials and apply the same statement check and grants, over the same
manifest and views. Depends on phase 2.

## 10. Open questions

1. **Who may connect: people, service accounts, or both?** Recommendation: both, each with its own
   credential; never a shared one, since the access record names the credential.
2. **Which tables: the strict data-level rule, or gated ones the database enforces?** The rule must
   follow the data, since a gate belongs to a source: an ungated source over a gated extract's copy,
   or over the same origin table as a gated source, would otherwise leak. Recommendation: in the
   first release, refuse any table whose reads overlap any gated source's in the environment
   (`expose-gated`), and require an operator grant per table besides the author's `expose=`;
   per-credential filtered views later, in open source, only for row-predicate gates. The open part
   is whether the overlap check, or the operator grant alone, should be the line for a source gated
   only by `#(authorize)`.
3. **Opt-in per declaration, or everything ungated by default?** Recommendation: opt-in
   twice. The author's `expose=true` puts the offer in the model, where a review sees it; the
   operator's grant decides which credentials see it, since exposure is a decision about an
   audience the author does not own.
4. **Production base: a Duckgres fork, a pgwire server, pg-gateway, or pg_duckdb?** Recommendation:
   decide on phase 0's evidence; lean to a fork of Duckgres trimmed to read-only standalone mode,
   since catalog emulation is the costly part and it has the most of it. pg-gateway matches
   Publisher's language but is a quiet pre-1.0 protocol layer with no catalog.
5. **The sidecar authenticates its own connections, which nothing else in Publisher does. Accept
   that, or require a Postgres-aware proxy in front?** Recommendation: accept it for the sidecar
   alone, with SCRAM over TLS, and state it in [security-posture.md](security-posture.md): Postgres
   wire cannot pass through the HTTP gateway, and cloud BI tools reach the port from their vendors'
   networks, so the gateway's job moves into the sidecar for this one port. The managed offering
   issues the credentials; the sidecar only checks them.
6. **Which version's generation does a view read?** Recommendation: the `latest` version's bound
   generation only. A schema per version can come later if a BI user needs to pin one.
7. **Expose stored tables on a managed connection's catalog as well as extracts?** Recommendation:
   yes, both, under the same `expose=` rule; they sit in the same catalog and BI users do not care
   which mechanism wrote a table.
8. **Looker PDTs need a writable scratch schema.** Recommendation: not supported; the endpoint stays
   read-only, and Looker runs without PDTs.
9. **Record every catalog introspection query in the access record?** Recommendation: no; count
   them per session, record each data statement.
10. **When to offer Quack?** It shipped in DuckDB 2.0.0 (2026-10-21) and supports querying DuckLake.
    Recommendation: after phase 2, as a second front on the same sidecar, with per-user
    authentication and the statement check in its callbacks; never with its default shared token
    and allow-everything authorization. Until then DuckDB-native users can use option B by hand.
11. **A column removed, renamed or retyped between generations: refuse the load, or publish a
    versioned view?** Recommendation: refuse (`expose-contract-changed`), with additive changes
    allowed in place; an author who means to break the contract changes the exposed name. Keeping an
    old view alive beside a new one would need the old generation kept and refreshed, which is a
    second copy.

## Sources

- DuckDB, "Quack: the DuckDB remote protocol" (2026-05-12): <https://duckdb.org/2026/05/12/quack-remote-protocol>;
  <https://duckdb.org/quack/> ("Quack supports querying DuckLake"); the 2.0 extension page
  <https://duckdb.org/docs/2.0/core_extensions/quack>; DuckDB releases v2.0.0 (2026-10-21) and v2.0.1
  (2026-11-20) on GitHub. Built on HTTP; a token, generated at start-up by default; an authorization
  callback that allows everything unless replaced.
- MotherDuck, Postgres endpoint: <https://motherduck.com/docs/sql-reference/postgres-endpoint/>;
  third-party tools: <https://motherduck.com/docs/getting-started/interfaces/third-party-tools/>;
  Power BI Desktop: <https://motherduck.com/docs/integrations/bi-tools/powerbi/powerbi-desktop/>;
  Tableau: <https://motherduck.com/docs/integrations/bi-tools/tableau/>;
  Looker: <https://motherduck.com/docs/integrations/bi-tools/looker/looker-core/>;
  Power BI custom connector (legacy): <https://motherduck.com/docs/integrations/bi-tools/powerbi/powerbi-custom-connector/>.
- Microsoft, Power Query PostgreSQL connector: <https://learn.microsoft.com/en-us/power-query/connectors/postgresql>.
- Google, Looker dialects: <https://docs.cloud.google.com/looker/docs/dialects>.
- Omni, Postgres connection: <https://docs.omni.co/connect-data/setup/postgres>; MotherDuck connection:
  <https://docs.omni.co/connect-data/setup/motherduck>; MotherDuck's Omni page:
  <https://motherduck.com/docs/integrations/bi-tools/omni/>.
- MotherDuck, DuckDB Tableau connector: <https://github.com/MotherDuck-Open-Source/duckdb-tableau-connector/>;
  DuckDB Power Query connector: <https://github.com/motherduckdb/duckdb-power-query-connector>.
- Duckgres: <https://github.com/PostHog/duckgres>, its compatibility matrix
  `docs/postgres-compatibility.md`, and the discontinuation notice in its README.
- PostHog, "Why we're moving our warehouse off DuckDB" (2026-11-02): <https://posthog.com/blog/moving-off-duckdb>.
- pgwire: <https://github.com/sunng87/pgwire>; datafusion-postgres: <https://github.com/datafusion-contrib/datafusion-postgres>.
- pg-gateway: <https://github.com/supabase-community/pg-gateway>.
- Buena Vista: <https://github.com/jwills/buenavista>.
- go-duckpg: <https://github.com/fantasticmao/go-duckpg>.
- duckdb-pgwire: <https://github.com/euiko/duckpg>; `ybrs/pgduckdb`: <https://github.com/ybrs/pgduckdb>;
  `duck_server`: <https://github.com/yjhatfdu/duck_server>.
- pg_duckdb: <https://github.com/duckdb/pg_duckdb>, its extensions doc, and issue #830 (the DuckLake
  proof of concept); pg_ducklake: <https://github.com/relytcloud/pg_ducklake>.
- The pg_duckdb probe: our own, run locally on 2026-12-08 in a throwaway `pgduckdb/pgduckdb:18-v1.2.2`
  container against a DuckLake catalog on a local data path; steps in [section 3](#3-the-options).
- Repository activity, licences and release dates: the GitHub API, 2026-12-08.

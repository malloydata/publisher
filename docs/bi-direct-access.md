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
> **Open:** the questions in [section 13](#13-open-questions), each with a recommendation. Feedback
> is most useful there.

## 1. Goal

Let a BI tool (Power BI, Tableau, Looker, Omni) connect straight to the tables Publisher keeps in
its managed DuckLake storage, and query them with the tool's own SQL, without going through a Malloy
model.

The tables in scope are the ones Publisher writes and serves:

- an [extract](extracts.md)'s copy, built into a storage destination's `destinationSchema` as
  `<target>__x<hash>__g<generation>`;
- a stored source (`#(materialize)`, `#@ persist`, a `#(rollup)`) built into a `managed` DuckLake
  connection's own catalog
  ([connections.md](connections.md#a-managed-connection-writes-with-its-destinations-credentials)).

Why: a team that already reports in a BI tool wants the curated, refreshed tables a package defines
without re-modelling them in the tool, and without a second copy in another warehouse.

### Non-goals

- **Writes.** The endpoint is read-only. No DDL, no DML, no temporary tables a BI tool's extract
  feature would need beyond what a read-only session allows.
- **Malloy semantics over SQL.** A BI user gets tables and their columns, not a source's measures,
  joins or views; a source's gates reach the table only as predicates the sidecar enforces.
  Serving the semantic model to BI tools is a different design.
- **Tables in the author's own warehouse.** A `#(materialize)` table built in Snowflake, BigQuery or
  Postgres is already reachable by any BI tool with that warehouse's credentials. This design covers
  only the managed DuckLake catalog, which no BI tool can reach today.
- **Origins.** Nothing here exposes the tables an extract or a stored source reads from. They
  appear in this design only as what an exposed copy is traced back to, to compare it with gated
  sources ([section 9](#which-tables)).
- **A gated table read past its gate.** A gated table is served only with its gates enforced on
  it ([section 6](#6-enforcement-inside-duckdb)).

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
[phase 0](#12-phases) does exactly that.

## 3. The options

| | Option | What it is | Reaches | Catalog emulation | Maintenance and licence | Credentials a BI user holds | Names a BI user sees |
|---|---|---|---|---|---|---|---|
| A | **Postgres-wire sidecar over DuckDB** (Duckgres-style) | A separate process that speaks Postgres wire, runs DuckDB, and attaches the managed catalog read-only | All four tools, desktop and cloud | Whatever the server implements (below) | Depends on the server chosen (below) | A per-user endpoint login; never the catalog's or the bucket's | Whatever the sidecar exposes: stable views |
| B | **Direct DuckLake through the tool's DuckDB driver** | The BI tool's embedded DuckDB `ATTACH`es the catalog itself | Power BI Desktop, Tableau Desktop and Server; the cloud forms only through a gateway or Bridge; not Looker or Omni; no gate enforced | DuckDB's own; no Postgres emulation needed | The DuckDB drivers and MotherDuck's connectors (MotherDuck calls both connectors legacy) | The catalog's Postgres role and the bucket's key, on every desktop | Physical names, every schema the role can read |
| C | **pg_duckdb** | Real Postgres with DuckDB's engine as an extension | All four tools, as real Postgres | Real Postgres catalogs, but DuckLake tables are not in them (probe below) | `duckdb/pg_duckdb`, MIT, v1.2.2 (2026-11-23), active | A Postgres login | Postgres views we create |
| D | **Quack** | DuckDB's own client-server protocol, shipped in DuckDB 2.0 | DuckDB clients only (CLI, Python, notebooks, DuckDB-Wasm) | Not applicable | DuckDB Labs, MIT; in DuckDB 2.0.0 (2026-10-21) and 2.0.1 (2026-11-20); supports querying DuckLake | A token; authorization allows everything unless the server's code replaces the callback, and there is no documented read-only mode | Whatever the server attaches |
| E | **MotherDuck's Postgres endpoint** | A hosted Postgres endpoint over MotherDuck databases | Per its docs, Power BI, Tableau and Looker; Omni connects to MotherDuck natively | Its own | Hosted service | A MotherDuck token | Its databases |

Option E is evidence, not a candidate: it serves databases in a MotherDuck account, so using it
would mean moving the catalog there. Option D is available today but does not reach BI tools, and
its shared-token, allow-everything defaults are no answer for end users as they stand; it is a later
front on the same policy for DuckDB-native users ([section 12](#12-phases)).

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
duckdb.install_extension('ducklake')`; in one `psql` session, `ATTACH
'ducklake:/tmp/lake/meta.ducklake' AS lake (DATA_PATH '/tmp/lake/data')` through `duckdb.raw_query`,
create `lake.orders` (10 rows) and read it back with `duckdb.query`; then, in new sessions, read it
without attaching, attach it `(READ_ONLY)` and read it, select it as a Postgres relation, query
`information_schema`, and create a typed view over `duckdb.query(…)` and read it from a further new
session. That probe found:

- `duckdb.install_extension('ducklake')` works, and `duckdb.raw_query($$ ATTACH 'ducklake:…' AS lake
  (READ_ONLY) $$)` attaches a catalog another client wrote. `duckdb.query($$ select … from
  lake.orders $$)` reads it.
- The attach lasts for **one backend session**. A new session fails with
  `Catalog Error: … schema "lake" does not exist`, and none of pg_duckdb's 28 `duckdb.*` settings
  runs SQL when a session's DuckDB instance starts.
- A DuckLake table is not a Postgres relation: `select * from lake.orders` fails, and
  `information_schema.tables` does not list it. A typed Postgres view over `duckdb.query(…)` does
  appear in `information_schema.columns` with Postgres types, but fails in any session that has not
  run the attach first.

So pg_duckdb gives BI tools real Postgres catalogs, but only over views whose backing attach every
session must run first. A BI tool opens its own sessions and cannot be relied on to run it (Tableau
has Initial SQL; Power BI's PostgreSQL connector documents no SQL run at session start). Making it
work needs an attach hook in pg_duckdb, or a wrapper we would own, and the setting
`duckdb.unsafe_allow_execution_inside_functions` suggests the function route is one pg_duckdb
discourages. It stays the fallback, with that gap stated.

## 4. Recommendation

**Option A, with the gates enforced inside DuckDB on the table itself.** A read-only sidecar speaks
Postgres wire to BI tools, attaches the managed DuckLake catalog read-only, and serves each exposed
table under its declared name. A gated table is not refused: it carries its gates, compiled to
predicates, and the sidecar's DuckDB applies them to every statement before bind. The pieces:

- **An enforcement layer inside DuckDB**, a grammar extension on DuckDB 2.0's PEG parser that
  decides and rewrites each statement before it is bound. `hugr-lab/duckdb-acl` already does this
  ([section 6](#6-enforcement-inside-duckdb)); phase 0 decides whether to fork and pin it or to
  write our own the same way.
- **A storage boundary inside DuckDB**: one DuckDB instance per credential, its file access confined
  to the granted tables' generation folders, then locked ([section 7](#7-the-storage-boundary)).
- **A policy document** that Publisher's facts produce: for each exposed table, its virtual name,
  the physical generation it maps to, its compiled predicates, its columns and classes, and the
  grants ([section 8](#8-the-policy-document)).
- **Fronts that only authenticate and bind.** Postgres wire for BI tools first; Quack and Arrow
  Flight SQL later. A front authenticates a credential and binds its connection to that credential's
  role before any client SQL runs. Enforcement does not depend on the front, so every front shares
  one policy, and the sidecar keeps no statement check of its own.
- **Credentials are per user and read-only**, issued by the control plane in the managed offering
  and listed by the operator in open source. Postgres wire cannot sit behind the HTTP gateway that
  fronts Publisher, so the sidecar authenticates its own connections
  ([open question 5](#13-open-questions)).

**The fallback, until phase 0 proves the layer fails closed: refuse gated tables.** If the layer
cannot be shown to refuse what it cannot decide (an unknown function, an unparsed statement, a
statement on an unbound connection, a policy it cannot load), the first release serves only
exposures no gated source overlaps, as this design first proposed, and enforcement waits for a layer
that does.

**The Postgres-wire server.** Duckgres was discontinued on 2026-10-08, and PostHog moved its
warehouse off DuckDB. Its catalog emulation is still the most complete found, so the prototype uses
it unchanged. With the enforcement layer, that emulation must sit on the layer's role-filtered
listings, not on `duckdb_tables()` directly. The production base is a trimmed fork of Duckgres, or a
pgwire-based server ([open question 4](#13-open-questions)); a Go fork adds a toolchain and an owner
to a TypeScript project. pg_duckdb remains the fallback only if no wire server's catalog satisfies a
tool, and needs its per-session attach solved first ([section 3](#3-the-options)).

**Option B is the simplest and is not recommended as the product path.** Handing a BI user the
catalog's Postgres role and the bucket's key puts both on every desktop that connects, shows every
schema the role can read under physical names that change on every rebuild, cannot reach Looker or
Omni, enforces no gate, and reaches the cloud tools only through gateways the customer runs. It
stays documented as what an operator can already do by hand, with those costs stated.

## 5. How it fits together

```
BI tool ─Postgres wire, TLS─▶ front ─binds role─▶ DuckDB per credential
                                                 (acl rewrite, allowed_directories, locked)
                                                   │ READ_ONLY attach at a pinned snapshot
                                                   ▼
                             DuckLake catalog (Postgres, or a read replica) + data path
                                                   ▲ builds, binds, reclaims
Publisher workers ─per-version facts─▶ controller ─policy document─▶ sidecar
```

1. A package declares which of its extracts and stored tables are exposed. Each Publisher worker
   computes, per package version, the facts the policy needs ([section 8](#8-the-policy-document))
   and reports them with the build plan.
2. A **controller** joins those facts across the tenant: which gated sources overlap which
   exposures, what predicates each exposed table carries, which credentials hold which grants. In
   the managed offering it is the Credible control plane, from its binding records; on a single node
   it is Publisher itself, over its own packages.
3. The controller publishes the **policy document**, versioned. The sidecar long-polls it.
4. For each credential the sidecar keeps one DuckDB instance: the catalog attached `READ_ONLY` at a
   pinned snapshot, the policy loaded into the enforcement layer, file access confined to that
   credential's granted generations, then locked. The front binds each client connection to the
   credential's role before any client SQL.

The sidecar's DuckDB must attach the catalog's format: it pins a DuckDB whose `ducklake` extension
covers the formats Publisher's pinned engine writes ([catalog-format
compatibility](ducklake.md#catalog-format-compatibility)), and refuses to start otherwise. The
enforcement layer needs DuckDB 2.0; Publisher's own engine is pinned at 1.5 today, so the two are
pinned separately and the catalog format is what they share.

## 6. Enforcement inside DuckDB

### What DuckDB and DuckLake give, and what they do not

DuckDB 2.0 core has no `GRANT` and no row security. DuckLake 1.1 (released 2026-10-21 with DuckDB
2.0) leaves access control to the catalog database's grants and the storage paths; its docs describe
reader and writer roles and storage policies, and roles in DuckLake itself are named a priority for
DuckLake 2.0. Neither restricts what a session that has attached the catalog may read.

DuckDB 2.0 does let an extension extend the parser. Its PEG parser takes **grammar extensions**,
switched on per connection by the local setting `active_grammar_extensions` (default `[shell]`), and
a global `allow_parser_override_extension` (default `DEFAULT`) lets an extension's `parser_override`
take a statement's text instead. Both settings are in 2.0's configuration reference; the APIs an
extension uses to register either are not documented, so they are internal and a patch release may
change them. That is a reason to pin.

`hugr-lab/duckdb-acl` builds access control as a grammar extension, for DuckDB 2.0.1. It is MIT,
was created 2026-08-19, has three stars, one tag (`pre-platform-split`) and no release, and was
active on 2026-12-08. Until that day it used `parser_override`; its spec 200 (stage 4b merged
2026-12-08) replaced the override with grammar rules: no `parser_override` is registered, acl's
grammar is put in each connection's `active_grammar_extensions` as the connection opens (and again
after a statement that cleared it), and `allow_parser_override_extension` stays `DEFAULT`. From its
README, security model and settings:

- a policy catalog of roles, grants and **virtual objects** mapped to physical ones (a virtual
  catalog, schema and table resolved to `phys.schema.table`);
- **row-level predicates** on a table grant, with claims filled from the session by
  `acl_claim('<name>')`, and **column masks**;
- a **default-deny function gate**: a function or macro is refused unless a granted category holds
  it. `read_parquet` and the other readers, and `stats`, `pragma_*` and the `duckdb_*` listings it
  does not substitute, are in categories no role has until granted; `ducklake_*`, `query`, `quack_*`
  and the scanners' `*_query` functions are in a never set no grant reopens; an operator's own macro
  is in no category, so refused, until it is put in one;
- **listings replaced** by the principal's own: `information_schema.tables|columns|schemata`,
  `duckdb_tables`, `duckdb_views` and the rest show only what the role may read;
- a principal may `SET` only `TimeZone` and `Calendar`, and only on a session (a door's bound
  connection, or `ACL SESSION`); a gateway's connection bound with `acl_bind_role` is not a session,
  so there it may `SET` nothing. Never anything that changes name resolution, what is read, or what
  a statement costs (`search_path`, `file_search_path`, `enable_external_access`, `threads`);
- doors of its own: an Arrow Flight SQL server and an embedded Quack server, each binding a client's
  connection to a session (`acl_bind_role` binds a gateway's connection).

### Its trust boundary, and how the sidecar holds it

The layer's own model says it: "an unprefixed query runs natively and unrestricted in every mode".
The trust boundary is the connection. So:

- only the sidecar's front ever opens a connection, and it binds each one to the credential's role
  (`acl_bind_role`, or our equivalent) before reading a byte of client SQL, and checks that
  `active_grammar_extensions` lists `acl_bound` on it (binding swaps acl's ordinary grammar, `acl`,
  for `acl_bound`). A bound connection fails closed: acl refuses any statement its grammar did not
  decide. The hazard is a connection the front has not bound, which runs SQL natively;
- the policy and every setting are written before the bind, then `lock_configuration` is set. In
  DuckDB 2.0.1 a locked instance refuses any change to `lock_configuration`, `allowed_directories`,
  `enable_external_access`, `allow_parser_override_extension` and `active_grammar_extensions` (`SET`
  and `RESET` alike), so no client can switch the grammar off (probed locally, below). There is no
  `disable_peg_parser()` in 2.0.1 to worry about: the call is a catalog error;
- the lock also refuses `SET TimeZone`, and acl refuses every `SET` on a connection bound with
  `acl_bind_role`. A BI driver's startup sends several (`TimeZone`, `DateStyle`,
  `extra_float_digits`, `search_path` or a current schema, `application_name`, as startup parameters
  or `SET` statements). The front answers or emulates the harmless ones itself and never passes them
  to DuckDB. The time zone is a credential setting (UTC by default), set on the credential's
  instance before locking: the front acknowledges a request for that zone, and **refuses a request
  for any other zone** with an error naming the credential's zone, rather than acknowledging a zone
  the instance does not use, which would show every `timestamptz` value in the wrong zone. Phase 0
  tests each driver's whole startup handshake against that. `search_path` stays settable after the
  lock, which does not matter: acl refuses it from a principal, and even set natively it changes
  only how a name resolves, never what the grants and the folder allowlist let a statement read;
- the instance belongs to one credential ([section 7](#7-the-storage-boundary)), so a failure of the
  rewrite cannot reach another credential's files.

**Probed locally on DuckDB 2.0.1** (2026-12-08, the Python package, no acl loaded): after
`allowed_directories` was set to one folder, `enable_external_access=false` and
`lock_configuration=true`, every `SET` or `RESET` above failed with "the configuration has been
locked", `SET search_path` succeeded, `CALL disable_peg_parser()` failed as an unknown function, a
`read_parquet` outside the folder failed with a permission error, and **`COPY … TO` a file inside
the folder succeeded** ([section 7](#7-the-storage-boundary)).

### Compiling gates

A gate belongs to a source, not to the data, so an exposed table carries the gates of **every**
gated source that reads the same data ([section 9](#9-which-tables-and-whose-gates)).

- **`#(authorize)` is decided per credential, at grant time.** The controller evaluates each
  overlapping source's `#(authorize)` with the credential's attributes as givens, through
  Publisher's own compiler. A credential that any of them denies gets **no grant** for the table, so
  it cannot see or read it, as Malloy would deny it; it is never given a predicate that silently
  returns no rows where Malloy would refuse. Re-evaluated whenever the gates, the grant or the
  attributes change.
- **`#(access_filter)`, and a `where:` that reads a `#(secure)` given**, become a row predicate over
  the stored table's own columns. Givens are not always scalars: a multi-valued given is a
  `filter<string>` holding a Malloy filter expression such as `Footwear, Outerwear`
  ([givens.md](givens.md)), so the predicate cannot be a fixed template over `acl_claim(…)`. It is
  compiled **per credential by Publisher's own compiler**, with that credential's attribute values
  as the givens, into the SQL Malloy would run, and the policy document carries that SQL as the
  credential's row predicate for the table. A predicate over scalar givens only may instead be one
  template with `acl_claim(…)`, when conformance shows the two agree.
- A gate that does not compile to the table's columns (it reads a column the table does not store,
  goes through a join the table does not inline, or calls something with no SQL form) **refuses that
  exposure** (reason `gate_not_compilable`), and only that one.

**Stricter than any one source.** With several overlapping gated sources, a credential reads the
table only if every `#(authorize)` admits it, and then only the rows that **every** row predicate
admits. That is stricter than querying any one of those sources through Malloy, by design: the table
cannot tell which source a reader came through. The doc for an exposure lists the sources whose
gates it carries, so a BI user who sees fewer rows than a Malloy query of one source knows why.

**The predicate must mean exactly what the model means**: each given's type, the filter expression's
syntax, `NULL` handling (a `NULL` given, a `NULL` column, an empty filter), string collation and
case, and the time zone of a timestamp comparison. Conformance cases name, for each exposed table,
**the gated source they compare against**: for each overlapping source and a grid of attribute
values, the rows that source returns through Malloy with those givens; the sidecar must return
exactly the intersection of those results, and a credential one source denies must have no grant
([section 8](#conformance)).

### Metadata leaks

Rewriting statements does not hide catalog metadata. Names, row counts and per-file min/max stay
readable past the rewrite unless the functions that read them are refused, and per-file min/max can
reveal a value a row predicate hides. duckdb-acl's own security model says `stats()` "reports the
physical table's min/max and distinct count" over a row-filtered table, and keeps it out of every
role's default. For a row-filtered exposed table the policy **denies** `stats()`, the DuckLake
metadata functions and the `meta` listings it does not substitute, rather than documenting the
leak. Phase 0 lists what binder errors and `EXPLAIN` reveal too.

## 7. The storage boundary

There are no cloud-scoped tokens: the boundary is inside DuckDB.

- **One DuckDB instance per credential**, holding that credential's pin and sharing no secret with
  another credential's instance.
- **File access confined, then locked.** `allowed_directories` is set to the folders of the
  generations the credential is granted, then `enable_external_access=false`, then
  `lock_configuration=true`. Once locked, none of these can be changed in that instance. There is no
  ambient cloud identity: the storage secret is scoped to the data path, and nothing falls back to a
  host role ([ducklake.md](ducklake.md#what-the-storage-credential-reaches)).
- **Probed locally** by the managed-service team (a DuckLake catalog with data inlining at 0): with
  those settings, a read of another table through the attach, a `read_parquet` of its files, and a
  glob of the data path were all refused.
- **Writes are not stopped by the allowlist.** `allowed_directories` admits writes as well as reads:
  on DuckDB 2.0.1 a `COPY … TO` a file inside an allowed folder succeeds. So the storage credential
  is **read-only** at the bucket (on a local data path, the folders are mounted read-only), and the
  policy refuses `COPY` and every other statement that writes a file.
- **A new pin needs a new instance.** The allowlist names the pinned generations' folders and is
  locked, so moving a credential to a new document version opens a new instance with the new
  allowlist and retires the old one once its statements finish ([section
  11](#11-naming-and-consistency)).
- **Data inlining stays 0** on every schema an exposed table lives in. Inlined rows sit in the
  catalog database, where neither the folder allowlist nor the bucket reaches. Publisher already
  records 0 on every catalog it creates and warns on one that records more; an exposure in a schema
  with inlining above 0 is refused (reason `inlining_on`).

**Residuals**, for [security-posture.md](security-posture.md): enforcement is in-process, so a bug
in DuckDB or the layer is a bug in the boundary; and catalog metadata (names, row counts, per-file
min/max) stays readable past the rewrite except where the functions are denied (above).

## 8. The policy document

### What Publisher reports

Each Publisher worker reports, **per package version, with its build plan**, facts computable from
that version alone:

- each exposure's and each gated source's **origin relations**: connection identity plus the fully
  qualified, resolved name (catalog, schema, table, after the connection's default schema, search
  path and case folding), with the version's own copies (extracts, stored tables, rollups, chained
  extracts) expanded to their origins and joins counted as reads; a read that cannot be resolved is
  reported as undetermined;
- whether each source is **gated, and why** (which `#(authorize)`, `#(access_filter)` or `where:` on
  a `#(secure)` given);
- the **compiled predicates** over each exposed table's columns, or why one does not compile;
- each exposed table's **columns, types and classes**;
- **local refusal reasons** (not published, unclassified, a pair table, a contract change).

### What the controller computes

A fleet has no worker holding every package, so the overlap is joined where the binding records are.
The controller:

- joins exposures to gated sources by origin relation, **across the tenant** (the organization):
  every environment and package of the tenant, on every worker;
- attaches to each exposed table the predicates of every overlapping gated source, or refuses the
  exposure when one does not compile;
- judges a package that **failed to load by its last good version's reads**; only a package that has
  **never** loaded is treated as possibly gated over every connection it declares, refusing
  exposures that share one;
- resolves **grants** to credentials;
- publishes the document, versioned, with each exposed table's virtual name, its physical generation
  and snapshot, its predicates, its columns and classes, and the grants.

In the managed offering the controller is the Credible control plane. On a single node it is
Publisher, over its own packages. The document is published as a **schema** (a JSON Schema in this
repo), with its source URL, how the sidecar verifies a credential, and where it reports its pins all
configurable, so the same sidecar runs under either.

### Conformance

The cases live in this repo and run in both repos: given a set of per-version facts, the document a
controller must produce; and for each compiled predicate, the Malloy-versus-sidecar row comparison
above. A controller that is not Publisher passes the same cases.

## 9. Which tables and whose gates

### Who may connect

A named person or a named service account, each with its own credential and attributes (the givens a
gateway would set for that person). No shared credential. The managed offering issues, rotates and
revokes them from the identity provider; in open source the operator lists them in the sidecar's
config as `${VAR}` secrets.

This differs from today's raw-SQL route, on purpose: a caller of that route holds the connection's
own credentials, and the gateway decides who reaches it (closed
[#2313](https://github.com/malloydata/publisher/pull/2313);
[security posture](security-posture.md#operating-model-a-microservice-behind-your-gateway)). A BI
user is an end user, with a credential that reads only granted tables, through their gates.

### The network

**The sidecar's port is reachable from the internet in most deployments.** Tableau Cloud, the Power
BI Service's cloud connection, Looker and Omni connect from the vendor's network; Omni, for one,
documents allowlisting its addresses. The private alternatives are the vendors' relays (a Power BI
gateway, Tableau Bridge, a customer-hosted Looker). So the front holds on its own: TLS required,
SCRAM only, login rate limiting, an IP allowlist where a tool has fixed ranges, and nothing
reachable before authentication but the startup handshake. **Egress:** a Power BI Import refresh, a
Tableau extract or a Looker cache warm reads whole tables out to the vendor's network, and that
transfer is billed as egress by the cloud the data path and the sidecar run in.

### Which tables

A gate belongs to a source, not to the data. An ungated source that reads a gated extract's copy by
table name, or a second ungated source over the same origin table as a gated one, would hand gated
rows to a BI user if only the exposed source's own chain were checked. So an exposed table **carries
the predicates of every gated source that reads the same data**, as the controller finds them.

**Gated, defined.** A source is gated when a query entering it must satisfy something that depends
on the caller: an `#(authorize)` or `#(access_filter)` on its `extend`/`->` chain, or a `where:` (on
the chain, or in a joined source it reads) on a `#(secure)` given. A `where:` on a given that is not
`#(secure)` does not count, since a caller may set it to anything.

**Overlap, defined.** Two sources overlap when their origin relations meet: copies expanded to their
origins on both sides and transitively, joins counted as reads (a gate never follows a join), names
resolved and fully qualified, `.sql()` reduced to the tables its SQL names, by parse. A read that
cannot be resolved, or one through a connection with no identity (a DuckDB connection with
`setupSQL`), refuses the exposure. What this cannot see: another tenant's or another server's
packages, the sources behind a `publisher` proxy (its identity is compared, the remote's sources are
not), and views defined inside the warehouse. An operator whose gated data is reachable that way
must not grant the exposure.

**Outcomes.** Every check is about whether a valid exposure can be served, so a failed one
**refuses that exposure** and never fails the package load; the package carries a warning (sketch:
`expose-not-served`, with a reason). Only what is wrong in the author's text fails the load: a
malformed `expose=` (`expose-invalid`) and two exposures that take one view name
(`expose-name-collision`). An exposure is served when:

1. **Declared** with `expose=true` on the `#(extract)` or `#(materialize)` (sketch):

   ```malloy
   #(extract) into="credible.orders" freshness.max="1d" expose=true
   #(carries) ["sales.internal", "none"]
   source: orders is pg.table('public.orders') -> { select: id, account_id, amount }
   ```

2. **Every overlapping gate compiles** to the table's columns (else `gate_not_compilable`), and no
   read is undetermined (`reads_undetermined`, `connection_unidentified`).
3. **On the published surface** (`not_published`): a source that `index.malloy` or `explores` leaves
   off ([discovery-and-access.md](discovery-and-access.md)) cannot be exposed.
4. **Classified** (`unclassified`): the load does not know the policy
   ([classification.md](classification.md)), so the exposed source must declare `#(carries)`, which
   holds every field to its list. The document lists each column's classes for the grant.
5. **Its column contract holds** (`contract_changed`; [section 11](#11-naming-and-consistency)).
6. **Not a pair or multi-lane table** of an `inline=` join_many
   ([materialization.md](materialization.md#the-served-copy-materialization-v2)), which a BI user
   would count wrong.
7. **Data inlining is 0** in its schema (`inlining_on`).
8. **Granted.** `expose=true` is the author's offer; the operator's grant decides which credentials
   see it. A grant never overrides a refusal. Whether a grant names a package's exposures or a
   single source's table is open ([open question 12](#13-open-questions)); the rules above hold
   either way.

**Withdrawal.** An exposure that stops being served (a new overlapping gate that does not compile, a
failed check, a revoked grant, the author removing it) is withdrawn after one poll of the policy
document, without waiting for a credential's pin ([section 11](#11-naming-and-consistency)). The
warning reaches the **grant's owner** (the operator or the control plane's grant record), not only
the exposing package, since that owner's users are the ones whose reports break.

### Audit: the access record

The sidecar writes one [access record](access-record.md) per statement it runs or refuses, in the
same format: `event: access`, the credential's user as the caller, the tables read, `rowCount`,
`durationMs`, an outcome for a refusal, and the existing `decision` values: `open` for a table no
gate overlaps, `admitted` for one whose overlapping gates are only `#(authorize)` (decided at grant
time), and `filtered` for one with a row predicate. `ungated` stays raw SQL's. Sketch: `route:
"bi"`. Catalog queries are counted per session, not recorded one by one.

### Limits on query cost

Power BI Import reads each table whole, and a Tableau extract or a Looker cache warm can too, so a
cap on rows would break the mode that costs least afterwards. The sidecar limits by time and bytes:
statement time; bytes read from object storage and bytes returned, per statement and per credential
per hour; each instance's memory and threads; sessions per credential and in total. **Catalog
backends are capped in total** across every per-credential instance, not only per session, since
each instance's attach and each running statement holds Postgres backends of the catalog. A row cap
stays available per credential, for one that only runs DirectQuery.

### Changes to security-posture.md

When this ships, [security-posture.md](security-posture.md) gains a section for the sidecar:

- it authenticates its own connections (SCRAM over TLS), the one Publisher component that does, and
  its port is usually internet-reachable;
- gates are enforced in-process, by a grammar extension that rewrites a statement before bind; a
  connection the front has not bound is unrestricted, so only the front opens one;
- the storage boundary is `allowed_directories` and a locked configuration in a per-credential
  instance, with no ambient cloud identity;
- catalog metadata stays readable past the rewrite except where the functions are denied, and
  row-filtered tables deny them;
- `#(carries)` is a review aid here as elsewhere, not an enforcement boundary.

## 10. Open source and the managed offering

The split follows the placement rule: capability in open-source Publisher, reliability and
operations in the managed offering.

| Open-source Publisher | Managed offering |
|---|---|
| `expose=` and its checks; per-version facts with the build plan; compiling gates to predicates | Issuing, rotating and revoking per-user credentials, with attributes from the identity provider |
| The policy document's schema and the conformance cases | The controller across a tenant's fleet, from the control plane's binding records |
| A single-node controller over its own packages | Grants managed in the control plane |
| The sidecar: fronts, enforcement layer (fork or our own), per-credential instances, storage boundary, pins, limits, access record | The public endpoint: TLS, DNS, load balancing, connection draining; scaling sidecars per organization |
| Reclaim and snapshot expiry that honour pins | BI on a catalog read replica; usage metering on the access records |

PostHog's experience is the reason the endpoint operations sit on the managed side: Postgres
connections are long-lived, hard to load-balance, and harder to scale than HTTP.

## 11. Naming and consistency

A BI user sees **declared names, never physical ones**. A physical name such as
`orders__x3f9c0e1d2a4b5c6d__g3` changes on every rebuild and disappears when reclaimed.

| Postgres level | Is | Example |
|---|---|---|
| database | the environment | `prod` |
| schema | the package | `sales` |
| table | the declared name: an extract's `into=` table part; a `#(materialize)` `name=` table part, else the source's name; a persisted view `<source>_<view>`; a rollup its readable-name segment | `orders` |

Each is a **virtual table** in the enforcement layer, mapped to the generation the package's
`latest` version is bound to, never to a generation built but not bound. Columns are the target's
output fields under their Malloy names.

- **A new pin is a new instance.** The folder allowlist is locked, so a credential adopts a new
  document version by opening a new instance with the new generations' folders; its old instance
  serves running statements until they finish, then closes.
- **One pin per credential, shared by its sessions.** A dashboard compares several tables, and Power
  BI and Tableau refresh over parallel sessions, so the pin belongs to the credential's instance,
  not to a session. The instance adopts a newer document only when none of its statements is running
  and none has for a quiet interval (sketch: 60 s), or when the pin reaches a maximum age (sketch: 1
  h). The limit, stated: a refresh that pauses past the quiet interval, or runs past the maximum
  age, can read two versions. A pin names DuckLake snapshots, and a stored table that a refresh
  changes in place (an incremental range replace or merge, in place from 0.22.0,
  [materialization.md](materialization.md#incremental-refresh)) is read `AT (VERSION =>
  <snapshot>)`, so the snapshot pin is load-bearing there, not only for extracts' write-once
  generations.
- **Reclaim and expiry honour pins.** The sidecar reports the pins it holds. Publisher's reclaimer
  and DuckLake snapshot expiry keep every generation and snapshot a reported pin names, plus the
  statement timeout. Where something other than Publisher drives reclaim or expiry, it needs the pin
  report too, and expires by an explicit list of snapshots, never by age alone.
- **A read replica is safe at a pin.** A pinned snapshot reads the same on a catalog read replica as
  on the primary, so the sidecar may attach a replica, adopting a new pin only once the replica has
  replicated that snapshot. Credible will run BI on a read replica.
- **Lag is safe, not instant.** Additive changes (a new generation, a new column, a new table) wait
  for the next pin. A **withdrawal** does not: after one poll of the document the instance drops the
  table and refuses statements naming it, mid-refresh. A long-poll returns as soon as a version
  exists, so the bound is a reconnect after a dropped poll (sketch: 5 s); an instance that has not
  heard from the controller for longer than a maximum (sketch: 30 s) refuses every statement until
  it has.
- **Columns are a contract.** An Import model, a Tableau extract and a Looker explore fix their
  columns. A change that adds a column changes the table in place. One that removes, renames or
  retypes a column refuses that exposure (`contract_changed`) and keeps the package loading, until
  the author restores the column or changes the exposed name. It is checked at load and again at
  bind, since an upstream type change surfaces only when a build reads it.

## 12. Phases

**Phase 0: prototype.** Two questions, answered together.

- *Does enforcement hold?* duckdb-acl, pinned, over a Postgres-catalog DuckLake on `gs://` and on
  `s3://`, one instance per credential with `allowed_directories` and the lock. Check that it fails
  closed (unknown functions and macros, unparsed statements, an unbound connection, a policy it
  cannot load, `COPY` and other writes), that acl's grammar is active on every connection opened
  after `lock_configuration` (the lock refuses `active_grammar_extensions` changes, and acl adds its
  grammar as each connection opens), that the lock holds the grammar and the file settings, and what
  `stats()`, `EXPLAIN`, binder errors and the DuckLake metadata functions reveal about a
  row-filtered table. Test each BI driver's whole startup handshake (`TimeZone`, `DateStyle`,
  `extra_float_digits`, `search_path` or current schema, and whatever else it sends) against a
  bound, locked instance, with the front answering the harmless ones. Run the predicate conformance
  cases. Then decide: fork and pin duckdb-acl, or write our own grammar extension. Until this
  passes, the fallback is to refuse gated tables.
- *Do the tools work?* Duckgres unchanged, its catalog emulation on the layer's filtered listings
  and its `pg_catalog` macros granted explicitly (acl refuses a macro in no category), in front of
  that instance, with Power BI Desktop (Import and DirectQuery) and the Service, Tableau Desktop and
  Cloud (live and extract), Looker (PostgreSQL 9.5+, a fan-out join for symmetric aggregates, no
  PDTs) and Omni (PostgreSQL connection, no upload schema). For each: connect, list schemas, tables
  and columns with the right types, list nothing ungranted, return correct numbers checked against
  Malloy, complete an Import of a large table within the limits, and record the catalog queries and
  the sessions a refresh opens.

**Phase 1: facts, predicates and the document** (open source). `expose=`, the per-version facts with
the build plan, gate compilation, the document's schema, the single-node controller, the conformance
cases. Depends on extracts' binding ([extracts.md](extracts.md)) and the `/api/v1` surface
([publisher-v1.md](publisher-v1.md)).

**Phase 2: the sidecar** (open source). The production Postgres-wire front, the chosen enforcement
layer, per-credential instances with the storage boundary, pins and their report, reclaim and expiry
that honour pins, limits, the access record. Gated tables are served from here, with `#(authorize)`
and row predicates both. Depends on phases 0 and 1.

**Phase 3: the managed endpoint.** The tenant-wide controller in the control plane, credential
issuance, grants, the public endpoint, BI on a catalog read replica, metering. Depends on phase 2.

**Later: more fronts.** Quack (shipped in DuckDB 2.0.0, reads DuckLake) and Arrow Flight SQL, for
DuckDB-native and ADBC clients, binding connections to the same roles over the same policy. Depends
on phase 2.

## 13. Open questions

1. **Who may connect: people, service accounts, or both?** Recommendation: both, each with its own
   credential and attributes; never a shared one.
2. **Gated tables: enforce, or refuse?** Recommendation: enforce, with each exposed table carrying
   the predicates of every overlapping gated source, and refuse only a gate that does not compile to
   its columns; no operator override. Refuse every gated table until phase 0 proves fail-closed.
3. **Opt-in?** Recommendation: twice, the author's `expose=true` and the operator's grant.
4. **Postgres-wire base: a Duckgres fork, a pgwire server, or pg-gateway?** Recommendation: decide
   on phase 0; lean to a trimmed Duckgres fork for its catalog work, weighing that a Go fork adds a
   toolchain and an owner.
5. **The sidecar authenticates its own connections.** Recommendation: accept it, SCRAM over TLS, and
   state it in security-posture.md; the port is usually internet-reachable.
6. **Enforcement layer: fork and pin duckdb-acl, or our own grammar extension?** Recommendation:
   decide on phase 0. Forking takes a young project's whole surface (three stars, no release, its
   mechanism changed from `parser_override` to a grammar extension on 2026-12-08); our own takes
   only what the policy document needs. Either way the registration API is undocumented, so pin
   DuckDB.
7. **Which version's generation does a table read?** Recommendation: `latest`'s bound generation.
8. **Stored tables as well as extracts?** Recommendation: yes, under the same rules.
9. **Looker PDTs need a writable schema.** Recommendation: not supported.
10. **Record every catalog query?** Recommendation: no; count them per session.
11. **A column removed, renamed or retyped?** Recommendation: refuse that exposure, never the
    package load; check at load and at bind.
12. **Does a grant name a package's exposures or a single source's table?** Open. The control plane
    may model grants on sources (for example with OpenFGA); the policy document carries grants per
    table either way, so the choice is the grant's owner's.

## Sources

- duckdb-acl: <https://github.com/hugr-lab/duckdb-acl>, its README and
  `website/docs/security.md` and `serving.md`; GitHub API for its dates and releases.
- duckdb-acl spec 200, "connection principal", stages 4a and 4b (the grammar, no override):
  `specs/200-connection-principal/spec.md` on its main branch, 2026-12-08.
- DuckDB 2.0 configuration reference (`allow_parser_override_extension`,
  `active_grammar_extensions`, `lock_configuration`, `allowed_directories`):
  <https://duckdb.org/docs/2.0/configuration/overview>.
- The DuckDB 2.0.1 lock probe: our own, run locally on 2026-12-08 with the `duckdb==2.0.1` Python
  package; steps in [section 6](#6-enforcement-inside-duckdb).
- DuckLake access control: <https://ducklake.select/docs/stable/duckdb/guides/access_control>.
- DuckDB, "Quack: the DuckDB remote protocol" (2026-05-12):
  <https://duckdb.org/2026/05/12/quack-remote-protocol>; <https://duckdb.org/quack/> ("Quack
  supports querying DuckLake"); the 2.0 extension page
  <https://duckdb.org/docs/2.0/core_extensions/quack>; DuckDB releases v2.0.0 (2026-10-21) and
  v2.0.1 (2026-11-20) on GitHub. Built on HTTP; a token, generated at start-up by default; an
  authorization callback that allows everything unless replaced.
- MotherDuck, Postgres endpoint: <https://motherduck.com/docs/sql-reference/postgres-endpoint/>;
  third-party tools: <https://motherduck.com/docs/getting-started/interfaces/third-party-tools/>;
  Power BI Desktop: <https://motherduck.com/docs/integrations/bi-tools/powerbi/powerbi-desktop/>;
  Tableau: <https://motherduck.com/docs/integrations/bi-tools/tableau/>; Looker:
  <https://motherduck.com/docs/integrations/bi-tools/looker/looker-core/>; Power BI custom connector
  (legacy): <https://motherduck.com/docs/integrations/bi-tools/powerbi/powerbi-custom-connector/>.
- Microsoft, Power Query PostgreSQL connector:
  <https://learn.microsoft.com/en-us/power-query/connectors/postgresql>.
- Google, Looker dialects: <https://docs.cloud.google.com/looker/docs/dialects>.
- Omni, Postgres connection: <https://docs.omni.co/connect-data/setup/postgres>; MotherDuck
  connection: <https://docs.omni.co/connect-data/setup/motherduck>; MotherDuck's Omni page:
  <https://motherduck.com/docs/integrations/bi-tools/omni/>.
- MotherDuck, DuckDB Tableau connector:
  <https://github.com/MotherDuck-Open-Source/duckdb-tableau-connector/>; DuckDB Power Query
  connector: <https://github.com/motherduckdb/duckdb-power-query-connector>.
- Duckgres: <https://github.com/PostHog/duckgres>, its compatibility matrix
  `docs/postgres-compatibility.md`, and the discontinuation notice in its README.
- PostHog, "Why we're moving our warehouse off DuckDB" (2026-11-02):
  <https://posthog.com/blog/moving-off-duckdb>.
- pgwire: <https://github.com/sunng87/pgwire>; datafusion-postgres:
  <https://github.com/datafusion-contrib/datafusion-postgres>.
- pg-gateway: <https://github.com/supabase-community/pg-gateway>.
- Buena Vista: <https://github.com/jwills/buenavista>.
- go-duckpg: <https://github.com/fantasticmao/go-duckpg>.
- duckdb-pgwire: <https://github.com/euiko/duckpg>; `ybrs/pgduckdb`:
  <https://github.com/ybrs/pgduckdb>; `duck_server`: <https://github.com/yjhatfdu/duck_server>.
- pg_duckdb: <https://github.com/duckdb/pg_duckdb>, its extensions doc, and issue #830 (the DuckLake
  proof of concept); pg_ducklake: <https://github.com/relytcloud/pg_ducklake>.
- The pg_duckdb probe: our own, run locally on 2026-12-08 in a throwaway
  `pgduckdb/pgduckdb:18-v1.2.2` container against a DuckLake catalog on a local data path; steps in
  [section 3](#3-the-options).
- Repository activity, licences and release dates: the GitHub API, 2026-12-08.

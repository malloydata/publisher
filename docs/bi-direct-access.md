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
| D | **Quack** | DuckDB's own client-server protocol | DuckDB clients only (CLI, Python, notebooks, DuckDB-Wasm) | Not applicable | DuckDB Labs; first production release planned with DuckDB 2.0 | A Quack token | Whatever the server attaches |
| E | **MotherDuck's Postgres endpoint** | A hosted Postgres endpoint over MotherDuck databases | Per its docs, Power BI, Tableau and Looker; Omni connects to MotherDuck natively | Its own | Hosted service | A MotherDuck token | Its databases |

Option E is evidence, not a candidate: it serves databases in a MotherDuck account, so using it
would mean moving the catalog there. Option D does not reach BI tools at all; it is the later answer
for DuckDB-native users ([open question 10](#10-open-questions)).

### Postgres-wire servers for option A

| Server | Language | Licence | Activity (checked 2026-12-08) | Catalog emulation | Fit |
|---|---|---|---|---|---|
| **Duckgres** (PostHog) | Go | MIT | **Discontinued:** "As of October 8, 2026, PostHog is no longer developing duckgres", and issues and PRs are not reviewed. Last commit 2026-11-23. PostHog moved its warehouse off DuckDB (post of 2026-11-02) | The most complete found: `pg_class`, `pg_namespace`, `pg_attribute`, `pg_type`, `pg_database`, `pg_roles`, `pg_settings`, `information_schema` tables, columns, views and schemata, system functions, with the DuckLake variants sourced from `duckdb_tables()`/`duckdb_views()`; empty stubs for `pg_constraint`, `pg_policy` and others. Introspection query suites for Metabase, Grafana, Superset, Tableau, DBeaver, dbt; none for Power BI or Looker | DuckLake loaded by default; TLS required; statement timeout, session caps, login rate limiting; a read-only "project reader" mode enforced by its query gateway |
| **pgwire** | Rust | MIT / Apache-2.0 | Active: v0.43.0 on 2026-12-05 | None: a protocol library. `datafusion-postgres` adds a `pg_catalog` over DataFusion, not DuckDB; the DuckDB example moved to `pgwire-duckdb` (6 stars, last push 2025-12) | A base to build on, with the catalog written by us |
| **pg-gateway** (Supabase community) | TypeScript | MIT | Quiet: one commit in 2026, the rest 2024; "pre-1.0 so expect some breaking changes" | None: protocol lifecycle and auth hooks (cleartext, MD5, certificate; no SCRAM) | Same language as Publisher, but a protocol layer only |
| **Buena Vista** | Python | Apache-2.0 | Last commit 2024-12-06 | Some rewriting for DBeaver; not documented | Not maintained |
| **duckdb-pgwire** (`euiko/duckpg`, a DuckDB extension) | C++ | MIT | Last push 2024-11; "very experimental" | Not mentioned; simple query protocol only | Not viable |
| "go-duckpg" | — | — | No project by that name was found. The nearest Go servers are `ybrs/pgduckdb` (6 commits, last push 2024-01) and `yjhatfdu/duck_server` (a weekend project, last push 2024-06, no authentication) | Neither mentions a catalog | Not viable |
| **pg_duckdb** (option C) | C/C++ (a Postgres extension) | MIT | Active | Real Postgres | See the probe |

**Does pg_duckdb read DuckLake?** Its docs do not mention DuckLake; a proof-of-concept DuckLake
table AM was closed and became a fork, `pg_ducklake` (relytcloud, MIT, v1.0.3 on 2026-10-19), which
keeps its own DuckLake catalog inside that Postgres rather than attaching one written elsewhere. A
probe of `pgduckdb/pgduckdb:18-v1.2.2` found:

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
no credential that reaches more than the exposed views. In the managed offering the control plane
issues, rotates and revokes them, mapped from the organization's identity provider. In open source
the operator lists them in the sidecar's config as `${VAR}` secrets.

Everyone who connects is trusted with every row of every table exposed to them. That is the
difference from today's raw-SQL route: Kyle's decision of 2026-12-08 (on closing #2313) is that
Publisher hides none of its own tables from raw SQL on a connection, because a caller of that route
holds the connection's own credentials in the same environment, the copy was approved, and the
gateway decides who reaches the route ([security posture](security-posture.md#operating-model-a-microservice-behind-your-gateway)).
A BI user is a different audience: an end user, with narrower credentials that see only what a
package chose to expose. Both rules hold at once.

### Read-only

Read-only holds at three layers, each on its own:

- the catalog role the sidecar attaches with can only read, and the storage credential only reads
  the data path;
- the attach is `READ_ONLY`, and the DuckDB instance is locked after setup (sketch:
  `enable_external_access=false`, `lock_configuration=true`, no extension install or load), as
  Publisher already locks a storage destination's instance before serving from it;
- every statement is checked before it runs: one `SELECT` (or the catalog queries a tool sends),
  naming only exposed views and the emulated catalog. Anything else is refused, including the
  attached catalog by name, `duckdb_*` functions, `read_parquet` and other table functions,
  `ATTACH`, `SET` beyond the session settings tools send, `COPY` and `AT (VERSION => …)`.

The statement check is not optional. DuckDB has no per-object grants: a session that can read a view
over `lake.x` can read `lake.x` itself unless the statement is refused, so the check is what keeps a
BI user to the views. Publisher already does this for a managed connection's SQL
([ducklake.md](ducklake.md#what-the-storage-credential-reaches)), and the sidecar needs the same rule
in its own language.

### Which tables

**Only what a package opts in to**, per declaration. Sketch: an `expose=` key on `#(extract)` and
`#(materialize)`:

```malloy
#(extract) into="credible.orders" freshness.max="1d" expose=true
source: orders is pg.table('public.orders') -> { select: id, account_id, amount }
```

**The central issue: a direct read bypasses Malloy's gates.** `#(authorize)`, `#(access_filter)` and
`#(secure)` givens apply only when a query runs through the model. An extract of a gated source is
built for no caller and holds every row; its gates apply per caller over the copy
([extracts.md](extracts.md#gates-on-an-extracts-source)). A stored table of a gated source holds
every caller's rows, and the gate is re-applied only on reads through Publisher
([security posture](security-posture.md#row-level-access-rows-are-protected-the-schema-is-not)). Exposing either one to a BI tool
hands every row to whoever connects.

Recommendation ([open question 2](#10-open-questions)):

- **First release: only tables whose source has no gate.** The load refuses `expose=true` on an
  extract or stored source whose entry point carries an `#(authorize)` or `#(access_filter)`, or
  reads a `#(secure)` given, through its `extend`/`->` chain (the chain gates follow; a gate never
  follows a join). Sketch code: `expose-gated`, an error that fails the load, naming the gate.
- **Later, if wanted: the database enforces the table's own policy.** The sidecar would serve a
  gated table through a per-credential view, with the row filter compiled from the
  `#(access_filter)` and the givens fixed on the credential when it is issued, and `#(authorize)`
  deciding whether the credential gets the view at all. Only gates that compile to a plain row
  predicate over stored columns qualify; anything else stays refused. This is real work (the
  givens become credential attributes the control plane owns), so it waits for demand.

Two more tables stay unexposed in the first release, gated or not:

- **Pair and multi-lane tables** of an `inline=` join_many ([materialization.md](materialization.md#the-served-copy-materialization-v2)):
  a parent counted with `count(*)` instead of `WHERE __parent_row` is counted once per child. A BI
  user who never read that page gets wrong numbers with no error.
- **`#(classification)` classes a policy marks restricted.** The load warns when an exposed table
  carries a field of a class the package's policy restricts, so a compliance review sees it.

### Audit: the access record

The sidecar writes one [access record](access-record.md) per statement it runs or refuses, in the
same format: `event: access`, the credential's user as the caller, `decision: "ungated"` (no gate
runs), the views read, `rowCount`, `durationMs`, and an outcome for a refusal. Sketch: a new
`route: "bi"` so a record can be told from the raw-SQL route's. Catalog introspection queries are
counted, not recorded one by one, or a single Power BI refresh writes hundreds of lines.

### Limits on query cost

A BI tool in DirectQuery or live mode sends a query per visual per interaction, and a user can
write any `SELECT`. The sidecar bounds:

- statement time (Duckgres's `-statement-timeout`, unbounded by default, set by default here);
- memory and threads of its DuckDB instance, as Publisher's `duckdb.destinationMemoryLimit` and
  `duckdb.destinationThreads` do for a destination;
- sessions per credential and in total, and the queue behind them;
- rows returned per statement, so an accidental `SELECT *` from a large table ends with an error
  rather than a multi-gigabyte transfer;
- the catalog's Postgres backends, which each running statement holds one of
  ([configuration.md](configuration.md), `duckdb.sessionsPerDestination`).

Bytes read from object storage are the cost that grows with use; the access record carries the
`storageRead` figures where the sidecar can read them, as an extract's access record does.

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
- **A view that moves mid-query.** A statement that started on generation N keeps reading N. A
  generation is reclaimed only after every loaded version stopped binding it; the reclaimer would
  also wait out the sidecar's statement timeout after the manifest moves, so no running BI query
  loses its table.
- **A removed exposure** drops the view at the next manifest read. A report built on it fails with
  "relation does not exist", which is the honest answer.

## 8. Open source and the managed offering

The split follows the placement rule: capability in open-source Publisher, reliability and
operations in the managed offering.

| Open-source Publisher | Managed offering |
|---|---|
| `expose=` and its load checks (`expose-gated`, `expose-name-collision`) | Issuing, rotating and revoking per-user credentials, mapped from the identity provider |
| The exposure manifest and its endpoint | The public endpoint: TLS certificates, DNS, load balancing across sidecars, connection draining |
| The sidecar itself: read-only attach, statement check, limits, access record | Scaling sidecars per organization, and per-organization limits |
| A static credential list for a single-node deployment | Usage metering on the access records |
| Docs: what a BI user can and cannot see | Per-credential filtered views for gated tables, if built (the givens are identity) |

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
comment, and return correct numbers, including Looker's symmetric aggregates checked against a
Malloy query of the same data. Record every catalog query each tool sends. Alongside, check
option B with Tableau's DuckDB `.taco` and Initial SQL, to document what it costs; and if a tool
fails on catalog emulation, retry it on pg_duckdb with a hand-run attach to see whether real Postgres
catalogs fix it.

Exit: which of the four tools pass, the catalog queries each one needs, and the production base chosen
([open question 4](#10-open-questions)).

**Phase 1: the exposure declaration and the manifest** (open source). `expose=`, its load checks,
the manifest built on bind, its endpoint. Depends on extracts' binding ([extracts.md](extracts.md))
and on the `/api/v1` surface ([publisher-v1.md](publisher-v1.md)) for the endpoint's shape.

**Phase 2: the production sidecar** (open source). The chosen base, read-only at all three layers,
the statement check, the views from the manifest, limits, the access record, a static credential
list, and the catalog-query suites from phase 0 as its tests. Depends on phases 0 and 1.

**Phase 3: the managed endpoint.** Credential issuance and revocation, the public endpoint, scaling,
metering. Depends on phase 2.

**Phase 4, only on demand: gated tables through per-credential views.** Depends on phase 3, since
the givens on a credential come from identity.

**Later: Quack for DuckDB-native clients**, once its first production release ships with DuckDB 2.0
and its DuckLake integration lands. The exposure manifest and the views carry over unchanged.

## 10. Open questions

1. **Who may connect: people, service accounts, or both?** Recommendation: both, each with its own
   credential; never a shared one, since the access record names the credential.
2. **Which tables: only ungated ones, or gated ones the database enforces?** Recommendation: only
   tables whose source has no gate in the first release, refused at load otherwise; per-credential
   filtered views later, only on demand and only for row-predicate gates.
3. **Opt-in per declaration, or everything ungated by default?** Recommendation: opt-in
   (`expose=true`). Exposure is a decision about an audience, and it belongs in the model where a
   review sees it.
4. **Production base: a Duckgres fork, a pgwire server, pg-gateway, or pg_duckdb?** Recommendation:
   decide on phase 0's evidence; lean to a fork of Duckgres trimmed to read-only standalone mode,
   since catalog emulation is the costly part and it has the most of it. pg-gateway matches
   Publisher's language but is a quiet pre-1.0 protocol layer with no catalog.
5. **The sidecar authenticates its own connections, which nothing else in Publisher does. Accept
   that, or require a Postgres-aware proxy in front?** Recommendation: accept it for the sidecar
   alone, with SCRAM over TLS, and state it in [security-posture.md](security-posture.md): Postgres
   wire cannot pass through the HTTP gateway, so the gateway's job moves into the sidecar for this
   one port. The managed offering issues the credentials; the sidecar only checks them.
6. **Which version's generation does a view read?** Recommendation: the `latest` version's bound
   generation only. A schema per version can come later if a BI user needs to pin one.
7. **Expose stored tables on a managed connection's catalog as well as extracts?** Recommendation:
   yes, both, under the same `expose=` rule; they sit in the same catalog and BI users do not care
   which mechanism wrote a table.
8. **Looker PDTs need a writable scratch schema.** Recommendation: not supported; the endpoint stays
   read-only, and Looker runs without PDTs.
9. **Record every catalog introspection query in the access record?** Recommendation: no; count
   them per session, record each data statement.
10. **When to offer Quack?** Recommendation: after DuckDB 2.0 ships Quack's first production release
    and its DuckLake integration; until then DuckDB-native users can use option B by hand.

## Sources

- DuckDB, "Quack: the DuckDB remote protocol" (2026-05-12): <https://duckdb.org/2026/05/12/quack-remote-protocol>;
  and <https://duckdb.org/quack/>. Built on HTTP; a random token at start-up; production release
  planned with DuckDB 2.0; DuckLake integration planned.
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
- duckdb-pgwire: <https://github.com/euiko/duckpg>; `ybrs/pgduckdb`: <https://github.com/ybrs/pgduckdb>;
  `duck_server`: <https://github.com/yjhatfdu/duck_server>.
- pg_duckdb: <https://github.com/duckdb/pg_duckdb>, its extensions doc, and issue #830 (the DuckLake
  proof of concept); pg_ducklake: <https://github.com/relytcloud/pg_ducklake>.
- The pg_duckdb probe: `pgduckdb/pgduckdb:18-v1.2.2`, run 2026-12-08 against a DuckLake catalog on a
  local data path.
- Repository activity, licences and release dates: the GitHub API, 2026-12-08.

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# BI tools over Publisher's built tables (design suggestion)

> **A design suggestion for Nathan, not a settled plan.** Nathan owns this work from here: review
> it fully and revise the architecture wherever it needs it. Any major change that affects the
> product's shape (what an author can expose, how a BI user logs in, which gates apply, what the
> open-source and Credible halves each own) is discussed with Kyle first. Smaller changes are
> Nathan's call.
>
> **Nothing in it ships.** Every annotation, key, reason code, setting, route and metric below is a
> sketch until it is built, unless the text says it exists today. File paths name code that exists
> and is meant to be reused. Phases and dependencies only, no estimates. Facts about outside projects
> were checked on 2026-12-08 and are listed in [Sources](#sources); re-check them when phase 0 starts.

## 1. The product surface

What a BI tool can read, how it logs in, and what governs it, in one page. The rest of the doc is
how.

- **Authoring.** An author offers a built table to BI tools with one annotation, `#(expose)` (name
  pending, [open question 1](#14-open-questions)), carrying a required, stable `name=` and an
  optional `columns=`. Nothing is exposed by default. Only built, table-shaped things can be
  exposed ([section 3](#3-what-can-be-exposed)); a semantic source never can.
- **Connecting.** A BI tool connects over the Postgres wire protocol, with its built-in PostgreSQL
  connector. One login reaches one endpoint, an environment or a package. It sees stable names:
  database = environment, schema = package, table = the exposure's `name=`. Physical table names,
  generations and address changes never show through.
- **Access.** The login is a Credible credential (a new BI-scoped personal access token) typed into
  the password field and verified the way the router verifies a request. The caller's givens come
  from the router's trusted givens. `#(authorize)` is evaluated at login: an exposure it denies is
  absent from that session's catalog (phase 1). Row filters (`#(access_filter)` and secure-given
  `where:`) apply per session in phase 2. Gates are never switched off for BI.
- **Operations.** Freshness is enforced per statement: an expired exposure is withdrawn. Every
  statement writes one access record. Statement time, bytes and sessions are limited per credential.
  Cleanup sees the sidecar as a serving replica, so no table is dropped under an open statement.
- **Open source and Credible.** Open-source Publisher has the annotation, the exposure listing,
  the Postgres-wire sidecar and its SQL boundary, and an operator file of credentials for local use.
  Credible adds the credential, the router-front login, the public endpoint and its operations
  ([section 10](#10-open-source-and-credible)).

**Not in scope.** Writes of any kind (Looker PDTs and upload schemas included); Malloy semantics
over SQL (measures, joins and views stay in Malloy); tables in an author's own warehouse, which any
BI tool already reaches with that warehouse's credentials; and the origins an extract or a
materialization reads from.

## 2. Why Postgres wire

| Tool                           | Reaches a DuckDB-backed server through                                                                                     | Catalog it reads at connect                                                 |
| ------------------------------ | -------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| Power BI Desktop, Service      | Built-in PostgreSQL connector (Npgsql 4.0.17), Import and DirectQuery; the Service through a cloud connection or a gateway | `pg_catalog` as Npgsql 4.0 asks for it                                      |
| Tableau Desktop, Server, Cloud | Built-in PostgreSQL connector (Cloud requires SSL)                                                                         | `pg_catalog`, `information_schema`                                          |
| Looker                         | PostgreSQL 9.5+ dialect; DuckDB is not a Looker dialect                                                                    | `information_schema`; symmetric aggregates need Postgres function behaviour |
| Omni                           | PostgreSQL connection (`CONNECT`, `USAGE`, `SELECT`); its native DuckDB route reaches MotherDuck only                      | Undocumented; unverified until phase 0                                      |
| Metabase, Superset             | PostgreSQL (JDBC; psycopg2 through SQLAlchemy)                                                                             | `pg_catalog`, `information_schema`                                          |

Postgres wire is the one route every tool and every cloud form speaks. DuckDB's own drivers reach
only the desktop tools, need the catalog's role and the bucket key on every desktop, and show
physical names. pg_duckdb gives real Postgres catalogs, but a DuckLake attach lasts one backend
session and a BI tool cannot be relied on to run it (probed 2026-12-08). DuckDB's Quack protocol
reaches DuckDB clients only. MotherDuck's Postgres endpoint is the existence proof that these tools
work against DuckDB over Postgres wire.

**Speaking the protocol is easy; the catalog is the hard part.** Each tool introspects
`pg_catalog` and `information_schema` before its first query, and each expects its own niche
behaviour. That emulation is the one genuinely new component in this design
([section 4](#4-the-mechanism)). Duckgres's catalog work (MIT, discontinued 2026-10-08) is the
most complete reference found, and its per-tool introspection suites are a test source.

## 3. What can be exposed

**The rule: only a built, table-shaped thing.** A thing is table-shaped when its whole meaning is a
flat SQL table: the output of a query or view, or a source that is in effect a table once built.
It must be built (materialized, extracted, or landed by a pipeline), never computed on read. A
semantic source (one with measures, joins or views) carries meaning a SQL table cannot hold, so it
is never exposed. To give BI tools data from one, the author exposes a materialized query or view
over it.

| Backing                                                                                  | Exposable                                                                 |
| ---------------------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| A materialized query or view output (`#(materialize)` on a named query or view)          | **Phase 1**                                                               |
| A whole-built materialized query-shaped source (`source: x is y -> { … }`)               | **Phase 1**                                                               |
| An `#(extract)` of a plain source (no measures, joins or views): its copied columns only | **Phase 1**                                                               |
| A DuckLake dlt or dbt pipeline table                                                     | **Phase 1**, once its route is live                                       |
| A materialized plain source                                                              | Later, after K-E                                                          |
| An incremental, in-place build of a query-shaped source                                  | Later, after K-E                                                          |
| A semantic source (measures, joins or views)                                             | Never                                                                     |
| A rollup                                                                                 | Never: its columns are partial aggregates a BI tool re-aggregates wrongly |
| An unmaterialized query or view                                                          | Never: computed on read                                                   |
| A live plain source                                                                      | Never: computed on read                                                   |

K-E is write-once stored generations ([section 11](#11-phases-gates-and-owners)). Until then a
stored source table is swapped in place under one physical name with no recorded DuckLake
snapshot, so it has nothing to pin across a refresh.

**Load behaviour.** Following the load-versus-refused policy, an authoring mistake fails the load
and anything environmental leaves the exposure absent with a reason:

| Fails the load (the author's text is wrong)                                     | Absent with a reason, package loads (sketch: warning `expose-not-served`)                |
| ------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `#(expose)` on an ineligible backing (the "Never" rows; "Later" rows until K-E) | Not built or not bound yet, including during the 0.27 address flip                       |
| An unknown key, a missing or invalid `name=`, two exposures taking one name     | Past `freshness.max` (`expired`)                                                         |
| A `columns=` entry that is not a published column                               | Data inlining above 0 in its schema (`inlining_on`, reusing `ducklake-data-inlining-on`) |
| Off the published surface, or unclassified where the package is classified      | A column contract broken at bind (`contract_changed`); an upstream not read              |
|                                                                                 | Not in a managed DuckLake catalog (`not_managed_storage`)                                |

**Columns.** Only published columns are exposed: the published surface (#2558) plus Malloy's access
modifiers, so a private or internal field never appears. `columns=` narrows that list and never
widens it. `#(classification)` and `#(carries)` apply as they do to any query
([classification.md](classification.md)). An extract exposes only its copied columns: a dimension
the target computes on read is not in the table, so for computed dimensions expose a materialized
query that selects them.

**Names.** `name=` is the Postgres table name: lower case, `[a-z_][a-z0-9_]*`, at most 63 bytes,
unique within the package. It maps through the package's bound snapshot to whatever physical table
currently backs the exposure, so it survives rebuilds, new extract generations, and the 0.27 address
flip.

```malloy
#(expose) name="daily_orders"
#(materialize)
query: daily_orders is orders -> {
  group_by: order_date, region
  aggregate: order_count, revenue
}
```

**Reuse.** The annotation is a route in `PUBLISHER_ROUTES`
(`packages/server/src/service/annotation_reader.ts`): `attachesTo: ["source", "query", "view"]`,
closed keys `name` and `columns`, landed `reserved` first (as `pipeline` is) and flipped live in
phase 1. Placement, near-miss spelling and the generated
[annotation reference](annotation-reference.md) come with the route. Collision checks reuse the
persist-target collision code; eligibility facts (rollups, hidden fields, pair tables) are already
plan facts.

## 4. The mechanism

```
BI tool ──Postgres wire, TLS──▶ sidecar front (TypeScript, one process with its DuckDB)
                                  │ login: password ─▶ router private endpoint (hosted)
                                  │                   or operator file (open source)
                                  │ per exposure: governed SQL ◀─ Publisher internal route
                                  ▼
                       DuckDB instance per identity class (locked, scoped read secrets)
                                  │ read-only attach, per catalog
                                  ▼
                       DuckLake catalog(s) + data path
Publisher ──exposure listing (projection of its bound snapshot)──▶ sidecar, control plane
```

### Publisher resolves exposures

Publisher owns the answer to "which exposures exist and what backs them". The listing is a
projection of the package's bound `Snapshot` (`service/materialization/domain/binding.ts`), never a
second binder: per exposure, its `name=`, columns and classes, the bound physical table and, where
one is recorded, its DuckLake snapshot, `dataAsOf` and freshness state, and the absent-with-reason
entries. It is frozen and deterministic like `secureGivens`, and `undefined` when unknown, never a
short list. The host's choice of serving version is already in the bindings.

The control plane consumes the listing the way it consumes `/status`. With several replicas
briefly bound to different snapshots, the sidecar asks the worker that owns the environment (as
the router does) or pins to the active version's `boundManifestDigest`, so a listing never
flip-flops. If the sidecar has not heard a listing within a bound (sketch: 30 s), it refuses every
statement until it has.

### At login: governed SQL per exposure

For each exposure the caller may see, the sidecar asks Publisher, over an internal route (the
router-to-worker pattern), for the exposure's governed SQL given the session's givens:

1. Compile `run: <exposed> -> { select: <published columns> }`.
2. Run it through `QueryGovernor.govern()` (`service/governance/query_governor.ts`) with the
   session's givens: the path every Publisher query takes. `#(authorize)`, row filters, the surface,
   the `#(carries)` ceiling, gate inheritance along the extend/derive chain
   (`service/governance/gate_plan.ts`) and the access record's decision all come with it. A denial is
   an absent exposure.
3. Turn the governed runnable into SQL with `preparedSQL` (`service/query_execution.ts`) and the
   pinned snapshot's manifest.
4. Admit it only if `CompileFacts.readsTable`
   (`service/materialization/serve/served_copy_checks.ts`) shows it reads nothing but the
   exposure's pinned DuckLake tables. A live leg, or any other table, means absent: the sidecar
   cannot reach an origin.

Do **not** use the compile route or `QueryGovernor.check()`: it checks a query without grafting the
row filter onto it, so its SQL is not the governed SQL. A spec fails if the sidecar ever takes that
path. Phase 1's column projection and phase 2's row filters are this one mechanism, built once.

The governed SQL is cached by (exposure, givens hash, bound snapshot), so identical identities share
it, and a DuckDB instance is keyed by (readable exposure set, resolved givens, snapshot), copying
the `duckdb_instance_sharing.ts` share-key pattern. When givens or the snapshot change, the key
changes: a new instance starts and the old one drains.

### Per statement: one SELECT, moved, pinned

The front is TypeScript, in the Publisher image, with its DuckDB in the same process (only the
front ever opens a connection). For each statement it:

1. parses it and refuses anything but one `SELECT`, reusing `managed_catalog_scope.ts`
   (`managedCatalogRefusalInParse`, the allowed table functions, the session-disclosing functions);
2. moves each exposure name to its governed SQL with `moveTableReferences`, and refuses any other
   name, so DuckDB never sees an unrewritten client statement;
3. answers catalog queries from the emulated `pg_catalog` and `information_schema`, generated from
   the session's catalog, never from `duckdb_tables()`;
4. pins per statement, as Publisher pins per query (`service/extracts/extract_pin.ts`, the binding
   pin): the bound snapshot and freshness at that instant;
5. runs it on a locked instance, then writes the access record and `statement_usage`.

The deny lists are the shipped ones: `INTROSPECTION_NAMES` and `STATEMENT_REFUSED_NAMES`
(`service/duckdb_introspection.ts`) and `service/duckdb_lockdown.ts`, including the attached
`__ducklake_metadata_<alias>` database. Startup parameters and `SET` are answered or emulated by the
front and never reach DuckDB. The session time zone is the credential's (UTC by default); a request
for another zone is refused by name rather than acknowledged.

There is no duckdb-acl, no grammar extension and no Go fork: the front is the boundary, using code
Publisher already audits. The `pg_catalog` emulation is the one new piece.

**What a pin gives.** One statement reads one consistent state. Two statements, including a
dashboard's parallel sessions, can straddle a rebuild, as two Publisher queries can today. Stored
tables gain cross-refresh pinning with K-E.

## 5. Security: the router-front pattern

Publisher is a microservice that authenticates no one
([security posture](security-posture.md#operating-model-a-microservice-behind-your-gateway)). The
sidecar keeps that shape: **it never authenticates a credential itself.** In Credible the router
does; in open source an operator file does.

### Login (Credible)

- **The credential is a new personal access token scoped to BI reads.** It follows the group access
  token's shape: an FGA revocation tuple keyed by `jti`, `expiresAt`, `createdBy`. It is signed under
  a derived key, as delegated tokens separate their kinds, so no other verifier accepts it. It
  carries a `bi:read` scope and one endpoint, and is refused everywhere else in the router. It
  authenticates as the person, so the person's typed attributes and groups resolve, and blocking the
  person revokes it. Group access tokens are accepted for service accounts, with the stated caveat
  that their gates see the group, not a person (a gate on a typed attribute denies a group).
- **Forwarding.** The front takes the password over TLS (`AuthenticationCleartextPassword`; SCRAM
  needs a stored verifier a bearer token does not have) and calls a router private endpoint with
  `Authorization: ApiKey <password>`. The router's own filter chain verifies it
  (`ApiKeyAuthenticationFilter`), `AuthzCache` checks `can_read_package` for each package, and
  `TrustedGivensResolver` resolves the givens, exactly as for a query. The front never holds a
  signing secret. It owns login rate limiting and backoff, per IP and per credential.
- **Givens per exposure.** `TrustedGivensPolicy` runs on each exposure's model's declared givens
  (`DeclaredGivensCache`): an unset registered attribute or an unresolved `GROUPS`/`ORG_ROLES`
  removes that exposure, not the session. Givens never come from startup parameters, `options`, or
  `SET`: BI has no caller-givens channel, so a gate reading a non-trusted given gets no value and
  denies.
- **Null givens fail closed.** As a backstop to the policy, a null scalar given compiles to
  `col = NULL`, which matches no row, and an empty array to `in []`, which compiles to `WHERE FALSE`
  (verified). No gate given has a default (G4 in
  [authorize.md](authorize.md#row-level-gates)), so a missing value never becomes one.

### Re-authentication and revocation

The router's caches are per pod and its invalidation reaches one pod, so nothing can be subscribed
to. The front re-runs authentication, `AuthzCache` and the policy through the same private endpoint
**at most every 5 minutes** (the router's cache TTL) and on token expiry, and compares the resolved
givens and the visible exposure set. A change closes or rebuilds the session's instance.

- **Bound.** A deleted or expired token is caught at the next re-authentication, within 5 minutes,
  because the token check reads FGA uncached. A changed grant or attribute is caught within the
  interval plus the router's cache TTL: **about 10 minutes at defaults.** That bound goes in the
  product docs.
- **Outage.** On a 503 from the resolver, the front holds the last good givens for at most one
  interval, then closes the session. It never falls back to "no gate".
- **Faster, optionally.** The control-plane call sites that already notify the router (a block, an
  attribute or names write) can also notify every BI pod, fire-and-forget. It is an optimization;
  the interval is the guarantee.

### What the sidecar holds

- The resolved givens, the governed SQL for its exposures, and read secrets scoped to the
  catalog-recorded paths of the exposed tables (`ducklake_table.path`, not folders derived from
  names), reusing `cloud_storage_secret.ts` and `ducklake_catalog.ts` scope handling.
- A SELECT-only reader role per DuckLake catalog it attaches.
- **Never** bucket write, the cell key, publisher-admin's credential, or the whole metadata role.
  So it runs in its own Deployment with an identity that has no bucket grant, never in a worker pod
  or under a worker's identity (workers hold bucket write). The bucket stays closed to anonymous
  reads ([ducklake.md](ducklake.md#what-the-storage-credential-reaches)).

### Open source

An operator file maps each credential (a `${VAR}` secret) to its endpoint and its givens. The
sidecar binds `127.0.0.1` by default, as MCP does; exposing it further is an explicit setting that
requires TLS, and the operator puts it behind their own network controls. Every sidecar setting is
a registry entry under `packages/server/src/settings/registry/`.

### Network

Postgres negotiates TLS inside the protocol (`SSLRequest`), so **TLS terminates in the pod**, from
a cert-manager certificate, behind a **TCP passthrough load balancer per cloud**. HTTP edge
controls do not apply to this port, so source ranges are set on the load balancer where a vendor
publishes fixed addresses. The front sends **TCP keepalives** below the shortest load balancer
idle timeout (350 s on the AWS cells), or idle BI pools drop silently. Import refreshes read whole
tables out to the vendor's network, which is egress.

### Who sees which packages

- **An environment endpoint** lists one schema per package the caller can read
  (`can_read_package`), **excludes draft packages** (`DraftPackageVisibility`), and lists the active
  version only.
- **Database visibility.** Under the service's database-visibility rule (D14), environment viewers
  cannot read a database. An exposure whose table lives in a database's own schema (a dlt or dbt
  table) also requires `can_read_database`, so BI never widens that rule.
- **The build principal.** A built table holds what the principal that built it could see
  ([extracts.md](extracts.md)). An exposure hands that view, after the gates, to every reader the
  gates admit. The operator docs say so.

### Changes to security-posture.md

When this ships, [security-posture.md](security-posture.md) gains a section: the sidecar's port may
be internet-reachable; it verifies credentials only through the router (or, in open source, the
operator file); the gates apply as for any query, through the same governor; the SQL boundary is
in-process (one SELECT, every name moved, shipped deny lists, a locked instance), so a bug in it or
in DuckDB is a bug in the boundary; and row filters apply to the connection's credential
([section 6](#6-shared-dashboards)).

## 6. Shared dashboards

**v1 limitation: row filters apply to the connection's credential, not to each viewer.** Power BI
Import and Tableau extracts refresh as the dataset's owner and serve every viewer from the vendor's
cloud, and the Power BI PostgreSQL connector has no single sign-on pass-through. So a row filter
scopes the person or service account whose credential the connection holds; everyone who can open
that dashboard sees those rows.

**Recommendation:** one connection per role. An admin creates a service-account credential per role
(for example one per region), each connection holding its own, and shares each dashboard only with
that role. The product docs and the connection screen say this plainly.

## 7. Freshness, addressing and consistency

- **Freshness v1** ([freshness.md](freshness.md#3-planned-freshness-design-v1)). Evaluated per
  statement at the pin (`service/materialization/domain/freshness.ts`), aged from the original data
  through chains. Past `freshness.max` the exposure is **withdrawn**: refused by name, absent from the
  next catalog sync. The sidecar has no live leg, so this holds whatever `fallback` says, as an
  extract always refuses. A stale-but-not-expired exposure is served; its `dataAsOf` is in the
  listing (a `NoticeResponse` is the only in-protocol channel, and BI tools ignore it).
- **The 0.27 address flip.** Every stored table rebuilds once under its new address. Until its
  rebuild binds, a stored exposure is absent with a reason; its stable name comes back unchanged
  once it binds. Generations are never compared across addresses. Phase 1 ships after the flip or
  tests it.
- **Columns are a contract.** Adding a column changes the table in place. Removing, renaming or
  retyping one makes the exposure absent (`contract_changed`) until the author restores it or picks
  a new `name=`. It is checked at load and at bind.
- **Withdrawal is prompt; addition is not.** A withdrawn exposure is refused from the next
  statement. A new exposure or column appears at the next catalog sync.

## 8. Cleanup and retention

Per-statement pins keep this to the existing rules, made explicit:

- **The sidecar reports what it serves in its `/status`**, per (environment, package, version), the
  manifest digest, the way a worker reports `boundManifestDigest`. `WorkerPool.isVersionFullyBound`
  counts BI replicas as serving replicas, so `SupersededDropPass` waits for them with no new
  mechanism.
- **The reclaim grace stays above the statement timeout plus the pin.** A pin lasts one statement,
  so the inequality is `RetiredTableReclaimer` grace (1 h today) > BI statement timeout, with
  margin. It is a config precondition, checked at startup. Standalone, `run/reclaimer.ts` already
  keeps any table a committed run references; the same inequality holds against its grace.
- **Snapshot expiry stays at 168 h** (`MATERIALIZATION_TIER_SNAPSHOT_RETENTION_HOURS`), and pin age
  is capped well below it, asserted at startup. Age-based expiry stays the one retention rule; there
  is no per-snapshot pin store and no pin report.

## 9. Operations

- **Audit: one access record per statement** ([access-record.md](access-record.md)) with
  `route: "bi"` (new), the credential id (never the token), the source address, the tables read, the
  gate decision (`open`, `admitted`, `filtered`), secure given values, row count and outcome. A
  session open and close record brackets them; catalog queries are counted per session. In Credible
  the router writes a `package_access` row per package at login (`surface="bi"`), and the sidecar a
  `query_access` row per statement, joined by trace id ([open question 4](#14-open-questions)).
- **Cost limits.** Statement time (at or below the reclaim grace); bytes read and bytes returned,
  per statement and per credential-hour (new: Publisher has no byte limit today); memory and threads
  per instance under the existing DuckDB caps; sessions per credential and in total. Every refusal is
  counted by reason. No row cap by default, since Import reads tables whole.
- **Metering.** `statement_usage` with `surface: "bi"` and `bytes_out` from day one, so egress is
  measured even before it is billed. Credible admits the sidecar as a usage source.
- **Connection sessions.** Each instance's attach and running statements hold backends on the
  DuckLake metadata database. Following the connection-sessions design (the connection is the unit
  of isolation), size them per connection with the standard pool settings; the host sizes the total
  against its pooler. A per-pod cap is the backstop.
- **Multiple catalogs.** An environment can have several storage destinations and managed
  connections, each its own catalog. An instance attaches each catalog its exposures live in, with
  that catalog's reader role.
- **One DuckDB pin.** The sidecar runs Publisher's own DuckDB, 2.0.1 once #2500 lands, reading
  DuckLake formats 1.0 and 1.1. There is one pin, shared, and the governed SQL is compiled for the
  same engine and attach alias it runs on. A CI check over `ENGINE_MAX_FORMAT` keeps the sidecar
  from lagging a format Publisher writes. Extensions are baked into the image (no network
  `INSTALL`), and each pinned extension is re-checked under the lock on every bump.
- **Monitoring.** Domain metrics: logins and statements by outcome, sessions closed by reason
  (`givens_changed`, `withdrawn`, `revoked`, `limit`), pin age, catalog backends per pod, listing
  age. HTTP-derived SLOs do not see this port ([open question 5](#14-open-questions)).

## 10. Open source and Credible

The split follows the placement rule: capability in open-source Publisher, reliability and
operations in Credible.

| Open-source Publisher                                                                            | Credible                                                                                        |
| ------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------- |
| `#(expose)`, its load checks, the exposure listing                                               | The BI personal access token: issue, scope, revoke, block                                       |
| The internal governed-SQL route                                                                  | The router private endpoint for login and re-authentication; `TrustedGivensPolicy` per exposure |
| The sidecar: front, `pg_catalog` emulation, SQL boundary, instances, pins, limits, access record | The `bi` Deployment per cell, its identity, TLS, TCP load balancers, DNS                        |
| The operator credential file, loopback by default                                                | Cleanup gates counting BI replicas; snapshot-retention precondition                             |
| Freshness, contract and address handling                                                         | `package_access` / `query_access` rows, metering, prober, SLOs                                  |
| The Metabase and Superset suite                                                                  | The catalog pooler and read replica before GA                                                   |

## 11. Phases, gates and owners

Each phase ends at a gate: a list of pass/fail checks, each with a proof (a spec, a suite run, or a
signed review). Nothing ships to users before phase 1's gate passes.

**Phase 0: the stack.** Owner: Nathan (proposed); security sign-off by a second reviewer.

| Check                                                                                                                                                                                                                 | Proof                                                         |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| The TypeScript front completes each tool's startup handshake and catalog sync: Power BI (Import, DirectQuery), Tableau (live, extract), Looker (a fan-out join for symmetric aggregates), Omni, Metabase, Superset    | Recorded catalog queries per tool; numbers equal Malloy's     |
| Each tool's password field accepts the token length                                                                                                                                                                   | Recorded per tool                                             |
| On DuckDB 2.0.1, the re-audited deny lists and `managed_catalog_scope` refuse every non-SELECT, every metadata function and `__ducklake_metadata_*`, `COPY`, `ATTACH`, `INSTALL`/`LOAD`, secrets and settings readers | A fail-on-revert spec per case                                |
| Each pinned extension works under the lock                                                                                                                                                                            | A spec per extension version                                  |
| Scoped read secrets cannot read another table's files; no write path exists                                                                                                                                           | A spec on `gs://` and `s3://`, formats 1.0 and 1.1, encrypted |

**Phase 1: the approved scope, with authorize.** Owner: Nathan (proposed) for Publisher and the
sidecar; the service team for the token, the router private endpoint, the Deployment, the load
balancers and the cleanup gates.

- `#(expose)` live, for the phase-1 rows of the eligibility table; load errors and absent reasons as
  in [section 3](#3-what-can-be-exposed).
- The exposure listing, the governed-SQL route, per-statement pins, freshness, the access record,
  limits, metering.
- Login and re-authentication through the router; the operator file in open source.
- **Gate:** specs fail on revert for every load error and absent reason; an `#(authorize)`-denied
  exposure is absent for one identity and present for another; a revoked token is refused within the
  stated bound; an expired exposure is withdrawn; a rebuilt exposure keeps its name; no table is
  dropped under a running statement; the integration suite passes
  ([section 12](#12-integration-tests)). An exposure whose governed SQL grafts a row filter stays
  absent until phase 2.

**Phase 2: row filters.** Owner: Nathan (proposed).

- Admit exposures whose governed SQL carries a row filter.
- **Gate:** for several identities (people with different attributes, a group token, and an
  identity every gate denies), the rows a BI statement returns equal a live Publisher query's at the
  same pin, as a differential spec over the same compile; a spec fails if the sidecar takes the
  ungrafted `check()` path.

**Later: stored tables, after K-E.** Materialized plain sources and incremental query-shaped
builds, once stored tables have write-once generations and recorded snapshots.

**GA (Credible).** The catalog pooler and a read replica are in place, the Postgres-wire prober
runs, and the public port has its owner's sign-off. Owner: the service team.

**Dependencies.**

- DuckDB 2.0.1 and DuckLake 1.1 in Publisher (#2500, #2575): one shared pin.
- Addressing: the 0.27 address flip, and stable names over it.
- The connection-sessions broker: per-connection sizing of metadata backends.
- K-E, write-once stored generations: the "Later" rows.
- The published surface (#2558): the column list.
- Freshness v1.
- Credible: the BI personal access token, the router private endpoint, and the pooler and read
  replica before GA.

## 12. Integration tests

A Metabase and Superset suite, in Docker Compose, scripted through each tool's REST API. Metabase
exercises a JDBC stack, Superset psycopg2 through SQLAlchemy, so between them they cover the two
driver families most tools use. Against a Publisher and its sidecar serving a fixture package, it
checks:

- **Connection and metadata sync:** each tool adds the database, syncs schemas, tables and columns
  with the right types.
- **Catalog per identity:** two credentials see different catalogs; an `#(authorize)`-denied table
  is absent, not an error.
- **Questions:** a native SQL question and a GUI-built question (Metabase's query builder, a
  Superset chart) return the numbers a Malloy query returns.
- **Row equality (phase 2):** for each identity, rows equal the live query's.
- **Stable names:** after a rebuild and a new extract generation, saved questions still run.
- **Freshness withdrawal:** an exposure past `freshness.max` is refused and drops from the next
  sync.
- **Revocation:** a revoked credential's session closes within the bound.

It runs **nightly and on dispatch, not in PR merge CI**: the stacks are heavy and slow. Once BI
ships it becomes a **release gate**, as the nightly hammer suite is.

## 13. Tie-ins with Nathan's own work

- **dlt and dbt tables are first-class exposures.** A dlt stream lands in one stable DuckLake table
  pinned by snapshot ([ingest-design.md](ingest-design.md)), and a dbt model in the managed catalog
  is the same shape: table-shaped and built, with no live origin. They are the cleanest exposures
  there are. `#(expose)` attaches to the source that declares them once the `#(pipeline)` route is
  live, and the database-visibility rule above applies.
- **One snapshot-retention rule across pipelines, extracts and BI.** Pipelines expire only
  snapshots no bound version reads; extracts pin a snapshot per query; BI pins one per statement.
  Keep the age-based expiry as the single rule, and bound every reader's pin far inside it, rather
  than adding a per-reader pin store.
- **Shared conventions.** The build runner and the sidecar are both separate Publisher processes:
  the same image, registry-derived settings, `${VAR}` secrets and `/status` reporting.

## 14. Open questions

1. **The annotation's name.** Recommendation: `#(expose)`. Never `#(export)`; check its near-miss
   distance from `extract`.
2. **The snapshot-retention rule.** Recommendation: age-based expiry (168 h hosted) as the one rule
   across pipelines, extracts and BI, with every pin capped well below it and asserted at startup
   ([section 8](#8-cleanup-and-retention)).
3. **Per-credential quotas.** Recommendation: bytes returned per credential-hour and sessions per
   credential in phase 1, in the sidecar's config; per-organization totals once usage is billed.
4. **The `query_access` caller column.** Recommendation: add a `caller_id` (the credential id, never
   the token) through the column-adding rule, rather than relying on a trace-id join to
   `package_access`.
5. **The Postgres-wire prober and SLOs.** Recommendation: a prober spec that logs in through the
   public load balancer with a probe token, lists one exposure and checks a row count, starting as a
   candidate SLO; success-rate and latency SLOs from the domain metrics, not HTTP metrics.

## Sources

- Power BI PostgreSQL connector:
  <https://learn.microsoft.com/en-us/power-query/connectors/postgresql>.
- Looker dialects: <https://docs.cloud.google.com/looker/docs/dialects>.
- Omni Postgres connection: <https://docs.omni.co/connect-data/setup/postgres>.
- MotherDuck Postgres endpoint: <https://motherduck.com/docs/sql-reference/postgres-endpoint/>.
- Duckgres and its compatibility matrix: <https://github.com/PostHog/duckgres>.
- pg-gateway: <https://github.com/supabase-community/pg-gateway>.
- pg_duckdb: <https://github.com/duckdb/pg_duckdb>; the per-session attach probe was run locally on
  2026-12-08 against `pgduckdb/pgduckdb:18-v1.2.2`.
- DuckDB 2.0 configuration reference: <https://duckdb.org/docs/2.0/configuration/overview>.
- DuckLake access control: <https://ducklake.select/docs/stable/duckdb/guides/access_control>.
- Quack: <https://duckdb.org/quack/>.

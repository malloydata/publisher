<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# BI tools over Publisher's built tables (design suggestion)

> **Status: proposed. A design suggestion for Nathan, not a settled plan.** Nathan owns this work
> from here: review it fully and revise the architecture wherever it needs it. Any major change that
> affects the product's shape (what an author can expose, how a BI user logs in, which gates apply,
> what the open-source and managed halves each own) is discussed with the product owner first.
> Smaller changes are Nathan's call.
>
> **Nothing in it ships.** Every annotation, key, reason code, setting, route and metric below is a
> sketch until it is built, unless the text says it exists today. File paths name code that exists
> and is meant to be reused; they are under `packages/server/src/` unless they start with `docs/`.
> Phases and dependencies only, no estimates. Facts about outside projects were checked on
> 2026-12-08 and are listed in [Sources](#sources); re-check them when phase 0 starts.

## 1. The product surface

What a BI tool can read, how it logs in, and what governs it, in one page. The rest of the doc is
how.

- **Authoring.** An author offers a built table to BI tools with one annotation, `#(expose)`,
  carrying a required, stable `name=` and an optional `columns=`. Nothing is exposed by default.
  Only built, table-shaped things can be exposed ([section 3](#3-what-can-be-exposed)); a semantic
  source never can.
- **Connecting.** A BI tool connects over the Postgres wire protocol, with its built-in PostgreSQL
  connector. One login reaches one endpoint, an environment or a package. It sees stable names:
  database = environment, schema = package, table = the exposure's `name=`. Physical table names,
  generations and address changes never show through.
- **Access.** The login is a host-issued credential (a personal access token scoped to BI reads)
  typed into the password field. The host's gateway verifies it and supplies the caller's trusted
  givens, as it does for every Publisher request. `#(authorize)` is evaluated at login: an exposure
  it denies is absent from that session's catalog. In phase 1 an exposure whose governed SQL reads
  any given at all is also absent (reason `reads_givens`); phase 2 admits row filters
  (`#(access_filter)` and secure-given `where:`) per session. Gates are never switched off for BI.
- **Operations.** Freshness is enforced per statement: an expired exposure is withdrawn. Every
  statement writes one access record. Statement time, bytes, session count and session lifetime are
  limited per credential. Cleanup treats the sidecar as a serving replica, so no table is dropped
  under a running statement.
- **Open source and a managed host.** Open-source Publisher has the annotation, the exposure
  listing, the Postgres-wire sidecar and its SQL boundary, and an operator file of credentials for
  local use. A managed host such as Credible adds the credential, the gateway login, the public
  endpoint and its operations ([section 10](#10-open-source-and-a-managed-host)).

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

**Speaking the protocol is easy; the catalog and the dialect are the hard parts.** Each tool
introspects `pg_catalog` and `information_schema` before its first query, and each expects its own
niche behaviour. Tools also write Postgres-dialect SQL (`::regclass`, `to_char`, `ILIKE` and the
like) that DuckDB does not always accept as written. Catalog emulation is the one genuinely new
component in this design ([section 4](#4-the-mechanism)), and dialect translation is a phase-0
risk. Duckgres's catalog work (MIT; announced as discontinued on 2026-10-08, though commits have
landed since) is the most complete reference found, and its per-tool introspection suites are a test
source.

## 3. What can be exposed

**The rule: only a built, table-shaped thing.** A thing is table-shaped when its whole meaning is a
flat SQL table: the output of a query or view, or a source that is in effect a table once built.
It must be built (materialized, extracted, or landed by a pipeline), never computed on read, and it
must live in a managed DuckLake catalog. A semantic source (one with measures, joins or views)
carries meaning a SQL table cannot hold, so it is never exposed. To give BI tools data from one, the
author exposes a materialized or extracted query or view over it.

| Backing                                                                                  | Exposable                                                                 |
| ---------------------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| A materialized query or view output (`#(materialize)` on a named query or view)          | **Phase 1**, when its table is in managed DuckLake                        |
| A whole-built materialized query-shaped source (`source: x is y -> { … }`)               | **Phase 1**, when its table is in managed DuckLake                        |
| An `#(extract)` of a plain source (no measures, joins or views): its copied columns only | **Phase 1**                                                               |
| An `#(extract)` of a named query or view                                                 | **Phase 1**                                                               |
| A DuckLake dlt or dbt pipeline table                                                     | **Phase 1**, once the `#(pipeline)` route is live                         |
| A materialized plain source                                                              | Later, with write-once stored generations                                 |
| An incremental, in-place build of a query-shaped source, query or view                   | Later, with write-once stored generations                                 |
| A semantic source (measures, joins or views)                                             | Never                                                                     |
| A rollup                                                                                 | Never: its columns are partial aggregates a BI tool re-aggregates wrongly |
| An unmaterialized query or view                                                          | Never: computed on read                                                   |
| A live plain source                                                                      | Never: computed on read                                                   |

An `#(extract)` of a query or view is the main route for a model over BigQuery or Snowflake to
reach BI tools: `#(materialize)` on such a model's query lands in that warehouse, which is
`not_managed_storage`, while an extract lands in a managed DuckLake destination.

**Write-once stored generations** (planned, not scheduled) give each stored-table build its own
physical table and a recorded DuckLake snapshot, as extract generations have today. Until then a
stored source table is swapped in place under one physical name with no recorded snapshot, so it
has nothing to pin across a refresh. Incremental extracts also change their table in place, but
they record a snapshot per generation, so a pin still holds them.

**Load behaviour.** Following the load-versus-refused policy, an authoring mistake fails the load
and anything environmental leaves the exposure absent with a reason:

| Fails the load (the author's text is wrong)                                                            | Absent with a reason, package loads (sketch: warning `expose-not-served`)                |
| ------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------- |
| `#(expose)` on an ineligible backing (the "Never" rows; the "Later" rows for now)                      | Not built or not bound yet, including while stored tables rebuild under new addresses    |
| An unknown key, a missing or invalid `name=`, two exposures taking one name                            | Past `freshness.max` (`expired`)                                                         |
| A `columns=` entry that is not a published column                                                      | Data inlining above 0 in its schema (`inlining_on`, reusing `ducklake-data-inlining-on`) |
| Off the published surface                                                                              | A column contract broken at bind (`contract_changed`); an upstream not read              |
| An unclassified field (only where `#(expose)` is declared)                                             | Its table is not in a managed DuckLake catalog (`not_managed_storage`)                   |
| An exposed column name longer than 63 bytes                                                            | Phase 1 only: its governed SQL reads a given (`reads_givens`; per session)               |
| Phase 2: a row filter that reads a column not in the built table, or does not compile against it alone |                                                                                          |

**Columns.** Only published columns are exposed: the published surface (#2558, open) plus Malloy's
access modifiers, so a private or internal field never appears. `columns=` narrows that list and
never widens it. `#(classification)` and `#(carries)` apply as they do to any query
([classification.md](classification.md)). An extract exposes only its copied columns: a dimension
the target computes on read is not in the table, so for computed dimensions expose a materialized
or extracted query that selects them.

**Names.** `name=` is the Postgres table name: lower case, `[a-z_][a-z0-9_]*`, at most 63 bytes,
unique within the package. It maps through the package's bound snapshot to whatever physical table
currently backs the exposure, so it survives rebuilds, new extract generations, and the planned
change to stored-table addresses.

**Column names and types.** Column names reach the client exactly as the table has them, and an
extract restricts only its `into=` target, so a mixed-case or backtick name (`` `Order Total` ``)
needs quoting in every tool, since Postgres clients fold unquoted names to lower case. A column name
longer than Postgres's 63-byte identifier limit would be truncated, so it fails the load. Each
column is presented with the Postgres type the catalog emulation maps it to, and the column contract
([section 7](#7-freshness-addressing-and-consistency)) compares those Postgres types, not DuckDB's.
Nested types (`STRUCT`, `MAP`, `LIST`, `UNION`) have no faithful Postgres form and reach a tool as
text at best; the mapping is a phase-0 check, and the author's route is a query that flattens them.

```malloy
#(expose) name="daily_orders"
#(materialize)
query: daily_orders is orders -> {
  group_by: order_date, region
  aggregate: order_count, revenue
}
```

**Reuse.** The annotation is a route in `PUBLISHER_ROUTES` (`service/annotation_reader.ts`):
`attachesTo: ["source", "query", "view"]`, closed keys `name` and `columns`, landed `reserved` first
(as `pipeline` is) and flipped live in phase 1. Placement, near-miss spelling and the generated
[annotation reference](annotation-reference.md) come with the route. Collision checks reuse the
persist-target collision code; eligibility facts (rollups, hidden fields, pair tables) are already
plan facts.

## 4. The mechanism

```
BI tool ──Postgres wire, TLS──▶ sidecar front (TypeScript, one process with its DuckDB)
                                  │ login: password ─▶ host's gateway (hosted)
                                  │                   or operator file (open source)
                                  │ per exposure: governed SQL ◀─ Publisher internal route
                                  ▼
                       DuckDB instance per scoped secret set (locked)
                                  │ read-only attach, per catalog
                                  ▼
                       DuckLake catalog(s) + data path
Publisher ──exposure listing (projection of its bound snapshot)──▶ sidecar, managed host
```

### Publisher resolves exposures

Publisher owns the answer to "which exposures exist and what backs them". The listing is a
projection of the package's bound `Snapshot` (`service/materialization/domain/binding.ts`), never a
second binder: per exposure, its `name=`, columns and classes, the bound physical table and, where
one is recorded, its DuckLake snapshot, `dataAsOf` and freshness state, and the absent-with-reason
entries. It is frozen and deterministic like `secureGivens`, and `undefined` when unknown, never a
short list. The host's choice of serving version is already in the bindings.

A managed host reads the listing the way it reads `/status`. With several replicas briefly bound to
different snapshots, the sidecar asks the worker that owns the environment (as the host's gateway
does) or pins to the active version's `boundManifestDigest`, so a listing never flip-flops.

**The listing bound.** The sidecar polls the listing at a fixed interval (sketch: 10 s) and adopts
the newest `boundManifestDigest` it is given, rebuilding the session catalogs from it. A listing
counts as current only while it was fetched within the listing bound (sketch: 30 s); an older one is
treated as no listing, and the sidecar refuses every statement until it has a current one. So an
exposure that a newly bound version removes (unexposed, or absent for a new reason) is refused at
most one listing bound after that version binds, whether the sidecar heard the change or heard
nothing.

### At login: governed SQL per exposure

For each exposure the caller may see, the sidecar asks Publisher, over an internal route (the
gateway-to-worker pattern), for the exposure's governed SQL given the session's givens. The route's
answers embed givens' values, so it is never on the client-facing port and never on the admin
listener, which is unauthenticated and can drop tables. An admin-only process has no environment
store (`admin_server.ts`), so only a process that serves environments can answer it.

1. Compile `run: <exposed> -> { select: <published columns> }`.
2. Run it through `QueryGovernor.govern()` (`service/governance/query_governor.ts`) with the
   session's givens: the path every Publisher query takes. `#(authorize)`, row filters, the
   surface, the `#(carries)` ceiling, gate inheritance along the extend/derive chain
   (`service/governance/gate_plan.ts`) and the access record's decision all come with it. A denial
   is an absent exposure.
3. In phase 1, make the exposure absent (`reads_givens`) if its SQL would read any given: either
   `govern()` grafted a row filter (`decision: "filtered"`), or the compiled query reads a given
   itself, such as a source's own given-reading `where:`. The second comes from Malloy's
   `givenUsage` on the runnable before any graft (read as `queryGivenUsageIds` in
   `service/governance/ir/prepared_query.ts` reads it), independently of which givens the session
   supplies: any used given id counts, and a missing or unreadable `givenUsage` counts as reading
   one (absent, failing closed). It cannot reuse `QueryGovernor.givenNamesReadByQuery`, which starts
   from the supplied gate-only names and returns nothing when none are supplied, so a defaulted
   given read with no session givens would slip past it. A `where:` given is not a gate, so G4 does
   not forbid it a default, and BI has no channel to supply it: its default would apply silently. An
   `#(authorize)` lock is decided at login and leaves no given in the SQL, so an authorize-gated
   exposure is still served.
4. Turn the governed runnable into SQL with `preparedSQL` (`service/query_execution.ts`) and the
   pinned snapshot's manifest.
5. Admit it only if every table it reads is one of the exposure's pinned DuckLake tables. The check
   enumerates the reads, by DuckDB's own parse, as `boundCatalogReads`
   (`service/managed_catalog_scope.ts`) does, and compares the whole list; a membership test such as
   `CompileFacts.readsTable` cannot show that nothing else is read. A live leg, or any other table,
   means absent: the sidecar cannot reach an origin.

**Never the compile route or `QueryGovernor.check()`.** It checks a query without grafting the row
filter onto it, so its SQL is not the governed SQL. The type system is the first guard: `check()`
returns a `CheckedRunnable`, which only `compiledSQL` accepts, never `preparedSQL`. A spec that
fails if the sidecar ever takes that path is the second. Phase 1's column projection and phase 2's
row filters are this one mechanism, built once.

**Caching.** The governed SQL is cached by (exposure, givens hash, bound snapshot), so identical
identities share it. A DuckDB instance is keyed by (scoped secret set, catalogs, snapshot), copying
the `duckdb_instance_sharing.ts` share-key pattern. Isolation between instances exists only for the
read secrets; givens act through the governed SQL text, so they never multiply instances or their
metadata connections. When the snapshot or the readable exposure set changes, a new instance
starts and the old one drains; when only givens change, the session's governed SQL is rebuilt.

### Per statement: one SELECT, moved, pinned

The front is TypeScript, in the Publisher image, with its DuckDB in the same process (only the
front ever opens a connection). For each statement it, in order:

1. answers catalog queries from the emulated `pg_catalog` and `information_schema`, generated from
   the session's catalog, never from `duckdb_tables()`. These are routed before step 3 refuses
   unknown names;
2. parses the statement and refuses anything but one `SELECT`, reusing `managed_catalog_scope.ts`
   (`managedCatalogRefusalInParse`, the allowed table functions, the session-disclosing functions);
3. replaces each exposure name with its governed SQL as a subquery, and refuses any other name, so
   DuckDB never sees an unrewritten client statement. `moveTableReferences` returns a table path
   (`{ to }`) and leaves names a `WITH` clause declares as written, so this extends its contract to
   a subquery; a client CTE that shadows an exposure name is refused rather than resolved;
4. pins per statement, as Publisher pins per query (`service/extracts/extract_pin.ts`, the binding
   pin): the bound snapshot and freshness at that instant;
5. runs it on a locked instance, then writes the access record and `statement_usage`.

The deny lists are the shipped ones: `INTROSPECTION_NAMES` and `STATEMENT_REFUSED_NAMES`
(`service/duckdb_introspection.ts`) and `service/duckdb_lockdown.ts`, including the attached
`__ducklake_metadata_<alias>` database. Startup parameters, `SET`, and the session statements BI
drivers send around a refresh (`BEGIN`/`COMMIT`/`ROLLBACK`, which pgjdbc issues to use a fetch size;
`DECLARE`/`FETCH`/`CLOSE` cursors; `SHOW`; `DISCARD ALL`; `DEALLOCATE`) are answered or emulated by
the front and never reach DuckDB. The session time zone is the credential's (UTC by default); a
request for another zone is refused by name rather than acknowledged.

**What a pin gives.** One statement reads one consistent state. Two statements, including a
dashboard's parallel sessions, can straddle a rebuild, as two Publisher queries can today. Stored
tables gain cross-refresh pinning with write-once stored generations.

## 5. Security: the gateway-front pattern

Publisher is a microservice that authenticates no one
([security posture](security-posture.md#operating-model-a-microservice-behind-your-gateway)).
Hosted, the sidecar keeps that shape: **it never verifies a credential itself; the host's gateway
does.** Open source is the exception, stated plainly below.

### Login (hosted)

- **The credential is a personal access token scoped to BI reads.** The host issues it for one
  endpoint, refuses it for any other use, can revoke it, and revokes it when the person is blocked.
  It authenticates as the person, so the person's attributes and groups resolve. A shared
  service-account token is allowed for automated refreshes and shared sources, with the stated
  caveat that its gates see the service account, not a person.
- **Forwarding.** The front refuses a password message on a connection that did not negotiate TLS
  (no `SSLRequest`), except on loopback. Over TLS it takes the password (the cleartext password
  message; SCRAM needs a stored verifier a bearer token does not have) and hands it to the host's
  gateway. The gateway verifies it, decides which packages the caller may read, and supplies the
  trusted givens, exactly as for a query. The front never holds a signing secret. It owns login rate
  limiting and backoff, per address and per credential.
- **Givens per exposure.** The host's trusted-givens policy runs against each exposure's model's
  declared givens: a registered given it cannot resolve removes that exposure, not the session.
  Givens never come from startup parameters, `options`, or `SET`. BI has no caller-givens channel,
  so a gate reading a non-trusted given gets no value and denies. A non-gate given (a `where:`) may
  carry a default instead, which is why phase 1 refuses any given read (`reads_givens`) and phase 2
  admits only givens the gateway supplies.
- **Null givens fail closed.** As a backstop to the policy, a null scalar given compiles to
  `col = NULL`, which matches no row, and an empty array to `in []`, which compiles to `WHERE FALSE`
  (verified). No gate given has a default (G4 in [authorize.md](authorize.md#row-level-gates)), so a
  missing value never becomes one.

### Re-verification and revocation

A long-lived Postgres session outlives any one request, so the front re-verifies the credential and
re-reads the caller's packages and givens through the gateway **at most every 5 minutes** and on
token expiry, and compares the resolved givens and the visible exposure set. A change rebuilds the
session's governed SQL or closes the session.

- **Fail closed on an outage.** If a re-verification fails for any reason (the gateway unreachable,
  givens unresolvable), the front closes the session at once and refuses new logins until the
  gateway answers. It never keeps the last good givens and never falls back to "no gate". Each such
  refusal is counted by reason.
- **The bound.** A revoked, deleted or expired token is refused within one interval, when the gateway
  checks tokens uncached. A changed grant, group membership, attribute or block is seen within the
  interval plus the gateway's own cache lifetime: **at most about 10 minutes** when both are 5. An
  outage never extends it. That bound goes in the product docs.
- **Faster, optionally.** A host may push revocations to every sidecar. It is an optimization; the
  interval is the guarantee.
- **Session lifetime.** A session also closes at a maximum lifetime (sketch: 12 h) whatever its
  activity; the BI tool reconnects and logs in again.

### What the sidecar holds

- The resolved givens, the governed SQL for its exposures, and read secrets scoped to the
  catalog-recorded paths of the exposed tables (`ducklake_table.path`, not folders derived from
  names), reusing `service/cloud_storage_secret.ts` and `service/dialects/ducklake_catalog.ts` scope
  handling. A path scope is not a snapshot scope: an incremental extract's table path also holds the
  files of later deltas that are built but not bound, and only the per-statement snapshot pin keeps
  them out.
- A SELECT-only reader role per DuckLake catalog it attaches. That role still reads every table's
  paths and per-file column statistics in the catalog database; the deny lists keep them from
  clients, and that is a stated residual.
- **Never** bucket write, a host-wide credential, or the whole metadata role. So it runs under its
  own identity with no bucket grant, never sharing an identity that can write to the bucket. The
  bucket stays closed to anonymous reads
  ([ducklake.md](ducklake.md#what-the-storage-credential-reaches)).

### Open source: local authentication

In open source there is no gateway, so **the sidecar authenticates logins itself.** An operator
file maps each credential to its endpoint and its givens; each secret is a `${VAR}` reference,
never a literal, and the front compares the password in constant time. This makes the sidecar the
one Publisher component that authenticates anyone: a convenience login for a local or
operator-controlled deployment, not an identity provider. It binds `127.0.0.1` by default, as MCP
does; exposing it further is an explicit setting that requires TLS, and the operator puts it behind
their own network controls. Every sidecar setting is a registry entry under
`packages/server/src/settings/registry/`.

### Network

Postgres negotiates TLS inside the protocol (`SSLRequest`), so **TLS terminates in the sidecar**,
behind a **TCP passthrough load balancer**; an HTTP load balancer cannot carry Postgres. HTTP edge
controls do not apply to this port, so source ranges are set on the load balancer where a vendor
publishes fixed addresses.

- **Certificates.** The certificate must chain to a public CA: Power BI's PostgreSQL connector
  checks it against the Windows trusted root store and the Service has no "trust server
  certificate" option, and Tableau Cloud recommends a publicly trusted one. An open-source operator
  who exposes the sidecar needs one too.
- **No SNI routing.** Clients send `SSLRequest` in cleartext before TLS starts (Npgsql 4.0 predates
  Postgres 17's direct SSL), so a passthrough balancer cannot route by SNI. Either every sidecar
  behind a balancer can serve every endpoint, with the endpoint taken from the login, or each
  endpoint has its own address.
- **Cancellation.** A `CancelRequest` arrives on a new connection carrying only the backend key, so
  it must reach the sidecar that issued that key: the key encodes its issuer and a sidecar forwards
  a cancel it did not issue.

The front sends **TCP keepalives** below the load balancer's idle timeout (some cut idle TCP
connections after a few minutes), or idle BI pools drop silently. Import refreshes read whole tables
out to the vendor's network, which is egress.

### Who sees which packages

- **An environment endpoint** lists one schema per package the caller can read, **excludes draft
  packages**, and lists the active version only. **A package endpoint** that names a draft package
  is refused at login.
- **Database visibility.** Where a host withholds a database from people who can read its
  environment, an exposure whose table lives in that database's own schema (a dlt or dbt table)
  also requires read access to the database, so BI never widens the host's rule.
- **The build principal.** A built table holds what the principal that built it could see
  ([extracts.md](extracts.md)). An exposure hands that view, after the gates, to every reader the
  gates admit. The operator docs say so.

### Changes to security-posture.md

When this ships, [security-posture.md](security-posture.md) gains a section:

- the sidecar's port may be internet-reachable;
- hosted, it verifies credentials only through the host's gateway;
- in open source it authenticates logins against the operator file: the one Publisher component
  that authenticates anyone, loopback by default, a convenience login rather than an identity
  provider;
- the gates apply as for any query, through the same governor;
- the SQL boundary is in-process (one SELECT, every name replaced, shipped deny lists, a locked
  instance), so a bug in it or in DuckDB is a bug in the boundary;
- the catalog reader role reads every table's metadata, held back from clients by the deny lists;
- row filters apply to the connection's credential ([section 6](#6-shared-dashboards)).

## 6. Shared dashboards

**v1 limitation: row filters apply to the connection's credential, not to each viewer.** Power BI
Import and Tableau extracts refresh as the dataset's owner and serve every viewer from the vendor's
cloud, and the Power BI PostgreSQL connector has no single sign-on pass-through. So `#(authorize)`
and row filters are evaluated for the person or service account whose credential the connection
holds; everyone who can open that dashboard sees those rows, and every access record names the
credential's owner, not the viewer. Blocking or deleting that owner breaks the dashboard for
everyone.

**Recommendation:** one connection per role, each holding a service-account token. An admin creates
a service account per role (for example one per region), gives each connection its own token, and
shares each dashboard only with that role. The product docs and the connection screen say this
plainly.

## 7. Freshness, addressing and consistency

- **Freshness v1** ([freshness.md](freshness.md#3-planned-freshness-design-v1)). Evaluated per
  statement at the pin (`service/materialization/domain/freshness.ts`), aged from the original data
  through chains. Past `freshness.max` the exposure is **withdrawn**: refused by name, absent from
  the next catalog sync. The sidecar has no live leg, so this holds whatever `fallback` says, as an
  extract always refuses. A stale-but-not-expired exposure is served; its `dataAsOf` is in the
  listing (a `NoticeResponse` is the only in-protocol channel, and BI tools ignore it).
- **The planned stored-table address change.** A planned release gives stored tables new physical
  addresses, and every stored table rebuilds once under its new address. Until its rebuild binds, a
  stored exposure is absent with a reason; its stable name comes back unchanged once it binds.
  Generations are never compared across addresses. Phase 1 ships after that change or tests it.
- **Columns are a contract.** Adding a column changes the table in place. Removing, renaming or
  retyping one makes the exposure absent (`contract_changed`) until the author restores it or picks
  a new `name=`. It is checked at load and at bind.
- **Expiry is prompt; listing changes are not.** An exposure past `freshness.max` is refused from
  the next statement. An exposure removed from the listing (unexposed, or absent for a new reason)
  is refused at most one listing bound after the version that removes it binds
  ([section 4](#publisher-resolves-exposures)). A new exposure or column appears at the next catalog
  sync.

## 8. Cleanup and retention

Per-statement pins keep this to the existing rules, made explicit. This is the one statement of
the retention rule; other sections link here.

- **The sidecar reports what it serves in its `/status`**, per (environment, package, version), the
  manifest digest, the way a worker reports `boundManifestDigest`. **It keeps reporting a version
  until every statement pinned to it has finished**, and only then moves to the newer one: BI Import
  statements run far longer than a typical query.
- **The host's cleanup treats the sidecar as a serving replica** for that purpose: it drops a
  superseded version's tables only once no worker and no sidecar still serves that version. BI
  replicas count as serving for cleanup but **never receive routed queries**: they are not placed,
  rebalanced or routed to.
- **The reclaim grace stays well above the statement timeout.** A pin lasts one statement, so the
  rule is the host's retired-table grace ≥ 2 × the BI statement timeout. It is a config
  precondition, checked at startup. Standalone, `service/materialization/run/reclaimer.ts` already
  keeps any table a committed run references; the same inequality holds against its grace.
- **Snapshot expiry stays age-based** (about a week is typical), and pin age, at most one statement
  timeout, stays far below it, asserted at startup. Age-based expiry, never of a snapshot a bound
  version names, is the one retention rule across pipelines, extracts and BI; there is no
  per-snapshot pin store and no pin report.
- **The served-version report is a lease.** The host counts a sidecar's report only while it is fresh:
  one not renewed within the listing bound plus the BI statement timeout no longer holds a version.
  A sidecar whose report has not been acknowledged within the listing bound refuses every statement,
  as it does without a listing ([section 4](#publisher-resolves-exposures)), so by the time its
  lease lapses nothing it runs can still read that version. A crashed or partitioned sidecar
  therefore neither holds a version forever nor loses it while still serving.
- **Open source, two places.** The reclaimer expires an extract generation's snapshots only after a
  reclaim drops its tables (`expireGenerationSnapshots`, called from `reclaimer.ts`), which the grace
  rule above already covers. Every other snapshot expires only when an operator runs a storage
  cleanup (`cleanupStorageFiles` in `service/materialization/run/storage_admin.ts`, behind the admin
  API's `DELETE /api/v0/catalogs/{catalogName}/snapshots`). It keeps the catalog's head and every
  extract generation's snapshot but takes age cutoffs, so with a sidecar configured those cutoffs
  stay above 2 × the BI statement timeout, checked by the cleanup route. A statement timeout bounds a
  statement's age, not its snapshot's: a pipeline table's bound snapshot can be older than any
  cutoff once a later commit makes it non-head, and today's cleanup does not keep it. So before
  pipeline exposures ship, the cleanup's keep set also takes every snapshot a bound manifest names,
  as `expireGenerationSnapshots` already takes a `keep` set. "Never by age alone" holds inside
  Publisher too.

## 9. Operations

- **Audit: one access record per statement** ([access-record.md](access-record.md)), reusing its
  fields: `caller` carries the credential id (never the token), `source`, `fieldsRead` and `path`
  say what was read, `decision` is `open`, `admitted` or `filtered`, with `secureGivens`, `rowCount`
  and `outcome`. A statement can join exposures with different gates, so the record carries one
  entry per exposure read (its `source`, `fieldsRead`, `decision` and `secureGivens`) where today's
  record has one of each. Catalog queries are counted per session, not recorded one by one. A
  session open and a session close event bracket each session's per-statement records. A host that
  keeps its own audit trail records each login per package and joins the per-statement records to it
  ([open question 4](#14-open-questions)).
- **Cost limits.** Statement time (at most half the reclaim grace); bytes read and bytes returned,
  per statement and per credential-hour (new: Publisher has no byte limit today); memory and threads
  per instance under the existing DuckDB caps; sessions per credential and in total; a maximum
  session lifetime. Every refusal is counted by reason. No row cap by default, since Import reads
  tables whole.
- **Metering.** `statement_usage` with a new `surface: "bi"` value (today's are `serve`, `sql`,
  `build` and `load`) and `bytes_out` from day one, so egress is measured even before it is billed.
  A host admits the sidecar as a usage source and decides whether `bi` is billed.
- **Connection sessions.** Each instance's attach and running statements hold backends on the
  DuckLake metadata database. Following the connection-sessions design (the connection is the unit
  of isolation; a separate process has its own session broker, as
  [build-runner.md](build-runner.md) describes), size them per connection with the standard pool
  settings; the host sizes the total against its catalog database's connection pooler. A
  per-process cap is the backstop.
- **Multiple catalogs.** An environment can have several storage destinations and managed
  connections, each its own catalog. An instance attaches each catalog its exposures live in, with
  that catalog's reader role and its own scoped read secret; the path scope and the `inlining_on`
  check apply per catalog.
- **One DuckDB pin.** The sidecar runs Publisher's own DuckDB, 2.0.1 once #2500 (open) lands,
  reading DuckLake formats 1.0 and 1.1. There is one pin, shared, and the governed SQL is compiled
  for the same engine and attach alias it runs on. A CI check over `ENGINE_MAX_FORMAT` keeps the
  sidecar from lagging a format Publisher writes. Extensions are baked into the image (no network
  `INSTALL`), and each pinned extension is re-checked under the lock on every bump.
- **Monitoring.** Domain metrics: logins and statements by outcome, sessions closed by reason
  (`givens_changed`, `withdrawn`, `revoked`, `gateway_unavailable`, `lifetime`, `limit`), pin age,
  catalog backends per process, listing age. HTTP-derived SLOs do not see this port
  ([open question 5](#14-open-questions)).

## 10. Open source and a managed host

The split follows the placement rule: capability in open-source Publisher, reliability and
operations in the managed host (Credible, for the managed offering).

| Open-source Publisher                                                                            | Managed host                                                                  |
| ------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------- |
| `#(expose)`, its load checks, the exposure listing                                               | The BI personal access token: issue, scope, revoke                            |
| The internal governed-SQL route                                                                  | Gateway login and re-verification; the trusted-givens policy per exposure     |
| The sidecar: front, `pg_catalog` emulation, SQL boundary, instances, pins, limits, access record | The sidecar's deployment, identity, TLS, TCP load balancers, DNS              |
| The operator credential file and local login, loopback by default                                | Cleanup that treats the sidecar as a serving replica; retention preconditions |
| Freshness, contract and address handling                                                         | Its audit trail, metering, prober, SLOs                                       |
| The Metabase and Superset suite                                                                  | A catalog connection pooler and read replica before GA                        |

## 11. Phases, gates and owners

Each phase ends at a gate: a list of pass/fail checks, each with a proof (a spec, a suite run, or a
signed review). Nothing ships to users before phase 1's gate passes.

**Phase 0: the stack.** Owner: Nathan (proposed); security sign-off by a second reviewer. Licensed
accounts for Power BI, Tableau, Looker and Omni are provided by the maintainers (owner to be
named). If Omni cannot be verified, phase 0 passes without it and Omni is listed as unsupported.

| Check                                                                                                                                                                                                                                                                                            | Proof                                                         |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------- |
| The TypeScript front completes each tool's startup handshake, catalog sync and a whole refresh (transactions, cursors, `SHOW`, `DISCARD ALL`, `DEALLOCATE`): Power BI (Import, DirectQuery), Tableau (live, extract), Looker (a fan-out join for symmetric aggregates), Omni, Metabase, Superset | Recorded catalog queries per tool; numbers equal Malloy's     |
| Each tool's Postgres-dialect SQL runs, translated where DuckDB differs                                                                                                                                                                                                                           | The recorded statements replayed per tool                     |
| Each tool's password field accepts the token length                                                                                                                                                                                                                                              | Recorded per tool                                             |
| On DuckDB 2.0.1, the re-audited deny lists and `managed_catalog_scope` refuse every non-SELECT, every metadata function and `__ducklake_metadata_*`, `COPY`, `ATTACH`, `INSTALL`/`LOAD`, secrets and settings readers                                                                            | A fail-on-revert spec per case                                |
| Each pinned extension works under the lock                                                                                                                                                                                                                                                       | A spec per extension version                                  |
| Scoped read secrets cannot read another table's files; no write path exists                                                                                                                                                                                                                      | A spec on `gs://` and `s3://`, formats 1.0 and 1.1, encrypted |

**Phase 1: the approved scope, with authorize.** Owner: Nathan (proposed) for Publisher and the
sidecar; the managed host's service team for the token, the gateway login, the deployment, the
load balancers and the cleanup integration.

- `#(expose)` live, for the phase-1 rows of the eligibility table; load errors and absent reasons as
  in [section 3](#3-what-can-be-exposed).
- `#(authorize)` evaluated at login. An exposure whose governed SQL reads any given, a gate's or a
  `where:`'s, is absent (`reads_givens`).
- The exposure listing, the governed-SQL route, per-statement pins, freshness, the access record,
  limits, metering.
- Login and re-verification through the host's gateway, failing closed; local login in open source.
- **Gate:**
  - specs fail on revert for every load error and absent reason, `reads_givens` included;
  - for several identities (people with different attributes, a service-account token, and an
    identity every lock denies), the rows a BI statement returns equal a live Publisher query's at
    the same pin, as a differential spec over the same compile;
  - an `#(authorize)`-denied exposure is absent for one identity and present for another;
  - a revoked token is refused within the stated bound, and a gateway outage closes the session;
  - an expired exposure is withdrawn; a rebuilt exposure keeps its name;
  - no table is dropped under a running statement;
  - the integration suite passes ([section 12](#12-integration-tests)).

**Phase 2: row filters.** Owner: Nathan (proposed).

- Admit exposures whose governed SQL carries a row filter, when every given it reads is one the
  gateway supplies. Any other given read stays absent.
- At load, prove each exposure's row filters (`#(access_filter)` and secure-given `where:`) compile
  against the exposure's built table alone. A filter that reads a column the table lacks, or needs a
  join or a live leg, is an authoring mistake and fails the load
  ([section 3](#3-what-can-be-exposed)), rather than surfacing as a per-session absence.
- **Gate:** the phase-1 differential, extended to row-filtered exposures across the same identities;
  a spec fails if the sidecar takes the ungrafted `check()` path; a fail-on-revert spec for the
  load-time filter check.

**Later: stored tables, with write-once stored generations.** Materialized plain sources and
incremental in-place builds, once stored tables have their own generations and recorded snapshots.

**GA (managed host).** A catalog connection pooler and a read replica are in place, the
Postgres-wire prober runs, and the public port has its owner's sign-off. Owner: the service team.

**Dependencies.**

- DuckDB 2.0.1 and DuckLake 1.1 in Publisher (#2500, open), with its prerequisite fix for
  BigQuery reads under 2.0's lockdown (#2575, open): one shared pin.
- The planned stored-table address change, and stable names over it.
- The connection-sessions broker: per-connection sizing of metadata backends.
- Write-once stored generations: the "Later" rows.
- The published surface (#2558, open): the column list.
- Freshness v1.
- The `#(pipeline)` route live: the phase-1 dlt and dbt row.
- The managed host: the BI personal access token, the gateway login, and a catalog connection
  pooler and read replica before GA.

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
- **Row equality:** for each identity, rows equal the live query's (phase 1 for ungated and
  authorize-gated exposures, phase 2 for row-filtered ones).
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
- **One snapshot-retention rule across pipelines, extracts and BI:** the age-based rule in
  [section 8](#8-cleanup-and-retention). Pipelines expire only snapshots no bound version reads,
  extracts pin a snapshot per query, and BI pins one per statement, all far inside it.
- **Shared conventions.** The build runner and the sidecar are both separate Publisher processes:
  the same image, registry-derived settings, `${VAR}` secrets and `/status` reporting.

## 14. Open questions

1. **The annotation's name.** Decided: `#(expose)`. Never `#(export)`; check its near-miss
   distance from `extract`.
2. **The snapshot-retention rule.** Recommendation: the single age-based rule of
   [section 8](#8-cleanup-and-retention).
3. **Per-credential quotas.** Recommendation: bytes returned per credential-hour and sessions per
   credential in phase 1, in the sidecar's config; per-organization totals once usage is billed.
4. **The caller on a host's per-statement audit row.** A host's per-statement access table may
   deliberately hold no caller identity, keeping identity only in its per-login record, because of
   who can read that table. Recommendation: keep that rule and join statements to the login by a
   session or trace id; if a per-statement caller is needed, use an opaque credential id (never an
   email or the token), as an explicit reversal of the host's rule.
5. **The Postgres-wire prober and SLOs.** Recommendation: a prober spec that logs in through the
   public load balancer with a probe token, lists one exposure and checks a row count, starting as a
   candidate SLO; success-rate and latency SLOs from the domain metrics, not HTTP metrics.

## Sources

- Power BI PostgreSQL connector:
  <https://learn.microsoft.com/en-us/power-query/connectors/postgresql>.
- Looker dialects: <https://docs.cloud.google.com/looker/docs/dialects>.
- Omni Postgres connection: <https://docs.omni.co/connect-data/setup/postgres>.
- MotherDuck Postgres endpoint: <https://motherduck.com/docs/sql-reference/postgres-endpoint/>.
- Duckgres, an open-source Postgres-wire server over DuckDB, and its compatibility matrix.
- pg-gateway, an open-source Postgres-wire gateway library in TypeScript.
- pg_duckdb: <https://github.com/duckdb/pg_duckdb>; the per-session attach probe was run locally on
  2026-12-08 against `pgduckdb/pgduckdb:18-v1.2.2`.
- DuckDB 2.0 configuration reference: <https://duckdb.org/docs/2.0/configuration/overview>.
- DuckLake access control: <https://ducklake.select/docs/stable/duckdb/guides/access_control>.
- Quack: <https://duckdb.org/quack/>.

# Extracts (in development)

> **Not usable yet.** No release binds or builds an extract yet. This page records the rules the
> implementation follows and, under [The contract](#the-contract), the wire contract a control plane
> builds against, which is **in development and not yet emitted by any release**.

An extract is a copy of a named query's rows in a managed DuckLake database, read in place of the
origin and never answered live:

```malloy
#(extract) into="credible.orders" bytewise=["name"] freshness.window="1h"
query: orders_extract is pg.table('public.orders') -> { select: id, account_id, name, amount }

source: orders is credible.table('orders') extend { measure: revenue is amount.sum() }
```

## Readers are bound at load

`credible.table('orders')` in a package that declares the extract compiles to that package's own
table in the storage destination over `credible`'s catalog, never to `credible`'s `main.orders`
and never to the origin. When the table cannot answer, the query fails with a 409:
`EXTRACT_NOT_BUILT`, `EXTRACT_REFUSED` (refused when the package loaded; the message says why) or
`EXTRACT_EXPIRED` (older than `freshness.max=`; with no `freshness.max` the last good table
serves). The destination must build into its own `destinationSchema`, never `main` or a schema the
managed connection reads. A package reads only its own extracts; `.sql()` and `sql_*` are refused
on a connection a package extracts into.

## The table's name

Each extract's content address is `<target>__x<hash>`, and each build of it writes a new
generation, the table `<target>__x<hash>__g<generation>`; a refresh binds the new generation and
recompiles its readers, and no table is refreshed in place. The hash covers the extract query's text and the
text of every definition it reads, its `into=` target, the environment and package, and the
identity of each connection it reads. It does not cover the package version (a new version with
the same query reuses the table) or the SQL Malloy emits (an upgrade does not rename it).

A connection's identity is the dataset it reaches, the same fields Credible's connection
fingerprinter reads:

| Connection | Identity |
|---|---|
| Snowflake | account, database, schema |
| BigQuery | the data project: `defaultProjectId`, else the key's `project_id` |
| Postgres | host, port, database (from a connection string, its credentials and parameters dropped) |
| Trino | server, port, catalog, schema |
| Databricks | host, default catalog, default schema |
| MySQL | host, port, database |
| SQL Server | server and port, or instance; database |
| MotherDuck | database |
| DuckLake | data path, metadata schema, the catalog database's host, port and name |
| DuckDB | its name, and each attachment's identity (an Azure attachment's host, container and path, its SAS dropped) |
| Other | its whole configuration, every secret field dropped |

Never a password, key, token or SAS, so rotating a credential keeps the table. Never the principal
(user, role, service account): **an extract holds what the principal that built it could see**,
and the next build writes what a new principal sees, under the same name; row visibility per
caller is the reader's gates' business. Not compute or billing (a warehouse, a billing project, a
BigQuery location), and not `setupSQL`, which can carry a secret. Pointing a connection at another
host, database or project renames the table, and the next build writes a new one.

## The contract

**In development; not yet emitted by any release.** Every field, state, code and reason below is
fixed here so a control plane can build against it ahead of the implementation. `api-doc.yaml`
(v0) and `api-doc.v1.yaml` declare the same shapes under the same component names. Publisher's
phase 3 emits the manifest fields, the `/status` extracts, the path-report kind and the errors;
`neverLive` follows phase 4.

### The build plan

An extract query's `PersistSourcePlan` carries `extract` (`ExtractPlan`). Its mechanism is `query`
(`origin` in v0, `kind` in v1), since an extract annotates a named query.

| Field | | Meaning |
|---|---|---|
| `target` | required | `<connection>.<name>`, as `into=` names it (`credible.orders`) |
| `address` | required | `<name>__x<16 lowercase hex>`, the content address ([The table's name](#the-tables-name)). Equal addresses share tables, so a version whose extract is unchanged binds the previous build's table with no build |
| `queryName`, `modelPath` | required | the extract query and its file |
| `freshnessWindowSeconds` | required | `freshness.window=`: stale past it (a signal, never a refusal) |
| `freshnessMaxSeconds` | optional | `freshness.max=`; no default |
| `bytewise` | | the paths `bytewise=` lists; empty when none |

`neverLive` (an optional boolean on `PersistSourcePlan` and on each `refusedSources[]` entry, v0
and v1, absent meaning false) says a plan entry's table is the only answer its readers get, so a
host never plans or serves it with a live fallback. Publisher emits it only once readers fail
closed end to end on every serving surface (phases 1 and 4). Until then it is absent, an
extract's entry included, and the control plane's fleet gate keys on the release that first
emits it.

### Manifest entries

A host writes one entry per extract target on the manifest it binds to a version: the ordinary
entry, plus `extract` (`ExtractManifestFields`).

| Field | | Meaning |
|---|---|---|
| `sourceEntityId` | required | the extract query's plan entry's |
| `physicalTableName` (v0), `tableName` (v1) | required | `<address>__g<generation>`, for this version's `ExtractPlan.address` |
| `storageDestinationName` (v0), `destinationName` (v1) | required | the storage destination over the target connection's catalog; the table is in its `destinationSchema` |
| `extract.target` | required | as `ExtractPlan.target` |
| `extract.generation` | required | an integer, 1 or more, the host assigns per build of the address; the table name's suffix. Publisher orders nothing by it, so naming an older generation rolls back to it |
| `extract.builtAt` | required | when the build that wrote this generation committed. Durable: stored as written and repeated on every manifest that names the generation, a later version's included. An extract's age is now minus `builtAt` (`dataAsOf` is not read for an extract) |
| `extract.freshnessWindowSeconds` | optional | the window the host holds it to; absent, the plan's |
| `extract.freshnessMaxSeconds` | optional | no default. Publisher enforces the smaller of this and the declaration's `freshness.max=`, per query. Absent from both, the generation answers however old it is, so the last good table serves while refreshes fail |

The entry carries no `neverLive` (Publisher derives it from the compiled model) and no fallback
(`freshnessFallback` is ignored on it). A manifest names at most one generation per target. An
entry Publisher cannot accept (a name that is not this version's address with this generation, a
destination not over the target's catalog, two entries for one target) binds nothing for its
target, which reports `not_built` with `problem`; the rest of the manifest binds as usual.

### `/status`: extracts per version

Each loaded version that declares extracts carries `extracts`, one `ExtractStatus` per target: on
its `GET /status` entry in v0 (`PackageStatusEntryFields.extracts`), and on `VersionStatus.extracts`
in v1. It is absent on a version that declares none, on one not loaded, and on one whose load failed
on a declaration finding (`loadErrors` names it).

**Publisher is one replica and reports only its own state.** The control plane aggregates. Its
activation gate, which waits for an extract to be built AND bound on every serving replica, holds
until each serving replica reports, for each of the version's targets, `state: bound` with
`generation` equal to the generation the host built (so `manifestGeneration` equals `generation`
and `built` is true), beside a `manifestBinding` whose digest confirms the manifest the host wrote.

| Field | | Meaning |
|---|---|---|
| `target`, `queryName`, `modelPath`, `address` | required | as on `ExtractPlan` |
| `state` | required | `bound`, `not_built`, `refused` or `expired` (below). An open set: read an unknown value as "not serving" |
| `physicalTableName`, `destinationName`, `generation`, `builtAt`, `boundAt` | while a generation is bound (`bound`, `expired`) | the table readers compile to here, its generation and build time, and when this server began reading it |
| `manifestGeneration` | | the generation the bound manifest names for the target; absent when none does |
| `built` | with `manifestGeneration` | whether this server found that generation's table in the destination and read its columns |
| `freshnessMaxSeconds`, `expiresAt` | when a max is in force | the max, and `builtAt` plus the max |
| `finding` | exactly when `refused` | the `ExtractFinding` that refused it |
| `problem` | | why the manifest's entry for the target was not accepted, for a person |

| `state` | Readers get |
|---|---|
| `bound` | answers from `physicalTableName`. A replica that has not yet found a newer generation the manifest names keeps serving the one it has (`manifestGeneration` ahead of `generation`, `built: false`) |
| `not_built` | 409 `EXTRACT_NOT_BUILT`: no generation named, or the named one not found here with none bound before, or the entry not accepted |
| `refused` | 409 `EXTRACT_REFUSED`: refused at load by a finding, most often an origin that changed under a published package. The file's other sources still serve, and a bound generation is not read |
| `expired` | 409 `EXTRACT_EXPIRED`: the bound generation is older than the max in force, or its age could not be read while one is. It answers again once a newer generation binds |

There is no separate "not bound on this replica" state or error: a lagging replica serves its
previous table, one with none answers `EXTRACT_NOT_BUILT`, and the router retries once elsewhere.

### Findings

Every finding (`ExtractFinding`) has a kebab-case `code`, a `location` in model names (file, line,
query, column; never a physical table), a `message`, and, for a refusal, a `why` and a `fix`:
alternatives, first preferred, each an ordered list of edits. `set_query_column` sets an output
column of the extract query to an expression; `set_key` appends to `bytewise=`. An alternative that
changes answers has `requires_confirmation: true`, and an agent applies only unflagged ones and asks
about the rest.

**Declaration findings fail the load** of the package. Each is a line
`<file>:<line>: [<code>] <message>` under "The package's #(extract) declarations cannot be bound:".
The fix is the edit the message names; none carries a `fix` list. `<q>` is the extract query's
name and `<target>` the `into=` value.

| Code | Message |
|---|---|
| `extract-not-query` | `#(extract) on source <name>: an extract annotates a named query, as query: <name>_extract is … -> { select: … }` |
| `extract-invalid` | `#(extract) on <q>: <the annotation's parse problem>`; `#(extract) on <q>: freshness.window has a freshness.window= that is not a positive duration: write a whole number greater than zero and one unit (s, m, h, d or w), such as freshness.window="24h"`; the same for `freshness.max`, with every `freshness.window` read as `freshness.max`; `#(extract) on <q>: freshness.max= is shorter than freshness.window=: an extract would fail before it is ever stale`; `#(extract) on <q>: bytewise= is a list of column names, as bytewise=["name"]` |
| `extract-unknown-key` | `#(extract) on <q>: <k>= is not read on #(extract), which takes into=, bytewise=, freshness.window= and freshness.max=`; `#(extract) on <q>: freshness.<k>= is not read on #(extract): an extract is never answered live, so it takes only freshness.window= and freshness.max=` |
| `extract-into-invalid` | `#(extract) on <q>: into= must name a managed database's connection and a table on it, as into="credible.orders"` |
| `extract-freshness-window-missing` | `#(extract) on <q>: freshness.window= is required: the age past which the extract is stale, as freshness.window="1h"` |
| `extract-target-duplicate` | `<q> extracts into <target>, as <other q> (<other file>)[, …] does: give each extract its own into= target` |
| `extract-refined` | `<name> refines <q>, an extract query, and would extract into its target again: write <name> as its own query, or read the extract through its target's .table()` |
| `extract-query-referenced` | `<name> reads <q>, an extract query, whose rows exist only in its build: read the extract through its target's .table() instead` |
| `extract-in-notebook` | `#(extract) is declared in a notebook, where it is never bound: declare it in a .malloy file` |
| `extract-raw-sql` | `<what> on '<connection>' is refused in a package that declares extracts into '<connection>': its SQL would run on the storage destination's session, which reads every package's tables. Read the table with <connection>.table() instead.` (`<what>` is `A .sql() source` or `A sql_* expression`) |
| `extract-destination-unreachable` | `<target>: no storage destination builds extracts for <connection>: configure one over its catalog whose destinationSchema is not main or a schema <connection> reads` |
| `extract-reader-stored` (phase 4) | `<name> stores a table over <reader>, which reads the extract into <target>: an extract's refresh would not rebuild it. Read <reader> live, or store over the extract query's own source` |

**Refusals refuse that extract alone.** Its readers fail `EXTRACT_REFUSED` and the rest of the
package serves; a publish carrying one is rejected. `<path>` is the output column or a path into it,
prefixed `<q>.`; `<conn>` is the connection read.

| Code | Severity | Message | Why | Fix |
|---|---|---|---|---|
| `extract-table-unqualified` | error | `<q> reads <table> on <conn> without naming its <part>: an extract's table name hashes the dataset <conn> reaches, never a default schema or search path, so name the table in full, as <conn>.table('<qualified>')` (`<part>` is `schema` on Postgres, `project` on BigQuery, `database and schema` on Snowflake) | `an extract that read whatever a session default points at could change its rows with no change to its name` | none (the edit is the message's) |
| `extract-connection-identity-incomplete` | error | `<q> reads <conn>, whose configuration does not say which dataset it reaches (<missing fields>): an extract's table name hashes that, so set <missing fields> on <conn>` | `two different datasets would share one extract's table` | none |
| `extract-type-unmapped` | error | `<path> is <origin type> on <conn>; no DuckDB type holds it exactly` | `an extract must hold every value exactly` | a cast of the column, `requires_confirmation` when it changes values; none when no cast is known |
| `extract-numeric-unconstrained` | error | `<path> is <reason> on <conn>; no DECIMAL of a fixed scale is sure to hold it` | `an extract stores a numeric as a DECIMAL of fixed precision and scale, which the origin does not give this column` | a cast to a fixed DECIMAL, `requires_confirmation: true`, note `rounds to 9 decimal places at the origin; pick the scale the values need` |
| `extract-collation-unacknowledged` | error | `<path> <reason> on <conn>, so 'Acme' = 'ACME' may hold there; extracted, it compares bytes, and 'Acme' != 'ACME'`; when unknown, `could not determine how <path> compares on <conn> (<reason>); confirm it is safe to compare exactly` | `a filter, a grouping, a join or an access gate over this column can answer differently once extracted; a deny-list gate fails open` (unknown: `if it compares differently at the origin, a filter, a grouping, a join or an access gate over it can answer differently once extracted`) | a cast to a byte-comparing type when one is known, then a `bytewise=` entry (always `requires_confirmation`) |
| `extract-collation-order` | info | `<path> orders by <collation> on <conn>, by bytes extracted` | `equality is unchanged; order_by, min, max and range filters over it can differ` | none |
| `extract-origin-unreachable` | error | `<conn> could not describe <q>: <error>` | `an extract's types and collations are read from its origin; it never falls back to Malloy's own types` | none |
| `extract-origin-unsupported` | error | `<conn> is a <dialect> connection; an extract reads from Postgres or BigQuery` | `an extract's columns are described from its origin, which this dialect cannot do yet` | none |

Postgres `sum`, `min` and `max` over `numeric(p,s)` keep scale `s` with no cast; any other
unconstrained numeric (a bare `numeric`, `avg`, column arithmetic) is
`extract-numeric-unconstrained`. `citext`, a domain over it and `citext[]` are
`extract-collation-unacknowledged` whatever collation they report.

A refused extract appears in `BuildPlan.refusedSources` with `reason` `extract_finding` (v0) or
`EXTRACT_FINDING` (v1), the finding as `extractFinding`, and `neverLive` once it is emitted.

### The path report

A query that read one or more extracts reports `servedBy.kind: extract`, with `servedBy.extracts`
listing each: `target`, `physicalTableName`, `generation` and `builtAt`, all required.

### The `EXTRACT_*` errors

A reader that cannot be answered fails 409 with `reason` `EXTRACT_NOT_BUILT`, `EXTRACT_REFUSED` or
`EXTRACT_EXPIRED`, in the existing error body: v0 adds `extract`, and v1 carries the same object as
`details` (`ExtractUnavailableDetails`).

| Field | | Meaning |
|---|---|---|
| `target`, `queryName`, `modelPath` | required | the extract, as the model names it; never a physical table |
| `refusalReason` | with `EXTRACT_REFUSED` | the refusing finding's code |
| `generation`, `builtAt`, `freshnessMaxSeconds` | with `EXTRACT_EXPIRED` | the expired generation, when it was built (absent when its age could not be read, and the query fails closed) and the max in force |

The message is
`<reason>: the extract into <target> (query <q> in <file>) cannot answer: <phrase>[ (<detail>)]. Its readers are answered only from its own table, never from its origin or from another table of <connection>.`
`<phrase>` is `it has no built table here yet`, `it was refused when the package loaded` or
`its table is older than its freshness.max=`. `<detail>` is `<code>: <finding message>` for a
refusal, and `built <n>s ago; freshness.max="<max>"` or
`its table's age cannot be read, and freshness.max="<max>" holds` for an expiry. Branch on
`reason`, never on the message.

### Wording the implementations still owe

These are chosen here, and the phase PRs match them:

- phase 1 (#2197): `extract-table-unqualified`, `extract-connection-identity-incomplete` and
  `extract-destination-unreachable` as worded above; `extract-raw-sql` in the
  `<file>:<line>: [<code>] <message>` form; `extract-invalid` for `freshness.max` with every
  `freshness.window` replaced, its example included; `extract-type-unmapped` in phase 2's wording;
  the generation suffix `__g<generation>` on the bound table's name.
- phase 2 (#2195): none.
- phase 4: `extract-reader-stored` as worded above.

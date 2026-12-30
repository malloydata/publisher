<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Ingest: dlt streams into one table each

> **Status: planned for 0.33.0,** in the rows of [its plan](plans/0.33.0-plan.md) whose names start with I. This page
> is the text that those rows follow. No server pulls a table, or reads the tag, before the last of them, the switch.
> Until a row lands, the routes, fields, codes, files and commands it adds are not there, whatever tense this page
> uses. What ships today: the `dlt-sync` skill with a
> loader of its own (`check`, `run`, `reset`, [Appendix B](#appendix-b-retiring-the-skills-loader)), and the
> environment's `syncs` field, which goes ([Appendix M](#appendix-m-removing-syncs)).
> A name in [Names](#names) is unconfirmed. This page owns what an ingest adds: the declaration, its sources and
> credentials, who owns a landing schema, a stream's table and its commit, progress, the stop signal, what is dlt's own
> in the child, and what the `dlt-sync` skill does. [§1](#1-where-this-sits) names the page that owns each shared part.
> Short paths are in [Appendix J](#appendix-j-pins-and-sources).

## Summary

**The idea.** One tag on one source declares one ingested table, whole: the source it comes from, its settings, and the
name of the credential it is pulled with. The source's `type:` is the contract its rows must meet.

```malloy
##! experimental.virtual_source
type: OrderT is { id :: string, status :: string, amount_cents :: number, updated_at :: timestamptz }
type: RateT is { currency :: string, rate :: number }

// one file over https
#(pipeline) dlt="url" url="https://example.com/rates.csv" freshness.max="2d"
source: rates is lake.virtual('public_data.rates')::RateT

// one API request, described here: dlt's declarative REST source, config only
#(pipeline) dlt="rest_api" base_url="https://api.acme.com/v1/" path="orders" data_selector="data"
#(pipeline) primary_key="id" cursor="updated_at" cursor_param="updated_since" paginator="cursor"
#(pipeline) paginator.cursor_path="meta.next" credential="acme-api" freshness.max="3h"
source: orders is lake.virtual('acme.orders')::OrderT extend {
  measure: open_orders is count() { where: status = 'open' }   // the bound snapshot, or a test's fixture
}
```

The package's one schedule, `"materialization": { "schedule": "0 * * * *" }` in `publisher.json`, pulls both hourly.

**A stream is one stable table, `<schema>.<table>`,** named once, in the root. Publisher builds it as a pipeline with
`runner: dlt`: each run pulls through the dlt child and commits each stream once, through the load primitive admin
loads use. A generation is that commit's DuckLake snapshot, and readers are pinned to it. Progress is read from the
table, so nothing a snapshot expiry removes is load-bearing.

**Three rules hold throughout.**

1. The tag is the declaration; only the plan entry copies it.
2. A manifest entry is the right to read. Owning the schema is the right to write, which is to pull.
3. A stop is a failure that a rerun cannot pass and that is the source's own (§5), and is read from there.

The environment holds only what a model must not: the landing connection, which is `managed` and has a storage
destination over the same catalog, and `credentials`:

```jsonc
{
  "name": "examples",
  "connections": [
    { "name": "lake", "type": "ducklake", "managed": true,
      "ducklakeConnection": {
        "catalog": { "postgresConnection": { "host": "pg", "databaseName": "lake", "userName": "lake_reader", "…": "…" } },
        "storage": { "bucketUrl": "s3://acme-lake" } } }
  ],
  "storageDestinations": [
    { "name": "lake_builds", "type": "ducklake",
      "ducklakeConnection": {
        "catalog": { "postgresConnection": { "host": "pg", "databaseName": "lake", "userName": "lake_writer", "…": "…" } },
        "storage": { "bucketUrl": "s3://acme-lake" }, "destinationSchema": "materialized" } }
  ],
  "credentials": [
    { "name": "acme-api", "hosts": ["api.acme.com"], "secrets": { "token": "${ACME_TOKEN}" } }
  ]
}
```

**Cost.** The release that ships ingest reads a route that was reserved, takes v0's `sql` out of `required`, and drops
`syncs`. Accepted costs: reclaim is snapshot expiry, never a dropped table; a table's columns are the union of what its
readers declare, and a column is NULL in every row pulled by a version that didn't declare it, until a reload (§10, item
11).

**Decided:** Appendix A's rows, and §10's questions as recommended there, but for the rename in question 4, which waits
for its signature.

**Out of scope:** dlt in Publisher's own process, whose image has no Python · transforms at extraction · change data
capture · admin authentication · Python sources other than Publisher's own · a host's half of the build runner ·
indexing · bounded standalone reclaim.

```mermaid
flowchart LR
  RUNS["a package's run: standalone, or a build runner"] --> B["pipeline builder"]
  B -->|"request and events"| C["dlt child"]
  B -->|"one load per stream, with its pipeline record"| T[("schema.table: its snapshots the generations")]
  T -. "max(cursor), count(*)" .-> B
  T -->|"AT (VERSION => n), n from the manifest entry"| R["readers"]
```
*Picture 1. One run, one table per stream, readers pinned to a snapshot.*

## 1. Where this sits

Ingest joins Publisher's one build path. [Inputs](inputs.md) owns binding, contracts and refusal; the
[materialization architecture](materialization-architecture.md) owns the plan, instruction, run and manifest;
[extracts](extracts.md) owns the never-live reader and its pinning;
[materialization](materialization.md#build-a-materialization) owns runs and the scheduler; the [build
runner](build-runner.md) owns where a build runs behind a host; [external pipelines](external-pipelines.md) owns the
child contract and the origin kind.

## 2. Declaring a stream

**`#(pipeline) dlt="<source>"` sits on a source rooted at `<connection>.virtual('<schema>.<table>')::<T>`,** the
injection point inputs' provider row names. The root's handle is the table and nothing repeats it. The handle goes
through the package-provider step, new code (D19): it counts as answered elsewhere, as an extract target does, so
publish never needs the table, and it reports `load-table-unbuilt` until the first build, once its schema is readable
(§3). One shape does need it: SQL that embeds a query over the source (`%{ … }`) can't be compiled before the table
exists, so that publish answers 424, naming the table; the column check at the bound snapshot replaces the head check
the handle skips. The root's connection is the landing: a `managed` DuckLake connection with a storage destination over
the same catalog, whose credentials the build writes and commits with
([connections](connections.md#a-managed-connection-writes-with-its-destinations-credentials)). Otherwise a new publish
is refused, `pipeline-landing-invalid`, naming what is missing. The note sits on the source, never the `type:`: a type
names no producer ([inputs §1](inputs.md#1-the-rule-and-its-terms)).

| Key | Rule |
|---|---|
| `dlt` | a source Publisher ships: `url`, one file over https, or `rest_api`, one API request ([Appendix L](#appendix-l-the-rest_api-source)). Another name is `pipeline-source-invalid`, which lists them |
| `stream` | held for a source with several streams. Both shipped sources read one, so it is `pipeline-unknown-key` |
| `credential` | names an environment credential ([§7](#7-execution-and-security)); optional when the source needs no secret |
| the source's settings | flat keys (`base_url`, `path`), a nested one dotted (`options.header=false`), checked against the source's manifest: an unknown key is `pipeline-unknown-key` and lists the settings |
| `freshness.window`, `freshness.max` | resolved as an extract's, from the note; with no max, the bound is twice the window ([freshness](freshness.md#5-open-decisions), Decision 12) |

`dlt`, `dbt`, `stream`, `credential`, `freshness.*` and, held for later, `refresh`, `tests` and `cadence` are reserved:
the source registry refuses a source that declares one as a setting, so flat keys cannot collide. Every string value
is quoted ([Appendix C](#appendix-c-declaration-rules)).

**The manifest** says each source's settings, secrets and streams. It is a JSON file generated from the sources and
shipped in the server (`packages/server/dlt/sources/manifest.json`), whose image has no Python, so a load checks a tag
with no pull, and `dlt sources` prints it.

**Nothing else is the author's.** Mode, key, cursor and lag are the dlt resource's hints; for `rest_api` the
model is the source, so `cursor` present means merge, by `primary_key`, and absent means replace, keyed when
`primary_key` is set. A pipeline's fallback resolves to
`refuse`, fixed, as an extract's and a dbt output's do ([freshness](freshness.md#5-open-decisions), Decisions 6 and
13): a pipeline output is never live. So `neverLive` derives from it, and `freshness.fallback` on the note is an
unknown key.

**The type is the declared contract and the field list,** and is required. Its columns become dlt's column hints under
`data_type: "freeze"`, so a value that doesn't fit fails its range rather than landing in a variant column ([inputs
§9](inputs.md#9-decided-and-open), item 2). Only declared fields are pulled. Ids that may exceed 2^53 and exact money
are declared `string` (item 5). `dlt preview` pulls a bounded window and prints the `type:`, the tag and the source line
to paste ([§6](#6-the-skill)).

## 3. The stream's table

**One stable table per declaration, in a schema one package owns.** The load that writes a table
marks it in the same transaction ([whose table it is](materialization.md#whose-table-it-is)); the mark stays main's
write guard, and admin writes into an owned schema, a compaction aside, are refused as a destination's are
(`SCHEMA_IS_DESTINATION`).

**Ownership gates pulls, never reads.** Standalone, the first pull into a schema records its owner; behind a host, the
host decides the owner, and may record it as early as its first plan. The record is
`(catalog, schema) → (environment, package)` (D17), the `schema_claims` table: one owner for a schema of a catalog,
whichever environment it is in, because two environments' connections can attach one catalog. The catalog is keyed by
the identity main matches a managed connection to its destination by, because two connections can attach one. The
record holds while the package's live version declares a pipeline into the schema, so publishing without the tag, a
delete or a rollback past the tag lets another package of the same environment take the schema over, with no code of
its own. Standalone, the live version is the latest;
behind a host, the host decides which version is live. One function takes ownership, under one lock:

| The schema | Outcome |
|---|---|
| does not exist | created and owned |
| is this package's | nothing to do |
| has an owner that no longer declares it | taken over |
| has no owner, or its owner's environment is deleted, and is empty or holds only tables this environment's pipelines built | owned |
| has another package as its owner, which declares it | refused, `pipeline-owned-elsewhere`, naming the owner |
| has an owner in another environment, whatever that owner declares now | refused, `pipeline-owned-elsewhere`, naming neither the environment nor the package: land in another schema |
| has no owner and holds any other table, or any environment's storage destination builds into it | refused, `pipeline-landing-invalid`, naming no other environment. A publish and its dry run answer the same |
| had an owner when the run looked, and has none when it claims | refused, `ingest-build-conflict`, naming nobody and retryable: the run did not look at its tables. The next one does |

- **A publish records no owner and is never refused over one.** It fails only where the table says
  `pipeline-landing-invalid`. When another live package
  on this server declares the schema, it succeeds with a package warning, `pipeline-owned-elsewhere`, naming that
  package (v0's `Package.warnings`, v1's `VersionStatus.warnings`). Behind a host the same, and the host's own check
  decides. Publisher refuses only where it knows the owner: at the plan entry, and under the table's lock.
- **A claim is kept when the pull after it fails,** until another package of that environment takes the schema over,
  the environment is deleted, or the admin API drops the schema. That drop is refused while the owner still declares
  the schema. It releases the claim last, and only from the owner it read, so repeating a delete that stopped in
  between finishes it.
- **A schema is a pipeline's or a storage destination's, never both.** The first claim reads every stored destination,
  and a request's write of a destination reads every claim, each inside the store transaction that writes it: of two at
  once, the later is refused. A later pull asks nothing about destinations.
- **A run reads the landing table's mark before it calls the source,** and is refused there as its load would be,
  `pipeline-owned-elsewhere`. The check under the table's lock still decides.
- **A pull asks whether its version may still read its sources and write** ([inputs.md](inputs.md), §5), for its own
  table, before it claims, reads or creates anything in the catalog, and again before its load. If not, it fails as any
  build does, `source_refused`.
- **A config or boot load asks about ownership for its storage destinations alone,** so a restart never refuses an
  owner's read.
- **Publisher's own planner takes ownership,** in its scheduler or a run without `buildInstructions`: it creates the
  schema, opens every connection of the environment again if one lists it, and derives the plan again. A refusal fails
  that entry with the row's code, and the run's other entries build. Owning a schema grants no read: another package
  reads its tables only once the operator lists the schema in `readableSchemas` ([schemas a pipeline
  owns](ducklake.md#schemas-a-pipeline-owns)). A create or an update that points a storage destination at an owned
  schema, any environment's, is refused with a 400. A configuration load or a restart is not refused: it leaves that
  destination out, logs it, and serves the rest of the environment. The destination's row stays, so a later load serves
  it once nothing owns the schema. A create or a load whose save fails serves no storage destination at all, since no
  row stops a pipeline taking its schema.
- **The catalog login is the only boundary between environments.** Whoever holds it can read all of the catalog, and
  environments that share one are not isolated from each other by ownership or the list. To isolate them, give each a
  catalog of its own: its own metadata schema, role and bucket prefix
  ([schemas a pipeline owns](ducklake.md#schemas-a-pipeline-owns)). A package author does not hold the login, and the
  server keeps an author inside its environment's schemas.
- **One version pulls.** Standalone it is the owning package's latest, else `ingest-version-not-latest`. Behind a host
  the host decides which: an instructed run never meets that check, so a waiting version's own first build runs.
- **A takeover stops the old owner's pulls and nothing else.** A run Publisher had planned for it commits nothing: the
  builder reads the owner under the table's lock and drops the staged rows, `pipeline-owned-elsewhere`. Its versions
  keep their manifest entries, which a refused plan entry never unbinds, so they serve what they served, after a restart
  too, until `freshness.max`.
- **A version never bound has no entry,** so it answers `load-table-unbuilt`. Where another package owns the schema,
  the text names it and the fix: read that package's source, or land in another schema.
- **A run with `buildInstructions` neither records nor checks an owner:** the instruction is the host's decision. So
  behind a host, where the scheduler is [never on](materialization.md#the-standalone-scheduler), Publisher holds no
  owner and needs no setting. The host creates the schema, lists it in `readableSchemas`, cancels the old owner's runs
  at a takeover, and leaves that owner's stored manifests as they are.
- **A landing schema that is not readable yet refuses its source alone,** `pipeline-landing-unreadable`, until the
  first pull creates it. A run with `buildInstructions` also refuses one the host has not listed. The plan, a dry
  run's included, keeps the entry in `sources`, with
  `landing {connection, schema, readable: false}`, beside its `refusedSources` one; main allows both only for a rollup.
  It clears with no reload (Appendix D).

**A version keeps the entry it was bound with.** Behind a host a restart reads the version's stored manifest again.
Standalone, main restores every version of a package from its newest committed run, whichever version ran it
(`newestServingEntries`), less the tables a later run rebuilt, which would lose an older version's entry. So a pipeline
source is restored from the newest committed entry at the version's own address (§4), whichever run wrote it, and a run
never marks a pipeline's table superseded. A rebind after a run does the same.

**Costs.** Two packages can both publish into one schema, warned; standalone, the first pull wins. Until a schema has a
recorded owner, so always behind a host, the admin write guard does not cover it.

**A generation is its commit's snapshot.** The commit's load record gains a `pipeline` member, `{run, digest}`, a
pipeline entry names only a snapshot that has one, and the manifest entry's `generation` and top-level `snapshot` are
both the commit's DuckLake snapshot (Appendix D); the instruction never carries it (E2). Readers are pinned to that
snapshot, `<schema>.<table> AT (VERSION => n)`, by the per-statement rename an extract's readers use, until binding
unification's P2 relation map takes the pin over ([binding unification](binding-unification-design.md)). It is distinct
from the binding push's `generation` (reported as `appliedGeneration`) ([the binding
record](inputs.md#the-binding-record)).

**Binding is inputs'** (§2, D19), and a new generation is no rebind ([inputs
§3](inputs.md#3-resolution-and-binding)). The binding record's relation is the bound snapshot, derived from the bound
manifest; a host's push sends no `target` for it ([the binding record](inputs.md#the-binding-record)). In the package
that declares the pipeline, the landing table is read only through its declared source, in Malloy:
`lake.table('<schema>.<table>')` (with or without `::T`, on any managed connection over the catalog), and SQL that names
the table or embeds the source (`%{ orders -> ... }`), are all refused, since their columns would be read from the
table's head while their rows came from the pinned snapshot. In another package, once the operator lists the schema,
`lake.table(...)` reads the head, unpinned.

## 4. Building a stream

**One builder node per pipeline in the run walk,** pulled by one child (§7): one more builder, with no pass of its own
([materialization architecture](materialization-architecture.md#run)). A chained table in the same run orders after it.

**The base comes from the lake.** Before the pull the builder reads `max(cursor)`, finite and capped by the run's
clock, and the exact `count(*)` from the table at head, with the watermark rules an incremental extract uses
(`finiteMaxSql`, `markCap`), and the previous generation from the newest commit with a `pipeline` load record. A missing
table means a first build, unless a manifest entry names it and the pull has a `cursor` (`ingest-base-moved`,
Appendix G). The instruction states intent only (Appendix D), and the manifest reports the generation
(E2).

**The commit is the load primitive, under the destination's own login.** One `mergeIntoTable` per stream per run, under
the table lock admin loads take, so a build and an admin load of one table never interleave, writing a `pipeline`
member into its load record with the build as author. The lock, the fence and the lake connection all log in to the
catalog as the landing's storage destination, never as the admin API (Appendix D, "The commit's login"). A `cursor`
stream merges by key with its cursor, over every checked range in order; a `none` stream replaces, by key when it has
one. The row allowance is
`max(100, floor(rows before / 5))`, or the run's `maxDroppedRows` (Appendix D). A pull of no rows follows the same
allowance: a replace over it is refused, and one within it empties the table, by a load of one object of no rows typed
as the table. The first pull of a stream commits that empty table too, with its pipeline record, so a source with
nothing in it yet is built and not `load-table-unbuilt`.

**A merge never deletes.** A row deleted at the source stays in the table until a `reseed`.

**A run that names a source is an ordinary pull.** A reload is asked for by `reseed: true`, for a source the request
names (§8). It replaces the table's saved rows with one full pull, so a row the source no longer has is gone from the
table. It commits whole or not at all, a `cursor` stream's ranges included, and it recreates the table in that one
transaction, so the columns are exactly the type's: the way past a retype. Readers of an older version keep their own
snapshot. At the same digest it keeps the row allowance, with `maxDroppedRows` as the way past it. Across a digest
change it skips the default allowance: the old rows came from other settings, so comparing the counts means nothing, and
`reseed` alone finishes the change. A `maxDroppedRows` that was sent holds there too.

**A settings change waits for a reload** (D24). Mixing or serving another endpoint's or account's rows would
be silent. So the plan entry, the commit's load record and the manifest entry each carry `digest`, the sha256 of the
canonical JSON of `{source, stream, settings, credential}`: the settings as the tag writes them, no default filled in,
the source's one stream by name, and the credential's name. An upgrade so never changes a digest, and a shipped source
never changes a setting's default: a different one is a new setting. The name is in it because a token alone can decide
the account, so moving from `acme-test` to `acme-live` would merge two accounts' rows. Two accepted costs: a secret or
an `auth` changed under the same name is not detected, and renaming a credential needs a reload. Freshness, the type and
the source's code are not in it. Both sides compare it:

- **A pull** into a table whose newest pipeline record has another digest fails the entry, `ingest-settings-changed`,
  `retryable: false`, until a reload.
- **A version** binds an entry only at its own address, below, which holds the digest. Otherwise it answers
  `load-table-unbuilt`, and where the digests differ its status row's `problem` says the settings changed and to reload
  the source.

The old version keeps serving its own snapshot meanwhile. A host can hold the new version back until its reload lands; a
package's first version has nothing to wait behind. A new table name needs no reload.

**The address is what landed, not who declared it.** An ingest's `sourceEntityId`, and its entry's `builtAddress`, is a
sha256 of its landing connection's name, its `<schema>.<table>`, its digest, and each declared column's name and type,
sorted by name, the type in a frozen spelling. The model's other text, the package, its version, the environment and
the connection's settings are not in it. So a new version with an unrelated edit has the address of the rows already
landed, and a host binds it to them with no pull. A column added, removed or retyped, a changed setting or a renamed
credential moves it, and that version waits for its own first build. So does another landing connection, so a version
that moves a table to another lake is never bound to the rows in the old one. The cost: renaming the landing connection
is a new address too, and the version waits for its own pull. A takeover with the same connection, settings and columns
keeps it. Main's bind check, `addressMoved`, then declines an entry filed under another address.

**Never a partial range.** The first failed range ends its stream; a merge commits the checked ranges before it; a
replace and a `reseed` commit whole or not at all. The same holds for a lost child (`ingest-child-lost`): the ranges the
host was handed before are valid, so a merge may commit them as a partial, and a replace or a `reseed` commits only if
its stream completed every range it planned. A cancel commits nothing further. Every load refusal maps to a code
(Appendix G). The manifest entry's `dataAsOf` reports the data's as-of as a build fact: `asOf`, the run's start, when
the entry fully committed, even when a sibling stream failed ([freshness](freshness.md#5-open-decisions), Decision 10),
and its last committed range's end when partial.

**A pull that changes nothing,** once the table has its first commit, commits nothing, as main's no-op load does
(`LoadNoOp`). The check is made under the table lock, at the snapshot that load read (`readAt`): the table's column
types there against the types this version declares. A retype that loses data fails the entry, `ingest-type-mismatch`,
`retryable: false`, and the version keeps the entry it has. A match gives an entry filed under this version's own
address, whose `generation` and `snapshot` are both **the table's newest snapshot with a pipeline record at or below it,
whichever address's pull committed it**, and whose `dataAsOf` is this run's `asOf`. So two addresses can name one
snapshot. A column the type adds or widens without loss is a commit.

```mermaid
sequenceDiagram
  participant H as Publisher or build runner
  participant L as DuckLake
  participant C as dlt child
  H->>L: max(cursor) and count(*) at head
  H->>C: request with the boundary, column hints and secret names
  C-->>H: planned, then range_complete per range, up to 8
  H->>H: check the staged ranges against the type
  H->>L: one load under the table lock: merge, or replace within the row allowance, with its pipeline record
  H-->>H: manifest entry: generation (the snapshot), digest, dataAsOf
```
*Picture 2. A crash or cancel before the load changes nothing that serves; the next run reads the table again.*

## 5. Stopping, cadence, serving, retention

- **The stop signal is `retryable: false`** (G2), kind-neutral: on a failure, or as `dlt.retryable` beside
  `dlt.failureCode` on a partially committed entry. **Seven codes that are not retryable never stop a source,** since
  the fault is not its own: `ingest-child-unavailable`, `ingest-files-lost`, `ingest-landing-missing` and
  `ingest-version-not-latest`, and three that are not `ingest-*` codes, `table-ownership-unverified`,
  `pipeline-landing-invalid` and `pipeline-owned-elsewhere`. The scheduler leaves a stopped source out of its runs,
  naming the others in `sourceNames` (D12), and lists each on `materializationSchedule.stoppedSources` as `{source,
  runId}`: a later run succeeds without it, and the failure's code stays on the run named.
- **Cadence** follows freshness's modes like any table ([freshness
  §3.3](freshness.md#33-triggers-windows-or-a-schedule-never-both)). Publishing starts no pull. Behind a host, the host
  starts every run, the first included, and reads the window. Standalone, a run someone asks for starts a pull, or each
  fire of the package's schedule with the scheduler on, and a package has a schedule or windows, never both. The
  trigger that builds a table past its window is freshness's own and is not in this release (§10, item 12), so until it
  is built, a standalone package that pulls on a clock declares a schedule, and a window sets only when data is stale.
- **Serving.** A reader serves its bound snapshot until `dataAsOf` plus its bound (§2), then answers `409
  SOURCE_REFUSED` with `load-table-expired`; before the first build, `load-table-unbuilt`. Stored readers are refused,
  as an extract's are ([extracts](extracts.md#stored-tables-over-an-extract)). An `#(extract)` may read the source: it
  is built after the pull, at the snapshot the pull's entry names, or the bound one when the run pulls nothing
  ([extracts](extracts.md#readers-are-bound-at-load)).
- **New data arrived.** An ingest is a plan entry of its package's run, so that run emits one batch at its end ([inputs
  §6](inputs.md#6-drift-and-recovery)).
- **Retention is expiry by list.** A version with older settings, or a schema's old owner, stays pinned to an old
  snapshot for as long as it serves, so the admin route `POST …/snapshot-expirations` (#3046) takes an explicit
  list: age says nothing about use.
  **No path expires a live table's newest pipeline snapshot,** since a pull that changes nothing names it (§4). That
  aside, a `role: admin` Publisher expires what the host lists; any other listener returns tagged and pipeline snapshots
  in `kept`. Standalone, Publisher expires on its cleanup trigger those no version is bound to or would be restored to.
  - Every cut-off path (the catalog file cleanup, `olderThan`) spares them, one function recognising an
    extract's tag or a pipeline record for both paths. DuckLake itself protects neither. Other snapshots may expire,
    since it keeps every file a remaining snapshot references.
  - The host alone decides what is in use, and its list must not race a publish, a bind, or a run whose manifest it has
    not stored yet; a snapshot that a running build's input manifest names stays off it too. A replica may still read
    the snapshot an entry has just left, and a snapshot's age is its commit's, so the host keeps that one off the list
    for as long as a replica may read it.
  - The snapshot list pages with `before=<snapshot id>` (proposed), so the host reaches every snapshot and not only the
    newest 1,000. A listed snapshot that a load wrote carries its load record's `table` (proposed), so the host can tell
    which table's next snapshot replaced it from one read of the catalog. A table's own load list would take a call per
    table, and can't say whose snapshot an unknown one is.
- **No reclaim drops a pipeline table,** unlike an extract generation (`table_ledger.ts`), since its data cannot be
  rebuilt. Deleting the owning package or its last version leaves the table and its mark, for the schema's next owner
  (§3).

## 6. The skill

`skills/dlt-sync/` is instructions only: it holds no code and pulls nothing into the lake. Authoring rests on two
commands of the server, so a preview and a real run use one release of the child.

- **Authoring.** `malloy-publisher dlt sources` prints the manifest as JSON: each source's settings, its stream and the
  credential types it takes, with no pull and no Python. `malloy-publisher dlt preview <file.malloy> <source>` reads the
  tag from the model and the credential from the server's config, so a nested `json` body or an `auth` needs no second
  form. The author starts from the tag and a type with one field, such as `type: OrdersT is { id :: string }`: preview
  skips the finding that a type lacks the key or cursor. The child stages every field the source sends, up to 1,000 rows
  or 16 MiB, asking for the last seven days when the tag has a `cursor` and dropping no row outside them. A field the
  type does not declare takes the first of `boolean`, `number` (never read from text), `timestamptz`, `timestamp` and
  `date` that every sampled value fits, else `string`, and a nested one is JSON. A timestamp or time finer than a
  microsecond is a `string`; one inside a nested value can't be read, and fails the preview as it fails a pull of that
  file. The command reads the columns and their types from that file, deletes it, and prints each stream's `type:`
  block, tag and source line, ready to paste, with a nested field as a comment to map with `columns`. A field that holds
  a secret is left out and named with the reason, where a pull that declares it fails (§7), and a secret in a field's
  name fails the preview. It prints row values only with `--rows`, since they would put source data in a terminal, a log
  or an agent's context; a column name can itself be data, so treat the output like the data it came from. Its network
  defaults to `any`, which keeps the machine's proxy variables; `public` drops them. It prints the type, the tag and the
  source line only, and says so: a paste keeps the source's own access rules, filters, keys, joins and fields. [Appendix
  F](#appendix-f-the-dlt-childs-own-part) has its exit codes and findings.
- **There is no preview API,** only the command.
- **Diagnosis.** A table from each code in Appendix G to its fix, over the plan, run and status reads that exist.
- **Moving an existing table into an ingest,** and local setup from the shipped lock file (Appendix B).

## 7. Execution and security

**Publisher runs `dlt.command` as a [pipeline child](external-pipelines.md#2-the-child-contract),** one at a time
for each table a run pulls.
Unset, or naming no program, ingests fail `ingest-child-unavailable`, `retryable: false`; a child that could not start
for any other reason, or that ends with no line, is `ingest-child-lost`, retryable. The settings are
`dlt.command`, `dlt.workDir` (where a run's staging lives) and `dlt.stagingMaxBytes`, launch-only: an environment
variable (`PUBLISHER_DLT_*`) or a flag (`--dlt-*`), never config, REST or a push. Behind a host, a build runner is that
Publisher, started with `role: build` (`serve | build | admin`), shipped in 0.26.3 (#2583; D1).

**Whose code runs:** Publisher's own sources, never a package's, and no loose file. The child, its sources, its lock
file and its protocol tests live in `packages/server/dlt/`, which the server's npm package and the
`-dlt` image both carry. A source the shipped ones don't cover is `rest_api` config (D23).

**A credential** is an entry of the environment's `credentials`: a `name` (a DNS label), 1 to 10 exact `hosts`
(`api.acme.com`, which means port 443, or `api.acme.com:8443`), optional `methods` ([Appendix
L](#appendix-l-the-rest_api-source)), an optional `auth`, and write-only `secrets`. The child gets each secret as a
`DLT_SECRET_<n>` variable, named in the request. Anyone who can publish a package may name any credential of its
environment, so the credential alone says where its secret goes and how it is sent, and a tag has no key for either.
Whoever may write a credential may point its stored secret at a host they name, so a deployment gates credential writes
as it gates reads of the secret.

| `auth.type` | Its other fields | `secrets` | Sent as |
|---|---|---|---|
| `bearer`, the default | none | `token` | `Authorization: Bearer` |
| `api_key` | `name`, `location` (`header` or `query`) | `apiKey` | raw, in that header or query parameter |
| `http_basic` | none | `username`, `password` | `Authorization: Basic` |
| `oauth2_client_credentials` | `accessTokenUrl`, optional `accessTokenRequestData` | `clientId`, `clientSecret` | in the token request's form body, then `Bearer` |
| `url`, for a `url` source only | none | `url` | as the request's whole address, for one that carries its own key |

```json
{ "name": "tracker", "hosts": ["api.example.com"], "methods": ["GET", "POST"],
  "auth": { "type": "oauth2_client_credentials", "accessTokenUrl": "https://login.example.com/oauth/token",
            "accessTokenRequestData": { "scope": "read" } },
  "secrets": { "clientId": "…", "clientSecret": "…" } }
```

`accessTokenUrl` is `https`, with no userinfo, query or fragment, and its host need not be in `hosts`, so no tag can
reach it. `accessTokenRequestData` holds what a provider asks for beside the grant, such as `scope` or `audience`, never
a secret: an environment read returns all of `auth`.

**A secret is sent only to its credential's `hosts` and its `accessTokenUrl`, over verified TLS,** though a model may
choose the address, and `dlt preview` applies the checks below, as a pull does, but leaves out a field that holds a
secret (§6):

- **At a publish and a load,** an address in the tag must be `https` on one of the credential's `hosts`, and its
  `method` in its `methods`, else `pipeline-credential-invalid`.
- **At run,** a check in the child's HTTP session refuses a request to another host or port, plain `http` with a
  credential in play, and a redirect to another host: `ingest-credential-host-refused`, naming the host, never the URL.
  It stops a wrong address, a redirect and a next link, not hostile code, and every source is Publisher's own.
- **In the rows,** since an API can echo a request's address or headers in its answer: before a range is staged, the
  child looks for each secret in every text value it would stage, in each form it was sent (Appendix F), and a match
  fails the stream, `ingest-secret-in-rows`. It fails and does not mask, since masked keys would merge rows. A next link
  that echoes the key is not staged, so it still works. An API that changes the secret before echoing it is not caught.
  Nor is one that echoes a single value from a `url` secret's query.
- **What the run check doesn't stop.** It runs in the process that holds the secret, so a bug in a source or in dlt
  could still send that run's secret elsewhere. A host that runs customers' own sources needs a boundary outside the
  child first; that is not in this design.

The socket guard is not that check: it sees an address and a port, not a host (Appendix F).

**Behind a host,** the child's isolation is the build runner's
([build runner Decision 4](build-runner.md#9-open-decisions)). The hosted realization, a relay and a supervisor,
comes with the child's image, row I6 of the plan ([external pipelines §5](external-pipelines.md#5-where-a-child-runs)).

## 8. API and status

| Surface | Does |
|---|---|
| `credentials` | an environment field, in config and the environment push: `name`, `hosts`, `methods`, `auth`, write-only `secrets`, held in the `secrets` table, `withheldFields` included ([connections](connections.md#credentials-in-api-responses)). A list, not a connection type, because a connection is what model text reads through. A write is gated as a connection's is: omitting `secrets` keeps them, a key replaces that one, `null` clears. A credential with no secret is stored and listed like any other, and the load check reads its `hosts`, `methods` and `auth` only. Removing a credential is accepted: a published version keeps serving, after a restart too, and only its pull fails, `ingest-credential-unusable`, as when `hosts` or `methods` narrow. A new publish is refused, `pipeline-credential-invalid`. A refused write answers 400 `CREDENTIAL_REFUSED` (Appendix D) |
| `POST …/packages/{p}/materializations` | in a run without `buildInstructions`, the request's existing `reseed` reloads a pipeline in full, and only one that `sourceNames` names, since a full re-pull could quietly drop history; naming one without `reseed` is an ordinary pull. With no `sourceNames`, a run's `reseed` leaves every pipeline's rows alone. A new `sources` field, `{<key>: {maxDroppedRows}}`, allows a run to drop more rows, and never selects. A run with `buildInstructions` says both on the source's own instruction, and there the run's own `reseed` never reaches a pipeline (Appendix D) |
| `GET /api/v0/status`, `GET …/packages/{p}/status` | the ingest's `extracts[]` and `serveVerdicts` rows (Appendix D). Why the last pull failed is on its run, in `failures[]`, and not repeated here |
| `GET …/versions/{v}/inputs` | the handle's provider, verdict and `dataAsOf` ([inputs §7](inputs.md#7-the-read)) |

## 9. Delivery

| Step | A user can | Proved by |
|---|---|---|
| The child | nothing by itself: the child reads `url` and `rest_api`, with a credential and in preview, and Publisher's transport can start it, but no run does | the child's suite and the transport's (Appendix I) |
| The declaration and the skill | paste `dlt preview`'s output into a model; publish `#(pipeline) dlt=` and `credentials`, and hear a wrong setting or credential at publish | the load tier; Appendix M's migration, and a start of the release before it against the migrated store |
| The builder | have Publisher build it, test the model, hear another owner as a warning at publish, and look a failure up | Appendix H; unit, load and Postgres integration tiers; before any host runs it, a commit from a `role: build` process on a local stack, with a login of the destination's own, then an admin compaction of that table and another commit |
| Readers and status | read the bound snapshot, see the row, keep bound snapshots through cleanup | the retention test (Appendix I) |
| The host's expiry list | run the child in its own container behind a host, by the relay and the supervisor; hosted ingest needs expiry lists first (§5), since a replace keeps a full table copy per run | the `-dlt` image smoke test; the retention test |

### What a host does

A standalone Publisher can ingest once the first four steps land. Behind a host, Publisher holds no owner and starts no
pull, so ingest waits until the host does all of this:

- **Ownership (§3):** decides and records each schema's owner, creates the schema and lists it in `readableSchemas`, and
  cancels the old owner's runs at a takeover.
- **Runs (§5):** starts every run, the first included, and reads the freshness windows.
- **Stopping (D12):** reads `retryable: false` from the manifests it receives, and leaves that source out of its runs,
  except on the seven codes of §5: those are no fault of the source, and clear once this server, the version or the
  landing is put right.
- **Retention (§5):** sends expiry lists that race no publish, bind, running build or replica's read.
- **Credentials (§8):** lists every credential in each environment push, and sends a secret only to the Publisher that
  pulls with it. Whether a listed credential has its secrets is the host's to know: no load or publish checks it.

### How this grows

**The first release reads what a tag can describe:** `url` and `rest_api`. A ready-made source for one vendor, with its
streams and types filled in, waits for its own design: where such a definition lives, and how somebody adds or fixes
one, with nothing hosted.

**When a tag cannot describe the source,** run your own code, on a schedule if it needs one (a [package
workflow](packages.md) that a host runs is one way), and load its files through the admin load route. Use `#(pipeline)
dlt=` whenever `url` or `rest_api` can read the source, since Publisher then owns the progress, retries and snapshots. A
schema your own code filled is refused as a landing (§3), so moving such a table to a tag is [Appendix
B](#appendix-b-retiring-the-skills-loader)'s recipe.

Two rules keep that open: the source names are data the server reads, never an enum in the API or in code, and a stream
is found by its name in the manifest, never by which module serves it.

## 10. Open questions, for the maintainers' review

Each is answered as recommended here, with the plan's brief. The rename in question 4 still waits for its signature.

1. **E2: the base from the lake.** For a table that cannot be rebuilt, the instruction states intent and Publisher reads
   the base, as `auto` mode does for an extract. Recommended: yes, so the resume point has one owner, the table.
2. **Partial success, for both runner kinds (dlt and dbt).** Is "some of it landed" a failure, as a dbt microbatch's is
   ([dbt §4](dbt.md#4-plan-run-and-manifest)), or an entry with a code, as a dlt prefix commit is here; and is
   `retryable: false` the one stop signal for both? Recommended: keep what landed, as an entry with a code, and stop on
   `retryable: false` alone, for both, less the codes §5 leaves out.
3. **v0 additions.** Appendix D's v0 fields are ordinary 0.x additions before v1 publishes; after it, only `GET /status`
   keeps growing ([publisher-v1](publisher-v1.md), A18). `sql` leaving `required` is the one non-additive change.
   Recommended: make them all before v1 publishes.
4. **`mechanism: extract` and `StoredKind`.** A pipeline entry takes the generational, never-live value, whose
   description widens to "exactly one build spec: `extract` or the runner's (`dlt`) block", and `StoredKind` gains
   `pipeline`. Rename the mechanism `generational` before v1 ships? Recommended: yes, since the name is fixed after it.
5. **Read scope.** [Extracts](extracts.md#what-model-text-reads-in-a-destinations-schema) words the rule as a package's
   own extracts; the check admits what the package's binding names, at its snapshot. Word the rule that way, so a pinned
   pipeline read needs no exception? Recommended: yes.
6. **D13 and D19.** Publisher starting the child by `dlt.command`, and the change to main's inputs check so a
   `virtual()` pipeline handle takes the package-provider step. Recommended: yes to both.
7. **D17: a second package's publish warns, and only its pull is refused.** Main's rule for other tables refuses the
   source alone, at load. Recommended: warn, so a schema can be handed from one package to another, while one package
   alone ever writes it.
8. **D24: the settings digest guards reads too.** The alternative stops only the pull, and a new version serves the old
   settings' rows until its reload. Recommended: guard reads, since nothing would show a reader that those rows are the
   old settings'.
9. **The child's home and the skill's commands.** May Publisher's server package hold the child and all that goes with
   it (§7), with the `dlt sources` and `dlt preview` commands (§6)? Recommended: yes. That package ships the child, so a
   preview and a run use one release; `malloy-pub`, which has subcommands already, would have to install it. `check` and
   `manifest` are not the names, since the checkers' format and the build already use them.
10. **The `credentials` field and `rest_api`'s keys.** They are the public names that last longest here. May the
    environment gain `credentials` (§7, §8), with how a secret is sent held there and not in the tag, and may one tag
    carry a REST resource in dlt's own key names (Appendix L)? Recommended: yes to both.
11. **A new column over old rows is NULL.** The load passes `missingColumns: write_null` for a column another version
    declared, so rows pulled before a column was added, or by a version that had dropped it, hold NULL there, and a
    `reseed` fills them. Recommended, with a publish warning that names the columns. The alternative refuses the version
    until a full reload, which a source with short history cannot give back.
12. **The window trigger does not ship with the builder.** Recommended: ingest ships on schedules and requested runs,
    and the trigger stays freshness's own work, where it serves every kind of table. Until then a standalone package
    that wants ingest on a clock declares a schedule.

The proposals on the shared pages are listed under Appendix A's table.

## Appendix A. Decisions

The table, the commit, the row guard and pinning are §3 and §4, decided as written there.

| # | Decision | Chosen, and why |
|---|---|---|
| D1 | What lands | One release, in §9's stages. The server pieces: `mergeIntoTable` writes a `pipeline` member into its load record, with the build as author (main writes every load as `publisher-admin`), and cleanup's tagged set spares it; it can recreate a table in the load's transaction, for a `reseed`; the table lock takes the login of the connection the load writes with (D25); reclaim spares a pipeline table, and the package drop route refuses one while its schema has an owner; `POST …/snapshot-expirations` (#3046) takes an explicit list, and its rule that an admin-only server keeps each table's newest covers a pipeline record as it does an extract's tag. The `role` setting shipped in 0.26.3 (#2583) |
| D12 | Stop and cadence | §5: `retryable: false` stops a scheduler, kind-neutral, except on the seven codes named there; an outage is retryable and never stops one. Standalone the scheduler remembers the failure, keyed (environment, package, source), never the handle, and forgets it on a change to that source's own credential, a new package version, or a run naming the source; a restart forgets it, at the cost of one more failing attempt. It remembers only a pull that failed: a refused plan entry (`pipeline-owned-elsewhere`, `ingest-version-not-latest`) is asked again at each plan, which calls no source, so it clears when its cause does. `ingest-files-lost` is asked again at each fire too: the fault is the landing's, and putting a wrong storage location right clears it. A host may read the same signal from the manifests it receives. |
| D13 | Execution | Publisher starts the child by `dlt.command`, as an external-pipelines child; whether it runs only in a build runner is [build runner](build-runner.md#9-open-decisions) Decision 4 |
| D17 | One owning package per schema | Standalone, recorded at its first pull (§3); behind a host the host decides, and may record it at its first plan. No author input or release event either way. Rejected: at the publish, since a host decides its own; per table, by its mark, which leaves two packages able to share a schema and no single owner to name before the pull; and a hand-edited owner field. A second package hears at publish, as a warning (§3) |
| D19 | What inputs needs | The handle goes through the package-provider step, new code since main binds runtime-only (`binding_record.ts`), as §2 says; its binding reason is `provider`, and it is pinned through the existing extract-bound rename. Main's inputs check, which resolves a `virtual()` handle at head and reports a missing table as `load-table-missing`, changes to take that step |
| D20 | Flat settings beside reserved keys | A closed reserved list the registry enforces (§2); a prefix (`with.owner=`) would cost every author, forever, to avoid a collision the registry can refuse once |
| D23 | Custom sources | `rest_api` config (Appendix L). Ready-made vendor sources wait for their own design ([§9](#how-this-grows)). Publisher runs no Python source but its own |
| D24 | The settings digest guards reads | §4. Rejected: a publish warning, which leaves a version serving rows its settings never asked for |
| D25 | Whose login commits | The landing's storage destination's own, as every build's write does (Appendix D). Rejected: the admin API's in a build process, since it reaches every catalog. That the destination's rights are enough is not yet run (§9) |
| D26 | Where `auth` lives | On the credential (§7). Rejected: on the tag, where anyone who can publish could choose how, and to which token address, an owner's secret is sent |
| D27 | `dlt preview` and row values | Printed only with `--rows` (§6), which still lets an author see what a column holds |

**Proposals on the shared pages,** each under its decision there: Divergence 8 (no reclaim drops a pipeline table) and a
kind-neutral stop on `retryable: false`; [inputs](inputs.md#ownership)' owner named by the schema's ownership record;
the manifest entry's top-level `snapshot`, which changes an extract's entries too, with `extract.snapshot` as the alias;
[annotation rules §4](annotation-rules.md#4-suffix-to-outcome) listing Appendix C's three suffix-less codes once they
ship; [build runner](build-runner.md#9-open-decisions) Decisions 4 to 6; and [external pipelines
§5](external-pipelines.md#5-where-a-child-runs)'s hosted realization. dlt's answers to [external
pipelines](external-pipelines.md#7-open-decisions) Decisions 2 and 4 are in Appendix F.

## Appendix B. Retiring the skill's loader

The skill's scripts go before Publisher pulls by itself. Its child, lock file and protocol tests move to
`packages/server/dlt/`, beside the sources' manifest; `dlt preview` replaces its `check` (§6); and its `run` and `reset`
are deleted, since a schema they filled is refused as a landing (§3). The admin load route stays, for a pipeline you run
yourself. For local setup, install the child's Python packages from that lock file and point `dlt.command` at the child,
`dlt_child.py` beside it, with the argument `sync`.

To move a table `run` filled: declare the stream in a new schema, publish, and run it once, which pulls the source in
full; point readers at the new source; then drop the old table. Rows the source no longer has stay only in the old one.

## Appendix C. Declaration rules

**A finding refuses a new publish, and nothing else.** A load, a reload, a restart and a host's placement of a version
the store holds report the same finding as a package warning, and the source serves as if it had no tag, so an upgrade
or a changed credential never takes a published version down. A sound declaration whose table does not exist answers
`load-table-unbuilt`, with the reason `provider`, and does not degrade its package.

Each finding gives its file, line, code and fix, and names the setting it is about, never a value. A code is named by
where it is reported. A finding on the tag takes the route's code word, `pipeline-*`:

| Code | On |
|---|---|
| `pipeline-invalid` | a rule of the tag, its root or a setting's value |
| `pipeline-unknown-key` | a key the source does not have, or one held for later |
| `pipeline-unparseable` | a note that does not parse, by its line, and by its column on a note's first line |
| `pipeline-bad-value` | a second route on the same line (`#(pipeline) … #(doc) "x"`), which the parser reads as a comment |
| `pipeline-source-invalid` | a source Publisher does not ship |
| `pipeline-type-invalid` | the declared columns, and a key or a cursor that is not one of them |
| `pipeline-landing-invalid` | the connection or the schema it lands in |
| `pipeline-credential-invalid` | the credential it names |

Three more come with the builder and have no [annotation rules §4](annotation-rules.md#4-suffix-to-outcome) suffix:
`pipeline-column-added` is a publish warning only (Type changes, below), and two are §3's: `pipeline-owned-elsewhere`
fails one plan or run entry, and at publish is a warning, never a refusal, and is the one ownership code, standalone and
behind a host; `pipeline-landing-unreadable` refuses its source alone. An ingest's own build or run code is `ingest-*`;
`pipeline-protocol-error` is the shared child contract's. So a missing credential is `pipeline-credential-invalid` at
publish and `ingest-credential-unusable` at run start, and an address the child refuses is its
`source-address-refused`, reported as `ingest-source-address-refused`.

An API enum spells one in its own case ([annotation rules §2](annotation-rules.md#2-casing)): `pipeline_landing_invalid`
in v0 (`RefusedSource.reason`, `SourceFailure.refusalReason`), `PIPELINE_LANDING_INVALID` in a v1 `reason`; a warning's
`code`, a load line, a run finding, the preview and the child's protocol keep the hyphens.

| Rule | Detail |
|---|---|
| Tool key | `dlt=`, with no `dbt=`, which is not read ([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)): otherwise `pipeline-invalid`. A source Publisher does not ship is `pipeline-source-invalid`, which lists them |
| Where the note goes | on the source: on a `type:`, or before a statement that declares two or more fields, it is `pipeline-invalid` |
| A published version on a server that cannot check it | After a downgrade, or a change to the credential, say: the finding is a warning, as above, and with the builder the bound rows are served and only that source's pull is refused, `ingest-source-unavailable` or `ingest-credential-unusable` |
| Root | `virtual('<schema>.<table>')::<T>`, exactly two segments: the schema `^[a-z][a-z0-9_]{0,62}$`, less the names the catalog reserves, and the table `^[a-z_][a-z0-9_]{0,62}$`, not ending as the names Publisher gives its own tables do. A `table()` root, another root, or one with no `::<T>` is `pipeline-invalid` |
| One declaration per table | two sources of one package that declare the same table in the catalog their connections land in, through two connections included, are `pipeline-invalid` at load, and the build plan refuses both as their connections are now (`pipeline-landing-invalid`), which is what the package warnings say. In an unversioned package, one whose own settings are invalid never pulls, so it brings the warning and the other is still built. Use one spelling per catalog: `localhost` and `127.0.0.1`, a host's trailing dot, or a second port read as two catalogs, so neither source is refused, though the load lock still runs their pulls one at a time |
| Landing | a `managed` DuckLake connection with a storage destination over the same catalog, whose settings name its host and database (a string with `hostaddr`, a `service` or no host does not, so two logins to one catalog would read as two), and, at a publish, a schema that §3 does not refuse with that code; otherwise `pipeline-landing-invalid`, naming what is missing. A publish that can't read the catalog in 15 seconds logs a warning and goes through |
| Quoting | Malloy's tag parser reads `credential=acme-api` as `"acme"` and a deleted property, and `path=1e3` as a number, and logs neither. So a deleted property, one with no value, one lost when the lines merge, a key written twice across a source's `#(pipeline)` lines, and a number where the manifest says string are each `pipeline-invalid`, "quote the value". An unquoted ` #` starts a comment, which cuts off the rest of the line. Several lines otherwise merge into one tag |
| Settings | coerced by the manifest's type: `array` (one string is a list of one), `object`, whose children are dotted keys, open ones typed by `additionalProperties` (`params.status="open"`), and `valueKey`, for a property with a value and children (`paginator="cursor" paginator.cursor_path="meta.next"`). An unknown key is `pipeline-unknown-key`; a missing required key, a wrong type or a broken pattern is `pipeline-invalid` |
| Secrets | a key the source declares only as a secret (`token=`) is `pipeline-invalid`, pointing at `credential=`. Every setting passes the settings check (below), minus the reserved keys |
| Credential | a tag names one only if its source needs it: `rest_api` may go without, and `url` takes exactly one of `url=` and a `url` credential, else `pipeline-invalid`. One the environment lacks, whose `hosts` do not cover the tag's address, whose `methods` lack the tag's `method`, whose `auth` sends a header or parameter the tag also sets (`cursor_param`, `cursor_end_param` and the paginator's own included), or whose `auth` the source does not take (`url` takes only `url`, `rest_api` every other), is `pipeline-credential-invalid`. A missing secret is not a finding here: a pull or a preview finds it (Appendix D) |
| Freshness | `freshness.window=` and `freshness.max=` (§2); one that is not a duration is `pipeline-invalid`. `freshness.fallback`, `refresh.*`, `tests`, `cadence` and a key under `dlt` or `credential` are `pipeline-unknown-key`: the fallback is fixed at `refuse`, and a package has one schedule, no cron per table ([freshness](freshness.md#5-open-decisions), Decisions 9 and 11) |
| Declared columns | the columns the source has after `except:`, `accept:` or `include`, a renamed one keeping its own name. None is `pipeline-invalid`. A column that is not a `string`, `number`, `boolean`, `date`, `timestamp` or `timestamptz` (a list or a record is declared `string`, and lands as JSON text), a reserved name, one that does not match `^(?!.*__)(?!.*_$)[a-z_][a-z0-9_]{0,62}$` (dlt's snake_case changes it, so no field of a row would match: `region__c` is declared `region_c`, and `class_` `classx`), more than 300 columns, or a type without the stream's key or cursor, which the manifest or the tag names, is `pipeline-type-invalid`; the build's matching edge is defensive only |
| Notebook | `#(pipeline) dlt=` in a `.malloynb` cell, where it is never read, is `pipeline-invalid` |
| Types | [inputs §9](inputs.md#9-decided-and-open), item 2's mapping, with dlt's `timezone` hint false for `timestamp` and true for `timestamptz` |
| Type check | each staged range, against the declared type, before the load: a column never sent, a value that doesn't fit, a NULL key. A failure fails its range, `ingest-type-mismatch` or `ingest-merge-key-null`, and §4's commit rule applies. At load, inputs' check on the bound snapshot, with `detail.contractOrigin: declared` |
| Type changes | an added field is a new column at the next commit, NULL in the rows already landed until a `reseed`, and a publish that can read the table warns `pipeline-column-added`, naming the columns it lacks; a removed one stays as a column its readers stop seeing; a retype that widens without loss is applied by the commit; any other, a narrowing included, is refused before the commit (`ingest-type-mismatch`) until a `reseed` recreates the table. Each moves the address (§4) |
| Flag | a file that writes `type:`, `::` or `.virtual(` needs `##! experimental.virtual_source` |

**The settings check** (`settings_check.ts`) is `pipeline-invalid`, naming the key and never the value, for a URL with a
query string, userinfo or fragment; a string a redaction pass would mask; and a value under a secret's name, or beside a
`name` or `header` that is one, its short list of harmless compounds aside (`HARMLESS_KEYS`). Most pasted keys look like
any other string, so the name is what catches one. Under `params` and `json` the names are the API's, such as
`pageToken`, so there only a name that is exactly a secret's (`api_key`, `token`) is refused, not one that contains it,
and a URL is only text that starts with a scheme and `://`. Under `columns`, whose values are paths, only the value
checks apply. `headers` keeps the whole rule. A query string that is not secret goes in `params.<name>`; an address that
carries its token goes in the credential's `url` secret, which must be `https` with no userinfo, at most 2,048
characters.

## Appendix D. Contract fields

Every name below is in [Names](#names).

| Contract | Fields |
|---|---|
| v0 `PersistSourcePlan` | `sourceEntityId`, the address (§4), `origin: "pipeline"`, `runner: "dlt"`, `neverLive: true`, `dlt {handle, destination, source, stream, settings, credential, digest}`, the whole definition, plus `landing` (§3); no `extract` block, no `sql` |
| v1 `BuildPlanEntry` | the same, with `kind: "pipeline"` (`StoredKind` gains it), `mechanism: "extract"`, and `dlt.destinationName` |
| Instruction | the existing `reseed`, and `dlt {maxDroppedRows?}`; no host-chosen generation (E2) |
| Manifest entry | keyed by `sourceEntityId`, with `builtAddress` equal to it, required here; top-level `snapshot`, the pin, and `generation`, equal to it; `dataAsOf` (§4); `physicalTableName` = `<schema>.<table>`; `dlt {digest}`, with `failureCode` and `retryable` on a partially committed entry |
| v0 `/api/v0/status` `extracts[]` | `target`, `modelPath`, `address` (the `sourceEntityId`) and `state`, required; `physicalTableName` and `generation` while bound; `manifestGeneration`; `runner`; the row's existing `problem`; no `dlt` block until a reader needs one |
| v1 `serveVerdicts` row | the row every table has, with `extract`, the generational binding state (`state`, `generation`, `manifestGeneration`); no `dlt` block until a v1 reader needs one |

`extract` means the `#(extract)` build spec on a plan entry, an instruction and a manifest entry, which a pipeline
entry lacks; on a status row it is the generational binding state, which it carries. v0 requires `sql` today, so `sql`
leaves `required`, which changes v0 clients' generated code. A version may bind rows landed at an equal address, but an
equal address never skips a pull. A host's collector of replaced tables skips `runner: "dlt"` rows: no reclaim drops a
dlt table (§5).

**The table and its mark.** A lost concurrent `CREATE SCHEMA IF NOT EXISTS` counts as success, and Publisher never
alters an existing schema; a host creates the schema with its own owner. The mark is written
in the load's own transaction, so no crash leaves pulled rows unmarked. A table that holds rows and no mark is refused,
`table-ownership-unverified`, and one another package of the same environment marked, `pipeline-owned-elsewhere`; an
empty one, or a reload, takes the table over.
The mark is `owner=ingest/<environment>/<package>`, not a build's `owner=<environment>/<package>`, so every release
since 0.30 reads it as another owner's: no build of the package's own sources, and no drop of its tables, takes the
pulled rows.
Another environment's mark is never taken and refuses the entry, `pipeline-owned-elsewhere`, since two
environments can attach one catalog. As in §3 the refusal names neither that environment nor its package; the server's
log does. The package drop route (`DELETE
…/packages/{p}/connections/{c}/materializedTables/{t}`) refuses a pipeline table while its schema has an owner that
declares it; after that, the table is the operator's to drop.

**The commit's login.** Main already writes a managed connection's tables with its destination's catalog login and
storage credentials (`managedWriteConnection`), and `mergeIntoTable` takes whatever connection it is handed. Only the
table lock is tied to the admin login: `withTableLock` opens its client on `PUBLISHER_ADMIN_CATALOG_DATABASE`. It
changes to take the login of the connection the load writes with, the admin's for an admin load and the destination's
for a build.

- **One lock for both.** Its name stays the catalog (its metadata schema, which is how the admin API names one, spelled
  as that route spells it, `public` when unset) and the table, and both write with the same `application_name` for a
  table, so each still excludes the other.
- **A build process holds no admin login,** and `role: build` still refuses to start with one set.
- **The fence ends only what its login may end.** A leftover connection of a build ends as an admin load's does today.
  One left under another role cannot be ended, in either direction: a build that meets an admin write's fails its entry
  `ingest-table-busy`, and an admin load or compaction that meets a build's answers 503 `LOAD_BUSY`, cause
  `predecessor`, until that connection is gone (409 `LOAD_IN_PROGRESS` for a keyed request, as today). An operator who
  wants admin writes to clear it makes the admin login a member of the destination's.
- **What the destination's login needs:** the write rights a build has, on PostgreSQL 14 or later, through a
  session-mode connection, as [the admin API's lock](ducklake.md#managing-ducklake-catalogs-the-admin-api) does. That
  those rights are enough is read from the code and not yet run (§9).
- **The storage key is not narrowed.** This limits the catalog login only. The storage key is the one in the
  destination's config: a host that gives every destination one key still gives each build process that key, and with
  it every file it reaches.

**The row allowance.** A keyed replace passes the allowance as the load's own `maxDeletedRows`, which counts keys that
leave and an edit as replaced; a keyless replace takes the builder's net-shrink check, rows before less rows staged,
and then sends the whole table as its limit, since an absent limit is 0 and Publisher counts an edited row of a keyless
table as one deleted and one inserted.

**The address.** The analog is an extract's address ([the table's name](extracts.md#the-tables-name)),
`extractPhysicalName`; this sits beside it in `service/address/`, under its own scheme tag. An extract hashes its
package and environment because it is shared within one package only; a landing table is stable, and its rows are the
same whoever owns it.

**An unreadable landing's refusal clears with no reload.** Main checks a `container_not_found` refusal again before a
plan read, a manifest bind or an instructed run, and reuses a check for ten seconds (`CONTAINER_RECHECK_MS`). This
refusal joins that check, asked of the reopened connection, and a connection push clears the reused one. So the first
plan read after a push that lists the schema has the entry unrefused, though the connection's `fingerprint` is
unchanged.

**The generation and the snapshot.** An entry whose `generation` is absent or differs from its `snapshot`, whose
snapshot has no pipeline record, or whose `builtAddress` is absent or not the version's address, is an entry problem,
as an extract entry with no snapshot is ([extracts](extracts.md#manifest-entries)): it binds nothing, the source
reports `awaiting_build` with `problem`, and the rest of the manifest binds. `ManifestEntry.generation`'s description
widens past "as the build instruction chose it". The top-level `snapshot` is lifted as `generation` was, with v0's
`extract.snapshot` kept as an extract's alias for one release.

**A missing secret.** A credential is stored with the secrets it was given, none included: a host sends a secret only to
the Publisher that pulls with it. A read names the set ones in `withheldFields`. A pull whose credential lacks a secret
its `auth.type` needs fails at its start, `ingest-credential-unusable`, naming the credential and the secret's key;
`dlt preview` says the same before it starts the child, as `pipeline-credential-invalid`. `password` is never needed,
since some APIs take the key as the username alone.

**The merge.** A pushed list replaces the environment's, so a credential it leaves out is removed, and an entry merges
into its stored one by `name`. `{name}` alone keeps the whole credential. A field or a secret it leaves out is kept,
when `hosts`, `methods` or `auth` change too; a sent `auth` replaces the whole object; a secret sent as `null` or `""`
is cleared. So a change of `auth.type` clears, in the same write, each old secret the new type does not take. A sent
`withheldFields` is ignored. Stored secrets that no key opens ([local-state.md](local-state.md#secrets-at-rest)) are not
merged: an entry of the same `auth.type` that sends none, a `""` not counting, keeps them, and one that sends some must
send each that type takes, a value or `null`. One that changes the type must send a new secret, or the old ones as
`null` (`secrets: null` is each). Any other is refused.

**The credential write** (every push and config load) answers 400, `reason: CREDENTIAL_REFUSED`, with `credential
{name, field}`, and quotes no value. An entry with no usable name is `credentials[<n>]`. It refuses a bad `name`,
`methods` or `auth`, and:

- `hosts` that are not 1 to 10 names or IPv4 addresses, each with an optional port. An IPv6 address, a trailing dot and
  a name not in ASCII (write its punycode) are refused;
- a secret its `auth.type` does not take, checked on the merged record;
- a `url` secret that is not `https` on one of `hosts`, or is over 2,048 characters;
- an `accessTokenRequestData` name that is `grant_type` or `client_id` or that contains a secret's name, such as
  `refresh_token`, `HARMLESS_KEYS` aside, or a value that looks like a credential, `scope` aside, since a read returns
  those values;
- an `api_key` header that is one Appendix L refuses in a tag, `Authorization` and `Cookie` aside;
- a secret value under 8 characters. A `clientId`, and a `username` beside a `password`, may be shorter, since they are
  names;
- a secret value holding a NUL, or over 128 KiB less 64 bytes, since Linux caps one environment string at 128 KiB,
  `DLT_SECRET_<n>=` included;
- secrets over 1 MiB in all for one credential, counted on the merged record;
- any value that starts with `$pubsec$`, as only one the store encrypted does;
- an entry that would lose stored secrets no key opens (The merge, above). It is checked first, and `field` is the first
  one lost.

`secrets: {}` keeps the stored secrets, as connections' rule says. An environment read names a credential's set secrets
in `withheldFields` by reading their values, so one whose secrets no key of this server opens is answered with no
`withheldFields`. A write that would lose such secrets is refused.

## Appendix E. Progress policies

| Policy | dlt's mode | Each run | For |
|---|---|---|---|
| `cursor` | merge, windowed by the child; needs a key | from the boundary less the lag | updated-time filters, created-time logs, time-ordered feeds |
| `none` | replace | a full pull in one range, under the net-shrink guard | full refreshes; objects with no updated filter |

**Deriving an interval.**
1. The boundary is the table's `max(cursor)` (§4), none on a first build or a reseed, and never past the run's clock.
2. The interval runs from the boundary less the lag (the incremental's `lag`, days for a `date` cursor, else an hour),
   to `asOf`, half-open: 8 equal ranges when the boundary is over 7 days old, else 1. With no boundary the ranges are
   cut from 2000-01-01, and the first has no lower bound (`from: null`, and the start parameter is not sent, except
   under `keyset`), so no older row is dropped, except the rows an API leaves out when it is sent that start ([Appendix
   L](#appendix-l-the-rest_api-source)). The last sends no end parameter either, and the child drops rows at or past
   `asOf` itself, so item 4 sees what the source holds. A source that can't be asked for an end is always 1 range. A
   bound written inside a request can't be left out, so it is filled in ([Appendix L](#appendix-l-the-rest_api-source)).
3. Bounds are RFC 3339 UTC in whole seconds, or integer unix seconds, by the cursor's type; `cursor_format` changes only
   what a `rest_api` request sends. It sends the start one unit of that format early, since an API may give only what
   comes after its start, and both bounds a day wider under `date` or for a `date` or `timestamp` cursor
   ([Appendix L](#appendix-l-the-rest_api-source)).
4. With no boundary, a pull of a `number` cursor whose source returned rows, every one of them more than a year after
   `asOf`, fails `type-mismatch`: the cursor is not in unix seconds, and the pull would otherwise commit an empty table
   as built. Any other pull whose rows are all past `asOf` commits what it kept, and the next run picks them up.
5. With no boundary, a pull whose source returned rows, not one of them with a value for the cursor, fails
   `type-mismatch`, naming the cursor column: no row could be held to a range, and the next pull would start from the
   beginning again. With a boundary, such rows may be all that changed, so it commits them.

A `cursor` stream needs a key, since only the keyed merge absorbs the lag's overlap; without one the
child ends it, `type-mismatch`, before any source call, and a host sent such a plan refuses it, `ingest-plan-rejected`.

## Appendix F. The dlt child's own part

**What every pipeline child shares is [external pipelines](external-pipelines.md#2-the-child-contract)':** transport,
framing, secrets, identity, cancel, no free text, exit, redaction and where a child runs. This appendix holds only what
is dlt's own, protocol 3, whose contract, codes included, is [`dlt-child-protocol.yaml`](dlt-child-protocol.yaml), as
row I2 leaves it. The child, `packages/server/dlt/dlt_child.py sync`, speaks it, and a run (§4) and `dlt preview` (§6)
start it. `dlt.command` set on Windows refuses startup.

**One child runs at a time per Publisher process,** by a gate in `runChild`. The host finishes with each event, a staged
object's claim included, and empties the run's staging before the next child starts, so no child reaches another run's
staged objects. The cost: a source that never returns holds the gate until its run is cancelled, since a run has no time
limit. The `dlt preview` command is a process of its own, so no server's pull holds it up.

**Cancel** sends SIGTERM to the child's process group, so what a source started hears it too, and kills the group 10
seconds later. A run's cancel, a lost lease and a preview's Ctrl-C all end a child this way, and the run settles as
cancelled whatever the child reports, unless it had reported `done`.

**The work directory** holds `staging/`, which the child writes, and `host/`, which it cannot reach. No child runs until
the startup sweep, which waits for the server to hold its store. It empties both of what a dead process left (an entry
in `host/` that no run made is logged and left), and leaves a live one's by the pid in its directory's name, so servers
that share a work directory must share a PID namespace. A cleanup that fails is tried again before the next child
starts, and while it still fails that run is refused, `ingest-staging-unreadable`, which is retryable. One way there is
a child stopped for breaking the protocol, whose directories the supervisor has not opened yet: runs already queued can
be refused, and one that starts after the supervisor has opened them clears it. A directory the child's own user left
that Publisher cannot remove needs a new pod ([deployment](deployment.md#the-dlt-child-image)).

| Request field | Meaning |
|---|---|
| `runId`, `asOf`, `protocol` | the host's run id; its clock at run start, after which no interval ends; the dlt contract's version |
| `source`, `settings` | `builtin:<dlt=>`; its parameters, as the tag wrote them |
| `credential`, `secrets` | the credential's `hosts` and `auth`, beside `settings` so the digest stays the tag's; each secret's key and the `DLT_SECRET_<n>` variable holding it, never its value |
| `staging` | `{dir, maxBytes}`, one for each table a run pulls, `maxBytes` from `dlt.stagingMaxBytes` (default 20 GiB) |
| `streams[]` | each stream's name, the type's top-level fields, its `boundary` (the table's `max(cursor)`, or null) and its cursor's type |
| `network` | `public` under `role: build`, else `any` |
| `preview` | absent in a pull; `true` from `dlt preview`: stage one range, stopping at 1,000 rows or 16 MiB and dropping no row outside the range, with every field the source sends and not only the declared ones, less any that holds a secret, which it names (§6). A secret in a field's name fails it |

| Event `type` (names pending, [Decision 3](external-pipelines.md#7-open-decisions)) | Fields | Meaning |
|---|---|---|
| `started` | `version` | the version check: another version than the host's is `ingest-child-protocol-mismatch` |
| `planned` | `stream`, `mode`, `cursor`, `key`, `ranges[{range, from, to}]` | the stream's plan, a pure function of the request |
| `range_complete` | `stream`, `range`, `from`, `to`, `objects[{path, rows, bytes}]`, and in a preview `omitted[]` | the range is staged as Parquet; `omitted` names the fields left out because they hold a secret |
| `stream_failed` | `stream`, `range`, `code`, and `status` when an HTTP answer failed it | the stream ends: `credential-rejected`, `source-error`, `stream-unknown`, `stream-too-large`, `staging-full`, `type-mismatch`, `source-address-refused`, `source-inaccessible` (a 403 or a 404 from the source, a rate-limited 403 aside, one with `Retry-After` or a `*-ratelimit-remaining` of 0, which is `source-error`), `secret-in-rows` and `credential-host-refused` (§7), each mapped to its `ingest-*` code, an unknown one to `ingest-source-error`, so an older host reads a new code as that. The child's codes are a new family under [annotation rules §2](annotation-rules.md#2-casing), so kebab-case |
| `finished` | `outcome`, and `code` when the run can't go on, with `status` as above | a cancel ends `{"type":"finished","outcome":"cancelled"}`; a child that exits without it, with no line at all included, reports `cancelled` when Publisher did not cancel, or completes other ranges than it planned, is `ingest-child-lost` |

**Rules.**
- Stateless and pure: nothing is held between runs, and a rerun of one request plans the same ranges.
- A stream's ranges run in order, and its first failure ends it. A plan of more than one range must be keyed, or the
  host refuses it, `ingest-plan-rejected`. Every row in a range has `from <= cursor < to`, with no lower
  test when `from` is null, or a NULL cursor.
- **Types.** The child stages a value only when it converts to the declared type without loss, and otherwise fails the
  stream `type-mismatch`. A `number` is staged as a DOUBLE, but the stream's `number` cursor as a BIGINT, since a merge
  takes no DOUBLE cursor; a value of it with a fraction is a mismatch, never rounded.
- **The child's environment** is an allowlist in every role, plus the variables holding its own credential's secrets.
- **The forms of a secret** the child redacts, and refuses in a row (§7): its value, raw and percent-encoded as Python,
  JavaScript and Java do, once or twice, with its hex in either case; an `http_basic` pair in base64; a `url` secret's
  path and query without its host, which is all a connection error prints; and the access token a client-credentials
  request was issued. A `clientId`, and a `username` beside a `password`, even a fixed one the API asks for, are names
  and not secrets here, since rows may hold them: neither redacted nor looked for in rows. Where an API takes its key as
  the username, leave the password out, and the key is treated as the secret it is.
- **No message.** A dlt code carries no text; the host writes a fixed string per code. It adds the `status`, the HTTP
  status of the source's answer that failed the pull ("The source answered 400."), and drops one that is not an integer
  from 100 to 599. Nothing else of the answer is sent.
- **What a killed child leaves** (Decision 2 there): nothing past the last commit; the host removes `staging.dir`.
- **Write confinement** (Decision 4 there): the child holds no lake credential and writes only its `staging.dir`; the
  host checks and commits.
- **The network guard.** Under `public` the child connects only to a public address, every IPv6 form that carries an
  IPv4 address judged by that address, resolved once and re-checked on each redirect. Under either network it refuses
  link-local and cloud metadata addresses. A refusal ends the stream `source-address-refused`: the author reads that the
  source's address is not public, and only the operator's `detail` names the host. It covers Python sockets, not a
  native driver's own.
- The host collects only from `staging.dir/out`, which it made before the child started, and follows no symlink below
  the staging root, so a child that swaps a directory for a link has its range refused. It refuses an object that is not
  a regular file or has other links (`st_nlink != 1`) before it moves it and again after, failing its range
  `ingest-path-outside-staging`, so a child cannot hard-link a Publisher-owned file into staging, and a refused object
  leaves nothing behind. It moves each completed object into a directory the child cannot reach, by a rename, and both
  the type check and the commit read only the moved file. An object whose owner is not Publisher's user is copied
  instead and the original removed, since that child can keep a writable descriptor to a renamed file. The copy counts
  against `dlt.stagingMaxBytes`, so the peak is the budget plus one object in flight. A standalone child run as
  Publisher's own user is confined by nothing ([external pipelines §2](external-pipelines.md#2-the-child-contract),
  Identity), so the copy is no guarantee there. An object outside `staging.dir/out` fails its range,
  `ingest-path-outside-staging`, and one that is missing or cannot be taken `ingest-staging-unreadable`.

**`dlt preview` from the outside.** `malloy-publisher dlt preview <file.malloy> <source>` takes `--rows`,
`--network any` or `public`, and the server's own flags. It starts no server.

- The file is a `.malloy` file in exactly one package that the config publishes from a local directory, and
  `dlt.command` is set, by `PUBLISHER_DLT_COMMAND` or by `--dlt-command` once per word.
- Stdout holds only Malloy to paste: the block, and in comments what the author has to decide, a guessed type or a
  renamed column among them, and with `--rows` the first 10 rows. Findings, with their file, line and code, and notes go
  to stderr, and nothing is logged.
- It exits 0 when it printed, or found no rows, 1 for a problem with the source, the pull or the printed text, or a
  package that did not load, 2 when it could not run, and 128 plus the signal's number when a signal ended it. On a
  signal it waits for the child to leave (Appendix F, Cancel); a second signal ends it at once.
- Its pull fails with the codes of Appendix G, but for `ingest-staging-unreadable`, what the child staged and it could
  not read.

## Appendix G. Failure edges

| Edge | Code | `retryable` |
|---|---|---|
| a refused credential: a 401 from the source, or a 400, a 401, a 403 that is no rate limit, or a 2xx with no access token from the token endpoint | `ingest-credential-rejected` | false |
| the source answers 401 to an issued access token once a request with that token got a 2xx in the same pull: the token ended early, and the next pull asks for a new one. If the client itself was revoked, that pull fails `ingest-credential-rejected` | `ingest-source-error` | true |
| the source answers 403 or 404, or the token endpoint 404: the credential may not read it, or it is not there; or it redirects a `POST` other than by 307 or 308, so it is not at that address (proposed) | `ingest-source-inaccessible` | false |
| an unknown stream; a stream too large to stage, or a `rest_api` page over 128 MiB | `ingest-stream-unknown`; `ingest-stream-too-large` | false |
| a selected row is not an object or holds none of the declared columns, a `url` file holds none of them, a range breaks the type, a pull that changes nothing finds the table's column types are not the declared ones (§4), or a load's `LOAD_COLUMN_MISMATCH` names `type_change`, `missing_key`, `missing_cursor`, `cursor_type`, `not_null` or `no_columns` (all-NULL staged columns), or, defensively, `missing_column`, which the builder's `write_null` rules out, or `reserved_name` or `case_collision`, which the package load catches | `ingest-type-mismatch` | false |
| a load outgrows the session's memory or spill cap (`LOAD_TOO_LARGE`) | `ingest-stream-too-large` | false |
| the table's files are missing from storage, at the first read or at the load (`LOAD_FILES_LOST`) | `ingest-files-lost`, which never stops a schedule. A wrong or unmounted storage location fails the same way, so check it first; a missing bucket is an outage. A `reseed` recreates the table from a full pull without reading the lost files, and at the same digest keeps the row allowance, whose old row count comes from the catalog; `maxDroppedRows` is the way past it. Rows the source no longer has are not in it: export them first, from the snapshot before the loss (the error names it when a load found the loss), outside Publisher ([ducklake.md](ducklake.md#managing-ducklake-catalogs-the-admin-api)). A replace with no `cursor` whose destination moved without the table's files fails this way until a `reseed` | false |
| a pull with a `cursor` finds its table's rows elsewhere: the newest pipeline record names another files path or catalog than the destination has now, or no table is there, or an empty one with no record, though a manifest entry this server holds or one the host sends names it. A pull no entry names is a first one | `ingest-base-moved`: the pull asks only for newer rows, so the table would hold those alone. If the move was a mistake, set the destination back; else reload with `reseed` | false |
| a staged object is missing or cannot be taken (a full disk included), or is malformed at the load (`OBJECT_UNREADABLE`), the host's own staging fault, since the type check has already read every value; or what an earlier child left in staging cannot be removed yet, so no child starts; or the server does not hold its store yet | `ingest-staging-unreadable`; a rerun re-stages | true |
| a NULL key (a load's `null_key`) | `ingest-merge-key-null` | false |
| a keyed replace past its `maxDeletedRows` (`LOAD_DELETE_LIMIT_EXCEEDED`), or a keyless one past the net-shrink check, except a reload across a digest change with no `maxDroppedRows` sent (§4) | `ingest-row-drop-guard`, with the counts | false |
| a multi-range plan or a cursor stream with no key, or a plan whose ranges leave a gap or do not end at `asOf` (cut to whole seconds), or a merge whose first range starts after the table's boundary (or has a start when there is no boundary), or a replace that has a start, or a second plan for a stream; a staged path outside staging | `ingest-plan-rejected`; `ingest-path-outside-staging` | false |
| the source, or a setting it needs, is not in this server's manifest | `ingest-source-unavailable` | false |
| at run start, the credential is missing, lacks a secret its `auth.type` needs, or no longer allows the tag's address or method; a request to a host outside its `hosts`, or off `rest_api`'s `base_url` | `ingest-credential-unusable`; `ingest-credential-host-refused` | false |
| a row the source sent holds the credential's secret (proposed, §7) | `ingest-secret-in-rows` | false |
| the source's address is not public, refused by the child's guard (proposed, Appendix F) | `ingest-source-address-refused` | false |
| the table's rows came from another source, stream, settings or credential name (§4) | `ingest-settings-changed` | false |
| another package owns the schema, at the plan or by the commit (§3), or a table the builder would write carries another environment's mark | `pipeline-owned-elsewhere` | false |
| the table holds rows and carries no mark, or its mark cannot be read; a reload replaces the rows of an unmarked table | `table-ownership-unverified` | false |
| standalone, the run's version is not the package's latest (§3) | `ingest-version-not-latest` | false |
| the host has not created the schema an instructed run builds into | `ingest-landing-missing` | false |
| staging past `dlt.stagingMaxBytes`, or no room on the disk for the run's directories | `ingest-staging-full` | true |
| `dlt.command` unset, naming no program, or naming one whose first line is not `started`; or the run's directories cannot be made, or the work directory's owner or mode is unsafe | `ingest-child-unavailable` | false |
| the child exits without `finished`, with no line at all included (a relay that finds no supervisor yet), or cannot start for lack of descriptors, processes or memory; or the child completes ranges that are not the ones it planned, or reports `done` with some left | `ingest-child-lost` | true |
| a `started` that names another version than the host's | `ingest-child-protocol-mismatch` | true |
| a later line that is not a known event | `pipeline-protocol-error` | true |
| any other API error, a rate limit included, whether the source sends it as a 429 or a 403; a response that stops before its length, its chunks or its compression says it ends; a CSV that ends inside a quoted field; any other failed answer from the token endpoint, or one over 1 MiB decoded | `ingest-source-error` | true |
| a short `offset` page followed by more rows, a paginator that stops while the source says there is more, or a `keyset` list that is not sorted, ignores or excludes its start, or fills a page within one unit (Appendix L): a run can't tell a wrong setting from rows that changed mid-pull | `ingest-source-error` | true |
| another write changed the table (`LOAD_CONFLICT`), or its destination moved while the pull ran, or the schema's owner let it go while the run looked at it (§3) | `ingest-build-conflict` | true |
| another write holds the table's lock or the load slot (`LOAD_BUSY`), or left a connection this login cannot end (Appendix D) | `ingest-table-busy` | true |
| a cancel, one that comes before the child starts included | the run settles cancelled and commits nothing further | n/a |

The builder sets no `maxReplacedRows` and no scope, so `LOAD_REPLACE_LIMIT_EXCEEDED` and the scope violations cannot
occur.

## Appendix H. The worked example and its test

One ingest, a named query, a chained extract and a test. Probed on Malloy 0.0.442 with an in-memory
DuckDB connection `lake` holding the fixture, in the `table()` form over the same rows the `virtual()` example
declares: `revenue` is 42.5, and `lake.table('shop.orders')::OrdersT` passes with `created_at :: timestamptz` and fails
with `timestamp`.

```malloy
// shop.malloy
##! experimental.virtual_source
type: OrdersT is { id :: string, amount_cents :: number, created_at :: timestamptz, updated_at :: timestamptz }

#(pipeline) dlt="rest_api" base_url="https://api.example.com/v1/" path="orders" data_selector="data"
#(pipeline) primary_key="id" cursor="updated_at" cursor_param="updated_since" paginator="single_page"
#(pipeline) credential="shop-api" freshness.max="2h"
source: orders is lake.virtual('shop.orders')::OrdersT extend {
  primary_key: id
  measure: revenue is amount_cents.sum() / 100
}

query: revenue_total is orders -> { aggregate: revenue }
```

```malloy
// reports.malloy
import "shop.malloy"

#(extract) into="lake.daily_revenue"
source: daily_revenue is orders -> {
  group_by: order_day is created_at.day
  aggregate: revenue
}
```

```malloy
// revenue.test.malloy, with tests/fixtures/small_shop/lake.shop.orders.csv
import "shop.malloy"
import "reports.malloy"

#(test) fixtures="small_shop" expect.rows=[{ revenue=42.5 }]
query: total is revenue_total -> { select: revenue }

#(test) fixtures="small_shop" expect.rows=[{ revenue=30.5 }]
query: first_day is daily_revenue -> { where: order_day = @2026-12-01; select: revenue }
```

The fixture holds `o1` (1000 cents, created 12-01 09:00), `o2` (2050, 12-01 15:30) and `o3` (1200, 12-02 11:00):
42.50 in all, 30.50 on the first day. A fixture run answers `daily_revenue` live over the fixture
([testing design §3.3](testing-design.md#33-writing-a-test)), and an `error`-severity test holds a new generation
from binding ([testing design](testing-design.md#decided), D8).

**The builder's test** builds from a fake child that stages the fixture as ranges, then the chained extract, and asserts
that `revenue` is 42.5 and `daily_revenue` has two rows. It also asserts: a keyed replace past the allowance is refused
by the load and a keyless one by net shrink, and a run with `maxDroppedRows` commits it; a prefix commit carries
`dlt.retryable`; a second run over the same rows commits nothing, and its entry names the first run's snapshot with its
own `dataAsOf`; after a changed `path` is published, the pull fails `ingest-settings-changed`, the new version answers
`load-table-unbuilt` and the old one its own rows, until a run with `reseed` alone that names the source, which commits
though it drops every old row; a `reseed` at the same digest past the allowance is still refused; a compaction is
refused `LOAD_BUSY` while a build holds the lock; `load-table-expired` two hours after the run.

## Appendix I. Test tiers

| Tier | Owns |
|---|---|
| Skill | every Appendix G code has a fix, and every command it names exists |
| Commands | `dlt preview`'s output, from a type with one field, publishes as pasted; it prints a row value only with `--rows`; its default network keeps the proxy variables |
| Child | a 401, a 403, a 404, a 429 and a rate-limited 403 each give their code, from the source and from the token endpoint; a 401 on an issued token is `source-error` once the source has answered that token with a 2xx in this pull, in an earlier range included, and `credential-rejected` before that, after a redirect or a 5xx too, or with a fixed key; an API that echoes each `auth.type`'s secret in a row fails the stream, and one that echoes it in a next link does not; no form of a secret reaches an error's text; a page that leaves out its list fails, a `200` holding only an error included, and is empty under `missing_is_empty`, as one with `items: null` and a `204` are, where one with `data: null` for the parent still fails; a preview leaves out a field that echoes a secret and names it; no source or setting of the last release's manifest is gone, and no setting's default differs from it; a first pull keeps a row older than 2000, fails on a cursor in milliseconds with `cursor_end_param` set or not, and commits an empty table when its only rows are just past `asOf` |
| Unit | range and boundary rules; the tag-to-settings mapping; the settings digest, which a credential's new name changes and its new secret does not; the address: an unrelated model edit, another package with the same settings, and a changed connection setting each keep it, and a retype, an added or removed column, a settings change, a credential rename, and the same table and settings on another connection each change it; the child's hosts check, on the prepared request's URL and not the one asked for, a redirect, a next link, another port and `https://evil.com\@api.acme.com/` included; the type-to-hint map; the child's type rule; the code table and its `retryable` |
| Contract | the child's protocol, by the tests in `packages/server/dlt/`, run against the command from outside; the pipeline plan entry and status row in v0 and v1 |
| Load | each Appendix C finding, `pipeline-column-added` on a table that lacks a declared column included; each row of §3's ownership table; the settings check over a tag; each Appendix L rule; a published version whose credential was removed or narrowed, which loads and serves; binding and pinning; a stored reader's refusal |
| Integration (Postgres 16) | Appendix H; a schema a skill filled is refused as a landing; a takeover during the old owner's run, after which its version reads the same snapshot, a restart included; a restart of an older version whose settings differ from the newest run's, which binds its own entry; an entry of another address, which binds nothing; a version published with an unrelated edit, which binds the landed rows with no pull, and one with a retype, or that moves the table to another landing connection, each of which waits for its own pull; a takeover by a package with the same settings, whose version binds the rows already landed; an instructed first build of a version that is not the latest, which runs; a first pull of no rows, which commits an empty table that reads, and a second, which commits nothing; a column declared again after a version dropped it, NULL in the rows pulled without it until a `reseed` fills them; two addresses on one snapshot: a version that drops a column pulls nothing new, binds the snapshot the older version's pull committed, and both versions read it, a restart included; the same pull by a version that retypes a column, which fails `ingest-type-mismatch` and leaves both versions' entries as they were; a commit by a `role: build` process with only the destination's login, which excludes a compaction of the table and ends its own login's leftover connection; under two roles, a build that meets an admin write's leftover connection fails `ingest-table-busy`, and a compaction that meets a build's answers `LOAD_BUSY`; a publish that records no owner; a publish into a schema another live package declares, which succeeds with a `pipeline-owned-elsewhere` warning naming it, and whose first pull then fails that entry alone; a fresh setup where the first run creates the schema, records its owner, and a pinned read succeeds with no restart; an instructed run that records no owner; `pipeline-landing-unreadable` clearing: load, read the plan (refused), push the schema with the `fingerprint` unchanged, read the plan at once, and the entry is not refused, with no reload; a second package reading the marked table by path, unpinned, refused until the operator lists its schema and again once it is taken off; the retention test: two versions bound to two generations stay readable after cleanup, an explicit expiry of a snapshot another replica bound turns that version `awaiting_build` there, never "No snapshot found"; a commit that lands after the host computed its expiry list survives it; a listed latest snapshot survives, and a listener that is not `role: admin` returns pipeline snapshots in `kept`; a cutoff newer than every pipeline snapshot expires none of them but expires a keyed admin table's untagged ones; standalone, after three builds and a rebind to the newest, the two unbound older snapshots expire and a still-bound one stays readable; a table's newest pipeline snapshot survives that cleanup when the only version bound to it is deleted, and the older version's next pull, which changes nothing, names it; the snapshot list names each pipeline snapshot's table; reclaiming an archived version keeps the pipeline table; a `reseed` recreates a files-lost table; a `reseed` commits a narrowed column, and one that fails at a later range leaves the table as it was; a run's `reseed` with no `sourceNames`, or beside instructions that do not say it, reloads no pipeline |
| Image | the relay and the supervisor across a real socket |

## Appendix J. Pins and sources

| Document | Where | Pin |
|---|---|---|
| Inputs, extracts, external pipelines, binding unification, build runner, materialization architecture, freshness, testing design, materialization, dbt | this repo's `docs/`, linked by section | main |
| The APIs, the skill, the server | `api-doc.yaml`, `api-doc.v1.yaml`, `admin-api-doc.yaml`, `skills/dlt-sync/`, `packages/server/` | `release/0.33` |

Short paths, under `packages/server/src/service/`: `mergeIntoTable` in `admin/storage_table_load.ts`;
`managedWriteConnection` in `materialization/run/managed_build.ts`; `LoadNoOp`, `withTableLock`
and `SCHEMA_IS_DESTINATION` in `admin/catalog_admin.ts`; `HARMLESS_KEYS` in `pipelines/settings_check.ts`, from row I10;
`newestServingEntries` in
`materialization/domain/serving_line.ts`; `CONTAINER_RECHECK_MS` in `package/package.ts`; `finiteMaxSql` and `markCap`
in `materialization/domain/watermark.ts`; `taggedSnapshots` in `materialization/domain/extract_snapshots.ts`, read by
cleanup in `materialization/run/storage_admin.ts`. The snapshot-expiry probe ran DuckDB 1.5.5 with the DuckLake
extension. dlt: [cursor incremental](https://dlthub.com/docs/general-usage/incremental/cursor), [merge
loading](https://dlthub.com/docs/general-usage/merge-loading), [REST API
source](https://dlthub.com/docs/dlt-ecosystem/verified-sources/rest_api/basic).

## Appendix K. Known divergences

Ingest-only behavior beyond §3 to §5, each with its reason.

| Divergence | Why |
|---|---|
| No reseed on a NULL key, where an extract reseeds | The table may hold the only copy of rows the source has dropped |
| Compound merge keys, where an extract takes one | A dlt resource's key may be compound, and the load primitive takes a key list |

## Appendix L. The `rest_api` source

A shipped module over dlt 1.34.0's `rest_api_resources`. One tag is one resource. Its keys are dlt's, so
dlt's documentation describes them, but for six of Publisher's own: `cursor`, `cursor_param`, `cursor_end_param`,
`cursor_format`, `columns` and `missing_is_empty`, and the `keyset` paginator. It covers what dlt can say as data for
one resource that reads, less the list at the end.

```malloy
type: IssueT is { id :: string, title :: string, updated_at :: timestamptz }

#|(pipeline) dlt="rest_api" base_url="https://api.example.com/" path="graphql" credential="tracker"
method="POST"
json {
  query="""query($after: String) {
    issues(after: $after, filter: { updatedAt: { gte: "{incremental.start_value}" } }) {
      nodes { id title updatedAt } pageInfo { endCursor hasNextPage }
    }
  }"""
  variables { first=100 }
}
data_selector="data.issues.nodes" columns.updated_at="updatedAt"
primary_key="id" cursor="updated_at"
paginator="cursor" paginator.cursor_path="data.issues.pageInfo.endCursor"
paginator.cursor_body_path="variables.after" paginator.has_more_path="data.issues.pageInfo.hasNextPage"
|#
source: issues is lake.virtual('tracker.issues')::IssueT
```

| Key | Rule at publish, else `pipeline-invalid`, or `pipeline-credential-invalid` where the credential decides |
|---|---|
| `base_url` | required; `https`, with no userinfo, query or fragment |
| `path` | required; no scheme, `//`, `?`, `#` or `..` segment |
| `method` | `GET`, the default, or `POST`, dlt's whole list. With a credential, one its `methods` lists (below) |
| `params.<name>` | strings, a number or a boolean among them written as text. A number that would not be sent as written (`2.10`, `007`, `1e3`) is refused: quote it. Not `_method`, which some APIs read as the method |
| `headers.<name>` | strings, so a number is quoted. Not `Authorization`, `Cookie`, `Host`, `Content-Length`, `Transfer-Encoding`, `Connection`, `Proxy-*`, one that overrides the method (`X-HTTP-Method-Override` and its variants), or the header the credential's `auth` sends |
| `json { … }` | with `POST` only: the body, as nested tag values. A number is a number, `@true` and `@false` are booleans, and a bare `true`, `false` or `null` is refused, since the parser reads it as text. So are a date and a number that would not be sent as written, unless quoted, and a key with both a value and children |
| `data_selector` | required; a path to the rows: `$` (the whole body), keys and single indexes, a key with other characters written `['a b']`, with at most one `[*]`. No filters, slices, unions, `..`, parentheses or spaces around a step. dlt guesses without one. With `[*]`, each element of that list must give one row, or the page fails: elements that are lists, and a map of rows, can't be selected that way. For a list inside each row, select the outer list and land the inner one as a `string` column. An index reads that one element only. A page where it finds nothing, not even an empty list, fails the range `source-error`, since an API can answer `200` with only an error |
| `missing_is_empty` | `@true` for an API that leaves out an empty list, sends `null` for it, or answers `204`: a page that holds the selector's parent but not its last key, or `null` there, is then empty, and so is a `204`. Default false, since such an API's error can look the same: an error body on the first page then reads as an empty range, and can empty a `replace` table within its row allowance (§4) |
| `columns.<column>` | a path in the row, written as `data_selector` is but with no `[*]`, for a column whose field is nested or named otherwise. Without it, a column takes the field whose snake_case name matches. No match is a field not sent; two or more fail `type-mismatch`, as does a row that holds none of the declared columns. A name the type does not declare is refused; a preview, whose columns are what the author will declare, refuses only one that is not in snake_case |
| `primary_key` | a column or a list. With `cursor` it is the merge key; alone it keys the replace |
| `cursor` | the column whose bounds the request carries; it means merge, and needs `primary_key`. A `number` cursor is whole unix seconds; a fraction fails `type-mismatch`. Take the time a row last changed: under a `created` cursor, a row edited after it landed is never read again. A row that first appears more than an hour after its cursor time is never read either: for such an API leave `cursor` out, and the table is replaced whole |
| `cursor_param`, `cursor_end_param` | the parameters the bounds go in. Or the bounds are written in the request, below. A `cursor` needs `cursor_param` or a start placeholder: an end alone is refused |
| `cursor_format` | how a bound is sent: `rfc3339`, `date`, `unix` or `unix_ms`. The default follows the cursor's type. A `timestamp` cursor's `rfc3339` bound is sent with no offset, although strict RFC 3339 has one; an API that wants one there takes `{incremental.start_value}Z` in `params`. The start is sent one unit early, a day for `date`, a second for `rfc3339` and `unix` and a millisecond for `unix_ms`, since an API may give only what comes after it. A coarser format widens the range outward. `date`, and a `date` or `timestamp` cursor in any format, sends each bound one more day wider, since the API may read a day, or show a day or a time with no offset, in its own zone, so an end can lie up to two days past `asOf`. The child drops the rows outside the range. The format changes nothing about how a row's own value is read |
| `paginator` | required: `single_page`, `page_number`, `offset`, `keyset`, `cursor`, `header_cursor`, `header_link` or `json_link`, with dlt's options as children, each only for the paginator that has it; `keyset`, below, is Publisher's own. The type is the value itself, so `paginator.type` is refused. A `*_body_path` needs `method="POST"` and takes the place of its `*_param`. The manifest states every default and when it applies, and the module passes each one, so a dlt upgrade moves none. They are dlt's, but for `total_path`, which has none, since an API that sends no total would fail its first page, and for what an API must be asked: `base_page` (`page_number`), the first page's number, `limit` (`offset` and `keyset`), `cursor_path` (`cursor`) and `next_url_path` (`json_link`) are required, since a wrong one can read the first page and pass. `cursor_param` has a default only when `cursor_body_path` is not set. `total_path` counts rows under `offset`, and pages under `page_number`; for an API that counts one page too many, leave it out. `total_path`, `has_more_path`, `cursor_path` and `next_url_path` are paths as a `columns` one is. A `*_body_path` is keys of letters, digits, `_`, `@` and `-` joined by dots, such as `page.after`: dlt splits it on the dots to write the body |
| `credential` | names the environment credential, which holds how its secret is sent ([§7](#7-execution-and-security)). `auth` is `pipeline-unknown-key` |

No two settings may send the same query parameter, among `params` keys, `cursor_param`, `cursor_end_param` and the
paginator's `*_param` options, their defaults included: `pipeline-invalid`, or `pipeline-credential-invalid` where
`auth` sends it.

**Bounds inside a request.** `{incremental.start_value}` and `{incremental.end_value}` may stand in a string of
`params`, `headers` or `json`, for an API that takes its filter in a query or a body. Those are the only placeholders:
any other `{incremental.` or `{resources.` is `pipeline-invalid`, and every other brace is text, so a GraphQL query is
pasted as it is. A bound in a string cannot be left out as a parameter can ([Appendix
E](#appendix-e-progress-policies)), so with no boundary the start is 1970-01-01, and the last end is `asOf`. An API
given that start leaves out rows dated before 1970, so a source that has them sends its bounds with `cursor_param`,
under any paginator but `keyset`, or leaves `cursor` out. A request that carries no end is always one range. A
placeholder that is a `json` value's whole string is sent as a number under `unix` and `unix_ms`; anywhere else a bound
is text.

An end sent this way hides rows past `asOf`, so Appendix E's check that a `number` cursor is in seconds cannot see a
millisecond one: the first pull lands an empty table. `dlt preview` shows no rows. Milliseconds and sequential ids are
not cursors, so leave `cursor` out for them, and the table is replaced whole.

**The module fills in the bounds itself and gives dlt no `incremental`.** dlt compares a row's raw JSON value with the
bound as text, which drops rows whose timestamps carry an offset or milliseconds. The child instead converts the cursor
to its declared type and then keeps `from <= cursor < to`. With no `incremental`, dlt also refuses a placeholder the
module missed.

**No zone is guessed,** by `url` or `rest_api`. Both read ISO 8601 text under `date`, `timestamp` and `timestamptz`. A
time with no offset under `timestamptz` fails `type-mismatch` (declare it `timestamp`), and one with an offset under
`timestamp` fails it (declare it `timestamptz`). A `date` takes a time only at midnight: one with no offset, or one that
is midnight in UTC. An Excel time holds no zone, so a `url` source declares it, and a CSV time written without an
offset, as `timestamp`. Where rows carry an offset and the API's filter takes only a time with none, they can't be
merged: leave `cursor` out, and the table is replaced whole.

**A `string` column is the source's text,** in both. A CSV field lands as the file writes it, a blank one as `''`. A
JSON or Excel value that is not text is converted by itself: a nested value to JSON text, a boolean to `true` or
`false`, a decimal to plain digits.

**No field is picked for a column,** by `url` or `rest_api`: two that are one declared column fail `type-mismatch`. In a
`url` file these are names that dlt normalises alike (`a__b` and `a_b`, `Amount` and `amount`, `id` twice), and the fix
is to rename one in the file. A repeat the type does not declare takes a suffix. A key repeated inside one JSON
object is its last value, as JSON parsers read it.

**A pull lands every row the API gives for the range, or fails.** A page is parsed whole and holds at most 128 MiB once
decoded, else `stream-too-large`; parsed, that much can take about 1.3 GiB of memory as ordinary rows and 4 GiB as tiny
objects. A single file larger than that belongs to `url`, as a top-level array or newline-delimited JSON: it reads no
wrapper object. A repeated next link, cursor or page, and more than 1,000 pages in a row with no rows, fail
`source-error`. `maximum_page` and `maximum_offset` cut a pull short, and it passes without saying so. With a `cursor`
either is `pipeline-invalid`: the next pull can start after rows it left out. So is a `cursor` with a start past the
first page, a `paginator.page` above `base_page` or a `paginator.offset` above 1, since every pull would leave out the
rows before it.

**However a pull stops, it is held to the newest `total_path` and `has_more_path` the API sent:** at a short or empty
page, a `204`, a `has_more_path` that reads false, or no next cursor or link. It fails `source-error` when
`has_more_path` last read true, when the total is above the row or page the pull reached, and when the total is below
the rows read. A page that leaves a value out does not clear it. An empty page is not one reached, whatever
`stop_after_empty_page` says, but a total of one page whose first page is empty is an empty range.

**`total_path` counts the whole range, not this page:** rows under `offset`, pages under `page_number`. It is a whole
number of zero or more, `10.0` included, or text of its digits. Anything else fails the pull, `2.5` and a boolean
included, and so does a page that leaves it out or sends `null`, unless it is an empty one that ends the pull.
`has_more_path` is true or false, or text such as `"true"`, and never a number. If the API counts one page too many, or
rows it does not send, leave `total_path` out. One that is not exact ends the pull where it says and can't be told from
the end: one the API caps, one that counts this page's rows, or a `page_number` total that is the last page's number
counted from 0.
`skills/dlt-sync/references/builtin-sources.md` lists, by setting and then for `keyset`, each way a pull can still
miss rows with nothing to show it. The paging table test (`dlt_paging_test.py`) holds the settings' list to what the
module does, and `KeysetContractTests` (`dlt_child_sources_test.py`) tests `keyset`.

**`offset` and `page_number` can miss a row that moves.** They count from the front, so when a row already read is
deleted, or sorts later than it did, each row after it moves up one, and one of them moves to a page already read. A
`total_path` that falls during a pull fails it, `source-error`, and the next run is the retry; under `page_number` it
counts pages, so it falls only when a whole page goes. A rise does not fail it, since it repeats rows and loses none;
`primary_key` keeps one of each. With no `total_path`, or where one row leaves as another arrives, nothing shows it. So
use the API's own cursor if it has one. Else sort by what never changes, such as the created time or the id, and never
by the time of the last update.

**A cursor from the last row.** Some APIs take the id of the last row read as their cursor, and send no next one. Point
`cursor_path` at it, and give `has_more_path`, since the last page has a last row too:
`paginator="cursor" paginator.cursor_path="data[-1].id" paginator.cursor_param="starting_after"
paginator.has_more_path="has_more"`.

**`keyset` pages by the `cursor` column,** for an API that sorts its list by it, ascending, and takes an inclusive
start. It needs `cursor`, `primary_key`, `paginator.limit` (at least 2, since one row would always be a full page; sent
in `limit_param` or `limit_body_path`, as under `offset`) and a start, in `cursor_param` or a
`{incremental.start_value}` placeholder; each page refills that same bound. Every request sends one. With no boundary
the first is 1970-01-01 in either form, since an API may answer a request that has none with its newest rows only. Under
`unix` and `unix_ms` a first start of 0 is sent as 1, since an API may read 0 as none. Each range is its own keyset,
and sends its end on every request where the API takes one. Cursors are converted to their declared type, and then, for
each page as the API sent it:

1. A cursor lower than the one before it fails: the list is not ascending.
2. A row before the start sent fails: the API ignored the start. Under `date` and `unix_ms` it fails only when it is
   more than one unit before, since an API may start a day in another time zone, or filter on milliseconds and show
   whole seconds. A unit is what `cursor_format` can say, a second, a millisecond or a day, and always a day for a
   `date` cursor.
3. After the first page, a page with no row (key and cursor) of the page before fails. An inclusive start returns the
   last row again, so the start is exclusive, or that row changed between the two requests. The rows that are on both
   pages are staged once. A full page that ends in the unit it started from fails as in 6 instead: the API may have no
   stable order inside that unit.
4. An empty first page, or a last cursor at or past the range's end, ends the range.
5. The next start is the last cursor, rounded down to a unit. A later start than the one sent is asked for.
6. Otherwise the same request would bring the same page. A full page fails, because its unit may hold more rows than a
   page. Full is `limit` rows or, once new rows have followed a page under `limit`, the largest page seen.
7. A short page may still be one the API cut. Unless the next unit is at or past the range's end, one more request goes
   out from the next unit. A new row before the range's end means that the page was full, and fails as in 6.
8. Within the slack in 2 that request can bring back only rows already read, from an API that shows or compares whole
   seconds, shows its days in a zone behind UTC, or ignores the start. They prove nothing of later rows, so one more
   request goes out, from the next whole second (the next day under `date`), unless no later second or day is left in
   the range. Rule 2 then fails an ignored start, and a new row before the range's end fails as in 6.
9. Anything else ends the range. The rows of 7 and 8 are never staged, and rule 3 does not hold them.

So a short page never ends a range by itself. A range takes at most three requests more than the pages that bring new
rows: one from the last row, and those of 7 and 8. All four failures are `source-error`, and each message says what to
change. A row with no cursor value has no place in the list, and is `type-mismatch` where a page holds one. Under `date`
a day with `limit` rows or more fails, and so does an API whose day starts later than UTC's. A cursor that the API shows
only to the minute, or a `timestamp` it shows in its own zone, does not suit `keyset`.

Set `limit` to the API's documented maximum. `skills/dlt-sync/references/builtin-sources.md`, "Rows `keyset` can miss",
is the list of what `keyset` can still miss with nothing to show it.

**Under `offset`,** a first `offset` of 1 means that the API counts from 1, and a larger one skips rows, so it does not
go with a `cursor`. An API that counts from 1 and reads 0 as 1, as SCIM does, needs `offset: 1`: from 0, each later page
starts a row early and the last row can be missed. With a start above 1 the total is read as counting from 0, so an API
that counts from 1 can lose its last row. Set `limit` to the API's documented maximum, and give `total_path` or
`has_more_path`: without them a page the API caps can read as the end. A page under `limit` that comes before any full
one fails `source-error` where either says there are more rows, or where the next page with rows is under `limit` too,
so `offset` can't read an API that filters after paging. A short page just before a full one, or anywhere after one, is
taken as the end, or as rows the API hid.

**Writing it as a tag.** A name that is not an identifier takes backticks (``headers.`Notion-Version`="…"``). The tag
has the annotation's 8,192-character limit, a body cannot say `null` or `{}`, and a backslash inside `"""` is an escape.
An `@env.` prefix on a `#(pipeline)` line is `pipeline-invalid`, since a dropped `cursor` line would turn a merge into a
replace.

**What a request names is a setting,** so a new column in a GraphQL selection or a field list, or a new API version, is
a settings change and waits for a `reseed` (§4).

**What dlt allows that would redirect a credential or read process state, and what closes it:**

| dlt behaviour | Closed by |
|---|---|
| a `path` with a scheme replaces `base_url` and keeps the client's auth | `path` is relative, and the module joins it itself |
| `{…}` is expanded with `string.Formatter`, which follows attributes | the module fills in the two placeholders and doubles every other brace, in keys and values; a brace in `base_url` or `path` is refused |
| a next-link paginator requests whatever URL the response names, and `auto` can pick one | `auto` is not offered; at run, a request without `base_url`'s scheme, host and port is refused, `ingest-credential-host-refused`, with a credential or without |
| an error's text holds the request's URL, where a key in the query is percent-encoded | the child redacts every form of a secret ([Appendix F](#appendix-f-the-dlt-childs-own-part)) |
| the OAuth token request uses dlt's own session, not the resource's | the module passes its checked session, which allows the token request the credential's `accessTokenUrl` and nothing else, with no redirect |

**`methods` on a credential,** `["GET"]` unless set, sits beside `hosts` (§7). Anyone who can publish can name any
credential, and a `POST` can write. So whoever owns the key says whether a model may send one; another method is
`pipeline-credential-invalid`. Allowing `POST` allows any write the key can make, and some APIs write on a `GET`, so use
a read-only key where the API has one. The OAuth token request is the credential's own and does not count. A `POST`
that gets a 5xx is retried, and every scheduled pull sends the request again, so one that must not repeat does not
belong in a pipeline. A `POST` redirected by anything but 307 or 308 would be sent again without its body, so it fails
`source-inaccessible`.

**Later, each a new key:** a resource that needs another's rows (dlt's `resources.<name>.<field>`), such as one request
per project; and client credentials sent as a Basic header, which some token endpoints want and dlt does not do. **Not
offered:** the `auto` paginator, which can pick a next link; form bodies and JWT auth, since no API looked at needs
them; response actions, which can hide a failed page; and processing steps, which are code.

## Appendix M. Removing `syncs`

`syncs` ran nothing, so 0.33.0 removes the setting at once. Migration 0049 deletes every environment's rows in the
`syncs` table and their secrets, and each open of the store does so again, for a store that comes back from a rollback.
A config that carries `syncs`, on an environment, a connection or a storage destination, stops the boot before the store
is opened, and a write that carries it answers 400. **The oldest release a store can go back to is 0.32.0.**

The table itself stays, and is never emptied or dropped whole. It is in `RETIRED_TABLES`, so a store without it opens.
Since 0.31.0 it holds a downgrade mark: one row, of the environment `publisher:store-mark-0310`, which does not exist,
and which 0.29.x and 0.30.x delete at every open. A store without it has been open under one of them, so the next open
clears the bindings that release may have changed. The migration and the cleanup at each open delete every other row and
never that one.

**No release that warns first (decided).** `syncs` has never pulled a row, so there is no working behavior to keep while
users move off it. The removal is marked breaking and has its row in the upgrade guide.

The guard on a sync's schema goes with the field. A pipeline's schema gets its guard from the builder, with the
ownership records it reads (§3). Until then an admin write can fill a schema a tag declares, and the next publish
refuses it, saying why.

## Names

Pending the maintainer's sign-off, in one list:

- **The tag:** `dlt=` as a source name; `stream`; `credential`; the reserved `refresh`, `tests` and `cadence`;
  `rest_api`'s `cursor`, `cursor_param`, `cursor_end_param`, `cursor_format`, `columns` and `missing_is_empty`, and its
  paginator `keyset`, the rest being dlt's; the stream names `file` (`url`) and `rows` (`rest_api`), which the digest
  holds; `url`'s optional `format` and its `params`.
- **The environment and the store:** `credentials` (`name`, `hosts`, `methods`, `auth` and its fields, `secrets` and its
  keys); the schema-ownership table; the reason of a refused credential write, `CREDENTIAL_REFUSED`, and its `credential
  {name, field}`.
- **The commands:** `malloy-publisher dlt sources` and `malloy-publisher dlt preview`, with `preview`'s `--rows` and
  network option.
- **Launch:** `dlt.command`, `dlt.workDir`, `dlt.stagingMaxBytes`; the `-dlt` image; `DLT_SECRET_<n>`.
- **The wire:** the `dlt` block's fields, `source`, `stream`, `settings`, `credential`, `digest` and
  `landing` included; `maxDroppedRows` and the run route's `sources` field; the load record's `pipeline` member;
  the address's scheme tag; the manifest entry's top-level `snapshot`; `materializationSchedule.stoppedSources`;
  `snapshot-expirations`' list and its `kept`; a
  listed snapshot's `table`.
- **The source manifest's** new members: `array`, `additionalProperties` as a type, `valueKey`, `propertyNames`, `role`
  (`address`, `method`, `params`, `headers`, `param_name`, `key` or `cursor`) and `defaults`.
- **The child:** its event types (`planned`, `range_complete` with a preview's `omitted`, `stream_failed`), its request
  fields (`credential`, `staging`, `streams[]`, `network`, `preview`) and its kebab-case codes,
  `source-address-refused`, `source-inaccessible`, `secret-in-rows` and `credential-host-refused` included.
- **Codes:** every new `pipeline-*` (`pipeline-landing-invalid`, `pipeline-type-invalid`, `pipeline-source-invalid`,
  `pipeline-credential-invalid`, `pipeline-bad-value`, `pipeline-landing-unreadable`, `pipeline-column-added` and
  `pipeline-owned-elsewhere`) and every `ingest-*`, `ingest-source-unavailable`, `ingest-credential-unusable`,
  `ingest-credential-host-refused`, `ingest-settings-changed`, `ingest-base-moved`, `ingest-source-address-refused`,
  `ingest-source-inaccessible` and `ingest-secret-in-rows` included.

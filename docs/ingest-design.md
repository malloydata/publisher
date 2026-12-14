<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Ingest: dlt streams into one table each

> **Status: proposed. Nothing here ships yet.** Routes, fields and codes are sketches until they are built, and a
> name in [Names pending: Kyle](#names-pending-kyle) is unconfirmed. This page owns what an ingest adds: the `#(pipeline) dlt=` declaration,
> a stream's table and its commit, progress, the stop signal, the `syncs` field, what is dlt's own in the child, and
> the `dlt-sync` skill as dlt's external-run path. It cites, and does not restate,
> [external pipelines](external-pipelines.md) for the child contract and the pipeline origin kind;
> [inputs](inputs.md) for binding, providers, contracts, the binding check and refusal; [extracts](extracts.md) for
> never-live readers and their pinning; the [build runner](build-runner.md) for where a build runs; and the
> [materialization architecture](materialization-architecture.md) for the plan, instruction, run, manifest and status
> every built table shares. Where Publisher runs behind a host, this page says what Publisher does and what it asks of
> the host. Code cites are at main `f70cf2431`; short paths are in [Appendix J](#appendix-j-pins-and-sources).

## Summary

**The idea.** A package declares ingestion in Malloy: `#(pipeline) dlt="<sync>.<stream>"` on a source rooted at
`<connection>.virtual('<sync>.<stream>')::<T>` names one dlt stream, and the source's `type:` is the contract its rows
must meet. **A stream is one stable table, `<sync>.<stream>`, in the sync's schema** of the landing
catalog. Publisher builds it as a pipeline with `runner: dlt`: each run pulls through the dlt child and commits each
stream once, through the load primitive admin loads use. A generation is that commit's DuckLake snapshot, and readers
are pinned to it. Progress is read from the table, so nothing a snapshot expiry removes is load-bearing.

The `dlt-sync` skill becomes the same design's external-run path: its `run` driver reads progress from the same
table and commits through admin loads, so a table the skill made is one the builder adopts.

A sync is a field of the environment, `syncs`, beside `connections` and `storageDestinations`. The landing connection is
`managed`, lists the sync in `readableSchemas`, and has a storage destination over the same catalog:

```jsonc
{
  "name": "examples",
  "connections": [
    { "name": "lake", "type": "ducklake", "managed": true,
      "ducklakeConnection": { "readableSchemas": ["stripe"],
        "catalog": { "postgresConnection": { "host": "pg", "databaseName": "lake", "userName": "lake_reader", "…": "…" } },
        "storage": { "bucketUrl": "s3://acme-lake" } } }
  ],
  "storageDestinations": [
    { "name": "lake_builds", "type": "ducklake",
      "ducklakeConnection": {
        "catalog": { "postgresConnection": { "host": "pg", "databaseName": "lake", "userName": "lake_writer", "…": "…" } },
        "storage": { "bucketUrl": "s3://acme-lake" }, "destinationSchema": "materialized" } }
  ],
  "syncs": [ { "name": "stripe", "source": "builtin:stripe", "secrets": { "key": "${STRIPE_API_KEY}" } } ]
}
```

```malloy
##! experimental.virtual_source
type: ChargesT is { id :: string, amount :: number, currency :: string, created :: number }

#(pipeline) dlt="stripe.charges" freshness.window="1h"
source: charges is lake.virtual('stripe.charges')::ChargesT extend {
  measure: revenue is amount.sum() / 100   // the bound snapshot, or a test's fixture
}
```

**Cost.** One Publisher PR (`feat(server)!`): the route goes from reserved to read, and v0's `sql` leaves `required`.
It builds on a separate server PR that adds `role` and marks a build's tables. Accepted costs: a full pull's reclaim
is snapshot expiry, never a dropped table; a table's columns are the union of what its readers declare.

**Decided:** Appendix A's rows, but D13 and D19, which are proposed. **For the maintainers' review:** §10.

**Out of scope:** transforms at extraction · change data capture · admin authentication · a host's half of the build
runner · indexing · bounded standalone reclaim.

```mermaid
flowchart LR
  subgraph SKILL["External run: the dlt-sync skill"]
    CRON["cron or CI"] --> RUN["run driver"]
    RUN -->|"one admin load per range"| T
  end
  subgraph PUB["Publisher run: standalone, or a build runner"]
    RUNS["a package's run"] --> B["pipeline builder"]
    B -->|"request and events"| C["dlt child"]
    B -->|"one load per stream, tagged"| T
  end
  T[("sync.stream: one table, its snapshots the generations")]
  RUN -. "max(cursor), count(*)" .-> T
  B -. "max(cursor), count(*)" .-> T
  T -->|"AT (VERSION => n)"| R["readers"]
```
*Picture 1. Both drivers read progress from the one table and commit through one primitive. Only Publisher's run
produces a plan entry, a manifest entry and a status row; readers bind the snapshot the manifest names.*

## 1. Where this sits

Ingest joins Publisher's one build path. [Inputs](inputs.md) owns binding; [extracts](extracts.md) owns the never-live
reader and its pinning; [materialization](materialization.md#build-a-materialization) owns runs and the scheduler;
the [build runner](build-runner.md) owns where a build runs behind a host; [external pipelines](external-pipelines.md)
owns the child contract and the origin kind. The skill is dlt's external-run path, as [dbt §1](dbt.md#1-two-ways-a-dbt-run-reaches-publisher)
describes for dbt: an option beside the Publisher-run path, writing the same table.

**Non-goals:** dlt in Publisher's process, whose image carries no Python by design.

## 2. Declaring a stream

**`#(pipeline) dlt="<sync>.<stream>"` sits on a source rooted at `<connection>.virtual('<sync>.<stream>')::<T>`,**
the injection point inputs' provider row names, and `dlt=` must equal the root's handle. The handle goes through the
package-provider step: it counts as answered elsewhere, as an extract target does, so publish never needs the table,
and it reports `load-table-unbuilt` until the first build; the column check at the bound snapshot replaces the head
check it skips. A `table()` root under the note is
`pipeline-invalid`; a plain `lake.table('<sync>.<stream>')::T` with no note is how any other package reads the table.
The root's connection is the landing: a `managed` DuckLake connection that
lists `<sync>` in `readableSchemas`, with a storage destination over the same catalog, whose credentials the build
writes with ([connections](connections.md#a-managed-connection-writes-with-its-destinations-credentials)). Otherwise
the load fails, `pipeline-landing-invalid`, naming what is missing. The note sits on the source, never the `type:` (D4).

**Keys:** `dlt=`, the one tool key ([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)),
`freshness.window=`, resolved as an extract's, and `freshness.max=`, from the note; with no max, the bound is twice the
window ([freshness](freshness.md#5-open-decisions), Decision 12). Every other key fails the load,
`pipeline-unknown-key`: mode, key, cursor, lag and floor are the dlt resource's hints. A pipeline's fallback resolves
to `refuse`, fixed, as an extract's does ([freshness](freshness.md#5-open-decisions), Decision 6), so `neverLive`
derives from it, and `freshness.fallback` on the note is an unknown key.

**The type is the declared contract and the field list.** Its columns become dlt's column hints under
`data_type: "freeze"`, so a value that doesn't fit fails its range rather than landing in a variant column
([inputs §9](inputs.md#9-decided-and-open), item 2). Only declared fields are pulled. Ids that may exceed 2^53 and
exact money are declared `string` (item 5).

## 3. The stream's table

**One stable table per stream, in the sync's schema.** The environment layer owns `<sync>`: when an environment's
`syncs` names a sync, it creates the schema before connections attach, on every replica, and reopens the connections
when a push changes `syncs`, so the landing connection's file access covers it; a lost concurrent `CREATE SCHEMA IF
NOT EXISTS` counts as success ([what the storage credential
reaches](ducklake.md#what-the-storage-credential-reaches)). Behind a host, the host creates the schema first, with its
own owner, and Publisher never alters an existing schema. The builder only writes tables. The first commit creates the
table, and the build's owner comment marks it for the package that declares the pipeline, as an extract's names its
package ([whose table it is](materialization.md#whose-table-it-is)). The builder adopts an unmarked `<sync>.<stream>`
that holds the declared type, such as one the skill made, and marks it for that package; it refuses a table marked for
another package (below). Admin writes into a configured sync's schema are refused, as a destination's are
(`SCHEMA_IS_DESTINATION`), so a table has one writer.

**A generation is the commit's snapshot id.** It increases, so a host's check that a replica bound the generation it
built holds unchanged, and it is exactly what a pinned read names. Readers are pinned to it,
`<sync>.<stream> AT (VERSION => n)`, by the per-statement rename an extract's readers use, until binding
unification's P2 relation map takes the pin over ([binding unification](binding-unification-design.md)). This
snapshot generation is distinct from the binding push's `appliedGeneration`, the host's own push counter
([the binding record](inputs.md#the-binding-record)).

**Binding is inputs'.** The package's own provider resolves the `virtual()` handle to the table `<sync>.<stream>`,
with binding reason `provider`, and inputs' column check runs at the bound snapshot; a new generation is no rebind
([inputs §3](inputs.md#3-resolution-and-binding)). The binding record names the bound snapshot as the relation; a
host's push sends no `target` for it ([the binding record](inputs.md#the-binding-record)).

**Ownership is per sync;** the owner is the package whose mark is on any of the sync's tables. A declaration naming a
sync whose tables carry a mark naming another package of the environment is refused alone at load,
`pipeline-not-built`: it is not built here, and like every refused never-live source (`neverLiveOf`), its queries
refuse. A package that wants another package's sync reads `lake.table('<sync>.<stream>')` by path. Hand-off, proposed:
standalone, a mark naming a package the environment does not have, or one whose latest loaded version does not declare
the sync, is no refusal, and the builder adopts it under the sync lock. Behind a host, the host is the authority
(D17). A take-over names the previous owner in the run's status. Moving a sync is then: remove the declaration from
the old package, publish, and declare it in the new one, with no route of its own. A stream not yet created is judged
by any marked table in `<sync>`. DuckLake refuses only commits that conflict on one table, so alone it would let first
builds of two streams both commit; to prevent that, the builder takes an advisory lock keyed on the sync's schema, the
mechanism the admin table lock uses, which holds across processes. It takes it before the table lock and holds it
across the ownership check and the commit. Like the table lock it is refused when held, never waited on, so a build
that meets it fails `ingest-table-busy` (retryable); its next attempt wins if the holder's build failed before it
committed, and otherwise finds the owner's mark: the loser fails `pipeline-not-built`, `retryable: false`, the code
its package's next load refuses the source alone under; from then its queries refuse. A refused source has a
`refusedSources` record and the package loads. A plain `lake.table('<sync>.<stream>')::T` with no note reads the table
by path. In the owning package it shares the declaration's handle and its one refused flag ([inputs
§9](inputs.md#9-decided-and-open), item 25); in another package it is that package's own input, reading the head,
unpinned.

## 4. Building a stream

**One builder node per (run, sync) in the run walk:** one more builder, with no pass of its own
([materialization architecture](materialization-architecture.md#run)). A chained table in the same run orders after
it.

**The base comes from the lake.** Before the pull the builder reads `max(cursor)`, finite and capped by the run's
clock, and `count(*)` from the table at head, with the watermark rules an incremental extract uses (`finiteMaxSql`,
`markCap`). A missing table means a first build. The instruction states intent only (`reseed`, `maxDroppedRows`),
and the manifest reports the generation (E2).

**The commit is the load primitive.** One `mergeIntoTable` per stream per run, under the admin table lock, so a build
and an admin load of one table never interleave. A `cursor` stream merges by key with its cursor, over every checked
range in order; a `none` stream replaces under `maxDeletedRows`, `max(100, rows / 5)` by default, or the run's
`maxDroppedRows`. That bound is the one row-drop guard. A reseed is a guarded replace from a full pull. The pipeline
tag, `publisherPipeline`, rides the same commit.

**Never a partial range.** The first failed range ends its stream; a merge commits the checked ranges before it, and
a replace commits whole or not at all. A cancel commits nothing. Every load refusal maps to a code (Appendix G). A
fully committed entry stamps `dataAsOf` as `asOf`, the run's start ([freshness](freshness.md#5-open-decisions),
Decision 10), even when a sibling stream failed; a partially committed entry stamps the end of its last committed
range.

```mermaid
sequenceDiagram
  participant H as Publisher or build runner
  participant L as DuckLake
  participant C as dlt child
  H->>L: max(cursor) and count(*) at head
  H->>C: request with the boundary, column hints and secret names
  C-->>H: planned, then range_complete per range, up to 8
  H->>H: check the staged ranges against the type
  H->>L: one load under the table lock: merge, or replace within maxDeletedRows, tagged
  H-->>H: manifest entry with generation = snapshot id
```
*Picture 2. A crash or cancel before the load changes nothing that serves; the next run reads the table again.*

## 5. Stopping, cadence, serving, retention

- **The stop signal is `retryable: false`** (G2): on a failure, or as `dlt.retryable` beside `dlt.failureCode` on a
  partially committed entry. A scheduler's stop key is (environment, package, source), never the handle; it stops
  until a new package version, a sync change, a credential replace, or a run naming the source. Every code a retry
  cannot fix is `retryable: false`, load-primitive codes included (Appendix G). The builder sets no `maxReplacedRows`
  and no scope, so `LOAD_REPLACE_LIMIT_EXCEEDED` and the scope violations cannot occur.
- **Cadence** is `freshness.window` ([freshness](freshness.md#5-open-decisions), Decision 3). Standalone,
  Publisher's scheduler fires a pipeline only when its note sets a window; a note with no window builds on demand.
  Behind a host, the host triggers runs.
- **Serving.** A reader serves its bound snapshot until `dataAsOf + freshness.max`, then answers `409
  SOURCE_REFUSED` with `load-table-expired`; before the first build, `load-table-unbuilt`. Stored readers are refused,
  as an extract's are ([extracts](extracts.md#stored-tables-over-an-extract)).
- **New data arrived.** An ingest is a plan entry of its package's run, so that run emits one batch at its end
  ([inputs §6](inputs.md#6-drift-and-recovery)).
- **Retention.** Behind a host, the host names an explicit list of snapshots to expire, those no bound version reads,
  through an extension of the admin snapshot delete; never a keep list or a cut-off, either of which would expire a
  commit that lands after the list was computed. Publisher never expires a table's newest pipeline commit, and always
  keeps the snapshots its own server has stored or bound. Both of Publisher's cutoff paths, the catalog file cleanup
  and the snapshot-delete route's `olderThan`, spare every pipeline-tagged snapshot whatever the cutoff, the newest
  included, and every pipeline commit carries the tag. Untagged intermediate snapshots may still expire, which is safe
  because DuckLake keeps every file a remaining snapshot references. So a host's periodic cutoff cleanup stays safe,
  and pipeline snapshots leave only through the explicit list. Standalone, binding from its own runs, Publisher
  expires the pipeline snapshots no bound version reads, a table's newest excepted, on its cleanup trigger through the
  same explicit list; behind a host it never expires one itself. A DuckLake tag alone protects nothing:
  `ducklake_expire_snapshots` removes a tagged snapshot.

```mermaid
flowchart LR
  S1["s1: first build creates the table"] -->|"merge"| S2["s2: bound"]
  S2 -->|"merge, ranges 1-4 of 8"| S3["s3: prefix, retryable"]
  S3 -.->|"reseed: a replace past maxDeletedRows, refused"| X["no commit"]
  S3 -->|"next run reads max(cursor)"| S4["s4: bound"]
  S2 -->|"serves until the manifest names s4"| SERVE["readers"]
  S4 --> SERVE
```
*Picture 3. Each generation is a snapshot of the one table; a refused replace commits nothing, and readers move only
when a manifest names the next snapshot.*

## 6. The skill: dlt's external-run path

This delivery makes Publisher's `skills/dlt-sync/` the external-run path. It adds `check`, the built-in sources and
the child's core, and its `run` driver becomes a writer of the builder's table through the builder's primitive
(Appendix B): it reads progress from the table, keeps no state of its own, and sends one admin load per range under an
`Idempotency-Key`. On Publisher 0.25.2 the new path needs no server change. The skill writes only while the
environment has no sync of that name: configuring the sync hands the table to the builder, and admin writes are then
refused. A package reads the skill's table as `lake.table('<sync>.<stream>')::T`; adopting it is a one-word edit,
`table` to `virtual`, plus the note.

## 7. Execution and security

**Publisher runs `sync.command` as a [pipeline child](external-pipelines.md#2-the-child-contract) per (run, sync);**
unset, ingests fail `ingest-child-unavailable`. Behind a host, a build
runner is that Publisher, started with `role: build` (`serve | build | admin`), the setting a separate
Publisher PR adds; the pipeline field keeps the name `runner`.

- **Whose code runs:** never a package's. A sync's `source` is `builtin:<name>`, in the `-dlt` image, or
  `<name>.py:<fn>` inside `sync.sourcesDir`, a launch setting; a path outside it is refused when the sync is written.
- **Credentials:** the sync's write-only `secrets`, which reach the child as `DLT_SECRET_<n>` variables
 , named in the request.
- **Behind a host,** the child's isolation is the build runner's
  ([build runner Decision 4](build-runner.md#9-open-decisions)). The hosted realization, a relay and a supervisor,
  is a proposal in [external pipelines §5](external-pipelines.md#5-where-a-child-runs).

## 8. API and status

| Surface | Does |
|---|---|
| `syncs` | an environment field, in config and the environment push: `name`, `source`, `settings`, write-only `secrets`, held as a connection's credentials are, `withheldFields` included ([connections](connections.md#credentials-in-api-responses)); removing a sync deletes them, and since write access to a sync is as good as read access to its secrets, a deployment gates both alike. A changed `source` answers 400; removing a sync a package ingests answers 409 `SYNC_IN_USE`. No routes of its own |
| `POST …/packages/{p}/materializations` | the run route's `reseed`, and a new `sources` field, `{<key>: {maxDroppedRows}}`, which never selects |
| `GET /api/v0/status` | the ingest's `extracts[]` row, whose `dlt` carries `sourceAccount` only (Appendix D) |
| `GET …/packages/{p}/status` | its `serveVerdicts` row |
| `GET …/versions/{v}/inputs` | the handle's provider, verdict and `dataAsOf` ([inputs §7](inputs.md#7-the-read)) |

## 9. Delivery

| Step | A user can | Proved by |
|---|---|---|
| The skill | run a sync into one table per stream, and resume after a snapshot expiry | the skill's suites and a run against a real Publisher (Appendix I) |
| The builder | declare `#(pipeline) dlt=`, have Publisher build it, test the model | Appendix H; unit, load and Postgres integration tiers |
| Readers and status | read the bound snapshot, see the row, keep bound snapshots through cleanup | the retention test (Appendix I) |
| The relay, the supervisor and the host's expiry list | run the child in its own container behind a host; until a host sends expiry lists every pipeline snapshot stays, and a replace stream keeps a full table copy per run, so hosted ingest needs them first | the `-dlt` image smoke test; the retention test |

## 10. Open questions, for the maintainers' review

1. **A2: one stable table per stream.** A generation is a snapshot of that table, written through the load primitive;
   [binding unification](binding-unification-design.md) K-E leaves the physical write to each mechanism.
2. **E2: the base from the lake.** For a table that cannot be rebuilt, the instruction states intent and Publisher
   reads the base, as `auto` mode does for an extract.
3. **Partial success, for both runner kinds (dlt and dbt).** Is "some of it landed" a failure, as a dbt microbatch's is
   ([dbt §4](dbt.md#4-plan-run-and-manifest)), or an entry with a code, as a dlt prefix commit is here; and is
   `retryable: false` the one stop signal for both?
4. **v0 additions.** Appendix D's v0 fields are ordinary 0.x additions before v1 publishes; after it, only
   `GET /status` keeps growing ([publisher-v1](publisher-v1.md), A18). `sql` leaving `required` is the one
   non-additive change.
5. **`mechanism: extract`.** A pipeline entry takes the generational, never-live value, and its description widens to
   "exactly one build spec: `extract` or the runner's (`dlt`) block". Rename it `generational` before v1 ships?
6. **Read scope.** [Extracts](extracts.md#what-model-text-reads-in-a-destinations-schema) words the rule as a
   package's own extracts; the check admits what the package's binding names, at its snapshot. Word the rule that way,
   so a pinned pipeline read needs no exception?
7. **D13, D19 and the hand-off.** Publisher starting the child by `sync.command`; the change to main's inputs check
   so a `virtual()` pipeline handle takes the package-provider step; and §3's hand-off, with the host as the authority
   behind a host, are proposed, open for the maintainers.

**Proposals on the shared pages,** each under its decision there:
[materialization architecture](materialization-architecture.md#open-decisions) Decision 2,
[build runner](build-runner.md#9-open-decisions) Decisions 1 to 6, and
[external pipelines §5](external-pipelines.md#5-where-a-child-runs)'s hosted realization. dlt's answers to
[external pipelines](external-pipelines.md#7-open-decisions) Decisions 2 and 4 are in Appendix F.

## Appendix A. Decisions

| # | Decision | Chosen, and why |
|---|---|---|
| D1 | What lands | One delivery PR, built as four commits matching §9's stages, each with its own proof, beside the separate server-pieces PR (0.26.0) |
| D2 | Admin fixes | N0 and N1, shipped in 0.25.0 (#2459; [upgrading to 0.25](upgrading-to-0.25.md#the-admin-listener)) |
| D4 | Where the note sits | On the source, never the `type:`: a type names no producer ([inputs §1](inputs.md#1-the-rule-and-its-terms)) |
| D6 | The table | §3: one stable `<sync>.<stream>` per stream; a generation is its commit's snapshot; reclaim is snapshot expiry |
| D7 | Contract fields | The pipeline origin kind with `runner: dlt`, its fields under `dlt`, `generation` top-level on the manifest, no `sql`; its fallback resolves to `refuse`, fixed, as an extract's does (freshness Decision 6), so `neverLive` derives from it ([materialization architecture](materialization-architecture.md#removed), Divergence 2) |
| D8 | The commit rule | §4: one load per stream per run; never a partial range; nothing on cancel |
| D9 | The row-drop guard | The load's `maxDeletedRows`, enforced in the load's transaction; the run's `maxDroppedRows` overrides it. One guard, one counting |
| D10 | Reader pinning | The per-statement rename to `AT (VERSION => n)`, until binding unification's P2 |
| D11 | Runs and records | A plan entry of its package's run; a host records the manifest entry, with no second write path |
| D12 | Stop and cadence | §5: `retryable: false` stops a scheduler; standalone, Publisher's scheduler fires a pipeline only when its note sets `freshness.window`; behind a host, the host triggers runs |
| D13 | Execution (proposed) | Publisher starts the child by `sync.command`, as an external-pipelines child; whether it runs only in a build runner is [build runner](build-runner.md#9-open-decisions) Decision 4 |
| D15 | Where a sync lives | A field of its environment, pushed with it; no routes, no revision counter |
| D17 | One owning package per sync | [§3's ownership rule](#3-the-streams-table): the sync lock, the refusal alone with `pipeline-not-built`, adoption of an unmarked table; another package reads the table by path. The hand-off is proposed: standalone, the builder adopts an orphaned mark; behind a host, a build runner holds only its own version ([build runner §1](build-runner.md#1-what-it-is)), so the host is the authority, planning a sync's entries only for the owning package, and the builder takes the mark on any table it is given an entry for |
| D19 | What inputs needs (proposed) | The handle goes through the package-provider step, as an extract target does: it counts as answered elsewhere, reports `load-table-unbuilt` until the first build, then gets inputs' column check at the bound snapshot; its binding reason is `provider`, and it is pinned through the existing extract-bound rename. Main's inputs check, which resolves a `virtual()` handle at head and reports a missing table as `load-table-missing`, changes to take that step |

## Appendix B. The skill's `run` driver

`uv run dlt_sync.py run <file.py>:<source>`. This delivery adds `--api`, `--environment` and `--connection` to main's
`--admin` and `--catalog`, and replaces main's progress read (the newest load and the admin `rowCount`) with this one.

- **Progress, one read per stream:** `SELECT max(c) FILTER (WHERE isfinite(c) AND c <= <cap>), count(*) FROM
  <sync>.<stream>` through the serving `sqlQuery` route, with the builder's cap rule. Not the admin table read's
  `rowCount`, which is an estimate after a delete, and not a load's `cursorMax`, which covers only the rows that load
  kept. `sqlQuery` answers timestamps as text and a load as ISO; the driver reads both.
- **Commit:** one `POST …/tables/{stream}/loads` per range, oldest first: a merge by key with its cursor, or one
  replace under `maxDeletedRows` from the same `max(100, rows / 5)`. The key is `Idempotency-Key: <run>:<stream>:r<i>`,
  resent once on a 5xx or a lost reply.
- **State:** none of its own. One writer per table is the server's lock (`LOAD_BUSY`). A failed range ends its stream;
  the next run resumes at `max(cursor)`. A snapshot expiry changes nothing the driver reads.
- **Network:** `check` runs under `public`; `run` under `any`, with the metadata floor, since it reaches Publisher on
  loopback.
- **Setup:** Node 24; the first `run` before the package is published, since a `table()::T` over a missing table
  answers 424 at publish; the sync listed in a managed connection's `readableSchemas`; staged files under the catalog's
  data path.

## Appendix C. Declaration rules

Each load finding is a line of the load error, `<file>:<line>: [<code>] <message>`. A code is named by where it is
reported. A load finding takes the route's code word, `pipeline-*`, with the suffix
[annotation rules §4](annotation-rules.md#4-suffix-to-outcome) gives its outcome: `-invalid`, `-unknown-key` and
`-unparseable` fail the load, and `pipeline-not-built` refuses the source alone. A build or run code is `ingest-*` and
never takes a §4 load suffix. So a missing sync is `pipeline-sync-invalid` at load and `ingest-sync-unknown` at run
start.

| Rule | Detail |
|---|---|
| Tool key | exactly one: no `dlt=`, or `dbt=` too, is `pipeline-invalid` ([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)); so is a `dlt=` that is not `<sync>.<stream>`, names a stream outside `^[a-z_][a-z0-9_]{0,62}$`, or differs from the root's handle |
| Root | `virtual('<sync>.<stream>')::<T>`; a `table()` root, another root, or one with no `::<T>` is `pipeline-invalid` |
| One declaration per handle | a second source of one package declaring the same handle fails the load, `pipeline-invalid` |
| Sync ownership | [§3's ownership rule](#3-the-streams-table); a declaration over a sync another package of the environment owns is refused alone, `pipeline-not-built`, with a `refusedSources` record |
| Landing | a `managed` DuckLake connection listing `<sync>` in `readableSchemas`, with a storage destination over the same catalog, and `<sync>` not a storage destination's `destinationSchema`; otherwise `pipeline-landing-invalid`, naming what is missing |
| Keys | `freshness.window=` and `freshness.max=` (§2); one that is not a duration is `pipeline-invalid`; any other key is `pipeline-unknown-key`, `freshness.fallback` included, since its value is fixed at `refuse`, and `refresh.cron`, as on every kind: one package schedule, no cron per table, and the `refresh.*` keys not adopted ([freshness](freshness.md#5-open-decisions), Decisions 9 and 11) |
| The sync | a sync the environment lacks is `pipeline-sync-invalid`; a sync's name is `^[a-z][a-z0-9_]{0,62}$`, not a schema name the catalog reserves, and checked when the sync is written |
| Declared columns | from the compiled type, through the load primitive's own column validator: a reserved or non-identifier name, a case collision, no columns, more than 300 fields, or, where the source's catalog is known at load, a type without the stream's key or cursor, is `pipeline-type-invalid`; the build's matching edge is defensive only |
| Notebook | `#(pipeline) dlt=` in a `.malloynb` cell, where it is never read, is `pipeline-invalid` |
| Types | [inputs §9](inputs.md#9-decided-and-open), item 2's mapping, with dlt's `timezone` hint false for `timestamp` and true for `timestamptz` |
| Type check | each staged range, against the declared type, before the load: a column never sent, a value that doesn't fit, a NULL key. A failure fails its range, `ingest-type-mismatch` or `ingest-merge-key-null`, and §4's commit rule applies. At load, inputs' check on the bound snapshot, with `detail.contractOrigin: declared` |
| Type changes | an added field is a new column at the next commit; a removed one stays as a column its readers stop seeing; a retype is refused by the load (`ingest-type-mismatch`) until a reseed |
| Flag | a file that writes `type:`, `::` or `.virtual(` needs `##! experimental.virtual_source` |

## Appendix D. Contract fields

Every name below is in [Names pending: Kyle](#names-pending-kyle).

| Contract | Fields |
|---|---|
| v0 `PersistSourcePlan` | `origin: "pipeline"`, `runner: "dlt"`, `neverLive: true`, `dlt {handle, destination}`; no `extract` block, no `sql` |
| v1 `BuildPlanEntry` | the same, with `kind: "pipeline"` (`StoredKind` gains it), `mechanism: "extract"`, and `dlt.destinationName` |
| Instruction | `dlt {reseed?, maxDroppedRows?}`; no host-chosen generation (E2) |
| Manifest entry | top-level `generation`, the commit's snapshot id; `physicalTableName` = `<sync>.<stream>`; on a partially committed entry, `dlt {failureCode, retryable}` |
| v0 `/api/v0/status` `extracts[]` | `target`, `modelPath`, `address` (the handle) and `state`, required; `physicalTableName` and `generation` while bound; `manifestGeneration`; `runner`; `dlt {sourceAccount}` and nothing more |
| v1 `serveVerdicts` row | the row every table has, with `extract`, the generational binding state (`state`, `generation`, `manifestGeneration`); no `dlt` block until a v1 reader needs one |

`extract` means the `#(extract)` build spec on a plan entry, an instruction and a manifest entry, which a pipeline
entry lacks; on a status row it is the generational binding state, which it carries. v0 requires `sql` today, so `sql`
leaves `required`, which changes v0 clients' generated code. A dlt row is never a reuse candidate, and a host's
collector of replaced tables skips `runner: "dlt"` rows: a dlt table is dropped only by an operator recovering from
`ingest-files-lost` (Appendix G).

**The commit's tag** is `publisherPipeline {handle, sourceAccount?}`. A later commit whose account differs from the
newest tag's is refused, `ingest-source-account-changed`; a reseed accepts a new account.

**One owner per fact:**

| Fact | Owner | Stored in |
|---|---|---|
| streams, type, window, landing | the package | the model |
| source, settings, secret | the sync | the environment's `syncs`; behind a host, the host's record, pushed with it |
| a stream's key, cursor and mode | the source code | the child's `planned` event |
| rows and progress | the build | the table |
| the source account | the build | the commit's tag |
| which generation serves, `dataAsOf` | the host | the manifest |
| what each handle is bound to | the runtime | the binding record ([inputs §3](inputs.md#the-binding-record)) |
| each attempt's outcome and `retryable` | whoever ran it | the run record and the manifest |

## Appendix E. Progress policies

| Policy | dlt's mode | Each run | For |
|---|---|---|---|
| `cursor` | merge, windowed by `initial_value` and `end_value`; needs a key | from the boundary less the lag | updated-time filters, created-time logs, time-ordered feeds |
| `none` | replace | a full pull in one range, under `maxDeletedRows` | full refreshes; objects with no updated filter |

**Deriving an interval.**
1. The boundary is the table's `max(cursor)` (§4), none on a first build or a reseed, and never past the run's clock.
2. The interval runs from the boundary less the lag (the incremental's `lag`, days for a `date` cursor, else an hour),
   or from the floor, to `asOf`, half-open: 8 equal ranges when the boundary is over 7 days old or absent, else 1.
3. Bounds are RFC 3339 UTC in whole seconds, or integer unix seconds, by the cursor's type.

A `cursor` stream needs a key, since only the keyed merge absorbs the lag's overlap; one with no key fails
`type-mismatch` before any source call, and a keyless stream uses `none`.

## Appendix F. The dlt child's own part

**What every pipeline child shares is [external pipelines](external-pipelines.md#2-the-child-contract)':** transport,
framing, secrets, identity, cancel, no free text, exit, redaction and where a child runs. This appendix holds only
what is dlt's own. `sync.command` set on Windows refuses startup; one child runs at a time per Publisher process.

| Request field | Meaning |
|---|---|
| `runId`, `asOf`, `protocol` | the host's run id; its clock at run start, after which no interval ends; the dlt contract's version |
| `sources.dir`, `source`, `settings`, `secrets` | the per-run copy of `sync.sourcesDir` (no symlinks, at most 50 MiB), inside which `source` resolves, or a `builtin:`; its parameters; each secret named by its `DLT_SECRET_<n>` variable, never by value |
| `staging` | `{dir, maxBytes}`, one per (run, sync), `maxBytes` from `sync.stagingMaxBytes` (default 20 GiB) |
| `streams[]` | each stream's name, the type's top-level fields, its `boundary` (the table's `max(cursor)`, or null) and its cursor's type |
| `network` | `public` under `role: build`, else `any` |

| Event `type` (names pending, [Decision 3](external-pipelines.md#7-open-decisions)) | Fields | Meaning |
|---|---|---|
| `started` | `protocol` | the version check: another version is `ingest-child-unavailable` |
| `planned` | `stream`, `mode`, `cursor`, `key`, `ranges[{range, from, to}]`, `sourceAccount?` | the stream's plan, a pure function of the request |
| `range_complete` | `stream`, `range`, `from`, `to`, `objects[{path, rows, bytes}]` | the range is staged as Parquet |
| `stream_failed` | `stream`, `range`, `code` | the stream ends: `credential-rejected`, `source-error`, `stream-unknown`, `stream-too-large`, `staging-full`, `type-mismatch`, each mapped to its `ingest-*` code, an unknown one to `ingest-source-error`. The child's codes are a new family under [annotation rules §2](annotation-rules.md#2-casing), so kebab-case |
| `finished` | `outcome`, and `code` when the run can't go on | a cancel ends `{"type":"finished","outcome":"cancelled"}`; a child that exits without it is `ingest-child-lost` |

**Rules.**
- Stateless and pure: nothing is held between runs, and a rerun of one request plans the same ranges.
- A stream's ranges run in order, and its first failure ends it. A plan of more than one range must be keyed, or the
  host refuses it, `ingest-plan-rejected`. Every row in a range has `from <= cursor < to`, or a NULL cursor.
- **Types.** The child stages a value only when it converts to the declared type without loss, and otherwise fails the
  stream `type-mismatch`.
- **The child's environment** is an allowlist in every role, plus the variables holding its own sync's secrets.
- **No message.** A dlt code carries no text; the host writes a fixed string per code.
- **What a killed child leaves** (Decision 2 there): nothing past the last commit; the host removes `staging.dir`.
- **Write confinement** (Decision 4 there): the child holds no lake credential and writes only its `staging.dir`; the
  host checks and commits.
- **The network guard.** Under `public` the child connects only to a public address, every IPv6 form that carries an
  IPv4 address judged by that address, resolved once and re-checked on each redirect. Under either network it refuses
  link-local and cloud metadata addresses. It covers Python sockets, not a native driver's own.
- When the child runs under its own user, the host copies each completed object into a directory that user cannot
  write, removes the original, and both the type check and the commit read only the copy: a copy, not a move, since
  the child can keep a writable descriptor. The copy counts against `sync.stagingMaxBytes`, so the peak is the budget
  plus one object in flight. A standalone child run as Publisher's own user is confined by nothing
  ([external pipelines §2](external-pipelines.md#2-the-child-contract), Identity), so the copy is no guarantee there.
  An object outside `staging.dir` fails its range, `ingest-path-outside-staging`.

## Appendix G. Failure edges

| Edge | Code | `retryable` |
|---|---|---|
| a refused credential | `ingest-credential-rejected` | false |
| an unknown stream; a stream too large to stage | `ingest-stream-unknown`; `ingest-stream-too-large` | false |
| a range breaks the type, or a load's `LOAD_COLUMN_MISMATCH` names `type_change`, `missing_key`, `missing_cursor`, `cursor_type`, `not_null`, `missing_column`, or (defensively, since the load catches them first) `reserved_name`, `case_collision` or `no_columns` | `ingest-type-mismatch` | false |
| a load outgrows the session's memory or spill cap (`LOAD_TOO_LARGE`) | `ingest-stream-too-large` | false |
| a load's files are lost from storage (`LOAD_FILES_LOST`) | `ingest-files-lost`. The operator exports the table from `lastGoodSnapshotId` and rebuilds it, or, with none, deletes the table and reloads: the one case where a dlt table is dropped | false |
| a staged value doesn't fit its column (`OBJECT_UNREADABLE`) | `ingest-type-mismatch` | false |
| a staged object is missing or malformed (`OBJECT_UNREADABLE`), the host's own staging fault | `ingest-staging-unreadable`; a rerun re-stages | true |
| a NULL key (a load's `null_key`) | `ingest-merge-key-null` | false |
| a replace past `maxDeletedRows` (`LOAD_DELETE_LIMIT_EXCEEDED`) | `ingest-row-drop-guard`, with the counts | false |
| another `sourceAccount` than the newest tag's | `ingest-source-account-changed` | false |
| a multi-range plan with no key; sources over 50 MiB; a staged path outside staging | `ingest-plan-rejected`; `ingest-sources-too-large`; `ingest-path-outside-staging` | false |
| the sync missing at run start | `ingest-sync-unknown` | false |
| the run's version is not the package's latest | `ingest-version-not-latest` | false |
| `sync.sourcesDir` unset, or no such source file in it | `ingest-source-unavailable` | false |
| another package holds the sync, found under the sync's lock, or a load refuses `TABLE_OWNED_ELSEWHERE` | `pipeline-not-built`, the code its package's next load refuses the source alone under; its queries then refuse | false |
| a load refuses `SCHEMA_IS_DESTINATION` | `ingest-landing-rejected` | false |
| the sync's record could not be read | `ingest-sync-unreadable` | true |
| staging past `sync.stagingMaxBytes` | `ingest-staging-full` | false when the stream's own bytes overflowed, else true |
| the command missing or speaking another protocol; the child exits without `finished` | `ingest-child-unavailable`; `ingest-child-lost` | true |
| a line that is not a known event | `pipeline-protocol-error` | true |
| an API error | `ingest-source-error` | true |
| another write changed the table (`LOAD_CONFLICT`) | `ingest-build-conflict` | true |
| another write holds the table's or the sync's lock, or the load slot (`LOAD_BUSY`) | `ingest-table-busy` | true |
| a cancel | the run settles cancelled and commits nothing | n/a |

## Appendix H. The worked example and its test

One sync, `shop`, one ingest, a named query, a chained extract and a test. Probed on Malloy 0.0.442 with an in-memory
DuckDB connection `lake` holding the fixture, in the `table()` form over the same rows the `virtual()` example
declares: `revenue` is 42.5, and `lake.table('shop.orders')::OrdersT` passes with `created_at :: timestamptz` and fails
with `timestamp`.

```malloy
// shop.malloy
##! experimental.virtual_source
type: OrdersT is { id :: string, amount_cents :: number, created_at :: timestamptz, updated_at :: timestamptz }

#(pipeline) dlt="shop.orders" freshness.window="1h"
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

**The builder's test** builds from a fake child that stages the fixture as ranges, then the chained extract, and
asserts that `revenue` is 42.5 and `daily_revenue` has two rows. It also asserts: the environment layer creates the schema
and the first build the table; a merge resumes at `max(cursor)` after a snapshot expiry; a replace past `maxDeletedRows` is refused and
a run with `maxDroppedRows` commits it; a prefix commit carries `dlt.retryable`; a second package's declaration is refused
alone, `pipeline-not-built`, and its queries refuse; a cancel commits nothing; an admin load is refused `LOAD_BUSY` while a build holds the lock; `load-table-unbuilt` before
the first build and `load-table-expired` two hours after it.

## Appendix I. Test tiers

| Tier | Owns |
|---|---|
| Skill | the driver's reads, the cap rule, both timestamp forms, a replace's count from `count(*)`, and run-expire-run against a real Publisher |
| Unit | range and boundary rules; the type-to-hint map; the child's type rule; the code table and its `retryable` |
| Contract | the child's protocol, run against the command from outside; the pipeline plan entry and status row in v0 and v1 |
| Load | each Appendix C finding; binding and pinning; a stored reader's refusal |
| Integration (Postgres 16) | Appendix H; adoption of a skill-made table; a fresh setup where the environment layer creates the schema and a pinned read succeeds with no restart; a second package reading the marked table by path, unpinned, with no read-scope refusal; the race: two packages declare two streams of one fresh sync, and exactly one first build commits; the retention test: two versions bound to two generations stay readable after cleanup, an explicit expiry of a snapshot another replica bound turns that version `awaiting_build` there, never "No snapshot found"; Publisher skips a listed snapshot its own server stored or bound; and a commit that lands after the host computed its expiry list survives it; a cutoff newer than every pipeline snapshot expires none of them but expires a keyed admin table's untagged ones; standalone, after three builds and a rebind to the newest, the two unbound older snapshots expire and a still-bound one stays readable |
| Image | the relay and the supervisor across a real socket |

## Appendix J. Pins and sources

| Document | Where | Pin |
|---|---|---|
| Inputs, extracts, external pipelines, binding unification, build runner, materialization architecture, freshness, testing design, materialization, dbt | this repo's `docs/`, linked by section | main |
| The APIs, the skill, the server | `api-doc.yaml`, `api-doc.v1.yaml`, `admin-api-doc.yaml`, `skills/dlt-sync/`, `packages/server/` | `f70cf2431` |
| Malloy | 0.0.442 | 0.0.442 |

Short paths, under `packages/server/src/service/`: `mergeIntoTable` in `materialization/run/storage_table_load.ts`;
the admin table lock and `SCHEMA_IS_DESTINATION` in `catalog_admin.ts`; `finiteMaxSql` and `markCap` in
`materialization/domain/watermark.ts`; `taggedSnapshots` in `materialization/domain/extract_snapshots.ts`, read by
cleanup in `materialization/run/storage_admin.ts`. The snapshot-expiry probe ran DuckDB 1.5.5 with the DuckLake
extension. dlt: [cursor incremental](https://dlthub.com/docs/general-usage/incremental/cursor),
[merge loading](https://dlthub.com/docs/general-usage/merge-loading).

## Appendix K. Known divergences

Ingest-only behavior, each with its reason.

| Divergence | Why |
|---|---|
| The sync lock | DuckLake detects conflicts per table, and a sync has one owner, so first builds of two streams must serialize |
| The source-account check | It detects a credential switched to another account, which would merge two accounts' rows into one table |
| The run's `maxDroppedRows` override | An operator's intended shrink, past the default row-drop allowance |
| Adopting an unmarked or orphaned table | A skill-made table, or one whose package left, becomes the declaring package's with no copy |
| One load per stream per run | The commit is the load primitive, so a stream's checked ranges commit together, in cursor order |
| The base read from the lake | A table that cannot be rebuilt has only one base, so the instruction states intent (E2) |
| No partial range, and a partially committed entry with `dlt.retryable` | A prefix commit is progress, not a failure, yet a scheduler must still see a stop signal |
| No reseed on a NULL key, where an extract reseeds | The table may hold the only copy of rows the source has dropped |
| Compound merge keys, where an extract takes one | A dlt resource's key may be compound, and the load primitive takes a key list |
| Keeping the newest entry when a run builds nothing | A failed pull leaves the table as it was, so its last commit keeps serving within its bound |
| The scheduler fires a pipeline only with a window | The window is the cadence (freshness Decision 3); with none, a pipeline builds on demand |
| No reuse, and the replaced-table collector's skip | A dlt table holds data that cannot be rebuilt, so it is never reused or dropped as replaced |
| Cutoff paths spare tagged snapshots | A pipeline snapshot may be the only copy of a bound generation; it leaves only through an explicit list |
| The host as hand-off authority | A build runner holds only its own version, so it cannot see which package owns a sync |

## Names pending: Kyle

`syncs`; the `sync.*` settings; `role` and its values; `maxDroppedRows`; `SYNC_IN_USE`; the `-dlt` image;
`DLT_SECRET_<n>`; `publisherPipeline` and the snapshot tag; the `dlt` block's fields; every new `pipeline-*` code
(`pipeline-landing-invalid`, `pipeline-type-invalid`, `pipeline-sync-invalid`) and every `ingest-*` code; and the child's
kebab-case codes.

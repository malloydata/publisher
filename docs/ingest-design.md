<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Ingest: dlt streams into one table each

> **Status: partly shipped.** The `dlt-sync` skill ships (`check`, `run`, `reset`, #2685), with its child protocol
> contract, `docs/dlt-child-protocol.yaml`. D2's admin fixes (#2459, 0.25.0) and D1's `role` setting (#2583, 0.26.3)
> ship. The environment's `syncs` field ships in 0.27.3 (#2687): its record, its write rules and its schema.
> Publisher's side of the hosted child ships as well: the `sync.command`, `sync.workDir` and `sync.stagingMaxBytes`
> settings, the child's transport and relay, and the `-dlt` image that carries it. Nothing builds a stream through the
> child yet: dlt ingest itself, the `#(pipeline) dlt=` declaration and its build, is planned for 0.28.0 and is proposed
> here. Routes, fields and codes of the proposed part are sketches until they are built, and a name in
> [Names](#names) is unconfirmed. This page owns what an ingest adds: the `#(pipeline) dlt=` declaration, a stream's
> table and its commit, progress, the stop signal, the `syncs` field, what is dlt's own in the child, and the `dlt-sync`
> skill as dlt's external-run path. It cites, and does not restate,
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

**Cost.** One delivery PR (`feat(server)!`): the route goes from reserved to read, and v0's `sql` leaves `required`.
The server pieces it needs are listed once, in D1. Accepted costs: reclaim is snapshot expiry, never a dropped table;
a table's columns are the union of what its readers declare.

**Decided:** Appendix A's rows, but D12's kind-neutral stop, D13, D19 and D17's `syncs[].package`, which are proposed. **For the maintainers' review:** §10.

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
package-provider step, new code (D19): it counts as answered elsewhere, as an extract target does, so publish never needs the table,
and it reports `load-table-unbuilt` until the first build; the column check at the bound snapshot replaces the head
check it skips. A `table()` root under the note is `pipeline-invalid`.
The root's connection is the landing: a `managed` DuckLake connection that
lists `<sync>` in `readableSchemas`, with a storage destination over the same catalog, whose credentials the build
writes with ([connections](connections.md#a-managed-connection-writes-with-its-destinations-credentials)). Otherwise
the load fails, `pipeline-landing-invalid`, naming what is missing. The note sits on the source, never the `type:` (D4).

**Keys:** `dlt=`, the one tool key ([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)),
`freshness.window=`, resolved as an extract's, and `freshness.max=`, from the note; with no max, the bound is twice the
window ([freshness](freshness.md#5-open-decisions), Decision 12). Every other key fails the load,
`pipeline-unknown-key`: mode, key, cursor, lag and floor are the dlt resource's hints. A pipeline's fallback resolves
to `refuse`, fixed, as an extract's and a dbt output's do ([freshness](freshness.md#5-open-decisions), Decisions 6
and 13): a pipeline output is never live. So `neverLive` derives from it, and `freshness.fallback` on the note is an unknown key.

**The type is the declared contract and the field list.** Its columns become dlt's column hints under
`data_type: "freeze"`, so a value that doesn't fit fails its range rather than landing in a variant column
([inputs §9](inputs.md#9-decided-and-open), item 2). Only declared fields are pulled. Ids that may exceed 2^53 and
exact money are declared `string` (item 5).

## 3. The stream's table

**One stable table per stream, in the sync's schema.** The environment layer owns `<sync>`: when an environment's
`syncs` names a sync, it creates the schema before connections attach, on every replica, and reopens the connections
when a push changes `syncs` ([what the storage credential reaches](ducklake.md#what-the-storage-credential-reaches));
behind a host, the host creates it first. The builder only writes tables, and marks each right after its commit, as
main marks a build's tables ([whose table it is](materialization.md#whose-table-it-is)); the mark stays main's write
guard, and admin writes into a configured sync's schema, a compaction aside, are refused as a destination's are (`SCHEMA_IS_DESTINATION`).
It adopts an unmarked `<sync>.<stream>` that holds the declared type, such as one the skill made (Appendix D).

**A generation is the builder's counter.** The commit's load record gains a `pipeline` member, `{generation, run}`;
the builder adds 1 to the newest record's generation, or starts at 1, and the instruction never carries it (E2). The
manifest entry reports it as `generation`, with the commit's snapshot as a top-level `snapshot` (Appendix D). Readers
are pinned to that snapshot, `<sync>.<stream> AT (VERSION => n)`, by the per-statement rename an extract's readers
use, until binding unification's P2 relation map takes the pin over ([binding
unification](binding-unification-design.md)). It is distinct from the binding push's `generation` (reported as
`appliedGeneration`) ([the binding record](inputs.md#the-binding-record)).

**Binding is inputs'.** The package's own provider resolves the `virtual()` handle to the table `<sync>.<stream>`,
with binding reason `provider`, which is new code, since main binds runtime-only (`binding_record.ts`); inputs' column
check runs at the bound snapshot, and a new generation is no rebind ([inputs §3](inputs.md#3-resolution-and-binding)).
The binding record's relation is the bound snapshot, derived from the bound manifest; a host's push sends no `target`
for it ([the binding record](inputs.md#the-binding-record)).

**The sync names its owning package** (proposed, D17). A required `syncs[].package`, in config standalone or pushed
with the environment behind a host, is the one fact every replica's load, the plan, the build runner and the builder
read. A declaration by any other package is refused alone at load, `pipeline-owned-elsewhere`: the package loads, and
its queries answer `409 SOURCE_REFUSED` (its `finding.code` names why), since a pipeline has no live origin. Moving a
sync is an edit to `syncs[].package`, which main's plan refresh re-judges in every loaded package; the take-over,
another environment's mark and the in-flight run are in Appendix D. A plain `lake.table('<sync>.<stream>')::T` with no
note reads the table by path: in the owning package it shares the declaration's handle, refused flag ([inputs
§9](inputs.md#9-decided-and-open), item 25) and binding, so it is pinned too; elsewhere it reads the head, unpinned.

## 4. Building a stream

**One builder node per (run, sync) in the run walk:** one more builder, with no pass of its own
([materialization architecture](materialization-architecture.md#run)). A chained table in the same run orders after
it.

**The base comes from the lake.** Before the pull the builder reads `max(cursor)`, finite and capped by the run's
clock, and the exact `count(*)` from the table at head, with the watermark rules an incremental extract uses
(`finiteMaxSql`, `markCap`), and the previous generation from the newest `pipeline` load record. A missing table means a first build.
The instruction states intent only (`reseed`, `maxDroppedRows`), and the manifest reports the generation (E2).

**The commit is the load primitive.** One `mergeIntoTable` per stream per run, under the admin table lock, so a build
and an admin load of one table never interleave, writing a `pipeline` member into its load record with the build as
author. A `cursor` stream merges by key with its cursor, over every checked range in order; a `none` stream replaces.
The row allowance is `max(100, floor(rows before / 5))`, or the run's `maxDroppedRows`. A keyed replace passes it as
the load's own `maxDeletedRows`, which counts keys that leave and an edit as replaced; a keyless replace takes the
builder's net-shrink check, rows before less rows staged, and then sends the whole table as its limit, since an absent
limit is 0 and Publisher counts an edited row of a keyless table as one deleted and one inserted (Appendix K). A pull
that stages no rows follows the same allowance: a merge loads nothing, and a replace over the allowance is refused,
while one within it empties the table, by a load of one object of no rows typed as the table, so a source that now returns
nothing leaves nothing. An empty replace of an empty table loads nothing. A reseed is a
guarded replace from a full pull, and a pipeline reseeds only when `sourceNames` or its own instruction names it.

**Never a partial range.** The first failed range ends its stream; a merge commits the checked ranges before it, and a
replace commits whole or not at all. A cancel commits nothing further. Every load refusal maps to a code (Appendix G).
The manifest entry's `dataAsOf` reports the data's as-of as a build fact: `asOf`, the run's start, when the entry
fully committed, even when a sibling stream failed ([freshness](freshness.md#5-open-decisions), Decision 10), and its
last committed range's end when partial. Both modes stamp from it, since an instructed run stamps no freshness of its
own ([build runner §2](build-runner.md#2-decided-what-existing-docs-say-about-an-instructed-build)). A run that pulls
nothing new commits nothing, as main's no-op load does (`LoadNoOp`), and its entry carries the previous generation and
snapshot with this run's `dataAsOf`, main's "start of the run that built or last refreshed the table"; a manifest
naming the same snapshot is no rebind, only a new `dataAsOf`.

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
  H-->>H: manifest entry: generation, snapshot, dataAsOf
```
*Picture 2. A crash or cancel before the load changes nothing that serves; the next run reads the table again.*

## 5. Stopping, cadence, serving, retention

- **The stop signal is `retryable: false`** (G2), kind-neutral: on any failure, or as `dlt.retryable` beside
  `dlt.failureCode` on a partially committed entry. Main's scheduler has no such stop, so it is a
  materialization-architecture proposal (§10). The scheduler keys it (environment, package, source) and omits a
  stopped source from its runs through `sourceNames`; where it lives and what clears it is in D12. Every code a retry
  cannot fix is `retryable: false` (Appendix G).
- **Cadence** follows freshness's modes like any table: in windows mode a pipeline builds past its window, in schedule
  mode on every fire, and with neither it builds once, then on demand ([freshness
  §3.3](freshness.md#33-triggers-windows-or-a-schedule-never-both)). Behind a host, the host triggers runs.
- **Serving.** A reader serves its bound snapshot until `dataAsOf + freshness.max`, then answers `409 SOURCE_REFUSED`
  with `load-table-expired`; before the first build, `load-table-unbuilt`. Stored readers are refused, as an extract's
  are ([extracts](extracts.md#stored-tables-over-an-extract)).
- **New data arrived.** An ingest is a plan entry of its package's run, so that run emits one batch at its end ([inputs
  §6](inputs.md#6-drift-and-recovery)).
- **Retention, three rules.** Pipeline snapshots leave only through an explicit expiry list: the host's, naming the ones
  no bound version reads, through an extension of the admin snapshot delete; or, standalone, Publisher's own, on its
  cleanup trigger. Every cutoff path (the catalog file cleanup, the snapshot delete's `olderThan`) spares them
  whatever the cutoff; intermediate snapshots without a `pipeline` record may still expire, which is safe because DuckLake keeps every
  file a remaining snapshot references. A table's newest pipeline snapshot never expires. The `pipeline` record alone protects nothing in DuckLake:
  `ducklake_expire_snapshots` removes such a snapshot.
- **No reclaim drops a pipeline table,** unlike an extract generation (`table_ledger.ts`); only its snapshots no bound version reads expire. Deleting the owning package or its last version leaves
  the table and its mark, for a package the sync then names (Appendix D).

```mermaid
flowchart LR
  S1["s1: first build creates the table"] -->|"merge"| S2["s2: bound"]
  S2 -->|"merge, ranges 1-4 of 8"| S3["s3: prefix, retryable"]
  S3 -.->|"reseed: a replace past the row allowance, refused"| X["no commit"]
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
`Idempotency-Key`, with no server change, so it cannot make the table's count and its load one step: the skill holds a lock per sync on its own machine, so one `run` of a sync at a time, and a writer outside it can still load a table between the count and the load. `run` checks once that its serving connection reads the catalog it writes. The skill writes only while the
environment has no sync of that name: configuring the sync hands the table to the builder, and admin writes are then
refused. `run` is the permanent external-run path for a source you own; a configured sync takes over only a built-in
or an operator-installed source. So the guard, the row cap and the progress rules live in two places by design, the
builder's and the skill's. The skill's side is the one that moves: the replace guard, the allowance and the net-shrink check, goes into the admin load, which evaluates it in the load's own transaction, so a replace is guarded where the rows are counted, a concurrent writer cannot slip between the count and the load, and the two paths share one implementation; until then `dlt_publisher_live_test.py` runs the skill's lifecycle, the emptied replace included, against each build. A sync's `settings`, through the RunInput, are the one non-secret configuration of a configured sync: a source's own `.dlt/` is never read in child mode, though `check` and `run` read it. A package reads the skill's table as `lake.table('<sync>.<stream>')::T` (the skill's `run` builds the table before the model is published, which that read needs); adopting it is a one-word edit,
`table` to `virtual`, plus the note.

## 7. Execution and security

**Publisher runs `sync.command` as a [pipeline child](external-pipelines.md#2-the-child-contract) per (run, sync);**
unset, ingests fail `ingest-child-not-configured`. Every `sync.*` setting is an environment variable or a
flag only, never config, REST or a push. Behind a host, a build runner is that Publisher, started with `role: build`
(`serve | build | admin`), the server-pieces PR's setting, shipped in 0.26.3 (#2583; D1).

- **Whose code runs:** never a package's. A sync's `source` is `builtin:<name>`, a source the `-dlt` image provides
  (one it ships, or one an installed package registers); any other form is refused when the sync is written, and a name the image lacks fails the run `ingest-source-unavailable`, never the write.
- **Credentials:** the sync's write-only `secrets`, which reach the child as `DLT_SECRET_<n>` variables, named in
  the request.
- **Behind a host,** the child's isolation is the build runner's
  ([build runner Decision 4](build-runner.md#9-open-decisions)). The hosted realization, a relay and a supervisor,
  is built ([external pipelines §5](external-pipelines.md#5-where-a-child-runs)) and no run uses it yet; they are dlt's hosted child,
  and dbt's hosted child gets its own decision.

## 8. API and status

| Surface | Does |
|---|---|
| `syncs` | an environment field, in config and the environment push: `name`, `package`, `source`, `settings`, write-only `secrets`, held in the `secrets` table through the sync's `secret_ref` (connections and destinations also write a copy there but still read `config`), `withheldFields` included ([connections](connections.md#credentials-in-api-responses)); since write access to a sync is as good as read access to its secrets, a deployment gates both alike. No routes of its own; its write refusals are in Appendix D. Removing a sync is accepted, and a declaration of it then fails the next install, reload or publish, `pipeline-sync-invalid`, as a missing connection's does; a package already loaded keeps serving, and its plan re-derivation refuses that source alone, `pipeline-sync-missing`. Its secrets are deleted; its schema, tables and their snapshots stay, and the tables are the operator's to drop: a cutoff spares a pipeline snapshot while its table exists, and dropping the table ends that |
| `POST …/packages/{p}/materializations` | the run route's `reseed`, which a pipeline takes only when `sourceNames` or its instruction names it, since a full re-pull could quietly drop history; and a new `sources` field, `{<key>: {maxDroppedRows}}`, which never selects |
| `GET /api/v0/status` | the ingest's `extracts[]` row (Appendix D) |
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

1. **A2: one stable table per stream** (decided, [materialization architecture](materialization-architecture.md#open-decisions)
   Decision 2). A generation is a snapshot of that table, written through the load primitive;
   [binding unification](binding-unification-design.md) K-E leaves the physical write to each mechanism.
2. **E2: the base from the lake.** For a table that cannot be rebuilt, the instruction states intent and Publisher
   reads the base, as `auto` mode does for an extract.
3. **Partial success, for both runner kinds (dlt and dbt).** Is "some of it landed" a failure, as a dbt microbatch's is
   ([dbt §4](dbt.md#4-plan-run-and-manifest)), or an entry with a code, as a dlt prefix commit is here; and is
   `retryable: false` the one stop signal for both?
4. **v0 additions.** Appendix D's v0 fields are ordinary 0.x additions before v1 publishes; after it, only
   `GET /status` keeps growing ([publisher-v1](publisher-v1.md), A18). `sql` leaving `required` is the one
   non-additive change.
5. **`mechanism: extract` and `StoredKind`.** A pipeline entry takes the generational, never-live value, whose
   description widens to "exactly one build spec: `extract` or the runner's (`dlt`) block", and `StoredKind` gains
   `pipeline`. Rename the mechanism `generational` before v1 ships?
6. **Read scope.** [Extracts](extracts.md#what-model-text-reads-in-a-destinations-schema) words the rule as a
   package's own extracts; the check admits what the package's binding names, at its snapshot. Word the rule that way,
   so a pinned pipeline read needs no exception?
7. **D13, D19 and `syncs[].package`.** Publisher starting the child by `sync.command`; the change to main's inputs
   check so a `virtual()` pipeline handle takes the package-provider step; and the sync record naming its owner, which [inputs](inputs.md#ownership)' ownership line carries as proposed on this branch, are open for the maintainers.

**Decided on the shared pages** (2026-12-17), as proposed: [materialization architecture](materialization-architecture.md#open-decisions)
Decision 2 (an ingest is a plan entry of its own package's run, in the one pipeline origin kind with `runner: dlt`,
built by the run walk with no pass of its own), and [build runner](build-runner.md#9-open-decisions) Decisions 2 (the
host reads the manifest and run status from the runner's run API) and 3 (the runner emits the one batch at the end of
its run).

**Proposals on the shared pages,** each under its decision there: Divergence 8 (no reclaim drops a pipeline table) and a kind-neutral stop on `retryable: false`; [inputs](inputs.md#ownership)' owner named by the sync record; the manifest entry's top-level `snapshot`, which changes
an extract's entries too, with `extract.snapshot` as the alias; [materialization](materialization.md#fails-the-load-or-refused-alone)'s "fails the load, or refused alone" table listing `pipeline-owned-elsewhere`, a suffix-less code that refuses alone, once it ships; [build runner](build-runner.md#9-open-decisions) Decisions 4 to 6; and [external pipelines
§5](external-pipelines.md#5-where-a-child-runs)'s hosted realization. dlt's answers to [external
pipelines](external-pipelines.md#7-open-decisions) Decisions 2 and 4 are in Appendix F.

## Appendix A. Decisions

| # | Decision | Chosen, and why |
|---|---|---|
| D1 | What lands | One delivery PR, built as four commits matching §9's stages, each with its own proof. Its stages carry the server pieces: `mergeIntoTable` writes a `pipeline` member into its load record, with the build as author (main writes every load as `publisher-admin`), and cleanup's tagged set spares it; reclaim spares a pipeline table, and the package drop route refuses one while a sync names it; and the snapshot delete takes an explicit list. The separate server-pieces PR, #2583, carried only the `role` setting, and shipped in 0.26.3 |
| D2 | Admin fixes | N0 and N1, shipped in 0.25.0 (#2459; [upgrading to 0.25](upgrading-to-0.25.md#the-admin-listener)) |
| D4 | Where the note sits | On the source, never the `type:`: a type names no producer ([inputs §1](inputs.md#1-the-rule-and-its-terms)) |
| D6 | The table | §3: one stable `<sync>.<stream>` per stream; a generation is the builder's counter in its commit's load record, pinned by the top-level `snapshot`; reclaim is snapshot expiry, never a dropped table |
| D7 | Contract fields | The pipeline origin kind with `runner: dlt`, its fields under `dlt`, `generation` and `snapshot` top-level on the manifest, no `sql`; its fallback resolves to `refuse`, fixed, as an extract's does (freshness Decision 6), so `neverLive` derives from it ([materialization architecture](materialization-architecture.md#removed), Divergence 2) |
| D8 | The commit rule | §4: one load per stream per run; never a partial range; nothing further on cancel |
| D9 | The row-drop guard | One allowance, `max(100, floor(rows before / 5))`, overridden per run by `maxDroppedRows`: a keyed replace passes it as the load's `maxDeletedRows`; a keyless one takes the builder's net-shrink check and sends the whole table as its limit; an empty pull over the allowance is refused, and within it empties the table |
| D10 | Reader pinning | The per-statement rename to `AT (VERSION => n)`, until binding unification's P2 |
| D11 | Runs and records | A plan entry of its package's run; a host records the manifest entry, with no second write path |
| D12 | Stop and cadence | §5: `retryable: false` stops a scheduler, kind-neutral (proposed). Standalone the stop lives in the scheduler's memory, keyed (environment, package, source), never the handle, and clears on a push or config change to `syncs` or its secrets, a new package version, or a run naming the source; a restart forgets it, at the cost of one more failing attempt. A host derives it the same way, from the manifests it receives. The scheduler's run omits a stopped source through `sourceNames`, in a schedule-mode fire and in a window run another table started. Cadence follows freshness's modes like any table |
| D13 | Execution (proposed) | Publisher starts the child by `sync.command`, as an external-pipelines child; whether it runs only in a build runner is [build runner](build-runner.md#9-open-decisions) Decision 4 |
| D15 | Where a sync lives | A field of its environment, pushed with it, naming its owning package; no routes, no revision on the wire and no tag. A connection's `configEtag` only lets a host see a credential converge behind `withheldFields`; a sync has no such gap, since its serving push carries no secrets and a runner gets its secrets fresh for each one-run Job. If a later design gives runners a lifetime beyond one run, or puts secrets on the serving push, the connection-style tag comes back as an additive field the host stamps |
| D17 | One owning package per sync (proposed) | `syncs[].package` names it, read by every replica's load, the plan, the build runner and the builder (§3); any other package's declaration is refused alone, `pipeline-owned-elsewhere`; the owner's builder takes over a same-environment mark on its first build, and another environment's mark refuses the entry, `ingest-table-owned-elsewhere`; a move re-judges through the plan refresh. It changes inputs' ownership line (§10) |
| D19 | What inputs needs (proposed) | The handle goes through the package-provider step, new code since main binds runtime-only (`binding_record.ts`), as an extract target does: it counts as answered elsewhere, reports `load-table-unbuilt` until the first build, then gets inputs' column check at the bound snapshot; its binding reason is `provider`, and it is pinned through the existing extract-bound rename. Main's inputs check, which resolves a `virtual()` handle at head and reports a missing table as `load-table-missing`, changes to take that step |

## Appendix B. The skill's `run` driver

`uv run dlt_sync.py run <file.py>:<source>`. This delivery adds `--api`, `--environment` and `--connection` to main's
`--admin` and `--catalog`. Main reads `cursorMax` and the exact `rowCount` from the newest load record; that record
is the commit's `extra_info`, so it leaves with its snapshot, and this read replaces it.

- **Progress, one read per stream:** `SELECT max(c) FILTER (WHERE isfinite(c) AND c <= <cap>), count(*) FROM
  <sync>.<stream>` through the serving `sqlQuery` route, with the builder's cap rule. Not the admin table read's
  `rowCount`, which is an estimate after a delete, and not a load's `cursorMax`, which covers only the rows that load
  kept. `sqlQuery` answered a timestamp as text, not ISO, on 0.25.2, and a load answers ISO; the driver reads both.
- **Commit:** one `POST …/tables/{stream}/loads` per range, oldest first: a merge by key with its cursor, or one replace under the builder's split, a keyed replace's `maxDeletedRows` from the same allowance, a keyless one checked by net shrink first and then sent with the whole table as its limit, an empty extract over the allowance refused and within it a load of one object of no rows (§4). The key is `Idempotency-Key: <run>:<stream>:r<i>`,
  resent once on a 5xx or a lost reply.
- **State:** none of its own, apart from a lock file per sync in the sync's staging directory, taken without waiting for the whole run: a second `run` of the sync is refused at once. The server's table lock (`LOAD_BUSY`) orders only loads that overlap. A failed range ends its stream;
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
`-unparseable` fail the load, and `pipeline-owned-elsewhere`, with no §4 suffix, refuses the source alone, `refusedSources` reason `owned_elsewhere`. An
ingest's own build or run code is `ingest-*` and never takes a §4 load suffix; `pipeline-protocol-error` is the shared
child contract's. So a missing sync is `pipeline-sync-invalid` at load and `ingest-sync-unknown` at run start.

| Rule | Detail |
|---|---|
| Tool key | exactly one: no `dlt=`, or `dbt=` too, is `pipeline-invalid` ([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)); so is a `dlt=` that is not `<sync>.<stream>`, names a stream outside `^[a-z_][a-z0-9_]{0,62}$`, or differs from the root's handle |
| Root | `virtual('<sync>.<stream>')::<T>`; a `table()` root, another root, or one with no `::<T>` is `pipeline-invalid` |
| One declaration per handle | a second source of one package declaring the same handle fails the load, `pipeline-invalid` |
| Sync ownership | the sync's `syncs[].package` names the owner ([§3](#3-the-streams-table)); any other package's declaration is refused alone, `pipeline-owned-elsewhere`, with a `refusedSources` record |
| Landing | a `managed` DuckLake connection listing `<sync>` in `readableSchemas`, with a storage destination over the same catalog, and `<sync>` not a storage destination's `destinationSchema`; otherwise `pipeline-landing-invalid`, naming what is missing |
| Keys | `freshness.window=` and `freshness.max=` (§2); one that is not a duration is `pipeline-invalid`; any other key is `pipeline-unknown-key`, `freshness.fallback` included, since its value is fixed at `refuse`, and `refresh.cron`: one package schedule, no cron per table, and the `refresh.*` keys not adopted ([freshness](freshness.md#5-open-decisions), Decisions 9 and 11) |
| The sync | a sync the environment lacks is `pipeline-sync-invalid`; a sync's name is `^[a-z][a-z0-9_]{0,62}$`, not a schema name the catalog reserves, and checked when the sync is written |
| Declared columns | from the compiled type, through the load primitive's reserved-name and case-collision rules: a reserved or non-identifier name, a case collision, more than 300 fields, or, where the source's catalog is known at load, a type without the stream's key or cursor, is `pipeline-type-invalid`; the build's matching edge is defensive only |
| Notebook | `#(pipeline) dlt=` in a `.malloynb` cell, where it is never read, is `pipeline-invalid` |
| Types | [inputs §9](inputs.md#9-decided-and-open), item 2's mapping, with dlt's `timezone` hint false for `timestamp` and true for `timestamptz` |
| Type check | each staged range, against the declared type, before the load: a column never sent, a value that doesn't fit, a NULL key. A failure fails its range, `ingest-type-mismatch` or `ingest-merge-key-null`, and §4's commit rule applies. At load, inputs' check on the bound snapshot, with `detail.contractOrigin: declared` |
| Type changes | an added field is a new column at the next commit; a removed one stays as a column its readers stop seeing; a retype is refused by the load (`ingest-type-mismatch`) until a reseed |
| Flag | a file that writes `type:`, `::` or `.virtual(` needs `##! experimental.virtual_source` |

## Appendix D. Contract fields

Every name below is in [Names](#names).

| Contract | Fields |
|---|---|
| v0 `PersistSourcePlan` | `origin: "pipeline"`, `runner: "dlt"`, `neverLive: true`, `dlt {handle, destination}`; no `extract` block, no `sql` |
| v1 `BuildPlanEntry` | the same, with `kind: "pipeline"` (`StoredKind` gains it), `mechanism: "extract"`, and `dlt.destinationName` |
| Instruction | `dlt {reseed?, maxDroppedRows?}`; no host-chosen generation (E2) |
| Manifest entry | top-level `generation`, the builder's counter; top-level `snapshot`, the pin; `dataAsOf` (§4); `physicalTableName` = `<sync>.<stream>`; on a partially committed entry, `dlt {failureCode, retryable}` |
| v0 `/api/v0/status` `extracts[]` | `target`, `modelPath`, `address` (the handle) and `state`, required; `physicalTableName` and `generation` while bound; `manifestGeneration`; `runner`; no `dlt` block until a reader needs one |
| v1 `serveVerdicts` row | the row every table has, with `extract`, the generational binding state (`state`, `generation`, `manifestGeneration`); no `dlt` block until a v1 reader needs one |

`extract` means the `#(extract)` build spec on a plan entry, an instruction and a manifest entry, which a pipeline
entry lacks; on a status row it is the generational binding state, which it carries. v0 requires `sql` today, so `sql`
leaves `required`, which changes v0 clients' generated code. A dlt row is never a reuse candidate, and a host's
collector of replaced tables skips `runner: "dlt"` rows: no reclaim drops a dlt table (§5).

**The table and its mark.** A lost concurrent `CREATE SCHEMA IF NOT EXISTS` counts as success, and Publisher never
alters an existing schema; a host creates the schema with its own owner. A crash between a commit and its mark leaves
an unmarked table, which only the named owner's builder adopts; nothing else writes in that gap. On its first build
the owner's builder takes over a mark of the same environment on the sync's tables, re-marking the same way; another
environment's mark is never taken and refuses the entry, `ingest-table-owned-elsewhere`, since two environments can
attach one catalog.

**Ownership and a move.** A push may name a package the environment does not have yet: every declaration is refused
until it exists, so a move can name B before B is published. A refused declaration has a `refusedSources` record,
reason `owned_elsewhere`. The `syncs` change that reopens the landing connections also feeds main's plan refresh (`refreshBuildPlans`; readers wait on `BUILD_PLAN_REFRESHING`). A refresh re-runs the
whole package load with `computeBuildPlan` (`package.ts:3849-3880`), so `refusedSources`, and with it
`pipeline-owned-elsewhere`, is derived afresh in both directions, as a connection change's plan refresh lifts a refusal
(`materialization.md:775`); the refresh selects refused sources' connections (`plan_lifecycle.ts:752-768`), and a
refused pipeline source's landing connection goes into the plan's `buildConnectionNames`, so the new owner is selected. and the
builder reads `syncs[].package` under the table lock just before the load, so an old owner's in-flight run commits nothing after the move. The package drop route
(`DELETE …/packages/{p}/connections/{c}/materializedTables/{t}`, `catalog_admin.ts:156`) refuses a pipeline table while
a sync names it; after the sync's removal, the table is the operator's to drop.

**The generation and the snapshot.** The builder reads the previous generation from the newest `pipeline` record and
adds 1; with none (an adopted skill table, or one whose records left after a sync's removal) it starts at 1. Since the counter can restart after a sync's removal, the `snapshot` is the identity; main orders nothing
by generation. `ManifestEntry.generation`'s description widens past "as the build instruction chose it". The top-level `snapshot` is
lifted as `generation` was, with v0's `extract.snapshot` kept as an extract's alias for one release.

**The sync write** (every push and config load) answers 400, quoting no value, for:
- a secret value under 8 characters, holding a NUL, or over 128 KiB less 64 bytes, since Linux caps one environment
  string at 128 KiB, `DLT_SECRET_<n>=` included;
- secrets over 1 MiB in all for one sync, counted on the merged record;
- any `settings` value that is a URL with a query string, userinfo or fragment, a string a redaction pass would mask (any `Bearer …` value and a token-shaped `Basic …`, `Digest …` or `Token …` included),
  a `value`, `header_value` or `val` beside a `name`, `key`, `header`, `header_name` or `param` that contains a secret's name, in any case (or the second of such a pair: a list
  item, a hyphenated name, or a credential's exact name under a `header`/`headers` key), a string of any length under a key that contains a secret's name or anywhere below one (`stripe_api_key`, `dbpassword`, `api_tokens: ["…"]`), or a value under a
  key that is one, since `settings` is returned on a read and `secrets` is not. A number or a flag under a containing key
  (`bypass_cache: true`) is allowed, and so is a string under a key on the short list of harmless compounds
  (`token_type`, `max_tokens`, `bypass_cache`, `bypass_ssl` and the like; `HARMLESS_KEYS` in `sync_service.ts`), an http(s) URL under
  `token_url` or `access_token_url`, and an object hint in a dlt `columns` map keyed by a column name (`password_hash`), though not one named as a secret
  (`password`). A URL that needs a token goes in `secrets`.

`secrets: {}` keeps the stored secrets and `secrets: null` clears them, as connections' rule says.

An environment read names a sync's set secrets in `withheldFields` by reading their values, so a secret under a key
this release cannot read fails the read ([upgrading-to-0.27.md](upgrading-to-0.27.md)). The target, with the encryption
release: the `secrets` table keeps key names readable apart from values, so a read that only names withheld fields
never decrypts. Connections take the same path when they read their credentials from `secrets` rather than `config`.

**The commit's load record** gains `pipeline {generation, run}`; the table's name gives its handle. **The run's status entry** for a stream carries `dlt.previousOwner: "<env>/<pkg>"` only on the build that took the mark.

**One owner per fact:**

| Fact | Owner | Stored in |
|---|---|---|
| streams, type, window, landing | the package | the model |
| source, settings, secret | the sync | the environment's `syncs`; behind a host, the host's record, pushed with it |
| which package owns a sync | the sync record | `syncs[].package` |
| the sync's schema | the environment layer; behind a host, the host | the catalog |
| a stream's key, cursor and mode | the source code | the child's `planned` event |
| rows and progress | the build | the table |
| the generation | the build | the commit's load record |
| which generation serves, `dataAsOf` | standalone, Publisher's run; behind a host, the host | the manifest, part of the run record |
| what each handle is bound to | the runtime | the binding record, its pin derived from the bound manifest ([inputs §3](inputs.md#the-binding-record)) |
| each attempt's outcome and `retryable` | whoever ran it | the run record |
| the stop | the scheduler; behind a host, the host | the scheduler's memory; the host's record |
| the expiry list | Publisher standalone; the host behind a host | computed per cleanup, never stored |

## Appendix E. Progress policies

| Policy | dlt's mode | Each run | For |
|---|---|---|---|
| `cursor` | merge, windowed by `initial_value` and `end_value`; needs a key | from the boundary less the lag | updated-time filters, created-time logs, time-ordered feeds |
| `none` | replace | a full pull in one range, under the net-shrink guard | full refreshes; objects with no updated filter |

**Deriving an interval.**
1. The boundary is the table's `max(cursor)` (§4), none on a first build or a reseed, and never past the run's clock.
2. The interval runs from the boundary less the lag (the incremental's `lag`, days for a `date` cursor, else an hour),
   or from the floor, to `asOf`, half-open: 8 equal ranges when the boundary is over 7 days old or absent, else 1.
3. Bounds are RFC 3339 UTC in whole seconds, or integer unix seconds, by the cursor's type.

A `cursor` stream needs a key, since only the keyed merge absorbs the lag's overlap; one with no key is
`ingest-plan-rejected` before any source call, and a keyless stream uses `none`.

## Appendix F. The dlt child's own part

**What every pipeline child shares is [external pipelines](external-pipelines.md#2-the-child-contract)':** transport,
framing, secrets, identity, cancel, no free text, exit, redaction and where a child runs. This appendix holds only
what is dlt's own, and [`dlt-child-protocol.yaml`](dlt-child-protocol.yaml) is the contract. `sync.command` set on Windows refuses startup.

**One child at a time per Publisher process,** standalone and hosted alike, by one gate in `runChild`
(`child_transport.ts`), whichever run or package asks. A child, the handling of each of its events (a staged object is
claimed into `host/` inside `onEvent`, so no claim outlives the gate) and the emptying of its run's staging all finish
before the next child starts. So no child reaches another sync's staged objects, across runs and packages alike; a run
directory made early is emptied of the child uid's entries at its own start (the supervisor's start wipe covers only the request's own `staging.dir`).
A sync's `settings`, through the RunInput, are its one non-secret configuration; a source's own `.dlt/` is never read in child mode.
The startup sweep empties `staging/` and removes only names of the shape a run makes (`<run>-<sync>-<pid>-<id>`) from `host/`, but leaves the run directories of a process that is still running (the pid in the name, as the build sweep does, so servers sharing a work directory must share a PID namespace), and an entry in `staging/` that another user owns and Publisher cannot remove (the supervisor wipes it before the next child). A cleanup that fails (a run directory that cannot be removed, a
staging that cannot be emptied, a startup sweep that leaves something, an entry of another shape in `host/` included) refuses every later child in the process, `ingest-child-unavailable`, until it restarts. When the `-dlt` container's PID 1 dies with the child (an OOM kill under cgroup v2 takes the container's whole group), the supervisor's after-run step never runs, so a directory the child made 0700 under its staging `dlt/` or `out/` stays. Publisher cannot remove it, closes the work directory, and its startup sweep fails on it again after a restart. The recovery is a new pod, with staging on a volume that is removed with the pod: a deployment that runs one Publisher per run loses only the run in flight, and one that keeps a Publisher across runs replaces the pod ([deployment.md](deployment.md#the-dlt-child-image)). The gate's
cost: a source that never returns holds it, so every other sync in the process waits until that run is cancelled, and
no run has a time limit.

| Request field | Meaning |
|---|---|
| `runId`, `asOf`, `protocol` | the host's run id; its clock at run start, after which no interval ends; the dlt contract's version |
| `source`, `settings`, `secrets` | the `builtin:<name>` the child's environment provides; its parameters; each secret named by its `DLT_SECRET_<n>` variable, never by value |
| `staging` | `{dir, maxBytes}`, one per (run, sync), `maxBytes` from `sync.stagingMaxBytes` (default 20 GiB). Publisher makes `dir` and, exclusively, `dir/dlt` (dlt's own files: `DLT_DATA_DIR`, its pipelines and `TMPDIR`) and `dir/out` (what the child stages); the child's `HOME`, dlt's project directory and working directory are one fresh temporary directory it removes on exit, never staging. The host collects only from `out/`, and everything under `dir` counts against `maxBytes` |
| `streams[]` | each stream's name, the type's top-level fields, its `boundary` (the table's `max(cursor)`, or null) and its cursor's type |
| `network` | `public` under `role: build`, else `any` |

| Event `type` (names pending, [Decision 3](external-pipelines.md#7-open-decisions)) | Fields | Meaning |
|---|---|---|
| `started` | `version` | the version check: another version than the host's is `ingest-child-protocol-mismatch`, retryable |
| `planned` | `stream`, `codeVersion`, `mode`, `cursor`, `key`, `ranges[{range, from, to}]` | the stream's plan, a pure function of the request and of `codeVersion`, the running source's code version (draft) |
| `range_complete` | `stream`, `range`, `from`, `to`, `objects[{path, rows, bytes}]` | the range is staged as Parquet |
| `stream_failed` | `stream`, `range`, `code` | the stream ends: `config-rejected`, `credential-rejected`, `source-error`, `stream-unknown`, `stream-too-large`, `staging-full`, `type-mismatch`, each mapped to its `ingest-*` code, an unknown one to `ingest-source-error`. The child's codes are a new family under [annotation rules §2](annotation-rules.md#2-casing), so kebab-case |
| `finished` | `outcome`, `code` when the run can't go on, and `detail` for a manifest or key-name refusal | a cancel ends `{"type":"finished","outcome":"cancelled"}`; a child that ends without it, relay or direct, ends its own run's remaining syncs `ingest-child-lost` too, and nothing latches past the run. `detail` is the refusal's text, which names the key and never a value; the host redacts it and writes it to its debug log only |

**Rules.**
- Stateless and pure: nothing is held between runs, and a rerun of one request plans the same ranges.
- A stream's ranges run in order, and its first failure ends it. A plan of more than one range must be keyed, or the
  host refuses it, `ingest-plan-rejected`. Every row in a range has `from <= cursor < to`, or a NULL cursor.
- **Types.** The child stages a value only when it converts to the declared type without loss, and otherwise fails the
  stream `type-mismatch`.
- **The child's environment** is an allowlist in every role, plus the variables holding its own sync's secrets.
- **Behind a host,** the child runs in the `-dlt` image's supervisor, which listens on an abstract socket named by
  `DLT_SOCKET_NAME` and serves only the peer whose uid is `DLT_PARENT_UID`, and makes it harder for a same-uid child to reach
  another run, as defense in depth between a build's syncs and not a hard boundary (the threat model in
  [external pipelines §5](external-pipelines.md#5-where-a-child-runs)), with five obligations: undumpable,
  one listener bound first, the peer's uid checked first, kill-and-reap on every exit of its own, and a wipe of what a run
  left that refuses the next child if anything survives it. The supervisor's wipes are the request's own `staging.dir`
  (what its uid owns), what the child made directly in the staging root, `/tmp`, the pod-shared IPC and the termination
  log; the run directory and its `dlt/` and `out/` are Publisher's, and the wipe leaves them. At teardown it opens the
  child's directories in `staging.dir` to the group, those under Publisher's `dlt/` and `out/` included, so Publisher can remove them. The child contract above is
  unchanged, and a run's outcome is its last `finished` event, whatever the relay's exit code (for operators) says.
- **SIGTERM.** A child can stop its own build's container: its SIGTERM reaches the supervisor, which kills and reaps and
  exits. Accepted: it ends only that build's pod.
- **No message.** A dlt code carries no text; the host writes a fixed string per code. The one text that rides is a refusal in `finished.detail`: a source's manifest check, which every run makes (an undeclared key, a key sent on both sides, two keys that name one variable, a missing or malformed setting, each `config-rejected`, or a missing required secret, `credential-rejected`). It names the key and never a value; the host redacts it and logs it at debug level, which is the default, for operators, and no event it forwards carries it ([the protocol](dlt-child-protocol.yaml)).
- **What a killed child leaves** (Decision 2 there): nothing past the last commit; the host removes `staging.dir`.
- **Write confinement** (Decision 4 there): the child holds no lake credential and writes only its `staging.dir`; the
  host checks and commits, collecting from `staging.dir/out` alone: an object in `dlt/` or beside it is
  `ingest-path-outside-staging`.
- **The network guard.** Under `public` the child connects only to a public address, every IPv6 form that carries an
  IPv4 address judged by that address, resolved once and re-checked on each redirect. Under either network it refuses
  link-local and cloud metadata addresses. It covers Python sockets, not a native driver's own.
- The host moves each completed object out of `staging.dir` into a directory the child cannot reach, by a rename, and
  both the type check and the commit read only the moved file. It then refuses an object that is not a regular file or
  has other links (`st_nlink != 1`), failing its range `ingest-path-outside-staging`, so a child cannot hard-link a
  Publisher-owned file into staging; an object owned by Publisher's user can then come only from a child running as
  that user. For an object whose owner is not Publisher's user, a fact read from the file with no setting, the host
  copies it instead and removes the original, since that child can keep a writable descriptor to a renamed file.
  The copy counts against `sync.stagingMaxBytes`, so the peak is the budget plus one object in flight. A standalone child run as Publisher's own user is confined by nothing
  ([external pipelines §2](external-pipelines.md#2-the-child-contract), Identity), so the copy is no guarantee there.
  An object outside `staging.dir` fails its range, `ingest-path-outside-staging`.

## Appendix G. Failure edges

| Edge | Code | `retryable` |
|---|---|---|
| a refused credential | `ingest-credential-rejected` | false |
| the sync's settings missing or malformed (the child's `config-rejected`) | `ingest-config-rejected`; the host's message is "The sync's settings are missing or malformed." | false |
| an unknown stream; a stream too large to stage | `ingest-stream-unknown`; `ingest-stream-too-large` | false |
| a range breaks the type, or a load's `LOAD_COLUMN_MISMATCH` names `type_change`, `missing_key`, `missing_cursor`, `cursor_type`, `not_null`, `missing_column` or `no_columns` (all-NULL staged columns), or, defensively since the package load catches them, `reserved_name` or `case_collision` | `ingest-type-mismatch` | false |
| a load outgrows the session's memory or spill cap (`LOAD_TOO_LARGE`) | `ingest-stream-too-large` | false |
| a load's files are lost from storage (`LOAD_FILES_LOST`) | `ingest-files-lost`. Recovery is a builder action through `reseed`: on a table in that state it restores from `lastGoodSnapshotId`, or creates the table fresh when there is none, with no admin exemption and no new route | false |
| a staged value doesn't fit its column (`OBJECT_UNREADABLE`) | `ingest-type-mismatch` | false |
| a staged object is missing or malformed (`OBJECT_UNREADABLE`), the host's own staging fault | `ingest-staging-unreadable`; a rerun re-stages | true |
| a NULL key (a load's `null_key`) | `ingest-merge-key-null` | false |
| a keyed replace past its `maxDeletedRows` (`LOAD_DELETE_LIMIT_EXCEEDED`), or a keyless one past the net-shrink check | `ingest-row-drop-guard`, with the counts | false |
| a multi-range plan or a cursor stream with no key; a staged path outside staging | `ingest-plan-rejected`; `ingest-path-outside-staging` | false |
| the sync missing at run start | `ingest-sync-unknown` | false |
| the run's version is not the package's latest | `ingest-version-not-latest` | false |
| the runner cannot provide the sync's source (the child's `source-unavailable`: a name it lacks, a registry fault, a manifest it cannot derive, a module that will not import) | `ingest-source-unavailable`, since a later image may carry it | true |
| another environment's mark on a table the builder would write | `ingest-table-owned-elsewhere` | false |
| the sync's schema missing at build (defensive, since the load checks the landing) | `ingest-landing-missing`, cleared by a `syncs` change | false |
| the sync's record could not be read | `ingest-sync-unreadable` | true |
| staging past `sync.stagingMaxBytes` | `ingest-staging-full` | true |
| the command missing; its first line not a known event; the child exits without `finished` | `ingest-child-not-configured`, a fault of the process, not the source; `ingest-child-unavailable`; `ingest-child-lost` | true |
| a `started` that names another version than the host's | `ingest-child-protocol-mismatch`, a fault of the process, not the source, and fixing it is no event the stop rule sees | true |
| a line that is not a known event | `pipeline-protocol-error` | true |
| an API error | `ingest-source-error` | true |
| another write changed the table (`LOAD_CONFLICT`) | `ingest-build-conflict` | true |
| another write holds the table's lock or the load slot (`LOAD_BUSY`) | `ingest-table-busy` | true |
| a cancel | the run settles cancelled and commits nothing further | n/a |

The builder sets no `maxReplacedRows` and no scope, so `LOAD_REPLACE_LIMIT_EXCEEDED` and the scope violations cannot
occur.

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
and the first build the table; a merge resumes at `max(cursor)` after a snapshot expiry; a keyed replace past the allowance is refused by the load and a keyless one by net shrink, and a run with `maxDroppedRows` commits it; a run that pulls nothing keeps serving past max; a prefix commit carries `dlt.retryable`; a second package's declaration is refused
alone, `pipeline-owned-elsewhere`, and its queries refuse; a cancel commits nothing further; an admin load is refused `LOAD_BUSY` while a build holds the lock; `load-table-unbuilt` before
the first build and `load-table-expired` two hours after it.

## Appendix I. Test tiers

| Tier | Owns |
|---|---|
| Skill | the driver's reads, the cap rule, both timestamp forms, a replace's count from `count(*)`, and run-expire-run against a real Publisher |
| Unit | range and boundary rules; the type-to-hint map; the child's type rule; the code table and its `retryable` |
| Contract | the child's protocol, run against the command from outside; the pipeline plan entry and status row in v0 and v1 |
| Load | each Appendix C finding; binding and pinning; a stored reader's refusal |
| Integration (Postgres 16) | Appendix H; adoption of a skill-made table; a fresh setup where the environment layer creates the schema and a pinned read succeeds with no restart; a second package reading the marked table by path, unpinned, with no read-scope refusal; the retention test: two versions bound to two generations stay readable after cleanup, an explicit expiry of a snapshot another replica bound turns that version `awaiting_build` there, never "No snapshot found"; a commit that lands after the host computed its expiry list survives it; a cutoff newer than every pipeline snapshot expires none of them but expires a keyed admin table's untagged ones; standalone, after three builds and a rebind to the newest, the two unbound older snapshots expire and a still-bound one stays readable; reclaiming an archived version keeps the pipeline table; a files-lost table is restored by `reseed` |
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
| The sync names its owner | Main decides ownership by the marks on its tables; one record read by every replica gives both modes one rule |
| The run's `maxDroppedRows` override | An operator's intended shrink, past the default row-drop allowance |
| The net-shrink guard on a keyless replace, with the whole table as its limit | A keyless replace's multiset compare counts each edit as a delete and an insert, and an absent limit is 0 |
| An empty pull empties a replace table within the allowance | The source's answer is nothing, and the allowance is what an operator accepts as a shrink; over it is a refusal |
| A generation is the builder's, not the instruction's | An extract's generation is the instruction's; a table that cannot be rebuilt has only the lake's next number (E2) |
| Adopting an unmarked table | A skill-made table becomes the declaring package's with no copy |
| One load per stream per run | The commit is the load primitive, so a stream's checked ranges commit together, in cursor order |
| The base read from the lake | A table that cannot be rebuilt has only one base, so the instruction states intent (E2) |
| Progress read from the table | An incremental extract keeps its boundary in its tag, and a snapshot expiry removes it |
| The fixed `physicalTableName` | Main's Divergence 3 gives a fixed name only to an extract; a stream's table is its stable `<sync>.<stream>` |
| A partial entry's `dataAsOf` is its last range's end | Freshness Decision 10 stamps the run's start; a partial commit's data reaches only that far |
| No partial range, and a partially committed entry with `dlt.retryable` | A prefix commit is progress, not a failure, yet a scheduler must still see a stop signal |
| No reseed on a NULL key, where an extract reseeds | The table may hold the only copy of rows the source has dropped |
| Compound merge keys, where an extract takes one | A dlt resource's key may be compound, and the load primitive takes a key list |
| Keeping the newest entry when a pull fails | A failed pull leaves the table as it was, so its last commit keeps serving within its bound |
| No reclaim drops a pipeline table | Main gives an extract generation back with its version; a pipeline table holds data that cannot be rebuilt |
| No reuse, and the replaced-table collector's skip | The same: a dlt table is never reused or dropped as replaced |
| Cutoff paths spare pipeline snapshots | A pipeline snapshot may be the only copy of a bound generation; it leaves only through an explicit list |
| Expiry by an explicit list, never a keep list or a cut-off | Either would expire a commit that lands after the list was computed |

## Names

`syncs` and `syncs[].package`; the `sync.*` settings; `maxDroppedRows` and the run route's
`sources` field; the `-dlt` image; `DLT_SECRET_<n>`; the load record's `pipeline` member; the manifest entry's
top-level `snapshot`; the `dlt` block's fields, `dlt.previousOwner` included; the `refusedSources` reason
`owned_elsewhere`; the child's event types (`planned`, `range_complete`, `stream_failed`), its request fields
(`staging`, `streams[]`, `network`) and its kebab-case codes; and every new `pipeline-*` code
(`pipeline-landing-invalid`, `pipeline-type-invalid`, `pipeline-sync-invalid`, `pipeline-owned-elsewhere`) and every
`ingest-*` code, `ingest-table-owned-elsewhere` and `ingest-landing-missing` included.

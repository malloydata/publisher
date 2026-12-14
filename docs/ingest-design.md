<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Ingest: dlt streams as generations

> **Status: proposed. Nothing here ships yet.** The declaration (§2, [Appendix
> C](#appendix-c-declaration-and-binding-rules)) ships first, as experimental, with M1. Routes, fields and codes are
> sketches until they are built. This page owns what an ingest adds: the `#(pipeline) dlt=` declaration, progress within a
> chain, what is dlt's own in the child, the `syncs` resource and the move off today's `dlt-sync` skill. It cites, and
> does not restate, [external pipelines](external-pipelines.md) for the child contract and the pipeline origin kind;
> [inputs](inputs.md) for binding, providers, contracts, the binding check, findings and refusal;
> [extracts](extracts.md) for generations, addresses, readers and the extract contract; the [build
> runner](build-runner.md) for where a build runs and its isolation; and the [materialization
> architecture](materialization-architecture.md) for the plan, instruction, run, manifest and status every built table
> shares. A name marked *name pending* is unconfirmed. Where Publisher runs behind a host, this page says what
> Publisher does and what it asks of the host. Code
> cites are `path:line` at main `e5eb807bb`; short paths are in [Appendix J](#appendix-j-pins-and-sources).

## Summary

**The idea.** A package declares ingestion in Malloy: `#(pipeline) dlt="<sync>.<stream>"` on a `virtual()` source
names one dlt stream, and the source's `type:` is the contract its rows must meet. Publisher builds each ingest on its
one build path as a pipeline with `runner: dlt` (name pending), in generations as an incremental extract is: in
process when standalone, and in a build runner behind a host. N0 and N1, two Publisher fixes to the admin listener (N0 a breaking one), are merged; M1,
Publisher-run ingest, is next. Until M1 the
`dlt-sync` skill stays as it ships, loading one table per stream through Publisher's admin API, and a table it loaded
becomes generation 1 of the package that ingests it. `#(pipeline)` is reserved, and nothing reads it before M1.

A sync is declared in an environment, in `syncs` beside `connections` and `storageDestinations`
(`publisher.config.json`, or an environment push). It names the dlt source, its settings and its write-only `secrets`;
`builtin:stripe` ships in the `-dlt` image, and an operator's own source is `<file>.py:<fn>` in `sync.sourcesDir` (§8).
Rows land in the model's root connection, which must be `managed`, with a storage destination over its catalog whose
`destinationSchema` the catalog's owner has created; no build creates it (§2):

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
    // the same catalog as lake's (host and database), with the role that writes it
    { "name": "lake_builds", "type": "ducklake",
      "ducklakeConnection": {
        "catalog": { "postgresConnection": { "host": "pg", "databaseName": "lake", "userName": "lake_writer", "…": "…" } },
        "storage": { "bucketUrl": "s3://acme-lake" }, "destinationSchema": "materialized" } }
  ],
  "syncs": [
    { "name": "stripe", "source": "builtin:stripe", "secrets": { "key": "${STRIPE_API_KEY}" } }
  ]
}
```

A package reads one of the sync's streams, `stripe.charges`, through a source that declares it:

```malloy
##! experimental.virtual_source
type: ChargesT is { id :: string, amount :: number, currency :: string, created :: number }

#(pipeline) dlt="stripe.charges" freshness.window="1h"
source: charges is lake.virtual('stripe.charges')::ChargesT extend {
  measure: revenue is amount.sum() / 100   // the bound generation, or a test's fixture
}
```

**Cost.** First: two Publisher fixes. Then: a `syncs` resource, a pipeline plan entry with a few fields under its
`dlt` key, and the dlt child. Accepted costs: the skill keeps the cursor bug (B.2) until M1; importing the
skill's tables as generation 1 loses the stable `<sync>.<stream>` name, for Malloy readers too; an ingest is read
only in its own package, so two packages that need one stream pull it twice.

**Decided:** every row of Appendix A. **Proposed** for the shared pages' open decisions: §11.

**Out of scope:** transforms at extraction · change data capture · admin authentication · where the admin server
lives · a host's half of the build runner · indexing · reads across packages.

```mermaid
flowchart LR
  subgraph NOW["Now, until M1: the skill as it ships"]
    CRON["cron"] --> SKILL["dlt-sync skill"]
    SKILL -->|"a load per stream, admin API"| PUB0["Publisher, with N0 and N1"]
    PUB0 -->|"its newest load, for the next interval"| SKILL
    PUB0 --> T0[("one table per stream")]
  end
  subgraph OSS["From M1: standalone"]
    SCHED["Publisher's scheduler"] -->|"ingest entry"| PUB1["Publisher"]
    PUB1 -->|"request and events"| C1["dlt child"]
    PUB1 -->|"one commit per run"| G1[("generations")]
  end
  subgraph HOSTED["Behind a host"]
    HOST["host"] -->|"buildInstructions"| BR["build runner"]
    BR -->|"request and events"| C2["dlt child"]
    BR -->|"one commit per run"| G2[("generations")]
    BR -->|"manifest"| HOST
    HOST -->|"manifest"| SW["serving replicas bind"]
  end
```
*Picture 1. Until M1 the skill loads each stream through Publisher's admin API, which N0 and N1 guard. Both later
placements run one dlt child, progress rule and type check, and differ only in who calls the build: Publisher's
scheduler standalone, or a host, whose serving replicas only bind the manifest.*

## 1. Where this sits

Ingest joins Publisher's one build path beside stored tables, rollups and extracts. [Inputs](inputs.md) owns
binding; [extracts](extracts.md#the-contract) owns generations, the head check and chains;
[materialization](materialization.md#build-a-materialization) owns runs and the scheduler; the
[build runner](build-runner.md) owns where a build runs behind a host; [external pipelines](external-pipelines.md)
owns the child contract. This page owns the declaration, progress within a chain, what is dlt's own in the child, the
`syncs` resource and today's skill.

**Non-goals:** dlt in Publisher's process, whose image carries no Python by design (`Dockerfile:50-54`).

## 2. Declaring an ingest

**`#(pipeline) dlt="<sync>.<stream>"` sits on a source rooted at `<connection>.virtual('<sync>.<stream>')::<T>`,**
the same handle: one of the environment's syncs and a stream. The root's connection is where rows land: a `managed` DuckLake connection with a
storage destination over its catalog, and generations go in that destination's
`destinationSchema`, never `main` or a schema the connection reads, as an extract's do
([connections](connections.md#a-managed-connection-writes-with-its-destinations-credentials)); otherwise the load fails,
`ingest-landing-invalid`, naming what is missing. The tag sits on the source, never the `type:` (D4).

**Keys:** `dlt=`, the one tool key ([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)),
`freshness.window=`, resolved as an extract's, and `freshness.max=`, from the tag; with no max, the bound is twice the window
([freshness](freshness.md#5-open-decisions), Decision 12). Every other key fails the load, `pipeline-unknown-key`:
mode, key, cursor, lag and floor are the dlt resource's hints (Appendix C).

**The type is the declared contract and the field list.** Its columns become dlt's column hints under
`data_type: "freeze"`, so the table takes the declared types from the first run and a value that doesn't fit fails
rather than landing in a variant column ([inputs §9](inputs.md#9-decided-and-open), item 2); here it fails only its
range (D8). Only declared fields are pulled: `accept:` and `except:` change what readers see, never what is pulled.
Ids that may exceed 2^53 and exact money are declared `string` (item 5).

## 3. Binding

**An ingest binds through [inputs](inputs.md#3-resolution-and-binding) like every provider; this page adds no binding
rule.** It is the package's own provider, step 2 of [the resolution order](inputs.md#the-resolution-order), and the
binding record, the [binding check](inputs.md#4-the-binding-check), refusal and the codes are all inputs'. Step 2
resolves the handle to the ingest's address, and each statement reads the bound generation (§7), so a new generation
is no rebind.

**The target is [binding unification](binding-unification-design.md)'s binding store and relation map:** the handle
enters the store as an extract's generation does, at the address its row 6 decides. PR A
([#2540](https://github.com/malloydata/publisher/pull/2540)) still delivers through today's paths, so D10's rename is
the interim until P2, whose relation map replaces it with a `table@snapshot` entry.

## 4. First: N0 and N1

| Step | What lands |
|---|---|
| **N0** | a breaking fix (`!`): the admin listener checks `Host` and `Origin` (B.5) |
| **N1** | a Publisher fix: an admin write into a table a build marked as its own answers 409 `TABLE_OWNED_ELSEWHERE` (B.5) |

Both shipped in 0.25.0 ([#2459](https://github.com/malloydata/publisher/pull/2459)); its migration rows are in
[upgrading to 0.25](upgrading-to-0.25.md#the-admin-listener).

**The skill stays as it ships until M1,** the cursor bug (B.2) included. The first build of an address with no
generation imports the skill's `<sync>.<stream>`, when its snapshots carry the skill's marker, as generation 1,
cast and checked (B.6, D16). Only `reseed` skips the import, since a source with short retention can't refill
what it dropped. Then the skill's direct loads go.

## 5. Ingest, a pipeline built in generations

**An ingest is a pipeline with `runner: dlt`, built in generations as an incremental extract is.** Its address takes an
extract's form ([the table's name](extracts.md#the-tables-name)), with the stream as its table part, and hashes
the handle, the sync's `source`, the landing connection, the environment and the package. The type is not in the address, so an
added field is a new column in the next delta. A build writes a full generation, `<address>__g<N>`, or a delta on the
chain's table, under the head check ([building a generation](extracts.md#building-a-generation),
[incremental extracts](extracts.md#incremental-extracts)).

**A full generation has two origins.**
- **The source:** the first build with nothing to import, a reseed, a key change, and every run of a replace
  stream.
- **A copy of the chain's newest tagged snapshot:** the import, a compaction, a retyped column, and every case
  where an extract's host rebuilds from its origin (Appendix G). The copy pulls nothing, so recovery never
  re-pulls a source.

Each origin is checked against the contract before a build starts, and a mismatch leaves what serves alone
([inputs §4](inputs.md#4-the-binding-check), "A build checks its origin first").

| [Shared contract](materialization-architecture.md#the-contracts) | Ingest adds (names pending) |
|---|---|
| Plan entry | the pipeline kind's, `runner: dlt`, `neverLive: true`, `dlt { handle, sync, stream, address, destination }`; no `extract` block, no `sql` (D7, Appendix D) |
| Instruction | the top-level `generation` and `reseed`; under `dlt`, `mode`, `base`, a repair `interval`, `maxDroppedRows` and `importFrom` |
| Run | build failures `ingest-*` under `extract_finding`, with `ingest-merge-key-null` for a NULL key, `ingest-child-unavailable` and `ingest-child-lost` among them (Appendix F) |
| Manifest | the top-level `generation`; cursor and key in the snapshot's tag; under `dlt`, `base`, `failureCode` and `definitionRevision` on a prefix commit, and `importedFrom` |
| Merge key | compound keys; the staged copy keeps one row per key and drops rows older than the head's, then the extract's own apply commits it (Appendix C) |
| Status | a `serveVerdicts` row with `dlt { sourceVersion, sourceDigest, sourceAccount, parked, skipped }`; v0's `extracts[]` row stays (Appendix D) |
| Configuration | `syncs`; `sync.command` and `sync.sourcesDir` (§8, Appendix F) |

**One commit per entry per run, and never a partial range.** On any stream failure, a type mismatch
(`ingest-type-mismatch`) included, a delta commits the contiguous prefix of checked ranges; a full generation commits
whole or not at all, except a first build with no head, which commits its prefix and continues on the next run
(Appendix G). On cancel nothing commits.

**The row-drop guard.** An ingest may hold the only copy of rows the source has dropped. So a full generation
from the source is refused before it commits, `ingest-row-drop-guard`, when it would drop more than
`max(100, head rows / 5)` keys (rows, if keyless) from the chain's head, or is empty over a non-empty head. The head
is the newest committed generation, read in the transaction the build commits in. The ingest then parks. A run's
per-source `maxDroppedRows: N` (§9) replaces the allowance as the bound (D9).

**Retention** is an extract's ([building a generation](extracts.md#building-a-generation), "Retention in `auto` mode"; D6). A changed address (a renamed package or landing connection) is a new chain. Behind a host, its first build copies
the old chain, named by the instruction's `importFrom`, and the host can keep the old
version bound until then. Standalone, archiving the old version lets `auto` drop its chain; the first build
pulls from the source.

```mermaid
sequenceDiagram
  participant H as Publisher or build runner
  participant C as dlt child
  participant L as DuckLake
  H->>L: read the boundary from the base snapshot's tag
  H->>C: request with the interval, column hints and secret names
  C-->>H: planned, then range_complete per range, up to 8
  H->>H: check the staged ranges against the type
  H->>L: one commit of the checked prefix, under the head check, tagged with the new boundary
  H-->>H: manifest entry and a serveVerdicts row
```
*Picture 2. A crash or cancel before the commit changes nothing that serves.*

## 6. Progress within a chain

**Progress is the boundary in the base snapshot's tag, written in the same commit as the rows:** the base's `dataAsOf`,
the end of its last committed range, where an extract's mark is its newest row
([incremental extracts](extracts.md#incremental-extracts)). A run that pulls nothing commits an empty delta that
rewrites the table's owner `COMMENT`, so its snapshot alters the table, as extracts' confirm, hold and head check
require, and carries the tag; its manifest entry says it changed nothing, so nothing chained rebuilds. A delta runs
from that boundary less the lag, or from the floor on a full generation from the source, to `asOf`: 8 ranges when the
chain trails by over 7 days, else 1. A `none` stream replaces, in one range, under the row-drop guard. A `cursor` stream
needs a key, since only the keyed merge absorbs the lag's overlap: one with no key fails `TYPE_MISMATCH` before any
source call, and a keyless stream uses `none`. A new cursor plans from the floor, and the merge by key makes that
idempotent.

```mermaid
flowchart LR
  G1["g1, full from the source: floor to asOf, 8 ranges"] -->|"next run: 1 range"| G2["g2, a delta on g1's table"]
  G2 -->|"over 7 days behind: 8 ranges, range 5 fails, 1 to 4 commit"| G3["g3, a delta on g1's table"]
  G3 -->|"next run resumes from g3's tag"| G4["g4, a delta, serving"]
  G4 -.->|"reseed from the source, built beside; past the guard, refused"| G5["g5, full, its own table"]
  G5 -->|"commits and binds within the guard, or within maxDroppedRows"| SERVE["serving"]
  G4 -->|"serves until g5 binds"| SERVE
```
*Picture 3. A failed range costs only its span. A reseed past the guard is refused before it commits, and g4
keeps serving.*

## 7. Runs, readers, cadence

**Ingest uses the existing run slots, reader edges and freshness rule.**

- **Runs.** The existing run slots and coalescing ([build a materialization](materialization.md#build-a-materialization));
  a host records generations as an extract's, never as admin table loads.
- **Readers are pinned to a generation.** Each statement is renamed to the bound generation at its snapshot,
  `<table> AT (VERSION => <n>)` (`extract_rename.ts:28-44`), as an extract's are, extended to a `virtual()` root with
  no Malloy change (D10), so a new generation binds with no recompile; only a different target recompiles
  ([inputs §3](inputs.md#refusal-is-a-flag-a-rebind-is-treated-like-a-republish)). P2's relation map replaces the
  rename (§3).
- **Stored readers are refused,** as an extract's are ([extracts](extracts.md#stored-tables-over-an-extract)); a stored
  aggregate is a chained `#(extract)` over the ingest ([the build plan](extracts.md#the-build-plan)).
- **New data arrived.** An ingest is a plan entry of its package's run, so that run emits one
  `{changed[], failed[], asOf}` batch at its end ([inputs §6](inputs.md#6-drift-and-recovery)); behind a host, the
  build runner emits it (§11).
- **Cadence** is `freshness.window` in windows mode ([freshness](freshness.md#5-open-decisions), Decision 3; a
  schedule instead, [§3.6](freshness.md#36-load-failures)); with no window, [§3.3](freshness.md#33-triggers-windows-or-a-schedule-never-both)'s rule.
- **Failures back off; an ingest parks at once on a deterministic code,** `ingest-credential-rejected`,
  `ingest-stream-too-large`, `ingest-row-drop-guard`, `ingest-source-account-changed`, `ingest-plan-invalid`, `ingest-chain-head-missing`, or `ingest-staging-full` when
  it alone overflowed (Appendix G). A run that builds nothing for an ordered ingest keeps its newest entry, so it
  serves while it fails or parks, unlike an extract ([extracts](extracts.md#building-a-generation)), until
  `dataAsOf + freshness.max` (twice the window by default); then readers get `load-table-expired`. Parked is decided from the last build's failure and holds while the sync's
  `definitionRevision` is unchanged since that build, so it survives a restart. A write that changes `source`, `settings` or
  `secrets` bumps it and re-arms the ingest; a no-op write or push doesn't. Only Publisher's scheduler skips a parked
  ingest, and a scheduled run records the skip (proposed for v1: `RunOutcome.skippedCount`, and `dlt.skipped` on the
  entry it carries forward); a host reads `dlt.parked` (§9) and doesn't instruct it.

## 8. Execution and security

**Publisher executes ingest everywhere, and a dlt child does the pull.** Publisher runs `sync.command` (Appendix F) as a
[pipeline child](external-pipelines.md#2-the-child-contract) per (run, sync), under that page's contract; unset,
ingests fail `ingest-child-unavailable`. Behind a host, a build runner is that Publisher, started with `role:
runner`: the host instructs it with `buildInstructions`, it starts the child the same way, and serving replicas only
bind the manifest the host distributes ([build runner §1](build-runner.md#1-what-it-is)).

- **Whose code runs:** never a package's. A sync's `source` is `builtin:<name>`, inside the `-dlt` image variant
  (Python, `uv`, and the built-in sources `stripe`, `github` and `url`), or `<name>.py:<fn>` inside `sync.sourcesDir`, a launch setting (environment
  variable or flag only): no path separators, realpath-checked, and neither it nor a parent up to `/` modifiable by
  Publisher's user (ssh's StrictModes); unset, or under a root Publisher, only `builtin:` runs. A path is refused
  when the sync is written. A sync, by REST or push, only names an
  installed file; no `sync.*` setting is writable over either. A host may accept only built-in sources.
- **Who starts a pull:** now, whoever runs the skill with the admin API's address; from M1, the publisher of a
  package with `#(pipeline) dlt=` over a sync.
- **The credentials** are in dlt's config now; from M1, the sync's write-only `secrets`, as a connection's are
  (`connection_public_view.ts:6-20`), which reach the child by environment-variable name. A host pushes them with the environment, never in an instruction, a run record or
  a log.

**Behind a host, the child's isolation is the build runner's** ([build runner Decision 4](build-runner.md#9-open-decisions));
a host runs no dlt child until it provides it.

## 9. API and status

**A sync is a resource of its environment, and an ingest's status row is a `serveVerdicts` row.**

| Route | Does |
|---|---|
| `…/environments/{e}/syncs/{s}` | create, read, update, delete, keyed by (environment, name); `secrets` write-only, each value 8 characters to 128 KiB less 64 bytes, no NUL, 1 MiB in all; v1's `revision` (every write); `definitionRevision`, bumped only by a change to its definition (§7); and a `configEtag` as a connection's ([connections](connections.md#telling-whether-a-publisher-still-holds-the-config-you-sent-configetag)); a write that changes `source`, by route or push, answers 400 naming `source`; deleting a sync, or removing it by a push, while a package ingests it answers 409 `SYNC_IN_USE`. |
| `POST …/packages/{p}/materializations` | the existing run route: `sourceNames`, `reseed`, which applies to the selected sources (every ingest in the run without a selection), and `sources: {<key>: {maxDroppedRows?, interval?}}`, keyed by source name in v0 and by `sourceEntityId` in v1 (`RunOptions.sources`), mirrored per entry on the instruction; a field that doesn't fit the source's kind, or an unknown source answers 400; `sources` sets options and never selects |
| `GET …/packages/{p}/status` | each ingest's `serveVerdicts` row (§5); the live warnings `ingest-pulled-twice` (D17) and `ingest-source-account-unreported` (Appendix F) |
| `GET …/versions/{v}/inputs` | each handle's provider, verdict and `dataAsOf` ([inputs §7](inputs.md#7-the-read)) |

## 10. Milestones

| Milestone | A user can | Proved by |
|---|---|---|
| **N0**, **N1** | refuse cross-origin browser requests and DNS rebinding on the admin listener, and admin loads into a table a build marked as its own | the HTTP slice tier (Appendix I) |
| **M1** | declare a sync and `#(pipeline) dlt=`, have Publisher build it, test the model | Appendix H; the unit, contract, load, integration and crash-matrix tiers (Appendix I) |
| **M2** | set up a sync and see each ingest's row in the Console | the browser tier (Appendix I) |
| **M3** | have ingests fire on their windows | scheduler specs |

Running ingest behind a host, in build runners, is the host's milestone, after M1's release; the instruction's `importFrom` lands with it.

## 11. Open questions, and proposals

1. **May an ingest's reader read its own tables?** [Extracts' read
   scope](extracts.md#what-model-text-reads-in-a-destinations-schema) allows a package's own extracts at the bound
   snapshot and refuses the rest, `extract-read-out-of-scope`. An ingest's reader is the same read of its own
   generation, but the rule names only extracts, so as written it refuses it. Proposed: it names a package's own
   ingests too. Owner: the maintainers.
2. **Is the v0 ingest entry an exception to [v0's freeze](publisher-v1.md#what-10-promises)?** Accepted in review
   as additive (Appendix D, "v0"). Owner: the maintainers, to confirm.

**Proposed for publisher-v1,** for the maintainers; this page does not edit it:
- **Proposed: syncs in v1's resource model** ([§3.1](publisher-v1.md#31-one-resource-model)): a sync is a child of its
  environment, beside connections and storage destinations (§9).
- **Proposed: the build's `owner=` comment stays on generations,** our answer to open question 57
  ([§7](publisher-v1.md#7-open-questions)) (B.5). An admin-only listener serves no environment, so
  `SCHEMA_IS_DESTINATION` cannot fire there, and the comment is what refuses an admin write into an ingest's table.

**Proposed for a later release,** each additive; owner: the maintainers:
- **`parked` as a shared field** for any kind whose scheduled refresh can be skipped (freshness v1's "why the last
  refresh was skipped"); until a ruling, it is `dlt.parked`.
- **A `paused` flag on a sync,** so a standalone operator can stop a sync without unpublishing the packages that
  ingest it.
- **A standing per-stream drop tolerance,** a hint in `planned` that a built-in sets in code and `url` takes from a
  setting; never a model key.

**Proposals on the shared pages,** each under its decision there, open for the maintainers:
[materialization architecture](materialization-architecture.md#open-decisions) Decision 2 (§5, D7), and
[build runner](build-runner.md#9-open-decisions) Decisions 1 to 6 (§7, §8, D13), and [external
pipelines §5](external-pipelines.md#5-where-a-child-runs)'s hosted realization. dlt's own answers to
[external pipelines](external-pipelines.md#7-open-decisions) Decisions 2 and 4 are in Appendix F.

## Appendix A. Decisions

D3 and D5 were withdrawn; D14, D15 and D18 are a host's, in its own docs.

| # | Decision | Chosen, and why | Ask |
|---|---|---|---|
| D1 | What lands now | Publisher-run ingest now: N0 and N1 first, then M1; the skill stays as it ships until M1 replaces it. Cost: the cursor bug (B.2) stays until M1, and its users move at M1 by the import (D16) | decided |
| D2 | Admin fixes | N0 and N1, shipped in 0.25.0 (§4, B.5) | decided |
| D4 | Where the tag sits | On the `virtual()` source, never the `type:`: a type names no producer ([inputs §1](inputs.md#1-the-rule-and-its-terms)) | decided |
| D6 | Kind, address, origins, retention | §5's generations on the incremental-extract path, address, two origins and retention. The address hashes the sync's `source`, which no write changes, so a sync recreated with another source starts a new chain. It omits the version, so only the package's latest version builds an ingest; an older version skips it standalone, and an instruction naming it answers 400; either way it reads the chain's bound generation. Costs: rows the source has since dropped go with a chain; standalone `auto` keeps every generation of a loaded version ([building a generation](extracts.md#building-a-generation)), so an hourly `none` stream adds a full table per run, and every run adds a tagged snapshot | decided |
| D7 | Contract fields | §5's table: an ingest is the pipeline origin kind with `runner: dlt`, its own fields under its `dlt` key, `generation` and `reseed` top-level, and no `sql`; it is generational and never-live by mechanism, not by kind ([the principle](materialization-architecture.md#the-principle)). Names pending | decided |
| D8 | The commit rule | §5's: never a partial range; a delta's checked prefix on any failure; a full generation whole, or its prefix on a first build with no head; nothing on cancel. A failed range costs only its span | decided |
| D9 | The row-drop guard | A full generation from the source is counted against the chain's head, the newest committed generation, read in the build's open transaction: every committed generation passed the guard, and only the latest version builds. It counts a keyed stream's head keys absent from the staged rows (an anti-join, so a key change drops them all), a keyless one's net shrink; a count that errors refuses. Past §5's allowance it is refused, `ingest-row-drop-guard` with `{wouldDrop, headRows, allowance}`, and the ingest parks. A run's per-source `maxDroppedRows: N` (§9) replaces the allowance, and an empty pull is accepted only when N covers every head row; the accepting run pulls again, and past N is refused again. It fails a build, never serving, and is deterministic, so parking fits | decided |
| D10 | Reader pinning | Extend the per-statement rename to a `virtual()` root (§7): a new generation binds with no recompile, and Malloy needs no change. It is the interim until binding unification's P2 relation map (§3) | decided |
| D11 | Runs, readers, records | §7's run slots, stored-reader refusal and one event batch per run; a host records generations as an extract's, with no second write path into the admin API's table loads | decided |
| D12 | Cadence and parking | `freshness.window` is the cadence ([freshness](freshness.md#5-open-decisions), Decision 3); back off; park only on deterministic codes; a change to the sync's definition, which bumps its `definitionRevision`, re-arms | decided |
| D13 | Execution | Publisher starts the dlt child everywhere, by `sync.command`, as an [external pipelines](external-pipelines.md) child; behind a host, a build runner is that Publisher. Whether the child runs only in a build runner is [build runner](build-runner.md#9-open-decisions) Decision 4, the maintainers' to rule | decided |
| D16 | Existing tables | The first build of an address imports `<sync>.<stream>` as generation 1 only when its snapshots carry the skill's commit message, `dlt-sync <run> <stream>[ cursor=<col>]` (`dlt_sync.py:253-254`). No rows are re-pulled; one plan-only child call (`RunInput.planOnly`) gives the cursor and key; generation 1 records `importedFrom` | decided |
| D17 | One stream in two packages | Allowed: generations are per package, so each imports (D16) and pulls. The warning `ingest-pulled-twice` is computed live on each metadata and status read from the other packages' latest loaded versions, never at load (Appendix C) | decided |
| D19 | What M1 builds of inputs | The package-provider step ([the resolution order](inputs.md#the-resolution-order)), the binding record for an ingest's handle (Appendix C), rename pinning (D10), and the record's virtual map on `MalloyConfig.virtualMap` (`model_runtime.ts:183-189`, `serve/bindings.ts:67`), which model info also reads for schema until Malloy takes it ([Malloy ask 9](inputs.md#appendix-d-publisher-work-and-malloy-asks)). It builds on inputs' I6 and I7; P1's relation map replaces the virtual map (§3) | decided |

## Appendix B. The skill today, and N0 and N1

**What it is.** Publisher's `skills/dlt-sync/`: one script whose header pins `dlt==1.33.0` and `pyarrow==26.0.1` for `uv
run` (`dlt_sync.py:1-5`). It checks a source's output against `references/contract.md` and loads each stream into
`<sync>.<stream>` through the admin API (`dlt_sync.py:262-263`).

**B.2 The cursor bug.** Today a stream's interval starts at the newest load's `cursorMax` less an hour
(`dlt_sync.py:299-329`, `:542-561`); a load that changed nothing is not listed, and one a snapshot expiry removed is
gone (`admin-api-doc.yaml:778-782`). Past an expiry a quiet merge stream re-pulls from the floor (`dlt_sync.py:68`) and
a replace stream refuses until `reset` (`:1005-1009`).

**B.5 N0 and N1, as merged.** [The admin API](ducklake.md#managing-ducklake-catalogs-the-admin-api) owns both: the
listener answers only loopback names and the allowed hosts (`403 HOST_NOT_ALLOWED`) and refuses a cross-origin request
(`403 CROSS_ORIGIN_REFUSED`); a table `PUT` or load into a table a build wrote answers `409 TABLE_OWNED_ELSEWHERE`, read
from the build's comment ([whose table it is](materialization.md#whose-table-it-is)). M1 puts that comment on every
table a build writes. The admin `DELETE` stays open; the serving drop route is the checked path.

**B.6 Moving to Publisher-run ingest** (M1, with the skill's docs).

| The skill today | At M1 |
|---|---|
| its interval planner and the floor (`dlt_sync.py:68`, `:299-329`) | the dlt child's, planned from the boundary (§6), in up to 8 ranges |
| each `<sync>.<stream>` table whose snapshots carry the skill's commit message | imported as generation 1 (§4, D16); its boundary is the copy's `max(cursor)` |
| its direct loads | deleted: the package's run, the manifest and the `serveVerdicts` row take over |

The import has three risks. The skill types columns from values (`SKILL.md:59`), so a bigint column declared `string`
needs a cast; a cast that fails a round trip (a bigint over 2^53 declared `number`) fails the
import until the column is re-declared `string`, a republish; behind a host, the old version can stay bound
until it commits. The import reads only the root's connection: a skill table elsewhere isn't imported, so the first build pulls from the source. A cron line left
running after `#(pipeline) dlt=` lands would pull twice: M1 marks the imported table as the package's own, so N1 refuses
the cron's load, and the skill's docs at M1 remove it. The old table stays until `reset`.

## Appendix C. Declaration and binding rules

Each load finding is a line of the load error, `<file>:<line>: [<code>] <message>`, and fails the load unless it says
it warns. What the route reader finds in the note takes its route's code word, `pipeline`
([annotation rules](annotation-rules.md#the-rules-one-per-decision)); every other finding is `ingest-*`. The
declaration rows ship with the first ingest release, as experimental.

| Rule | Detail |
|---|---|
| Root | `<connection>.virtual('<sync>.<stream>')::<T>`; another root, or one with no `::<T>`, fails the load, `pipeline-invalid`. A sync's name is checked when the sync is written: `^[a-z][a-z0-9_]{0,62}$`, and not `main`, `memory`, `system`, `temp`, `information_schema`, `pg_catalog`, `materialized` or `staging`. The connection must be a `managed` DuckLake connection with a storage destination over the same catalog, matched as [its build](connections.md#a-managed-connection-writes-with-its-destinations-credentials) matches one; otherwise the load fails, `ingest-landing-invalid`, naming what is missing: the managed connection, the destination, or a `destinationSchema` that is unset, `main` or a schema the connection reads |
| Tool key | exactly one: a note with no `dlt=`, or with `dbt=` too, fails the load, `pipeline-invalid` ([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)). A `dlt=` that is not exactly `<sync>.<stream>`, has a stream name outside `^[a-z_][a-z0-9_]{0,62}$`, or differs from the root's handle fails it, `pipeline-invalid` |
| Notebook | `#(pipeline) dlt=` in a `.malloynb` cell, where it is never read, fails the load, `pipeline-invalid` |
| Keys | `freshness.window=`, resolved as an extract's ([the build plan](extracts.md#the-build-plan)), and `freshness.max=`, from the tag only; with no max, twice the window ([freshness](freshness.md#5-open-decisions), Decision 12). One that is not a duration fails the load, `pipeline-invalid`. Every other key fails it, `pipeline-unknown-key`: `into`, `refresh`, `watermark`, `merge_key`, `lookback`, `mode`, `key`, `cursor`, `lag`, `floor` and `freshness.fallback` among them |
| The sync | a handle naming a sync the package's environment lacks fails the load, `ingest-sync-unknown`: the load reads the environment's syncs, whose plan applies before packages load; one naming a stream the source lacks fails at run time, `ingest-stream-unknown`. A package may name any sync of its environment; what it writes is the landing's, the root's managed connection, which is the bar a host checks |
| One declaration per handle | a second source of one package declaring the same handle, on any connection, fails the load, `ingest-handle-duplicate`: one package never pulls one stream into two landings |
| Types | [inputs §9](inputs.md#9-decided-and-open), item 2's mapping, with dlt's `timezone` hint false for `timestamp` and true for `timestamptz` |
| Declared columns | checked at load from the compiled type: a reserved column name or one that is not an identifier, more than 300 fields, or, where the source's catalog is known at load, a type without the stream's key or cursor fails the load, `ingest-type-invalid` |
| Type check | each staged range: a declared column never sent, nullability (every declared column is nullable until `type:` can say otherwise, Malloy ask 3; a NULL key still fails), and a value that doesn't fit. A failure fails its range, `ingest-type-mismatch`, and §5's commit rule applies ([inputs §4](inputs.md#4-the-binding-check), "A provider that writes a table checks before it commits"). The backstop for a key or cursor the load could not see is the child's plan-time `TYPE_MISMATCH`, before any source call, as `ingest-type-mismatch`, which does not park. At load, inputs' check, with `detail.contractOrigin: declared`, and never `load-type-field-precision`, since the hints map `number` to `double` ([inputs §9](inputs.md#9-decided-and-open), item 6) |
| Merge key | a delta applies through the extract's own apply (`extract_delta.ts:235`, `commitDelta`), with no new merge. Before it, the ingest's staged copy keeps one row per key, the last the source returned, and drops a row whose cursor is older than the head generation's row for that key, as admin loads do (`storage_table_load.ts:1379-1395`), one head join per delta. A NULL key fails its range, `ingest-merge-key-null`, and §5's commit rule applies; nothing reseeds, unlike an extract ([incremental extracts](extracts.md#incremental-extracts), "The merge-key check") |
| Type changes | an added field is a new column in the next delta; a removed one stays as a column readers stop seeing; a retyped one takes a full generation from the chain's copy. Older versions read the chain too: a new generation that fails an older version's type, because a column was dropped or retyped, is not bound for that version, which keeps its last satisfying generation until its bound expires ([inputs §5](inputs.md#5-serving-and-refusal)) |
| Binding | step 2 resolves the handle to the ingest's address, and the rename reads the bound generation (§3, §7). Its binding record names provider `package` and the bound generation as its relation, and a host's [push](inputs.md#the-binding-record) sends no `target` for it, since that table changes every build. `load-virtual-source-unbound` never applies to an ingest's handle ([inputs Appendix A](inputs.md#appendix-a-codes-and-warnings)) |
| Refusal | inputs' refusal provider ([inputs §5](inputs.md#5-serving-and-refusal)) |
| Readers | before the first build 409 `SOURCE_REFUSED` with `load-table-unbuilt` ([inputs §5](inputs.md#5-serving-and-refusal)); past its bound, 409 `SOURCE_REFUSED` with `load-table-expired`, never retried on another replica ([inputs §5](inputs.md#5-serving-and-refusal), "Expiry is a contract break"; [freshness §2.1](freshness.md#21-the-keys-and-a-tables-states)) |
| Stored readers | refused, `extract_reader_stored`, as an extract's are ([extracts](extracts.md#stored-tables-over-an-extract)) |
| Across packages | reads on ice ([inputs §3](inputs.md#the-resolution-order)); two packages ingesting one stream each pull, and status warns `ingest-pulled-twice`, live, never at load (D17) |
| Read scope | an ingest's tables are read only through its own package's `#(pipeline)` source, at the snapshot its binding names; model text naming one any other way, from another package included, is refused, `extract-read-out-of-scope` ([extracts](extracts.md#what-model-text-reads-in-a-destinations-schema)). That rule names only a package's own extracts, so as written it refuses this read too (§11) |
| Flag | each file that writes `type:`, `::` or `.virtual(` needs `##! experimental.virtual_source` until Malloy graduates them ([inputs Appendix D](inputs.md#appendix-d-publisher-work-and-malloy-asks), Malloy asks 4 and 5) |

## Appendix D. Contract fields

**The plan entry** is the [shared shape](materialization-architecture.md#plan) of the pipeline origin kind
([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)). Every name below is pending.

| Field | Value |
|---|---|
| v0 `PersistSourcePlan.origin`; v1 `kind`, which `StoredKind` gains | `pipeline` |
| `runner` | `dlt` |
| `mechanism` (v1) | `extract`, the generational, never-live one; `api-doc.v1.yaml`'s description of it widens to a pipeline entry |
| `neverLive` | `true`, from its fixed `refuse` fallback ([materialization architecture](materialization-architecture.md#removed), Divergence 2) |
| `dlt` | `{handle, sync, stream, address, destination}`; v1 names the last `destinationName` |
| `connectionName`, `columns`, `sourceEntityId`, `reads`, `freshness` | the landing connection, the type's fields, the address, `[]`, the resolved window and bound |

It has no `extract` block and no `sql`. v0 requires `sql` today (`api-doc.yaml:13697`), so it leaves `required`,
which changes v0 clients' generated code.

**v0, an exception to [its freeze](publisher-v1.md#what-10-promises)** (§11): `sql` optional, the new kind, `runner` and `dlt` (plan entry and status row), and the run options. Only a package that declares the experimental `#(pipeline) dlt=`
emits them, so a v0 client that rejects an unknown enum value meets one only from a package that opted in.

**The instruction** carries the top-level `generation` and `reseed`
([materialization architecture](materialization-architecture.md#removed), Divergence 3), and under `dlt`:
- `mode`, a full generation or a delta, and `base {generation, entry}`, what a delta builds on;
- `maxDroppedRows` and an optional repair `interval {from, to}`, from the run's `sources` (§9);
- an optional `importFrom {address, snapshot}`, set only by a host: for a handle the previous version bound
  elsewhere, or a table the host names (D16).

**The manifest entry** is an extract's ([manifest entries](extracts.md#manifest-entries)), with the top-level
`generation` and a table `<address>__g<n>`, plus under `dlt`: `base`; `importedFrom {address, snapshot}` on an
imported generation 1 (D16) or a broken chain's copy; and on a prefix commit `failureCode` and `definitionRevision`.
`failures` names only sources that built nothing.

**The commit's snapshot tag** holds the address, the generation, the boundary (the end of the last range committed
in order, §6), the stream's cursor, key and mode as the source code gave them, that code's identity (the sources
copy's sha256, or a built-in's `sourceVersion`; shown on status), and the
source account the child reports (`planned.sourceAccount`). A different account, or none where the tag has one,
refuses the commit, `ingest-source-account-changed`; an account where the tag has none is recorded, and a reseed
accepts any. `dataAsOf` is `max(base's dataAsOf, the to of the last range committed in order)`, so a repair never
moves it back.

**The status row** is a `serveVerdicts` row, on v0's per-package `GET …/packages/{p}/status` and in v1, carrying what
every row carries ([materialization architecture](materialization-architecture.md#open-decisions), Decision 3) and
`dlt { sourceVersion, sourceDigest, sourceAccount, parked }`, with the proposed `skipped` (§7); `parked` is
`serveVerdicts[].dlt.parked` in both. The v1 row keeps `extract`, the generational binding state (`state`,
`generation`, `manifestGeneration`): on a status row `extract` means that state, while on the plan entry, instruction
and manifest entry it means the `#(extract)` build spec, which an ingest lacks. v0's `/api/v0/status` keeps an
`extracts[]` row for an ingest with `target`, `modelPath`, `address` and `state` (required), `physicalTableName` and
`generation` while bound, `manifestGeneration`, `runner: "dlt"` and a `dlt` block, without `parked`. Before
its first build its state is `awaiting_build`. A parked row-drop adds `{wouldDrop, headRows, allowance}`. When it is next
due and why a refresh was skipped are every table's ([freshness §3.3](freshness.md#33-triggers-windows-or-a-schedule-never-both)).

**One owner per fact:**

| Fact | Owner | Stored in |
|---|---|---|
| streams, type, window, landing | the package | the model |
| source, settings, secret | the sync | the environment's `syncs`; behind a host, the host's record of it, pushed with the environment |
| a stream's key, cursor and mode | the source code: the `-dlt` image or `sync.sourcesDir` | recorded per chain in the snapshot tag |
| rows, boundary | the build | the chain's table and its snapshot tag |
| the source account, the source code's identity | the tag | the snapshot tag |
| which generation serves, `dataAsOf` | the host | the manifest |
| what each handle is bound to, and why | the runtime | the binding record ([inputs §3](inputs.md#the-binding-record)) |
| the run's outcome | the host | the run record |
| parked, and why | the build | `dlt.parked` on the status row, from the run record |

## Appendix E. Progress policies

| Policy | dlt's mode | Each run | For |
|---|---|---|---|
| `cursor` | merge, windowed by `initial_value` and `end_value`; needs a key | a delta from the boundary less the lag | updated-time filters, created-time logs (payment charges, where a change after creation is never reread), time-ordered feeds |
| `none` | replace | a full generation from the source, one range, under the row-drop guard | full refreshes; objects with no updated filter; Stripe's replace stream, picked by handle when refunds and disputes must show |

**Deriving an interval.**
1. The boundary is the base's `dataAsOf` (§6), none on a full generation from the source, and never past `asOf`, so a
   future-stamped row can't stall a stream.
2. The interval runs from the boundary less the lag (the incremental's `lag`, else an hour: `dlt_sync.py:67`), or from
   the floor (`dlt_sync.py:68`), to `asOf`, half-open.
3. An explicit interval must start at or before the boundary (the base tag's, read at build), or the build fails
   before the child starts, `ingest-interval-leaves-gap`; an end past `asOf` is clipped. It is cut by its own span.
4. Bounds are RFC 3339 UTC in whole seconds, or integer unix seconds, by the cursor's type.

A repair interval fetches a late row below the lag, and splits a range too large to finish.

## Appendix F. The dlt child's contract

**What every pipeline child shares is [external pipelines](external-pipelines.md#2-the-child-contract)':** transport,
framing, secrets, identity, cancel, no free text, exit, redaction and where a child runs. This appendix holds only
what is dlt's own, inside that envelope.

**The command.** `sync.command`, unset by default, starts the child, recommended `uv run
skills/dlt-sync/scripts/dlt_sync.py sync`. `sync.sourcesDir`, an environment variable or flag only, is the operator's
directory of sources (§8). `sync.command` set on Windows refuses startup; a work directory Publisher cannot use makes
every run `ingest-child-unavailable`. One child runs at a time per Publisher process.

| Request field (`RunInput`) | Meaning |
|---|---|
| `runId`, `asOf`, `protocol` | the host's run id; its clock at run start, after which no interval ends; the dlt contract's version |
| `sources.dir`, `source`, `settings`, `secrets` | the host's per-run copy of `sync.sourcesDir`, the whole directory (no `.dlt/secrets.toml`, no symlinks, at most 50 MiB), which `source` must resolve inside; `<name>.py:<fn>`, or `builtin:<name>` resolved inside the `-dlt` image (§8); its parameters; each secret by the environment variable that holds it, never by value |
| `staging` | `{dir, maxBytes}`, one per (run, sync), made by the host before the request, `maxBytes` from `sync.stagingMaxBytes` (default 20 GiB; past it, `ingest-staging-full`, Appendix G). It counts everything under the staging directory, a URL download as it is written. `sync.workDir` holds three trees: `sources/` (2750, the per-run copy, read-only to the child), `staging/` (3770, sticky) and `host/` (0700, the parent's only) |
| `streams[].name`, `.type` | the stream; the type's top-level fields `{name, type}` in Malloy's names, which the child hints and stages |
| `streams[].cursor`, `.key` | from the base snapshot's tag; null on a full generation from the source |
| `streams[].boundary`, `.interval` | the base snapshot's boundary, or null; `{from, to}` for a repair, or null |
| `streams[].cursorType` | the cursor's type, which fixes the bounds' form |
| `planOnly` | the import's call: the child emits `planned`, cursor and key from its resource hints, and `finished`, pulling nothing |
| `network` | `public` when Publisher runs with `role: runner` ([build runner](build-runner.md#9-open-decisions), Decision 1), else `any`, with no setting of its own |

| Event `type` (names pending, [Decision 3](external-pipelines.md#7-open-decisions)) | Fields | Meaning |
|---|---|---|
| `started` | `protocol` | the shared first event, with the version check: another version is `ingest-child-unavailable` |
| `planned` | `stream`, `mode`, `cursor`, `key`, `ranges[{range, from, to}]`, `sourceAccount` and `sourceVersion` (optional) | the stream's plan, a pure function of the request; `sourceAccount` and `sourceVersion` name the account the credential reaches and a built-in's version (Appendix D) |
| `range_complete` | `stream`, `range`, `from`, `to`, `objects[{path, rows, bytes}]` | the range is staged as Parquet |
| `stream_failed` | `stream`, `range`, `code` | the stream ends; an open set: `CREDENTIAL_REJECTED`, `SOURCE_ERROR`, `STREAM_UNKNOWN`, `STREAM_TOO_LARGE`, `STAGING_FULL`, `TYPE_MISMATCH`. The host maps each to its kebab build-failure code (`ingest-credential-rejected`, `ingest-source-error`, `ingest-stream-unknown`, `ingest-stream-too-large`, `ingest-staging-full`, `ingest-type-mismatch`) under `SourceFailure.code: extract_finding` (`types.ts:81-91`; [build failure codes](materialization.md#build-failure-codes)), an unknown one to `ingest-source-error` |
| `finished` | `outcome`, and `code` when the run can't go on | the shared last event; a cancel ends `{"type":"finished","outcome":"cancelled"}`; a child that exits without it is `ingest-child-lost` |

**The built-in sources** each report `sourceAccount`. `url` has one stream, `file`, and reports a digest of its URL's
scheme, host, non-default port and path. Any `settings` URL with a query string is refused at write; a tokened URL
goes in `secrets.url`, read first. An operator's source that reports no account gets a live status warning,
`ingest-source-account-unreported`, since the account check can't fire for it.

**Rules.**
- Stateless and pure: nothing is held between runs, and a rerun of one input plans the same ranges.
- A stream's ranges run in index order, and its first failure ends it. A plan of more than one range must be keyed (the host refuses
  a `planned` that isn't, `ingest-plan-invalid`, which parks that stream while the sync's others end `ingest-child-lost`): the next run
  re-pulls from the boundary less the lag, and only the keyed merge absorbs that overlap. Every row in a range has `from <= cursor < to`,
  or a NULL cursor. For a `date` cursor, `from` is floored to its day after the lag is applied, so a row landing late on
  the boundary's day is pulled again and the keyed merge absorbs the overlap; an incremental's own `lag` on a `date`
  cursor counts days, and with none the default hour applies before the floor. A `cursor` stream with no key, of any
  cursor type, fails `TYPE_MISMATCH` before any source call (§6).
- Both sides ignore unknown fields and refuse an unknown `cursorType`; `stream_failed.code` is open; `source` is
  opaque to the host.
- **Types.** The child stages a value only when it converts to the declared type without loss, and otherwise
  fails the stream `TYPE_MISMATCH`. So it refuses, for example, an integer as a `boolean`, a datetime or an
  integer as a `date`, a number above 2^53 as a `number`, and a boolean as a `number`.
- **The child's environment is an allowlist in every role,** never Publisher's, plus the variables holding its own
  sync's secrets: no cloud credentials and no other sync's secrets.
- **No message.** A dlt code carries no text: the host writes a fixed string per code, since a source's error text
  can carry signed URLs and source rows.
- **What a killed child leaves** ([external pipelines](external-pipelines.md#7-open-decisions), Decision 2): nothing
  past the last commit. The host removes the run's `staging.dir`, and the next build takes the next number.
- **Write confinement** (Decision 4 there): the child holds no lake credential and writes only its `staging.dir`,
  bounded by `staging.maxBytes`; the host checks and commits.
- **The network guard.** Under `network: public` the child connects only to a public address: `is_global`, no
  multicast, ISATAP refused, and every IPv6 form that carries an IPv4 address (mapped, NAT64, 6to4,
  v4-compatible) judged by the address it carries. It resolves once, connects to the resolved
  address, and re-checks each redirect. Under either network it refuses link-local and cloud metadata addresses. In a build runner it is defense in depth behind the host's network boundary
  ([build runner §6](build-runner.md#6-isolation)); it covers Python sockets, not a native driver's own.
- Staging is group read-write and setgid. Stream names are checked against the request, never interpolated into a path; the host moves each
  staged object into a host-only directory before checking it (a second open by path would defeat `O_NOFOLLOW`), then
  checks it lies inside `staging.dir`, or the range fails.

## Appendix G. Failure edges

| Edge | Failure | Handling |
|---|---|---|
| Package load | a declaration finding, a sync the environment lacks, or a landing that is not a managed connection with a destination and a valid `destinationSchema` | the load fails (Appendix C) |
| Package load, a check | the bound generation fails the type | `load-type-field-*`; the handle is refused (Appendix C) |
| Run start | the sync was deleted after the package loaded | `ingest-sync-unknown`; the run fails for that ingest |
| Host, before a build | its origin fails the contract: the chain's copy, or a type without the stream's key or cursor | the build fails before it reads; the serving generation keeps serving ([inputs §4](inputs.md#4-the-binding-check)) |
| Host to child, at start | the command is missing or speaks another protocol | `ingest-child-unavailable`; nothing staged; other sources build |
| Child, mid-run | it exits without `finished`, or writes a line that is not a known event | `ingest-child-lost`, or `pipeline-protocol-error` ([external pipelines §2](external-pipelines.md#2-the-child-contract)); §5's commit rule applies |
| Child, a hung run | it neither finishes nor exits | behind a host, the host's maximum run duration ends it ([build runner](build-runner.md#9-open-decisions), Decision 5). Standalone, as a hung extract query, only a cancel ends it, and until then it holds the one-child gate |
| Child to source | a refused credential, an API error, an unknown stream, a stream too large to stage | `ingest-credential-rejected` (parks), `ingest-source-error`, `ingest-stream-unknown` or `ingest-stream-too-large` (parks); other streams go on |
| Host, before a run | the copy of `sync.sourcesDir` passes 50 MiB | `ingest-sources-too-large`; nothing is pulled |
| Child, mid-run | staging passes `sync.stagingMaxBytes` (`STAGING_FULL`) | `ingest-staging-full`. When the stream alone overflowed, judged by its own staged bytes, a full generation over an existing head, or a replace stream's even on its first build, parks: "a full generation of `<stream>` stages more than `sync.stagingMaxBytes` (N) in one run; raise it, then run the source by name"; a delta parks when nothing committed. A first build with no head commits its prefix and continues on the next run. Otherwise it backs off |
| Host, at commit | the child reports another `sourceAccount` than the chain's tag | `ingest-source-account-changed`, refused before it commits, and the ingest parks; a reseed accepts the new account |
| Host, before commit | a staged range breaks the type, has a NULL key, or names a path outside staging | `ingest-type-mismatch`, `ingest-merge-key-null` or `ingest-path-outside-staging`; §5's commit rule applies; never a reseed |
| Host, a full generation from the source | it would drop past the allowance, or is empty over rows | `ingest-row-drop-guard`, refused before it commits, parked; a run whose `maxDroppedRows` covers the drop commits it |
| Host, at commit or on a broken chain | another build committed; a head mismatch, a missing base snapshot or an unconfirmed commit | `extract-build-conflict`; or, in any run, N+1 copies the head at its tagged snapshot, pulling nothing, and lifts no park; an order's `interval` is left to a retry, as `ingest-interval-not-applied`. An unreadable head parks as `ingest-chain-head-missing` until a reseed ([building a generation](extracts.md#building-a-generation), [incremental extracts](extracts.md#incremental-extracts)) |
| A cancel | the run is cancelled | the shared cancel ([external pipelines §2](external-pipelines.md#2-the-child-contract)), ending in `finished` with `outcome: "cancelled"`; the build checks its own cancel before committing, so a cancelled run commits nothing |
| Host restart, a lost build runner | a run was live | as a killed child (Appendix F) |

## Appendix H. The worked example and its test

One sync, one ingest, a named query, a chained extract and a test. The sync is `shop`, declared beside `lake` as the Summary's is; its source, `shop.py:shop`, is the operator's file in
`sync.sourcesDir`, outside the package (§8). Probed on Malloy 0.0.442 with an in-memory DuckDB
connection `lake` holding the fixture, so the probe covers Malloy's type check only, not a build: bound, `revenue` is 42.5; `lake.table('shop.orders')::OrdersT` passes with
`created_at :: timestamptz` and fails with `timestamp`, so the check catches a type that misstates a zoned column.

```
shop/
  publisher.json
  shop.malloy                    # the ingest and a named query over it
  reports.malloy                 # a chained extract over the ingest
  revenue.test.malloy            # a sketch in the testing design's syntax
  tests/fixtures/small_shop/
    lake.shop.orders.csv         # <connection>.<handle>
```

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

```
id,amount_cents,created_at,updated_at
o1,1000,2026-12-01T09:00:00Z,2026-12-01T09:00:00Z
o2,2050,2026-12-01T15:30:00Z,2026-12-02T08:00:00Z
o3,1200,2026-12-02T11:00:00Z,2026-12-02T11:00:00Z
```

```malloy
// revenue.test.malloy
import "shop.malloy"
import "reports.malloy"

#(test) fixtures="small_shop" expect.rows=[{ revenue=42.5 }]
query: total is revenue_total -> { select: revenue }

#(test) fixtures="small_shop" expect.rows=[{ revenue=30.5 }]
query: first_day is daily_revenue -> { where: order_day = @2026-12-01; select: revenue }
```

The arithmetic: (1000 + 2050 + 1200) / 100 = 42.50. By `created_at`'s day in UTC the first day holds `o1` and `o2`,
30.50, and the second `o3`, 12.00; `o2`'s `updated_at` moves nothing.

- **The named query lives in `shop.malloy`,** since the load skips `*.test.malloy`
  ([testing design](testing-design.md#what-malloy-does-with-test-notes-today)), so the package must load with the
  handle bound and model info must compile `revenue_total` (D19).
- **A fixture run has no copy,** so it runs an extract target's query live over the fixtures
  ([testing design §3.3](testing-design.md#33-writing-a-test)): `daily_revenue` answers from the fixture.
- **An `error`-severity test on the ingest's output** runs after the build and before the bind; a failure holds the
  new generation and the previous one keeps serving ([testing design](testing-design.md#decided), D8).

**M1's test,** `packages/server/src/service/materialization/run/ingest_build.spec.ts`, builds the ingest from a fake child that
stages the fixture as ranges, then the chained extract, and asserts through Publisher's runtime that `revenue` is 42.5
and `daily_revenue` has the two rows. It also asserts: `SOURCE_REFUSED` with `load-table-unbuilt` before the first build, and with
`load-table-expired` two hours after it, twice the window; `ingest-type-mismatch` with
`created_at :: timestamp`; `SOURCE_REFUSED` on `revenue_total`, with no statement run, once `amount_cents` is dropped
out of band, while `daily_revenue` answers from its copy; a build whose copy lacks `id` failing before it reads; a
repeated key keeping the greater cursor; a staged row older than the head's row for its key dropped; a keyless
`cursor` stream failing `TYPE_MISMATCH`; and `ingest-row-drop-guard` refusing a 500-row reseed that returns 300, then a
run with `maxDroppedRows: 200` binding.

## Appendix I. Test tiers

| Tier | Owns |
|---|---|
| Unit | interval, range and boundary rules; bound forms; the type-to-hint map; the child's type rule; tag validation |
| Contract | the child's spec, run against the command from outside; the `runner: dlt` plan entry in v0 and v1 |
| Load | each `#(pipeline) dlt=` finding; binding and pinning; a stored reader's refusal; `SOURCE_REFUSED` on a failed check |
| HTTP slice | the sync's write-only secret; a sync `source` that is a path, or a changed one, refused; `ingest-pulled-twice` and `ingest-source-account-unreported` on status |
| Integration | Publisher, the child and a local DuckLake end to end; Appendix H; a property test that any mix of runs, failures, repairs, reseeds and broken chains leaves the chain equal to the source |
| Crash matrix | a kill at each boundary of a build commits nothing past the prefix, and the next build recovers from the chain's copy |
| Browser | the Console flow |

## Appendix J. Pins and sources

| Document | Where | Pin |
|---|---|---|
| Inputs, extracts, external pipelines, binding unification, build runner, materialization architecture, freshness, testing design, materialization, the dbt roadmap | this repo's `docs/`, linked by section | main |
| The APIs, the skill, the server | `api-doc.yaml`, `api-doc.v1.yaml`, `admin-api-doc.yaml`, `skills/dlt-sync/`, `packages/server/`, `Dockerfile` | `e5eb807bb` |
| Malloy | 0.0.442, which Publisher depends on (`packages/server/package.json:91`); issues [#3216](https://github.com/malloydata/malloy/issues/3216), [#3330](https://github.com/malloydata/malloy/issues/3330) | 0.0.442 |

Short paths: under `packages/server/src/`, `routes/admin.ts` and `settings/registry/admin.ts`, and under `service/`
`catalog_admin.ts`, `connection_public_view.ts`, `model_runtime.ts`, `materialization/serve/bindings.ts`,
`materialization/run/storage_table_load.ts`, `extracts/extract_rename.ts`, `materialization/domain/key_check.ts` and
`materialization/domain/types.ts`; `dlt_sync.py` and `SKILL.md` under `skills/dlt-sync/`. dlt:
[cursor incremental](https://dlthub.com/docs/general-usage/incremental/cursor),
[lag](https://dlthub.com/docs/general-usage/incremental/lag),
[schema contracts](https://dlthub.com/docs/general-usage/schema-contracts),
[merge loading](https://dlthub.com/docs/general-usage/merge-loading).

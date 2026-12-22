<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Ingest: dlt streams into one table each

> **Status: partly shipped.** The `dlt-sync` skill ships (`check`, `run`, `reset`, #2685), with its child protocol
> contract, `docs/dlt-child-protocol.yaml`. The admin fixes it needs (#2459, 0.25.0) and the `role` setting (#2583, 0.26.3)
> ship. The environment's `syncs` field shipped in 0.27.3 (#2687), storing records nothing runs; this design removes it
> ([Appendix M](#appendix-m-removing-syncs)). dlt ingest itself is planned for 0.30.0 and is proposed here: routes,
> fields and codes of the proposed part are sketches until they are built, and a name in [Names](#names) is
> unconfirmed. This page owns what an ingest adds: the `#(pipeline) dlt=` declaration, its sources and credentials, who
> owns a landing schema, a stream's table and its commit, progress, the stop signal, what is dlt's own in the child, and
> the `dlt-sync` skill as dlt's external-run path. It cites, and does not restate,
> [external pipelines](external-pipelines.md) for the child contract and the pipeline origin kind;
> [inputs](inputs.md) for binding, providers, contracts, the binding check and refusal; [extracts](extracts.md) for
> never-live readers and their pinning; the [build runner](build-runner.md) for where a build runs; and the
> [materialization architecture](materialization-architecture.md) for the plan, instruction, run, manifest and status
> every built table shares. Where Publisher runs behind a host, this page says what Publisher does and what it asks of
> the host. Code cites are at main `461c8f839`; short paths are in [Appendix J](#appendix-j-pins-and-sources).

## Summary

**The idea.** One tag on one source declares one ingested table, whole: the source it comes from, its settings, and the
name of the credential it is pulled with. The source's `type:` is the contract its rows must meet.

```malloy
##! experimental.virtual_source
type: IssueT is { id :: number, number :: number, title :: string, state :: string, updated_at :: timestamp }

#(pipeline) dlt="github" owner="acme" repo="web" credential="github-acme" freshness.window="1h"
source: issues is lake.virtual('gh_web.issues')::IssueT extend {
  measure: open_issues is count() { where: state = 'open' }   // the bound snapshot, or a test's fixture
}

#(pipeline) dlt="url" url="https://example.com/rates.csv" freshness.window="1d"
source: rates is lake.virtual('public_data.rates')::RateT

// a source the model defines itself: dlt's declarative REST source, config only
#(pipeline) dlt="rest_api" base_url="https://api.acme.com/v1/" path="orders" data_selector="data"
#(pipeline) primary_key="id" cursor="updated_at" cursor_param="updated_since" paginator="cursor"
#(pipeline) paginator.cursor_path="meta.next" credential="acme-api" freshness.window="1h"
source: orders is lake.virtual('acme.orders')::OrderT
```

**A stream is one stable table, `<schema>.<table>`,** named once, in the root. Publisher builds it as a pipeline with
`runner: dlt`: each run pulls through the dlt child and commits each stream once, through the load primitive admin
loads use. A generation is that commit's DuckLake snapshot, and readers are pinned to it. Progress is read from the
table, so nothing a snapshot expiry removes is load-bearing. The `dlt-sync` skill is the same design's external-run
path: its `run` driver reads progress from its table and commits through admin loads.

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
    { "name": "github-acme", "hosts": ["api.github.com"], "secrets": { "token": "${GITHUB_TOKEN}" } }
  ]
}
```

**Cost.** One release (`feat(server)!`): the route goes from reserved to read, v0's `sql` leaves `required`, and
`syncs` goes. The server pieces it needs are listed once, in D1. Accepted costs: reclaim is snapshot expiry, never a
dropped table; a table's columns are the union of what its readers declare.

**Decided:** Appendix A's rows, but D12's kind-neutral stop, D13 and D19, which are proposed. **For the maintainers'
review:** §10.

**Out of scope:** dlt in Publisher's own process, whose image has no Python · transforms at extraction · change data capture · admin authentication · Python sources a deployment
installs · a host's half of the build runner · indexing · bounded standalone reclaim.

```mermaid
flowchart LR
  subgraph SKILL["External run: the dlt-sync skill"]
    CRON["cron or CI"] --> RUN["run driver"]
  end
  subgraph PUB["Publisher run: standalone, or a build runner"]
    RUNS["a package's run"] --> B["pipeline builder"]
    B -->|"request and events"| C["dlt child"]
  end
  RUN -->|"one admin load per range"| S[("a schema no package claims")]
  B -->|"one load per stream, tagged"| T[("schema.table in a claimed schema: its snapshots the generations")]
  RUN -. "max(cursor), count(*)" .-> S
  B -. "max(cursor), count(*)" .-> T
  T -->|"AT (VERSION => n)"| R["readers"]
```
*Picture 1. Only Publisher's run produces a plan entry, a manifest entry and a status row.*

## 1. Where this sits

Ingest joins Publisher's one build path. [Inputs](inputs.md) owns binding; [extracts](extracts.md) owns the never-live
reader and its pinning; [materialization](materialization.md#build-a-materialization) owns runs and the scheduler;
the [build runner](build-runner.md) owns where a build runs behind a host; [external pipelines](external-pipelines.md)
owns the child contract and the origin kind. The skill is dlt's external-run path, as [dbt §1](dbt.md#1-two-ways-a-dbt-run-reaches-publisher)
describes for dbt: an option beside the Publisher-run path, writing tables of its own.

## 2. Declaring a stream

**`#(pipeline) dlt="<source>"` sits on a source rooted at `<connection>.virtual('<schema>.<table>')::<T>`,** the
injection point inputs' provider row names. The root's handle is the table and nothing repeats it. The handle goes
through the package-provider step, new code (D19): it counts as answered elsewhere, as an extract target does, so
publish never needs the table, and it reports `load-table-unbuilt` until the first build, once its schema is readable (§3); the column check at the bound snapshot replaces the head check it skips. The root's connection is the landing: a `managed` DuckLake connection with a
storage destination over the same catalog, whose credentials the build writes with
([connections](connections.md#a-managed-connection-writes-with-its-destinations-credentials)). Otherwise the load
fails, `pipeline-landing-invalid`, naming what is missing. The note sits on the source, never the `type:`: a type
names no producer ([inputs §1](inputs.md#1-the-rule-and-its-terms)).

| Key | Rule |
|---|---|
| `dlt` | a source Publisher ships: `github`, `stripe`, `url` or `rest_api` ([Appendix L](#appendix-l-the-rest_api-source)). Another name is `pipeline-source-invalid`, which lists them |
| `stream` | optional. The stream is `stream=`, else the table's name, else the source's only stream; one the source lacks fails the load and lists its streams. So two repositories can land in one schema, as `gh.web_issues` and `gh.api_issues` |
| `credential` | names an environment credential ([§7](#7-execution-and-security)); optional when the source needs no secret |
| the source's settings | flat keys (`owner`, `repo`), a nested one dotted (`options.header=false`), checked against the source's manifest: an unknown key is `pipeline-unknown-key` and lists the settings |
| `freshness.window`, `freshness.max` | resolved as an extract's, from the note; with no max, the bound is twice the window ([freshness](freshness.md#5-open-decisions), Decision 12) |

`dlt`, `dbt`, `stream`, `credential`, `freshness.*` and, held for later, `refresh`, `tests` and `cadence` are reserved:
the source registry refuses a source that declares one as a setting, so flat keys cannot collide. Every string value
is quoted ([Appendix C](#appendix-c-declaration-rules)).

**The manifest** says each source's settings, secrets and streams. It is a JSON file generated at build and shipped in
the server, whose image has no Python, so a load checks a tag and lists what a source takes with no pull.

**Nothing else is the author's.** Mode, key, cursor, lag and floor are the dlt resource's hints; for `rest_api` the
model is the source, so `primary_key` present means merge and absent means replace. A pipeline's fallback resolves to
`refuse`, fixed, as an extract's and a dbt output's do ([freshness](freshness.md#5-open-decisions), Decisions 6 and
13): a pipeline output is never live. So `neverLive` derives from it, and `freshness.fallback` on the note is an
unknown key.

**The type is the declared contract and the field list,** and is required. Its columns become dlt's column hints under
`data_type: "freeze"`, so a value that doesn't fit fails its range rather than landing in a variant column
([inputs §9](inputs.md#9-decided-and-open), item 2). Only declared fields are pulled. Ids that may exceed 2^53 and
exact money are declared `string` (item 5). The skill's `check` pulls a bounded window and prints the `type:`, the tag
and the source line to paste ([§6](#6-the-skill-dlts-external-run-path)).

## 3. The stream's table

**One stable table per declaration, in a schema one package owns.** The builder marks each table right after its
commit, as main marks a build's tables ([whose table it is](materialization.md#whose-table-it-is)); the mark stays
main's write guard, and admin writes into a claimed schema, a compaction aside, are refused as a destination's are
(`SCHEMA_IS_DESTINATION`).

**A schema is claimed at its first pull, by whoever plans that pull** (D17); a publish only reads. The claim is one
record, `(environment, catalog, schema) → package`; it keys the catalog because two connections can attach one. It is
**live** while the package's latest version declares a pipeline into the schema and void otherwise, so publishing
without the tag, a delete or a rollback past the tag releases the schema with no code of its own. One function admits a
claim, under one lock:

| The schema | Outcome |
|---|---|
| does not exist | created and claimed |
| is claimed by this package | nothing to do |
| has a void claim | taken over |
| is unclaimed and holds only tables a pipeline built in this environment | claimed |
| has another package's live claim | refused, `pipeline-owned-elsewhere`, naming the owner |
| is unclaimed and holds any other table, or backs a storage destination | refused, `pipeline-landing-invalid` |

- **A publish checks and claims nothing.** It fails on the last two rows, and with `pipeline-owned-elsewhere` when
  another live package on this server declares the schema.
- **A config or boot load reads only the claim.** One held elsewhere refuses that source alone, so a restart
  never fails a package that loaded before.
- **Publisher's own planner claims,** in its scheduler or a run without `buildInstructions`: it creates the schema,
  reopens the landing connections and derives the plan again. A refused claim fails that entry with the row's code. A
  claimed schema needs no `readableSchemas` entry ([what the storage credential
  reaches](ducklake.md#what-the-storage-credential-reaches)).
- **One version pulls,** the owning package's latest (`ingest-version-not-latest`). Every other version reads what it
  built, or answers `load-table-unbuilt`.
- **After a takeover,** a run Publisher planned for the old owner commits nothing: the builder reads the claim under the
  table's lock and drops the staged rows, `ingest-claim-lost`.
- **A run with `buildInstructions` takes and checks no claim:** the instruction is the host's decision. So behind a host,
  where the scheduler is [never on](materialization.md#the-standalone-scheduler), Publisher holds none and needs no
  setting. The host creates the schema, then lists it in `readableSchemas`, and cancels the old owner's runs at a
  takeover.
- **A landing schema that is not readable yet refuses its source alone,** `pipeline-landing-unreadable`, until the first
  pull claims it or the host lists it. The plan, a dry run's included, keeps the entry in `sources`, with
  `landing {connection, schema, readable: false}`, beside its `refusedSources` one; main allows both only for a rollup.
- **That refusal clears with no reload.** Main derives a plan again in place after a connection edit, unless the
  connection's `fingerprint` is unchanged, and before a manifest bind or an instructed run, but there only for a refusal
  `container_not_found`. This one joins that check, asked of the reopened connection: a schema in the catalog can still
  be unreadable.

**Costs.** Two packages that first publish at once can both succeed, and the first pull wins, not config order. Until a
claim exists, so always behind a host, the admin write guard does not cover the schema; a table made there before the
first pull makes the claim refuse.

**A generation is its commit's snapshot.** The commit's load record gains a `pipeline` member, `{run, digest}`, and
the manifest entry's `generation` and top-level `snapshot` are both the commit's DuckLake snapshot (Appendix D); the
instruction never carries it (E2). Readers are pinned to that snapshot, `<schema>.<table> AT (VERSION => n)`, by the per-statement
rename an extract's readers use, until binding unification's P2 relation map takes the pin over ([binding
unification](binding-unification-design.md)). It is distinct from the binding push's `generation` (reported as
`appliedGeneration`) ([the binding record](inputs.md#the-binding-record)).

**Binding is inputs'** (§2, D19), and a new generation is no rebind ([inputs
§3](inputs.md#3-resolution-and-binding)). The binding record's relation is the bound snapshot, derived from the bound manifest; a host's push sends no `target`
for it ([the binding record](inputs.md#the-binding-record)). A plain `lake.table('<schema>.<table>')::T` with no note
reads the table by path: in the owning package it shares the declaration's handle, refused flag ([inputs
§9](inputs.md#9-decided-and-open), item 25) and binding, so it is pinned too; elsewhere it reads the head, unpinned.

## 4. Building a stream

**One builder node per (run, group) in the run walk,** a group being the entries one child pulls (§7): one more
builder, with no pass of its own ([materialization architecture](materialization-architecture.md#run)). A
chained table in the same run orders after it.

**The base comes from the lake.** Before the pull the builder reads `max(cursor)`, finite and capped by the run's
clock, and the exact `count(*)` from the table at head, with the watermark rules an incremental extract uses
(`finiteMaxSql`, `markCap`), and the previous generation from the newest commit with a `pipeline` load record. A missing table means a first build.
The instruction states intent only (`reseed`, `maxDroppedRows`), and the manifest reports the generation (E2).

**The commit is the load primitive.** One `mergeIntoTable` per stream per run, under the admin table lock, so a build
and an admin load of one table never interleave, writing a `pipeline` member into its load record with the build as
author. A `cursor` stream merges by key with its cursor, over every checked range in order; a `none` stream replaces.
The row allowance is `max(100, floor(rows before / 5))`, or the run's `maxDroppedRows`. A keyed replace passes it as
the load's own `maxDeletedRows`, which counts keys that leave and an edit as replaced; a keyless replace takes the
builder's net-shrink check, rows before less rows staged, and then sends the whole table as its limit, since an absent
limit is 0 and Publisher counts an edited row of a keyless table as one deleted and one inserted. A pull
that stages no rows follows the same allowance: a merge loads nothing, and a replace over the allowance is refused,
while one within it empties the table, by a load of one object of no rows typed as the table. A reseed is a guarded replace from a full pull,
and a pipeline reseeds only when `sourceNames` or its own instruction names it.

**A settings change stops the stream.** Merging a new repository's rows into the old one's table would be silent, so
each commit's load record keeps `digest`, the sha256 of the canonical JSON of `{source, stream, settings}`, and a run
whose digest differs fails the entry, `ingest-settings-changed`, `retryable: false`, until a reseed that names the
source; readers keep the rows already there. The credential, freshness, the type and the source's code are not in it.
A publish warns when the new plan's source, stream or settings differ from the serving plan's; it reads no lake, and
the run's stop is the authority. A new table name needs no reseed.

**Never a partial range.** The first failed range ends its stream; a merge commits the checked ranges before it, and a
replace commits whole or not at all. A cancel commits nothing further. Every load refusal maps to a code (Appendix G).
The manifest entry's `dataAsOf` reports the data's as-of as a build fact: `asOf`, the run's start, when the entry
fully committed, even when a sibling stream failed ([freshness](freshness.md#5-open-decisions), Decision 10), and its
last committed range's end when partial. A run that pulls
nothing new commits nothing, as main's no-op load does (`LoadNoOp`), and its entry carries the previous generation
with this run's `dataAsOf`, which is no rebind.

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
  H-->>H: manifest entry: generation (the snapshot), dataAsOf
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
- **No reclaim drops a pipeline table,** unlike an extract generation (`table_ledger.ts`), since its data cannot be rebuilt; only its snapshots no bound version reads expire. Deleting the owning package or its last version leaves
  the table and its mark, for the package that next claims the schema (§3).

## 6. The skill: dlt's external-run path

Publisher's `skills/dlt-sync/` is the external-run path: `run` is a writer of its own table through the builder's
primitive (Appendix B). It reads progress from the table, keeps no state of its own, and sends one admin load per range
under an `Idempotency-Key`; it holds a lock per schema on its own machine.
`run` checks once that its serving connection reads the catalog it writes.

`run` is the permanent path for a Python source you own. It writes a schema only while no package claims it, and a
schema it filled is not claimable (§3): to move such a table to `#(pipeline)`, declare it in a new schema, or `reset`
the skill's first. A package reads the skill's table as `lake.table('<schema>.<table>')::T`, once `run` has built it.

**`check` is how a declaration starts.** `manifest` prints a source's settings and streams with no pull; `check` pulls a
bounded window and prints each stream's `type:` block, tag and source line, ready to paste. It prints names and types,
never a row; a column name can itself be data, so treat the output like the data it came from. There is no preview API:
behind a host, the author runs the same `check` where they author.

The guard, the row cap and the progress rules live in two places by design, the builder's and the skill's. The skill's
side is the one that moves: the replace guard, the allowance and the net-shrink check go into the admin load, which
evaluates them in the load's own transaction, so a concurrent writer cannot slip between the count and the load and
the two paths share one implementation.

## 7. Execution and security

**Publisher runs `dlt.command` as a [pipeline child](external-pipelines.md#2-the-child-contract),** one per group of a
run's plan entries with equal source, settings and credential; two entries that ask for one stream are two groups.
Unset, ingests fail `ingest-child-unavailable`. The settings are `dlt.command`, `dlt.workDir` (where a run's staging
lives) and `dlt.stagingMaxBytes`, launch-only: an environment variable (`PUBLISHER_DLT_*`) or a flag (`--dlt-*`), never
config, REST or a push. Behind a host, a build runner is that Publisher, started with `role: build`
(`serve | build | admin`), shipped in 0.26.3 (#2583; D1).

**Whose code runs:** Publisher's own sources, in the `-dlt` image; never a package's, and no loose file. A source the
shipped ones don't cover is `rest_api` config, or the skill's `run`.

**A credential** is an entry of the environment's `credentials`: a `name` (a DNS label), 1 to 10 exact `hosts`,
optional `headers`, and write-only named `secrets`. A source with one secret takes a credential's only secret whatever
its key; one with several takes them by name. The child gets each as a `DLT_SECRET_<n>` variable, named in the request.
Anyone who can publish a package may name any credential of its environment, so `hosts` is the bound.

**A secret is sent only to its credential's `hosts`, over verified TLS,** though a model may choose the address:

- **At load,** an address in the tag must be on one of the credential's `hosts`, and a `credential_header` in its
  `headers`, else `pipeline-credential-invalid`.
- **At run,** a check in the child's HTTP session refuses a request to another host, plain `http` with a credential in
  play, and a redirect to another host: `ingest-credential-host-refused`, naming the host, never the URL. It stops a
  wrong address, a redirect and a next link, not hostile code, and every source is Publisher's own.
- **Behind a host with a credential proxy,** both, and the child never holds the secret: the value it is given is a placeholder the proxy swaps in on a request to a bound host; how the child reaches it is Appendix F's egress
  proxy. Publisher passes a secret's value unread, so nothing in
  it changes. Where that proxy fills only headers, a secret that is itself an address (`url`'s secret form) does not work, so the
  host refuses it.

The socket guard is not that check: it sees an address and a port, not a host (Appendix F).

**Behind a host,** the child's isolation is the build runner's
([build runner Decision 4](build-runner.md#9-open-decisions)). The hosted realization, a relay and a supervisor,
is a proposal in [external pipelines §5](external-pipelines.md#5-where-a-child-runs).

## 8. API and status

| Surface | Does |
|---|---|
| `credentials` | an environment field, in config and the environment push: `name`, `hosts`, `headers`, write-only `secrets`, held in the `secrets` table, `withheldFields` included ([connections](connections.md#credentials-in-api-responses)). A list, not a connection type, because a connection is what model text reads through. A write is gated as a connection's is: omitting `secrets` keeps them, a key replaces that one, `null` clears. Removing a credential is accepted: a loaded package keeps serving, its next pull fails `ingest-credential-missing` and its next load `pipeline-credential-invalid` |
| `POST …/packages/{p}/materializations` | the run route's `reseed`, which a pipeline takes only when `sourceNames` or its instruction names it, since a full re-pull could quietly drop history; and a new `sources` field, `{<key>: {maxDroppedRows}}`, which never selects |
| `GET /api/v0/status`, `GET …/packages/{p}/status` | the ingest's `extracts[]` and `serveVerdicts` rows (Appendix D) |
| `GET …/versions/{v}/inputs` | the handle's provider, verdict and `dataAsOf` ([inputs §7](inputs.md#7-the-read)) |

## 9. Delivery

| Step | A user can | Proved by |
|---|---|---|
| The skill | run a source into one table per stream, resume after a snapshot expiry, and paste `check`'s output into a model | the skill's suites and a run against a real Publisher (Appendix I) |
| The declaration | publish `#(pipeline) dlt=` and `credentials`, and hear a wrong setting, credential or owner at publish; `syncs` is gone | the load tier; the migration and a 0.28 start against the migrated store |
| The builder | have Publisher build it, test the model | Appendix H; unit, load and Postgres integration tiers |
| Readers and status | read the bound snapshot, see the row, keep bound snapshots through cleanup | the retention test (Appendix I) |
| The relay, the supervisor and the host's expiry list | run the child in its own container behind a host; hosted ingest needs expiry lists first, since a replace keeps a full table copy per run | the `-dlt` image smoke test; the retention test |

## 10. Open questions, for the maintainers' review

1. **A2: one stable table per stream** (decided, [materialization architecture](materialization-architecture.md#open-decisions)
   Decision 2). [Binding unification](binding-unification-design.md) K-E leaves the physical write to each mechanism.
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
7. **D13 and D19.** Publisher starting the child by `dlt.command`, and the change to main's inputs check so a
   `virtual()` pipeline handle takes the package-provider step.
8. **D17: a second package's publish is refused.** Main's rule for other tables refuses the source alone.

**Proposals on the shared pages,** each under its decision there: Divergence 8 (no reclaim drops a pipeline table) and a kind-neutral stop on `retryable: false`; [inputs](inputs.md#ownership)' owner named by the schema's claim; the manifest entry's top-level `snapshot`, which changes
an extract's entries too, with `extract.snapshot` as the alias; [annotation rules §4](annotation-rules.md#4-suffix-to-outcome) listing Appendix C's two suffix-less codes once they ship; [build runner](build-runner.md#9-open-decisions) Decisions 4 to 6; and [external pipelines
§5](external-pipelines.md#5-where-a-child-runs)'s hosted realization. dlt's answers to [external
pipelines](external-pipelines.md#7-open-decisions) Decisions 2 and 4 are in Appendix F.

## Appendix A. Decisions

The table, the commit, the row guard, pinning and the settings change are §3 and §4, decided as written there.

| # | Decision | Chosen, and why |
|---|---|---|
| D1 | What lands | One release, in §9's stages, each with its own proof. Its stages carry the server pieces: `mergeIntoTable` writes a `pipeline` member into its load record, with the build as author (main writes every load as `publisher-admin`), and cleanup's tagged set spares it; reclaim spares a pipeline table, and the package drop route refuses one while its schema is claimed; and the snapshot delete takes an explicit list. The `role` setting shipped in 0.26.3 (#2583) |
| D12 | Stop and cadence | §5: `retryable: false` stops a scheduler, kind-neutral (proposed). Standalone the stop lives in the scheduler's memory, keyed (environment, package, source), never the handle, and clears on a change to `credentials`, a new package version, or a run naming the source; a restart forgets it, at the cost of one more failing attempt. A host derives it the same way, from the manifests it receives. |
| D13 | Execution (proposed) | Publisher starts the child by `dlt.command`, as an external-pipelines child; whether it runs only in a build runner is [build runner](build-runner.md#9-open-decisions) Decision 4 |
| D17 | One owning package per schema | Claimed at its first pull (§3), with no author input or release event. Rejected: at the publish, since a host decides its own; per table, by the built table's mark, since a second package would find out only at run time; and an owner field somebody edits |
| D19 | What inputs needs (proposed) | The handle goes through the package-provider step, new code since main binds runtime-only (`binding_record.ts`), as §2 says; its binding reason is `provider`, and it is pinned through the existing extract-bound rename. Main's inputs check, which resolves a `virtual()` handle at head and reports a missing table as `load-table-missing`, changes to take that step |
| D20 | Flat settings beside reserved keys | A closed reserved list the registry enforces (§2); a prefix (`with.owner=`) would cost every author, forever, to avoid a collision the registry can refuse once |
| D23 | Custom sources | `rest_api` config (Appendix L). Python sources, as installed distributions, are a later release: they need a second manifest, and an answer for HTTP stacks §7's check does not see |

## Appendix B. The skill's `run` driver

`uv run dlt_sync.py run <file.py>:<source>`.

- **Progress, one read per stream:** `SELECT max(c) FILTER (WHERE isfinite(c) AND c <= <cap>), count(*) FROM
  <schema>.<table>` through the serving `sqlQuery` route, with the builder's cap rule. Not the admin table read's
  `rowCount`, which is an estimate after a delete, and not a load's `cursorMax`, which covers only the rows that load
  kept.
- **Commit:** one `POST …/tables/{stream}/loads` per range, oldest first, under §4's rules for a merge, a keyed and a keyless replace, and an empty extract. The key is `Idempotency-Key: <run>:<stream>:r<i>`,
  resent once on a 5xx or a lost reply.
- **State:** none of its own, apart from a lock file per schema in its staging directory, taken without waiting for the whole run: a second `run` into the schema is refused at once. The server's table lock (`LOAD_BUSY`) orders only loads that overlap. A failed range ends its stream;
  the next run resumes at `max(cursor)`. A snapshot expiry changes nothing the driver reads.
- **Network:** `check` runs under `public`; `run` under `any`, with the metadata floor, since it reaches Publisher on
  loopback.
- **Setup:** Node 24; the first `run` before the package is published, since a `table()::T` over a missing table
  answers 424 at publish; the schema listed in a managed connection's `readableSchemas`; staged files under the catalog's
  data path.

## Appendix C. Declaration rules

Each load finding is a line of the load error, `<file>:<line>: [<code>] <message>`. A code is named by where it is
reported. A load finding takes the route's code word, `pipeline-*`, with the suffix
[annotation rules §4](annotation-rules.md#4-suffix-to-outcome) gives its outcome: `-invalid`, `-unknown-key` and
`-unparseable` fail the load. Two codes have no §4 suffix (§3): `pipeline-owned-elsewhere` fails a publish and refuses its
source alone at any other load, and `pipeline-landing-unreadable` always refuses alone. An ingest's own build or run code is
`ingest-*` and never takes a §4 load suffix; `pipeline-protocol-error` is the shared child contract's. So a missing
credential is `pipeline-credential-invalid` at load and `ingest-credential-missing` at run start, and an address the
child refuses is its `source-address-refused`, reported as `ingest-source-address-refused` (both proposed).

| Rule | Detail |
|---|---|
| Tool key | exactly one: no `dlt=`, or `dbt=` too, is `pipeline-invalid` ([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)); a source Publisher does not ship is `pipeline-source-invalid` |
| Root | `virtual('<schema>.<table>')::<T>`, exactly two segments: the schema `^[a-z][a-z0-9_]{0,62}$`, less the names the catalog reserves, and the table `^[a-z_][a-z0-9_]{0,62}$`. A `table()` root, another root, or one with no `::<T>` is `pipeline-invalid` |
| One declaration per handle | a second source of one package declaring the same handle fails the load, `pipeline-invalid` |
| Landing | a `managed` DuckLake connection with a storage destination over the same catalog, and, at a publish, a schema §3 admits; otherwise `pipeline-landing-invalid`, naming what is missing |
| Quoting | Malloy's tag parser reads `credential=github-acme` as `"github"` and a deleted property, and `repo=1e3` as a number, and logs neither. So a deleted property, one with no value, a key written twice across a source's `#(pipeline)` lines, and a number where the manifest says string are each `pipeline-invalid`, "quote the value". Several lines otherwise merge into one tag |
| Settings | coerced by the manifest's type: `array` (one string is a list of one), `object`, whose children are dotted keys, open ones typed by `additionalProperties` (`params.status="open"`), and `valueKey`, for a property with a value and children (`paginator="cursor" paginator.cursor_path="meta.next"`). An unknown key is `pipeline-unknown-key`; a missing required key, a wrong type or a broken pattern is `pipeline-invalid` |
| Secrets | a key the source declares only as a secret (`token=`) is `pipeline-invalid`, pointing at `credential=`. Every setting passes the settings check (below), minus the reserved keys |
| Credential | one the environment lacks, whose `hosts` do not cover the tag's address, or whose `headers` do not list the `credential_header`, is `pipeline-credential-invalid` |
| Freshness | `freshness.window=` and `freshness.max=` (§2); one that is not a duration is `pipeline-invalid`. `freshness.fallback` and `refresh.*` are `pipeline-unknown-key`: the fallback is fixed at `refuse`, and a package has one schedule, no cron per table ([freshness](freshness.md#5-open-decisions), Decisions 9 and 11) |
| Declared columns | from the compiled type, through the load primitive's reserved-name and case-collision rules: a reserved or non-identifier name, a case collision, more than 300 fields, or a type without the stream's key or cursor, which the manifest or the tag names, is `pipeline-type-invalid`; the build's matching edge is defensive only |
| Notebook | `#(pipeline) dlt=` in a `.malloynb` cell, where it is never read, is `pipeline-invalid` |
| Types | [inputs §9](inputs.md#9-decided-and-open), item 2's mapping, with dlt's `timezone` hint false for `timestamp` and true for `timestamptz` |
| Type check | each staged range, against the declared type, before the load: a column never sent, a value that doesn't fit, a NULL key. A failure fails its range, `ingest-type-mismatch` or `ingest-merge-key-null`, and §4's commit rule applies. At load, inputs' check on the bound snapshot, with `detail.contractOrigin: declared` |
| Type changes | an added field is a new column at the next commit; a removed one stays as a column its readers stop seeing; a retype is refused by the load (`ingest-type-mismatch`) until a reseed |
| Flag | a file that writes `type:`, `::` or `.virtual(` needs `##! experimental.virtual_source` |

**The settings check** is main's check on a sync's settings (`sync_service.ts`), moved whole to the package load. It fails the load `pipeline-invalid`, naming the key and never the
value, for a URL with a query string, userinfo or fragment; a string a redaction pass would mask; and a value under a
secret's name, or beside a `name` or `header` that is one, its short list of harmless compounds aside (`HARMLESS_KEYS`).
A query string that is not secret goes in `params.<name>`; an address that carries its token goes in the credential's
`url` secret, which must be `https` with no userinfo, at most 2,048 characters.

## Appendix D. Contract fields

Every name below is in [Names](#names).

| Contract | Fields |
|---|---|
| v0 `PersistSourcePlan` | `origin: "pipeline"`, `runner: "dlt"`, `neverLive: true`, `dlt {handle, destination, source, stream, settings, credential}`, the whole definition, plus `landing` (§3); no `extract` block, no `sql` |
| v1 `BuildPlanEntry` | the same, with `kind: "pipeline"` (`StoredKind` gains it), `mechanism: "extract"`, and `dlt.destinationName` |
| Instruction | `dlt {reseed?, maxDroppedRows?}`; no host-chosen generation (E2) |
| Manifest entry | top-level `snapshot`, the pin, and `generation`, equal to it; `dataAsOf` (§4); `physicalTableName` = `<schema>.<table>`; on a partially committed entry, `dlt {failureCode, retryable}` |
| v0 `/api/v0/status` `extracts[]` | `target`, `modelPath`, `address` (the handle) and `state`, required; `physicalTableName` and `generation` while bound; `manifestGeneration`; `runner`; no `dlt` block until a reader needs one |
| v1 `serveVerdicts` row | the row every table has, with `extract`, the generational binding state (`state`, `generation`, `manifestGeneration`); no `dlt` block until a v1 reader needs one |

`extract` means the `#(extract)` build spec on a plan entry, an instruction and a manifest entry, which a pipeline
entry lacks; on a status row it is the generational binding state, which it carries. v0 requires `sql` today, so `sql`
leaves `required`, which changes v0 clients' generated code. A dlt row is never a reuse candidate, and a host's
collector of replaced tables skips `runner: "dlt"` rows: no reclaim drops a dlt table (§5).

**The table and its mark.** A lost concurrent `CREATE SCHEMA IF NOT EXISTS` counts as success, and Publisher never
alters an existing schema; a host creates the schema with its own owner. A crash between a commit and its mark leaves
an unmarked table whose load record is a pipeline's; the table's next build marks it. That builder also
takes over a mark of the same environment, and its status entry then carries `dlt.previousOwner: "<env>/<pkg>"`, on
that build only. Another environment's mark is never taken and refuses the entry, `ingest-table-owned-elsewhere`, since
two environments can attach one catalog. The package drop route (`DELETE
…/packages/{p}/connections/{c}/materializedTables/{t}`) refuses a pipeline table while its schema is claimed; once the
claim is void, the table is the operator's to drop.

**The generation and the snapshot.** An entry whose `generation` is absent or differs from its `snapshot` is an entry
problem, as an extract entry with no snapshot is ([extracts](extracts.md#manifest-entries)): it binds nothing, the
source reports `awaiting_build` with `problem`, and the rest of the manifest binds. `ManifestEntry.generation`'s description widens past "as the build instruction chose it". The
top-level `snapshot` is lifted as `generation` was, with v0's `extract.snapshot` kept as an extract's alias for one
release.

**The credential write** (every push and config load) answers 400, naming the credential and the field and quoting no
value, for a bad `name`, `hosts` or `headers`, and for:
- a secret value under 8 characters, holding a NUL, or over 128 KiB less 64 bytes, since Linux caps one environment
  string at 128 KiB, `DLT_SECRET_<n>=` included;
- secrets over 1 MiB in all for one credential, counted on the merged record.

`secrets: {}` keeps the stored secrets, as connections' rule says. An environment read names a credential's set secrets
in `withheldFields` by reading their values, so a secret under a key this release cannot read fails the read
([upgrading-to-0.27.md](upgrading-to-0.27.md)).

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
what is dlt's own, and [`dlt-child-protocol.yaml`](dlt-child-protocol.yaml) is the contract. `dlt.command` set on Windows refuses startup; one child runs at a time per Publisher process.

| Request field | Meaning |
|---|---|
| `runId`, `asOf`, `protocol` | the host's run id; its clock at run start, after which no interval ends; the dlt contract's version |
| `source`, `settings`, `secrets` | `builtin:<dlt=>`; its parameters; each secret named by its `DLT_SECRET_<n>` variable, never by value |
| `sources.dir` | an empty directory from Publisher, which sends no loose file; the skill's `run` resolves `<file>:<source>` in it |
| `staging` | `{dir, maxBytes}`, one per (run, group), `maxBytes` from `dlt.stagingMaxBytes` (default 20 GiB) |
| `streams[]` | each stream's name, the type's top-level fields, its `boundary` (the table's `max(cursor)`, or null) and its cursor's type |
| `network` | `public` under `role: build`, else `any` |

| Event `type` (names pending, [Decision 3](external-pipelines.md#7-open-decisions)) | Fields | Meaning |
|---|---|---|
| `started` | `version` | the version check: another version than the host's is `ingest-child-protocol-mismatch` |
| `planned` | `stream`, `mode`, `cursor`, `key`, `ranges[{range, from, to}]` | the stream's plan, a pure function of the request |
| `range_complete` | `stream`, `range`, `from`, `to`, `objects[{path, rows, bytes}]` | the range is staged as Parquet |
| `stream_failed` | `stream`, `range`, `code` | the stream ends: `credential-rejected`, `source-error`, `stream-unknown`, `stream-too-large`, `staging-full`, `type-mismatch` and, proposed, `source-address-refused`, each mapped to its `ingest-*` code, an unknown one to `ingest-source-error`, so an older host reads the new code as that. The child's codes are a new family under [annotation rules §2](annotation-rules.md#2-casing), so kebab-case |
| `finished` | `outcome`, and `code` when the run can't go on | a cancel ends `{"type":"finished","outcome":"cancelled"}`; a child that exits without it is `ingest-child-lost` |

**Rules.**
- Stateless and pure: nothing is held between runs, and a rerun of one request plans the same ranges.
- A stream's ranges run in order, and its first failure ends it. A plan of more than one range must be keyed, or the
  host refuses it, `ingest-plan-rejected`. Every row in a range has `from <= cursor < to`, or a NULL cursor.
- **Types.** The child stages a value only when it converts to the declared type without loss, and otherwise fails the
  stream `type-mismatch`.
- **The child's environment** is an allowlist in every role, plus the variables holding its own credential's secrets.
- **No message.** A dlt code carries no text; the host writes a fixed string per code.
- **What a killed child leaves** (Decision 2 there): nothing past the last commit; the host removes `staging.dir`.
- **Write confinement** (Decision 4 there): the child holds no lake credential and writes only its `staging.dir`; the
  host checks and commits.
- **The network guard.** Under `public` the child connects only to a public address, every IPv6 form that carries an
  IPv4 address judged by that address, resolved once and re-checked on each redirect. Under either network it refuses
  link-local and cloud metadata addresses. A refusal ends the stream `source-address-refused` (proposed; the released
  child sends `source-error`): the author reads that the source's address is not public, and only the operator's
  `detail` names the host. It covers Python sockets, not a native driver's own.
- **The egress proxy** (proposed; the released child does none of it). A build runner's supervisor passes
  `DLT_EGRESS_PROXY`, `REQUESTS_CA_BUNDLE` and `SSL_CERT_FILE` from its own environment to the child, each when set.
  - `DLT_EGRESS_PROXY` is a loopback IP literal and a port, never `localhost`; any other value fails the run before the
    source loads. The guard admits exactly that address and port.
  - With it set, under `public` and `any` alike, the child deletes every proxy variable it finds, then sets
    `HTTPS_PROXY` only.
  - A 403 to `CONNECT` is `source-address-refused`, as the guard's own refusal of a direct connection is. A 502, or no proxy
    there, is an unreachable source, retryable.
  - **The cost:** for proxied https the address check moves from the child to the proxy. So a host that sets this must
    run a proxy that refuses private and metadata addresses on the address it dials, and should keep its own network
    rules beneath it.
  - **The limit:** a source whose client ignores `HTTPS_PROXY` goes direct.
- The host moves each completed object out of `staging.dir` into a directory the child cannot reach, by a rename, and
  both the type check and the commit read only the moved file. It then refuses an object that is not a regular file or
  has other links (`st_nlink != 1`), failing its range `ingest-path-outside-staging`, so a child cannot hard-link a
  Publisher-owned file into staging; an object owned by Publisher's user can then come only from a child running as
  that user. For an object whose owner is not Publisher's user, a fact read from the file with no setting, the host
  copies it instead and removes the original, since that child can keep a writable descriptor to a renamed file.
  The copy counts against `dlt.stagingMaxBytes`, so the peak is the budget plus one object in flight. A standalone child run as Publisher's own user is confined by nothing
  ([external pipelines §2](external-pipelines.md#2-the-child-contract), Identity), so the copy is no guarantee there.
  An object outside `staging.dir` fails its range, `ingest-path-outside-staging`.

## Appendix G. Failure edges

| Edge | Code | `retryable` |
|---|---|---|
| a refused credential | `ingest-credential-rejected` | false |
| an unknown stream; a stream too large to stage | `ingest-stream-unknown`; `ingest-stream-too-large` | false |
| a range breaks the type, or a load's `LOAD_COLUMN_MISMATCH` names `type_change`, `missing_key`, `missing_cursor`, `cursor_type`, `not_null`, `missing_column` or `no_columns` (all-NULL staged columns), or, defensively since the package load catches them, `reserved_name` or `case_collision` | `ingest-type-mismatch` | false |
| a load outgrows the session's memory or spill cap (`LOAD_TOO_LARGE`) | `ingest-stream-too-large` | false |
| a load's files are lost from storage (`LOAD_FILES_LOST`) | `ingest-files-lost`. Recovery is a builder action through `reseed`: on a table in that state it restores from `lastGoodSnapshotId`, or creates the table fresh when there is none, with no admin exemption and no new route | false |
| a staged value doesn't fit its column (`OBJECT_UNREADABLE`) | `ingest-type-mismatch` | false |
| a staged object is missing or malformed (`OBJECT_UNREADABLE`), the host's own staging fault | `ingest-staging-unreadable`; a rerun re-stages | true |
| a NULL key (a load's `null_key`) | `ingest-merge-key-null` | false |
| a keyed replace past its `maxDeletedRows` (`LOAD_DELETE_LIMIT_EXCEEDED`), or a keyless one past the net-shrink check | `ingest-row-drop-guard`, with the counts | false |
| a multi-range plan or a cursor stream with no key; a staged path outside staging | `ingest-plan-rejected`; `ingest-path-outside-staging` | false |
| the credential missing at run start; a request to a host outside its `hosts` | `ingest-credential-missing`; `ingest-credential-host-refused` | false |
| the source's address is not public, refused by the child's guard or by the egress proxy's 403 (proposed, Appendix F) | `ingest-source-address-refused` | false |
| the table's rows came from another source, stream or settings (§4) | `ingest-settings-changed` | false |
| the package lost the schema's claim during a run Publisher planned (§3) | `ingest-claim-lost` | false |
| the run's version is not the package's latest | `ingest-version-not-latest` | false |
| another environment's mark on a table the builder would write | `ingest-table-owned-elsewhere` | false |
| the host has not created the schema an instructed run builds into | `ingest-landing-missing` | false |
| staging past `dlt.stagingMaxBytes` | `ingest-staging-full` | true |
| the command missing, or its first line not a known event; the child exits without `finished` | `ingest-child-unavailable`; `ingest-child-lost` | true |
| a `started` that names another version than the host's | `ingest-child-protocol-mismatch` | true |
| a line that is not a known event | `pipeline-protocol-error` | true |
| an API error | `ingest-source-error` | true |
| another write changed the table (`LOAD_CONFLICT`) | `ingest-build-conflict` | true |
| another write holds the table's lock or the load slot (`LOAD_BUSY`) | `ingest-table-busy` | true |
| a cancel | the run settles cancelled and commits nothing further | n/a |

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
#(pipeline) credential="shop-api" freshness.window="1h"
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
asserts that `revenue` is 42.5 and `daily_revenue` has two rows. It also asserts: a publish claims nothing, and the first run claims and creates the schema, then the table; a keyed replace past the allowance is refused by the load and a keyless one by net shrink, and a run with `maxDroppedRows` commits it; a prefix commit carries `dlt.retryable`; a second package's publish is
refused, `pipeline-owned-elsewhere`; a changed `path` stops the stream, `ingest-settings-changed`, until a named reseed; an admin load is refused `LOAD_BUSY` while a build holds the lock; `pipeline-landing-unreadable` before
the first run and `load-table-expired` two hours after it.

## Appendix I. Test tiers

| Tier | Owns |
|---|---|
| Skill | the driver's reads, the cap rule, both timestamp forms, a replace's count from `count(*)`, and run-expire-run against a real Publisher |
| Unit | range and boundary rules; the tag-to-settings mapping; the settings digest; the child's hosts check, a redirect and a next link included; the type-to-hint map; the child's type rule; the code table and its `retryable` |
| Contract | the child's protocol, run against the command from outside; the pipeline plan entry and status row in v0 and v1 |
| Load | each Appendix C finding; each row of §3's claim table; the settings check over a tag; each Appendix L rule; binding and pinning; a stored reader's refusal |
| Integration (Postgres 16) | Appendix H; a schema a skill filled is refused a claim; a takeover while the old owner's run is in flight; a fresh setup where the first run creates the schema and a pinned read succeeds with no restart; an instructed run that writes no claim; a boot load over another package's claim, which refuses that source alone; `pipeline-landing-unreadable` clearing with no reload, an unchanged `fingerprint` included; a second package reading the marked table by path, unpinned, with no read-scope refusal; the retention test: two versions bound to two generations stay readable after cleanup, an explicit expiry of a snapshot another replica bound turns that version `awaiting_build` there, never "No snapshot found"; a commit that lands after the host computed its expiry list survives it; a cutoff newer than every pipeline snapshot expires none of them but expires a keyed admin table's untagged ones; standalone, after three builds and a rebind to the newest, the two unbound older snapshots expire and a still-bound one stays readable; reclaiming an archived version keeps the pipeline table; a files-lost table is restored by `reseed` |
| Image | the relay and the supervisor across a real socket |

## Appendix J. Pins and sources

| Document | Where | Pin |
|---|---|---|
| Inputs, extracts, external pipelines, binding unification, build runner, materialization architecture, freshness, testing design, materialization, dbt | this repo's `docs/`, linked by section | main |
| The APIs, the skill, the server | `api-doc.yaml`, `api-doc.v1.yaml`, `admin-api-doc.yaml`, `skills/dlt-sync/`, `packages/server/` | `461c8f839` |
| Malloy | 0.0.442 | 0.0.442 |

Short paths, under `packages/server/src/service/`: `mergeIntoTable` in `admin/storage_table_load.ts`;
the admin table lock, `SCHEMA_IS_DESTINATION` and `refuseSyncSchema` in `admin/catalog_admin.ts`; `HARMLESS_KEYS` in
`syncs/sync_service.ts`; `syncSchemasIn` and `landSyncs` in `environment/environment.ts`; `finiteMaxSql` and `markCap` in
`materialization/domain/watermark.ts`; `taggedSnapshots` in `materialization/domain/extract_snapshots.ts`, read by
cleanup in `materialization/run/storage_admin.ts`. The snapshot-expiry probe ran DuckDB 1.5.5 with the DuckLake
extension. dlt: [cursor incremental](https://dlthub.com/docs/general-usage/incremental/cursor),
[merge loading](https://dlthub.com/docs/general-usage/merge-loading),
[REST API source](https://dlthub.com/docs/dlt-ecosystem/verified-sources/rest_api/basic).

## Appendix K. Known divergences

Ingest-only behavior beyond §3 to §5, each with its reason.

| Divergence | Why |
|---|---|
| Progress read from the table | An incremental extract keeps its boundary in its tag, and a snapshot expiry removes it |
| No reseed on a NULL key, where an extract reseeds | The table may hold the only copy of rows the source has dropped |
| Compound merge keys, where an extract takes one | A dlt resource's key may be compound, and the load primitive takes a key list |
| Expiry by an explicit list, never a keep list or a cut-off | Either would expire a commit that lands after the list was computed |

## Appendix L. The `rest_api` source

A shipped module over dlt 1.33.0's `rest_api_resources`. One tag is one GET resource. The keys are a closed subset,
because three things dlt's own config allows would let a tag, or the remote API, redirect a credential or read process
state:

| dlt behaviour | Closed by |
|---|---|
| a `path` with a scheme replaces `base_url` and keeps the client's auth | `path` is relative, and the module joins it itself |
| `{…}` in a path or param is expanded with `string.Formatter`, which follows attributes | no setting's value may contain `{` or `}` |
| a next-link paginator requests whatever URL the response names, and `auto` can pick one | `paginator` is required and `auto` is not offered; at run, every request has `base_url`'s scheme, host and port |

| Key | Rule at load, else `pipeline-invalid` |
|---|---|
| `base_url` | required; `https`, with no userinfo, query or fragment |
| `path` | required; no scheme, `//`, `?`, `#` or `..` segment |
| `params.<name>` | strings |
| `data_selector` | a JSONPath string |
| `primary_key` | a name or a list; present means merge |
| `cursor`, `cursor_param`, `cursor_end_param` | the cursor field, and the parameters its bounds go in; `cursor` needs `primary_key` |
| `paginator` | required: `single_page`, `cursor`, `offset`, `page_number`, `header_link` or `json_link`, its scalar options as children |
| `credential_header` | the one header that carries the secret, raw. Without it, the secret goes as `Authorization: Bearer` |

Not expressible, by design: other headers and auth (basic and OAuth client credentials come later, as credential
fields), request bodies and non-GET methods, response actions, processing steps, and parent-child resources.

## Appendix M. Removing `syncs`

`syncs` is released and runs nothing, so it goes in two halves, as the store retires tables
(`migrations/0033_empty_retired_tables.ts`):

1. **0.30.0.** Nothing reads or writes the `syncs` table. A migration empties it and deletes its rows in `secrets`; the
   table stays, so 0.28 and 0.29 start against the store. A config or an environment write that carries `syncs` is
   refused, pointing at the upgrade note. **Rollback floor: 0.28.**
2. **The release after.** `syncs` joins `RETIRED_TABLES` and is dropped. **Rollback floor: 0.30.0.**

What guards a sync's schema today is rekeyed to the claim, not deleted: `refuseSyncSchema` (admin writes) and
`syncSchemasIn` read the claims by catalog, and `landSyncs` creates a schema at its claim. `refuseNestedSyncs` goes with
the field.

## Names

Pending the maintainer's sign-off, in one list:

- **The tag:** `dlt=` as a source name; `stream`; `credential`; the reserved `refresh`, `tests` and `cadence`;
  `rest_api` and its keys, `credential_header` included; `url`'s optional `format` and its `params`.
- **The environment and the store:** `credentials` (`name`, `hosts`, `headers`, `secrets`); the schema-claim table; the
  code of a refused credential write and its `details {credential, field}`.
- **Launch:** `dlt.command`, `dlt.workDir`, `dlt.stagingMaxBytes`; the `-dlt` image; `DLT_SECRET_<n>`;
  `DLT_EGRESS_PROXY`.
- **The wire:** the `dlt` block's fields, `source`, `stream`, `settings`, `credential`, `landing` and `previousOwner`
  included; `maxDroppedRows` and the run route's `sources` field; the load record's `pipeline` member and its `digest`;
  the manifest entry's top-level `snapshot`.
- **The source manifest's** new members: `array`, `additionalProperties` as a type, `valueKey`.
- **The child:** its event types (`planned`, `range_complete`, `stream_failed`), its request fields (`sources.dir`,
  `staging`, `streams[]`, `network`) and its kebab-case codes, `source-address-refused` included.
- **Codes:** every new `pipeline-*` (`pipeline-landing-invalid`, `pipeline-type-invalid`, `pipeline-source-invalid`,
  `pipeline-credential-invalid`, `pipeline-landing-unreadable`, and
  `pipeline-owned-elsewhere`) and every `ingest-*`, `ingest-credential-missing`, `ingest-credential-host-refused`,
  `ingest-settings-changed`, `ingest-claim-lost` and `ingest-source-address-refused` included.

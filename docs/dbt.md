# dbt as a pipeline origin

> **Status: proposed. A design; nothing in it ships.** This page is the dbt kind of
> [external pipeline](external-pipelines.md): how Publisher runs Apache dbt-core in a child process
> as part of a build, the same way it runs dlt for [ingest](ingest.md), and how it accepts the signal
> of a dbt run that happened elsewhere. The [dbt roadmap](dbt-roadmap.md) stays the roadmap; this
> page is the design its [S13](dbt-roadmap.md#the-open-source-primitives) and phases P6 to P8 point
> at. The shared child contract (transport, framing, secrets, identity, cancel) is in
> [external pipelines](external-pipelines.md#2-the-child-contract) and is not restated here. Every
> name introduced on this page is pending ("name pending: Kyle").

## 1. Two ways a dbt run reaches Publisher

**Decided:** Publisher running dbt is an option beside the external-run path, not a replacement for
it.

| Path | Who runs dbt | How Publisher learns of it | Chosen by |
| --- | --- | --- | --- |
| **The dbt child** | Publisher, as a [pipeline child](external-pipelines.md) in a build, started by an on-demand run, the [standalone scheduler](materialization.md#the-standalone-scheduler) or a host's control plane | the child's own `run_results.json` ([§4](#4-plan-run-and-manifest)) | `dbt.engine="child"` (name pending: Kyle) |
| **An external run** | dbt Cloud, Airflow, Dagster, a cron job, a developer's laptop | the run-finished hook, [S6](dbt-roadmap.md#the-open-source-primitives)'s `table-changes` route, as today's roadmap describes it | `dbt.engine="external"` (name pending: Kyle) |

Both paths feed the same [S6](dbt-roadmap.md#the-open-source-primitives) core and emit one
"new data arrived" batch per run ([inputs §6](inputs.md#6-drift-and-recovery)). On the external
path, everything on this page about the child does not apply: Publisher reads the artifacts it is
given and holds no dbt credential.

This reverses the roadmap's earlier ground rule that Publisher never runs dbt
([ground rules](dbt-roadmap.md#ground-rules)).

## 2. The dbt child

**Decided:**

- **`profiles.yml` is generated, and only inside the child.** Publisher generates it from the
  package's Publisher connection (`dbt.connection`), with the target named by `dbt.target`, inside
  the child's private temporary filesystem. Its credential fields are environment-variable
  references (`{{ env_var('…') }}`), filled by the child contract's secrets-by-name rule
  ([external pipelines §2](external-pipelines.md#2-the-child-contract)). No `profiles.yml` is read
  from the package, and none is written anywhere else.
- **dbt dependencies are vendored at publish.** `dbt deps` runs when the package version is
  published, and the resolved packages are stored with the version. A run has no network egress
  for packages: it reaches the warehouse only.
- **A Postgres run's `threads` count against the session broker's build lane.** A dbt run on a
  Postgres connection holds up to its `threads` sessions, and they come out of the build lane of
  that connection's session broker (the database-sessions design, proposed in
  [PR #2456](https://github.com/malloydata/publisher/pull/2456)), like any other build's sessions.
- **Hosted, the child needs runner isolation,** the same as dlt
  ([§9](#9-hosted)).

**Decided (relayed, to confirm):**

- **An image variant of its own.** The `-dbt` image variant (name pending: Kyle) shares one child
  protocol and one Python base with `-dlt`
  ([external pipelines §4](external-pipelines.md#4-images)). It carries Apache dbt-core and
  adapters only, never the proprietary `dbt` package, each pinned by hash. Adapters are added one
  at a time, starting with postgres, snowflake, bigquery, databricks and duckdb.
- **Parse.** The committed `manifest.json` serves the pull-request check and publish: neither runs
  dbt to parse. A run re-parses the project in the child, and when what it parses does not match
  the version's committed manifest, the run fails with `dbt-manifest-stale` (name pending: Kyle)
  before it builds anything.
- **Selection.** A run is `dbt build --select <unique_ids>`, the `unique_id`s the run's plan names
  ([§4](#4-plan-run-and-manifest)). `state:` selection and `--defer` are the customer's to use in
  their own selectors, except in generations mode ([§3](#3-where-the-data-lands)), where Publisher
  owns them.

## 3. Where the data lands

**Decided:** in place by default, generations opt-in.

- **In place (the default).** dbt writes where its project says, with its own materializations,
  incremental models included. Each dbt model's relation is an **input** with a contract, as
  [inputs](inputs.md#2-contracts) defines it: the `#(dbt) unique_id` source is its injection point,
  and the relation is checked against its contract on every load and when new data arrives
  ([inputs §4](inputs.md#4-the-binding-check)). Versions share the relations, as they do today.
- **Generations (opt-in).** Each run writes a versioned schema, one per run, and the version's
  handles swap to it atomically when the run binds. Readers of one version never see a half-built
  run, and a rolled-back version keeps the generation it was bound to. Offered only on warehouses
  with zero-copy clones: Snowflake, BigQuery and Databricks.

**Decided (relayed, to confirm), for generations mode:**

- **A run binds whole.** A generation is one consistent batch
  ([inputs §6](inputs.md#6-drift-and-recovery)): every node the run selected binds together, or
  none does. Nodes the run did not select, and incremental nodes, are carried forward into the new
  schema with `dbt clone`, so the generation is complete without rebuilding them.
- **Publisher owns `state:` and `--defer`** in this mode: the previous bound generation is the
  state a run compares against and defers to.
- **A never-live entry.** A dependent of a dbt relation in generations mode reads only a bound
  generation; past its bound it follows [freshness](freshness.md#5-open-decisions) Decision 12.

How a generation's schema is named, and when an unbound generation is reclaimed, is open
([§11](#11-open-decisions)).

## 4. Plan, run and manifest

**Decided (relayed, to confirm):**

- **The origin.** dbt is the `dbt` runner of the one pipeline origin kind
  ([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)).
- **The plan entry is per `#(dbt)` injection point,** keyed by its dbt node's `unique_id`. The
  plan for a run lists the nodes it will build; their union is the run's `--select`.
- **Run status and manifest entries come from `run_results.json`, per node.** The child's own
  `run_results.json` is read when the run ends: each selected node's status becomes its plan
  entry's outcome, and every node that succeeded gets a manifest entry. A node that failed or was
  skipped ends in the manifest's `failures`, and its dependents keep their last good tables, with
  `dbt-upstream-run-failed` ([S6](dbt-roadmap.md#the-open-source-primitives)).
- **The manifest entry** carries `dbt { relation, runId, manifestHash }` (names pending: Kyle), and
  `generation` in generations mode.
- **"New data arrived."** A succeeded node is the signal that its relation has new data. The run
  sends one [S6](dbt-roadmap.md#the-open-source-primitives) batch at its end, naming every node
  that succeeded in `changed[]` and every node that failed in `failed[]`, never one per node. Its
  `asOf` is the run's start ([freshness](freshness.md#5-open-decisions), Decision 10).

## 5. Tests

**Decided (relayed, to confirm):** `dbt test` runs inside `dbt build`, so a node's tests run before
its dependents build. An error-severity test that fails holds the run's results from binding, the
[testing design's D8](testing-design.md#decided): the previous tables or generation keep serving,
and the run reports the failure. A warning-severity failure reports `test-failed` with
`upstream { tool: "dbt" }` (name pending: Kyle), and binds.

In place, dbt has already written a node's relation by the time its test runs, so "holds the
results from binding" means the run's stored tables over that node are not rebuilt and its batch
names the node in `failed[]`; only generations mode keeps the relation itself from readers.

## 6. Snapshots

**Decided (relayed, to confirm):** a dbt snapshot is primary data, not a cache. Its relation lives
in a stable schema carrying the package's ownership mark
([whose table it is](materialization.md#whose-table-it-is)), and the reclaimer never drops it. It is
not part of a generation. A run that would shrink a snapshot's row count is refused before it
commits, a shrink guard like the ingest design's row-drop guard (code name pending: Kyle).

## 7. Stored tables over dbt outputs

**Decided (relayed, to confirm):** a Malloy stored table (`#(materialize)`, `#(rollup)`, a
persisted query) may read a dbt output.

- **In place,** it is an ordinary stored table over a table input: it rebuilds on "new data
  arrived", by [inputs §6](inputs.md#6-drift-and-recovery).
- **In generations mode,** it is built in the same run as the generation it reads, after the dbt
  nodes, and bound with them in one manifest, so a stored table never reads one generation while
  serving beside another.
- **Extracts still refuse it.** A stored table over an extract's reader stays refused at load
  ([extracts](extracts.md#stored-tables-over-an-extract)).

## 8. Freshness and scheduling

**Decided (relayed, to confirm):**

- **One cadence rule for dbt and ingest.** A dbt-provided source carries `freshness.*` on its
  `#(dbt)` injection point, under the same rule ingest uses
  ([freshness](freshness.md#5-open-decisions), Decision 2). There is no `dbt.schedule` key.
- **`dataAsOf` is the run's start** (freshness Decision 10).
- **Never-live dbt entries in generations mode** follow the default bound (freshness Decision 12).

On the external path, a cadence is the external scheduler's; the `freshness.*` keys still say how
stale a dependent's answer may be.

## 9. Hosted

**Decided:** a hosted dbt run needs runner isolation, the same as dlt.

**Decided (relayed, to confirm):**

- dbt runs only in per-build [runners](build-runner.md#6-isolation), and only after the dlt
  runner's prerequisites are in place.
- The child holds only its target connection's credential, with no lake key.
- Its egress reaches the warehouse hosts only.
- Parsing never runs on a serving worker: the committed manifest serves publish
  ([§2](#2-the-dbt-child)), and a run's re-parse happens in the runner.

## 10. The names

New keys, codes and fields this page introduces, each pending (name pending: Kyle):

- `publisher.json`: `dbt.engine` with `child` or `external` ([S1](dbt-roadmap.md#the-open-source-primitives));
  `dbt.target` becomes the target Publisher generates; `dbt.manifest`, `dbt.semanticManifest` and
  `dbt.catalog` become overrides of the paths a run writes. `dbt.engine` already names the dbt
  version in [the names](dbt-roadmap.md#the-names) (`"dbt-core@1.12"`); which name keeps which
  meaning is pending.
- `#(dbt)`: `freshness.*` beside `unique_id`.
- Codes: `dbt-manifest-stale`, the snapshot shrink guard's code.
- Manifest: `dbt { relation, runId, manifestHash }`, `generation`.
- Findings: `upstream { tool: "dbt" }` on `test-failed`.
- The `-dbt` image variant.

## 11. Open decisions

**Decision 1 (open, for the maintainers): generation names and reclaim.** How a generation's schema
is named, how many unbound generations are kept for rollback, and when the reclaimer drops one.

**Decision 2 (open, for the maintainers): a killed dbt child.** What an interrupted run leaves
(in place: relations dbt had already replaced; in generations mode: a partial schema), and who
cleans it up ([external pipelines, Decision 2](external-pipelines.md#7-open-decisions)).

**Decision 3 (open, for the maintainers): run-start on the external path.** The child knows its run
start; an external run does not, so S7's run-started signal stays open there
([S7](dbt-roadmap.md#the-open-source-primitives)).

## Future work

Not in v1.

- **MetricFlow in the runner.** Running `mf query` in the dbt child, for reconciliation against the
  imported metrics.
- **dbt writing into the managed DuckLake.** dbt-duckdb in the child, attaching the destination's
  DuckLake catalog, writable only in its own schema. Its outputs become lake generations on the
  ingest path ([ingest](ingest.md)), and the child holds a lake-only identity. Open within it:
  - **Upstream sources.** Recommended: (a) extract or ingest them into the lake first; the
    alternative is (b) a read-only attach of the warehouse.
  - **Choosing the destination.** Inferred from `dbt.connection` naming a managed connection, or a
    new `dbt.destination` key (name pending: Kyle).
  - **Later decisions:** whether such a run counts as an external writer to the lake (recommended:
    no); and a whole-run atomic commit, to probe first.

  The roadmap's phase [P8](dbt-roadmap.md#phases) tracks it.

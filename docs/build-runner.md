# The build runner

> **Status: proposed skeleton; nothing here ships.** A build runner is a Publisher started for
> exactly one build. This page records what existing docs already say about an instructed build,
> and lists everything else as an open decision for the maintainers. It invents no design.

## 1. What it is

A build runner is a Publisher process that:

1. starts with one package version and one set of build instructions (`buildInstructions`);
2. plans the build and runs it, writing the stored tables the instructions name;
3. emits the run's manifest and its run status, and the "new data arrived" event for what it
   changed;
4. exits.

It never serves queries: it binds no listener for readers, and it loads no manifest into a serving
package. Starting, leasing and cancelling runners, and distributing the manifest a runner emits to
the serving replicas, are the host's half, documented by the host.

## 2. Decided: what existing docs say about an instructed build

A runner adds no build semantics. Every rule below already holds for a run with `buildInstructions`
on a serving Publisher, and a runner would keep it:

- **The host decides what is built.** An instructed run builds what its instructions name, and
  every instructed source ends in exactly one of the manifest's `entries` or `failures`; an
  instruction the run's own plan refuses is a failure carrying the plan's reason. One exception
  is proposed: a run of the [dbt child](dbt.md) also builds the parents of each injection point
  it is instructed to build, parents outside the plan included. In place it writes their
  relations in place; in generations mode it builds them in the new generation, which binds with
  the run. [dbt §4](dbt.md#4-plan-run-and-manifest) says how those parents are reported
  ([every build is strict](materialization.md#every-build-is-strict)).
- **An instructed run stamps no freshness.** The manifest a host binds is read as the host wrote
  it, and the plan reports each source's resolved declaration under `freshness` for the host to
  stamp from ([freshness](materialization.md#freshness-a-window-and-a-fallback), "Under a control
  plane").
- **An instructed run never loads its manifest.** The host distributes it, so for such a run
  `MANIFEST_FILE_READY` means built ([build a materialization](materialization.md#build-a-materialization)).
- **Cancellation** stops the run before its next source and reaches the statement in flight, as far
  as each driver allows; a swap, a DROP or a backup is never cancelled
  ([build a materialization](materialization.md#build-a-materialization), "Cancelling a run").
- **An instructed run holds its own version's slot**, so versions build side by side
  ([package versions](package-versions.md#materializations)), and a version a host has instructed a
  run for is the host's from then on ([bind a version to a build manifest](package-versions.md#bind-a-version-to-a-build-manifest)).
- **The host chooses each extract generation** on the instruction
  ([building a generation](extracts.md#building-a-generation)).
- **The incremental ledger** may be supplied by the host on the instruction and echoed from each
  manifest entry ([supplying the ledger yourself](materialization.md#supplying-the-ledger-yourself)).
- **Tables an instructed build writes are the host's to collect**
  ([standalone vs. hosted](materialization.md#standalone-vs-hosted-control-plane-deployments),
  "Physical-table GC").

## 3. Inputs

| Input | Today | Open |
| --- | --- | --- |
| The package location | a placement's `location` ([inputs §2](inputs.md#2-contracts)) | how a runner receives it: a flag, an environment variable, or a request body (Decision 1) |
| `contractLocation` | none: it exists only in the proposed [inputs §2](inputs.md#2-contracts) ("Where a contract lives"), as the per-version input contract a host would store and send on every placement, bind and reload | whether a runner reads it as a placement would, so a build checks its origin against the same capture ([inputs §4](inputs.md#4-the-binding-check), "A build checks its origin first") |
| `buildInstructions` | the run request body ([api-doc.yaml](../api-doc.yaml) `BuildInstructions`; v1 [api-doc.v1.yaml](../api-doc.v1.yaml) `BuildInstructions`) | the same shape, passed how (Decision 1) |
| Credentials | a serving Publisher's connections carry the credentials it serves with | credentials scoped to the build: read on its origins, write on its destinations only (Decision 4) |

## 4. Outputs

- **The manifest.** Today's run manifest (v0 `BuildManifest`, v1 `RunManifest`), with `entries` and
  `failures` as an instructed run emits them. Where a runner writes it, and in what form, is open
  (Decision 2).
- **Run status.** Today's run states (v0 `MaterializationStatus`; v1 `RunStatus`: `pending`,
  `running`, `committed`, `failed`, `cancelled`). A runner has no API for a host to poll after it
  exits, so how it reports status is open (Decision 2).
- **"New data arrived".** One batch per run, as [inputs §6](inputs.md#6-drift-and-recovery)
  defines it. Whether a runner emits it,
  or the host emits it from the manifest, is open (Decision 3).

## 5. Cancellation and lease

Today a run is cancelled through the serving Publisher's API, and the stop request reaches the
build as [build a materialization](materialization.md#build-a-materialization) says. The v1 plan
proposes run leases in the store ([publisher-v1](publisher-v1.md#concurrency-and-leases)), and the
dbt roadmap's S7 sketches a lease on a dbt run-started call. For a runner, open:

- how a host cancels a runner: a signal to the process, a lease it stops renewing, or both
  (Decision 5);
- what a runner killed mid-build leaves, and who drops its staging tables (Decision 5).

## 6. Isolation

A runner's reason to exist is that a build need not run in a process that serves queries. Open, as
Decision 4:

- **A lake-only identity.** A runner holds credentials that write its destinations and read its
  origins, and nothing a serving replica needs.
- **Network isolation.** A runner reaches only its origins, its destinations and the host.
- **An image variant.** A runner image without the serving surface (no Console, no MCP).
- **Pipeline children.** An ingest runs dlt, and a dbt run runs Apache dbt-core, each as a
  [pipeline child](external-pipelines.md) that executes code the package supplies (a dlt source;
  dbt models and macros). Decided: a hosted dbt run needs runner isolation, the same as dlt.
  Relayed, to confirm with Kyle: it runs only in a per-build runner ([dbt §9](dbt.md#9-hosted));
  the child's identity holds only its target connection's credential, with no lake key; its egress
  reaches the warehouse only (its query hosts, and the authentication, certificate-status, staging
  and result-download endpoints its driver needs), since its deps are vendored; and parsing never
  runs on a serving worker. For a dlt child, whether it runs only in a runner, and under which of
  the controls above, stays open, as Decision 4
  ([external pipelines §5](external-pipelines.md#5-where-a-child-runs) says the same).

## 7. Database sessions

From the database-sessions design, proposed in
[PR #2456](https://github.com/malloydata/publisher/pull/2456) (`docs/database-sessions.md`):

- **A runner has its own session broker.** A runner is its own Publisher process, so it has its
  own broker, with the same caps as a serving Publisher and a small default per database: 3
  sessions.
- **The host budgets runners against the database.** Each runner may hold up to its cap, so the
  host budgets `runner cap × concurrent runners per connection` against what the database allows.
  Admitting runners per connection is the host's decision (Decision 8).
- **A runner may run a whole run's plan with internal parallelism,** within its broker's cap.
  Whether a runner runs one source or a whole plan stays open (Decision 6).
- **A DuckDB attach to Postgres reserves 2 sessions.** A build whose DuckDB session attaches to a
  Postgres origin reserves 2 sessions from the runner's broker for that attach.

## 8. Which builds move here

Candidates to move off the serving pool, each open (Decision 6): extracts, `#(materialize)` tables,
rollups, ingest (proposed), and dbt runs of the [dbt child](dbt.md) (proposed). A hosted dbt run
runs only here ([§6](#6-isolation); relayed, to confirm with Kyle). Each would go through the same plan entry, instruction, run,
manifest and status as the others ([shared contracts](materialization-architecture.md)).

## 9. Open decisions

**Decision 1 (open, for the maintainers): how a runner is started.** Options: (a) a command-line
mode of the server, like the existing one-shot check mode, given the version location and the
instructions; (b) a server that accepts one run request and exits when it settles; (c) another
entry point.

**Decision 2 (open, for the maintainers): where the manifest and run status go.** Options: (a) to a
location the host names on the instructions, and the process exit code; (b) to the host by a
callback; (c) to the store a serving replica reads.

**Decision 3 (open, for the maintainers): who emits "new data arrived".** Options: (a) the runner,
once at the end of its run; (b) the host, from the manifest it distributes; (c) both, deduplicated
by run. For a dbt run the batch's content is set either way, once, at the run's end, by the
outcome mapping in [dbt §4](dbt.md#4-plan-run-and-manifest): `changed[]` names every relation the
run wrote whose node succeeded (a `no-op` node excluded), `failed[]` names every node that failed
(a failing error-severity test fails its tested model), and `asOf` is the run's start.

**Decision 4 (open, for the maintainers): isolation.** Which of a lake-only identity, network
isolation and an image variant a runner requires, and whether a dlt child process runs only in a
runner. For dbt, Kyle decided that a hosted run needs runner isolation; the specifics are relayed,
to confirm with Kyle: a hosted dbt child runs only in a runner, after the dlt prerequisites, with
its target credential only and egress to the warehouse only ([§6](#6-isolation)). A dbt runner
holds a warehouse credential, not a lake-only identity, until dbt writes into the managed lake
([dbt, future work](dbt.md#future-work)).

**Decision 5 (open, for the maintainers): cancellation and lease.** Options: (a) a process signal
only; (b) a lease the runner renews with the host, and abandons the build when it cannot; (c) both.
And who drops a killed runner's staging tables: the next runner, the host, or a reclaimer.

**Decision 6 (open, for the maintainers): which builds move.** Whether extracts, `#(materialize)`,
rollups and ingest all move to runners, which stay on the serving pool, and whether a standalone
Publisher keeps building in process. Hosted dbt runs move (Decision 4; relayed, to confirm with Kyle). A
standalone Publisher runs its dbt child as a child of its own process
([external pipelines §5](external-pipelines.md#5-where-a-child-runs)). Also whether a runner runs one source or a whole run's plan
(with internal parallelism, within its session broker's cap).

**Decision 7 (open, for the maintainers): the input contract a runner checks against.** Whether a runner
reads `contractLocation`, infers a contract, or checks nothing beyond the strict build of today.

**Decision 8 (open, for the host): per-connection admission of runners.** How many runners the host
starts at once against one connection, given `runner cap × concurrent runners per connection`
sessions on the database. The host decides; Publisher's part is the runner's own cap
([§7](#7-database-sessions)).

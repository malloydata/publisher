# The build runner

> **Status: proposed skeleton; nothing here ships.** A build runner is a Publisher started for
> exactly one build. This page records what existing docs already say about an instructed build,
> and lists everything else as an open decision for the maintainers. It invents no design. Proposals
> from the [ingest](ingest.md) design sit under the decisions they answer, each still open.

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
  instruction the run's own plan refuses is a failure carrying the plan's reason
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
- **The dlt child process.** An ingest runs dlt, which executes Python the package supplies. Whether
  that child process runs in a runner, under which of the controls above, is the security question
  this page answers once Decision 4 is decided.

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
rollups, and ingest (proposed). Each would go through the same plan entry, instruction, run,
manifest and status as the others ([shared contracts](materialization-architecture.md)).

## 9. Open decisions

**Decision 1 (open, for the maintainers): how a runner is started.** Options: (a) a command-line
mode of the server, like the existing one-shot check mode, given the version location and the
instructions; (b) a server that accepts one run request and exits when it settles; (c) another
entry point.

*Proposed ([ingest](ingest.md)):* a Publisher server the host starts for one build in a new role,
`runner`, and drives over today's API: it publishes the version from a location the host names and
starts the run with `buildInstructions` in the run request body. In role `runner` every query and
serving route answers 403 `ROLE_NOT_SERVING`, and an explicit allowlist keeps open the routes the
host drives (publish, start, read and stop the run, health). This is closest to (b), except that the
host ends the process rather than the process exiting when the run settles, which keeps Decision 2
on today's API. It meets §1's "never serves queries" while binding the one listener the host drives.
The role is a Publisher change.

**Decision 2 (open, for the maintainers): where the manifest and run status go.** Options: (a) to a
location the host names on the instructions, and the process exit code; (b) to the host by a
callback; (c) to the store a serving replica reads.

*Proposed ([ingest](ingest.md)):* nowhere new. The host reads the manifest and the run status from
the runner's run API (v0 `Materialization`, v1 `Run`), as it reads a serving Publisher's today, and
ends the process only once it has stored the manifest and distributed it. §4's concern that a
runner has no API to poll after it exits goes away: it does not exit until the host has read it.

**Decision 3 (open, for the maintainers): who emits "new data arrived".** Options: (a) the runner,
once at the end of its run; (b) the host, from the manifest it distributes; (c) both, deduplicated
by run.

*Proposed ([ingest §7](ingest.md#7-runs-readers-cadence)):* (a). An ingest is a plan entry of its
package's run, so the runner emits the one batch [inputs §6](inputs.md#6-drift-and-recovery)
defines at the end of its run, as a standalone run does.

**Decision 4 (open, for the maintainers): isolation.** Which of a lake-only identity, network
isolation and an image variant a runner requires, and whether a dlt child process runs only in a
runner.

*Proposed ([ingest §8](ingest.md#8-execution-and-security)):*

- **Credentials.** The environment's connections, a lake credential scoped to the destination, and
  the catalog's own role are the floor. A build resolves its origins by name when its plan runs, so
  a host cannot mint credentials scoped to its origins before the run. A runner holds no cloud
  identity of its own.
- **Network.** Origins are warehouses at public hosts whose addresses move, so the runner reaches
  public addresses plus the private destinations the host names; an egress host allowlist is the
  path to narrowing it to its origins and destinations.
- **Image.** The runner runs the plain Publisher image in role `runner`; a dlt child runs the `-dlt`
  variant, which adds Python and `uv`.
- **The dlt child runs only in a runner** behind a host, in its own container, mount and PID
  namespace and UID, with an allowlisted environment and a network boundary keyed on that UID that
  allows public addresses only (or a network namespace of its own). A host runs no dlt child until
  it provides these. What the child asks of whatever starts it is
  [ingest Appendix F](ingest.md#appendix-f-the-dlt-childs-contract).

**Decision 5 (open, for the maintainers): cancellation and lease.** Options: (a) a process signal
only; (b) a lease the runner renews with the host, and abandons the build when it cannot; (c) both.
And who drops a killed runner's staging tables: the next runner, the host, or a reclaimer.

*Proposed ([ingest](ingest.md)):* (a), with no lease. A running build is cancelled by today's stop
call, then the host ends the process (a signal, then a kill after a grace period); a runner whose
run has not started is ended by the signal alone. The host's run cap, enforced on the process, is
the bound, so the run leases [publisher-v1](publisher-v1.md#concurrency-and-leases) proposes are not
needed for runners. A killed runner's tables are the host's to collect, by the reclaim it already
runs ([standalone vs. hosted](materialization.md#standalone-vs-hosted-control-plane-deployments),
"Physical-table GC").

**Decision 6 (open, for the maintainers): which builds move.** Whether extracts, `#(materialize)`,
rollups and ingest all move to runners, which stay on the serving pool, and whether a standalone
Publisher keeps building in process. Also whether a runner runs one source or a whole run's plan
(with internal parallelism, within its session broker's cap).

*Proposed ([ingest](ingest.md)):* every kind moves, decided per deployment: a host with
runners builds every kind on them, and a host without builds on a serving replica and
refuses ingest. A standalone Publisher keeps building in process.

**Decision 7 (open, for the maintainers): the input contract a runner checks against.** Whether a runner
reads `contractLocation`, infers a contract, or checks nothing beyond the strict build of today.

**Decision 8 (open, for the host): per-connection admission of runners.** How many runners the host
starts at once against one connection, given `runner cap × concurrent runners per connection`
sessions on the database. The host decides; Publisher's part is the runner's own cap
([§7](#7-database-sessions)).

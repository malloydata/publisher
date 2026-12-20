# The build runner

> **Status: Decision 1 is decided, and its `role: build` process ships in 0.26.3 (#2583); installing a package and binding its build manifest from signed `https://` links ships in 0.27.0 (#2641); Decisions 2 and 3 are decided, not built; the rest is a proposed skeleton.**
> A build runner is a Publisher started for exactly one build, as `role: build`. This page records what existing docs
> already say about an instructed build, and lists everything else as an open decision for the
> maintainers. Proposals from the [ingest](ingest-design.md) design sit under the decisions they
> answer, each still open.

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
  "Physical-table GC"). An extract's generation tables and each address's head table carry the
  package's ownership mark, as every database-tier build's tables do, so an admin table write into one
  answers `409 TABLE_OWNED_ELSEWHERE`, from an admin-only process too; the host drops them through the
  serving API's `drop-storage-materialized-table`, not by writing them.
- **A lost install answers by what is missing.** A request that names an environment or package this
  process does not hold answers `404` with `reason` `ENVIRONMENT_NOT_FOUND` or `PACKAGE_NOT_FOUND`,
  never a bare `404`, so a runner whose install was lost (a restart, a fresh process) is told so and
  the host publishes the package again. `PACKAGE_NOT_FOUND` means only that the environment does not hold
  the package; a package that exists without the version is `VERSION_NOT_FOUND`. The manifest bind
  (`PUT …/versions/{version}/manifest`) answers each of the three, and `MANIFEST_UNAVAILABLE`, never
  `404`, when the manifest cannot be fetched; a malformed request to it is `400 INVALID_REQUEST`.

## 3. Inputs

| Input | Today | Open |
| --- | --- | --- |
| The package location | a placement's `location` ([inputs §2](inputs.md#2-contracts)), sent in the body of the publish a host makes, which may be a signed `https://` URL of a `.zip` for a runner with no cloud credentials (Decision 1) | none |
| `contractLocation` | none: it exists only in the proposed [inputs §2](inputs.md#2-contracts) ("Where a contract lives"), as the per-version input contract a host would store and send on every placement, bind and reload | whether a runner reads it as a placement would, so a build checks its origin against the same capture ([inputs §4](inputs.md#4-the-binding-check), "A build checks its origin first"). On v1 a runner's placement `PUT` names it, with `contractHash` ([publisher-v1 A82](publisher-v1.md#the-host-slice-of-apiv1)) |
| `buildInstructions` | the run request body ([api-doc.yaml](../api-doc.yaml) `BuildInstructions`; v1 [api-doc.v1.yaml](../api-doc.v1.yaml) `BuildInstructions`) | decided: the same shape, in the run request body (Decision 1) |
| Credentials | a serving Publisher's connections carry the credentials it serves with | credentials scoped to the build: read on its origins, write on its destinations only (Decision 4) |

## 4. Outputs

- **The manifest.** Today's run manifest (v0 `BuildManifest`, v1 `RunManifest`), with `entries` and
  `failures` as an instructed run emits them. The host reads it from the runner's run API
  (Decision 2, decided).
- **Run status.** Today's run states (v0 `MaterializationStatus`; v1 `RunStatus`: `pending`,
  `running`, `committed`, `failed`, `cancelled`). The host reads it from the runner's run API, and
  ends the process only after it has stored and distributed the manifest, so the runner does not
  exit before it is read (Decision 2, decided).
- **"New data arrived".** One batch per run, as [inputs §6](inputs.md#6-drift-and-recovery)
  defines it. The runner emits it, once, at the end of its run (Decision 3, decided).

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
  [pipeline child](external-pipelines.md) that executes code Publisher does not load (a dlt source the
  operator installed, or a built-in one; dbt models and macros the package supplies). Decided: a hosted dbt run needs runner isolation, the same as dlt.
  Relayed, to confirm: it runs only in a per-build runner ([dbt §9](dbt.md#9-hosted));
  the child's identity holds only its target connection's credential, with no lake key; its egress
  reaches the warehouse only (its query hosts, and the authentication, certificate-status, staging
  and result-download endpoints its driver needs), since its deps are vendored; and parsing never
  runs on a serving worker. For a dlt child, whether it runs only in a runner, and under which of
  the controls above, stays open, as Decision 4
  ([external pipelines §5](external-pipelines.md#5-where-a-child-runs) says the same).

## 7. Database sessions

From the [database-sessions design](database-sessions.md) (#2456, merged; the Postgres broker it
describes is built, #2461), as changed in 0.27.0: the connection is the unit of isolation, and
nothing is kept per database.

- **A runner has its own session broker, with per-connection pools.** A runner is its own Publisher
  process, so it has its own broker and the same pools a serving Publisher has: for each
  connection it uses, a `query` pool and a `build` pool (`sessions.queryPoolSize`,
  `sessions.buildPoolSize`, or the connection's own `queryPoolSize` and `buildPoolSize`), and a
  catalog connection whose `query` pool carries its catalog reads. The per-database runner cap once
  planned (`sessions.runnerPerDatabase`, 3 per database) is retired before it was built.
- **The host budgets runners per connection.** Admitting runners per connection is the host's
  decision (Decision 8), and so is each runner's share: the host budgets
  `(query + build + catalog query) × concurrent runners` for each connection, beside the serving
  servers' own, against what the database allows. A database's total follows from connections ×
  processes × pool sizes; Publisher makes no database-wide check.
- **A runner may run a whole run's plan with internal parallelism,** within its connections'
  pools. Whether a runner runs one source or a whole plan stays open (Decision 6).
- **A DuckDB attach to Postgres reserves from the build pool.** A build whose DuckDB session
  attaches to a Postgres origin reserves two slots of that connection's `build` pool, the attach's
  session and its own statement's, so the default `build` pool of 2 holds one federated build.

## 8. Which builds move here

Candidates to move off the serving pool, each open (Decision 6): extracts, `#(materialize)` tables,
rollups, ingest (planned for 0.28.0, #2687), and dbt runs of the [dbt child](dbt.md) (proposed). A hosted dbt run
runs only here ([§6](#6-isolation); relayed, to confirm). Each would go through the same plan entry, instruction, run,
manifest and status as the others ([shared contracts](materialization-architecture.md)).

## 9. Open decisions

**Decision 1 (decided): how a runner is started.** A Publisher server the host starts for one build
with `role: build`. `role` is `serve` (the default, which serves queries and the whole API),
`build` or `admin`; it replaces `servingApiEnabled`, which `false` still maps to `admin`, deprecated. A runner also runs with `adminApiEnabled: false`, and refuses to start with the admin API
on or `PUBLISHER_ADMIN_CATALOG_DATABASE` set, since the admin API's catalog credential reaches every catalog. The host drives it over today's
API: it publishes the version from a location the host names and starts the run with
`buildInstructions` in the run request body. A location may be a signed `https://` link, for a runner with no cloud
credentials (see "Shipped (#2641)" below). With `role: build` a method-and-path allowlist,
`BUILD_ROUTES` (`routes/role_guard.ts`), keeps open exactly the routes a host drives a build through,
and every other route answers 403 `ROLE_NOT_SERVING`:

| Method and path | What for |
| --- | --- |
| `GET /health`, `/health/liveness`, `/health/readiness`, `/metrics` | health and metrics reads |
| `GET /api/v0/status` | the server status, read after an install |
| `POST /api/v0/environments`, `PATCH …/environments/{env}` | the environment push, and a re-push of a storage destination |
| `POST …/environments/{env}/packages` | the package publish |
| `GET …/packages/{pkg}/build-plan` | the plan a host reads before it builds |
| `PUT …/packages/{pkg}/versions/{version}/manifest` | the manifest bind |
| `POST …/packages/{pkg}/materializations`, `GET` and `POST …/materializations/{id}` | the run's start, read and cancel |

That is v0's list, as `routes/role_guard.ts` holds it today. On `/api/v1` it is replaced, when v1's host
slice is built, by this one ([publisher-v1 A82](publisher-v1.md#the-host-slice-of-apiv1), decided 2026-12-17):

| Method and path (v1)                                   | What for                                                                                                          |
| ------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------- |
| `GET /health`, `/health/liveness`, `/health/readiness` | Kubernetes probes                                                                                                 |
| `GET /metrics`                                         | the observability bar                                                                                             |
| `GET /api/v1/status`                                   | read-only; its `bootId` tells the host at once that a runner restarted and lost its run                           |
| `POST /api/v1/environments`                            | the environment push: a fresh runner starts with an empty catalog, so it creates its environment                  |
| `PATCH …/environments/{environmentName}`               | a re-push to the environment it holds, such as a storage destination the first push missed                        |
| `PUT …/packages/{packageName}/versions/{versionId}`    | the placement: the version with its `serving` object, which holds its upstream entries and its `contractLocation` |
| `POST …/runs`, `GET …/runs/{runId}`                    | the run's start and read                                                                                          |
| `GET …/versions/{versionId}/build-plan`                | the plan: Credible's planner plans from this read on the runner (decided 2026-12-20)                              |
| `GET …/runs/{runId}/manifest`                          | the run's manifest, which v1 serves on its own route: the entries the host binds on a serving worker              |
| `PATCH …/runs/{runId}` with `status: "cancelled"`      | cancel: a user's cancel, or a superseded run, must stop the build before its tables are dropped                   |

A v1 runner answers the build-plan read, and of the planner's reads only that one: `BUILD_ROUTES` never
admits `GET` package (the maintainer's decision of 2026-12-20, which amends A82's "no build-plan route";
the host records the plan on the run at start, and the finalize uses the recorded plan). It has no rebind
`PATCH …/versions/{versionId}`, so no `archived` or `pinned`, and nothing that writes another version or
environment. It gets its upstream entries in the placement, not in `buildInstructions.upstreamTables`
(v1's form of v0's `referenceManifest`), which v1's run create does not carry, nor an extract instruction's
`extract.base.entry` and `extract.upstreams`: the placement's serving entries are a build's one upstream channel.

This is closest to option (b), except that the host ends the process rather than the process exiting
when the run settles, which keeps Decision 2 on today's API. It departs from §1 in four places: it
gets its version and instructions over the API rather than at start, the runner binds the main API
listener (behind the role guard, with no MCP and no Console), it does not exit when its run settles,
and it binds a manifest if the host sends one, while still serving no query. Options considered and
not taken: (a) a command-line mode of the server, like the existing one-shot check mode; (c)
another entry point.

*Closed (publisher-v1.md, A82, 2026-12-17):* this was open while v1's draft put the manifest bind
in `PATCH …/versions/{v}` beside `archived` and `pinned`. In v1 a runner never rebinds: it gets the
version and its upstream entries in one placement `PUT …/versions/{v}`, a method and path of its own,
so the v1 list above admits the `PUT` and no version `PATCH`, and `BUILD_ROUTES` stays method and path,
kept by hand rather than derived from the spec's `x-audience` marks. The `PUT` never rebinds either: a
newer serving generation answers 409 `SERVING_GENERATION_AHEAD`. A restarted runner gets a new placement.

**Shipped (#2641): installing from a signed link.** The `location` a host names on a publish may be a
signed `https://` URL of a `.zip`, and the `manifestLocation` of a bind an `https://` URL, so a runner with no
cloud credentials fetches both. A signed URL's query is a credential: it is stored, logged, traced and
answered without its userinfo, query and fragment, and a package installed from one is published again
rather than fetched again. An `https://` manifest binds to a version only, by the request that names it. The manifest a signed link read is kept in memory and may be dropped: after a restart, or on `bind_failed`, the host binds again
with a fresh link ([the one statement](packages.md#a-signed-link-after-a-restart)), and the bare recorded URL a lazy load
reads meanwhile is a fallback a later release may refuse.

**What a host does with a failed install.** A failed install or manifest bind carries a status the
host acts on:

| Answer | Reason | The host |
| --- | --- | --- |
| any 4xx but 408 and 429 | any | terminal for the install, but see the two rows below |
| 424 | `PACKAGE_FETCH_FAILED` (archive) | the location refused (nothing there, or an expired or refused signed URL): re-sign it and send again, a bounded number of times |
| 502 | `PACKAGE_FETCH_FAILED` (archive) | the location could not be reached: send again, within the start bound |
| 400 | `MANIFEST_UNAVAILABLE` (manifest bind) | the location refused the read: re-sign and send again, bounded |
| 503 | `MANIFEST_UNAVAILABLE` (manifest bind) | the location could not be reached, or the database was busy: send again |
| 422 | `MANIFEST_UNAVAILABLE` | what is at the location is not a build manifest: terminal |
| 400 | `PACKAGE_ARCHIVE_INVALID`, `INVALID_REQUEST` | the archive or location is malformed: terminal |
| 408, 429, 5xx | none | transient: send again, within the start bound |

A 413 (an archive over its size limit, or expanding past its bound) answers with no `reason`, and is terminal.

*Decided 2026-12-20 (the maintainer's decision; closes R4):* runners are built before v1's host
slice, as the service side has already built them. Until the `serving` object is on every cell, runners
keep binding through #2641's signed manifest links. In the slice a runner places its version with the
version `PUT` (no `PATCH`, synchronous; decision A82): its `serving` object carries the contract's
location and the upstream tables' entries, so there is no separate bind and no manifest fetch.

**Decision 2 (decided): where the manifest and run status go.** Nowhere new, as the ingest design's
authors proposed ([ingest §10](ingest-design.md#10-open-questions-for-the-maintainers-review)). The
host reads the manifest and the run status from the runner's run API (v0 `Materialization`, v1
`Run`), as it reads a serving Publisher's today, and ends the process only after it has stored the
manifest and distributed it. §4's concern that a runner has no API to poll after it exits goes away:
it does not exit until the host has read it. Options not taken: (a) a location the host names on the
instructions, with the process exit code; (b) a callback to the host; (c) the store a serving
replica reads.

**Decision 3 (decided): who emits "new data arrived".** (a), the runner, once at the end of its run,
as the ingest design's authors proposed. An ingest or a run of the dbt child is a plan entry of that
run ([materialization architecture](materialization-architecture.md#open-decisions), Decision 2;
[ingest §5](ingest-design.md#5-stopping-cadence-serving-retention)), so the runner emits the one
batch [inputs §6](inputs.md#6-drift-and-recovery) defines at the end of its run, as a standalone run
does. For a dbt run the batch's content is set by the outcome mapping in
[dbt §4](dbt.md#4-plan-run-and-manifest): `changed[]` names every relation the run wrote whose node
succeeded (a `no-op` node excluded), `failed[]` names every node that failed (a failing
error-severity test fails its tested model), and `asOf` is the run's start. Options not taken: (b)
the host, from the manifest it distributes; (c) both, deduplicated by run. *Decided 2026-12-20 (the
maintainer's decision), where the signal travels:* in the run's terminal report. The host reads that
report to finalize, stores it whole, deletes the runner, and acts on the signal itself; there is no new
wire, and nothing is written to the bucket.

**Decision 4 (open, for the maintainers): isolation.** Which of a lake-only identity, network
isolation and an image variant a runner requires, and whether a dlt child process runs only in a
runner. For dbt, it is decided that a hosted run needs runner isolation; the specifics are relayed,
to confirm: a hosted dbt child runs only in a runner, after the dlt prerequisites, with
its target credential only and egress to the warehouse only ([§6](#6-isolation)). A dbt runner
holds a warehouse credential, not a lake-only identity, until dbt writes into the managed lake
([dbt, future work](dbt.md#future-work)).

*Proposed (by the ingest design's authors; see
[ingest §10](ingest-design.md#10-open-questions-for-the-maintainers-review)):*

- **Credentials.** The floor is the environment's connections, a lake credential no wider than the
  storage of the tenant the build belongs to (a host's narrowest unit may hold several
  environments), and the catalog's own role; narrowing the lake credential toward the destination
  is the next step. A build resolves its origins by name when its plan runs, so a host
  cannot mint credentials scoped to its origins before the run, and it cannot narrow a warehouse
  credential at all. A runner holds no cloud identity of its own.
- **Network.** Origins are warehouses at public hosts whose addresses move, so the runner reaches
  public addresses plus the private destinations the host names; an egress host allowlist is the
  path to narrowing it to its origins and destinations.
- **Image.** The runner runs the plain Publisher image with `role: build`; a dlt child runs the
  `-dlt` variant, which adds Python and `uv`.
- **The dlt child runs only in a runner** behind a host, in its own container, mount and PID
  namespace, behind a network boundary that allows public addresses only, and under the rules of
  [ingest Appendix F](ingest-design.md#appendix-f-the-dlt-childs-own-part). A host runs no dlt child until
  it provides this isolation.

**Decision 5 (open, for the maintainers): cancellation and lease.** Options: (a) a process signal
only; (b) a lease the runner renews with the host, and abandons the build when it cannot; (c) both.
And who drops a killed runner's staging tables: the next runner, the host, or a reclaimer.

*Proposed (by the ingest design's authors; see [ingest
§10](ingest-design.md#10-open-questions-for-the-maintainers-review)):* closest to (a), with no lease. A running build is
cancelled by today's stop call, then the host ends the process (a signal, then a kill after a grace
period); a runner whose run has not started is ended by the signal alone. The bound is the host's
maximum run duration: a limit the host sets and enforces by ending the process. Publisher sets no
deadline of its own. So the run leases [publisher-v1](publisher-v1.md#concurrency-and-leases)
proposes are not needed for runners. A killed runner's tables are the host's to collect, by the
reclaim it already runs ([standalone vs.
hosted](materialization.md#standalone-vs-hosted-control-plane-deployments), "Physical-table GC").

**Decision 6 (open, for the maintainers): which builds move.** Whether extracts, `#(materialize)`,
rollups and ingest all move to runners, which stay on the serving pool, and whether a standalone
Publisher keeps building in process. Hosted dbt runs move (Decision 4; relayed, to confirm). A
standalone Publisher runs its dbt child as a child of its own process
([external pipelines §5](external-pipelines.md#5-where-a-child-runs)). Also whether a runner runs one source or a whole run's plan
(with internal parallelism, within its session broker's cap).

*Proposed (by the ingest design's authors; see [ingest
§10](ingest-design.md#10-open-questions-for-the-maintainers-review)):* every kind moves, decided per deployment: a host
with runners builds every kind on them, and a host without builds on a serving replica and refuses
ingest. A standalone Publisher keeps building in process.

**Decision 7 (open, for the maintainers): the input contract a runner checks against.** Whether a runner
reads `contractLocation`, infers a contract, or checks nothing beyond the strict build of today.
On v1 a runner's placement `PUT` names `contractLocation`, so the runner holds the contract as any placement does ([publisher-v1 A82](publisher-v1.md#the-host-slice-of-apiv1)); whether its build checks against it is still this decision.

*Proposed (proposed 2026-12-17, R1–R4; pending maintainer approval):* the contract the placement's `serving` object
names (`contractLocation` with `contractHash`), which the host places with the version in `PUT …/versions/{v}`.

**Decision 8 (open, for the host): per-connection admission of runners.** How many runners the host
starts at once against one connection, given `runner cap × concurrent runners per connection`
sessions on the database. The host decides; Publisher's part is the runner's own cap
([§7](#7-database-sessions)).

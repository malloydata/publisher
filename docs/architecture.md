<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Architecture — how the pieces fit together

> What this is: the mental model for Publisher and the Malloy stack it sits on. Read it when you
> want to know which repo owns what, or how a query flows from a `.malloy` file to a rendered chart.

> **Operating model.** Publisher is a microservice that runs locally with your own permissions or
> inside your cloud behind your gateway; it does not authenticate anyone, and its access controls
> rely on that gateway. See [the operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway).

Publisher is one component of the Malloy stack. From the bottom up:

## Malloy

The core compiler and query execution engine. Malloy compiles `.malloy` files into SQL, executes
queries against databases, and returns structured `Result` objects. Malloy is a pure
JavaScript/TypeScript library with no UI or serving capabilities — it's the foundation everything
else builds on.

**Repository:** [github.com/malloydata/malloy](https://github.com/malloydata/malloy)

## Malloy Render

A visualization library that transforms Malloy `Result` objects into interactive tables, charts, and
dashboards. When Malloy executes a query, the result includes both **data** and **rendering
hints** — tags like `# bar_chart` or `# line_chart` that indicate how the data should be displayed.
Malloy Render interprets these tags and produces the appropriate visualization.

**Built with:** SolidJS and Vega/Vega-Lite. Available as both a JavaScript API (`MalloyRenderer`) and
a `<malloy-render>` web component.

**Repository:** [github.com/malloydata/malloy/packages/malloy-render](https://github.com/malloydata/malloy/tree/main/packages/malloy-render)

## Publisher

The analytics engine for Malloy. Publisher serves Malloy models over the network — to
agents, applications, and BI tools — and provides a professional UI for data exploration.

- **Server:** REST API for listing content, managing database connections, compiling models, and
  executing queries. Also provides an MCP API for AI-agent integration, including the
  [agent retrieval tools](ai-agents.md) and the agent skills as MCP prompts. Supports runtime
  [givens](givens.md) for model-driven, server-side query parameters.
- **Console:** Web interface for browsing Malloy content, exploring models with a no-code query
  builder, and viewing results.

## Publisher SDK (internal)

A React component library — API communication, query execution, Malloy Render integration, and
pre-built pages for browsing environments, packages, models, and notebooks. The **Console is built
entirely from it**, so it's best understood as the Console's internal toolkit rather than a supported
external integration path. See [embedded-data-apps.md](embedded-data-apps.md) for the advanced/internal
notes. To surface analytics, prefer the [Publisher Console](console.md), an
[HTML data app](html-data-apps.md), or the [REST/MCP APIs](api-overview.md).

## Credible (hosted)

[Credible](https://www.credibledata.com) creates and maintains Publisher, and runs it as the core of
the **AI Analytics Engine** — the hosted, governed service built around Publisher. Everything
described above is the same there: the same Malloy, the same package format, the same REST and MCP
surfaces. What Credible adds is the engine around them: managed materialization and indexing in
storage it brings along, one gateway that enforces access on every query, a concept index that gives
an agent just the slice of a model its question needs, and every surface — agents, dashboards and
workspaces, data apps and APIs — served from one model. A package published to a local Publisher and
one published to Credible are the same artifact; the [`publisher` connection type](connections.md#publisher-proxy-connections-type-publisher)
is how a local authoring loop talks to a hosted environment.

**Read more:** [credibledata.com/malloy](https://www.credibledata.com/malloy) ·
[Inside the AI Analytics Engine](https://www.credibledata.com/blog/posts/inside-the-ai-analytics-engine)

## Packages in this repo

| Package                                    | Description                                                                                                                                     |
| ------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| **[packages/server](../packages/server/)** | Express.js backend providing REST API (port 4000) and MCP API (port 4040). Loads Malloy packages, compiles queries, executes against databases. |
| **[packages/sdk](../packages/sdk/)**       | React component library the Console is built from (internal — see above).                                                                       |
| **[packages/app](../packages/app/)**       | Reference implementation and production-ready data exploration tool built with the SDK.                                                         |

## The main thread and the load workers

The server is one process with one JavaScript main thread. Its event loop serves every request (the
REST and MCP APIs, `/status` and the health probes, manifest binds) and runs every timer
(schedulers, the memory governor, leases). While code on it runs without reaching an `await`,
nothing else is served: a request that arrives waits behind it, and a host that polls `/status`
for health reads a server that stops answering for a few seconds as down.

Two kinds of work run elsewhere:

- **The package-load workers** (`package_load/package_load_worker.ts`, a pool sized by
  `packageLoad.workers`) compile a package's model files. Within a share of the job's time
  (`mainThreadWorkBudgetMs`) they also derive what the main thread would otherwise derive from the
  result: the build plan, its pre-aggregation companions, the index reaches and the render-tag
  results. They hold no connections: each schema read and connection lookup is proxied back to the
  main thread, and their result crosses back as plain data (`package_load/protocol.ts`).
- **Native work**: DuckDB queries and file and network I/O. The main thread only waits for them.

Everything else runs on the main thread, including the parts of a package load outside the worker:
preparing it (`compileConnections` in `package_load/package_load_pool.ts`, which binds the
package's extracts) and adopting its result (installing the worker's build plan, or deriving it
when the worker ran out of its share, planning the extracts, the load gates), as well as compiling
the query each request asks for.

What costs main-thread time, and at what scale:

- **Translating Malloy** parses and translates a text and every file it imports from scratch,
  unless a translated model is reused. It is synchronous between short awaits, and a source of a
  few hundred fields with joins takes hundreds of milliseconds. Work that translates per item, or
  per use of an item, multiplies that.
- **Walking a ModelDef**, **building a `QueryModel`** and computing metadata grow with a model's
  sources, fields and dimensions.
- **Production scale** is packages of hundreds of sources, thousands of fields and indexed
  dimensions, and tens of declarations (extracts, rollups) over one large source, with tens of
  packages and versions on one server. Test fixtures are a small fraction of that, so main-thread
  work is judged at this scale.

Work that grows with a package therefore runs in a load worker, or once per load behind a cache that
hits. A loop that has to stay on the main thread yields between items: `createEventLoopYielder`
(`service/event_loop_yield.ts`) checks a 10 ms budget between items and cannot interrupt one, so
each item stays short, and taking turns must not serialize the I/O the items wait on.
[performance-profile.md](performance-profile.md) has the measurements. The main-thread regression
check (`packages/server/tests/perf/main-thread/`) measures only what its fixture packages exercise.

## Materialization inside the server

Materialization (`packages/server/src/service/materialization/`) builds stored tables from a
package's declarations and answers a query from them only when the answer equals live. It owns the
bindings of those tables: when one can no longer serve a source, materialization unbinds it, and no
query, load or cache decides that for itself ([bindings](design/bindings.md)). It is five
layers with one direction of import, checked by the server's lint:

```mermaid
flowchart BT
  subgraph pure["Pure: no I/O, logger, metrics, config or clock"]
    D["domain/<br/>the shared vocabulary and its rules"]
    T["text/<br/>Malloy text in and out"]
  end
  IR["governance/ir"]
  P["plan/<br/>declarations to table plans"]
  R["run/<br/>builds, commit, reclaim"]
  S["serve/<br/>bindings, legs, verdicts"]
  F["index.ts and the package facade"]
  Q["query pipeline"]
  T --> D
  T --> IR
  P --> T
  P --> D
  P --> IR
  R --> T
  R --> D
  S --> T
  S --> D
  F --> P
  F --> R
  F --> S
  Q --> F
```

Two import rules hold the layers apart: `plan/`, `run/` and `serve/` do not import one another (run
enters plan through `run/run_plan.ts` alone), and the rest of the server imports only the module's
`index.ts` and `domain/`. Both are enforced by the import-direction lint, with the edges that remain
listed in `packages/server/materialization_allowlists.mjs`; that list only shrinks. One stored table
has three lifecycle values: what should exist (planned), what a run built (a manifest entry, the wire
type), and what a query may read (a binding). A run commits one manifest; serving reads it through
four legs (a persisted view called exactly, a persisted named query called exactly, a rollup, and the
served copy, the author's source re-rooted on its stored table) and answers live whenever none of
them can prove the same answer, or refuses where no table serves and `freshness.fallback` is `refuse`.

**The query path.** `ModelServing` (`service/query/model_serving.ts`) answers one query in six stages:
**pin** the model's snapshot once, so every leg, the run and the path report read the tables bound
at one instant; **prepare** the caller's own compile (the boundary, the caller-text guards, filter
injection); **route** over the legs `makeLegs` made for that pin, each `{ kind, applies, attempt }`;
**admit** a stored answer through `admitRead` (`domain/admission.ts`), the one decision over the
row scope, the caller's own filters, the result's order, and past a gate the gate policy, exactness,
zone, collation and a composite's row filter (its shell, `serve/read_admission.ts`, gathers the
facts over the tables the answer read, judging collation from what the bind and the build recorded
only when a rule needs it); **govern** whatever answered, the authority on every answer, routed or
live; **run** it with the
manifest or virtual map the answer names, retrying live only when every binding it read allows it;
and **report**: the caps, the metrics, the access record and the path report, all read off the one
`Answer`.

**The build path.** A package's load plans it: the load worker compiles each model and plans it in
`plan/`, which reads each declaration once (`declaration.ts`), plans and compiles each generated
companion (`#(materialize)` sources, persisted views, and rollups), and classifies each planned table's gate where its model compiled. The result is one **table plan** per
table (`TablePlan`, in `domain/table_plans.ts`), its **kind** (`persist`, `materialize`, `pair`,
`rollup` or `view`, a persisted named query's table being a `view`'s) fixed by the planner that made
it, so nothing downstream derives it; a
declaration that is not planned is a refusal or an omission. The package's plan is plain data
(`PackagePlan`, `domain/package_plan.ts`), the one plan shape that crosses the package-load worker,
derived in the load worker; `deriveBuildPlan` projects it into
the wire `BuildPlan` the REST API and a control plane read. A **run** (`run/`) takes the plan
from the version's file and the build models that a load worker compiles for it, and reads both as a
`RunPlan` (`run/run_plan.ts`): the same `PackagePlan`'s build data beside each table's live source,
the connections and the key-check compilers. A simulated build does the same. The
run's load gate reads that `PackagePlan`. It takes its instructions from that plan or from a host,
builds each table in build order in its source's own warehouse (the **database** tier) by its
**method** (a full build or a delta), checks its keys, and commits one manifest. An
[extract](extracts.md) is the one table built elsewhere, in a storage destination. Every session on a
storage destination runs its work under the DuckDB lockdown, confined to the destination's own data
path: the session's setup runs first (attaching the destination, Publisher's own session settings,
and for an extract's build attaching the origin), then the lockdown, then the build's, drop's or
listing's own SQL.
The facade then **binds** the manifest into a new snapshot, swapped by reference, and computes each
source's serve verdict and the package's warnings.

```mermaid
flowchart TB
  A["Author's files"] --> DECL["Read declarations"]
  DECL --> PLAN["Plan: one table plan per table,<br/>or a refusal or omission"]
  PLAN -->|"wire projection"| WIRE["BuildPlan<br/>REST, the control plane"]
  PLAN --> RUN["Run: its own instructions, or a host's"]
  RUN --> COL["Build in the source's own warehouse"]
  COL --> ENTRY["Manifest entry"]
  ENTRY --> COMMIT["Commit one manifest"]
  COMMIT --> BIND["Bind: a new snapshot"]
  PLAN --> BIND
  BIND --> VERDICT["Serve verdicts, package warnings"]
```

The facade (`package_materialization.ts`) is the one door to all of it for `Package` and
`Environment`. Its surface is wide (mostly one accessor or one warning list per method, plus the
binding and whether a host owns the version), its header says so, and a spec lists every public
member, so each one added or removed is a reviewed change. The list has grown; nothing makes it
shrink.

The module's [README](../packages/server/src/service/materialization/README.md) has the glossary, and
each layer's README lists its modules and what reads them.

## Hashing

Every hash, digest and identity the server derives is built from five primitives: one hash function and one
canonical encoding (`service/address/digest.ts`), the per-version file manifest, the connection's stored identity
(`storedIdentity/1`), the source text closure and the frozen type spelling (`addressSpelling/1`).
[design/hashing.md](design/hashing.md) lists them, which hash composes from which, and the hashes that keep a
preimage of their own and why. `hash_ratchet.spec.ts` holds new code to them.

## Domain model and locks

The server's state is a tree, and its locks follow the tree. [design/server-domain.md](design/server-domain.md) is
the design of record: the target model, every decision behind it, and which parts are on `main`. This section is
the short form for a contributor.

**The tree.** The server root (`EnvironmentStore`) holds environments by name. An environment holds its
connections and its packages. A package holds its versions; a versioned package's loaded versions live in the
environment's `VersionService`, an unversioned package's copy in the environment's `packages` map. A package's runs
and the stored tables they write are claimed per package (`TableClaims`, under `materialization/run/`). Each
compiled copy of a version or package is a `Package` object, swapped on reload; it is not the identity of the
package.

**The locks on `main`**, taken outermost first and never in the other direction:

| Lock                                              | Keyed by                            | Held for                                                                                                                                                                                   |
| ------------------------------------------------- | ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Environment (`EnvironmentStore`'s per-name mutex) | the environment name, case-folded   | load, reload, create, PATCH, delete of the environment                                                                                                                                     |
| Connections (`Environment`'s `connectionMutex`)   | one per environment                 | reading and writing the environment's connections                                                                                                                                          |
| Package (`Environment.withPackageLock`)           | the package name, case-folded       | the package's directory and unversioned copy, installs and reloads, moving `latest`, a versioned package's PATCH                                                                           |
| Version, then version files (`VersionService`)    | folded package and version          | a version's row, binding, archive and delete, its publish (with the promotion of `latest` on publish), a versioned run's manifest load and a version reclaim's DROPs; its folder's restore |
| Table (`TableClaims.withTableLock`)               | the package                         | which tables a run writes, drop claims, run metadata                                                                                                                                       |
| Owned name (`withOwnedNameLock`)                  | the table's leaf name, process-wide | a `name=` table's build and mark; a caller drop takes it only when free                                                                                                                    |

Below these sit leaf locks: the catalog-admin advisory locks on Postgres (per table, and per schema since 0.26.0),
the theme store, a DuckDB instance's open, the store connection's mutex and a connection's statement gate. Each
takes nothing further, except the theme store's, which goes on to take the store connection's mutex. `service/materialization/run/README.md` lists which run path takes which of the package, version,
table and owned-name locks. Two rules hold today and are kept by the design:

- **Long work stays outside the package and version locks.** A download and a build's warehouse work run with no
  lock: the result is checked against the current state under the lock and installed only if it is still current.
  The exceptions are known. A version reclaim decides under the table lock and then drops under the version lock,
  with the table lock released (the package lock as well on its retry, `retryVetoedReclaims`); the rename, superseded-generation and swept-run reclaims and a caller's drop still drop under every lock they hold: the table lock, or, for the rename and superseded-generation reclaims of an unversioned package, the package lock alone (`service/materialization/run/README.md`). A package delete's reclaim (since 0.27.0) decides under the table lock and drops holding the package lock and every version's, which it took to remove the package: the package is dying, so the DROPs block nothing live. A run's commit loads its manifest under the version lock (the package
  lock for an unversioned package) on purpose, so a query sent after `MANIFEST_FILE_READY` reads the new tables. Two paths hold a version's locks across slow work and move out in
  0.27.0: `PUT …/versions/{v}/manifest` on a cold version, which holds the version lock across the load, and a lazy
  load's restore, which holds the files lock.
- **Runs settle before locks.** A package delete aborts the package's runs and waits for them with no lock held, then takes its locks. A version reclaim aborts nothing: with no lock held it waits for the version's registered builds to settle (`versionBuildsSettled`), then takes its locks. A version delete first cancels the version's own active auto-runs (`cleanUpDeletedVersion` → `stopVersionRuns`) and then reclaims; an orchestrated run is left to the caller that instructed it. Since 0.27.0 an environment delete
  (SD-F7) marks the environment deleting, so its lookups answer 404, and then deletes each package as a package delete
  does, runs settled first; a package that cannot be reclaimed returns the environment to live and fails the delete.

These locks are maps keyed by name, and the order is enforced by review, comments and one check, `assertNoOwnedNameHeld`: the table lock and the
owned-name lock refuse to be taken under an owned-name lock, throwing under test and logging an error in
production. 0.26.0 and 0.26.1 fixed the races found against them: folded
keys, the environment lock on every environment write, `latest` moved only under the package lock (except the
promotion on publish, which moves it inside the publish, under the new version's lock, through the store's
conditional move), a package delete
that takes every version's lock first, and a version reclaim that no longer holds the table lock across its DROPs.

**Planned for 0.27.0.** One object per identity for its whole life (`PackageNode` for a package, `VersionSlot` for a version; a package's tables stay in `TableClaims` until v1's storage replaces it), each lock a field on its object, ranked by depth; one acquisition module
(`service/locks/`) with a lint and a test-only lock-order assertion, the owned-name order log kept as the one production check; dead marks
and one create/delete protocol; environment and package deletes that reclaim their tables and fail closed (a direct versioned package DELETE becomes synchronous with the warehouse); and the per-version
state now spread over `Environment` moved onto the VersionSlot. Much of it has been on `main` since 0.27.0;
[the design](design/server-domain.md) opens with what is, and [its §5](design/server-domain.md#5-phase-plan) has the phases and their order.

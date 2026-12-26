# package

## Purpose

The **copy**: one compiled, loaded instance of a package's files. `Package`
holds a package's `Model`s, its listing metadata, its build plan and bound
tables, its input contract and verdicts, its warnings, and the load gates that
decide whether it may serve at all. `Model` is one compiled `.malloy` or
`.malloynb` file inside a copy, and is what a query runs against.

A copy is not the package. The package aggregate (one per name, never
replaced while it lives), its lock and its version slots are
`service/environment/` ([README](../environment/README.md)). In the design's
words a `Package` is "one compiled copy of it"; see
[server-domain.md §1.1](../../../../../docs/design/server-domain.md#11-the-tree-sd-k-d1).

What this directory does not do:

- Decide which copy serves, or when one loads, reloads or is evicted:
  `service/environment/` and [`service/versions/`](../versions/README.md).
- Fetch a package's files: [`service/package_sources/`](../package_sources/README.md).
- Compile one model file, read Malloy's IR, or run a query:
  `service/model/`, `service/query/`.
- Plan, build or serve stored tables: `service/materialization/`. A copy
  holds its plan and bound tables, but the rules are there, and it does not
  judge whether a table still serves
  ([`docs/design/bindings.md`](../../../../../docs/design/bindings.md)).

The compile itself runs off the main thread, in [`load/`](./load/README.md).

## Interface

**Public files:** `load/package_load_pool.ts`, `load/package_load_worker.ts`,
`load_package.ts`, `model.ts`, `package.ts` and `stored_address_files.ts`.

Other imports of this directory's files are allowlisted outside imports that
stood when the rule (R21) was installed.

- [`load_package.ts`](./load_package.ts): `packageFromFolder`, the one way to
  load a package from its folder; `packageToAnswer`, the package a request
  reads; and `withModel`, one of its models. Read by `service/environment/`,
  `service/compile/`, `controller/`, `routes/`, `mcp/`, `retrieval/`,
  `usecases/` and the specs.
- [`package.ts`](./package.ts): `Package`. The options of its load say
  whether the load is a dry run, which version it is, the manifest it is about
  to bind, whether to refetch schemas, the extract environment and the input
  contract. Read by `service/environment/`, `service/server_root/`,
  `service/compile/`, `controller/`, `mcp/`, `retrieval/`, `usecases/` and
  `boot/`.
- [`model.ts`](./model.ts): `Model`, and the query types it re-exports
  (`QueryRequest`, `QueryPrivileges`, `ModelQueryResults`). Read by
  `controller/`, `usecases/`, `mcp/`, `retrieval/`, `service/compile/`,
  `service/materialization/`, `service/connections/`,
  `service/environment/` and `service/deprecated/`.
- [`package_memory_governor.ts`](./package_memory_governor.ts):
  `PackageMemoryGovernor`, constructed in `boot/main_server.ts` and handed to
  the environment store, which unloads versions under memory pressure.
- [`package_lifecycle.ts`](./package_lifecycle.ts): `PackageLifecycle`,
  `PackagePhase`, `PackageStatus`, `PackageLoadTracker`; owned by
  `Environment`.
- [`package_patch.ts`](./package_patch.ts), [`versioned_patch.ts`](./versioned_patch.ts),
  [`publish_checks.ts`](./publish_checks.ts): what a PATCH may change and the
  publish rejection text, read by `controller/package.controller.ts` and the
  environment.
- [`package_retrieval_settings.ts`](./package_retrieval_settings.ts): the
  `retrieval` block of a package's `publisher.json`, read by `retrieval/`.
- [`configured_publish_retry.ts`](./configured_publish_retry.ts),
  [`transient_retry.ts`](./transient_retry.ts): retry policy for a refused
  configured package and for work a transient database error stopped, read
  by the environment and the environment store.

## Domain model

- **`Package`** (the copy). Identified by environment, package name and, for
  a published version, its version id. Holds a map of `Model`s by path, the
  `PackageModelPolicy` they were built with, the entities every model
  declares (computed once at load), the input contract this load captured or
  was handed and the binding check's findings and verdicts
  ([`docs/inputs.md`](../../../../../docs/inputs.md)), and
  `CopyBindingFacts`: what the environment knows of this copy's binding
  while the binding is still kept per copy (see
  [server-domain.md §1.5](../../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding)).
  A reload builds a new model set and swaps it in (`reloadAllModels`).
- **`Model`**. One compiled file: its `ModelDef`, model info, type
  (`.malloy` or notebook), the bindings it serves over, and the readers the
  package sets on it (string capabilities, scope facts, input refusals).
  Hydrated from the load worker's serialized `modelDef` rather than
  recompiled.
- **`PackagePhase`** ([`package_lifecycle.ts`](./package_lifecycle.ts)). One
  per name in an environment: `configured` → `loading` → `serving` →
  `unloading`, or `failed` (kept only for a recorded problem). Staleness is
  not a phase: a stale package is `serving` with a `stale` problem
  (`StaleCompileError`). `PackageStatus` is the projection `/status` reports.
  Every move is a `PackageLifecycleEvent`; an illegal one throws
  `IllegalPackageTransitionError` under test.
- **Load gates** ([`package_load_gates.ts`](./package_load_gates.ts),
  `LoadGatedPackage`). Checks a compiled copy must pass before it serves:
  author SQL refusals, invalid annotations, the serving identity shipped by
  the worker. [`publish_checks.ts`](./publish_checks.ts) joins the
  strict-at-publish checks into one 400 message.
- **Package warnings and governance reports.** Classification coverage,
  `#(carries)` leaks and the ceiling check
  ([`classification_report.ts`](./classification_report.ts),
  [`classification_summary.ts`](./classification_summary.ts)); the
  `join-bypass` warning ([`join_bypass.ts`](./join_bypass.ts)); `#(filter)`
  note warnings ([`filter_note_warnings.ts`](./filter_note_warnings.ts)).
  See [`docs/classification.md`](../../../../../docs/classification.md) and
  [`docs/authorize.md`](../../../../../docs/authorize.md).
- **Stored-table addresses** ([`stored_address_files.ts`](./stored_address_files.ts),
  [`stored_address_port.ts`](./stored_address_port.ts)). A copy's answers for
  its stored tables' text addresses: definition texts, the package files a
  source reads, and each connection's stored identity, from the connection as
  built or from its settings alone (`configuredStoredIdentity`).
- **Memory governor** ([`package_memory_governor.ts`](./package_memory_governor.ts)).
  Samples RSS; under sustained back-pressure it releases memory and then
  unloads package versions; while stuck it fails readiness.

## Architecture

- **Loading.** `Package.create` runs under the load deadline
  (`sessions/package_load_deadline.ts`) and builds the package's `MalloyConfig`
  (its connections) on the main thread, since native handles cannot cross a
  thread. It then hands the compile to the worker pool in [`load/`](./load/README.md)
  (`getPackageLoadPool().loadPackage`), hydrates each returned model, and
  runs its named phases: checking the compiled package, quoting bound table
  names, hydrating models, discovering reports, applying the build plan,
  reading extracts, the load gates, entities and index upstreams. A failed
  load closes the package's own connections and, only for a staged install,
  removes its directory.
- **Concurrency.** A copy takes no lock of its own. The environment holds the
  package's `package` lock (unversioned) or the version's `versionSlot` lock
  while it creates, reloads or binds a copy; a served copy is read with no
  lock. Moving either tier of bound tables goes through
  `service/environment/binding/` ([README](../environment/binding/README.md));
  `reload_all_models_callers_ratchet.spec.ts` holds who may call
  `reloadAllModels`.
- **Persistence.** None directly: a copy reads its files from disk and the
  catalog through ports the environment passes in.
- **Depends on** (from `package.ts` and `model.ts`) `materialization/`,
  `model/`, `core/`, `governance/`, `extracts/`, `query/`, `reports/`,
  `inputs/`, `connections/`, `duckdb/`, `entities/`, `deprecated/`,
  `skills/`, `versions/`, `address/`, `sessions/`, `compile/`, and
  `package_sources/` (`github_url.ts`, `https_fetch.ts`).
- **Depended on by** `service/environment/` (the main caller),
  `service/server_root/`, `service/compile/`, `service/materialization/`
  (`Model` types), `controller/`, `mcp/`, `retrieval/`, `usecases/` and
  `boot/main_server.ts`.

## Where to start reading

1. [`package.ts`](./package.ts): `Package.create` and `Package.load`, then
   `reloadAllModels`.
2. [`package_lifecycle.ts`](./package_lifecycle.ts): the phases and events.
3. [`model.ts`](./model.ts): `Model` and what the package sets on it.
4. [`load/README.md`](./load/README.md): the worker the compile runs in.

# service/

The server's domain: what Publisher serves, how it is loaded, bound, queried and materialized, and the
locks that keep it consistent. The design of record is
[`docs/design/server-domain.md`](../../../../docs/design/server-domain.md); this file is the entry point
for learning that model through the code. It says what each concept is, in the design's words, and
**where its code lives on `main` today**, which is often not where the design's module map
([§4.1](../../../../docs/design/server-domain.md#41-module-map)) puts it.

**Read this first:** most of the Environment aggregate still lives in a few large files at the top of
this directory, not in a directory of its own. `environment.ts` (about 12,800 lines) holds the
`Environment` class and with it the connection set, the binding sites, the input re-checks, the
package workspace and the status projection that §4.1 plans as separate modules. `environment_store.ts`
(about 5,100) is the Server root, `package.ts` (about 7,400) the Copy, and `model.ts` (about 4,800) the
compiled model. Around them sit about 170 smaller top-level files, grouped by nothing but their names;
none of §4.1's new directories (`environment/`, `core/`) exists yet.

## The model in brief

**The tree** ([§1.1](../../../../docs/design/server-domain.md#11-the-tree-sd-k-d1)):
Server root → Environment → Package → Version → Copy. `EnvironmentNode` and `PackageNode` carry
`life: creating | live | deleting | dead`
([§1.2](../../../../docs/design/server-domain.md#12-identities-registries-and-object-life-sd-k-d2)).
A `VersionSlot` has no `life`: its `PackageNode` makes it when first asked and drops it once it is
idle (`releaseSlot`, `releaseIdleSlots`); a Copy has none either.

| Concept                     | What it is                                                                           | Where it lives today                                                                                                                                                                                                                                                                                                             |
| --------------------------- | ------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Server root**             | the environment registry, the store, boot and config                                 | `environment_store.ts` (`EnvironmentStore`); `environment_node.ts` (`EnvironmentRegistry`, `EnvironmentNode`: the `server` and `environment` locks); `registry_keys.ts` (`EnvironmentKey`, `PackageKey` codecs); `environment_ports.ts` (the narrow roles adapters take); `store_rows_missing.ts` (boot check); `theme_store.ts` |
| **Environment**             | one environment: its packages, connections, destinations, and everything per version | `environment.ts` (`Environment`). Not yet split: see "The Environment today" below                                                                                                                                                                                                                                               |
| **Package** (`PackageNode`) | a package name in an environment: its version slots, `scope`, `latest`, lifecycle    | `package_node.ts` (`PackageNode`, `PackageRegistry`: the `packages`, `package` and `packagePlacement` locks); `package_lifecycle.ts` (`PackageLifecycle`, `PackageLoadTracker`); `latest` and the version rules in `versions/version_service.ts`                                                                                 |
| **Version** (`VersionSlot`) | one version, or an unversioned package's one copy: row, files, owner, runtime state  | `version_slot.ts` (`VersionSlot`, `VersionPhase`, `LEGAL_FROM`, the `versionSlot` and `versionSlotFiles` locks); `versions/` (rows, files, the resident-copy cache, the owner)                                                                                                                                                   |
| **Copy**                    | a compiled package value, swapped freely; the `Package` class                        | `package.ts` (`Package`), with `package_load_*.ts`, `package_manifest.ts`, `package_memory_governor.ts`; one `Model` (`model.ts`) per model file; compilation runs in `../package_load/` (the load worker)                                                                                                                       |

A Copy is not an aggregate. The resident copy of a version is `VersionCache.peek`
(`versions/version_cache.ts`), never mirrored on the slot.

**The VersionSlot** ([§1.5](../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding)).
The per-version state that used to be maps on `Environment` is now fields of `VersionSlot`: `inputs`
(applied generation, last verdicts, host refusals, re-check timers), `retries`, `bindAttempts`,
`builds`, `copies`, `owner`. `apply(event)` is the only mutator of its phase, checked against `LEGAL_FROM`, and also applies the
cleanup events (`recordDiscarded`, `packageRetired`, `hostMarkCleared`, `delete`); `environment.ts`
writes `inputs.*`, `retries` and `builds.inFlight` directly. Not a v1 Slot:
a VersionSlot is always one version, whatever the package's `scope`.

**The run aggregate** ([§1.6](../../../../docs/design/server-domain.md#16-the-run-aggregate-and-the-host-contract)).
A materialization run, its lease, its abort and its tables. In `materialization/run/`:
`run_lifecycle.ts` (`VALID_TRANSITIONS`, cancellation, the settle), `materialization_service.ts`,
`table_claims.ts` (`TableClaims`: write and drop claims, run metadata, the `tableSet` lock),
`table_ownership.ts` (the `tableName` lock), `reclaimer.ts`, `manifest_committer.ts`. The TableSet is
a term of the model only; its state stays in `TableClaims`.

**Ownership** ([§1.4](../../../../docs/design/server-domain.md#14-ownership)). Who controls a version:
`standalone` or `host:<id>`. `versions/version_owner.ts` (`VersionOwner`, `ownerPolicy`) and the
`VersionSlot.owner` field; `Environment` still answers host ownership in several places
(`isHostOwned` in `environment.ts`).

**Binding**. What a loaded copy serves: the database tables its models compile over and the extract
generations they read. `binding/` (`BindingCoordinator`, the one writer; `BIND_POLICY`, one row per bind
site; `binding_sources.ts`); the per-copy facts in `materialization/binding_lifecycle.ts`; the binding
records in `inputs/binding_record.ts`. The bind sites themselves are still mostly methods of
`Environment` ([§4.2](../../../../docs/design/server-domain.md#42-seams), "Binding").

**Inputs and contracts** ([`docs/inputs.md`](../../../../docs/inputs.md)). A version's input contracts
and the binding check that holds each input to its contract: `inputs/`. The re-checks and refused-input
timers that act on a version are `Environment` methods over `VersionSlot.inputs`.

**Materialization** ([`docs/materialization.md`](../../../../docs/materialization.md),
[`docs/extracts.md`](../../../../docs/extracts.md)). Stored tables and extracts: `materialization/`
(its own README is the domain model of record) and `extracts/`.

**Sessions** ([`docs/database-sessions.md`](../../../../docs/database-sessions.md)). Database sessions,
pooled per connection by the broker: `sessions/`. DuckDB's own instances and sessions (one instance per
file, the lockdown, the statement gate, destination sessions, memory) are the top-level `duckdb_*.ts`,
`destination_session*.ts` and `statement_*.ts` files.

**Connections and governance.** A connection's build, config and type are `connection.ts`,
`connection_config.ts`, `connection_type.ts` and `dialects/` (one module per connection type). Access
control is split between `governance/` (the gate record, givens, the query governor, `ir/`) and
top-level files: `authorize*.ts`, `gate_*.ts`, `filter_binding_guard.ts`, `caller_joins.ts`,
`classification*.ts`, `surface_view.ts`, `access_record.ts`.

**The query path.** `model.ts` (`Model.runQuery`) → `model_serving.ts` (the pipeline) →
`query_serving.ts` and `query_router.ts` (which leg answers) → `query_execution.ts` (run and serialize).
`run_model_query.ts` is the part REST and MCP share. `/compile` is `compile_source.ts`.

### The Environment today

`Environment` composes what §4.1 plans as separate modules. Where each planned seam is now:

| Planned (§4.1, §4.2)                                | Today                                                                                                                                        |
| --------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `package_node.ts`, `version_slot.ts`                | built, as top-level files                                                                                                                    |
| `plan_refresh_queue.ts` (`PlanRefreshQueue`)        | built, top-level; `Environment` holds one                                                                                                    |
| `binding/` (`BindingCoordinator`, `BindingSources`) | built as `service/binding/`; the bind sites that call it are still mostly `Environment` methods                                              |
| `connection_set.ts` (`ConnectionSet`)               | not built: `apiConnections`, `destinations`, both Malloy configs, `connectionGeneration` and the `connections` lock are `Environment` fields |
| `inputs_coordinator.ts`                             | not built: `recheckVersion` and the refused-recheck timers are `Environment` methods                                                         |
| `package_workspace.ts`                              | not built: staging, swap, rollback and model-file writes are `Environment` methods                                                           |
| `status_projection.ts`                              | partly: `status_snapshot.ts` holds the version rows; the rest is `Environment` methods                                                       |

## Locks

The ranks are in `locks/ranks.ts` ([§2.1](../../../../docs/design/server-domain.md#21-ranks)); a lock
is a `Lock` field on what it guards, and each owner takes it with `lock.run(fn)` or `acquire()`,
nesting by hand in rank order. Of `locks/index.ts`, only `locks.detach` has production callers;
`locks.with` and `locks.within` are exercised only by `locks.spec.ts`. Top to bottom: `server` 5 (`EnvironmentRegistry`),
`environment` 10 (`EnvironmentNode`), `connections` 20 (a field of `Environment`), `packages` 25
(`PackageRegistry`), `package` 30 and `packagePlacement` 47 (`PackageNode`), `versionSlot` 40 and
`versionSlotFiles` 45 (`VersionSlot`), `syncChild` 48 (`ChildRuns`, `ingest/child_transport.ts`), `tableSet` 50 (`TableClaims`, keyed by package), `tableName` 60
(`table_ownership.ts`, keyed by `leafKey`), `themeStore` 85, `storeConn` 95 (`storage/`) and
`statementGate` 96 (`duckdb_statement_gate.ts`). A lock is taken only while every lock held has a lower
rank; peers of one rank go in key order. Under test, `locks/held.ts` throws `LockOrderError` on any
other nest; nothing of it runs in production. The Postgres advisory locks (`adminSchema`,
`adminTable`) and the admission slots are not ranked here.

## Subdirectories

| Directory                                         | Holds                                                                 |
| ------------------------------------------------- | --------------------------------------------------------------------- |
| [`binding/`](./environment/binding/README.md)                 | the one writer of what a loaded copy serves, and its bind policy      |
| [`deprecated/`](./deprecated/README.md)           | retired formats still read (`.malloynb`, `explores`)                  |
| [`dialects/`](./connections/types/README.md)               | the connection-type registry, one module per type                     |
| [`entities/`](./entities/README.md)               | what a compiled model file exposes, for discovery                     |
| [`extracts/`](./extracts/README.md)               | `#(extract)`: describing origins, binding readers                     |
| [`governance/`](./governance/README.md)           | gates, givens, the query governor, the compiled-IR readers (`ir/`)    |
| [`inputs/`](./inputs/README.md)                   | input contracts and the binding check                                 |
| [`locks/`](./locks/README.md)                     | `Lock`, ranks, the acquisition point, the test-only held set          |
| [`logs/`](./logs/README.md)                       | the log store and the built-in logs environment                       |
| [`materialization/`](./materialization/README.md) | stored tables and extract builds, and serving from them               |
| [`package_sources/`](./package_sources/README.md) | where a package's files come from (local, git, GCS, S3, Azure, HTTPS) |
| [`sessions/`](./sessions/README.md)               | the session broker                                                    |
| [`skills/`](./skills/README.md)                   | bundled and package skills                                            |
| [`versions/`](./versions/README.md)               | version rows, files, the resident-copy cache, the owner               |

## Seams and rules

The import graph is held by the `publisher/import-direction` lint rule (`IMPORT_DIRECTION_RULES` in
`packages/server/eslint.config.mjs`) and `src/import_cycles.spec.ts`
([§4.3](../../../../docs/design/server-domain.md#43-layering)). For this directory:

- Nothing here imports an adapter (`mcp/`, `controller/`, `routes/`) or `retrieval/` (R1, R4).
- An adapter reaches the environment through `environment_ports.ts`, never `environment.ts` (R16;
  today's exceptions are allowlisted). R18 already guards the planned `service/environment/`
  directory, which does not exist yet.
- Only `locks/` imports `async-mutex` (R19). New module-level state is refused
  (`publisher/module-state`, `module_state_allowlist.mjs`, shrink-only).
- Outside `materialization/`, import only its `index.ts` and `domain/` (R10).
- There is no value-import cycle; the directory graph's largest cycle is pinned in
  `import_cycles.spec.ts`.

## Where the design is ahead of the code

The design's own status lines lag `main` in places: `version_slot.ts`, `package_node.ts`,
`environment_node.ts`, `registry_keys.ts`, `locks/` and lint rules R15 to R19 exist. What is still only
planned: the `environment/` and `core/` directories, `ConnectionSet`, the inputs coordinator, the
package workspace, composite 1's lock release and the after-release events
([§3](../../../../docs/design/server-domain.md#3-composites-and-events)). See
[what is on main and what is planned](../../../../docs/design/server-domain.md#what-is-on-main-and-what-is-planned).

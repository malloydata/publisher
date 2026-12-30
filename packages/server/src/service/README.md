# service

## Purpose

The server's domain: what Publisher serves, and how it is loaded, bound, queried, governed and
materialized. The design of record is [`docs/design/server-domain.md`](../../../../docs/design/server-domain.md).
`service/` holds no loose files: each concept has a directory.

It does not speak a protocol. The REST controllers are in [`../controller/`](../controller/), the MCP
tools in [`../mcp/`](../mcp/), Express wiring in [`../routes/`](../routes/), and the use cases they share
in [`../usecases/`](../usecases/). Process start and wiring are in [`../boot/`](../boot/). The store's
drivers and records are in [`../storage/`](../storage/), settings in [`../settings/`](../settings/), and
the retrieval index behind `get_context` in [`../retrieval/`](../retrieval/).

## Interface

Most subdirectories are modules with declared public files, listed in `MODULE_PUBLIC`
([`module_public.mjs`](../../module_public.mjs), lint rule R21). A file outside a module imports only
those. `core/`, `model/`, `governance/`, `reports/` and `deprecated/` are open libraries: every file is
public, and the layer rules hold them instead. `environment/` and `materialization/` declare their
surfaces in their own lint rules (R18 and R10 in [`eslint.config.mjs`](../../eslint.config.mjs)).

The main doors, by caller:

- `boot/`, `controller/`, `mcp/` and `usecases/` reach the server root through
  [`server_root/environment_store.ts`](./server_root/environment_store.ts) (`EnvironmentStore`) and the
  narrow roles in [`server_root/environment_ports.ts`](./server_root/environment_ports.ts). A few still
  import `service/environment/environment` directly; those are allowlisted R16 violations in
  `eslint.config.mjs`, to be removed.
- Queries run through [`query/model_serving.ts`](./query/model_serving.ts); `/compile` through
  [`compile/compile_source.ts`](./compile/compile_source.ts).
- Materialization is entered through [`materialization/index.ts`](./materialization/index.ts) and
  `materialization/domain/`.
- `retrieval/` reads compiled packages through `package/` (`Package`, `Model`) and
  `server_root/environment_ports.ts`, the access controls through `governance/`, and its manifest
  settings through [`package/package_retrieval_settings.ts`](./package/package_retrieval_settings.ts).

Each child README names its own entry points and callers.

## Domain model

The tree is Server root → Environment → Package → Version → Copy
([§1.1](../../../../docs/design/server-domain.md#11-the-tree-sd-k-d1)).

| Concept                     | What it is                                                                      | Where                                                                                                    |
| --------------------------- | ------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| **Server root**             | the environment registry, the store, boot and config                            | [`server_root/`](./server_root/README.md) (`EnvironmentStore`, `EnvironmentRegistry`, `EnvironmentNode`) |
| **Environment**             | one environment: its packages, connections, destinations, per-version state     | [`environment/`](./environment/README.md) (`Environment`)                                                |
| **Package** (`PackageNode`) | a package name in an environment: its version slots, `latest`, lifecycle        | `environment/package_node.ts`                                                                            |
| **Version** (`VersionSlot`) | one version, or an unversioned package's one copy: phase, inputs, builds, owner | `environment/version_slot.ts`; rows, files, cache and owner in [`versions/`](./versions/README.md)       |
| **Copy**                    | a compiled package value; the `Package` class and its `Model`s                  | [`package/`](./package/README.md); compilation runs in the load worker, `package/load/`                  |

`EnvironmentNode` and `PackageNode` carry `life: creating | live | deleting | dead` (`Life`, in
`environment/version_slot.ts`). A `VersionSlot` moves through `VersionPhase`, checked against
`LEGAL_FROM`. The resident copy of a version is held by `VersionCache` (`versions/version_cache.ts`),
not by the slot.

The rest of the model, each with its own README: binding (`environment/binding/`, by the rule in
[`docs/design/bindings.md`](../../../../docs/design/bindings.md)), inputs and their
contracts (`inputs/`, [`docs/inputs.md`](../../../../docs/inputs.md)), stored tables and extracts
(`materialization/`, `extracts/`, [`docs/materialization.md`](../../../../docs/materialization.md),
[`docs/extracts.md`](../../../../docs/extracts.md)), access control (`governance/`), database sessions
(`sessions/`, [`docs/database-sessions.md`](../../../../docs/database-sessions.md)), and connections
(`connections/`).

## Architecture

### Subdirectories

| Directory                                         | Holds                                                                                       |
| ------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| [`server_root/`](./server_root/README.md)         | the environment registry, the store, boot checks, health, the theme row                     |
| [`admin/`](./admin/README.md)                     | the admin API's domain: DuckLake catalogs and table loads                                   |
| [`environment/`](./environment/README.md)         | the Environment aggregate, `PackageNode`, `VersionSlot`, and `binding/`                     |
| [`package/`](./package/README.md)                 | the Copy: `Package`, `Model`, lifecycle, gates, PATCH, memory governor, the load worker     |
| [`versions/`](./versions/README.md)               | version rows, files, the resident-copy cache, the owner                                     |
| [`package_sources/`](./package_sources/README.md) | where a package's files come from (local, git, HTTPS, GCS, S3, Azure)                       |
| [`compile/`](./compile/README.md)                 | `/compile`: caller-submitted text compiled against a package                                |
| [`query/`](./query/README.md)                     | the query path once a model resolves: pipeline, routing, execution, limits, timeouts        |
| [`model/`](./model/README.md)                     | compiling one model file, its load checks, and `ir/`, the compiled-IR reader                |
| [`governance/`](./governance/README.md)           | gates, givens, filters, classification, the access record                                   |
| [`reports/`](./reports/README.md)                 | what makes a file a report: `## artifact`, manifest, lint                                   |
| [`entities/`](./entities/README.md)               | what a compiled model file exposes, for discovery                                           |
| [`materialization/`](./materialization/README.md) | stored tables: plan, build, serve                                                           |
| [`extracts/`](./extracts/README.md)               | `#(extract)`: describing origins, binding readers                                           |
| [`inputs/`](./inputs/README.md)                   | input contracts and the binding check                                                       |
| [`address/`](./address/README.md)                 | stored-table addresses and the hash primitives                                              |
| [`connections/`](./connections/README.md)         | connection build, config, credentials, metadata; `types/` is one module per connection type |
| [`duckdb/`](./duckdb/README.md)                   | Publisher's DuckDB instances: lockdown, session setup, memory, the statement gate           |
| [`sessions/`](./sessions/README.md)               | database sessions pooled per connection by the broker                                       |
| [`syncs/`](./syncs/README.md)                     | an environment's dlt syncs                                                                  |
| [`skills/`](./skills/README.md)                   | bundled and package skills                                                                  |
| [`pipelines/`](./pipelines/README.md)             | what a pipeline's credential holds that is a secret                                         |
| [`ingest/`](./ingest/README.md)                   | the dlt child: its protocol, transport and work directory                                   |
| [`logs/`](./logs/README.md)                       | the log store and the built-in logs environment                                             |
| [`deprecated/`](./deprecated/README.md)           | retired formats still read (`.malloynb`, `explores`, retired manifest keys)                 |
| [`core/`](./core/README.md)                       | leaf utilities: Malloy text, identity, quoting, deadlines; `annotations/`                   |
| [`locks/`](./locks/README.md)                     | `Lock`, ranks, the test-only held set                                                       |

The layering, top to bottom, is the plan in
[`docs/design/server-structure.md` §2](../../../../docs/design/server-structure.md#2-target-tree):
`server_root/` and `admin/`, then `environment/`, then `package/` and `compile/`, then `query/`, then
the subdomains (`materialization/`, `extracts/`, `inputs/`, `versions/`, `connections/`, `duckdb/`,
`sessions/` and the rest), then `model/`, `governance/` and `reports/`, then `core/`, with `locks/`
at the bottom.

### Locks

The ranks are `LOCK_RANKS` in [`locks/ranks.ts`](./locks/ranks.ts)
([§2.1](../../../../docs/design/server-domain.md#21-ranks)). A lock is a `Lock` (or `KeyedLock`) field on
what it guards, taken with `run(fn)` or `acquire()`, nesting by hand in rank order. Top to bottom:

| Lock               | Rank | Owner                                                        |
| ------------------ | ---: | ------------------------------------------------------------ |
| `server`           |    5 | `EnvironmentRegistry` (`server_root/environment_node.ts`)    |
| `environment`      |   10 | `EnvironmentNode` (`server_root/environment_node.ts`)        |
| `connections`      |   20 | `Environment` (`environment/environment.ts`)                 |
| `packages`         |   25 | `PackageRegistry` (`environment/package_node.ts`)            |
| `package`          |   30 | `PackageNode`                                                |
| `versionSlot`      |   40 | `VersionSlot`                                                |
| `versionSlotFiles` |   45 | `VersionSlot`                                                |
| `packagePlacement` |   47 | `PackageNode`                                                |
| `dltChild`         |   48 | `ChildRuns` (`ingest/child_transport.ts`)                    |
| `dltWorkDir`       |   49 | `WorkDirClosure` (`ingest/work_dir.ts`)                      |
| `tableSet`         |   50 | `TableClaims` (`materialization/run/table_claims.ts`), keyed |
| `tableName`        |   60 | `materialization/run/table_ownership.ts`, keyed              |
| `themeStore`       |   85 | `server_root/theme_store.ts`                                 |
| `duckdbInstance`   |   93 | `duckdb/duckdb_lockdown.ts`, keyed by instance               |
| `duckdbSetup`      |   94 | `duckdb/duckdb_instance_sharing.ts`, keyed by instance       |
| `storeConn`        |   95 | the store's DuckDB and Postgres drivers (`../storage/`)      |
| `statementGate`    |   96 | `duckdb/duckdb_statement_gate.ts`                            |

A lock is taken only while every lock held has a lower rank, or the same rank in key order. Under test, `locks/held.ts` throws
`LockOrderError` on any other nest. The Postgres advisory locks and the admission slots are not ranked
here.

### Rules

The import graph is held by the `publisher/import-direction` lint rule (`eslint.config.mjs`), with
[`../import_direction.spec.ts`](../import_direction.spec.ts) and
[`../import_cycles.spec.ts`](../import_cycles.spec.ts):

- Nothing here imports an adapter (`mcp/`, `controller/`, `routes/`) (R1) or `retrieval/` (R4).
- An adapter never imports `service/environment` (R16), apart from the allowlisted pairs.
- `core/` imports only `core/`, `materialization/domain`, `settings/`, `locks/` and a few leaves (R15), apart from three allowlisted pairs ([`core/README.md`](./core/README.md)).
- `materialization/` never imports `versions/` (R17); outside it, import only its `index.ts` and
  `domain/` (R10).
- Only `locks/` imports `async-mutex` (R19).
- `address/digest.ts` imports nothing from `src/` (R20).
- New module-level state is refused (`publisher/module-state`, shrink-only allowlist).

## Where to start reading

1. [`server_root/environment_store.ts`](./server_root/environment_store.ts): boot and the environment registry.
2. [`environment/environment.ts`](./environment/environment.ts) with
   [`environment/version_slot.ts`](./environment/version_slot.ts): one environment and one version's state.
3. [`package/package.ts`](./package/package.ts): the compiled Copy.
4. [`query/model_serving.ts`](./query/model_serving.ts): how a query is answered.

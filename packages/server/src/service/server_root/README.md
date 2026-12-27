# server_root

## Purpose

The **Server root**: the one object that holds every environment of a
running server. `EnvironmentStore` opens the catalog store, reads
`publisher.config.json`, restores environments from the store and adds the
configured ones, publishes configured packages, settles writes a crash
interrupted, and reports `/status`. It is also where environments are
created, updated and deleted, and where the process's health probes and
graceful shutdown live.

In [server-domain.md §1.1](../../../../../docs/design/server-domain.md#11-the-tree-sd-k-d1)'s
tree this is the root above the environments. What it does not do:

- Hold or decide anything inside one environment (its packages, versions,
  bindings): [`service/environment/`](../environment/README.md).
- Fetch a location: [`service/package_sources/`](../package_sources/README.md);
  the store owns the one `PackageSources` and hands it down.
- The store's tables and drivers: `storage/`.
- Process entry points, listeners and argv: `boot/`.

## Interface

**Public files:** `environment_ports.ts`, `environment_store.ts` and `resource_sampler.ts`.

- [`environment_store.ts`](./environment_store.ts): `EnvironmentStore`
  (`start`, `getEnvironment`, `addEnvironment`, `updateEnvironment`,
  `deleteEnvironment`, `listEnvironments`, `getStatus`, and hook setters such
  as `setPackageLoadedHook` and `setMemoryGovernor`), `formatReadinessLine`
  (the `PUBLISHER_READY` line), `packageLoadProblems`, `unrecoverableEntries`.
  Constructed in `boot/main_server.ts` and `boot/load_and_exit.ts`
  (`boot/check.ts` imports only its type); also read by `routes/app_services.ts` and
  `controller/watch-mode.controller.ts`.
- [`environment_ports.ts`](./environment_ports.ts): the narrow roles the
  store plays (`PackageLookup`, `EnvironmentCatalog`, `EnvironmentAdmin`,
  `PackageAdmin`, `ConnectionAdmin`, `StatusReader`,
  `LoadedEnvironmentsReader`, `McpExposureReader`, `ConfigFreezeReader`,
  ...). A controller, MCP tool, use case or retrieval function takes the
  smallest role it uses, so its spec's fake names exactly what it reads.
  Imported by `controller/`, `mcp/`, `retrieval/`, `usecases/`, `routes/`
  and `service/admin/catalog_admin.ts`.
- [`resource_sampler.ts`](./resource_sampler.ts): `ResourceSampler`, this
  process's memory and CPU for `/status` `resourceUsage`. Constructed in
  `boot/main_server.ts`; the store reads it when it reports status.

Read through R21's allowlist by `boot/` and `routes/`:
[`health.ts`](./health.ts) (also `routes/main_app.ts`, `routes/admin.ts`,
`routes/mcp.ts`), [`theme_store.ts`](./theme_store.ts) (also
`controller/theme.controller.ts`) and
[`package_state_metrics.ts`](./package_state_metrics.ts) (also
`controller/package.controller.ts` and the watch-mode controller).

## Domain model

- **`EnvironmentStore`.** The environment registry, keyed as spelled, plus
  the environments that were configured but failed to load, the init error
  or empty reason `/status` reports, and the boot refusals
  (`StoreRowsMissingError`, `RecoveryUnsettledError`, `StoreUnusableError`)
  the composition root exits on.
- **`EnvironmentNode` / `EnvironmentRegistry`**
  ([`environment_node.ts`](./environment_node.ts)). The `environment` lock
  (SD-L0), one per folded name, so `Prod` and `prod` share one lock while the
  registry keeps each spelling. Every load, reload, create, update and
  delete of an environment takes it. A node's life is `creating` → `live` →
  `deleting` (`markDeleting`) → `dead` once no spelling is registered and its lock is free. The registry's
  own `server` lock reserves and removes nodes.
- **Rowless folders** ([`store_rows_missing.ts`](./store_rows_missing.ts)).
  A package folder under `publisher_data/` that no store row names is the
  trace of a lost or torn `publisher.db.wal`. A boot that finds one refuses
  to start (`store_rows_missing`) before any folder is touched; an
  interrupted write the boot cannot settle refuses with
  `recovery_unsettled`. See [`docs/local-state.md`](../../../../../docs/local-state.md).
- **Theme** ([`theme_store.ts`](./theme_store.ts)). The instance-wide theme,
  one row in the `themes` table; the config's `theme` block only seeds an
  empty table. The `themeStore` lock keeps the cache and the row in step.
- **Operational state** ([`health.ts`](./health.ts)). Ready or not; readiness
  also fails while the memory governor is stuck or the catalog is
  unreachable. `/health`, `/health/liveness`, `/health/readiness`, and the
  drain-then-shutdown on SIGTERM, SIGINT and SIGBREAK.

## Architecture

- **Boot.** `start()` runs `initialize()` once: refuse case-variant
  configured packages, open the store, check for rowless folders, settle
  interrupted creates, deletes and placements, restore environments from the
  store, add configured ones (publishing each configured package as a
  version of its location, or mounting it in place for a watched
  environment), then mark ready and print `PUBLISHER_READY`, or
  `PUBLISHER_INIT_FAILED` on failure. The signals are
  [`docs/configuration.md`, "Startup signals"](../../../../../docs/configuration.md#startup-signals).
- **Locks.** `server` (rank 5) around the registry of environment nodes,
  then `environment` (rank 10) per folded name; everything inside an
  environment is the environment's. `themeStore` (rank 85) is independent.
  See [server-domain.md §2](../../../../../docs/design/server-domain.md#2-locks).
- **Persistence.** The catalog store through `storage/StorageManager`
  (`publisher.db`, or Postgres with `store.backend=postgres`): environment,
  package and theme rows. On disk, the server root's `publisher_data/`.
- **Metrics.** [`package_state_metrics.ts`](./package_state_metrics.ts) is
  `publisher_packages{state}` read at each scrape, and the reload counter.
- **Depends on** `service/environment/`, `service/package/`,
  `service/versions/`, `service/package_sources/`, `service/syncs/`,
  `storage/`, `settings/`, and others.
- **Depended on by** `boot/`, `routes/`, and through `environment_ports.ts`
  every adapter.

## Where to start reading

1. [`environment_ports.ts`](./environment_ports.ts): the roles the rest of
   the server sees.
2. [`environment_store.ts`](./environment_store.ts): `initialize`, then
   `getEnvironment` and `addEnvironment`.
3. [`environment_node.ts`](./environment_node.ts).
4. [`health.ts`](./health.ts).

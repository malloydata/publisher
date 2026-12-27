# environment

## Purpose

The **Environment** aggregate: one named set of packages, their
connections and storage destinations, and everything that decides which copy
of each package serves. It registers packages, installs, loads, reloads,
updates and deletes them, binds published versions and their manifests,
re-checks input contracts, queues build-plan refreshes after a connection
edit, and answers the per-environment part of `/status`.

It holds the package aggregate (`PackageNode`, one per name) and the
version slot (`VersionSlot`, one per version in use). The model is
[server-domain.md §1](../../../../../docs/design/server-domain.md#1-the-model);
this directory is the `environment/` row of
[§4.1](../../../../../docs/design/server-domain.md#41-module-map).

What it does not do:

- Compile or hold a copy: that is `Package`, in
  [`service/package/`](../package/README.md).
- Version rows, version folders and the loaded-copy cache:
  [`service/versions/`](../versions/README.md). `Environment` implements its
  `VersionHost` and composes `VersionService`.
- Fetch a location: [`service/package_sources/`](../package_sources/README.md).
- The registry of environments, boot, config and health:
  [`service/server_root/`](../server_root/README.md).
- The rules of stored tables: `service/materialization/`.

## Interface

**Public files:** `environment.ts`, `package_node.ts` and `version_slot.ts`.

Lint rule R18 (SD-R16, `eslint.config.mjs`) declares this directory's surface,
not `module_public.mjs`.

- [`environment.ts`](./environment.ts): `Environment`, built by
  `Environment.create(...)`. Its methods cover packages (`getPackage`,
  `addPackage`, `installPackage`, `updatePackage`, `deletePackage`,
  `listPackages`, `describePackage`), versions (`bindVersions`,
  `getVersionService`, `rebindVersionFromStore`, `markVersionHostOwned`),
  inputs (`recheckVersion`, `pushBindingRecord`, `captureVersionContract`),
  connections and destinations (`updateConnections`,
  `setStorageDestinations`, `getMalloyConnection`), `compileSource`, and
  status (`describeForStatus`, `getFailedPackages`, `getStaleCompileErrors`).
  The environment store sets its hooks (`setPackageLoadedHook`,
  `setLatestMovedHook`, ...). Imported by `service/server_root/`,
  `controller/`, `usecases/`, `mcp/handler_utils.ts`, `retrieval/search/values.ts`,
  `service/logs/builtin_environment.ts` and `boot/main_server.ts`.
- [`package_node.ts`](./package_node.ts): `PackageNode`, `PackageRegistry`,
  `PackageScope`. Imported from outside by `service/server_root/environment_node.ts`.
- [`version_slot.ts`](./version_slot.ts): `VersionSlot`, `VersionPhase`,
  `LEGAL_FROM`, `NotLoadedCause`, `Life`. Imported by
  `service/versions/version_cache.ts`, which moves the phase.

## Domain model

- **`Environment`.** Identified by name, with a directory under the server
  root. Holds the unversioned copies by package, the `PackageRegistry`, the
  `VersionService` (bound once the environment has a registry row), the
  connections and storage destinations, the `PackageLifecycle` per package
  (`../package/package_lifecycle.ts`), configured-publish and transient
  retries, the manifests each version last bound, and a `StatusSnapshot`.
- **`PackageNode`** ([`package_node.ts`](./package_node.ts)). The package
  aggregate: one per folded name, updated in place, never replaced while it
  lives. Holds the `package` lock, the `packagePlacement` lock, the
  package's materialization `scope` (its `latest` version's), the slots of
  its versions in use, and the slot of its unversioned copy. Its life is
  `creating` → `live` → `deleting` → `dead`.
- **`VersionSlot`** ([`version_slot.ts`](./version_slot.ts)). One version's
  runtime state: the `versionSlot` and `versionSlotFiles` locks, its phase
  (`registered` / `loading` / `serving`, with the `NotLoadedCause` `/status`
  reports), its owner, input binding records and verdicts, transient
  retries, builds in flight and the copies it has served. Every phase move
  is a `VersionSlotEvent` applied through `VersionSlot.apply`, checked
  against `LEGAL_FROM`. See
  [server-domain.md §1.5](../../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding).
- **Binding.** What tables a copy compiles over and where they come from:
  [`binding/`](./binding/README.md) holds the bind sites, their policy and
  the one coordinator that moves either tier.
- **Plan refreshes** ([`plan_refresh_queue.ts`](./plan_refresh_queue.ts)).
  The queue a connection edit's build-plan refreshes run through, with a
  concurrency bound, retry with backoff of a re-derivation the load pool
  failed, and close. Nothing in it outlives the process.
- **Input checks** ([`input_check_queue.ts`](./input_check_queue.ts)). The
  queue of the background checks of versions' inputs, bounded in all and per
  connection.
- **Status snapshot** ([`status_snapshot.ts`](./status_snapshot.ts)). Each
  versioned package's registry rows and `latest`, kept current after every
  write so a `/status` poll reads no database.

## Architecture

- **Composition.** `environment.ts` and `package_node.ts` are the only
  composers (R18). `version_slot.ts` imports nothing in this directory. The
  coordinators (`binding/`, `plan_refresh_queue.ts`, `input_check_queue.ts`,
  `status_snapshot.ts`) import neither each other nor the composers, and hold no aggregate state
  of their own.
- **Locks**, outermost first
  ([server-domain.md §2](../../../../../docs/design/server-domain.md#2-locks)):
  `connections` (the environment's connection mutex), `packages` (the
  registry), `package` (a node), `versionSlot` then `versionSlotFiles` (a
  slot), then `packagePlacement`. Long work runs outside them where it can:
  downloads go to `.staging/`, a replaced tree waits in `.retired/` or
  `.restoring/` until the lock is let go, and a plan refresh derives with no
  lock and installs under the package's.
- **Persistence.** Package and version rows through `storage/` (via
  `service/versions/` and hooks the environment store attaches); package
  files under the environment's directory.
- **Depends on** `service/package/`, `service/versions/`, `service/inputs/`,
  `service/core/`, `service/connections/`, `service/materialization/`,
  `service/compile/`, `service/extracts/`, `service/duckdb/`,
  `service/locks/` and others.
- **Depended on by** `service/server_root/environment_store.ts` (which owns
  every `Environment`), the adapters above, and test harnesses.

**Planned, not built:** the other §4.1 coordinators (an inputs coordinator,
a connection set, a package workspace, a status projection) are still parts
of `environment.ts`.

## Where to start reading

1. [`package_node.ts`](./package_node.ts) and [`version_slot.ts`](./version_slot.ts):
   the two aggregates, short.
2. [`environment.ts`](./environment.ts): the class fields and the lock-order
   comment, then `getPackage` and `installPackage`.
3. [`binding/README.md`](./binding/README.md).

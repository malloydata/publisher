# storage/records

## Purpose

The TypeScript shapes of the store's main rows, as the repositories return
them. Type declarations only: no code, no SQL. The repositories that read and
write these rows are in [`duckdb/`](../duckdb/); the tables are
created by [`migrations/`](../migrations/README.md). The run types
(`Materialization`, `MaterializationTarget`) are in
[`../DatabaseInterface.ts`](../DatabaseInterface.ts), and their status type in
`service/materialization/domain/types.ts`.

## Interface

Nothing outside `storage/` imports these files directly.
[`../DatabaseInterface.ts`](../DatabaseInterface.ts) re-exports every type, and
callers import from there.

- [`environment.ts`](environment.ts): `EnvironmentRecord`
- [`package.ts`](package.ts): `PackageRecord`
- [`version.ts`](version.ts): `Version`, `NewVersion`, `VersionOrigin`,
  `VersionRestoreStatus`
- [`connection.ts`](connection.ts): `ConnectionRecord`
- [`storage_destination.ts`](storage_destination.ts): `StorageDestination`
- [`sync.ts`](sync.ts): `SyncRecord`, `SyncInput`
- [`last_compile.ts`](last_compile.ts): `LastCompile`, `ReadOutcome`,
  `PackageListRecord`

## Domain model

Each stored record has `createdAt`, `updatedAt` and `revision` (each update adds 1;
v1's ETag).

- **`EnvironmentRecord`**: `id`, `name`, `path`, `description`.
- **`PackageRecord`**: `id`, `environmentId`, `name`, `description`,
  `manifestPath`, and `latestVersion`, which only the version calls move.
- **`Version`**: one published, immutable version of a package. Identity:
  `environmentId`, `packageName`, `versionId` (the semver from its
  `publisher.json`). Files: `dirName`, `contentHash`, `fileManifest`. Origin:
  `sourceLocation` (redacted), `gitRef`, `origin` (`publish`,
  `republish`, `edit`, `migration`), `parentVersion`. Serving: `manifestPath`
  (null serves live), `hostOwned`, `owner` (`standalone` or `host:<id>`),
  `archived`, `promotedAt` / `demotedAt`, `pinned`, `seq` (the server's order
  of the package's versions), and `restoreStatus` (`hash_mismatch` when a
  missing folder's location no longer hashes to what was published).
  `NewVersion` is what a publish supplies; the registry sets the rest.
- **`ConnectionRecord`** and **`StorageDestination`**: `id`, `environmentId`,
  `name`, `type`, `config`. A destination is a separate namespace from
  connections: a model can never name it.
- **`SyncRecord`**: a dlt source in an environment, keyed by `name`: `source`,
  the owning `package`, `settings`, and write-only `secrets`. `SyncInput` is
  what a write supplies.
- **`LastCompile`**: how the last compile of a version, or of a package with no
  version, ended, with a redacted `error` when it failed. **`ReadOutcome`** is a
  compile that gave no result, because the database could not be read.
  **`PackageListRecord`**: what a package list reads of one package.

Lifecycle of a version is in
[package-versions.md](../../../../../docs/package-versions.md) and the
`versions` table in
[publisher-v1.md](../../../../../docs/publisher-v1.md).

## Architecture

Plain `interface` and `type` declarations with no imports. Their only
importer is [`../DatabaseInterface.ts`](../DatabaseInterface.ts).

## Where to start reading

1. [`version.ts`](version.ts): the richest record, with each field explained.
2. [`package.ts`](package.ts): how `latestVersion` relates to versions.

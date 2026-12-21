# syncs

## Purpose

An environment's `syncs`: each a [dlt](https://dlthub.com) source with its
settings and write-only secrets, held by the environment beside
`connections` and `storageDestinations`. This directory validates a pushed
`syncs` list, merges it into the stored one, reads it back without secrets,
and creates the lake schema a sync lands in.

The user-facing contract is
[`docs/connections.md`, "Syncs"](../../../../../docs/connections.md#syncs-syncs).
The design, including the parts not built yet, is
[`docs/ingest-design.md`](../../../../../docs/ingest-design.md).

Nothing here runs a sync. It does not own the store's sync table
(`storage/`), the environment change that writes it in one transaction
(`service/server_root/environment_store.ts`), or the schema creation itself
(`createStorageSchemas` in `service/materialization/`).

## Interface

Declared public files (`MODULE_PUBLIC` in `packages/server/module_public.mjs`):
[`sync_service.ts`](./sync_service.ts), [`sync_schemas.ts`](./sync_schemas.ts) and
[`sync_names.ts`](./sync_names.ts).

- [`sync_service.ts`](./sync_service.ts):
   - `SyncService` (`get`, `list`, `names`, `plan`, `apply`): built once by
     `service/server_root/environment_store.ts` over the store's
     `ResourceRepository`, and used there for an environment's create, update
     and read.
   - `SyncPlan`: the checked `syncs` of one push; its `decide` is handed to the
     store, which calls it with the list the writing transaction reads.
   - `refuseNestedSyncs`: refuses a connection or storage destination that
     carries `syncs`. Called by `usecases/connections.ts`.
   - `parseSyncs`, `RESERVED_SYNC_NAMES`, the `Sync` type.
- [`sync_schemas.ts`](./sync_schemas.ts): `landingSchemas` and
  `createSyncSchemas`. Called by `service/environment/environment.ts`:
  `landSyncs` creates the schemas, and `syncSchemasIn` names the schemas an
  admin write must refuse because a sync owns them.
- [`sync_names.ts`](./sync_names.ts): `SYNC_NAME`, `SYNC_SOURCE_BUILTIN` and
  `SYNC_SOURCE_FILE`, the name and `source` patterns. `ingest/work_dir.ts` reads them.

## Domain model

**`Sync`**: `name`, `source`, `package`, `settings`, `secrets`. Keyed by
(environment, name). The name is the lake schema the sync's streams land in,
so it matches `SYNC_NAME` and is not one of `RESERVED_SYNC_NAMES` (DuckDB's
reserved catalog names plus `materialized` and `staging`). `source` must be
`builtin:<name>` today; a file source is refused. `package` is stored but
nothing reads it yet.

**Secrets are write-only.** A read returns a sync without its `secrets`.
`parseSyncs` refuses a `settings` key or value that looks like a credential,
since settings come back on a read. Each secret is at least 8 characters,
and each one's size and the total are bounded so the set fits a child process's environment. No message quotes a
secret, its key or a settings value.

**Merge rules.** A pushed list replaces the environment's syncs; an entry
merges into its stored sync by name, as a connection entry does
(`mergeSyncs` from `service/connections/connection_public_view.ts`). A sync
whose `source` changes starts with no secrets. The full rule set is in
`docs/connections.md`.

**Plan, then apply.** `SyncService.plan` parses and merges against the stored
list before anything is written, so a bad push fails with a 400 first.
`SyncPlan.decide` then merges again inside the store's transaction, against
what that transaction reads; `SyncPlan.added` names the syncs it added.

**Landing schemas.** `landingSchemas` finds each storage destination that
writes the catalog of a `managed` DuckLake connection whose
`readableSchemas` list a sync, and `createSyncSchemas` creates those schemas
if they are missing. A failure is logged and the entry left out.

## Architecture

| File                                   | Holds                                                                                       |
| -------------------------------------- | ------------------------------------------------------------------------------------------- |
| [`sync_names.ts`](./sync_names.ts)     | The two patterns; imports nothing                                                           |
| [`sync_service.ts`](./sync_service.ts) | Parse and validate, merge, `SyncPlan`, `SyncService`'s reads and write, `refuseNestedSyncs` |
| [`sync_schemas.ts`](./sync_schemas.ts) | Which destination holds a schema for which sync, and creating them                          |

**Persistence.** Syncs are rows in the catalog store, read and written
through `ResourceRepository` (`getSync`, `listSyncs`, `listSyncNames`,
`updateSyncs`) from `storage/DatabaseInterface.ts`. `updateSyncs` reads and
writes in one transaction, calling `SyncPlan.decide` in between. A schema is
created in the lake through `service/materialization/`'s
`createStorageSchemas`.

**Concurrency.** No locks or state of its own; the store's transaction is
what serializes two writes.

**Dependencies in:** the API types, `errors`, `error_code`, `logger`,
`redaction`, `path_safety`, `storage/DatabaseInterface.ts` (types),
`service/connections/` (`connection_public_view.ts`, `connection_type.ts`,
`destination_overlap.ts`), `service/core/reserved_catalog_names.ts` and
`service/materialization/`.

**Dependencies out:** `service/server_root/environment_store.ts`,
`service/environment/environment.ts`, `usecases/connections.ts`.

[`sync_name_parity.spec.ts`](./sync_name_parity.spec.ts) pins the name and
`source` patterns and the reserved names, and checks them against
`api-doc.yaml` and `api-doc.v1.yaml`.

## Where to start reading

1. [`docs/connections.md`, "Syncs"](../../../../../docs/connections.md#syncs-syncs): what a sync is to a user.
2. [`sync_service.ts`](./sync_service.ts): `Sync`, then `SyncService` and `SyncPlan` at the end, then `parseSyncs`.
3. [`sync_schemas.ts`](./sync_schemas.ts).

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# storage

## Purpose

The catalog store (`publisher.db`, or a Postgres catalog): environments, packages, connections,
versions, materializations and their runs, secrets. It owns its port and its drivers; the domain
reaches it through the port, never a driver. What the store holds is
[`docs/local-state.md`](../../../../docs/local-state.md); its migrations,
[`docs/migrations.md`](../../../../docs/migrations.md). A stored row never decides whether a table still
serves a source: [`docs/design/bindings.md`](../../../../docs/design/bindings.md).

## Interface

**Public files:** `DatabaseInterface.ts`, `StorageManager.ts`, `catalog_driver.ts`, `derived_store.ts`,
`root_disk_metrics.ts`, `sealed_values.ts`, `store_directory.ts` and `mappers/`.

- [`DatabaseInterface.ts`](./DatabaseInterface.ts): the port. `ResourceRepository` and the
  materialization, version-contract and statement-handle interfaces, and their records.
- [`StorageManager.ts`](./StorageManager.ts): `StorageManager`, which opens the store, runs the
  migrations, and sweeps interrupted materialization runs.
- [`catalog_driver.ts`](./catalog_driver.ts): `CatalogDriver` and `CatalogQueries`, the statements
  a driver runs.
- [`derived_store.ts`](./derived_store.ts): `DerivedStore`, what retrieval made and can make again, in
  `publisher.db.derived`. [`derived_file.ts`](./derived_file.ts) decides where its table is, and what a
  damaged file means.
- [`root_disk_metrics.ts`](./root_disk_metrics.ts): `RootDiskSampler`, the gauges of the server
  root's free space and of the stores set aside under `.unusable/`. Constructed in
  `boot/main_server.ts`.
- [`store_directory.ts`](./store_directory.ts): `configuredStorePlaces`, where `publisher.db` is
  (`store.directory`), and the checks of that place a start runs before a store opens.
- [`sealed_values.ts`](./sealed_values.ts): `unreadableSecretField`, which finds a secret the store
  could not open, so that a connection's lookup refuses it. No key and no cipher: those are
  `secret_cipher.ts`, the store's own.
- [`mappers/`](./mappers): a record turned into the API's shape, the only part controllers and
  routes may read (R13).

## Domain model

A **record** ([`records/`](./records)) is the store's own shape of a row, not the API's (R14).
Rows that carry a secret keep it in the `secrets` table ([`secrets.ts`](./secrets.ts)) as JSON
text, sealed under `store.secretsKey` ([`secret_cipher.ts`](./secret_cipher.ts)), whose id is then in
`key_id`. With no key set it is plaintext with a null `key_id`, so protect the catalog as you would the
credentials it holds. A connection or
storage destination is read from its `settings` and that secret; `settings` also names the secret's
fields (`secretFields`, never a value), so an entry whose key is lost can still say what it needs. Its `config`, where
releases before 0.32.0 wrote the whole entry again, is `{}`: each start settles a row that still holds one
([`settle_secrets.ts`](./settle_secrets.ts)). Rows that change concurrently carry a `revision` ([`revision.ts`](./revision.ts)).

## Architecture

- [`duckdb/`](./duckdb) and [`postgres/`](./postgres): the two drivers and their repositories.
- [`migrations/`](./migrations): numbered schema migrations; a security path.
- [`catalog_shape.ts`](./catalog_shape.ts) checks a store's tables against the expected shape;
  [`unusable_store.ts`](./unusable_store.ts) recreates one the server cannot use, when configured.

- Below the domain (layer 11 of `docs/design/server-structure.md`); R14 keeps the API types out of all but `mappers/`.

## Where to start reading

1. [`DatabaseInterface.ts`](./DatabaseInterface.ts)
2. [`StorageManager.ts`](./StorageManager.ts)
3. [`duckdb/`](./duckdb)

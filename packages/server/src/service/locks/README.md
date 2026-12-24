# locks

## Purpose

The server's in-process locks, and the one place that makes them. A lock is a
field of the aggregate it guards (an environment, a package node, a version
slot, the connection set), ranked by how deep that aggregate sits in the
tree, so a lock is only ever taken while every lock its context holds has a
lower rank. Until v1's storage takes concurrency control over, these locks
are the correctness mechanism of a standalone server.

The design of record is
[server-domain.md §2, Locks](../../../../../docs/design/server-domain.md#2-locks):
[§2.1](../../../../../docs/design/server-domain.md#21-ranks) for the ranks,
[§2.2](../../../../../docs/design/server-domain.md#22-one-acquisition-point-and-its-strength-sd-b1)
for this module, [§2.3](../../../../../docs/design/server-domain.md#23-rules)
for the rules.

It does not decide what a lock guards or when it is taken: each owner does
(`service/environment/`, `service/server_root/`, `service/duckdb/`,
`service/materialization/run/`, `storage/`). The Postgres advisory locks
(`adminSchema` 68, `adminTable` 70) are not in-process mutexes and do not
live here.

## Interface

**Public files:** `index.ts`.

The module's one public file is [`index.ts`](./index.ts) (`MODULE_PUBLIC` in
`packages/server/module_public.mjs`). It exports:

- `Lock`, `KeyedLock`, `BoundedSemaphore`, `Release` (from [`lock.ts`](./lock.ts)).
- `LOCK_RANKS`, `LockKind` (from [`ranks.ts`](./ranks.ts)).
- `checkLockOrder`, `heldLocks`, `LockOrderError` (from [`held.ts`](./held.ts)).
- `locks`, with `root`, `with`, `within` and `detach`, and the `Free` and
  `Held` tokens.

Who calls it:

- Lock owners construct `Lock`s as fields: `service/server_root/`
  (`environment_node.ts`, `theme_store.ts`), `service/environment/`
  (`environment.ts`, `package_node.ts`, `version_slot.ts`), `service/duckdb/`
  (`duckdb_lockdown.ts`, `duckdb_statement_gate.ts`), and `storage/`
  (`duckdb/DuckDBConnection.ts`, `postgres/PostgresCatalogDriver.ts`).
- `service/materialization/run/` builds the two `KeyedLock`s
  (`table_claims.ts`, `table_ownership.ts`).
- `service/query/query_concurrency.ts` builds the admission slots as a
  `BoundedSemaphore`.
- Background spawns use `locks.detach`: `boot/main_server.ts`,
  `service/core/background_work.ts`, `service/environment/`,
  `service/server_root/environment_node.ts`, `service/versions/version_cache.ts`,
  `service/package/package_memory_governor.ts`, and the materialization
  scheduler, service, binding lifecycle and run lifecycle.
- The test preload `src/test_helpers/lock_order_checks.ts` (from
  `bunfig.toml`) calls `checkLockOrder()`.

Only `locks.detach` (and `locks.root` in specs) has production callers. Every
owner takes its locks through `lock.run(fn)`, or `acquire()` and
`holding(fn)`, nesting them by hand in rank order. `locks.with` and
`locks.within` are exercised only by `locks.spec.ts`.

## Domain model

**A `Lock`** ([`lock.ts`](./lock.ts)) is one `async-mutex` mutex with a `kind`
(its rank's name) and a `key` (its identity among peers of that kind). It is
not reentrant. Its owner builds it as a field and keeps it as long as the
owner lives, so there is no lock map to prune.

| Kind (rank)             | Field of                                                                                                      |
| ----------------------- | ------------------------------------------------------------------------------------------------------------- |
| `server` (5)            | `EnvironmentRegistry`, the registry of environment lock nodes (`server_root/environment_node.ts`)             |
| `environment` (10)      | an `EnvironmentNode`, one per folded name (`server_root/environment_node.ts`)                                 |
| `connections` (20)      | `Environment.connectionMutex` (`environment/environment.ts`)                                                  |
| `packages` (25)         | `PackageRegistry`, an environment's package registry (`environment/package_node.ts`)                          |
| `package` (30)          | a `PackageNode` (`environment/package_node.ts`)                                                               |
| `versionSlot` (40)      | a `VersionSlot`: its rows and copy (`environment/version_slot.ts`)                                            |
| `versionSlotFiles` (45) | a `VersionSlot`: its folder                                                                                   |
| `packagePlacement` (47) | a `PackageNode`: a new version's folder placement, and a package delete's move aside                          |
| `dltChild` (48)         | `ChildRuns`: a sync's dlt child and the handling of its events (`ingest/child_transport.ts`)                  |
| `dltWorkDir` (49)       | `WorkDirClosure`: removals in the dlt work directory (`ingest/work_dir.ts`)                                   |
| `tableSet` (50)         | a `KeyedLock` in `materialization/run/table_claims.ts`, by `envId\|package`                                   |
| `tableName` (60)        | a `KeyedLock` in `materialization/run/table_ownership.ts`, by `leafKey`                                       |
| `themeStore` (85)       | `ThemeStore` (`server_root/theme_store.ts`)                                                                   |
| `duckdbInstance` (93)   | one DuckDB instance's exclusive lane: lockdown, DuckLake attach, memory release (`duckdb/duckdb_lockdown.ts`) |
| `duckdbSetup` (94)      | the setups of the connections Malloy locks one DuckDB instance for (`duckdb/duckdb_instance_sharing.ts`)      |
| `storeConn` (95)        | the store's own DuckDB or Postgres connection (`storage/`); a leaf                                            |
| `statementGate` (96)    | a DuckDB connection's statement gate (`duckdb/duckdb_statement_gate.ts`); a leaf                              |

Paths are relative to `src/service/` except `storage/`. The ranks are
`LOCK_RANKS` ([`ranks.ts`](./ranks.ts)).

**A `KeyedLock`** is a `Lock` per key, for a lock whose holders are named by a
key rather than an object. A key's lock is removed once nobody holds or waits
for it. Only two are allowed, each until the aggregate that would own it
exists: `tableSet` (SD-L4, until a TableSet) and `tableName` (SD-L5, until
SD-B5's second step). [`keyed_lock_sites.spec.ts`](./keyed_lock_sites.spec.ts)
fails on a third, and on an exception that stops building one.

**A `BoundedSemaphore`** is a fixed number of slots, each waited for at most a
bound; `acquire()` returns `undefined` when no slot frees in time. It is
unranked. Its one use is the query admission slots.

**`Free` and `Held`** are branded tokens: `Free` is a context holding nothing,
`Held` lists the locks a `locks.with` or `locks.within` callback holds. They
are not threaded through acquiring signatures (SD-P2b is dropped); the
`_xxxLocked` naming convention marks a method that expects its caller to hold
a lock.

## Architecture

- [`index.ts`](./index.ts): the acquisition point. `locks.with(free, scopes, fn)`
  takes every lock in `scopes` sorted by rank then key, whatever order they
  are named in. `locks.within(held, deeper, fn)` takes deeper locks for the
  length of `fn` only. `locks.detach(fn)` starts background work that holds
  nothing, whatever its starter holds. `locks.root()` is an adapter's empty
  context.
- [`lock.ts`](./lock.ts): `Lock`, `KeyedLock`, `BoundedSemaphore`. The only
  `async-mutex` import in the server.
- [`ranks.ts`](./ranks.ts): `LOCK_RANKS` and `LockKind`.
- [`held.ts`](./held.ts): the test-only held set.

**The order check is test-only.** Once `checkLockOrder()` has run, each async
context carries its held set in an `AsyncLocalStorage`, and an acquire whose
rank is not above every held rank (a lower-rank nest, a reentry, a same-rank
peer out of key order) throws `LockOrderError` before it waits.
`locks.detach` starts a fresh set. In production nothing of it runs: no
setting, metric or log. The one production signal of an order fault is
`assertNoOwnedNameHeld` in `materialization/run/table_ownership.ts`.

**Dependencies.** Imports nothing outside this directory but `async-mutex`
and `node:async_hooks`. It reads no setting, so `storage/` can import it for
`storeConn` without a cycle.

**Rules.** Lint rule R19 (SD-R17, `eslint.config.mjs`): no file outside
`service/locks/` imports `async-mutex`. A hand-built promise-chain lock is the
other half of SD-R17 and is held by review alone (the binding's `commitChain`
in `materialization/binding_lifecycle.ts` is one, unranked by design). No
`new KeyedLock` outside the two exceptions.

**Planned, not built:** dead marks re-checked by `locks.with` after it takes
each lock; lint rules against capturing an outer `Free` or `Held` in a
callback; composites declaring their scopes up front through `locks.with`.

## Where to start reading

1. [`ranks.ts`](./ranks.ts): every lock and its rank.
2. [`lock.ts`](./lock.ts): the three lock types.
3. [`index.ts`](./index.ts): the acquisition point.
4. [`held.ts`](./held.ts): how the test suite catches a wrong nest.

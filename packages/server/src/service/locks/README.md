# Locks

The server's in-process locks, and the one place that makes them. A lock is a
field of the aggregate it guards (an environment, a package node, a version
slot, the connection set), ranked by how deep that aggregate sits in the
tree, so a lock is only ever taken while every lock its context holds has a
lower rank. The design of record is
[server-domain.md §2, Locks](../../../../../docs/design/server-domain.md#2-locks):
[§2.1](../../../../../docs/design/server-domain.md#21-ranks) for the ranks,
[§2.2](../../../../../docs/design/server-domain.md#22-one-acquisition-point-and-its-strength-sd-b1)
for this module, [§2.3](../../../../../docs/design/server-domain.md#23-rules)
for the rules. Until v1's storage takes concurrency control over, these locks
are the correctness mechanism of a standalone server.

## The model

**A `Lock`** (`lock.ts`) is one `async-mutex` mutex with a `kind` (its rank's
name) and a `key` (its identity among peers of that kind). It is not
reentrant. Its owner builds it as a field and keeps it as long as the owner
lives, so there is no lock map to prune:

| Kind (rank)             | Field of                                                                                       |
| ----------------------- | ---------------------------------------------------------------------------------------------- |
| `server` (5)            | `EnvironmentRegistry`, the server's registry of environment lock nodes (`environment_node.ts`) |
| `environment` (10)      | an `EnvironmentNode`, one per folded name, used for locking only (`environment_node.ts`)       |
| `connections` (20)      | `Environment.connectionMutex`                                                                  |
| `packages` (25)         | `PackageRegistry`, an environment's package registry (`package_node.ts`)                       |
| `package` (30)          | a `PackageNode` (`package_node.ts`)                                                            |
| `versionSlot` (40)      | a `VersionSlot`: its rows and copy (`version_slot.ts`)                                         |
| `versionSlotFiles` (45) | a `VersionSlot`: its folder                                                                    |
| `packagePlacement` (47) | a `PackageNode`: a new version's folder placement, and a package delete's move aside           |
| `syncChild` (48)        | `ChildRuns`: a sync's dlt child and the handling of its events (`ingest/child_transport.ts`)   |
| `tableSet` (50)         | a `KeyedLock` in `materialization/run/table_claims.ts`, by `envId\|package`                    |
| `tableName` (60)        | a `KeyedLock` in `materialization/run/table_ownership.ts`, by `leafKey`                        |
| `themeStore` (85)       | `ThemeStore`                                                                                   |
| `storeConn` (95)        | the store's own DuckDB or Postgres connection (`storage/`); a leaf                             |
| `statementGate` (96)    | a DuckDB connection's statement gate (`duckdb_statement_gate.ts`); a leaf                      |

The ranks are `LOCK_RANKS` (`ranks.ts`). The Postgres advisory locks
(`adminSchema` 68, `adminTable` 70) are not in-process mutexes and are not in
the table; the admission slots are unranked (`BoundedSemaphore`).

**A `KeyedLock`** is a `Lock` per key, for a lock whose holders are named by a
key rather than an object. A key's lock is removed once nobody holds or waits
for it. Only two are allowed, each until the aggregate that would own it
exists: `tableSet` (SD-L4, until a TableSet object, which the design has
dropped in favour of v1's `physical_tables`) and `tableName` (SD-L5, until
SD-B5's second step). `keyed_lock_sites.spec.ts` fails on a third, and on an
exception that stops building one.

**A `BoundedSemaphore`** is a fixed number of slots, each waited for at most a
bound: the query admission slots (`query_concurrency.ts`).

**The acquisition point** is `locks` (`index.ts`):

- `locks.with(free, scopes, fn)` takes every lock in `scopes` sorted by rank
  then key, whatever order they are named in.
- `locks.within(held, deeper, fn)` takes deeper locks for the length of `fn`
  only (composites 5 and 6 hold `versionSlot` across warehouse DROPs and take
  `tableSet` twice, briefly).
- `locks.detach(fn)` starts background work that holds nothing, whatever its
  starter holds; `locks.root()` is an adapter's empty context.

Today only `locks.detach` (and `locks.root` in specs) has production callers:
every owner takes its locks through `lock.run(fn)`, or `acquire()` and
`holding(fn)`, nesting them by hand in rank order. `locks.with` and
`locks.within` are exercised only by `locks.spec.ts`.
The `Free` and `Held` tokens are branded types, but they are not threaded
through acquiring signatures (SD-P2b is dropped): the `_xxxLocked` naming
convention marks a method that expects its caller to hold a lock.

**The order check is test-only** (`held.ts`). Under `NODE_ENV=test` the
preload `src/test_helpers/lock_order_checks.ts` (from `bunfig.toml`) calls
`checkLockOrder()`. From then on each async context carries its held set in
an `AsyncLocalStorage`, and an acquire whose rank is not above every held
rank (a lower-rank nest, a reentry, a same-rank peer out of key order) throws
`LockOrderError` before it waits. `locks.detach` starts a fresh set. In
production nothing of it runs: no setting, metric or log. The one production
signal of an order fault is `assertNoOwnedNameHeld` in
`materialization/run/table_ownership.ts`, which logs.

**Planned, not built:** dead marks re-checked by `locks.with` after it takes
each lock (`locks.with` reads no `life`); the lint rules against capturing an
outer `Free` or `Held` in a callback; composites declaring their scopes up
front through `locks.with`.

## Map

| File       | Holds                                                                                                                 |
| ---------- | --------------------------------------------------------------------------------------------------------------------- |
| `index.ts` | `locks.root`/`with`/`within`/`detach`, the `Free` and `Held` tokens; re-exports the rest                              |
| `lock.ts`  | `Lock`, `KeyedLock`, `BoundedSemaphore`, `Release`: the only `async-mutex` import in the server                       |
| `ranks.ts` | `LOCK_RANKS` and `LockKind`: every ranked lock and its rank                                                           |
| `held.ts`  | The test-only held set: `checkLockOrder`, `assertMayAcquire`, `runHolding`, `runFresh`, `heldLocks`, `LockOrderError` |

## Seams

- **Imports nothing** outside this directory but `async-mutex` and
  `node:async_hooks`. It reads no setting (the test preload turns the check
  on), so `storage/` can import it for `storeConn` without a cycle.
- **Imported by** every lock owner: `environment.ts`, `environment_node.ts`,
  `package_node.ts`, `version_slot.ts`, `theme_store.ts`,
  `duckdb_statement_gate.ts`, `materialization/run/table_claims.ts` and
  `table_ownership.ts`, `storage/duckdb/DuckDBConnection.ts`,
  `storage/postgres/PostgresCatalogDriver.ts`; `query_concurrency.ts` for the
  admission slots; every background spawn for `locks.detach`
  (`background_work.ts`, `plan_refresh_queue.ts`, `versions/version_cache.ts`,
  the scheduler, the run lifecycle, `main_server.ts`).
- **Rules:** import-direction rule R19 (SD-R17): no file outside
  `service/locks/` imports `async-mutex`. A hand-built promise-chain lock is
  the other half of SD-R17 and is held by review alone (the binding's
  `commitChain` in `materialization/binding_lifecycle.ts` is one, unranked by
  design). No `new KeyedLock` outside the two exceptions
  (`keyed_lock_sites.spec.ts`).

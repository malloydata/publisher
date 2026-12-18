// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { AsyncLocalStorage } from "node:async_hooks";
import { LOCK_RANKS, type LockKind } from "./ranks";

/**
 * The test-only held set (docs/design/server-domain.md §2.2): once
 * {@link checkLockOrder} has turned it on, which only the test preload
 * (src/test_helpers/lock_order_checks.ts, from bunfig.toml) does, each async context carries the locks it holds, and an
 * acquire whose rank is not above every rank held (a lower-rank nest, a
 * reentry, or a same-rank peer out of identity order) throws
 * {@link LockOrderError} before it waits, so a nest that could deadlock fails
 * the spec that reaches it. Nothing of it runs in production: no setting, no
 * metric, no log.
 *
 * A hold is marked released once its work settles: work its holder started
 * without waiting inherits the context, not the hold. Background work starts
 * from `locks.detach`, which begins a fresh set.
 */

/** A lock taken out of the order of §2.1. Thrown only while checking. */
export class LockOrderError extends Error {
   constructor(message: string) {
      super(message);
      this.name = "LockOrderError";
   }
}

interface Hold {
   readonly kind: LockKind;
   readonly key: string;
   held: boolean;
}

const holds = new AsyncLocalStorage<readonly Hold[]>();

// Off unless the test preload turns it on. Read through no setting: this
// module imports nothing, so service/locks stays a leaf that the store's own
// connections (storage/) can import.
let checks = false;

function checking(): boolean {
   return checks;
}

/**
 * Turn the held set on for this process: the test preload's call. Nothing in
 * production calls it.
 */
export function checkLockOrder(): void {
   checks = true;
}

function describe(kind: LockKind, key: string): string {
   return key === "" ? kind : `${kind}(${key})`;
}

/**
 * Throw, under test, if this context may not take `kind` on `key` now: a lock
 * of the same or a higher rank is held, unless it is a same-rank peer whose key
 * sorts before `key`.
 */
export function assertMayAcquire(kind: LockKind, key: string): void {
   if (!checking()) return;
   const rank = LOCK_RANKS[kind];
   for (const hold of holds.getStore() ?? []) {
      if (!hold.held) continue;
      const heldRank = LOCK_RANKS[hold.kind];
      if (heldRank < rank) continue;
      if (heldRank === rank && hold.key < key) continue;
      throw new LockOrderError(
         `Lock order: ${describe(kind, key)} (rank ${rank}) was taken while ` +
            `${describe(hold.kind, hold.key)} (rank ${heldRank}) was held`,
      );
   }
}

/** Run `fn` with `kind` on `key` added to this context's held set (under test). */
export function runHolding<T>(
   kind: LockKind,
   key: string,
   fn: () => Promise<T>,
): Promise<T> {
   if (!checking()) return fn();
   const hold: Hold = { kind, key, held: true };
   const done = holds.run([...(holds.getStore() ?? []), hold], fn);
   // The caller awaits `done` itself, so marking the hold released adds no
   // step to its wait.
   const release = () => {
      hold.held = false;
   };
   done.then(release, release);
   return done;
}

/** Run `fn` in a context that holds no lock (under test). */
export function runFresh<T>(fn: () => T): T {
   if (!checking()) return fn();
   return holds.run([], fn);
}

/** The locks this context holds, outermost first: for specs. */
export function heldLocks(): string[] {
   return (holds.getStore() ?? [])
      .filter((hold) => hold.held)
      .map((hold) => describe(hold.kind, hold.key));
}

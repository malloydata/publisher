// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one acquisition point (docs/design/server-domain.md §2.2, SD-B1): the
 * only module that imports `async-mutex` (the import-direction rule R19,
 * SD-R17). A lock is a {@link Lock} field on what it guards; several are
 * taken together through {@link locks.with}, which sorts them by rank and
 * identity, and a callback takes deeper ones through {@link locks.within}.
 * Background work starts from {@link locks.detach}, holding nothing.
 *
 * The `Free` and `Held` tokens are not threaded through every acquiring
 * signature (SD-P2b is dropped, SD-Q11): the `_xxxLocked` convention stays,
 * and the test-only held set (held.ts) catches a wrong nest across the suite.
 */

import { runFresh } from "./held";
import { Lock } from "./lock";
import { LOCK_RANKS } from "./ranks";

export {
   BoundedSemaphore,
   KeyedLock,
   Lock,
   releaseUnlessAborted,
   type Release,
} from "./lock";
export { checkLockOrder, heldLocks, LockOrderError } from "./held";
export { LOCK_RANKS, type LockKind } from "./ranks";

declare const freeBrand: unique symbol;
declare const heldBrand: unique symbol;

/** A context that holds no lock: what `locks.root` and `locks.detach` hand out. */
export interface Free {
   readonly [freeBrand]: true;
}

/** The locks a `locks.with` or `locks.within` callback holds. */
export interface Held {
   readonly [heldBrand]: true;
   readonly locks: readonly Lock[];
}

const FREE = Object.freeze({}) as Free;

function held(locks: readonly Lock[]): Held {
   return Object.freeze({ locks: Object.freeze([...locks]) }) as Held;
}

/** By rank, then identity: the order of §2.1. */
function inOrder(scopes: readonly Lock[]): Lock[] {
   return [...new Set(scopes)].sort(
      (a, b) =>
         LOCK_RANKS[a.kind] - LOCK_RANKS[b.kind] ||
         (a.key < b.key ? -1 : a.key > b.key ? 1 : 0),
   );
}

async function takeAll<T>(
   ordered: readonly Lock[],
   taken: readonly Lock[],
   fn: (held: Held) => Promise<T>,
): Promise<T> {
   const [next, ...rest] = ordered;
   if (next === undefined) return fn(held(taken));
   return next.run(() => takeAll(rest, [...taken, next], fn));
}

export const locks = {
   /**
    * A `Free` for an adapter (a route, the MCP server, the scheduler's tick,
    * boot, a timer): the outermost caller, which holds nothing.
    */
   root(): Free {
      return FREE;
   },

   /**
    * Run `fn` holding every one of `scopes`, taken by rank and then identity,
    * whatever order they are named in.
    */
   with<T>(
      _free: Free,
      scopes: readonly Lock[],
      fn: (held: Held) => Promise<T>,
   ): Promise<T> {
      return takeAll(inOrder(scopes), [], fn);
   },

   /**
    * Run `fn` also holding `deeper`, each of a rank above every lock `held`
    * names, for the length of `fn` only (the minimal `held.extend`, §2.2).
    */
   within<T>(
      outer: Held,
      deeper: readonly Lock[],
      fn: (held: Held) => Promise<T>,
   ): Promise<T> {
      return takeAll(inOrder(deeper), outer.locks, fn);
   },

   /**
    * Start `fn` as background work that holds no lock, whatever its starter
    * holds: the spawn for work that outlives its caller. Its outcome is its
    * own to handle, as a `void` spawn's is.
    */
   detach(fn: (free: Free) => Promise<unknown>): void {
      void runFresh(() => fn(FREE));
   },
};

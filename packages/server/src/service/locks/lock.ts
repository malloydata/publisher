// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   E_TIMEOUT,
   Mutex,
   Semaphore,
   type SemaphoreInterface,
   withTimeout,
} from "async-mutex";
import { assertMayAcquire, runHolding } from "./held";
import type { LockKind } from "./ranks";

/** Gives a lock back; calling it again does nothing. */
export type Release = () => void;

/**
 * One ranked lock (docs/design/server-domain.md §2.1): a mutex with its kind
 * and its identity. The only kind of mutex the server makes outside
 * {@link BoundedSemaphore}: the import-direction rule R19 (SD-R17) keeps
 * `async-mutex` inside service/locks/.
 */
export class Lock {
   readonly #mutex = new Mutex();

   constructor(
      readonly kind: LockKind,
      /** Its identity among peers of its kind, for the order of §2.1. */
      readonly key: string = "",
   ) {}

   /**
    * Take the lock, checking the order first (under test); the release it
    * returns is idempotent. Run the work under it through {@link holding}, or
    * use {@link run}.
    */
   acquire(): Promise<Release> {
      try {
         assertMayAcquire(this.kind, this.key);
      } catch (error) {
         return Promise.reject(error);
      }
      // The mutex is taken at this call when free, and its release is
      // already idempotent; no step is added before the grant settles.
      return this.#mutex.acquire();
   }

   /** Run `fn` counted as holding this lock (the test-only held set). */
   holding<T>(fn: () => Promise<T>): Promise<T> {
      return runHolding(this.kind, this.key, fn);
   }

   /** Run `fn` holding the lock. Not reentrant. */
   async run<T>(fn: () => Promise<T>): Promise<T> {
      const release = await this.acquire();
      try {
         return await this.holding(fn);
      } finally {
         release();
      }
   }

   /** Whether anyone holds the lock now. */
   isLocked(): boolean {
      return this.#mutex.isLocked();
   }
}

/**
 * Waits for a pending take of a lock (`acquired`, a release) unless `signal`
 * aborts first: then undefined. A lock cannot cancel one waiter, so the
 * abandoned take hands its turn straight on when it arrives; `abandoned` runs
 * once, when it is given up.
 */
export async function releaseUnlessAborted<R extends () => unknown>(
   acquired: Promise<R>,
   signal: AbortSignal,
   abandoned?: () => void,
): Promise<R | undefined> {
   let onAbort!: () => void;
   const aborted = new Promise<undefined>((resolve) => {
      onAbort = () => resolve(undefined);
      if (signal.aborted) onAbort();
      else signal.addEventListener("abort", onAbort, { once: true });
   });
   try {
      const release = await Promise.race([acquired, aborted]);
      if (!release) {
         abandoned?.();
         void acquired.then(
            (handOn) => handOn(),
            () => undefined,
         );
      }
      return release;
   } finally {
      signal.removeEventListener("abort", onAbort);
   }
}

/**
 * A {@link Lock} per key, for a lock whose holders are named by a key rather
 * than an object: the package's table lock (SD-L4, `tableSet`) and the
 * owned-name lock (SD-L5, `tableName`). A key's lock is removed once nobody
 * holds or waits for it.
 */
export class KeyedLock {
   readonly #locks = new Map<string, { lock: Lock; holders: number }>();

   constructor(readonly kind: LockKind) {}

   /** Take the lock on `key`; the release it returns is idempotent. */
   async acquire(key: string): Promise<Release> {
      let entry = this.#locks.get(key);
      if (!entry) {
         entry = { lock: new Lock(this.kind, key), holders: 0 };
         this.#locks.set(key, entry);
      }
      // Counted before the wait, so a waiter keeps the lock in the map.
      entry.holders++;
      const held = entry;
      let release: Release;
      try {
         release = await held.lock.acquire();
      } catch (error) {
         if (--held.holders === 0) this.#locks.delete(key);
         throw error;
      }
      let released = false;
      return () => {
         if (released) return;
         released = true;
         release();
         if (--held.holders === 0) this.#locks.delete(key);
      };
   }

   /**
    * Take the lock on `key` only if nobody holds or waits for it: its
    * release, or undefined. Taken synchronously, so a later `acquire` of the
    * key waits behind it.
    */
   tryAcquire(key: string): Promise<Release> | undefined {
      if (this.#locks.has(key)) return undefined;
      return this.acquire(key);
   }

   /** Run `fn` counted as holding `key` (the test-only held set). */
   holding<T>(key: string, fn: () => Promise<T>): Promise<T> {
      return runHolding(this.kind, key, fn);
   }

   async withLock<T>(key: string, fn: () => Promise<T>): Promise<T> {
      const release = await this.acquire(key);
      try {
         return await this.holding(key, fn);
      } finally {
         release();
      }
   }

   /** Keys with a holder or a waiter. */
   get size(): number {
      return this.#locks.size;
   }
}

/**
 * A fixed number of slots, waited for at most `waitMillis` each, in arrival
 * order: the admission slots, which §2.1 leaves unranked.
 */
export class BoundedSemaphore {
   readonly #semaphore: Semaphore;
   readonly #bounded: SemaphoreInterface;

   constructor(
      readonly capacity: number,
      waitMillis: number,
   ) {
      this.#semaphore = new Semaphore(capacity);
      this.#bounded = withTimeout(this.#semaphore, waitMillis);
   }

   /** Slots free now. */
   get free(): number {
      return this.#semaphore.getValue();
   }

   /** A slot's release, or undefined when none freed within the wait. */
   async acquire(): Promise<Release | undefined> {
      try {
         const [, release] = await this.#bounded.acquire();
         return release;
      } catch (error) {
         if (error === E_TIMEOUT) return undefined;
         throw error;
      }
   }
}

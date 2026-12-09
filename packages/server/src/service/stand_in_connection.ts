// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stand-in's connections (stand_in.ts): they read schemas as the real ones
 * do, but run no statement. The stand-in answers what a query would answer up
 * to running it; the statement it would run is recorded for the caller of
 * {@link runOnStandIn} to judge (does it read a stub?) and the run stops there.
 */
import { AsyncLocalStorage } from "async_hooks";
import type { Connection } from "@malloydata/malloy";

/** Thrown in place of running a statement on a stand-in. */
export class StandInRunStopped extends Error {
   constructor() {
      super("A stand-in runs no statement.");
      this.name = "StandInRunStopped";
   }
}

const run = new AsyncLocalStorage<{ sql?: string }>();

/** Run `fn` on a stand-in, and return what it threw or returned and the first statement it would have run. */
export async function runOnStandIn<T>(
   fn: () => Promise<T>,
): Promise<{ error?: unknown; sql?: string }> {
   const holder: { sql?: string } = {};
   try {
      await run.run(holder, fn);
      return { ...(holder.sql !== undefined ? { sql: holder.sql } : {}) };
   } catch (error) {
      return {
         error,
         ...(holder.sql !== undefined ? { sql: holder.sql } : {}),
      };
   }
}

const RUNS = new Set([
   "runSQL",
   "runSQLStream",
   "runSQLBlockAndFetchResultSchema",
]);

/** `connection`, its statements stopped. */
export function standInConnection(connection: Connection): Connection {
   return new Proxy(connection, {
      get(target, key, receiver) {
         const value = Reflect.get(target, key, receiver) as unknown;
         if (typeof key !== "string" || !RUNS.has(key)) {
            return typeof value === "function"
               ? (value as (...a: unknown[]) => unknown).bind(target)
               : value;
         }
         return (sql: unknown) => {
            const holder = run.getStore();
            if (holder && holder.sql === undefined && typeof sql === "string") {
               holder.sql = sql;
            }
            throw new StandInRunStopped();
         };
      },
   });
}

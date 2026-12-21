// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A fatal DuckDB error injected on a real connection's native handle, as the
// engine raises it: the first failing statement answers its own message, and
// every later call on the handle answers that the database was invalidated.
// The statement state is per handle; the instance's own `connect` follows it,
// so the fresh connection a probe opens answers the invalidated text too.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { expect } from "bun:test";
import {
   type DuckDBActiveInstance,
   instanceOfHandle,
   withFreshDuckDBConnection,
} from "../service/duckdb/duckdb_hard_close";
import { rawSQL } from "./ducklake_fake";

export const INTERNAL_ERROR =
   "INTERNAL Error: Attempted to dereference shared_ptr that is NULL!";
export const INVALIDATED_ERROR =
   "FATAL Error: Failed: database has been invalidated because of a previous fatal error. The database must be restarted prior to being used again.";

/** The node-api handle, as far as these helpers drive it. */
export type FatalFakeHandle = {
   run(sql: string): Promise<unknown>;
   stream?(sql: string): Promise<unknown>;
};

/**
 * Strand a fresh connection of the hard close's on `activeDB`: its disconnect
 * fails, so the instance's native state is unknown and its death abandons it
 * at once, as a death of an instance that attached a catalog did before
 * DuckDB 2.0. Returns the connection's real disconnect, for a spec whose
 * invalidation was not real.
 */
export async function strandInstance(
   activeDB: DuckDBActiveInstance,
): Promise<() => void> {
   let real!: () => void;
   await withFreshDuckDBConnection(activeDB, async (fresh) => {
      const native = fresh as unknown as { disconnectSync(): void };
      real = native.disconnectSync.bind(native);
      native.disconnectSync = () => {
         throw new Error("disconnect failed");
      };
   });
   return real;
}

/** `connection`'s native handle. */
export const handleOf = (connection: DuckDBConnection): FatalFakeHandle =>
   (connection as unknown as { connection: FatalFakeHandle }).connection;

/**
 * Record what `connection`'s native handle is asked for, in order: `run`,
 * `interrupt`, and each `fetchChunk` of the streaming results it opens
 * (`fetch`, or `fetch:end` once a fetch comes back empty) and their
 * `closeSync` (`close`). `onFetch` runs before and after each fetch, and
 * before each close. `restore()` puts the handle back.
 */
export function spyOnHandle(
   connection: DuckDBConnection,
   onFetch?: () => void,
): { events: string[]; fetches: number; restore: () => void } {
   type Result = {
      fetchChunk(): Promise<{ rowCount: number } | null>;
      closeSync(): void;
   };
   const native = handleOf(connection) as unknown as {
      run(sql: string): Promise<unknown>;
      interrupt(): void;
      stream(sql: string): Promise<Result>;
   };
   const { run, interrupt, stream } = native;
   const probe = {
      events: [] as string[],
      fetches: 0,
      restore: () => void Object.assign(native, { run, interrupt, stream }),
   };
   native.run = (sql) => {
      probe.events.push("run");
      return run.call(native, sql);
   };
   native.interrupt = () => {
      probe.events.push("interrupt");
      interrupt.call(native);
   };
   native.stream = async (sql) => {
      const result = await stream.call(native, sql);
      const fetchChunk = result.fetchChunk.bind(result);
      result.fetchChunk = async () => {
         onFetch?.();
         probe.fetches++;
         const chunk = await fetchChunk();
         onFetch?.();
         probe.events.push(
            !chunk || chunk.rowCount === 0 ? "fetch:end" : "fetch",
         );
         return chunk;
      };
      const closeSync = result.closeSync.bind(result);
      result.closeSync = () => {
         onFetch?.();
         probe.events.push("close");
         closeSync();
      };
      return result;
   };
   return probe;
}

/** A connection to a dead instance, as DuckDB hands one out: it opens, and every statement answers the invalidated text. */
const deadConnection = () => ({
   run: () => Promise.reject(new Error(INVALIDATED_ERROR)),
   stream: () => Promise.reject(new Error(INVALIDATED_ERROR)),
   disconnectSync() {},
   interrupt() {},
});

/** Wrap `instance`'s native `connect`: `connect` gets the one in place, so wraps compose. The one seam a spec reaches a probe's fresh connection through. */
export function onNativeConnect(
   instance: object,
   connect: (real: () => Promise<unknown>) => Promise<unknown>,
): void {
   const target = instance as { connect(): Promise<unknown> };
   const real = target.connect.bind(target);
   target.connect = () => connect(real);
}

/** Invalidate the instance `handle` is bound to, as DuckDB does when a statement dies: a fresh connection to it opens and answers the invalidated text, while one to an instance already closed fails as it does (DuckDB's own "instance closed"). For a spec that fails a handle's statement by hand. */
export function invalidateInstanceOf(handle: object): void {
   const instance = instanceOfHandle(handle)?.instance;
   if (!instance) return;
   onNativeConnect(instance, async (real) => {
      ((await real()) as { disconnectSync(): void }).disconnectSync();
      return deadConnection();
   });
}

/**
 * Make the statements `when` accepts fail on `handle` with `message`, as
 * DuckDB does. With `invalidates`, the first of them answers `message` and
 * kills the handle: every later call on it, whatever its text, answers the
 * invalidated text, and so does a fresh connection to its instance. Without
 * it the instance survives and a fresh connection runs.
 */
export function failLikeDuckDB(
   handle: FatalFakeHandle,
   message: string,
   when: (sql: string) => boolean = () => true,
   { invalidates = true }: { invalidates?: boolean } = {},
): void {
   let dead = false;
   const fail = (call: (sql: string) => Promise<unknown>) => (sql: string) => {
      if (dead) return Promise.reject(new Error(INVALIDATED_ERROR));
      if (!when(sql)) return call(sql);
      dead = invalidates;
      if (dead) invalidateInstanceOf(handle);
      return Promise.reject(new Error(message));
   };
   handle.run = fail(handle.run.bind(handle));
   if (handle.stream) handle.stream = fail(handle.stream.bind(handle));
}

/** Fail the next statement on `connection` as DuckDB answers on an instance another connection's statement invalidated: the invalidated text, so the statement is no killer. */
export async function killBySibling(
   connection: DuckDBConnection,
): Promise<void> {
   failLikeDuckDB(handleOf(connection), INVALIDATED_ERROR);
   await expect(rawSQL(connection, "SELECT 2")).rejects.toThrow(
      /^(FATAL Error: Failed: database has been invalidated|This connection's DuckDB instance)/,
   );
}

/** Fail the next statement on `connection` the way DuckDB does when it invalidates its instance. */
export async function kill(connection: DuckDBConnection): Promise<void> {
   failLikeDuckDB(handleOf(connection), INTERNAL_ERROR);
   await expect(rawSQL(connection, "SELECT 2")).rejects.toThrow(
      /^INTERNAL Error:/,
   );
}

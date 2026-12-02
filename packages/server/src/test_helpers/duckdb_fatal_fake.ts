// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A fatal DuckDB error injected on a real connection's native handle, as the
// engine raises it: the first failing statement answers its own message, and
// every later call on the handle answers that the database was invalidated.
// The statement state is per handle; the instance's own `connect` follows it,
// so the fresh connection a probe opens answers the invalidated text too.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { expect } from "bun:test";
import { instanceOfHandle } from "../service/duckdb_hard_close";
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

/** `connection`'s native handle. */
export const handleOf = (connection: DuckDBConnection): FatalFakeHandle =>
   (connection as unknown as { connection: FatalFakeHandle }).connection;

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

/** Fail the next statement on `connection` the way DuckDB does when it invalidates its instance. */
export async function kill(connection: DuckDBConnection): Promise<void> {
   failLikeDuckDB(handleOf(connection), INTERNAL_ERROR);
   await expect(rawSQL(connection, "SELECT 2")).rejects.toThrow(
      /^INTERNAL Error:/,
   );
}

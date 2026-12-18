// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   driverCodeVerdict,
   driverFailureChain,
   transientDriverMessage,
} from "./driver_errors";
import {
   ConnectionPoolExhaustedError,
   DatabaseBusyError,
   DuckDBInstanceUnrecoverableError,
   duckDBRefusalOfMessage,
   isDuckDBRefusal,
} from "./errors";
import { duckDBKillerOf, isKillerMessage } from "./service/duckdb_fatal";
import type { ObservedColumns } from "./service/materialization/domain/types";

export type DatabaseFailureClass = "fatal" | "unrecoverable" | "transient";

/**
 * The one order a database failure is read in; the first that applies wins:
 * `fatal` (it killed its DuckDB instance: never retried, never a refusal),
 * `unrecoverable` (an instance or the store is lost until a restart),
 * `transient` (an instance being replaced, a lost DuckLake catalog, or what
 * the driver's code, marker or message rules call transient), else undefined.
 * A refusal or a killer is read by its type, anywhere in the cause chain, or
 * its fixed text, before any driver code.
 */
export function databaseFailureClass(
   failure: unknown,
): DatabaseFailureClass | undefined {
   const chain = driverFailureChain(failure);
   const texts =
      typeof failure === "string" ? [failure] : chain.map((e) => e.message);
   if (duckDBKillerOf(failure) || texts.some(isKillerMessage)) return "fatal";
   const refusals = [
      ...chain.filter(isDuckDBRefusal),
      ...texts.map(duckDBRefusalOfMessage),
   ];
   if (refusals.some((r) => r instanceof DuckDBInstanceUnrecoverableError)) {
      return "unrecoverable";
   }
   if (refusals.some((r) => r !== undefined)) return "transient";
   return transientByRules(failure) ? "transient" : undefined;
}

/**
 * Whether a database error is transient: the database, or the path to it,
 * had no room for this session or this statement right now, and the same
 * work is worth trying again in a moment. A load, a rebind or a bind that
 * fails this way is retried a bounded number of times, and never takes a
 * package or a version out of service; any other failure keeps its own
 * handling. {@link databaseFailureClass} is the order it reads a failure in.
 *
 * Some transient codes are also what a misconfiguration gives: a wrong port
 * is `ECONNREFUSED`, a host that resolves to nothing reachable times out.
 * They are retried only up to the caller's cap, after which the failure is
 * reported with the attempts made and the last error, so a wrong host or
 * port still surfaces.
 */
export function isTransientDatabaseError(error: unknown): boolean {
   return databaseFailureClass(error) === "transient";
}

/**
 * The rules for a failure no fatal error or refusal explains. Read from the
 * driver's `code` first, on the error and every error it wraps: a code that
 * says the failure is permanent (a refused login, a database that does not
 * exist, a full disk, a statement timeout) wins over anything its message
 * says. Only an error with no telling code is read by its message, which a
 * schema read reports as text with the code dropped
 * (`Error fetching schema for <table>: <driver message>`).
 */
function transientByRules(error: unknown): boolean {
   if (typeof error === "string") return transientDriverMessage(error);
   const chain = driverFailureChain(error);
   for (const current of chain) {
      const verdict = driverCodeVerdict(current);
      if (verdict !== undefined) return verdict;
   }
   for (const current of chain) {
      if (current instanceof TransientTableReadError) return true;
      if (current instanceof ConnectionPoolExhaustedError) return true;
      if (current instanceof DatabaseBusyError) {
         return isTransientDatabaseMessage(current.detail);
      }
      if (transientDriverMessage(current.message)) return true;
   }
   return false;
}

/**
 * {@link isTransientDatabaseError} for a driver's message alone: what a schema
 * read reports. Matched at the start of the driver's own text (after the
 * schema read's prefix), so a deterministic error that quotes a name or SQL
 * containing one of these phrases never matches.
 */
export function isTransientDatabaseMessage(
   message: string | undefined,
): boolean {
   return databaseFailureClass(message) === "transient";
}

/**
 * A manifest bind stopped before it applied anything, because its read of
 * the columns of the tables it binds failed on a transient database error.
 * Each table's read reports `transient` itself, and only its message, so
 * the driver's error is not at hand: this is transient by construction.
 * Thrown only where a binding already serves, which keeps serving, as a
 * refresh keeps the stored tables of an upstream it could not read; the
 * bind is tried again (`Environment.bindManifest`).
 */
export class TransientTableReadError extends Error {
   constructor(
      /** The tables whose read failed transiently, by content address. */
      readonly sourceEntityIds: readonly string[],
      /** The last such read's error, as the read reported it (redacted). */
      readonly detail: string | undefined,
   ) {
      super(
         `The columns of ${sourceEntityIds.length} table(s) the build manifest binds could not be read now` +
            (detail ? ` (${detail})` : "") +
            ", so it was not bound; the tables bound before it keep serving",
      );
      this.name = "TransientTableReadError";
   }
}

/**
 * Throw {@link TransientTableReadError} when a bind's read of its tables
 * (`observed`, by content address) left unread, on a transient error, a
 * table at an address the package serves from a stored table now
 * (`served`). An address served live now gains nothing from holding the
 * bind back: it binds, answers live, and is read again.
 */
export function refuseTransientlyUnread(
   observed: ReadonlyMap<string, ObservedColumns> | undefined,
   served: ReadonlySet<string>,
): void {
   if (!observed || served.size === 0) return;
   const unread = [...observed].flatMap(([id, o]) =>
      "unread" in o && o.transient && served.has(id)
         ? [{ id, detail: o.detail }]
         : [],
   );
   if (unread.length === 0) return;
   throw new TransientTableReadError(
      unread.map((u) => u.id),
      unread[unread.length - 1].detail,
   );
}

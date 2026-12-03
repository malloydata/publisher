// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { causeChain, hasDeterministicMarker } from "./driver_errors";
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
   const chain = failureChain(failure);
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

/** The error and every error it wraps, a multi-address connect's members included. */
function failureChain(failure: unknown): Error[] {
   // A host name with several addresses (`localhost`) fails as an
   // AggregateError with an empty message: its members say why.
   return [...causeChain(failure)].flatMap((e) =>
      e instanceof AggregateError
         ? [e, ...e.errors.flatMap((member) => [...causeChain(member)])]
         : [e],
   );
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
   if (typeof error === "string") return transientMessage(error);
   const chain = failureChain(error);
   for (const current of chain) {
      const verdict = verdictOfCode(current);
      if (verdict !== undefined) return verdict;
   }
   for (const current of chain) {
      if (current instanceof TransientTableReadError) return true;
      if (current instanceof ConnectionPoolExhaustedError) return true;
      if (current instanceof DatabaseBusyError) {
         return isTransientDatabaseMessage(current.detail);
      }
      if (transientMessage(current.message)) return true;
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

function transientMessage(message: string | undefined): boolean {
   if (!message || hasDeterministicMarker(message)) return false;
   const driverMessage = message
      .replace(/^Error fetching schema for [^:]*: /, "")
      .replace(/^Invalid SQL, /, "")
      .replace(/^Error: /, "")
      .trim();
   if (PERMANENT_MESSAGES.some((re) => re.test(driverMessage))) return false;
   return TRANSIENT_MESSAGES.some((re) => re.test(driverMessage));
}

/**
 * Postgres SQLSTATEs and driver codes that decide the class whatever the
 * message says. Never transient:
 * - class 28, a refused login: the credentials are wrong;
 * - 3D000, the database does not exist;
 * - 53100, disk full: it does not clear by itself in a retry's time;
 * - 57014, the statement was canceled by its timeout: it already waited, and
 *   would only wait again.
 */
const PERMANENT_CODES = new Set(["3D000", "53100", "57014"]);
const PERMANENT_CODE = /^28[0-9A-Z]{3}$/;

/**
 * Transient: a database at its connection limit (53300), shutting down,
 * crashed or not yet accepting sessions (57P01, 57P02, 57P03), a session lost
 * (08006, 08003) or never established (08001), and Node's socket failures
 * for the same: a reset, a refused connect, a timed-out connect or a pipe
 * that broke, and a DNS lookup that could not answer now (`EAI_AGAIN`; a name
 * that does not resolve, `ENOTFOUND`, is a wrong host and is permanent).
 * MySQL's too many connections (1040) and Azure SQL's request and session
 * limits (10928, 10929) are the same condition on those databases.
 */
const TRANSIENT_CODES = new Set([
   "53300",
   "57P01",
   "57P02",
   "57P03",
   "08006",
   "08003",
   "08001",
   "ECONNRESET",
   "ECONNREFUSED",
   "ETIMEDOUT",
   "EPIPE",
   "EAI_AGAIN",
   "ER_CON_COUNT_ERROR",
]);

/** mysql2's `errno` and tedious's `number` for the codes above. */
const TRANSIENT_ERROR_NUMBERS = new Set([1040, 10928, 10929]);

function verdictOfCode(error: Error): boolean | undefined {
   const { code, errno, number } = error as Error & {
      code?: unknown;
      errno?: unknown;
      number?: unknown;
   };
   if (typeof code === "string") {
      if (PERMANENT_CODES.has(code) || PERMANENT_CODE.test(code)) return false;
      if (TRANSIENT_CODES.has(code)) return true;
   }
   for (const n of [errno, number]) {
      if (typeof n === "number" && TRANSIENT_ERROR_NUMBERS.has(n)) return true;
   }
   return undefined;
}

/**
 * The wordings of {@link PERMANENT_CODES}, for an error whose code was
 * dropped. Read before the transient ones.
 */
const PERMANENT_MESSAGES = [
   /^password authentication failed for user /,
   /^no pg_hba\.conf entry for /,
   /^database "[^"]*" does not exist$/,
   /^canceling statement due to statement timeout$/,
   /^could not (extend|write to) file /,
];

/**
 * The wordings of {@link TRANSIENT_CODES}, and of the drivers and poolers
 * that raise the same conditions with no code.
 */
const TRANSIENT_MESSAGES = [
   // Postgres 53300: max_connections reached, or a role's or database's own
   // limit.
   /^sorry, too many clients already/,
   /^remaining connection slots are reserved/,
   /^too many connections for (role|database) /,
   // Postgres 57P01, 57P02, 57P03.
   /^terminating connection due to administrator command/,
   /^terminating connection due to unexpected postmaster exit/,
   /^terminating connection because of crash of another server process/,
   /^the database system is (starting up|shutting down|in recovery mode|not yet accepting connections|not accepting connections)/,
   // node-pg: a session lost, or a connect that timed out.
   /^Connection terminated unexpectedly$/,
   /^Connection terminated due to connection timeout$/,
   /^Client has encountered a connection error and is not queryable$/,
   // pg-pool: no session came free (or none could be opened) in time.
   /^timeout exceeded when trying to connect$/,
   // This server's own per-connection session cap (noFreeDatabaseSessionMessage).
   /^Connection '[^']*' has no free database session/,
   // A Node socket error as a driver words it with the code dropped.
   /^(connect|read|write|getaddrinfo) (ECONNRESET|ECONNREFUSED|ETIMEDOUT|EPIPE|EAI_AGAIN)\b/,
   // PgBouncer's max_client_conn; Supavisor's session limit and checkout
   // wait; MySQL's max_connections.
   /^no more connections allowed/,
   /\(EMAXCONNSESSION\)/,
   /\(ECHECKOUTTIMEOUT\)/,
   /^Too many connections$/,
];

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

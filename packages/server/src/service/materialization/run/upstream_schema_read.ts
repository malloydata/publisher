// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package load's read of the warehouse column types of the tables its
 * persist sources read ({@link readUpstreamSchemas}), which every content
 * address folds in (`domain/upstream_schemas.ts`), so a column retyped
 * upstream re-addresses the sources that read it and their tables are
 * rebuilt.
 *
 * The catalog queries are the bind's (`database_column_read.ts`): one per
 * schema or dataset, bounded concurrency, each under a timeout. A DuckDB
 * relation (a table, a file, a URL) is read as Malloy reads its schema,
 * `DESCRIBE SELECT * FROM <path>`, in process, and a BigQuery wildcard table,
 * which no catalog lists, by a dry run.
 *
 * Readings are kept in this process, by connection (the object), its digest
 * and the table, as Malloy keeps a table's schema: a load reads a table it has no
 * reading of, and an explicit reload or publish (`refresh`) reads every
 * table again. A read whose catalog query or connection failed is retried
 * with backoff, within one read's timeout, unless Publisher refused its
 * statement as a bad request (`isRefusedRead`), which a retry would only
 * repeat. A read that still fails keeps the
 * table's last reading, marked as standing in for it (`standIn`), so a
 * transient failure never moves an address; with none, the table reads what failed (`connection_failed`, `timed_out`,
 * `catalog_query_failed`, `not_read`), and the plan refuses each source that
 * reads it (`upstream_unread`) rather than address it, until a read
 * succeeds. A table the dialect gives no catalog to read reads `unparseable`,
 * one the catalog does not hold `not_found`, and an unqualified name it holds
 * in more than one schema `ambiguous`: a source that reads a column of one has
 * no address. Never throws.
 */

import type { Connection } from "@malloydata/malloy";
import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import { redactSecrets } from "../../../redaction";
import { errMessage } from "../../../utils";
import { isDuckDBRelationMissing, isGone } from "../../../relation_errors";
import {
   isTransientDatabaseError,
   isTransientDatabaseMessage,
} from "../../../transient_database_errors";
import { quoteIdentifier } from "../../core/quoting";
import { managedTableParts } from "../domain/destination_table_path";
import { STORAGE_DIALECT } from "../domain/dialect";
import { namesExtractAddress } from "../domain/extract_generation";
import { isFailedRead } from "../domain/types";
import {
   type ExtractBoundLookup,
   type ExtractBoundView,
   type UpstreamSchemaReading,
   type UpstreamTable,
   upstreamTableKey,
   type UpstreamReadConnection,
} from "../domain/upstream_schemas";
import {
   brokerRetryUntil,
   isBrokerRefusedRead,
   isRefusedRead,
   readTableColumns,
} from "./database_column_read";
import { NATIVE_SCHEMA_ROW_LIMIT } from "./database_native_types";
import { relationDescribeSQL } from "./warehouse_sql";
import { redactConnectionSecrets } from "./connection_redaction";
import {
   inMetadataLane,
   WAIT_DEADLINE_GRACE_MS,
   withSessionWaitDeadline,
   withStatementDeadline,
} from "../../sessions/scope";
import { packageLoadDeadlineEpochMs } from "../../sessions/package_load_deadline";

/**
 * How long a `DESCRIBE` or a catalog read may take before it reads as
 * failed; a failed read's retries stay within it too.
 */
const DESCRIBE_TIMEOUT_MS = 15_000;

type ColumnsReading = Extract<UpstreamSchemaReading, { columns: unknown }>;

/**
 * The last reading of each table that held columns, by the connection object
 * that read it and then {@link cacheKey}. By the object, not its name: two
 * packages' DuckDB sandboxes share a name and a digest, yet a relative path
 * names a file in each package's own directory.
 */
const lastReadings = new WeakMap<object, Map<string, ColumnsReading>>();

function cacheKey(digest: string, table: string): string {
   return JSON.stringify([digest, table]);
}

/** The readings `connection` has made, by {@link cacheKey}. */
function readingsOf(connection: object): Map<string, ColumnsReading> {
   let readings = lastReadings.get(connection);
   if (!readings) {
      readings = new Map();
      lastReadings.set(connection, readings);
   }
   return readings;
}

/**
 * Each connection `args.tables` read on, opened once, with its digest
 * (also into `args.digestsRead`), or why it did not open.
 */
async function openConnections(args: {
   tables: readonly UpstreamTable[];
   connection: (connectionName: string) => Promise<UpstreamReadConnection>;
   digestsRead?: Map<string, string>;
}): Promise<{
   connections: Map<string, UpstreamReadConnection | undefined>;
   connectionFailures: Map<string, UpstreamReadFailure>;
   digests: Map<string, string>;
}> {
   const connections = new Map<string, UpstreamReadConnection | undefined>();
   const connectionFailures = new Map<string, UpstreamReadFailure>();
   const digests = new Map<string, string>();
   for (const name of new Set(args.tables.map((t) => t.connectionName))) {
      try {
         const connection = await args.connection(name);
         connections.set(name, connection);
         digests.set(name, String((await connection.getDigest?.()) ?? ""));
         args.digestsRead?.set(name, digests.get(name)!);
      } catch (err) {
         connections.set(name, undefined);
         connectionFailures.set(name, {
            transient: isTransientDatabaseError(err),
            detail: redactSecrets(
               err instanceof Error ? err.message : String(err),
            ),
         });
      }
   }
   return { connections, connectionFailures, digests };
}

/** Each connection `args.tables` read on that is a package's extract-bound view. */
async function extractBoundConnections(args: {
   tables: readonly UpstreamTable[];
   extractBound?: ExtractBoundLookup;
}): Promise<Map<string, ExtractBoundView>> {
   const bound = new Map<string, ExtractBoundView>();
   if (!args.extractBound) return bound;
   for (const name of new Set(args.tables.map((t) => t.connectionName))) {
      const view = await args.extractBound(name).catch((err: unknown) => {
         // Masked as every other log line's text is.
         const masked = redactSecrets(
            err instanceof Error ? err.message : String(err),
            "operator",
         );
         logger.warn(
            "Could not read whether a connection is extract-bound; read as not bound",
            { connectionName: name, code: errorCodeOf(err), message: masked },
         );
         return undefined;
      });
      if (view) bound.set(name, view);
   }
   return bound;
}

/**
 * Describes `table`, which runs nothing, where no catalog lists such a table;
 * undefined where one does.
 */
export type DescribeUnlisted = (
   connection: Connection,
   table: string,
   timeoutMs: number,
) =>
   | Promise<
        | { columns: { name: string; nativeType: string }[] }
        | { unsupported: true }
        | { failed: string }
     >
   | undefined;

/** What {@link readUpstreamSchemas} reads, and how. */
interface UpstreamSchemaReadArgs {
   tables: readonly UpstreamTable[];
   connection: (connectionName: string) => Promise<UpstreamReadConnection>;
   refresh: boolean;
   /** Absent, every table is read from its catalog. */
   describeUnlisted?: DescribeUnlisted;
   /** Overrides the catalog read's timeout (a test's). */
   timeoutMs?: number;
   /**
    * False reads a table whose read still fails as failed even when
    * an earlier reading of it is known, for a caller that must tell a table
    * it read from one it could not (the binding check's read).
    * Default true: the last reading stands in, so no address moves.
    */
   keepLastOnFailure?: boolean;
   /**
    * False reads without recording: a table's last reading still answers,
    * but a reading this call makes is not kept as the table's last one, so
    * a read a plan does not consume (the binding check's, a capture's)
    * never moves what a later plan reads. Default true.
    */
   recordReading?: boolean;
   /**
    * Readings an earlier unrecorded call made, by `upstreamTableKey`, to keep
    * now as those tables' last readings, read again for nothing: a plan that
    * consumes a capture's reading records it as its own read would have: a
    * table that has a last reading keeps it, unless `refresh`.
    */
   remember?: Readonly<Record<string, UpstreamSchemaReading>>;
   /**
    * The digest of the connection each {@link remember} reading was made
    * on, by key. A reading made on a connection since replaced (its digest
    * differs) is not kept: the table is read as if nothing were remembered.
    */
   rememberDigests?: Readonly<Record<string, string>>;
   /**
    * Filled with the digest of each connection this call read through, by
    * connection name, for a caller that remembers a reading later.
    */
   digestsRead?: Map<string, string>;
   /**
    * Filled with each table whose read failed, by key: whether the
    * failure was a transient database error, and the driver's message
    * (redacted), for a caller that treats the two apart.
    */
   failures?: Map<string, UpstreamReadFailure>;
   /** See {@link UpstreamSchemaReader}'s; absent, the current load's. */
   deadline?: number;
   /** The package whose tables these are, named on what the read logs. */
   packageName?: string;
   /**
    * Connection `connectionName`, where it is a package's extract-bound view
    * of a managed connection, whose extracts' readers compile to an address
    * no build writes. Absent: none is.
    */
   extractBound?: ExtractBoundLookup;
   /**
    * Whether a table that such a view names at its storage destination's name
    * is read under the name `connection` has for it. Default false, as 0.30.x
    * read it, so it was never found.
    */
   movesBack?: boolean;
}

/** `path` at catalog `destination` as `connection` reads it; else as given. */
function managedTablePath(
   path: string,
   connection: string,
   destination: string,
): string {
   const parts = managedTableParts(path, { connection, destination });
   if (!parts) return path;
   const [catalog, ...rest] = parts;
   return [quoteIdentifier(catalog, STORAGE_DIALECT), ...rest].join(".");
}

/**
 * The reading of each of `tables`, by `upstreamTableKey`. `refresh` reads
 * every table from its catalog again (an explicit reload or publish);
 * otherwise a table read before in this process keeps that reading.
 */
export async function readUpstreamSchemas(
   args: UpstreamSchemaReadArgs,
): Promise<Record<string, UpstreamSchemaReading>> {
   const keepLast = args.keepLastOnFailure ?? true;
   const out: Record<string, UpstreamSchemaReading> = {};
   const { connections, connectionFailures, digests } =
      await openConnections(args);
   const extractBound = await extractBoundConnections(args);
   const toRead: { key: string; table: UpstreamTable; cached: string }[] = [];
   for (const asked of args.tables) {
      const key = upstreamTableKey(asked);
      const view = extractBound.get(asked.connectionName);
      const table =
         args.movesBack && view?.catalog !== undefined
            ? {
                 ...asked,
                 table: managedTablePath(
                    asked.table,
                    asked.connectionName,
                    view.catalog,
                 ),
              }
            : asked;
      // An extract's address on an extract-bound connection is never read:
      // no build writes it (a reader reads the extract's bound generation),
      // so whatever the catalog says of it, it has no columns to fold, and a
      // source over it is refused (`upstream_unread`) and answered from the
      // extract it reads. On any other connection a table so named is an
      // ordinary table, and is read.
      if (view && namesExtractAddress(asked.table)) {
         out[key] = {
            unread: "not_read",
            detail: "an extract's address, which no build writes",
         };
         continue;
      }
      if (!connections.get(table.connectionName)) {
         const failure = connectionFailures.get(table.connectionName);
         out[key] = {
            unread: "connection_failed",
            ...(failure?.detail !== undefined
               ? { detail: failure.detail }
               : {}),
         };
         if (failure) args.failures?.set(key, failure);
         continue;
      }
      // Kept apart from the readings of a caller that describes nothing.
      const cached =
         cacheKey(digests.get(table.connectionName)!, table.table) +
         (args.describeUnlisted ? " described" : "");
      const last = readingsOf(connections.get(table.connectionName)!).get(
         cached,
      );
      const remembered = args.remember?.[key];
      const rememberedOn = args.rememberDigests?.[key];
      // A reading made on a connection since replaced is not this
      // connection's: the table is read as if nothing were remembered.
      if (
         remembered &&
         (rememberedOn === undefined ||
            rememberedOn === digests.get(table.connectionName))
      ) {
         if ("columns" in remembered) {
            // As the read it stands for would: kept when the table has no
            // last reading, or under a refresh, which replaces it.
            const keep = !last || args.refresh;
            if (keep) {
               readingsOf(connections.get(table.connectionName)!).set(
                  cached,
                  remembered,
               );
            }
            out[key] = keep
               ? remembered
               : sameColumns(last, remembered)
                 ? last
                 : standIn(last);
         } else if (!isFailedRead(remembered.unread)) {
            // What the catalog holds (a table gone, `not_found`): answered
            // as itself, never the table's last columns, refresh or not.
            out[key] = remembered;
         } else {
            // A failed read: the last reading stands in, as for a read,
            // a refreshing one included.
            out[key] = keepLast && last ? standIn(last) : remembered;
         }
         continue;
      }
      if (last && !args.refresh) {
         out[key] = last;
         continue;
      }
      toRead.push({ key, table, cached });
   }
   if (toRead.length === 0) return out;
   const timeoutMs = args.timeoutMs ?? DESCRIBE_TIMEOUT_MS;
   const started = Date.now();
   // A read the session broker turned away says nothing of the table: it
   // is sent again until the load's deadline, not only within its budget.
   const load = args.deadline ?? packageLoadDeadlineEpochMs();
   const brokerUntil = brokerRetryUntil(timeoutMs, undefined, started, load);
   let budgetEnd = started + timeoutMs;
   let pending = toRead;
   for (let attempt = 0; ; attempt++) {
      // One budget for the whole read, retries included: each attempt gets
      // what is left of it.
      const read = await readOnce(
         pending,
         connections,
         Math.max(1, Math.min(timeoutMs, budgetEnd - Date.now())),
         budgetEnd,
         {
            attempt,
            packageName: args.packageName,
            describeUnlisted: args.describeUnlisted,
         },
      );
      // A read that failed for a reason a retry may clear (the catalog query
      // or the connection failed, not a timeout, which spent the budget, nor
      // a table not found) is read again, after a backoff, while time is
      // left in the budget. Reads the session broker alone turned away
      // keep being read until the request's deadline.
      const retry = pending.filter(({ key }) => read.get(key)!.retryable);
      const delay = retryDelay(retry, read, attempt);
      if (delay?.brokerOnly) budgetEnd = Math.max(budgetEnd, brokerUntil);
      if (delay !== undefined && Date.now() + delay.ms < budgetEnd) {
         for (const t of pending) {
            if (!read.get(t.key)!.retryable) settle(t, read.get(t.key)!, out);
         }
         await new Promise((resolve) => setTimeout(resolve, delay.ms));
         pending = retry;
         continue;
      }
      for (const t of pending) settle(t, read.get(t.key)!, out);
      return out;
   }

   /** Record `t`'s reading, keeping its last reading in place of a failure. */
   function settle(
      t: (typeof toRead)[number],
      {
         reading: read,
         reason,
         transient,
         detail,
         brokerRefused,
         code,
      }: TableRead,
      into: Record<string, UpstreamSchemaReading>,
   ): void {
      if ("unread" in read && isFailedRead(read.unread)) {
         args.failures?.set(t.key, {
            transient: transient === true,
            ...(detail !== undefined ? { detail } : {}),
         });
      }
      const readings = readingsOf(connections.get(t.table.connectionName)!);
      let reading = read;
      if ("columns" in reading) {
         reading = {
            ...reading,
            dialect: connections.get(t.table.connectionName)!.dialectName,
         };
         if (args.recordReading !== false) readings.set(t.cached, reading);
      } else if (isFailedRead(reading.unread)) {
         const last = keepLast ? readings.get(t.cached) : undefined;
         warnUnread(t.table, {
            last,
            keepLast,
            brokerRefused,
            reason,
            code,
            packageName: args.packageName,
         });
         if (last) {
            reading = standIn(last);
            // Until a read succeeds, whoever is answered it is told so.
            readings.set(t.cached, reading);
         } else {
            if (detail !== undefined) reading = { ...reading, detail };
            if (brokerRefused) reading = { ...reading, brokerRefused };
         }
      }
      into[t.key] = reading;
   }
}

/** Whether two readings of a table hold the same columns and types. */
function sameColumns(a: ColumnsReading, b: ColumnsReading): boolean {
   const text = ({ columns }: ColumnsReading) =>
      JSON.stringify(columns.map((c) => [c.name, c.nativeType]));
   return text(a) === text(b);
}

/** `last` in place of a newer read ({@link UpstreamSchemaReading}'s `standIn`). */
function standIn(last: ColumnsReading): ColumnsReading {
   return { ...last, standIn: true };
}

/**
 * The pause before reading `retry` again, or undefined for none: the fixed
 * backoff, and, past it, the last pause again while every read left was
 * turned away by the session broker alone (`brokerOnly`: retried until the
 * request's deadline).
 */
function retryDelay(
   retry: readonly { key: string }[],
   read: ReadonlyMap<string, TableRead>,
   attempt: number,
): { ms: number; brokerOnly: boolean } | undefined {
   if (retry.length === 0) return undefined;
   const brokerOnly = retry.every(
      ({ key }) => read.get(key)!.brokerRefused === true,
   );
   const ms =
      RETRY_DELAYS_MS[attempt] ??
      (brokerOnly ? RETRY_DELAYS_MS[RETRY_DELAYS_MS.length - 1] : undefined);
   return ms === undefined ? undefined : { ms, brokerOnly };
}

/**
 * The warning a failed upstream read logs, by what its sources do next. It
 * names the failure by its code, never the driver's message (the reading's
 * `detail`), which can quote SQL or a credential.
 */
function warnUnread(
   table: UpstreamTable,
   why: {
      last: unknown;
      keepLast: boolean;
      brokerRefused: true | undefined;
      reason: string | undefined;
      code: string | undefined;
      packageName: string | undefined;
   },
): void {
   const { last, keepLast, brokerRefused, reason, code, packageName } = why;
   logger.warn(
      last
         ? "Upstream table's columns could not be read; keeping its last reading"
         : !keepLast
           ? "Upstream table's columns could not be read; it reads as unread"
           : brokerRefused
             ? "Upstream table's columns could not be read: this server had no free database session; the sources that read it are left out of the plan, check incomplete, until a read succeeds"
             : "Upstream table's columns could not be read; the sources that read it are refused until a read succeeds",
      {
         ...(packageName !== undefined ? { packageName } : {}),
         connectionName: table.connectionName,
         table: table.table,
         reason,
         ...(code !== undefined ? { code } : {}),
         ...(brokerRefused ? { brokerRefused } : {}),
      },
   );
}

/** The pause before each retry of a failed catalog read, in order. */
const RETRY_DELAYS_MS = [250, 1_000];

/** One table's read: its reading, why it failed, and whether a retry may help. */
interface TableRead {
   reading: UpstreamSchemaReading;
   reason?: string;
   retryable: boolean;
   /** A failed read's error was a transient database error. */
   transient?: boolean;
   /** A failed read's driver message, redacted. */
   detail?: string;
   /** A failed describe's error code ({@link errorCodeOf}), for the log. */
   code?: string;
   /** A failed read this server's session broker turned away ({@link isBrokerRefusedRead}). */
   brokerRefused?: true;
}

/** Why a table's read failed ({@link readUpstreamSchemas}'s `failures`). */
export interface UpstreamReadFailure {
   transient: boolean;
   detail?: string;
}

/** Read each of `tables` once, from its catalog or by DuckDB's `DESCRIBE`. */
async function readOnce(
   tables: readonly { key: string; table: UpstreamTable }[],
   connections: ReadonlyMap<string, UpstreamReadConnection | undefined>,
   timeoutMs: number,
   /** When the whole read must end (epoch ms). */
   deadline: number,
   /** Which read of the tables this is (0 the first), and whose they are, for the log. */
   label: {
      attempt: number;
      packageName?: string;
      describeUnlisted?: DescribeUnlisted;
   },
): Promise<Map<string, TableRead>> {
   // A dialect that reads any relation as Malloy reads its schema (DuckDB's
   // DESCRIBE, in process) reads every table so; the rest read the catalog.
   const describeOf = (table: UpstreamTable) =>
      relationDescribeSQL(
         table.table,
         connections.get(table.connectionName)!.dialectName,
      );
   const unlisted = new Map<string, TableRead>();
   await inMetadataLane("upstream", () =>
      Promise.all(
         tables.map(async ({ key, table }) => {
            const connection = connections.get(table.connectionName)!;
            const read = await label.describeUnlisted?.(
               connection as Connection,
               table.table,
               timeoutMs,
            );
            if (read) unlisted.set(key, unlistedRead(read, connection));
         }),
      ),
   );
   const catalog = await inMetadataLane("upstream", () =>
      readTableColumns({
         tables: tables
            .filter(
               ({ key, table }) =>
                  describeOf(table) === undefined && !unlisted.has(key),
            )
            .map(({ key, table }) => ({
               key,
               connectionName: table.connectionName,
               tableName: table.table,
            })),
         connection: async (name) => connections.get(name)!,
         // A model's `connection.table('...')` path, resolved as SQL resolves it.
         foldUnquoted: true,
         timeoutMs,
         // One deadline for every batch: a batch that waited for a worker
         // or a session gets what is left, not the whole budget again.
         deadline,
      }),
   );
   const out = new Map<string, TableRead>();
   for (const { key, table } of tables) {
      const described = unlisted.get(key);
      if (described) {
         out.set(key, described);
         continue;
      }
      const describe = describeOf(table);
      if (describe !== undefined) {
         const { reading, transient, detail, brokerRefused, refused, code } =
            await describeRelation(
               connections.get(table.connectionName)!,
               table,
               describe,
               timeoutMs,
               label,
            );
         out.set(key, {
            reading,
            ...("unread" in reading ? { reason: "describe_failed" } : {}),
            // A refused describe gets the same refusal every time.
            retryable:
               "unread" in reading && isFailedRead(reading.unread) && !refused,
            ...(transient ? { transient } : {}),
            ...(detail !== undefined ? { detail } : {}),
            ...(code !== undefined ? { code } : {}),
            ...(brokerRefused ? { brokerRefused } : {}),
         });
         continue;
      }
      const observed = catalog.get(key);
      if (observed && "columns" in observed) {
         out.set(key, {
            reading: {
               columns: observed.columns.map((c) => ({
                  name: c.name,
                  nativeType: c.nativeType ?? c.type ?? "",
               })),
            },
            retryable: false,
         });
      } else if (observed?.unread === "unparseable") {
         out.set(key, { reading: { unread: "unparseable" }, retryable: false });
      } else if (
         observed?.unread === "not_found" ||
         observed?.unread === "ambiguous"
      ) {
         // What the catalog holds, not a failure to read it: a stable reading.
         out.set(key, {
            reading: { unread: observed.unread },
            retryable: false,
         });
      } else {
         const reason = observed?.unread ?? "not_read";
         out.set(key, {
            reading: { unread: reason },
            reason,
            ...(observed && "transient" in observed && observed.transient
               ? { transient: true }
               : {}),
            ...(observed?.detail !== undefined
               ? { detail: observed.detail }
               : {}),
            ...(observed &&
            "brokerRefused" in observed &&
            observed.brokerRefused
               ? { brokerRefused: true as const }
               : {}),
            // A read the session broker turned away is retried even past
            // its statement bound: it never reached the database. One
            // Publisher refused as a bad request is not: it would be
            // refused again.
            retryable:
               ((reason === "catalog_query_failed" ||
                  reason === "connection_failed") &&
                  !(observed && "refused" in observed && observed.refused)) ||
               (observed !== undefined &&
                  "brokerRefused" in observed &&
                  observed.brokerRefused === true),
         });
      }
   }
   return out;
}

/**
 * What `read`, the describe of a table that no catalog lists, says of it. A
 * connection that describes nothing (a proxy) leaves its columns unread.
 */
function unlistedRead(
   read: Awaited<NonNullable<ReturnType<DescribeUnlisted>>>,
   connection: UpstreamReadConnection,
): TableRead {
   if ("columns" in read) {
      return { reading: { columns: read.columns }, retryable: false };
   }
   if ("unsupported" in read) {
      return { reading: { unread: "unparseable" }, retryable: false };
   }
   if (isGone(read.failed, "table")) {
      return { reading: { unread: "not_found" }, retryable: false };
   }
   return {
      reading: { unread: "catalog_query_failed" },
      reason: "describe_failed",
      detail: redactConnectionSecrets(read.failed, connection),
      transient: isTransientDatabaseMessage(read.failed),
      retryable: true,
   };
}

/**
 * A relation read by `describe` ({@link relationDescribeSQL}) on the
 * connection's own session, so its lockdown applies as it does to Malloy's
 * own read of the relation's schema.
 */
async function describeRelation(
   connection: UpstreamReadConnection,
   table: UpstreamTable,
   describe: string,
   timeoutMs: number,
   label: { attempt: number; packageName?: string },
): Promise<{
   reading: UpstreamSchemaReading;
   transient?: boolean;
   /** The driver's message, redacted: what a reading answers, never logged. */
   detail?: string;
   code?: string;
   brokerRefused?: true;
   /** Refused as a bad request ({@link isRefusedRead}): never retried. */
   refused?: true;
}> {
   let timedOut = false;
   let waitingForSession = false;
   try {
      const result = await withStatementDeadline(
         timeoutMs,
         () =>
            withSessionWaitDeadline(
               timeoutMs,
               () =>
                  inMetadataLane("upstream", () =>
                     connection.runSQL(describe, {
                        rowLimit: NATIVE_SCHEMA_ROW_LIMIT,
                     }),
                  ),
               WAIT_DEADLINE_GRACE_MS,
            ),
         (waiting) => {
            timedOut = true;
            waitingForSession = waiting;
            return new Error("the describe timed out");
         },
      );
      const columns = (result.rows as Record<string, unknown>[])
         .map((r) => ({
            name: String(r.column_name ?? ""),
            nativeType: String(r.column_type ?? ""),
         }))
         .filter((c) => c.name !== "" && c.nativeType !== "");
      return {
         reading:
            columns.length > 0
               ? { columns }
               : { unread: "catalog_query_failed" },
      };
   } catch (err) {
      // DuckDB's answer for a relation that does not exist ("Catalog Error:
      // Table with name t does not exist!"): what it holds, not a failure.
      if (isDuckDBRelationMissing(err)) {
         return { reading: { unread: "not_found" } };
      }
      const code = errorCodeOf(err);
      logger.warn("Upstream relation could not be described", {
         ...(label.packageName !== undefined
            ? { packageName: label.packageName }
            : {}),
         connectionName: table.connectionName,
         table: table.table,
         attempt: label.attempt + 1,
         code,
      });
      const brokerRefused = waitingForSession || isBrokerRefusedRead(err);
      return {
         reading: { unread: timedOut ? "timed_out" : "catalog_query_failed" },
         transient: brokerRefused || isTransientDatabaseError(err),
         // A driver's message can echo the connection's own secrets (an
         // attach's DSN): redacted as the catalog read's is.
         detail: redactConnectionSecrets(errMessage(err), connection),
         code,
         ...(brokerRefused ? { brokerRefused: true as const } : {}),
         ...(!timedOut && isRefusedRead(err) ? { refused: true as const } : {}),
      };
   }
}

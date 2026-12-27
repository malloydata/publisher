// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The binding check's read bounds (docs/inputs.md, §4): what a read the
 * load's deadline cut short, or one that failed, leaves unknown. What was
 * not read is never taken as unchanged, so it never heals a refused input
 * (decided 2026-12-12).
 */

import type { FetchSchemaOptions, SQLSchemaRequest } from "@malloydata/malloy";
import { databaseBusyMarker } from "../../../errors";
import { logger } from "../../../logger";
import { within } from "../../core/deadline";
import {
   affirmativeUnreadCode,
   checkIncomplete,
   declaredDrafts,
   type FindingDraft,
   type LiveRelation,
   type SqlRead,
} from "../../inputs/binding_check";
import type { InputContract } from "../../inputs/contract";
import {
   readSqlSchema,
   readTableSchemas,
   type SqlSchemaReader,
   type TableSchemaReader,
} from "../../inputs/schema_reader";
import {
   hasUncachedSchemaRead,
   uncachedReader,
} from "../../inputs/uncached_schema_read";
import { isFailedRead } from "../../materialization/domain/types";
import type { UpstreamSchemaReading } from "../../materialization/domain/upstream_schemas";
import { isTransientDatabaseMessage } from "../../../transient_database_errors";

/** What {@link beforeDeadline} answers for a read not settled by its deadline. */
export const LATE: unique symbol = Symbol("late");

/**
 * The value of the read `start` begins, or {@link LATE} when it has not
 * settled by `deadline` (a `performance.now()` instant). Past the deadline
 * `start` is never called, so no read whose answer cannot be used is
 * started. A read still pending at the deadline is left to settle on its
 * own; its late value is not read.
 */
export async function beforeDeadline<T>(
   start: () => Promise<T>,
   deadline: number,
): Promise<T | typeof LATE> {
   const left = deadline - performance.now();
   if (left <= 0) return LATE;
   return within(start(), left, () => LATE);
}

/**
 * Each table's native types, from the catalog's `readings` (by upstream
 * table key), into its relation in `live`. A table whose catalog read
 * failed (timed out, the catalog query or the connection failed) is marked
 * incomplete (`native`): its types are unknown. A table the catalog holds no
 * types for by its nature (`not_found`, `ambiguous`, `unparseable`) is
 * compared on Malloy's types alone, as before.
 */
export function applyNativeReadings(
   live: Map<string, LiveRelation>,
   reads: readonly { key: string; readingKey: string }[],
   readings: Readonly<Record<string, UpstreamSchemaReading | undefined>>,
): void {
   for (const { key, readingKey } of reads) {
      const relation = live.get(key);
      if (!relation) continue;
      const reading = readings[readingKey];
      if (reading && "columns" in reading && Array.isArray(reading.columns)) {
         relation.nativeTypes = new Map(
            reading.columns.map((c) => [c.name, c.nativeType]),
         );
         continue;
      }
      const failed =
         reading === undefined ||
         ("unread" in reading && isFailedRead(reading.unread));
      if (failed && relation.schema !== undefined && !relation.nativeTypes) {
         relation.incomplete = [...(relation.incomplete ?? []), "native"];
      }
   }
}

/**
 * `relation` as the check reads it: a failed read is a refusal only when the
 * database says that one table is not there, or that a `.sql()` input's SQL is
 * itself wrong ({@link affirmativeUnreadCode}).
 * Any other failure (unreachable, busy, out of sessions, its statement
 * timeout, rate-limited, resuming, a permission denied, a schema or catalog
 * missing, or an error this does not know) says nothing of the table, so it
 * is incomplete like a read past the deadline, and keeps the verdict the
 * input had.
 */
export function unreadForNow(
   relation: LiveRelation,
   sql?: SqlRead,
): LiveRelation {
   if (relation.schema !== undefined) return relation;
   if (
      !turnedAwayForNow(relation.error) &&
      affirmativeUnreadCode(relation.error, sql) !== undefined
   ) {
      return relation;
   }
   return {
      incomplete: ["structure"],
      ...(relation.error !== undefined ? { error: relation.error } : {}),
   };
}

/**
 * How long the check waits before it reads a table that read as missing
 * again (docs/inputs.md, §4, "A missing table is confirmed"): long enough to
 * outlast a deploy's create-or-replace (a dbt swap), short enough not to
 * hold a load up for long.
 */
export const MISSING_CONFIRM_DELAY_MS = 3_000;

/**
 * Confirm each relation in `live` that read as missing
 * ({@link affirmativeUnreadCode}): it is read again with `reread` after
 * `delayMs`, and stays a refusal only if that read still says it is
 * missing. A table that is back is taken as read the second time; any other
 * answer, or no time left before `softDeadline` for the wait and the read,
 * leaves it incomplete, keeping the verdict it had. Changes `live` in place.
 */
export async function confirmMissing(
   live: Map<string, LiveRelation>,
   reread: (
      keys: readonly string[],
   ) => Promise<ReadonlyMap<string, LiveRelation> | typeof LATE>,
   softDeadline: number,
   delayMs: number = MISSING_CONFIRM_DELAY_MS,
): Promise<void> {
   const missing = [...live]
      .filter(
         ([, r]) =>
            r.schema === undefined &&
            r.incomplete === undefined &&
            affirmativeUnreadCode(r.error) === "load-table-missing",
      )
      .map(([key]) => key);
   if (missing.length === 0) return;
   const unconfirmed = (key: string) => {
      const error = live.get(key)?.error;
      live.set(key, {
         incomplete: ["structure"],
         ...(error !== undefined ? { error } : {}),
      });
   };
   // No time for the wait and a second read: unknown, never refused.
   if (performance.now() + delayMs >= softDeadline) {
      for (const key of missing) unconfirmed(key);
      return;
   }
   await new Promise((resolve) => setTimeout(resolve, delayMs));
   const second = await beforeDeadline(() => reread(missing), softDeadline);
   for (const key of missing) {
      const again =
         second === LATE ? undefined : unreadForNow(second.get(key) ?? {});
      if (again?.schema !== undefined) {
         // Back: the second read is the one checked.
         live.set(key, again);
      } else if (
         again !== undefined &&
         again.incomplete === undefined &&
         affirmativeUnreadCode(again.error) === "load-table-missing"
      ) {
         live.set(key, again);
      } else {
         unconfirmed(key);
      }
   }
}

/**
 * Whether `message` is a read the database turned away for now (busy, out of
 * sessions, its statement timeout, a dropped session), which says nothing
 * of the table.
 */
function turnedAwayForNow(message: string | undefined): boolean {
   return (
      message !== undefined &&
      (databaseBusyMarker(message) !== undefined ||
         isTransientDatabaseMessage(message))
   );
}

/**
 * A declared input's problems from its check file as findings. A type
 * check's own problem (a `user-type-*` code) refuses, and so does a read the
 * database says found no table when `confirmedMissing` (the check's own
 * reads, confirmed, found it missing too). The check file's compile
 * reads the table again, so any other problem is a read that said nothing
 * of the table: the input is incomplete, like the first read's (decided
 * item 24), never a refusal of a table that may be fine.
 */
export function declaredFindings(
   input: InputContract,
   problems: readonly { code?: string; message: string }[],
   sources: readonly string[],
   confirmedMissing = false,
): FindingDraft[] {
   // A missing table refuses only when the check's own reads, confirmed by
   // a second ({@link confirmMissing}), found it missing too: one they read
   // that the check file's compile then found gone was mid-swap.
   const affirmative = problems.filter(
      (p) =>
         !turnedAwayForNow(p.message) &&
         (p.code?.startsWith("user-type-") === true ||
            (confirmedMissing &&
               affirmativeUnreadCode(p.message) !== undefined)),
   );
   if (affirmative.length === 0) {
      return problems.length > 0
         ? checkIncomplete(input, ["structure"], sources, problems[0]?.message)
         : [];
   }
   return declaredDrafts(input, affirmative, sources);
}

/**
 * The error problems a declared check file's compile threw with, each with
 * its 0-based line; undefined when it threw none of its own (a failure that
 * is not a compile's), which says nothing of any table.
 */
export function thrownCheckProblems(
   error: unknown,
): { code?: string; message: string; line?: number }[] | undefined {
   const problems = (error as { problems?: unknown } | null)?.problems;
   if (!Array.isArray(problems)) return undefined;
   const errors = (
      problems as {
         code?: string;
         message: string;
         at?: { range: { start: { line: number } } };
         severity?: string;
      }[]
   )
      .filter((p) => p.severity !== "warn")
      .map((p) => ({
         code: p.code,
         message: p.message,
         line: p.at?.range.start.line,
      }));
   return errors.length > 0 ? errors : undefined;
}

/**
 * The binding check's read of `tables`, which never changes what a later
 * compile on the connection reads: past and without writing its schema cache
 * where the connection allows ({@link uncachedReader}); on one that overrides
 * Malloy's fetch, from its cache with no refresh.
 */
export async function diagnosticTableRead(
   conn: unknown,
   tables: Record<string, string>,
   options: FetchSchemaOptions = {},
): Promise<{
   schemas: Record<string, unknown>;
   errors: Record<string, string>;
}> {
   const uncached = uncachedReader(conn);
   if (uncached) return uncached.tables(tables);
   // A connection that overrides the cached fetch (an extract binding's)
   // reads fresh through its own resolution (docs/inputs.md).
   if (hasUncachedSchemaRead(conn)) return conn.uncachedSchemaRead(tables);
   notCheckedFresh(conn);
   return readTableSchemas(
      conn as TableSchemaReader,
      tables,
      withoutRefresh(options),
   );
}

/** {@link diagnosticTableRead} for an `.sql()` source's output. */
export async function diagnosticSqlRead(
   conn: unknown,
   sentence: SQLSchemaRequest,
   options: FetchSchemaOptions = {},
): Promise<{ structDef?: unknown; error?: string }> {
   const uncached = uncachedReader(conn);
   if (uncached) return uncached.sql(sentence);
   if (hasUncachedSchemaRead(conn)) return conn.uncachedSqlRead(sentence);
   notCheckedFresh(conn);
   return readSqlSchema(
      conn as SqlSchemaReader,
      sentence,
      withoutRefresh(options),
   );
}

function withoutRefresh(options: FetchSchemaOptions): FetchSchemaOptions {
   const rest = { ...options };
   delete rest.refreshTimestamp;
   return rest;
}

/** Logged once per connection: its binding check reads its cached schemas. */
const cachedCheckLogged = new WeakSet<object>();
function notCheckedFresh(conn: unknown): void {
   if (typeof conn !== "object" || conn === null) return;
   if (cachedCheckLogged.has(conn)) return;
   cachedCheckLogged.add(conn);
   logger.info(
      "The binding check reads this connection's cached schemas, not fresh ones: its fetch is its own, and a fresh read would refresh the schemas its compiles read",
      { connectionName: (conn as { name?: unknown }).name },
   );
}

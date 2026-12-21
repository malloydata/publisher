// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What simulated materialization says of each table it never builds: the
 * facts a built table would supply, each with how it is known (`basis`:
 * `exact`, `predicted` or `not_knowable_locally`), the `method` it came
 * from and, where approximate, a band; and the key checks a build would
 * record on its contract, predicted.
 *
 * - Stored types: the build's stored-type rules over the build SQL's
 *   described output (`simulated_columns.ts`), predicted.
 * - Collation: read off the build SQL without running it, exact; a dialect
 *   whose collations are not read is not knowable locally.
 * - Row counts, bytes and build cost: the table stats of the tables the
 *   build reads, summed as an upper bound.
 * - Key checks: each check a build of the table runs (a rollup's own key,
 *   its grain joins' keys, the query sources' keys, a pair table's leaf
 *   keys), predicted by one aggregate over the check's own input: the count
 *   of rows the check finds, never a row it finds. Only counts ever come
 *   back.
 * - Freshness, limits, same-catalog and managed verdicts depend on what only
 *   the host knows: not knowable locally.
 * - Reuse: addresses are content-derived, so a host table at the address
 *   would be reused; none is visible locally, so a rebuild is predicted.
 *
 * Every read is cached by table address until an explicit reload
 * (`SimulationCache`, simulated_build.ts).
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import type { components } from "../../api";
import { errorCodeOf } from "../../error_code";
import { mixedKeyTypes } from "./run/key_type_probe";
import {
   connectionConfigOf,
   remoteConnectionTypeOf,
} from "../connections/connection_type";
import {
   forwardedTableCollations,
   forwardedTableStats,
} from "../connections/db_utils";
import { DUCKLAKE } from "../connections/types/ducklake";
import { PUBLISHER } from "../connections/types/publisher";
import { TablePath } from "../core/quoting";
import {
   contractKeyName,
   type ContractKeyCheck,
} from "./domain/column_contract";
import { capabilitiesOf } from "./domain/dialect";
import { upstreamTableKey } from "./domain/upstream_schemas";
import { upstreamTablesOf } from "./plan/addressing";
import {
   assertInlinedJoinsUnique,
   InlinedJoinNotUniqueError,
   keyCollationReader,
   pairLeafKeyChecksOf,
} from "./run/inline_uniqueness";
import {
   rollupKeyChecksRun,
   rollupStoredBaseIDs,
} from "./run/rollup_key_checks";
import type { RunPlan } from "./run/run_plan";
import { readTableStats, type TableStats } from "./run/table_metadata_read";
import type { Collation } from "./domain/collation";
import type { PredictedColumn, PredictionMethod } from "./simulated_columns";
import { probeSelect } from "./run/warehouse_sql";
import { fromSubselect } from "./subselect";
import { packageRelativeSourceID } from "./text/read_text";
import type { HostCollationReader } from "./serve/source_capability";
import { runSQLBounded } from "../core/bounded_sql";

type ApiConnection = components["schemas"]["Connection"];

type Fact = components["schemas"]["MaterializationFact"];

/** What a fact or a key prediction reads of a simulated table. */
interface PredictedTable {
   address: string;
   sourceID: string;
   sourceName: string;
   connectionName: string;
   dialect: string;
   buildSQL: string;
   /**
    * The SQL its reads are made over: the build SQL with every stored
    * upstream inlined, so no read reaches a table at a name the build would
    * write (one simulation never creates, or an earlier local run's).
    */
   readSQL: string;
   columns: readonly PredictedColumn[];
   method: PredictionMethod;
   /** Each string column's live collation, when the build SQL's were read. */
   liveCollations?: ReadonlyMap<string, Collation>;
   /**
    * BigQuery: each string column's collation as a build's contract would
    * record it (`binary`, `bigquery:und:ci`), which names it where the live
    * judgement says only `unknown`.
    */
   recordedCollations?: ReadonlyMap<string, string>;
}

/** Where predictions are kept until an explicit reload. */
interface Memo {
   memo<T>(
      key: string,
      make: () => Promise<T>,
      keep?: (value: T) => boolean,
   ): Promise<T>;
}

/**
 * What a simulation could not do, or predicts a run would refuse, by step and
 * code: the caller (the environment) logs it ({@link simulationNoteMessage}).
 * A read step (`describe`, `collations`, `key_check`, `stats`) leaves the fact
 * or key it would have given unknown; a table step (`render`, `pair_leaf`,
 * `inline_join`, `upstream_not_built`) leaves the table out of the
 * prediction, so its source is predicted answered live.
 */
export interface SimulationNote {
   step:
      | "describe"
      | "collations"
      | "render"
      | "key_check"
      | "stats"
      | "pair_leaf"
      | "inline_join"
      | "upstream_not_built";
   sourceName: string;
   code: string;
   /**
    * With `pair_leaf` and `upstream_not_built`: the upstream the table is
    * left out for.
    */
   upstreamName?: string;
}

/** The log line of a simulation note, said as what its step means. */
export function simulationNoteMessage(note: SimulationNote): string {
   switch (note.step) {
      case "render":
         return "Simulated materialization could not render a table's build SQL; the table is not predicted, and its source is predicted answered live";
      case "pair_leaf":
         return "Simulated materialization predicts a run would refuse a table: a pair table it builds over is predicted to fail its leaf key check, so the table is not predicted and its source is predicted answered live";
      case "inline_join":
         return "Simulated materialization predicts a run would refuse a table: an inlined join_one's key is predicted to repeat, or its key cannot be proved to compare alike, so the table is not predicted and its source is predicted answered live";
      case "upstream_not_built":
         return "Simulated materialization predicts a run would refuse a table: a stored upstream it builds over is not predicted built, so the table is not predicted and its source is predicted answered live";
      default:
         return "Simulated materialization could not make a read; what it would have given stays unknown";
   }
}

/** Where a simulation's notes go. */
type Note = (note: SimulationNote) => void;

/** A read that ran out of time: its fact is not knowable locally. */
export const TIMED_OUT = "timed_out";

/**
 * A bounded read's answer, or that it ran out of time: `started` true only
 * when the read had its full per-read time and still ran out, so asking again
 * would run out again. It is false when the budget was spent before it began
 * (nothing reached the warehouse), or when the budget's remainder cut it
 * short of its per-read time (it might finish when given the whole of it).
 */
type Bounded<T> = { value: T } | { timedOut: true; started: boolean };

/**
 * The time a simulation's warehouse reads may take: each read at most
 * `perReadMs`, all of them together at most `totalMs`, so a reload (which
 * reads every table again) never holds a package load past the budget. A
 * read past its time is aborted where its driver takes a signal (abandoned,
 * still running, where it does not), and answers `timedOut`, never an error.
 *
 * What its caller keeps: a read that had its full per-read time and ran out
 * is kept as unread until an explicit reload, since asking again on every
 * save would issue the same too-slow scan each time (and stack them where the
 * driver ignores the signal); a read that never started, was cut short by the
 * budget's remainder, or failed, is asked again.
 */
export class ReadBudget {
   private readonly deadline: number;
   /**
    * What each read came to: `read`, it answered; `failed`, it threw;
    * `timedOut`, it ran out of time; `budgetSpent`, it never started.
    */
   readonly tally = { read: 0, failed: 0, timedOut: 0, budgetSpent: 0 };

   constructor(
      totalMs: number,
      private readonly perReadMs: number,
   ) {
      this.deadline = Date.now() + totalMs;
   }

   async run<T>(
      read: (signal: AbortSignal) => Promise<T>,
   ): Promise<Bounded<T>> {
      const remaining = this.deadline - Date.now();
      if (remaining <= 0) {
         this.tally.budgetSpent++;
         return { timedOut: true, started: false };
      }
      const left = Math.min(this.perReadMs, remaining);
      // Cut short by the budget's remainder, a timeout says nothing about the
      // read itself: it counts as not started, so the next save asks again.
      const started = remaining >= this.perReadMs;
      const abort = new AbortController();
      let timer: ReturnType<typeof setTimeout> | undefined;
      const timeout = new Promise<Bounded<T>>((resolve) => {
         timer = setTimeout(() => {
            abort.abort();
            resolve({ timedOut: true, started });
         }, left);
         (timer as { unref?: () => void }).unref?.();
      });
      const answer = read(abort.signal).then((value) => ({ value }));
      // A read that loses the race may still fail: nobody is waiting on it.
      answer.catch(() => undefined);
      try {
         const bounded = await Promise.race([answer, timeout]);
         if ("timedOut" in bounded) this.tally.timedOut++;
         else this.tally.read++;
         return bounded;
      } catch (err) {
         this.tally.failed++;
         throw err;
      } finally {
         clearTimeout(timer);
      }
   }
}

/** One key check a build of a table would run, as its prediction reads it. */
interface PlannedKeyCheck {
   /** The name its verdict is recorded under in the contract. */
   contractKey: string;
   level: NonNullable<ContractKeyCheck["level"]>;
   keyColumn: string;
   /** The check's SQL: one row when the key repeats. */
   sql: string;
   /**
    * A grain join check's key type probe (`GrainJoinKeyCheck.keyTypesSql`),
    * read first, as the build reads it: one `HUGEINT` and one `UHUGEINT`
    * predict the key repeated, an unread probe leaves it unknown.
    */
   keyTypesSql?: string;
}

/** What one key prediction found: counts only. */
interface KeyCount {
   unique: boolean;
   /** The rows the check found. */
   counts: { found?: number };
}

/** A predicted key check, with what it counted. */
export type PredictedKey =
   | {
        contractKey: string;
        check: ContractKeyCheck;
        counts: KeyCount["counts"];
        unread?: undefined;
     }
   | {
        /** The aggregate did not run, or ran out of time: the key stays unknown. */
        contractKey: string;
        unread: true;
        check?: undefined;
     };

/**
 * The rollup plan's checks a build of `table` runs, on the table's
 * connection: the run's own list (rollupKeyChecksRun), with the stored
 * upstream the run's build reads when its plan builds it over one.
 */
function rollupChecks(
   runPlan: RunPlan,
   table: Pick<PredictedTable, "sourceID" | "connectionName">,
   relative: (sourceID: string) => string,
): PlannedKeyCheck[] {
   const checks = rollupKeyChecksRun(runPlan, table.sourceID, {
      connectionName: table.connectionName,
      ...(rollupStoredBaseIDs(runPlan, table.sourceID)
         ? { upstreamReuse: "reused" as const }
         : {}),
   });
   const out: PlannedKeyCheck[] = [];
   if (checks.own) {
      out.push({
         contractKey: contractKeyName("rollup", "", checks.own.keyColumn),
         level: "rollup",
         keyColumn: checks.own.keyColumn,
         sql: checks.own.sql,
      });
   }
   for (const check of checks.grainJoins) {
      out.push({
         contractKey: contractKeyName(
            "grain_join",
            check.join,
            check.keyColumn,
         ),
         level: "grain_join",
         keyColumn: check.keyColumn,
         sql: check.sql,
         ...(check.keyTypesSql ? { keyTypesSql: check.keyTypesSql } : {}),
      });
   }
   for (const check of checks.parents) {
      out.push({
         contractKey: contractKeyName(
            "parent",
            relative(check.sourceID),
            check.keyColumn,
         ),
         level: "parent",
         keyColumn: check.keyColumn,
         sql: check.sql,
      });
   }
   return out;
}

/** Every key check a build of `table` would run and record. */
function plannedKeyChecks(
   table: PredictedTable,
   runPlan: RunPlan,
   packagePath: string,
): PlannedKeyCheck[] {
   const relative = (sourceID: string) =>
      packageRelativeSourceID(packagePath, sourceID);
   const plan = runPlan.tables[table.sourceID];
   const out = rollupChecks(runPlan, table, relative);
   for (const leaf of pairLeafKeyChecksOf(plan?.materialize)) {
      out.push({
         contractKey: leaf.contractKey,
         level: "leaf",
         keyColumn: leaf.keyColumn,
         sql: leaf.sql,
      });
   }
   return out;
}

/**
 * How many rows a check's `sql` finds, by the one aggregate a prediction
 * runs: counts, never a key value, wrapped so every driver hands its columns
 * back by name ({@link probeSelect}: Postgres's driver keeps only a `row`
 * column).
 */
async function countFound(
   connection: MalloyConnection,
   sql: string,
   abortSignal: AbortSignal,
): Promise<number> {
   const result = await runSQLBounded(
      connection,
      probeSelect(
         connection.dialectName,
         `SELECT COUNT(*) AS found ${fromSubselect(sql, "key_check")}`,
      ),
      { abortSignal },
   );
   return numberIn((result.rows[0] ?? {}) as Record<string, unknown>, "found");
}

/** A row's number in `column`, read case-blind (a warehouse may fold it). */
function numberIn(row: Record<string, unknown>, column: string): number {
   const key = Object.keys(row).find(
      (k) => k.toLowerCase() === column.toLowerCase(),
   );
   const value = key === undefined ? undefined : row[key];
   const n = typeof value === "bigint" ? Number(value) : Number(value);
   if (!Number.isFinite(n)) throw new Error(`no count in ${column}`);
   return n;
}

/**
 * What one key prediction counted, or why it did not: `timed_out` when the
 * count started and ran out of time (kept: asking again issues the same slow
 * scan), `unread` when it never started or failed (asked again next time).
 */
async function countKey(
   check: PlannedKeyCheck,
   connection: MalloyConnection,
   budget: ReadBudget,
   failed: (code: string) => void,
): Promise<KeyCount | typeof TIMED_OUT | "unread"> {
   try {
      if (check.keyTypesSql !== undefined) {
         const probe = check.keyTypesSql;
         const typed = await budget.run((abortSignal) =>
            mixedKeyTypes(
               {
                  runSQL: (sql, options) =>
                     connection.runSQL(sql, { ...options, abortSignal }),
               },
               probe,
               1,
            ),
         );
         if ("timedOut" in typed) {
            failed(TIMED_OUT);
            return typed.started ? TIMED_OUT : "unread";
         }
         if (typed.value === "unread") {
            failed("key_types_unread");
            return "unread";
         }
         if (typed.value) return { unique: false, counts: {} };
      }
      const bounded = await budget.run((abortSignal) =>
         countFound(connection, check.sql, abortSignal),
      );
      if ("timedOut" in bounded) {
         failed(TIMED_OUT);
         return bounded.started ? TIMED_OUT : "unread";
      }
      const found = bounded.value;
      return { unique: found === 0, counts: { found } };
   } catch (err) {
      failed(errorCodeOf(err));
      return "unread";
   }
}

/**
 * The key checks a build of `table` would record on its contract,
 * predicted: each check's verdict, read by one aggregate per key on the
 * check's connection and cached by table address and check.
 */
export async function predictKeys(
   table: PredictedTable,
   runPlan: RunPlan,
   context: {
      packagePath: string;
      cache: Memo;
      note: Note;
      budget: ReadBudget;
   },
): Promise<PredictedKey[]> {
   const out: PredictedKey[] = [];
   for (const check of plannedKeyChecks(table, runPlan, context.packagePath)) {
      // Every check a build runs runs on the table's own connection.
      const connection = runPlan.connections.get(table.connectionName);
      if (!connection) continue;
      const address = table.address;
      const counted = await context.cache.memo(
         `key\u0000${address}\u0000${check.contractKey}\u0000${check.sql}\u0000${check.keyTypesSql ?? ""}`,
         () =>
            countKey(check, connection, context.budget, (code) =>
               context.note({
                  step: "key_check",
                  sourceName: table.sourceName,
                  code,
               }),
            ),
         // A count that never started or failed is asked again next time;
         // one that ran out of time is kept, unread, until a reload.
         (counted) => counted !== "unread",
      );
      out.push(
         counted === "unread" || counted === TIMED_OUT
            ? { contractKey: check.contractKey, unread: true }
            : {
                 contractKey: check.contractKey,
                 check: { unique: counted.unique, level: check.level },
                 counts: counted.counts,
              },
      );
   }
   return out;
}

/** Why a run refuses a table for its inlined join_ones, as its note says it. */
export interface InlineRefusal {
   /** The run's SourceFailure code (`inlined_join_not_unique`). */
   code: string;
   message: string;
}

/**
 * Why a run would refuse the build of `table` for its inlined join_ones:
 * the run's own check (`assertInlinedJoinsUnique`), with each check's rows
 * counted rather than read. Undefined when every check passes, or when a
 * read it needs did not answer (noted): the run's verdict is then not
 * knowable locally, and the table is predicted built. Kept by table address
 * until a reload, as a key count is.
 */
export async function predictInlineRefusal(
   table: Pick<PredictedTable, "address" | "sourceID" | "sourceName">,
   connectionName: string,
   runPlan: RunPlan,
   context: { cache: Memo; note: Note; budget: ReadBudget },
): Promise<InlineRefusal | undefined> {
   const plan = runPlan.tables[table.sourceID]?.materialize;
   const checks = (plan?.uniquenessChecks ?? []).filter((c) => !c.recordOnly);
   if (!plan || (checks.length === 0 && !plan.keyTypeProbe)) return undefined;
   const connection = runPlan.connections.get(connectionName);
   if (!connection) return undefined;
   const { address } = table;
   const failed = (code: string) =>
      context.note({ step: "key_check", sourceName: table.sourceName, code });
   const verdict = await context.cache.memo(
      `inline\u0000${address}\u0000${checks.map((c) => c.sql).join("\u0000")}`,
      async (): Promise<
         { refused?: InlineRefusal } | typeof TIMED_OUT | "unread"
      > => {
         try {
            const bounded = await context.budget.run(async (abortSignal) => {
               // One budget covers every read the check makes, so each
               // starts only while it holds: a check that ran out of time
               // issues no further read after the prediction moved on.
               const live = <T>(read: () => Promise<T>): Promise<T> => {
                  abortSignal.throwIfAborted();
                  return read();
               };
               const collations = keyCollationReader(
                  connectionName,
                  connection,
               );
               try {
                  // Over the joined source as compiled (no `storedJoin`):
                  // a run whose build reads the joined source's stored
                  // table checks that table instead.
                  await assertInlinedJoinsUnique(
                     plan,
                     {
                        runSQL: (sql, options) =>
                           live(() =>
                              connection.runSQL(sql, {
                                 ...options,
                                 abortSignal,
                              }),
                           ),
                     },
                     undefined,
                     undefined,
                     {
                        tables: (paths) => live(() => collations.tables(paths)),
                        instanceCompareBytes: () =>
                           live(() => collations.instanceCompareBytes()),
                     },
                     (sql) =>
                        live(
                           async () =>
                              (await countFound(connection, sql, abortSignal)) >
                              0,
                        ),
                  );
                  return {};
               } catch (err) {
                  if (!(err instanceof InlinedJoinNotUniqueError)) throw err;
                  return {
                     refused: { code: errorCodeOf(err), message: err.message },
                  };
               }
            });
            if ("timedOut" in bounded) {
               failed(TIMED_OUT);
               return bounded.started ? TIMED_OUT : "unread";
            }
            return bounded.value;
         } catch (err) {
            failed(errorCodeOf(err));
            return "unread";
         }
      },
      // A check that never started or failed is asked again next time; one
      // that ran out of time is kept, unread, until a reload.
      (verdict) => verdict !== "unread",
   );
   return typeof verdict === "object" ? verdict.refused : undefined;
}

/**
 * One upstream table's stats. A `publisher` proxy's are the host's, through
 * its stats forward (`method: "host"`), as the host would read them. A table
 * named by one part is forwarded only to a DuckLake host, which reads it in
 * its catalog's default schema; any other host would qualify the bare name by
 * the schema the route names, which this side does not know, so it is read
 * here, through the proxy, as the host's connection type reads it. A direct
 * connection's are read here.
 */
async function upstreamTableStats(
   connection: MalloyConnection,
   tablePath: string,
   signal: AbortSignal,
): Promise<TableStats> {
   const config = connectionConfigOf(connection) as ApiConnection | undefined;
   if (config?.type === PUBLISHER.type) {
      const schemaName = hostSchemaName(connection, tablePath);
      if (schemaName !== undefined) {
         // The budget's abort ends the request when the read loses its
         // race, rather than holding it open to the introspection timeout.
         const forwarded = await forwardedTableStats(
            config,
            schemaName,
            tablePath,
            signal,
         );
         if (forwarded) return forwarded;
      }
   }
   return readTableStats({
      connection,
      tablePath,
      countRows: true,
      signal,
      ...(config?.type === PUBLISHER.type
         ? { connectionType: remoteConnectionTypeOf(connection) }
         : {}),
   });
}

/**
 * The schema a host's table route names for `tablePath` on a `publisher`
 * proxy: the part before the table, or, for a bare name, the path itself on
 * a DuckLake host, which reads a schema equal to the path as its catalog's
 * default schema (connection.controller.ts, catalogTablePath). Undefined
 * when the route cannot name it: any other host would qualify a bare name
 * by a schema this side does not know.
 */
function hostSchemaName(
   connection: MalloyConnection,
   tablePath: string,
): string | undefined {
   const parts = TablePath.parts(tablePath, connection.dialectName);
   if (parts && parts.length > 1) return parts[parts.length - 2];
   return parts && remoteConnectionTypeOf(connection) === DUCKLAKE.type
      ? tablePath
      : undefined;
}

/**
 * A `publisher` proxy's tables' collations, as the host it forwards to
 * reports them (`include=collations`), for the bind's capability read: the
 * host reads its own catalog, which the proxy may not run SQL against.
 */
export const HOST_COLLATIONS: HostCollationReader = Object.freeze({
   proxies: (connection: MalloyConnection) =>
      (connectionConfigOf(connection) as ApiConnection | undefined)?.type ===
      PUBLISHER.type,
   async tableCollations(connection: MalloyConnection, tablePath: string) {
      const config = connectionConfigOf(connection) as ApiConnection;
      const schemaName = hostSchemaName(connection, tablePath);
      if (schemaName === undefined) {
         throw new Error("the host's table route cannot name this table");
      }
      const read = await forwardedTableCollations(
         config,
         schemaName,
         tablePath,
      );
      if (!read) throw new Error("the connection forwards to no host");
      return read;
   },
});

/** Each base table's stats, or why they cannot be read. */
async function baseTableStats(
   table: PredictedTable,
   source: Parameters<typeof upstreamTablesOf>[0],
   runPlan: RunPlan,
   cache: Memo,
   note: Note,
   budget: ReadBudget,
): Promise<TableStats[] | string> {
   let reads: ReturnType<typeof upstreamTablesOf>;
   try {
      reads = upstreamTablesOf(source);
   } catch {
      reads = undefined;
   }
   if (!reads || reads.length === 0) {
      return "its build reads no table whose stats can be read (inline SQL, or tables the plan cannot name)";
   }
   const out: TableStats[] = [];
   for (const read of reads) {
      const connection = runPlan.connections.get(read.connectionName);
      if (!connection)
         return `connection ${read.connectionName} is not available`;
      const statsKey = upstreamTableKey(read);
      const stats = await cache.memo(
         `stats\u0000${statsKey}`,
         async () => {
            try {
               const bounded = await budget.run((signal) =>
                  upstreamTableStats(connection, read.table, signal),
               );
               if ("timedOut" in bounded) {
                  note({
                     step: "stats",
                     sourceName: table.sourceName,
                     code: TIMED_OUT,
                  });
                  return bounded.started ? TIMED_OUT : undefined;
               }
               return bounded.value;
            } catch (err) {
               note({
                  step: "stats",
                  sourceName: table.sourceName,
                  code: errorCodeOf(err),
               });
               return undefined;
            }
         },
         // Kept: an answer, or a read that started and ran out of time (the
         // same count would run out again). Read again next time: one that
         // never started, failed, or answered other than `answered`.
         (kept) =>
            kept === TIMED_OUT ||
            (kept !== undefined && kept.status === "answered"),
      );
      if (stats === TIMED_OUT) {
         return `reading the stats of ${read.table} ran out of time`;
      }
      if (!stats) return `the stats of ${read.table} could not be read`;
      if (stats.status !== "answered") {
         return stats.reason ?? `the stats of ${read.table} are not answered`;
      }
      out.push(stats);
   }
   return out;
}

/** One summed stat of the base tables, as an upper bound, or why it is not known. */
function summedFact(
   fact: string,
   stats: TableStats[] | string,
   value: (s: TableStats) => number | null | undefined,
): Fact {
   if (typeof stats === "string") {
      return { fact, value: stats, basis: "not_knowable_locally" };
   }
   let sum = 0;
   for (const s of stats) {
      const v = value(s);
      if (v === null || v === undefined) {
         return {
            fact,
            value: `the catalog of ${s.resource} does not record it`,
            basis: "not_knowable_locally",
         };
      }
      sum += v;
   }
   const methods = [...new Set(stats.map((s) => s.method))].join(",");
   return {
      fact,
      value: String(sum),
      basis: "predicted",
      method: methods,
      band: { high: String(sum) },
   };
}

/** The `storedTypes` fact: the predicted columns, at most forty named. */
function storedTypesFact(table: PredictedTable): Fact {
   // As the warehouse holding the table names them, in its own spelling.
   const named = table.columns
      .slice(0, 40)
      .map((c) => `${c.name} ${c.nativeType}`);
   const more = table.columns.length - named.length;
   return {
      fact: "storedTypes",
      value: named.join(", ") + (more > 0 ? `, and ${more} more` : ""),
      basis: "predicted",
      method: table.method,
   };
}

/**
 * The `collation` facts: how the table's strings compare, read off the build
 * SQL, `exact` for the columns that read and `not_knowable_locally` for the
 * ones that did not.
 */
function collationFacts(table: PredictedTable): Fact[] {
   const strings = table.columns.filter((c) => c.isString);
   if (strings.length === 0) {
      return [
         {
            fact: "collation",
            value: "no string columns",
            basis: "exact",
            method: "build_sql",
         },
      ];
   }
   const read = capabilitiesOf(table.dialect).stringCollation !== undefined;
   if (!read || !table.liveCollations) {
      return [
         {
            fact: "collation",
            value: read
               ? "the build SQL's collations could not be read"
               : `collations are not read on ${table.dialect}`,
            basis: "not_knowable_locally",
         },
      ];
   }
   const byVerdict = new Map<string, string[]>();
   const unread: string[] = [];
   for (const c of strings) {
      const verdict =
         table.recordedCollations?.get(c.name) ??
         table.liveCollations.get(c.name);
      if (verdict === undefined) {
         unread.push(c.name);
         continue;
      }
      byVerdict.set(verdict, [...(byVerdict.get(verdict) ?? []), c.name]);
   }
   const out: Fact[] = [];
   if (byVerdict.size > 0) {
      out.push({
         fact: "collation",
         value:
            byVerdict.size === 1 &&
            byVerdict.has("binary") &&
            unread.length === 0
               ? "binary"
               : [...byVerdict]
                    .map(([v, names]) => `${v}: ${names.join(", ")}`)
                    .join("; "),
         basis: "exact",
         method: "build_sql",
      });
   }
   if (unread.length > 0) {
      out.push({
         fact: "collation",
         value: `unread: ${unread.join(", ")}`,
         basis: "not_knowable_locally",
      });
   }
   return out;
}

/** The facts only the host knows. */
const HOST_FACTS: readonly Fact[] = [
   {
      fact: "freshness",
      value: "fresh locally, since a simulated table is built now; whether the host serves it within its window depends on the host's build times",
      basis: "not_knowable_locally",
   },
   {
      fact: "limits",
      value: "the host's limits (its DuckDB bound and the like) are not a connection property",
      basis: "not_knowable_locally",
   },
   {
      fact: "managed",
      value: "compares connection configs only the host holds",
      basis: "not_knowable_locally",
   },
];

/** Every fact simulation states of `table`. */
export async function simulationFacts(
   table: PredictedTable,
   source: Parameters<typeof upstreamTablesOf>[0],
   keys: readonly PredictedKey[],
   context: { runPlan: RunPlan; cache: Memo; note: Note; budget: ReadBudget },
): Promise<Fact[]> {
   const stats = await baseTableStats(
      table,
      source,
      context.runPlan,
      context.cache,
      context.note,
      context.budget,
   );
   const bytes = summedFact("bytes", stats, (s) => s.bytes);
   return [
      storedTypesFact(table),
      ...collationFacts(table),
      summedFact("rowCount", stats, (s) => s.rowCount),
      bytes,
      ...keys.map(
         (k): Fact =>
            k.check
               ? {
                    fact: "keyUniqueness",
                    value: `${k.contractKey}: ${k.check.unique ? "unique" : "repeated"}`,
                    basis: "predicted",
                    method: "aggregate",
                 }
               : {
                    fact: "keyUniqueness",
                    value: `${k.contractKey}: its aggregate could not run, or ran out of time`,
                    basis: "not_knowable_locally",
                 },
      ),
      ...HOST_FACTS,
      // What the build reads, as the most it costs.
      { ...bytes, fact: "buildCost" },
      {
         fact: "reuse",
         value: "rebuild",
         basis: "predicted",
         method: "address",
      },
   ];
}

// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * P5-10 (F-22): cancelling a run stops the statement it is reading with.
 *
 * - A `storage=` build's DuckDB session is interrupted when the run's signal
 *   aborts (`interruptOnAbort`), so a long read stops at DuckDB's next poll
 *   rather than running to completion.
 * - An incremental delta's script carries the signal, and its rollback does
 *   not; a delta whose run is already cancelled never starts.
 *
 * A read DuckDB makes through BigQuery's extension is not cancelled in
 * BigQuery by an interrupt (docs/materialization.md); nothing here reaches a
 * warehouse.
 */

import { describe, expect, it, spyOn } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection, PersistSource } from "@malloydata/malloy";
import { logger } from "../../../logger";
import { BuildCancelledError } from "../domain/build_cancelled";
import { DatabaseTier } from "./database_build_strategy";
import type { DatabaseBuildRequest } from "./tier";
import { applyDeltaScript, warehouseDeltaTarget } from "./incremental_apply";
import * as incrementalBuild from "./incremental_build";
import {
   applyIncrementalStep,
   type IncrementalRunContext,
} from "./incremental_build";
import { buildDatabaseDelta } from "./incremental_delta_strategy";
import {
   createIsolatedBuildSession,
   interruptOnAbort,
} from "./materialization_build_session";

describe("P5-10: a cancelled run stops its read", () => {
   it("interrupts a storage= build's session mid-statement", async () => {
      const { session, dispose } = createIsolatedBuildSession("cancel_probe");
      try {
         await session.runSQL("SELECT 1");
         const run = new AbortController();
         const stop = interruptOnAbort(session, run.signal);
         const started = Date.now();
         const read = session.runSQL(
            "SELECT count(*) FROM range(1000000000000) a WHERE a.range % 7 = 3",
         );
         setTimeout(() => run.abort(), 200);
         await expect(read).rejects.toThrow(/interrupt/i);
         expect(Date.now() - started).toBeLessThan(10_000);
         stop();
         // A cancelled session is single-use: it refuses all but a rollback, released or not.
         await expect(session.runSQL("SELECT 1 AS one")).rejects.toBeInstanceOf(
            BuildCancelledError,
         );
         await expect(session.runSQL("ROLLBACK")).rejects.toThrow(
            /no transaction is active/i,
         );
      } finally {
         await dispose();
      }
   }, 30_000);

   it("interrupts nothing without a signal, or once released", async () => {
      const { session, dispose } = createIsolatedBuildSession("cancel_none");
      try {
         interruptOnAbort(session, undefined)();
         const run = new AbortController();
         interruptOnAbort(session, run.signal)();
         run.abort();
         await expect(session.runSQL("SELECT 1 AS one")).resolves.toBeDefined();
      } finally {
         await dispose();
      }
   });

   it("gives a delta's script the signal and its rollback none", async () => {
      const run = new AbortController();
      const calls: { sql: string; signal?: AbortSignal }[] = [];
      const runner = async (
         sql: string,
         options?: { abortSignal?: AbortSignal },
      ) => {
         calls.push({ sql, signal: options?.abortSignal });
         if (sql.includes("INSERT")) throw new Error("cancelled by the driver");
         return { rows: [] };
      };
      await expect(
         applyDeltaScript(
            runner,
            "duckdb",
            ["DELETE FROM t WHERE w >= 1", "INSERT INTO t SELECT 1"],
            run.signal,
         ),
      ).rejects.toThrow("cancelled by the driver");
      expect(calls.map((c) => c.signal)).toEqual([run.signal, undefined]);
      expect(calls[1].sql).toMatch(/ROLLBACK/i);
   });

   it("never starts a delta whose run is already cancelled", async () => {
      const run = new AbortController();
      run.abort();
      const calls: string[] = [];
      await expect(
         applyDeltaScript(
            async (sql) => {
               calls.push(sql);
               return { rows: [] };
            },
            "duckdb",
            ["INSERT INTO t SELECT 1"],
            run.signal,
         ),
      ).rejects.toBeInstanceOf(BuildCancelledError);
      expect(calls).toEqual([]);
   });

   it("does not warn of a rollback SQL Server refuses with error 3903 after a cancelled script closed its session", async () => {
      const warn = spyOn(logger, "warn");
      const run = new AbortController();
      const runner = async (sql: string) => {
         if (/ROLLBACK/i.test(sql)) {
            throw new Error(
               "The ROLLBACK TRANSACTION request has no corresponding BEGIN TRANSACTION.",
            );
         }
         throw new Error("cancelled by the driver");
      };
      try {
         await expect(
            applyDeltaScript(
               runner,
               "sqlserver",
               ["DELETE FROM t WHERE w >= 1", "INSERT INTO t SELECT 1"],
               run.signal,
            ),
         ).rejects.toThrow("cancelled by the driver");
         expect(warn).not.toHaveBeenCalled();
      } finally {
         warn.mockRestore();
      }
   });

   it("keeps a full rebuild's boundary when the run is stopped before it writes", async () => {
      const statements: string[] = [];
      const connection = {
         dialectName: "postgres",
         runSQL: async (sql: string) => {
            statements.push(sql);
            return { rows: [] };
         },
      } as unknown as Connection;
      const dropped: unknown[] = [];
      const run = new AbortController();
      run.abort();
      const request = {
         persistSource: {
            name: "by_station",
            connectionName: "pg",
            dialectName: "postgres",
         } as unknown as PersistSource,
         instruction: {
            sourceEntityId: "00000000-0000-0000-0000-000000000001",
            physicalTableName: "by_station",
         },
         connection,
         manifest: { update: () => {} },
         buildSQL: "SELECT 1 AS one",
         runOptions: {},
         upstreamReuse: {},
         signal: run.signal,
         incrementalRefresh: {
            context: {
               ledger: {
                  deleteIncrementalLedgerEntry: async (...args: unknown[]) => {
                     dropped.push(args);
                  },
               },
            },
            lineage: { physicalTableName: "by_station" },
         },
      } as unknown as DatabaseBuildRequest;
      await expect(
         (
            new DatabaseTier() as unknown as {
               buildInFull(r: DatabaseBuildRequest): Promise<unknown>;
            }
         ).buildInFull(request),
      ).rejects.toBeInstanceOf(BuildCancelledError);
      expect(dropped).toEqual([]);
      expect(statements).toEqual([]);
   });
   it("stops before the swap when the run is aborted while its contract is read, leaving the served table alone", async () => {
      const duckdb = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
      });
      try {
         await duckdb.runSQL("CREATE TABLE by_station AS SELECT 'old' AS v");
         const statements: string[] = [];
         const run = new AbortController();
         let built = false;
         const connection = {
            dialectName: "duckdb",
            runSQL: async (sql: string, options?: unknown) => {
               statements.push(sql);
               // Past the CTAS and its own check, the contract capture
               // reads the staging table: the run is stopped while it reads.
               if (built && !run.signal.aborted) run.abort();
               if (/^CREATE TABLE/i.test(sql.trim())) built = true;
               return duckdb.runSQL(sql, options as never);
            },
         } as unknown as Connection;
         const request = {
            persistSource: {
               name: "by_station",
               connectionName: "duckdb",
               dialectName: "duckdb",
            } as unknown as PersistSource,
            instruction: {
               sourceEntityId: "00000000-0000-0000-0000-000000000001",
               physicalTableName: "by_station",
            },
            connection,
            manifest: { update: () => {} },
            buildSQL: "SELECT 'new' AS v",
            runOptions: {},
            upstreamReuse: {},
            signal: run.signal,
         } as unknown as DatabaseBuildRequest;
         await expect(
            (
               new DatabaseTier() as unknown as {
                  buildInFull(r: DatabaseBuildRequest): Promise<unknown>;
               }
            ).buildInFull(request),
         ).rejects.toBeInstanceOf(BuildCancelledError);
         expect(built).toBe(true);
         // The served table still holds the previous build, and the staging
         // table is gone.
         expect((await duckdb.runSQL("SELECT v FROM by_station")).rows).toEqual(
            [{ v: "old" }],
         );
         expect(
            (
               await duckdb.runSQL(
                  "SELECT table_name FROM information_schema.tables ORDER BY 1",
               )
            ).rows,
         ).toEqual([{ table_name: "by_station" }]);
      } finally {
         await duckdb.close();
      }
   });
   it("stops before an incremental delta commits when the run is aborted while the delta is probed, leaving the table and its boundary alone", async () => {
      const duckdb = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
      });
      try {
         await duckdb.runSQL("CREATE TABLE by_day AS SELECT 'old' AS v");
         const statements: string[] = [];
         const run = new AbortController();
         const upserted: unknown[] = [];
         const lineage = {
            physicalTableName: "by_day",
            connectionName: "duckdb",
            sourceEntityId: "sid",
            watermarkName: "d",
            watermarkType: "date",
            mergeKeys: ["v"],
            scopeColumns: [],
            strategy: "merge" as const,
         };
         // No `abortSignal`, as on Snowflake, whose script does not take
         // the signal: only the check before the commit can stop it.
         const target = warehouseDeltaTarget({
            dialect: "duckdb",
            runner: async (sql) => {
               statements.push(sql);
               // The delta's last read before its script: the run is
               // stopped while it reads.
               if (sql.includes("null_key")) {
                  run.abort();
                  return { rows: [] };
               }
               return duckdb.runSQL(sql);
            },
            quotedTablePath: "by_day",
            lineage,
            sourceSQL: "SELECT 'new' AS v",
            runSignal: run.signal,
         });
         const context = {
            environmentId: "env",
            packageName: "pkg",
            materializationId: "run",
            reseed: false,
            now: new Date("2024-07-01T00:00:00Z"),
            declarations: {},
            ledger: {
               upsertIncrementalLedgerEntry: async (e: unknown) => {
                  upserted.push(e);
                  return e;
               },
            },
         } as unknown as IncrementalRunContext;
         await expect(
            applyIncrementalStep({
               context,
               lineage,
               step: {
                  mode: "delta",
                  start: { malloyType: "date", value: "2024-06-01" },
                  end: { malloyType: "date", value: "2024-07-01" },
                  coveredThrough: { malloyType: "date", value: "2024-06-30" },
                  statements: [
                     "BEGIN TRANSACTION",
                     "DELETE FROM by_day",
                     "INSERT INTO by_day SELECT 'new' AS v",
                     "COMMIT",
                  ],
                  nullKeyProbe: "SELECT 1 AS null_key WHERE false",
               } as never,
               target,
               sourceName: "by_day",
            }),
         ).rejects.toBeInstanceOf(BuildCancelledError);
         // The probe ran and the script never did; the table and its
         // boundary are as they were.
         expect(statements).toEqual(["SELECT 1 AS null_key WHERE false"]);
         expect((await duckdb.runSQL("SELECT v FROM by_day")).rows).toEqual([
            { v: "old" },
         ]);
         expect(upserted).toEqual([]);
      } finally {
         await duckdb.close();
      }
   });
   it("stops a Snowflake delta, whose script takes no signal, when the run is aborted before the script", async () => {
      const statements: string[] = [];
      const run = new AbortController();
      const upserted: unknown[] = [];
      const lineage = {
         physicalTableName: "analytics.by_day",
         connectionName: "sf",
         sourceEntityId: "sid",
         watermarkName: "d",
         watermarkType: "date",
         mergeKeys: ["v"],
         scopeColumns: [],
         strategy: "merge" as const,
      };
      const context = {
         environmentId: "env",
         packageName: "pkg",
         materializationId: "run",
         reseed: false,
         now: new Date("2024-07-01T00:00:00Z"),
         declarations: {},
         ledger: {
            upsertIncrementalLedgerEntry: async (e: unknown) => {
               upserted.push(e);
               return e;
            },
         },
      } as unknown as IncrementalRunContext;
      let target:
         | Parameters<typeof applyIncrementalStep>[0]["target"]
         | undefined;
      // The planner is replaced by a delta whose last read, the null-key
      // probe, is where the run is stopped; the target is the one
      // buildDatabaseDelta builds for Snowflake.
      const refresh = spyOn(
         incrementalBuild,
         "refreshOneSourceIncrementally",
      ).mockImplementation(async (params) => {
         target = params.target;
         await applyIncrementalStep({
            context: params.context,
            lineage: params.lineage,
            step: {
               mode: "delta",
               start: { malloyType: "date", value: "2024-06-01" },
               end: { malloyType: "date", value: "2024-07-01" },
               coveredThrough: { malloyType: "date", value: "2024-06-30" },
               statements: [
                  "EXECUTE IMMEDIATE $$ BEGIN MERGE INTO t USING s ON true; END $$",
               ],
               nullKeyProbe: "SELECT 1 AS null_key WHERE false",
            } as never,
            target: params.target,
            sourceName: "by_day",
         });
         return undefined;
      });
      try {
         const connection = {
            dialectName: "snowflake",
            runSQL: async (sql: string) => {
               statements.push(sql);
               if (sql.includes("null_key")) run.abort();
               return { rows: [] };
            },
         } as unknown as Connection;
         await expect(
            buildDatabaseDelta({
               persistSource: {
                  name: "by_day",
                  connectionName: "sf",
                  dialectName: "snowflake",
               } as unknown as PersistSource,
               instruction: {
                  sourceEntityId: "00000000-0000-0000-0000-000000000002",
                  physicalTableName: "analytics.by_day",
               },
               connection,
               manifest: { update: () => {} },
               buildSQL: "SELECT 1 AS v, DATE '2024-06-30' AS d",
               runOptions: {},
               upstreamReuse: {},
               incrementalRefresh: { context, lineage },
               signal: run.signal,
            } as unknown as DatabaseBuildRequest),
         ).rejects.toBeInstanceOf(BuildCancelledError);
      } finally {
         refresh.mockRestore();
      }
      // Snowflake's statements never take the signal; the check before the
      // commit is what stopped the script.
      expect(target?.abortSignal).toBeUndefined();
      expect(statements).toEqual(["SELECT 1 AS null_key WHERE false"]);
      expect(upserted).toEqual([]);
   });
});

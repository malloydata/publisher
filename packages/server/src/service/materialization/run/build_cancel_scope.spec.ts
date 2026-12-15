// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run's signal reaches the session scope of the statements a cancelled run
 * must stop (the staging CTAS, a delta's script, the reads before the delta,
 * the late-row check), and of no statement its cleanup runs (the staging DROP,
 * the rollback) or that finishes what a swap began (the reads after a seed):
 * the session broker cancels a statement on the database by its scope's
 * signal, and refuses an aborted one at acquire.
 */

import type { Connection, PersistSource } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { currentSessionScope } from "../../sessions/scope";
import { BuildCancelledError } from "../domain/build_cancelled";
import { DatabaseTier } from "./database_build_strategy";
import {
   applyDeltaScript,
   countLateRows,
   planIncrementalStep,
   warehouseDeltaTarget,
   type IncrementalLineage,
   type RecordedBoundary,
} from "./incremental_apply";
import {
   advanceLedgerAfterSeed,
   applyIncrementalStep,
} from "./incremental_build";
import type { DatabaseBuildRequest } from "./tier";

type Call = { sql: string; signal: AbortSignal | undefined };

/** A runner that records each statement with the signal its session scope carried. */
function recording(
   answer: (sql: string) => unknown[] = () => [],
   onCall: (sql: string) => void = () => {},
) {
   const calls: Call[] = [];
   const runner = async (sql: string) => {
      calls.push({ sql, signal: currentSessionScope()?.signal });
      onCall(sql);
      return { rows: answer(sql) };
   };
   return { calls, runner };
}

const LINEAGE = {
   physicalTableName: "t",
   connectionName: "pg",
   sourceEntityId: "e",
   watermarkName: "w",
   watermarkType: "timestamp",
   mergeKeys: [],
   scopeColumns: [],
   strategy: "range",
} as unknown as IncrementalLineage;

const RECORDED = {
   physicalTableName: "t",
   connectionName: "pg",
   sourceEntityId: "e",
   watermarkDimension: "w",
   coveredThroughType: "timestamp",
   coveredThroughValue: "2026-01-02 00:00:00",
   derivedStrategy: "range",
   mergeKeyDimensions: [],
} as unknown as RecordedBoundary;

/** The rows each of the planner's reads answers, by what the read asks for. */
const PLANNER_ROWS = (sql: string) =>
   sql.includes("information_schema")
      ? [{ column_name: "w", column_type: "timestamp without time zone" }]
      : sql.includes("present")
        ? [{ present: 1 }]
        : [{ watermark_max: "2026-01-01 00:00:00", watermark_rows: 1 }];

function plan(
   runner: (sql: string) => Promise<{ rows: unknown[] }>,
   signal: AbortSignal,
) {
   return planIncrementalStep({
      target: warehouseDeltaTarget({
         dialect: "postgres",
         runner,
         quotedTablePath: '"t"',
         lineage: LINEAGE,
         sourceSQL: "SELECT 1 AS w",
         abortSignal: signal,
      }),
      lineage: LINEAGE,
      ledgerEntry: RECORDED,
      forceRefresh: false,
      now: new Date("2026-03-01T00:00:00Z"),
      columns: ["w"],
   });
}

describe("which statements carry the run's signal", () => {
   it("gives it to the staging CTAS and not to the drops around it", async () => {
      const run = new AbortController();
      const calls: Call[] = [];
      const connection = {
         dialectName: "postgres",
         runSQL: async (sql: string) => {
            calls.push({ sql, signal: currentSessionScope()?.signal });
            if (sql.startsWith("CREATE TABLE")) throw new Error("stop");
            return { rows: [] };
         },
      } as unknown as Connection;
      const request = {
         persistSource: {
            name: "s",
            connectionName: "pg",
            dialectName: "postgres",
         } as unknown as PersistSource,
         instruction: {
            sourceEntityId: "00000000-0000-0000-0000-000000000001",
            physicalTableName: "s",
         },
         connection,
         manifest: { update: () => {} },
         buildSQL: "SELECT 1 AS one",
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
      ).rejects.toThrow("stop");
      expect(calls.map((c) => [c.sql.split(" ")[0], c.signal])).toEqual([
         ["DROP", undefined],
         ["CREATE", run.signal],
         ["DROP", undefined],
      ]);
   });

   it("gives it to a delta's script and not to its rollback", async () => {
      const run = new AbortController();
      const { calls, runner } = recording(
         () => [],
         (sql) => {
            if (sql.includes("INSERT")) throw new Error("cancelled");
         },
      );
      await expect(
         applyDeltaScript(
            runner,
            "postgres",
            ["DELETE FROM t WHERE w >= 1", "INSERT INTO t SELECT 1"],
            run.signal,
         ),
      ).rejects.toThrow("cancelled");
      expect(calls.map((c) => c.signal)).toEqual([run.signal, undefined]);
      expect(calls[1].sql).toMatch(/ROLLBACK/i);
   });

   it("gives it to the planner's reads before the delta", async () => {
      const run = new AbortController();
      const { calls, runner } = recording(PLANNER_ROWS);
      await plan(runner, run.signal).catch(() => undefined);
      const reads = calls.filter((c) => /MAX\(/.test(c.sql));
      // The stored watermark, then the source's frontier.
      expect(reads).toHaveLength(2);
      expect(reads.map((c) => c.signal)).toEqual([run.signal, run.signal]);
   });

   it("gives it to a merge delta's null-key probe", async () => {
      const run = new AbortController();
      // Its script fails, so the step ends before any boundary is written.
      const { calls, runner } = recording(
         () => [],
         (sql) => {
            if (sql.includes("MERGE")) throw new Error("script not run here");
         },
      );
      await nullKeyStep(runner, run.signal).catch(() => undefined);
      const probe = calls.find((c) => c.sql.includes("null_key"));
      expect(probe?.signal).toBe(run.signal);
   });

   it("gives it to the late-row check's statement", async () => {
      const run = new AbortController();
      const { calls, runner } = recording(() => [{ late_rows: 0 }]);
      await lateRows(runner, run.signal);
      expect(calls).toHaveLength(1);
      expect(calls[0].signal).toBeDefined();
      run.abort();
      expect(calls[0].signal!.aborted).toBe(true);
   });
});

/** A merge delta whose step carries a null-key probe, as on a dialect whose statement cannot guard its keys (SQL Server). */
function nullKeyStep(
   runner: (sql: string) => Promise<{ rows: unknown[] }>,
   signal: AbortSignal,
) {
   const lineage = {
      ...LINEAGE,
      mergeKeys: ["id"],
      strategy: "merge",
   } as unknown as IncrementalLineage;
   return applyIncrementalStep({
      context: {
         packageName: "pkg",
         now: new Date("2026-03-01T00:00:00Z"),
      } as never,
      lineage,
      step: {
         mode: "delta",
         start: { malloyType: "timestamp", value: "2026-01-01 00:00:00" },
         end: { malloyType: "timestamp", value: "2026-01-02 00:00:00" },
         coveredThrough: {
            malloyType: "timestamp",
            value: "2026-01-02 00:00:00",
         },
         statements: ["MERGE INTO t USING s ON true"],
         nullKeyProbe: "SELECT 1 AS null_key FROM (SELECT 1) AS __n",
      } as never,
      target: warehouseDeltaTarget({
         dialect: "postgres",
         runner,
         quotedTablePath: '"t"',
         lineage,
         sourceSQL: "SELECT 1 AS w",
         abortSignal: signal,
      }),
      sourceName: "s",
   });
}

function lateRows(
   runner: (sql: string) => Promise<{ rows: unknown[] }>,
   signal: AbortSignal,
) {
   return countLateRows({
      target: warehouseDeltaTarget({
         dialect: "postgres",
         runner,
         quotedTablePath: '"t"',
         lineage: LINEAGE,
         sourceSQL: "SELECT 1 AS w",
         abortSignal: signal,
      }),
      lineage: LINEAGE,
      start: { malloyType: "timestamp", value: "2026-01-02 00:00:00" },
      end: { malloyType: "timestamp", value: "2026-01-03 00:00:00" },
   });
}

describe("a read cancelled mid-flight is not taken for an answer", () => {
   it("throws, rather than seeding, when the stored watermark read was cancelled", async () => {
      const run = new AbortController();
      const { runner } = recording(PLANNER_ROWS, (sql) => {
         if (sql.includes("MAX(") && sql.includes('FROM "t"')) run.abort();
      });
      await expect(plan(runner, run.signal)).rejects.toBeInstanceOf(
         BuildCancelledError,
      );
   });

   it("throws, rather than skipping, when the frontier probe was cancelled", async () => {
      const run = new AbortController();
      const { runner } = recording(PLANNER_ROWS, (sql) => {
         if (sql.includes("MAX(") && sql.includes("__w")) run.abort();
      });
      await expect(plan(runner, run.signal)).rejects.toBeInstanceOf(
         BuildCancelledError,
      );
   });

   it("throws, rather than the driver's error, when the null-key probe was cancelled", async () => {
      const run = new AbortController();
      const { calls, runner } = recording(
         () => [],
         (sql) => {
            if (!sql.includes("null_key")) return;
            run.abort();
            throw new Error("canceling statement due to user request");
         },
      );
      await expect(nullKeyStep(runner, run.signal)).rejects.toBeInstanceOf(
         BuildCancelledError,
      );
      // Stopped before its script: nothing was written.
      expect(calls.some((c) => c.sql.includes("MERGE"))).toBe(false);
   });

   it("reports no error for a late-row check the run's stop cancelled", async () => {
      const run = new AbortController();
      const { runner } = recording(
         () => [],
         () => {
            run.abort();
            throw new Error("cancelled by the database");
         },
      );
      expect(await lateRows(runner, run.signal)).toEqual({});
   });
});

describe("the reads after a seed finish, so the boundary is kept", () => {
   it("records it when the run is stopped during them, under no signal", async () => {
      const run = new AbortController();
      const { calls, runner } = recording(PLANNER_ROWS, () => run.abort());
      const bound = await advanceLedgerAfterSeed({
         context: {
            callerLedger: new Map(),
            now: new Date("2026-03-01T00:00:00Z"),
         } as never,
         lineage: LINEAGE,
         quotedTablePath: '"t"',
         runner,
         dialect: "postgres",
      });
      expect(bound?.value).toBe("2026-01-01 00:00:00");
      expect(calls.map((c) => c.signal)).toEqual(calls.map(() => undefined));
   });
});

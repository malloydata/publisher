// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A run's record of each table it builds (target_checkpoints.ts): every
// phase is written before the warehouse step it guards, and a phase that
// cannot be written stops the build before that step, with the served table
// as it was.

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { Manifest } from "@malloydata/malloy";
import type { Connection, PersistSource } from "@malloydata/malloy";
import * as sinon from "sinon";
import { StorageManager } from "../../../storage/StorageManager";
import { fakeSource } from "../../../test_helpers/materialization_test_fixtures";
import { fakeContractReads } from "../../../test_helpers/contract_fixture";
import type { BuildInstruction } from "../domain/types";
import { DatabaseTier } from "./database_build_strategy";
import type { DatabaseBuildRequest } from "./tier";
import * as incrementalBuild from "./incremental_build";
import {
   applyIncrementalStep,
   type IncrementalRunContext,
} from "./incremental_build";
import { buildDatabaseDelta } from "./incremental_delta_strategy";
import { RunTargets, type TargetCheckpoint } from "./target_checkpoints";

// Builds over fake connections, which answer no catalog query.
fakeContractReads();

/** A checkpoint that logs each phase into `log`, failing the one `fails` names. */
function loggingCheckpoint(
   log: string[],
   fails?: string,
): TargetCheckpoint & { fields: Record<string, unknown>[] } {
   const fields: Record<string, unknown>[] = [];
   return {
      fields,
      phase: async (phase, f = {}) => {
         if (phase === fails) throw new Error(`the store refused ${phase}`);
         log.push(`phase:${phase}`);
         fields.push({ phase, ...f });
      },
      failed: async () => {
         log.push("phase:failed");
      },
      handles: async (extra) => {
         log.push(`handles:${JSON.stringify(extra)}`);
      },
      settling: async (intent, owes = []) => {
         log.push(
            intent
               ? `settling:${intent.parked},${intent.backup}`
               : `settled:${owes.join(",")}`,
         );
      },
      owe: async (names) => {
         log.push(`owe:${names.join(",")}`);
      },
   };
}

const INSTRUCTION: BuildInstruction = {
   sourceEntityId: "abcdef1234567890",
   materializedTableId: "mt-1",
   generation: 4,
   physicalTableName: "orders",
   realization: "COPY",
};

/** `log` less the read of which catalog the table is in (a DuckLake one?), which touches no table. */
const steps = (log: string[]) =>
   log.filter((l) => !l.includes("duckdb_databases"));

/** A full build of `orders` on a fake DuckDB connection that logs into `log`. */
function fullBuild(log: string[], checkpoint: TargetCheckpoint) {
   const runSQL = sinon.stub().callsFake(async (sql: string) => {
      log.push(sql.split("\n")[0]);
      return { rows: [] };
   });
   const request = {
      persistSource: fakeSource({
         name: "orders",
         sourceEntityId: INSTRUCTION.sourceEntityId,
         sql: "SELECT 1 AS id",
         dialectName: "duckdb",
      }),
      instruction: INSTRUCTION,
      connection: { dialectName: "duckdb", runSQL } as unknown as Connection,
      manifest: new Manifest(),
      buildSQL: "SELECT 1 AS id",
      runOptions: {},
      upstreamReuse: {},
      checkpoint,
   } as unknown as DatabaseBuildRequest;
   return new DatabaseTier().build(request);
}

describe("a stored table's full build records each phase before its step", () => {
   it("records building before the staging table is touched, and built then swapping before the swap", async () => {
      const ran: string[] = [];
      const checkpoint = loggingCheckpoint(ran);
      await fullBuild(ran, checkpoint);
      const log = steps(ran);
      const at = (line: string) => log.findIndex((l) => l.startsWith(line));
      expect(log[0]).toBe("phase:building");
      expect(at('DROP TABLE IF EXISTS "orders_abcdef12g004"')).toBe(1);
      expect(at('CREATE TABLE "orders_abcdef12g004"')).toBeGreaterThan(1);
      // The swap: DuckDB's is one transaction.
      const swap = log.findIndex((l) => /^BEGIN|RENAME TO/.test(l));
      expect(swap).toBeGreaterThan(at('CREATE TABLE "orders_abcdef12g004"'));
      expect(at("phase:built")).toBeLessThan(at("phase:swapping"));
      expect(at("phase:swapping")).toBeLessThan(swap);
      expect(checkpoint.fields[0]).toEqual({
         phase: "building",
         stagingTableName: "orders_abcdef12g004",
      });
   });

   it("writes nothing to the warehouse when building cannot be recorded", async () => {
      const log: string[] = [];
      await expect(
         fullBuild(log, loggingCheckpoint(log, "building")),
      ).rejects.toThrow(/refused building/);
      expect(steps(log)).toEqual([]);
   });

   it("drops the staging table and never swaps when swapping cannot be recorded", async () => {
      const log: string[] = [];
      await expect(
         fullBuild(log, loggingCheckpoint(log, "swapping")),
      ).rejects.toThrow(/refused swapping/);
      const statements = steps(log).filter((l) => !l.startsWith("phase:"));
      expect(statements).toEqual([
         'DROP TABLE IF EXISTS "orders_abcdef12g004"',
         'CREATE TABLE "orders_abcdef12g004" AS (SELECT 1 AS id)',
         'DROP TABLE IF EXISTS "orders_abcdef12g004"',
      ]);
   });
});

describe("an incremental delta records its range and generation before its script", () => {
   let refresh: ReturnType<typeof spyOn> | undefined;
   afterEach(() => refresh?.mockRestore());

   /** A delta of `by_day` through buildDatabaseDelta, its planner replaced. */
   async function delta(log: string[], checkpoint: TargetCheckpoint) {
      const lineage = {
         physicalTableName: "by_day",
         connectionName: "duckdb",
         sourceEntityId: "sid",
         watermarkName: "d",
         watermarkType: "date",
         mergeKeys: [],
         scopeColumns: [],
         strategy: "range",
      };
      const context = {
         environmentId: "env",
         packageName: "pkg",
         materializationId: "run",
         reseed: false,
         now: new Date("2024-07-01T00:00:00Z"),
         declarations: {},
      } as unknown as IncrementalRunContext;
      refresh = spyOn(
         incrementalBuild,
         "refreshOneSourceIncrementally",
      ).mockImplementation(async (params) => {
         await applyIncrementalStep({
            context: params.context,
            lineage: params.lineage,
            step: {
               mode: "delta",
               start: { malloyType: "date", value: "2024-06-01" },
               end: { malloyType: "date", value: "2024-07-01" },
               coveredThrough: { malloyType: "date", value: "2024-06-30" },
               statements: ["DELETE FROM by_day", "INSERT INTO by_day"],
            } as never,
            target: params.target,
            sourceName: "by_day",
         });
         return undefined;
      });
      const connection = {
         dialectName: "duckdb",
         runSQL: async (sql: string) => {
            log.push(sql);
            return { rows: [] };
         },
      } as unknown as Connection;
      return buildDatabaseDelta({
         persistSource: {
            name: "by_day",
            connectionName: "duckdb",
            dialectName: "duckdb",
         } as unknown as PersistSource,
         instruction: {
            sourceEntityId: "sid",
            physicalTableName: "by_day",
            generation: 9,
         },
         connection,
         manifest: { update: () => {} },
         buildSQL: "SELECT 1 AS v, DATE '2024-06-30' AS d",
         runOptions: {},
         upstreamReuse: {},
         incrementalRefresh: { context, lineage },
         checkpoint,
      } as unknown as DatabaseBuildRequest);
   }

   it("records building with the range and the generation, then runs the script", async () => {
      const log: string[] = [];
      const checkpoint = loggingCheckpoint(log);
      await delta(log, checkpoint);
      expect(log[0]).toBe("phase:building");
      expect(log.slice(1).join("\n")).toContain("DELETE FROM by_day");
      expect(checkpoint.fields).toEqual([
         {
            phase: "building",
            generation: 9,
            deltaRange: {
               start: { malloyType: "date", value: "2024-06-01" },
               end: { malloyType: "date", value: "2024-07-01" },
            },
         },
      ]);
   });

   it("never runs the script when building cannot be recorded", async () => {
      const log: string[] = [];
      await expect(
         delta(log, loggingCheckpoint(log, "building")),
      ).rejects.toThrow(/refused building/);
      expect(log).toEqual([]);
   });
});

describe("RunTargets", () => {
   const managers: StorageManager[] = [];
   afterEach(async () => {
      for (const m of managers.splice(0)) await m.close();
   });

   async function store() {
      const sm = new StorageManager({
         type: "duckdb",
         duckdb: { path: ":memory:" },
      });
      managers.push(sm);
      await sm.initialize();
      const repo = sm.getRepository();
      const env = await repo.createEnvironment({ name: "e", path: "/e" });
      const run = await repo.createMaterialization(env.id, "p");
      return { repo, targets: new RunTargets(repo, run.id, env.id), run };
   }

   it("plans the run's targets, and a target it did not plan is recorded by its first phase", async () => {
      const { repo, targets, run } = await store();
      const planned = {
         sourceEntityId: "a",
         kind: "stored" as const,
         address: "a",
         generation: 2,
         physicalTableName: "t_a",
         connectionName: "warehouse",
      };
      await targets.plan([planned]);
      await targets
         .of({ ...planned, sourceEntityId: "b", physicalTableName: "t_b" })
         .phase("building", { stagingTableName: "t_b_s" });
      expect(
         (await repo.listMaterializationTargets(run.id)).map((t) => [
            t.sourceEntityId,
            t.phase,
            t.generation,
            t.statementHandles,
         ]),
      ).toEqual([
         [
            "a",
            "planned",
            2,
            { connectionName: "warehouse", publisherRun: run.id },
         ],
         [
            "b",
            "building",
            2,
            { connectionName: "warehouse", publisherRun: run.id },
         ],
      ]);
   });

   it("records a failure best-effort: a store that refuses it does not throw", async () => {
      const refusing = new RunTargets(
         {
            writeMaterializationTarget: async () => {
               throw new Error("store down");
            },
            writeMaterializationTargets: async () => {},
         },
         "run",
         "env",
      );
      const checkpoint = refusing.of({
         sourceEntityId: "a",
         kind: "stored",
         address: "a",
         physicalTableName: "t_a",
         connectionName: "warehouse",
      });
      await expect(checkpoint.failed()).resolves.toBeUndefined();
      await expect(checkpoint.phase("building")).rejects.toThrow(/store down/);
   });
});

describe("a re-send's settle record (#2808)", () => {
   it("writes the target parked, owing the scratch and the backup, then back to planned with what it owes", async () => {
      const writes: Record<string, unknown>[] = [];
      const targets = new RunTargets(
         {
            writeMaterializationTarget: async (w) => {
               writes.push(w as unknown as Record<string, unknown>);
            },
            writeMaterializationTargets: async () => {},
         },
         "run-b",
         "env",
      );
      const checkpoint = targets.of({
         sourceEntityId: "a",
         kind: "stored",
         address: "a",
         generation: 2,
         physicalTableName: "orders",
         connectionName: "wh",
      });
      await checkpoint.settling({ parked: "orders_r1", backup: "orders_o1" });
      await checkpoint.settling(undefined, ["orders_o1"]);
      expect(writes.map((w) => [w.materializationId, w.phase, w.owes])).toEqual(
         [
            ["run-b", "parked", ["orders_r1", "orders_o1"]],
            ["run-b", "planned", ["orders_o1"]],
         ],
      );
   });

   it("throws when the store does not take the record", async () => {
      const targets = new RunTargets(
         {
            writeMaterializationTarget: async () => {
               throw new Error("refused");
            },
            writeMaterializationTargets: async () => {},
         },
         "run-b",
         "env",
      );
      const checkpoint = targets.of({
         sourceEntityId: "a",
         kind: "stored",
         address: "a",
         physicalTableName: "orders",
         connectionName: "wh",
      });
      await expect(
         checkpoint.settling({ parked: "orders_r1", backup: "orders_o1" }),
      ).rejects.toThrow("refused");
   });
});

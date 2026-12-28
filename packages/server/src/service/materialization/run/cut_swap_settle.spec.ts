// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A host's re-send that finds a swap cut short at its table (already_built.ts
// over cut_swap.ts): the re-send is the one actor that settles it. It finds
// the cut's backup through the run that cut it, never adopts, leaves the
// name empty only when both renames of a failed restore fail (owing both),
// moves only a table whose stamp names the cut build, and
// is refused, retryably, whenever it cannot settle; the target reports what
// it owes.

import { describe, expect, it } from "bun:test";
import type {
   Connection as MalloyConnection,
   PersistSource,
} from "@malloydata/malloy";
import { CutSwapUnsettledError } from "../../../errors";
import type { BuildInstruction } from "../domain/types";
import { alreadyBuilt } from "./already_built";
import { finishParkedSettle, type SettleIntent } from "./cut_swap";
import { classifyBuildError } from "./build_failure_class";
import {
   backupNameOf,
   runBackupNameOf,
   scratchNameOf,
   stagingNameOf,
} from "./build_table_names";
import { RunTargets } from "./target_checkpoints";

const ADDRESS = "7e489f685eb7638f1e68b1dedb919b61";
const PHYSICAL = "orders";
/** The backup the cut run's swap moved the previous table aside to. */
const BACKUP = runBackupNameOf(PHYSICAL, "run-a");
const SHARED_BACKUP = backupNameOf(PHYSICAL, ADDRESS);
const STAGING = stagingNameOf(PHYSICAL, ADDRESS, 2);
/** Where the re-sending run parks a table. */
const SCRATCH = scratchNameOf(PHYSICAL, "run-b");
const builtBy = (generation: number, run = "run-a") =>
   `malloy-publisher:table owner=e%2Fp build=${ADDRESS.slice(0, 12)}:${generation}@${run}`;

/**
 * A warehouse of named tables, each with its stamp (`stamps`, as the run
 * that wrote it left it), its statements failing as `fails` picks.
 */
function warehouse(
   dialectName: string,
   tables: Record<string, string>,
   stamps: Record<string, string> = {},
   fails: (sql: string) => boolean = () => false,
) {
   const statements: string[] = [];
   const unquote = (n: string) => n.replace(/"/g, "");
   const notFound = (n: string) =>
      new Error(`Object '${n}' does not exist or not authorized.`);
   const connection = {
      dialectName,
      runSQL: async (sql: string) => {
         statements.push(sql);
         if (fails(sql)) throw new Error(`refused: ${sql}`);
         if (sql.includes("INFORMATION_SCHEMA.TABLES")) {
            const named = Object.keys(tables).find((t) =>
               sql.includes(`'${t}'`),
            );
            return named === undefined
               ? { rows: [] }
               : {
                    rows: [
                       { kind: "BASE TABLE", comment: stamps[named] ?? null },
                    ],
                 };
         }
         let m = /^SELECT 1 FROM (\S+) WHERE 1 = 0$/.exec(sql);
         if (m) {
            if (!(unquote(m[1]) in tables)) throw notFound(m[1]);
            return { rows: [] };
         }
         m = /^DROP TABLE IF EXISTS (\S+)$/.exec(sql);
         if (m) {
            delete tables[unquote(m[1])];
            return { rows: [] };
         }
         m = /^ALTER TABLE (\S+) RENAME TO (\S+)$/.exec(sql);
         if (m) {
            const [from, to] = [unquote(m[1]), unquote(m[2])];
            if (!(from in tables)) throw notFound(m[1]);
            if (to in tables) throw new Error(`Object '${to}' already exists.`);
            tables[to] = tables[from];
            delete tables[from];
            return { rows: [] };
         }
         return { rows: [] };
      },
   } as unknown as MalloyConnection;
   return { connection, statements, tables };
}

async function resend(
   connection: MalloyConnection,
   committed:
      | boolean
      | "unknown"
      | ((generation: number, run?: string) => boolean),
   options: {
      generation?: number;
      targets?: RunTargets;
      settleIntent?: SettleIntent;
   } = {},
) {
   const owed: string[][] = [];
   let error: unknown;
   let answer: unknown;
   try {
      answer = await alreadyBuilt({
         instruction: {
            sourceEntityId: ADDRESS,
            physicalTableName: PHYSICAL,
            materializedTableId: "mt",
            generation: options.generation ?? 2,
            realization: "COPY",
         } as BuildInstruction,
         address: ADDRESS,
         persistSource: {
            name: "orders",
            connectionName: "wh",
            dialectName: connection.dialectName,
         } as unknown as PersistSource,
         connection,
         incremental: false,
         hostInstructed: true,
         runId: "run-b",
         committed: async (build) =>
            typeof committed === "function"
               ? committed(build.generation, build.run)
               : committed,
         ...(options.targets ? { targets: options.targets } : {}),
         ...(options.settleIntent
            ? { settleIntent: options.settleIntent }
            : {}),
         owe: async (names) => {
            owed.push(names);
         },
      });
   } catch (err) {
      error = err;
   }
   return { owed, error, answer };
}

/** Run A's swap of generation 2, cut after its second rename. */
const cutAfterRenameIn = (
   fails?: (sql: string) => boolean,
   servedStamp = builtBy(2),
) =>
   warehouse(
      "snowflake",
      { [PHYSICAL]: "cut g2", [BACKUP]: "g1" },
      { [PHYSICAL]: servedStamp },
      fails,
   );

describe("a re-send beside a swap cut short at its table", () => {
   it("drops the backup, and builds, when the table at the name is the committed cut build", async () => {
      const w = cutAfterRenameIn();
      const { error, answer, owed } = await resend(w.connection, true);
      expect([error, answer, owed]).toEqual([undefined, undefined, []]);
      expect(w.tables).toEqual({ [PHYSICAL]: "cut g2" });
      expect(w.statements.some((s) => s.includes("RENAME"))).toBe(false);
   });

   it("asks whether the cut run's own attempt committed, naming that run", async () => {
      const w = cutAfterRenameIn();
      const asked: (string | undefined)[] = [];
      await resend(w.connection, (_g, run) => {
         asked.push(run);
         return true;
      });
      expect(asked).toEqual(["run-a"]);
   });

   it("puts the backup back over an uncommitted cut build, parking it under its own scratch name, and builds", async () => {
      const w = cutAfterRenameIn();
      const { error, answer, owed } = await resend(w.connection, false);
      expect([error, answer, owed]).toEqual([undefined, undefined, []]);
      expect(w.tables).toEqual({ [PHYSICAL]: "g1" });
      expect(w.statements).toContain(
         `ALTER TABLE "${PHYSICAL}" RENAME TO "${SCRATCH}"`,
      );
   });

   it("is refused, retryably and owing the backup, when whether it is committed cannot be read", async () => {
      const w = cutAfterRenameIn();
      const { error, owed } = await resend(w.connection, "unknown");
      expect(error).toBeInstanceOf(CutSwapUnsettledError);
      expect(classifyBuildError(error)).toBe(true);
      expect(owed).toEqual([[BACKUP]]);
      expect(w.tables).toEqual({ [PHYSICAL]: "cut g2", [BACKUP]: "g1" });
   });

   it("is refused, never built, when the restore fails and the cut build is put back", async () => {
      const w = cutAfterRenameIn((sql) =>
         sql.startsWith(`ALTER TABLE "${BACKUP}"`),
      );
      const { error, owed } = await resend(w.connection, false);
      expect(error).toBeInstanceOf(CutSwapUnsettledError);
      expect(owed).toEqual([[BACKUP]]);
      expect(w.tables).toEqual({ [PHYSICAL]: "cut g2", [BACKUP]: "g1" });
   });

   it("is refused, owing both, when neither the backup nor the parked build goes back", async () => {
      const w = cutAfterRenameIn(
         (sql) =>
            sql.startsWith(`ALTER TABLE "${BACKUP}"`) ||
            sql.startsWith(`ALTER TABLE "${SCRATCH}"`),
      );
      const { error, owed } = await resend(w.connection, false);
      expect(error).toBeInstanceOf(CutSwapUnsettledError);
      expect(owed).toEqual([[SCRATCH, BACKUP]]);
   });

   it("never moves a table at the name that is not a build of this source", async () => {
      const w = cutAfterRenameIn(
         undefined,
         builtBy(2).replace(ADDRESS.slice(0, 12), "0123456789ab"),
      );
      const { error } = await resend(w.connection, false);
      // The table there names run-a, whose backup is found, but another
      // address: no build of this source.
      expect(error).toBeInstanceOf(CutSwapUnsettledError);
      expect(w.tables).toEqual({ [PHYSICAL]: "cut g2", [BACKUP]: "g1" });
   });

   it("fills an empty name from the backup the generation's staging table names, then builds", async () => {
      const w = warehouse(
         "snowflake",
         { [BACKUP]: "g1", [STAGING]: "cut g2" },
         { [STAGING]: builtBy(2) },
      );
      const { error, answer, owed } = await resend(w.connection, false);
      expect([error, answer, owed]).toEqual([undefined, undefined, []]);
      expect(w.tables).toEqual({ [PHYSICAL]: "g1", [STAGING]: "cut g2" });
   });

   it("reports a table under the shared pre-run backup name beside a served table, and leaves it", async () => {
      const w = warehouse(
         "snowflake",
         { [PHYSICAL]: "g1", [SHARED_BACKUP]: "older" },
         { [PHYSICAL]: builtBy(1) },
      );
      const { error, owed } = await resend(w.connection, false);
      expect(error).toBeUndefined();
      expect(owed).toEqual([[SHARED_BACKUP]]);
      expect(w.tables).toEqual({ [PHYSICAL]: "g1", [SHARED_BACKUP]: "older" });
   });

   it("reads nothing where the swap is one transaction, which leaves no backup", async () => {
      const w = warehouse("postgres", { [PHYSICAL]: "g1" });
      await resend(w.connection, false);
      expect(
         w.statements.filter(
            (s) => s.includes(BACKUP) || s.includes(SHARED_BACKUP),
         ),
      ).toEqual([]);
   });
});

/** A run store whose earlier target, of run-a, owes run-a's backup. */
function owingTargets(writes: unknown[]): RunTargets {
   return new RunTargets(
      {
         writeMaterializationTarget: async (w) => {
            writes.push(w);
         },
         writeMaterializationTargets: async () => {},
         listOwingMaterializationTargets: async () => [
            {
               materializationId: "run-a",
               sourceEntityId: ADDRESS,
               environmentId: "env",
               kind: "stored",
               address: ADDRESS,
               generation: 2,
               physicalTableName: PHYSICAL,
               stagingTableName: STAGING,
               phase: "failed",
               statementHandles: null,
               entry: null,
               deltaRange: null,
               owes: [BACKUP],
               updatedAt: new Date(0),
               startedAt: null,
            },
         ],
      },
      "run-b",
      "env",
   );
}

describe("a re-send at a newer generation than a cut left at its table", () => {
   it("puts the backup back over the cut build of the older generation when it is not committed, and builds", async () => {
      const w = cutAfterRenameIn();
      const { error, answer, owed } = await resend(w.connection, false, {
         generation: 3,
      });
      expect([error, answer, owed]).toEqual([undefined, undefined, []]);
      expect(w.tables).toEqual({ [PHYSICAL]: "g1" });
   });

   it("drops the backup beside the older generation's cut build once that build is committed", async () => {
      const w = cutAfterRenameIn();
      const { error, owed } = await resend(w.connection, (g) => g === 2, {
         generation: 3,
      });
      expect([error, owed]).toEqual([undefined, []]);
      expect(w.tables).toEqual({ [PHYSICAL]: "cut g2" });
   });

   it("fills an empty name from the backup the older generation's staging table names", async () => {
      const w = warehouse(
         "snowflake",
         { [BACKUP]: "g1", [STAGING]: "cut g2" },
         { [STAGING]: builtBy(2) },
      );
      const { error } = await resend(w.connection, false, { generation: 3 });
      expect(error).toBeUndefined();
      expect(w.tables).toEqual({ [PHYSICAL]: "g1", [STAGING]: "cut g2" });
   });

   it("drops a backup an earlier target owes once a later build at the name is committed, and strikes it from what that target owes", async () => {
      const writes: unknown[] = [];
      const w = warehouse(
         "snowflake",
         { [PHYSICAL]: "g3", [BACKUP]: "g1" },
         { [PHYSICAL]: builtBy(3, "run-c") },
      );
      const { error, owed } = await resend(w.connection, (g) => g === 3, {
         generation: 4,
         targets: owingTargets(writes),
      });
      expect([error, owed]).toEqual([undefined, []]);
      expect(w.tables).toEqual({ [PHYSICAL]: "g3" });
      expect(writes).toEqual([
         expect.objectContaining({ materializationId: "run-a", owes: [] }),
      ]);
   });

   it("is refused, owing it, while the build at the name beside an owed backup is not committed", async () => {
      const writes: unknown[] = [];
      const w = warehouse(
         "snowflake",
         { [PHYSICAL]: "g3", [BACKUP]: "g1" },
         { [PHYSICAL]: builtBy(3, "run-c") },
      );
      const { error, owed } = await resend(w.connection, false, {
         generation: 4,
         targets: owingTargets(writes),
      });
      expect(error).toBeInstanceOf(CutSwapUnsettledError);
      expect(owed).toEqual([[BACKUP]]);
      expect(w.tables).toEqual({ [PHYSICAL]: "g3", [BACKUP]: "g1" });
   });
});

describe("a scratch copy an earlier re-send owes", () => {
   it("is dropped by a later run, and struck from that run's target", async () => {
      const owedScratch = scratchNameOf(PHYSICAL, "run-old");
      const writes: unknown[] = [];
      const targets = new RunTargets(
         {
            writeMaterializationTarget: async (w) => {
               writes.push(w);
            },
            writeMaterializationTargets: async () => {},
            listOwingMaterializationTargets: async () => [
               {
                  materializationId: "run-old",
                  sourceEntityId: ADDRESS,
                  environmentId: "env",
                  kind: "stored",
                  address: ADDRESS,
                  generation: 2,
                  physicalTableName: PHYSICAL,
                  stagingTableName: null,
                  phase: "swapped",
                  statementHandles: null,
                  entry: null,
                  deltaRange: null,
                  owes: [owedScratch, "someone_else"],
                  updatedAt: new Date(0),
                  startedAt: null,
               },
            ],
         },
         "run-new",
         "env",
      );
      const dropped: string[] = [];
      await targets.settleOwedScratches(PHYSICAL, async (name) => {
         dropped.push(name);
      });
      expect(dropped).toEqual([owedScratch]);
      expect(writes).toEqual([
         expect.objectContaining({
            materializationId: "run-old",
            phase: "swapped",
            owes: ["someone_else"],
         }),
      ]);
   });
});

describe("a settle's two renames, recorded before the first (#2808)", () => {
   /** An intent that logs into the warehouse's statement list, in order. */
   const loggedIntent = (
      statements: string[],
      refuse = false,
   ): SettleIntent => ({
      record: async ({ parked, backup }) => {
         if (refuse) throw new Error("the store refused it");
         statements.push(`record ${parked} ${backup}`);
      },
      clear: async (owes) => {
         statements.push(`clear ${owes.join(",")}`);
      },
   });

   it("records the park and the backup before the first rename, and clears it once the parked build is dropped", async () => {
      const w = cutAfterRenameIn();
      const { error } = await resend(w.connection, false, {
         settleIntent: loggedIntent(w.statements),
      });
      expect(error).toBeUndefined();
      const order = w.statements.filter((s) =>
         /^(record|clear|ALTER|DROP)/.test(s),
      );
      expect(order).toEqual([
         `record ${SCRATCH} ${BACKUP}`,
         `ALTER TABLE "${PHYSICAL}" RENAME TO "${SCRATCH}"`,
         `ALTER TABLE "${BACKUP}" RENAME TO "${PHYSICAL}"`,
         `DROP TABLE IF EXISTS "${SCRATCH}"`,
         "clear ",
      ]);
   });

   it("moves nothing, refused, when the store does not take the record", async () => {
      const w = cutAfterRenameIn();
      const { error, owed } = await resend(w.connection, false, {
         settleIntent: loggedIntent(w.statements, true),
      });
      expect(error).toBeInstanceOf(CutSwapUnsettledError);
      expect(owed).toEqual([[BACKUP]]);
      expect(w.tables).toEqual({ [PHYSICAL]: "cut g2", [BACKUP]: "g1" });
      expect(w.statements.some((s) => s.includes("RENAME"))).toBe(false);
   });

   it("clears the record once a failed restore puts the parked build back", async () => {
      const w = cutAfterRenameIn((sql) =>
         sql.startsWith(`ALTER TABLE "${BACKUP}"`),
      );
      await resend(w.connection, false, {
         settleIntent: loggedIntent(w.statements),
      });
      expect(w.statements.at(-1)).toBe(`clear ${BACKUP}`);
   });

   it("clears the record when the first rename errors and the name still holds its table", async () => {
      const w = cutAfterRenameIn((sql) =>
         sql.startsWith(`ALTER TABLE "${PHYSICAL}"`),
      );
      const { owed } = await resend(w.connection, false, {
         settleIntent: loggedIntent(w.statements),
      });
      expect(w.statements.at(-1)).toBe(`clear ${BACKUP}`);
      expect(owed).toEqual([[BACKUP]]);
      expect(w.tables).toEqual({ [PHYSICAL]: "cut g2", [BACKUP]: "g1" });
   });

   it("keeps the record when the first rename errors but took effect (a DDL that timed out)", async () => {
      const w = cutAfterRenameIn();
      const runSQL = w.connection.runSQL.bind(w.connection);
      (w.connection as unknown as { runSQL: unknown }).runSQL = async (
         sql: string,
      ) => {
         const result = await runSQL(sql);
         if (sql === `ALTER TABLE "${PHYSICAL}" RENAME TO "${SCRATCH}"`) {
            throw new Error("timed out");
         }
         return result;
      };
      const { owed } = await resend(w.connection, false, {
         settleIntent: loggedIntent(w.statements),
      });
      expect(w.statements.some((s) => s.startsWith("clear"))).toBe(false);
      expect(owed).toEqual([[SCRATCH, BACKUP]]);
   });

   it("leaves the record when neither rename can be put right, for a boot to finish", async () => {
      const w = cutAfterRenameIn(
         (sql) =>
            sql.startsWith(`ALTER TABLE "${BACKUP}"`) ||
            sql.startsWith(`ALTER TABLE "${SCRATCH}"`),
      );
      await resend(w.connection, false, {
         settleIntent: loggedIntent(w.statements),
      });
      expect(w.statements.some((s) => s.startsWith("clear"))).toBe(false);
   });
});

describe("finishing a settle a crash stopped between its renames", () => {
   const finish = (
      tables: Record<string, string>,
      backup: string | undefined = BACKUP,
      fails?: (sql: string) => boolean,
   ) => {
      const w = warehouse("snowflake", tables, {}, fails);
      return finishParkedSettle({
         connection: w.connection,
         physicalTableName: PHYSICAL,
         parked: SCRATCH,
         backup,
      }).then((r) => ({ ...r, tables: w.tables, statements: w.statements }));
   };

   it("puts the backup back under the empty name, then drops the parked build", async () => {
      const r = await finish({ [SCRATCH]: "cut g2", [BACKUP]: "g1" });
      expect(r).toMatchObject({ done: true, restored: true, owes: [] });
      expect(r.tables).toEqual({ [PHYSICAL]: "g1" });
   });

   it("is idempotent: run again over what it left, it changes nothing", async () => {
      const r = await finish({ [PHYSICAL]: "g1" });
      expect(r).toMatchObject({ done: true, restored: false, owes: [] });
      expect(r.tables).toEqual({ [PHYSICAL]: "g1" });
      expect(r.statements.some((s) => /RENAME|DROP/.test(s))).toBe(false);
   });

   it("drops the parked build once the backup is back under the name", async () => {
      const r = await finish({ [PHYSICAL]: "g1", [SCRATCH]: "cut g2" });
      expect(r).toMatchObject({ done: true, restored: false, owes: [] });
      expect(r.tables).toEqual({ [PHYSICAL]: "g1" });
   });

   it("leaves an empty name whose backup another actor took, both owed, for a later load: never the uncommitted parked build over that actor's swap", async () => {
      const r = await finish({ [SCRATCH]: "cut g2" });
      expect(r).toMatchObject({
         done: false,
         restored: false,
         owes: [SCRATCH, BACKUP],
      });
      expect(r.tables).toEqual({ [SCRATCH]: "cut g2" });
   });

   it("never puts the parked build back on a record that names no backup: left owed for a later load", async () => {
      const w = warehouse("snowflake", { [SCRATCH]: "cut g2" });
      const r = await finishParkedSettle({
         connection: w.connection,
         physicalTableName: PHYSICAL,
         parked: SCRATCH,
         backup: undefined,
      });
      expect(r).toMatchObject({
         done: false,
         restored: false,
         owes: [SCRATCH],
      });
      expect(w.tables).toEqual({ [SCRATCH]: "cut g2" });
   });

   it("changes nothing when the park never happened, and owes the backup still beside the name", async () => {
      const r = await finish({ [PHYSICAL]: "cut g2", [BACKUP]: "g1" });
      expect(r).toMatchObject({ done: true, restored: false, owes: [BACKUP] });
      expect(r.tables).toEqual({ [PHYSICAL]: "cut g2", [BACKUP]: "g1" });
   });

   it("leaves both, owed, when something else has filled the name beside the backup", async () => {
      const r = await finish({
         [PHYSICAL]: "other",
         [SCRATCH]: "cut g2",
         [BACKUP]: "g1",
      });
      expect(r).toMatchObject({ done: true, owes: [SCRATCH, BACKUP] });
      expect(Object.keys(r.tables).sort()).toEqual(
         [PHYSICAL, SCRATCH, BACKUP].sort(),
      );
   });

   it("is not done, owing both, when the rename back fails", async () => {
      const r = await finish(
         { [SCRATCH]: "cut g2", [BACKUP]: "g1" },
         BACKUP,
         (sql) => sql.startsWith("ALTER TABLE"),
      );
      expect(r).toMatchObject({
         done: false,
         restored: false,
         owes: [SCRATCH, BACKUP],
      });
   });
});

describe("a settle recorded as under way", () => {
   it("is not dropped as an owed scratch copy by another run's re-send", async () => {
      const targets = new RunTargets(
         {
            writeMaterializationTarget: async () => {},
            writeMaterializationTargets: async () => {},
            listOwingMaterializationTargets: async () => [
               {
                  materializationId: "run-b",
                  sourceEntityId: ADDRESS,
                  environmentId: "env",
                  kind: "stored",
                  address: ADDRESS,
                  generation: 2,
                  physicalTableName: PHYSICAL,
                  stagingTableName: null,
                  phase: "parked",
                  statementHandles: null,
                  entry: null,
                  deltaRange: null,
                  owes: [SCRATCH, BACKUP],
                  updatedAt: new Date(0),
                  startedAt: null,
               },
            ],
         },
         "run-c",
         "env",
      );
      const dropped: string[] = [];
      await targets.settleOwedScratches(PHYSICAL, async (name) => {
         dropped.push(name);
      });
      expect(dropped).toEqual([]);
   });

   it("keeps both names when another run's re-send strikes the backup it settled", async () => {
      const written: unknown[] = [];
      const targets = new RunTargets(
         {
            writeMaterializationTarget: async (t: unknown) => {
               written.push(t);
            },
            writeMaterializationTargets: async () => {},
            listOwingMaterializationTargets: async () => [
               {
                  materializationId: "run-b",
                  sourceEntityId: ADDRESS,
                  environmentId: "env",
                  kind: "stored",
                  address: ADDRESS,
                  generation: 2,
                  physicalTableName: PHYSICAL,
                  stagingTableName: null,
                  phase: "parked",
                  statementHandles: null,
                  entry: null,
                  deltaRange: null,
                  owes: [SCRATCH, BACKUP],
                  updatedAt: new Date(0),
                  startedAt: null,
               },
            ],
         },
         "run-c",
         "env",
      );
      await targets.strikeOwed(PHYSICAL, [BACKUP]);
      expect(written).toEqual([]);
   });
});

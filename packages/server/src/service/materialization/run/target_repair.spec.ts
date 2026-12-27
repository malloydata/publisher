// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What an interrupted run left in its warehouse, repaired from its targets
// before anything of it is reclaimed. A host-instructed run's tables are its
// host's: the repair only records what it finds. A standalone run's swap cut
// short is settled (cut_swap.ts), never rolled forward; a statement still
// running is cancelled before its staging table is dropped, and an
// unconfirmed cancel keeps the staging name owed.

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { logger } from "../../../logger";
import type {
   Materialization,
   MaterializationTarget,
   MaterializationTargetWrite,
} from "../../../storage/DatabaseInterface";
import {
   backupNameOf,
   runBackupNameOf,
   scratchNameOf,
} from "./build_table_names";
import { cancelOrphanedStatements } from "./orphan_statements";
import { repairInterruptedRun } from "./target_repair";

const ADDRESS = "7e489f685eb7638f1e68b1dedb919b61";
const PHYSICAL = "orders";
const STAGING = "orders_7e489f68g002";
/** The run's own backup name, its swap's. */
const BACKUP = runBackupNameOf(PHYSICAL, "run-1");
/** The backup name every swap shared before backups were named for their run. */
const SHARED_BACKUP = backupNameOf(PHYSICAL, ADDRESS);
const PARKED = scratchNameOf(PHYSICAL, "run-1");
/** The stamp this run's build wrote on its staging table. */
const OWN_STAGING = `malloy-publisher:table owner=e%2Fp build=${ADDRESS.slice(0, 12)}:2@run-1`;

/** A warehouse of named tables, each holding a label, as database_swap.spec's. */
function fakeWarehouse(
   dialectName: string,
   tables: Record<string, string>,
   answer: (sql: string) => Record<string, unknown>[] | undefined = () =>
      undefined,
   stagingStamps: Record<string, string> = { [STAGING]: OWN_STAGING },
) {
   const statements: string[] = [];
   const unquote = (name: string) => name.replace(/["`]/g, "");
   const notFound = (name: string) =>
      new Error(`Object '${name}' does not exist or not authorized.`);
   const connection = {
      dialectName,
      runSQL: async (sql: string) => {
         statements.push(sql);
         const answered = answer(sql);
         if (answered) return { rows: answered };
         // The staging table's stamp, as this run's build wrote it, unless
         // a case planted another (`stagingStamps`).
         if (/INFORMATION_SCHEMA\.TABLES|to_regclass/.test(sql)) {
            const named = Object.keys(tables).find(
               (t) => sql.includes(`${t}'`) || sql.includes(`${t}"'`),
            );
            if (named === undefined) return { rows: [] };
            const comment = stagingStamps[named];
            return {
               rows:
                  comment === undefined
                     ? [{ kind: "BASE TABLE", comment: null }]
                     : [{ kind: "BASE TABLE", comment }],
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
            tables[to] = tables[from];
            delete tables[from];
            return { rows: [] };
         }
         return { rows: [] };
      },
   } as unknown as MalloyConnection;
   return { connection, statements, tables };
}

function target(
   phase: MaterializationTarget["phase"],
   handles: Record<string, unknown> = {},
): MaterializationTarget {
   return {
      materializationId: "run-1",
      sourceEntityId: ADDRESS,
      environmentId: "env",
      kind: "stored",
      address: ADDRESS,
      generation: 2,
      physicalTableName: PHYSICAL,
      stagingTableName: STAGING,
      phase,
      statementHandles: {
         connectionName: "wh",
         publisherRun: "run-1",
         ...handles,
      },
      entry: null,
      deltaRange: null,
      owes: null,
      updatedAt: new Date(0),
      startedAt: null,
   };
}

async function repair(
   t: MaterializationTarget,
   connection: MalloyConnection | undefined,
   options: {
      committed?: boolean | "unknown";
      inFlight?: string[];
      hostInstructed?: boolean;
      createdAt?: Date;
      startedAt?: Date | null;
   } = {},
) {
   const writes: MaterializationTargetWrite[] = [];
   let namesSettled = 0;
   const outcome = await repairInterruptedRun({
      run: {
         id: "run-1",
         metadata: options.hostInstructed ? { mode: "orchestrated" } : {},
         mode: options.hostInstructed ? "orchestrated" : null,
         createdAt: options.createdAt,
         startedAt: options.startedAt ?? null,
      } as unknown as Materialization,
      store: {
         listMaterializationTargets: async () => [t],
         writeMaterializationTarget: async (w) => {
            writes.push(w);
         },
      },
      connectionFor: async () => connection,
      ...(options.committed !== undefined
         ? { committed: async () => options.committed! }
         : {}),
      ...(options.inFlight ? { inFlight: new Set(options.inFlight) } : {}),
      sleep: async () => {},
      onSettledName: () => {
         namesSettled += 1;
      },
   });
   return { outcome, writes, namesSettled };
}

/** The stamp a build of `generation` by `run` carries, renamed in from its staging table. */
const builtBy = (generation: number, run = "run-1") =>
   `malloy-publisher:table owner=e%2Fp build=${ADDRESS.slice(0, 12)}:${generation}@${run}`;

/** The cut swap's tables: the run's build at the name, the previous one at its backup. */
function cutAfterRenameIn(
   dialect = "snowflake",
   answer?: (sql: string) => Record<string, unknown>[] | undefined,
   servedStamp = builtBy(2),
) {
   return fakeWarehouse(
      dialect,
      { [PHYSICAL]: "new", [BACKUP]: "previous" },
      answer,
      { [PHYSICAL]: servedStamp },
   );
}

describe("a standalone run's swap cut short where the swap is two renames", () => {
   it("puts the previous table back under the empty name, and drops the staging table", async () => {
      const w = fakeWarehouse("snowflake", {
         [BACKUP]: "previous",
         [STAGING]: "new",
      });
      const { outcome, writes, namesSettled } = await repair(
         target("swapping"),
         w.connection,
      );
      expect(outcome).toBe("settled");
      expect(w.tables).toEqual({ [PHYSICAL]: "previous" });
      expect(writes.map((x) => [x.phase, x.owes])).toEqual([["failed", []]]);
      // The name changed under what the package's load bound: rebound.
      expect(namesSettled).toBe(1);
   });

   it("says no served name changed when it only drops the run's staging table", async () => {
      const w = fakeWarehouse("snowflake", {
         [PHYSICAL]: "previous",
         [STAGING]: "new",
      });
      const { outcome, namesSettled } = await repair(
         target("built"),
         w.connection,
      );
      expect(outcome).toBe("settled");
      expect(namesSettled).toBe(0);
   });

   it("puts the previous table back over the run's own build when no committed manifest names it: never rolled forward", async () => {
      const w = cutAfterRenameIn();
      const { outcome } = await repair(target("swapping"), w.connection, {
         committed: false,
      });
      expect(outcome).toBe("settled");
      expect(w.tables).toEqual({ [PHYSICAL]: "previous" });
      expect(w.statements).toContain(
         `ALTER TABLE "${PHYSICAL}" RENAME TO "${PARKED}"`,
      );
   });

   it("keeps the run's build, dropping its backup, when a committed manifest names it", async () => {
      const w = cutAfterRenameIn();
      const { outcome } = await repair(target("swapping"), w.connection, {
         committed: true,
      });
      expect(outcome).toBe("settled");
      expect(w.tables).toEqual({ [PHYSICAL]: "new" });
   });

   it("touches nothing, and stays owed, when whether its build is committed cannot be read", async () => {
      const w = cutAfterRenameIn();
      const { outcome, writes } = await repair(
         target("swapping"),
         w.connection,
         { committed: "unknown" },
      );
      expect(outcome).toBe("owed");
      expect(writes.map((x) => [x.phase, x.owes])).toEqual([
         ["swapping", [BACKUP]],
      ]);
      expect(w.tables).toEqual({ [PHYSICAL]: "new", [BACKUP]: "previous" });
   });

   it("never moves a table at the name that is neither the run's own build nor a committed build of this source", async () => {
      for (const stamp of [
         builtBy(2, "run-other"),
         builtBy(2).replace(ADDRESS.slice(0, 12), "0123456789ab"),
      ]) {
         const w = cutAfterRenameIn("snowflake", undefined, stamp);
         const { outcome } = await repair(target("swapping"), w.connection, {
            committed: false,
         });
         expect(outcome).toBe("owed");
         expect(w.tables).toEqual({ [PHYSICAL]: "new", [BACKUP]: "previous" });
      }
   });

   it("leaves a table a live run of the package is writing to that run", async () => {
      const w = fakeWarehouse("snowflake", {
         [BACKUP]: "previous",
         [STAGING]: "new",
      });
      const { outcome } = await repair(target("swapping"), w.connection, {
         inFlight: [PHYSICAL],
      });
      expect(outcome).toBe("owed");
      expect(w.statements).toEqual([]);
   });

   it("never leaves the name empty: a restore that fails puts the run's build back, and stays owed", async () => {
      const w = cutAfterRenameIn("snowflake", (sql) => {
         if (sql.startsWith(`ALTER TABLE "${BACKUP}"`)) {
            throw new Error("permission denied");
         }
         return undefined;
      });
      const { outcome, writes } = await repair(
         target("swapping"),
         w.connection,
         { committed: false },
      );
      expect(outcome).toBe("owed");
      // The park recorded, then cleared once the build is back; still owed.
      expect(writes.map((x) => [x.phase, x.owes])).toEqual([
         ["parked", [PARKED, BACKUP]],
         ["swapping", [BACKUP]],
         ["swapping", [BACKUP]],
      ]);
      expect(w.tables).toEqual({ [PHYSICAL]: "new", [BACKUP]: "previous" });
   });

   it("leaves a served table that was never moved, and reports a table under the shared pre-run backup name without touching it", async () => {
      const w = fakeWarehouse("snowflake", {
         [PHYSICAL]: "previous",
         [SHARED_BACKUP]: "older",
         [STAGING]: "new",
      });
      const { outcome, writes } = await repair(
         target("swapping"),
         w.connection,
      );
      expect(outcome).toBe("settled");
      expect(writes.map((x) => x.owes)).toEqual([[SHARED_BACKUP]]);
      expect(w.tables).toEqual({
         [PHYSICAL]: "previous",
         [SHARED_BACKUP]: "older",
      });
   });

   it("finds no backup where the swap is one transaction, and renames nothing", async () => {
      const w = fakeWarehouse("postgres", {
         [PHYSICAL]: "previous",
         [STAGING]: "new",
      });
      await repair(target("swapping"), w.connection);
      expect(w.tables).toEqual({ [PHYSICAL]: "previous" });
      expect(w.statements.some((s) => s.includes("RENAME"))).toBe(false);
   });
});

describe("a host-instructed run's repair: its tables are its host's", () => {
   it("changes no table, and records what the run left as owed for the host's re-send", async () => {
      const w = fakeWarehouse("snowflake", {
         [BACKUP]: "previous",
         [STAGING]: "new",
         [SHARED_BACKUP]: "older",
      });
      const { outcome, writes } = await repair(
         target("swapping"),
         w.connection,
         { hostInstructed: true, committed: false },
      );
      expect(outcome).toBe("settled");
      expect(writes.map((x) => [x.phase, x.owes])).toEqual([
         ["failed", [STAGING, BACKUP, SHARED_BACKUP]],
      ]);
      expect(w.tables).toEqual({
         [BACKUP]: "previous",
         [STAGING]: "new",
         [SHARED_BACKUP]: "older",
      });
      expect(w.statements.filter((sql) => /^(ALTER|DROP)/.test(sql))).toEqual(
         [],
      );
   });

   it("still cancels the run's own statements, and changes no table", async () => {
      let running = 1;
      const w = fakeWarehouse("postgres", { [STAGING]: "partial" }, (sql) => {
         if (sql.includes("pg_cancel_backend")) {
            running = 0;
            return [{ cancelled: true }];
         }
         if (sql.includes("FROM pg_stat_activity")) {
            return running ? [{ pid: 77, backend_start: "t0" }] : [];
         }
         return undefined;
      });
      const { outcome, writes } = await repair(
         target("building", {
            backend: { pid: 77, backendStart: "t0" },
         }),
         w.connection,
         { hostInstructed: true },
      );
      expect(outcome).toBe("settled");
      expect(
         w.statements.some((sql) => sql.includes("pg_cancel_backend")),
      ).toBe(true);
      expect(writes.map((x) => x.owes)).toEqual([[STAGING]]);
      expect(w.tables).toEqual({ [STAGING]: "partial" });
   });
});

describe("a staging name another runner may be building under", () => {
   it("leaves a staging table another run's build stamped, stays owed, and reports it owed", async () => {
      const w = fakeWarehouse(
         "postgres",
         { [PHYSICAL]: "previous", [STAGING]: "theirs" },
         undefined,
         {
            [STAGING]: `malloy-publisher:table owner=e%2Fp build=${ADDRESS.slice(0, 12)}:2@run-other`,
         },
      );
      const { outcome, writes } = await repair(target("built"), w.connection);
      expect(outcome).toBe("owed");
      // Reported owed on its target, its phase kept.
      expect(writes.map((w) => [w.phase, w.owes])).toEqual([
         ["built", [STAGING]],
      ]);
      expect(w.tables).toEqual({ [PHYSICAL]: "previous", [STAGING]: "theirs" });
   });

   it("leaves a staging table no stamp proves is this run's", async () => {
      const w = fakeWarehouse(
         "postgres",
         { [STAGING]: "someone's" },
         undefined,
         {},
      );
      expect((await repair(target("built"), w.connection)).outcome).toBe(
         "owed",
      );
      expect(w.tables).toEqual({ [STAGING]: "someone's" });
   });

   it("parks the run's table under a scratch name of its own, never the staging name, and drops it once the backup is back", async () => {
      const w = cutAfterRenameIn();
      await repair(target("swapping"), w.connection, { committed: false });
      const scratch = scratchNameOf(PHYSICAL, "run-1");
      expect(w.statements).toContain(
         `ALTER TABLE "${PHYSICAL}" RENAME TO "${scratch}"`,
      );
      expect(
         w.statements.some((sql) => sql.includes(`RENAME TO "${STAGING}"`)),
      ).toBe(false);
      expect(w.tables).toEqual({ [PHYSICAL]: "previous" });
   });

   it("drops a table an earlier attempt of its own repair parked and could not put back", async () => {
      const scratch = scratchNameOf(PHYSICAL, "run-1");
      const w = fakeWarehouse("postgres", {
         [PHYSICAL]: "theirs",
         [scratch]: "ours",
      });
      expect((await repair(target("swapping"), w.connection)).outcome).toBe(
         "settled",
      );
      expect(w.tables).toEqual({ [PHYSICAL]: "theirs" });
   });
});

describe("a build whose statement may still run", () => {
   it("cancels it before dropping its staging table, once nothing is left running", async () => {
      let running = 1;
      const w = fakeWarehouse("postgres", { [STAGING]: "partial" }, (sql) => {
         if (sql.includes("pg_cancel_backend")) {
            running = 0;
            return [{ cancelled: true }];
         }
         if (sql.includes("FROM pg_stat_activity")) {
            return running ? [{ pid: 77, backend_start: "t0" }] : [];
         }
         return undefined;
      });
      const { outcome } = await repair(
         target("building", { backend: { pid: 77, backendStart: "t0" } }),
         w.connection,
      );
      expect(outcome).toBe("settled");
      const cancel = w.statements.findIndex((s) =>
         s.includes("pg_cancel_backend"),
      );
      const drop = w.statements.findIndex((s) => s.startsWith("DROP TABLE"));
      expect(cancel).toBeGreaterThanOrEqual(0);
      expect(cancel).toBeLessThan(drop);
      expect(w.tables).toEqual({});
   });

   it("keeps the staging name owed when the cancel cannot be confirmed", async () => {
      const w = fakeWarehouse("postgres", { [STAGING]: "partial" }, (sql) =>
         sql.includes("FROM pg_stat_activity")
            ? [{ pid: 77, backend_start: "t0" }]
            : undefined,
      );
      const { outcome, writes } = await repair(
         target("building"),
         w.connection,
      );
      expect(outcome).toBe("owed");
      expect(w.tables).toEqual({ [STAGING]: "partial" });
      expect(writes).toEqual([]);
   });

   it("keeps it owed on a dialect whose statements cannot be found, and when the connection cannot be reached", async () => {
      const w = fakeWarehouse("mysql", { [STAGING]: "partial" });
      expect((await repair(target("building"), w.connection)).outcome).toBe(
         "owed",
      );
      expect(w.tables).toEqual({ [STAGING]: "partial" });
      expect((await repair(target("building"), undefined)).outcome).toBe(
         "owed",
      );
   });
});

describe("the BigQuery job lookup reads only the jobs that can still run", () => {
   const DAY = 24 * 60 * 60 * 1000;
   let warn: ReturnType<typeof spyOn<typeof logger, "warn">>;
   beforeEach(() => {
      warn = spyOn(logger, "warn").mockImplementation(() => logger);
   });
   afterEach(() => {
      warn.mockRestore();
   });

   /** A BigQuery connection whose job lookup answers `rows`, or throws. */
   function bigquery(
      answer: () => Record<string, unknown>[],
      tables: Record<string, string> = {},
   ) {
      const lookups: string[] = [];
      const w = fakeWarehouse("standardsql", tables, (sql) => {
         if (!sql.includes("JOBS_BY_PROJECT")) return undefined;
         lookups.push(sql);
         return answer();
      });
      Object.assign(w.connection, { location: "US" });
      return { ...w, lookups };
   }
   /** The time a lookup's literal bound names. */
   const boundOf = (sql: string) => {
      const m = /AND creation_time >= TIMESTAMP '([^']+)'/.exec(sql);
      return m ? new Date(m[1]) : undefined;
   };
   const WINDOW =
      "WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY) ";

   for (const hostInstructed of [true, false]) {
      it(`from a day before ${hostInstructed ? "a host-instructed" : "a standalone"} run was created, and never further back than a job can run`, async () => {
         const createdAt = new Date("2026-12-24T16:02:57.684Z");
         const w = bigquery(() => []);
         const { outcome } = await repair(target("building"), w.connection, {
            hostInstructed,
            createdAt,
            startedAt: new Date("2026-12-24T16:03:00.000Z"),
         });
         expect(outcome).toBe("settled");
         expect(w.lookups).toHaveLength(1);
         // The bare column against a constant: what BigQuery prunes on.
         expect(w.lookups[0]).toContain(WINDOW);
         expect(w.lookups[0]).toContain(
            "AND creation_time >= TIMESTAMP '2026-12-23T16:02:57.684Z' ",
         );
      });
   }

   it("takes the earlier of the run's two times", async () => {
      const startedAt = new Date("2026-12-24T10:00:00.000Z");
      const w = bigquery(() => []);
      await repair(target("building"), w.connection, {
         createdAt: new Date("2026-12-24T16:00:00.000Z"),
         startedAt,
      });
      expect(boundOf(w.lookups[0])?.getTime()).toBe(startedAt.getTime() - DAY);
   });

   it("uses the fixed bound alone for a run whose time cannot be read", async () => {
      for (const createdAt of [undefined, new Date(Number.NaN)]) {
         const w = bigquery(() => []);
         await repair(target("building"), w.connection, { createdAt });
         expect(w.lookups[0]).toContain(WINDOW);
         expect(boundOf(w.lookups[0])).toBeUndefined();
      }
   });

   it("says why BigQuery refused a lookup, by its reason and never its text, and leaves the repair owed", async () => {
      for (const [errors, reason] of [
         [[{ reason: "bytesBilledLimitExceeded" }], "bytesBilledLimitExceeded"],
         [[{ reason: "accessDenied" }], "accessDenied"],
         // Not one of BigQuery's words: left out.
         [[{ reason: "Table p:d.t was not found" }], undefined],
         [undefined, undefined],
      ] as const) {
         warn.mockClear();
         const w = bigquery(
            () => {
               throw Object.assign(new Error("a message quoting SELECT 1"), {
                  code: 400,
                  errors,
               });
            },
            { [STAGING]: "partial" },
         );
         const { outcome } = await repair(target("building"), w.connection, {
            createdAt: new Date("2026-12-24T16:02:57.684Z"),
         });
         expect(outcome).toBe("owed");
         expect(w.tables).toEqual({ [STAGING]: "partial" });
         const call = (warn.mock.calls as unknown[][]).find(([message]) =>
            String(message).startsWith(
               "Could not find or cancel the statements",
            ),
         );
         expect(call?.[1]).toEqual({
            runId: "run-1",
            dialect: "standardsql",
            code: "400",
            ...(reason !== undefined ? { reason } : {}),
         });
      }
   });
});

describe("cancelOrphanedStatements", () => {
   /** The run the statements are looked up for. */
   const run = (id: string) => ({
      id,
      createdAt: new Date("2026-12-24T16:00:00.000Z"),
      startedAt: null,
   });

   it("finds a BigQuery run's jobs by their label, in the connection's region, and cancels each", async () => {
      let listed = 0;
      const sql: string[] = [];
      const connection = {
         dialectName: "standardsql",
         location: "EU",
         runSQL: async (s: string) => {
            sql.push(s);
            if (s.includes("JOBS_BY_PROJECT")) {
               return { rows: listed++ === 0 ? [{ job_id: "job_1" }] : [] };
            }
            return { rows: [] };
         },
      } as unknown as MalloyConnection;
      expect(
         await cancelOrphanedStatements(
            connection,
            run("Run-7"),
            {
               connectionName: "bq",
            },
            async () => {},
         ),
      ).toBe(true);
      expect(sql[0]).toContain(
         "`region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT",
      );
      expect(sql[0]).toContain("l.value = 'run-7'");
      expect(sql[1]).toBe("CALL BQ.JOBS.CANCEL('job_1')");
   });

   it("finds a Snowflake run's queries by their QUERY_TAG, and cancels each", async () => {
      let listed = 0;
      const sql: string[] = [];
      const connection = {
         dialectName: "snowflake",
         runSQL: async (s: string) => {
            sql.push(s);
            if (s.includes("QUERY_HISTORY")) {
               return { rows: listed++ === 0 ? [{ QUERY_ID: "q1" }] : [] };
            }
            return { rows: [] };
         },
      } as unknown as MalloyConnection;
      expect(
         await cancelOrphanedStatements(
            connection,
            run("run-7"),
            {
               connectionName: "sf",
            },
            async () => {},
         ),
      ).toBe(true);
      expect(sql[0]).toContain("publisher_run::STRING = 'run-7'");
      expect(sql[1]).toBe("SELECT SYSTEM$CANCEL_QUERY('q1')");
   });

   it("has nothing to cancel on DuckDB, whose statements went with the process", async () => {
      const connection = {
         dialectName: "duckdb",
         runSQL: async () => {
            throw new Error("never asked");
         },
      } as unknown as MalloyConnection;
      expect(
         await cancelOrphanedStatements(connection, run("r"), {
            connectionName: "d",
         }),
      ).toBe(true);
   });

   it("cannot confirm a BigQuery cancel without the connection's region", async () => {
      const connection = {
         dialectName: "standardsql",
         runSQL: async () => ({ rows: [] }),
      } as unknown as MalloyConnection;
      expect(
         await cancelOrphanedStatements(connection, run("r"), {
            connectionName: "bq",
         }),
      ).toBe(false);
   });
});

describe("a settle a crash stopped between its two renames (#2808)", () => {
   /** The backup of the run whose swap the settle was putting right. */
   const CUT_BACKUP = runBackupNameOf(PHYSICAL, "run-0");
   const parkedTarget = (owes: string[] = [PARKED, CUT_BACKUP]) => ({
      ...target("parked"),
      owes,
   });

   it("records the park on the target before a standalone repair's settle moves anything, and clears it after", async () => {
      const w = cutAfterRenameIn();
      const { writes } = await repair(target("swapping"), w.connection, {
         committed: false,
      });
      expect(writes.map((x) => [x.phase, x.owes])).toEqual([
         ["parked", [PARKED, BACKUP]],
         ["swapping", []],
         ["failed", []],
      ]);
   });

   for (const hostInstructed of [true, false]) {
      it(`${hostInstructed ? "a host-instructed" : "a standalone"} run's: puts the backup back under the empty name and drops the parked build`, async () => {
         const w = fakeWarehouse("snowflake", {
            [PARKED]: "cut",
            [CUT_BACKUP]: "previous",
         });
         const { outcome, writes, namesSettled } = await repair(
            parkedTarget(),
            w.connection,
            { hostInstructed, committed: false },
         );
         expect(outcome).toBe("settled");
         expect(w.tables).toEqual({ [PHYSICAL]: "previous" });
         expect(writes.map((x) => [x.phase, x.owes])).toEqual([["failed", []]]);
         expect(namesSettled).toBe(1);
      });
   }

   it("leaves an empty name whose backup is gone, still parked and owed, for a later load", async () => {
      const w = fakeWarehouse("snowflake", { [PARKED]: "cut" });
      const { outcome, writes } = await repair(parkedTarget(), w.connection, {
         hostInstructed: true,
      });
      expect(outcome).toBe("owed");
      expect(writes.map((x) => [x.phase, x.owes])).toEqual([
         ["parked", [PARKED, CUT_BACKUP]],
      ]);
      expect(w.tables).toEqual({ [PARKED]: "cut" });
   });

   it("is written back as a swap, never as parked, when a step after the finish leaves it owed", async () => {
      // Another run's staging table at the name: the repair stays owed
      // after its finish put the backup back.
      const w = fakeWarehouse(
         "snowflake",
         { [PARKED]: "cut", [CUT_BACKUP]: "previous", [STAGING]: "theirs" },
         () => undefined,
         { [STAGING]: "malloy-publisher:table owner=other" },
      );
      const { outcome, writes } = await repair(parkedTarget(), w.connection, {
         committed: false,
      });
      expect(outcome).toBe("owed");
      expect(w.tables).toEqual({ [PHYSICAL]: "previous", [STAGING]: "theirs" });
      expect(writes.map((x) => x.phase)).not.toContain("parked");
      expect(writes.at(-1)).toMatchObject({ phase: "swapping" });
   });

   it("stays recorded, owing both, when the rename back fails", async () => {
      const w = fakeWarehouse(
         "snowflake",
         { [PARKED]: "cut", [CUT_BACKUP]: "previous" },
         (sql) => {
            if (sql.startsWith("ALTER TABLE")) throw new Error("refused");
            return undefined;
         },
      );
      const { outcome, writes } = await repair(parkedTarget(), w.connection, {
         hostInstructed: true,
      });
      expect(outcome).toBe("owed");
      expect(writes.map((x) => [x.phase, x.owes])).toEqual([
         ["parked", [PARKED, CUT_BACKUP]],
      ]);
      expect(w.tables).toEqual({ [PARKED]: "cut", [CUT_BACKUP]: "previous" });
   });
});

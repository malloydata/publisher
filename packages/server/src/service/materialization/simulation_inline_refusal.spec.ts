// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A simulated build refuses a `#(materialize)` table for its inlined
 * join_ones by the run's own check (`assertInlinedJoinsUnique`), with each
 * check's rows counted, never read: a repeated key, a check with no compiled
 * SQL and a key-type mismatch refuse, as they fail a run; a count that runs
 * out of time leaves the table predicted, since the run's verdict is then
 * not knowable locally.
 */

import { describe, expect, it } from "bun:test";
import type { RunPlan } from "./run/run_plan";
import { SimulationCache } from "./simulated_build";
import {
   predictInlineRefusal,
   ReadBudget,
   type SimulationNote,
} from "./simulation_facts";

const SOURCE_ID = "orders_r@m.malloy";
const CHECK_SQL = "SELECT region FROM regions GROUP BY 1 HAVING COUNT(*) > 1";

/**
 * A DuckDB connection whose DESCRIBE answers `described` (after
 * `describeMs`) and whose every other statement answers one `found` count
 * (or never answers, `hangs`). Records each statement.
 */
function connection(args: {
   found?: number;
   hangs?: true;
   described?: Record<string, string>;
   describeMs?: number;
}) {
   const statements: string[] = [];
   return {
      statements,
      connection: {
         dialectName: "duckdb",
         runSQL: async (sql: string) => {
            statements.push(sql);
            if (sql.startsWith("DESCRIBE")) {
               if (args.describeMs !== undefined) {
                  await new Promise((r) => setTimeout(r, args.describeMs));
               }
               return {
                  rows: Object.entries(args.described ?? {}).map(
                     ([column_name, column_type]) => ({
                        column_name,
                        column_type,
                     }),
                  ),
                  totalRows: 0,
               };
            }
            if (args.hangs) return new Promise(() => {});
            return { rows: [{ found: args.found ?? 0 }], totalRows: 1 };
         },
      },
   };
}

function plan(
   conn: ReturnType<typeof connection>["connection"],
   materialize: Record<string, unknown>,
): RunPlan {
   return {
      builds: [],
      connectionDigests: {},
      connections: new Map([["duckdb", conn]]),
      tables: { [SOURCE_ID]: { kind: "materialize", materialize } },
   } as never;
}

const check = (sql?: string) => ({
   join: "r",
   keyColumns: ["region"],
   joinedSourceID: "regions@m.malloy",
   ...(sql ? { sql } : {}),
});

async function predict(
   runPlan: RunPlan,
   budget = new ReadBudget(60_000, 15_000),
): Promise<{
   refused: Awaited<ReturnType<typeof predictInlineRefusal>>;
   notes: SimulationNote[];
}> {
   const notes: SimulationNote[] = [];
   const refused = await predictInlineRefusal(
      { address: "addr-1", sourceID: SOURCE_ID, sourceName: "orders_r" },
      "duckdb",
      runPlan,
      { cache: new SimulationCache(), note: (n) => notes.push(n), budget },
   );
   return { refused, notes };
}

describe("predictInlineRefusal", () => {
   it("counts each check's rows, never reads them, and refuses a repeated key", async () => {
      const c = connection({ found: 2 });
      const { refused } = await predict(
         plan(c.connection, {
            sourceName: "orders_r",
            uniquenessChecks: [check(CHECK_SQL)],
         }),
      );
      expect(refused?.code).toBe("inlined_join_not_unique");
      expect(c.statements).toHaveLength(1);
      expect(c.statements[0]).toMatch(/SELECT COUNT\(\*\) AS found/);
      expect(c.statements[0]).toContain(CHECK_SQL);
   });

   it("predicts a table whose every check counts no row", async () => {
      const c = connection({ found: 0 });
      const { refused, notes } = await predict(
         plan(c.connection, {
            sourceName: "orders_r",
            uniquenessChecks: [check(CHECK_SQL)],
         }),
      );
      expect(refused).toBeUndefined();
      expect(notes).toEqual([]);
   });

   it("predicts the table, noted, when the count runs out of time", async () => {
      const c = connection({ hangs: true });
      const { refused, notes } = await predict(
         plan(c.connection, {
            sourceName: "orders_r",
            uniquenessChecks: [check(CHECK_SQL)],
         }),
         new ReadBudget(60_000, 20),
      );
      expect(refused).toBeUndefined();
      expect(notes).toEqual([
         { step: "key_check", sourceName: "orders_r", code: "timed_out" },
      ]);
   });

   it("refuses a check with no compiled SQL, as a run does, without a read", async () => {
      const c = connection({ found: 0 });
      const { refused } = await predict(
         plan(c.connection, {
            sourceName: "orders_r",
            uniquenessChecks: [check()],
         }),
      );
      expect(refused?.code).toBe("inlined_join_not_unique");
      expect(c.statements).toEqual([]);
   });

   it("refuses a key whose two sides are one HUGEINT and one UHUGEINT", async () => {
      const c = connection({
         found: 0,
         described: { k0_joined: "HUGEINT", k0_joining: "UHUGEINT" },
      });
      const { refused } = await predict(
         plan(c.connection, {
            sourceName: "orders_r",
            uniquenessChecks: [check(CHECK_SQL)],
            keyTypeProbe: {
               queryName: "probe",
               sql: "SELECT 1",
               keys: [
                  { join: "r", column: "id", joined: ["id"], joining: ["id"] },
               ],
            },
         }),
      );
      // The same kind as a repeated key, with the key-type message.
      expect(refused?.code).toBe("inlined_join_not_unique");
      // The detected types, not the unread probe's message.
      expect(refused?.message).toMatch(/is a HUGEINT compared to a UHUGEINT/);
      expect(c.statements.every((s) => !/COUNT/.test(s))).toBe(true);
      expect(c.statements.some((s) => s.startsWith("DESCRIBE"))).toBe(true);
   });

   it("issues no read once its budget has run out, though an earlier read answers late", async () => {
      // The key-type probe answers after the budget's per-read time; the
      // count it would lead to must not start.
      const c = connection({
         found: 0,
         describeMs: 80,
         described: { k0_joined: "BIGINT", k0_joining: "BIGINT" },
      });
      const { refused, notes } = await predict(
         plan(c.connection, {
            sourceName: "orders_r",
            uniquenessChecks: [check(CHECK_SQL)],
            keyTypeProbe: {
               queryName: "probe",
               sql: "SELECT 1",
               keys: [
                  { join: "r", column: "id", joined: ["id"], joining: ["id"] },
               ],
            },
         }),
         new ReadBudget(60_000, 20),
      );
      expect(refused).toBeUndefined();
      expect(notes).toEqual([
         { step: "key_check", sourceName: "orders_r", code: "timed_out" },
      ]);
      await new Promise((r) => setTimeout(r, 150));
      expect(c.statements).toHaveLength(1);
      expect(c.statements[0]).toMatch(/^DESCRIBE/);
   });
});

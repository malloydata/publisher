// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What simulation states of a table it never builds, and its predicted key
 * checks: one aggregate per check, over the check's own input, that returns
 * only counts; a `storage=` table's own key predicted from its build SQL's
 * rows, `count()` against `count(distinct key)`, so a NULL key fails.
 */

import { describe, expect, it } from "bun:test";
import { testFilePath, testSourceID } from "../../test_helpers/test_file_url";
import type { RunPlan } from "./run/run_plan";
import { SimulationCache } from "./simulated_build";
import { predictKeys, simulationFacts } from "./simulation_facts";

const TABLE = {
   address: "addr-1",
   sourceID: testSourceID("orders", "pkg", "model.malloy"),
   sourceName: "orders",
   tier: "storage" as const,
   connectionName: "warehouse",
   dialect: "postgres",
   buildSQL: "SELECT id, region FROM orders",
   columns: [
      {
         name: "id",
         type: "BIGINT",
         nativeType: "BIGINT",
         declaredType: "number",
         isString: false,
      },
      {
         name: "region",
         type: "VARCHAR",
         nativeType: "VARCHAR",
         declaredType: "string",
         isString: true,
      },
   ],
   method: "described" as const,
   liveCollations: new Map([["region", "binary" as const]]),
};

/** A connection that answers each statement from `answer`, recording it. */
function connection(answer: (sql: string) => Record<string, unknown>[]) {
   const statements: string[] = [];
   return {
      statements,
      connection: {
         dialectName: "postgres",
         runSQL: async (sql: string) => {
            statements.push(sql);
            return { rows: answer(sql), totalRows: 1 };
         },
      },
   };
}

function runPlan(c: unknown, table: Record<string, unknown> = {}): RunPlan {
   return {
      builds: [],
      connectionDigests: {},
      tables: { [TABLE.sourceID]: table } as never,
      connections: new Map([["warehouse", c]]) as never,
   };
}

const context = (cache = new SimulationCache()) => ({
   packagePath: testFilePath("pkg"),
   cache,
   note: () => {},
});

describe("a predicted key check", () => {
   it("counts the rows a rollup's check finds, never a key value", async () => {
      const c = connection(() => [{ found: 0 }]);
      const keys = await predictKeys(
         { ...TABLE, tier: "database" },
         runPlan(c.connection, {
            rollup: {
               keyCheck: {
                  keyColumn: "region",
                  sql: "SELECT region FROM t GROUP BY 1 HAVING count(*) > 1 LIMIT 1",
               },
            },
         }),
         context(),
      );
      expect(keys).toEqual([
         {
            contractKey: "rollup:region",
            check: { unique: true, level: "rollup" },
            counts: { found: 0 },
         },
      ]);
      expect(c.statements).toEqual([
         "SELECT COUNT(*) AS found FROM (\nSELECT region FROM t GROUP BY 1 HAVING count(*) > 1 LIMIT 1\n) AS key_check",
      ]);
   });

   it("predicts a storage= table's own key from its build SQL's rows; a NULL or repeat fails", async () => {
      const c = connection(() => [{ row_count: 3, distinct_count: 2 }]);
      const keys = await predictKeys(
         TABLE,
         runPlan(c.connection, { storedKeyCheck: "id" }),
         context(),
      );
      expect(keys).toEqual([
         {
            contractKey: "stored:orders@model.malloy.id",
            check: { unique: false, level: "stored" },
            counts: { rows: 3, distinct: 2 },
         },
      ]);
      expect(c.statements[0]).toBe(
         'SELECT COUNT(*) AS row_count, COUNT(DISTINCT "id") AS distinct_count FROM (\nSELECT id, region FROM orders\n) AS key_rows',
      );
   });

   it("is read once per table address until an explicit reload", async () => {
      const c = connection(() => [{ found: 1 }]);
      const plan = runPlan(c.connection, {
         rollup: { keyCheck: { keyColumn: "region", sql: "SELECT 1" } },
      });
      const cache = new SimulationCache();
      await predictKeys({ ...TABLE, tier: "database" }, plan, context(cache));
      await predictKeys({ ...TABLE, tier: "database" }, plan, context(cache));
      expect(c.statements.length).toBe(1);
      cache.clear();
      await predictKeys({ ...TABLE, tier: "database" }, plan, context(cache));
      expect(c.statements.length).toBe(2);
   });

   it("records nothing when the aggregate cannot run, so the key stays unknown", async () => {
      const notes: unknown[] = [];
      const keys = await predictKeys(
         { ...TABLE, tier: "database" },
         runPlan(
            {
               dialectName: "postgres",
               runSQL: async () => {
                  throw new Error("permission denied");
               },
            },
            { rollup: { keyCheck: { keyColumn: "region", sql: "SELECT 1" } } },
         ),
         { ...context(), note: (n: unknown) => notes.push(n) },
      );
      expect(keys).toEqual([]);
      expect(notes).toEqual([
         { step: "key_check", sourceName: "orders", code: expect.any(String) },
      ]);
   });
});

describe("a simulated table's facts", () => {
   it("say how each is known", async () => {
      const c = connection(() => []);
      const facts = await simulationFacts(TABLE, {} as never, [], {
         runPlan: runPlan(c.connection),
         cache: new SimulationCache(),
         note: () => {},
      });
      const byFact = new Map(facts.map((f) => [f.fact, f]));
      expect(byFact.get("storedTypes")).toEqual({
         fact: "storedTypes",
         value: "id BIGINT, region VARCHAR",
         basis: "predicted",
         method: "described",
      });
      expect(byFact.get("collation")).toEqual({
         fact: "collation",
         value: "binary",
         basis: "exact",
         method: "build_sql",
      });
      for (const fact of ["freshness", "limits", "sameCatalog", "managed"]) {
         expect(byFact.get(fact)?.basis).toBe("not_knowable_locally");
      }
      // No base table to read stats of: not knowable, with why.
      expect(byFact.get("rowCount")?.basis).toBe("not_knowable_locally");
      expect(byFact.get("reuse")).toEqual({
         fact: "reuse",
         value: "rebuild",
         basis: "predicted",
         method: "address",
      });
   });

   it("say a dialect's collations are not knowable where they are not read", async () => {
      const facts = await simulationFacts(
         { ...TABLE, dialect: "snowflake", liveCollations: undefined },
         {} as never,
         [],
         {
            runPlan: runPlan(connection(() => []).connection),
            cache: new SimulationCache(),
            note: () => {},
         },
      );
      expect(facts.find((f) => f.fact === "collation")?.basis).toBe(
         "not_knowable_locally",
      );
   });
});

// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What simulation states of a table it never builds, and its predicted key
 * checks: one aggregate per check, over the check's own input, that returns
 * only counts.
 */

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { testFilePath, testSourceID } from "../../test_helpers/test_file_url";
import { recordConnectionType } from "../connections/connection_type";
import * as addressing from "./plan/addressing";
import type { RunPlan } from "./run/run_plan";
import * as metadata from "./run/table_metadata_read";
import { SimulationCache } from "./simulated_build";
import { predictKeys, ReadBudget, simulationFacts } from "./simulation_facts";

const TABLE = {
   address: "addr-1",
   sourceID: testSourceID("orders", "pkg", "model.malloy"),
   sourceName: "orders",
   connectionName: "warehouse",
   dialect: "postgres",
   buildSQL: 'SELECT id, region FROM "pkg__orders_up"',
   readSQL: "SELECT id, region FROM orders",
   columns: [
      {
         name: "id",
         type: "BIGINT",
         nativeType: "bigint",
         declaredType: "number",
         isString: false,
      },
      {
         name: "region",
         type: "VARCHAR",
         nativeType: "character varying",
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
         // As Malloy's Postgres driver answers: each row is its `row` column.
         runSQL: async (sql: string) => {
            statements.push(sql);
            const rows = /AS "row"/.test(sql) ? answer(sql) : [undefined];
            return { rows, totalRows: 1 };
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
   budget: new ReadBudget(60_000, 15_000),
});

describe("a predicted key check", () => {
   it("counts the rows a rollup's check finds, never a key value", async () => {
      const c = connection(() => [{ found: 0 }]);
      const keys = await predictKeys(
         TABLE,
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
         'SELECT row_to_json(__p.*) AS "row" FROM (SELECT COUNT(*) AS found FROM (\nSELECT region FROM t GROUP BY 1 HAVING count(*) > 1 LIMIT 1\n) AS key_check) AS __p',
      ]);
   });

   it("is read once per table address until an explicit reload", async () => {
      const c = connection(() => [{ found: 1 }]);
      const plan = runPlan(c.connection, {
         rollup: { keyCheck: { keyColumn: "region", sql: "SELECT 1" } },
      });
      const cache = new SimulationCache();
      await predictKeys(TABLE, plan, context(cache));
      await predictKeys(TABLE, plan, context(cache));
      expect(c.statements.length).toBe(1);
      cache.clear();
      await predictKeys(TABLE, plan, context(cache));
      expect(c.statements.length).toBe(2);
   });

   it("records nothing when the aggregate cannot run, so the key stays unknown", async () => {
      const notes: unknown[] = [];
      const keys = await predictKeys(
         TABLE,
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
      expect(keys).toEqual([{ contractKey: "rollup:region", unread: true }]);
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
         budget: new ReadBudget(60_000, 15_000),
      });
      const byFact = new Map(facts.map((f) => [f.fact, f]));
      expect(byFact.get("storedTypes")).toEqual({
         fact: "storedTypes",
         value: "id bigint, region character varying",
         basis: "predicted",
         method: "described",
      });
      expect(byFact.get("collation")).toEqual({
         fact: "collation",
         value: "binary",
         basis: "exact",
         method: "build_sql",
      });
      for (const fact of ["freshness", "limits", "managed"]) {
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
            budget: new ReadBudget(60_000, 15_000),
         },
      );
      expect(facts.find((f) => f.fact === "collation")?.basis).toBe(
         "not_knowable_locally",
      );
   });
});

describe("a simulation's reads", () => {
   it("run out of time, and their key stays not knowable, with a note", async () => {
      const notes: unknown[] = [];
      const keys = await predictKeys(
         TABLE,
         runPlan(
            {
               dialectName: "postgres",
               runSQL: () => new Promise(() => {}),
            },
            { rollup: { keyCheck: { keyColumn: "region", sql: "SELECT 1" } } },
         ),
         {
            ...context(),
            note: (n: unknown) => notes.push(n),
            budget: new ReadBudget(60_000, 20),
         },
      );
      expect(keys).toEqual([{ contractKey: "rollup:region", unread: true }]);
      expect(notes).toEqual([
         { step: "key_check", sourceName: "orders", code: "timed_out" },
      ]);
      const facts = await simulationFacts(TABLE, {} as never, keys, {
         runPlan: runPlan(connection(() => []).connection),
         cache: new SimulationCache(),
         note: () => {},
         budget: new ReadBudget(60_000, 15_000),
      });
      expect(facts.find((f) => f.fact === "keyUniqueness")?.basis).toBe(
         "not_knowable_locally",
      );
   });

   it("stop once the budget is spent, reading nothing more", async () => {
      const budget = new ReadBudget(0, 15_000);
      let ran = false;
      expect(
         await budget.run(async () => {
            ran = true;
         }),
      ).toEqual({ timedOut: true, started: false });
      expect(ran).toBe(false);
   });

   it("count as started only with their full per-read time", async () => {
      const hang = () => new Promise<never>(() => {});
      // Cut short by the budget's remainder: not started, so asked again.
      expect(await new ReadBudget(20, 15_000).run(hang)).toEqual({
         timedOut: true,
         started: false,
      });
      // Its full per-read time, and still out of time: started, so kept.
      expect(await new ReadBudget(60_000, 20).run(hang)).toEqual({
         timedOut: true,
         started: true,
      });
   });

   it("say a string whose collation did not read is not knowable, apart from the ones that did", async () => {
      const facts = await simulationFacts(
         {
            ...TABLE,
            columns: [
               ...TABLE.columns,
               {
                  name: "city",
                  type: "VARCHAR",
                  nativeType: "VARCHAR",
                  declaredType: "string",
                  isString: true,
               },
            ],
         },
         {} as never,
         [],
         {
            runPlan: runPlan(connection(() => []).connection),
            cache: new SimulationCache(),
            note: () => {},
            budget: new ReadBudget(60_000, 15_000),
         },
      );
      expect(facts.filter((f) => f.fact === "collation")).toEqual([
         {
            fact: "collation",
            value: "binary: region",
            basis: "exact",
            method: "build_sql",
         },
         {
            fact: "collation",
            value: "unread: city",
            basis: "not_knowable_locally",
         },
      ]);
   });
});

describe("a key count that did not run", () => {
   it("is not kept: the next simulation counts it again", async () => {
      let calls = 0;
      const plan = runPlan(
         {
            dialectName: "duckdb",
            runSQL: async () => {
               calls++;
               if (calls === 1) throw new Error("the warehouse was busy");
               return { rows: [{ found: 0 }], totalRows: 1 };
            },
         },
         { rollup: { keyCheck: { keyColumn: "region", sql: "SELECT 1" } } },
      );
      const cache = new SimulationCache();
      const first = await predictKeys(TABLE, plan, context(cache));
      expect(first).toEqual([{ contractKey: "rollup:region", unread: true }]);
      const second = await predictKeys(TABLE, plan, context(cache));
      expect(second[0]?.check).toEqual({ unique: true, level: "rollup" });
      // Now kept.
      await predictKeys(TABLE, plan, context(cache));
      expect(calls).toBe(2);
   });
});

describe("a key count that ran out of time", () => {
   it("is kept unread once it started: the next simulation does not count it again", async () => {
      let calls = 0;
      const plan = runPlan(
         {
            dialectName: "duckdb",
            runSQL: () => {
               calls++;
               return new Promise(() => {});
            },
         },
         { rollup: { keyCheck: { keyColumn: "region", sql: "SELECT 1" } } },
      );
      const cache = new SimulationCache();
      const timed = () => ({
         ...context(cache),
         budget: new ReadBudget(60_000, 20),
      });
      const first = await predictKeys(TABLE, plan, timed());
      expect(first).toEqual([{ contractKey: "rollup:region", unread: true }]);
      const second = await predictKeys(TABLE, plan, timed());
      expect(second).toEqual([{ contractKey: "rollup:region", unread: true }]);
      expect(calls).toBe(1);
      // An explicit reload (reload_package) clears it: counted again.
      cache.clear();
      await predictKeys(TABLE, plan, timed());
      expect(calls).toBe(2);
   });

   it("is asked again when the budget's remainder cut it short of its per-read time", async () => {
      let calls = 0;
      const plan = runPlan(
         {
            dialectName: "duckdb",
            runSQL: () => {
               calls++;
               // The first count hangs; the next one answers.
               return calls === 1
                  ? new Promise(() => {})
                  : Promise.resolve({ rows: [{ found: 0 }], totalRows: 1 });
            },
         },
         { rollup: { keyCheck: { keyColumn: "region", sql: "SELECT 1" } } },
      );
      const cache = new SimulationCache();
      const short = await predictKeys(TABLE, plan, {
         ...context(cache),
         // 20 ms of the budget left, against a 15-second per-read limit.
         budget: new ReadBudget(20, 15_000),
      });
      expect(short).toEqual([{ contractKey: "rollup:region", unread: true }]);
      expect(calls).toBe(1);
      const next = await predictKeys(TABLE, plan, context(cache));
      expect(next[0]?.check).toEqual({ unique: true, level: "rollup" });
      expect(calls).toBe(2);
   });

   it("is asked again when it never started, the budget already spent", async () => {
      let calls = 0;
      const plan = runPlan(
         {
            dialectName: "duckdb",
            runSQL: async () => {
               calls++;
               return { rows: [{ found: 0 }], totalRows: 1 };
            },
         },
         { rollup: { keyCheck: { keyColumn: "region", sql: "SELECT 1" } } },
      );
      const cache = new SimulationCache();
      const spent = await predictKeys(TABLE, plan, {
         ...context(cache),
         budget: new ReadBudget(0, 15_000),
      });
      expect(spent).toEqual([{ contractKey: "rollup:region", unread: true }]);
      expect(calls).toBe(0);
      const next = await predictKeys(TABLE, plan, context(cache));
      expect(next[0]?.check).toEqual({ unique: true, level: "rollup" });
      expect(calls).toBe(1);
   });
});

describe("a base table's stats read", () => {
   /** Facts of TABLE over one base table, its stats answered by `read`. */
   async function withStats(
      read: () => Promise<metadata.TableStats>,
      run: (facts: (budget?: ReadBudget) => Promise<unknown>) => Promise<void>,
   ) {
      const reads = spyOn(addressing, "upstreamTablesOf").mockReturnValue([
         { connectionName: "warehouse", table: "public.orders" },
      ] as never);
      const stats = spyOn(metadata, "readTableStats").mockImplementation(read);
      const cache = new SimulationCache();
      try {
         await run(async (budget = new ReadBudget(60_000, 15_000)) => {
            const facts = await simulationFacts(TABLE, {} as never, [], {
               runPlan: runPlan(connection(() => []).connection),
               cache,
               note: () => {},
               budget,
            });
            return facts.find((f) => f.fact === "rowCount");
         });
      } finally {
         reads.mockRestore();
         stats.mockRestore();
      }
      return stats;
   }

   const ANSWERED = {
      status: "answered",
      resource: "public.orders",
      asOf: "2026-11-29T00:00:00.000Z",
      method: "catalog",
      rowCount: 3,
      bytes: 100,
   } as unknown as metadata.TableStats;

   it("is kept unread once it started and ran out of time, until a reload", async () => {
      let calls = 0;
      await withStats(
         () => {
            calls++;
            return new Promise(() => {});
         },
         async (facts) => {
            const timed = () => new ReadBudget(60_000, 20);
            expect(await facts(timed())).toEqual({
               fact: "rowCount",
               value: "reading the stats of public.orders ran out of time",
               basis: "not_knowable_locally",
            });
            await facts(timed());
            expect(calls).toBe(1);
         },
      );
   });

   it("is read again when it never started, the budget already spent", async () => {
      let calls = 0;
      await withStats(
         async () => {
            calls++;
            return ANSWERED;
         },
         async (facts) => {
            await facts(new ReadBudget(0, 15_000));
            expect(calls).toBe(0);
            expect(await facts()).toMatchObject({
               value: "3",
               basis: "predicted",
            });
            await facts();
            expect(calls).toBe(1);
         },
      );
   });

   it("is not kept as answered when it answers otherwise: read again next time", async () => {
      let calls = 0;
      await withStats(
         async () => {
            calls++;
            return calls === 1
               ? ({
                    status: "unsupported",
                    reason: "the catalog did not answer",
                    resource: "public.orders",
                    method: "catalog",
                    asOf: "2026-11-29T00:00:00.000Z",
                 } as unknown as metadata.TableStats)
               : ANSWERED;
         },
         async (facts) => {
            expect(await facts()).toMatchObject({
               value: "the catalog did not answer",
               basis: "not_knowable_locally",
            });
            expect(await facts()).toMatchObject({ value: "3" });
            await facts();
            expect(calls).toBe(2);
         },
      );
   });
});

describe("a base table's stats over a publisher proxy", () => {
   const realFetch = globalThis.fetch;
   afterEach(() => {
      globalThis.fetch = realFetch;
   });

   /** The URLs fetched, and TABLE's rowCount fact over `table` on a proxy to a `remoteType` host. */
   async function rowCountOver(table: string, remoteType: string) {
      const urls: string[] = [];
      globalThis.fetch = (async (url: unknown) => {
         urls.push(String(url));
         return {
            ok: true,
            status: 200,
            json: async () => ({
               status: "answered",
               resource: table,
               method: "catalog",
               asOf: "2026-11-29T00:00:00.000Z",
               rowCount: 7,
            }),
            text: async () => "",
         } as Response;
      }) as typeof fetch;
      const proxy = recordConnectionType(
         { dialectName: "duckdb", runSQL: async () => ({ rows: [] }) },
         "publisher",
         {
            remoteType,
            config: {
               name: "warehouse",
               type: "publisher",
               publisherConnection: {
                  connectionUri:
                     "https://host.example.com/api/v0/environments/e/connections/warehouse",
                  accessToken: "t",
               },
            },
         },
      );
      const reads = spyOn(addressing, "upstreamTablesOf").mockReturnValue([
         { connectionName: "warehouse", table },
      ] as never);
      const local = spyOn(metadata, "readTableStats").mockResolvedValue({
         status: "answered",
         resource: table,
         asOf: "2026-11-29T00:00:00.000Z",
         method: "catalog",
         rowCount: 3,
      } as unknown as metadata.TableStats);
      try {
         const facts = await simulationFacts(TABLE, {} as never, [], {
            runPlan: runPlan(proxy),
            cache: new SimulationCache(),
            note: () => {},
            budget: new ReadBudget(60_000, 15_000),
         });
         return {
            urls,
            localReads: local.mock.calls.length,
            rowCount: facts.find((f) => f.fact === "rowCount"),
         };
      } finally {
         reads.mockRestore();
         local.mockRestore();
      }
   }

   it("forwards a bare name to a DuckLake host, the name as its schema", async () => {
      const out = await rowCountOver("orders", "ducklake");
      expect(out.urls).toEqual([
         "https://host.example.com/api/v0/environments/e/connections/warehouse/schemas/orders/tables/orders/stats",
      ]);
      expect(out.localReads).toBe(0);
      expect(out.rowCount).toMatchObject({ value: "7" });
   });

   it("reads a bare name through the proxy on any other host, forwarding nothing", async () => {
      const out = await rowCountOver("orders", "postgres");
      expect(out.urls).toEqual([]);
      expect(out.localReads).toBe(1);
      expect(out.rowCount).toMatchObject({ value: "3" });
   });

   it("forwards a qualified name on any host, under its schema", async () => {
      const out = await rowCountOver("sales.orders", "postgres");
      expect(out.urls).toEqual([
         "https://host.example.com/api/v0/environments/e/connections/warehouse/schemas/sales/tables/sales.orders/stats",
      ]);
      expect(out.localReads).toBe(0);
   });
});

// A grain join check of a bigint key carries a key type probe, read before
// the count as the build reads it (`runGrainJoinKeyCheck`): DuckDB compares a
// HUGEINT with a UHUGEINT as DOUBLE, so that pair can repeat base rows the
// count would call unique.
describe("a predicted grain join key check with a key type probe", () => {
   const grainPlan = (c: unknown) =>
      runPlan(c, {
         rollup: {
            grainJoinKeyChecks: [
               {
                  join: "carriers",
                  sourceID: "carriers@x",
                  keyColumn: "code",
                  // The rollup's own connection: a build runs a grain join
                  // check on no other.
                  connectionName: "warehouse",
                  sql: "SELECT code FROM carriers GROUP BY 1 HAVING count(*) > 1",
                  keyTypesSql: "SELECT j.code AS k0_joined, b.ck AS k0_joining",
               },
            ],
         },
      });
   /** A connection whose DESCRIBE gives `types`, or fails when undefined. */
   const duck = (types: [string, string] | undefined) => {
      const statements: string[] = [];
      return {
         statements,
         connection: {
            dialectName: "duckdb",
            runSQL: async (sql: string) => {
               statements.push(sql);
               if (sql.startsWith("DESCRIBE")) {
                  if (!types) throw new Error("no describe");
                  return {
                     rows: [
                        { column_name: "k0_joined", column_type: types[0] },
                        { column_name: "k0_joining", column_type: types[1] },
                     ],
                     totalRows: 2,
                  };
               }
               return { rows: [{ found: 0 }], totalRows: 1 };
            },
         },
      };
   };

   it("predicts the key repeated for one HUGEINT and one UHUGEINT, without counting", async () => {
      const c = duck(["HUGEINT", "UHUGEINT"]);
      const keys = await predictKeys(TABLE, grainPlan(c.connection), context());
      expect(keys).toEqual([
         {
            contractKey: "grain_join:carriers.code",
            check: { unique: false, level: "grain_join" },
            counts: {},
         },
      ]);
      expect(c.statements).toEqual([
         "DESCRIBE SELECT * FROM (SELECT j.code AS k0_joined, b.ck AS k0_joining)",
      ]);
   });

   it("leaves the key unknown when the probe cannot be described", async () => {
      const keys = await predictKeys(
         TABLE,
         grainPlan(duck(undefined).connection),
         context(),
      );
      expect(keys).toEqual([
         { contractKey: "grain_join:carriers.code", unread: true },
      ]);
   });

   it("counts as before when both sides have one type", async () => {
      const c = duck(["HUGEINT", "HUGEINT"]);
      const keys = await predictKeys(TABLE, grainPlan(c.connection), context());
      expect(keys).toEqual([
         {
            contractKey: "grain_join:carriers.code",
            check: { unique: true, level: "grain_join" },
            counts: { found: 0 },
         },
      ]);
      expect(c.statements.length).toBe(2);
   });
});

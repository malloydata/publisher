// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The host's fence: the request parse, the run's ambient epoch, and
// the in-place statements, executed against DuckDB here and against Postgres
// when PUBLISHER_TEST_POSTGRES_URL is set (two transactions racing one row).

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Client } from "pg";
import {
   FENCE_STALE_MARKER,
   fenceStatements,
   fenceTableSql,
   fencesInPlace,
   isFenceStaleFailure,
   newestFence,
   parseFence,
   runFence,
   withRunFence,
} from "../domain/fence";
import { passesUnless } from "./warehouse_sql";
import { withFenceFirst } from "./fence_in_place";
import { withRolledBackTransaction } from "../../../test_helpers/rolled_back_transaction";

describe("buildInstructions.fence", () => {
   it("is optional: absent or null is no fence", () => {
      expect(parseFence(undefined)).toEqual({});
      expect(parseFence(null)).toEqual({});
   });
   it("is an integer of 1 or more", () => {
      expect(parseFence(7)).toEqual({ fence: 7 });
      for (const bad of [0, -1, 1.5, "3", true, {}, Number.MAX_VALUE]) {
         expect(parseFence(bad)).toHaveProperty("error");
      }
   });
});

describe("the run's ambient fence", () => {
   it("is the epoch the run was started with, across awaits, and none outside", async () => {
      expect(runFence()).toBeUndefined();
      const seen = await withRunFence(4, async () => {
         await new Promise((r) => setTimeout(r, 1));
         return runFence();
      });
      expect(seen).toBe(4);
      expect(await withRunFence(undefined, async () => runFence())).toBe(
         undefined,
      );
      // An unfenced run started inside a fenced one does not inherit it.
      expect(
         await withRunFence(4, () =>
            withRunFence(undefined, async () => runFence()),
         ),
      ).toBeUndefined();
      expect(runFence()).toBeUndefined();
   });
});

describe("newestFence", () => {
   it("is the largest epoch a tagged commit carries, undefined when none does", () => {
      expect(newestFence([])).toBeUndefined();
      expect(newestFence([{}, { fence: undefined }])).toBeUndefined();
      expect(newestFence([{ fence: 2 }, {}, { fence: 5 }, { fence: 3 }])).toBe(
         5,
      );
   });
});

describe("fenceStatements", () => {
   const args = (dialect: string) => ({
      dialect,
      quotedFenceTable: '"s"."publisher_fences"',
      table: "s.orders",
      fence: 3,
      passesUnless: (failing: string, message: string) =>
         passesUnless(dialect, failing, message),
   });

   it("fences in place only on Postgres and DuckDB", () => {
      expect(fencesInPlace("postgres")).toBe(true);
      expect(fencesInPlace("duckdb")).toBe(true);
      for (const d of ["bigquery", "snowflake", "trino", "databricks"]) {
         expect(fencesInPlace(d)).toBe(false);
         expect(fenceStatements(args(d))).toBeUndefined();
      }
   });

   it("keys the Postgres table and not DuckDB's (a DuckLake table takes no constraint)", () => {
      expect(fenceTableSql("postgres", "f")).toContain("PRIMARY KEY");
      expect(fenceTableSql("duckdb", "f")).not.toContain("PRIMARY KEY");
   });

   it("puts the fence in the write's transaction: after its BEGIN, or in one made around a one-statement write", () => {
      const fence = ["F1", "F2"];
      expect(withFenceFirst("duckdb", ["BEGIN", "W", "COMMIT"], fence)).toEqual(
         ["BEGIN", "F1", "F2", "W", "COMMIT"],
      );
      expect(withFenceFirst("duckdb", ["MERGE"], fence)).toEqual([
         "BEGIN",
         "F1",
         "F2",
         "MERGE",
         "COMMIT",
      ]);
      expect(withFenceFirst("duckdb", ["MERGE"], undefined)).toEqual(["MERGE"]);
   });

   it("recognizes the failure it raises, and nothing else", () => {
      expect(isFenceStaleFailure(new Error(`x ${FENCE_STALE_MARKER} y`))).toBe(
         true,
      );
      expect(isFenceStaleFailure(new Error("duplicate key"))).toBe(false);
      expect(isFenceStaleFailure(undefined)).toBe(false);
   });
});

/** A transaction: BEGIN, `body`, COMMIT, as one call, as the in-place writes send it. */
const inTransaction = (begin: string, body: string[], commit: string) =>
   [begin, ...body, commit].map((s) => `${s};`).join("\n");

describe("fence statements on DuckDB", () => {
   let duckdb: DuckDBConnection;
   let n = 0;
   beforeAll(() => {
      duckdb = new DuckDBConnection("duckdb", ":memory:");
   });

   async function fixture() {
      const schema = `fence_${n++}`;
      await duckdb.runSQL(`CREATE SCHEMA ${schema}`);
      await duckdb.runSQL(`CREATE TABLE ${schema}.orders AS SELECT 1 AS x`);
      const quotedFenceTable = `${schema}.publisher_fences`;
      await duckdb.runSQL(fenceTableSql("duckdb", quotedFenceTable));
      const statements = (fence: number) =>
         fenceStatements({
            dialect: "duckdb",
            quotedFenceTable,
            table: `${schema}.orders`,
            fence,
            passesUnless: (f, m) => passesUnless("duckdb", f, m),
         })!;
      const write = async (fence: number, extra: string[] = []) => {
         const body = statements(fence);
         const sql = inTransaction(
            "BEGIN TRANSACTION",
            [
               ...body,
               `INSERT INTO ${schema}.orders VALUES (${fence})`,
               ...extra,
            ],
            "COMMIT",
         );
         try {
            await duckdb.runSQL(sql);
         } catch (err) {
            await duckdb.runSQL("ROLLBACK").catch(() => undefined);
            throw err;
         }
      };
      const recorded = async () =>
         (
            await duckdb.runSQL(
               `SELECT fence FROM ${quotedFenceTable} WHERE table_name = '${schema}.orders'`,
            )
         ).rows.map((r) => Number((r as { fence: unknown }).fence));
      const rows = async () =>
         (
            await duckdb.runSQL(`SELECT x FROM ${schema}.orders ORDER BY x`)
         ).rows.map((r) => Number((r as { x: unknown }).x));
      return { write, recorded, rows, statements, schema, quotedFenceTable };
   }

   it("records the first epoch, and a newer or equal epoch writes", async () => {
      const f = await fixture();
      await f.write(2);
      expect(await f.recorded()).toEqual([2]);
      await f.write(2);
      await f.write(5);
      expect(await f.recorded()).toEqual([5]);
      expect(await f.rows()).toEqual([1, 2, 2, 5]);
   });

   it("reads only its own table's row: another table's newer epoch in the schema does not refuse it", async () => {
      const f = await fixture();
      await duckdb.runSQL(
         `INSERT INTO ${f.quotedFenceTable} VALUES ('${f.schema}.other', 99)`,
      );
      await f.write(3);
      expect(await f.recorded()).toEqual([3]);
      expect(await f.rows()).toEqual([1, 3]);
   });

   it("fails a stale epoch's write, writing nothing and leaving the epoch", async () => {
      const f = await fixture();
      await f.write(5);
      const stale = f.write(4);
      await expect(stale).rejects.toThrow(FENCE_STALE_MARKER);
      expect(isFenceStaleFailure(await stale.catch((e) => e))).toBe(true);
      expect(await f.recorded()).toEqual([5]);
      expect(await f.rows()).toEqual([1, 5]);
   });

   it("a one-statement write made one transaction with its fence rolls the epoch back when it fails", async () => {
      const f = await fixture();
      await f.write(2);
      const body = withFenceFirst(
         "duckdb",
         ["SELECT error('the merge failed')"],
         f.statements(8),
      );
      await expect(
         duckdb.runSQL(body.map((x) => `${x};`).join("\n")),
      ).rejects.toThrow("merge failed");
      await duckdb.runSQL("ROLLBACK").catch(() => undefined);
      expect(await f.recorded()).toEqual([2]);
   });

   it("a write that fails after its epoch is recorded rolls the epoch back with it (a crash before commit)", async () => {
      const f = await fixture();
      await f.write(2);
      await expect(
         f.write(9, ["SELECT error('the build died before its commit')"]),
      ).rejects.toThrow("died");
      expect(await f.recorded()).toEqual([2]);
      expect(await f.rows()).toEqual([1, 2]);
      // Its epoch was never recorded, so a write at 3 still passes.
      await f.write(3);
      expect(await f.recorded()).toEqual([3]);
   });
});

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!POSTGRES_URL)("fence statements on Postgres", () => {
   // A lock wait that never ends fails here, not at the suite's long default.
   const PG_TIMEOUT_MS = 30_000;
   // Raw clients, so two transactions hold sessions of their own.
   const clients: Client[] = [];
   const schema = `fence_${process.pid}_${Date.now()}`;
   const quotedFenceTable = `"${schema}"."publisher_fences"`;

   async function client() {
      const c = new Client({ connectionString: POSTGRES_URL });
      await c.connect();
      clients.push(c);
      return c;
   }

   const body = (fence: number) => [
      ...fenceStatements({
         dialect: "postgres",
         quotedFenceTable,
         table: `${schema}.orders`,
         fence,
         passesUnless: (f, m) => passesUnless("postgres", f, m),
      })!,
      `INSERT INTO "${schema}".orders VALUES (${fence})`,
   ];

   beforeAll(async () => {
      const c = await client();
      await c.query(`CREATE SCHEMA "${schema}"`);
      await c.query(`CREATE TABLE "${schema}".orders (x INTEGER)`);
      await c.query(fenceTableSql("postgres", quotedFenceTable));
   });
   afterAll(async () => {
      // The others first: a transaction a failed test left open would hold
      // the locks the DROP waits on.
      const [first, ...rest] = clients;
      await Promise.all(rest.map((c) => c.end()));
      await first?.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      await first?.end();
   });

   const recorded = async () =>
      (
         await clients[0].query(
            `SELECT fence FROM ${quotedFenceTable} WHERE table_name = '${schema}.orders'`,
         )
      ).rows.map((r) => Number(r.fence));

   it("reads only its own table's row: another table's newer epoch in the schema does not refuse it", async () => {
      const c = await client();
      await c.query(
         `INSERT INTO ${quotedFenceTable} VALUES ('${schema}.other', 99)`,
      );
      await c.query(
         body(1)
            .map((s) => `${s};`)
            .join("\n"),
      );
      expect(await recorded()).toEqual([1]);
   });

   it("refuses a stale epoch in one multi-statement call (no BEGIN: one implicit transaction)", async () => {
      const c = await client();
      await c.query(
         body(5)
            .map((s) => `${s};`)
            .join("\n"),
      );
      await expect(
         c.query(
            body(4)
               .map((s) => `${s};`)
               .join("\n"),
         ),
      ).rejects.toThrow(FENCE_STALE_MARKER);
      expect(await recorded()).toEqual([5]);
   });

   it(
      "of two workers racing one table, the stale one waits for the newer's commit and is refused",
      async () => {
         const newer = await client();
         const older = await client();
         let olderSettled = false;
         // Wrapped in an object: the body must not await the older write, which
         // waits for the COMMIT the helper sends only once the body returns.
         const { olderWrite } = await withRolledBackTransaction(
            (sql) => newer.query(sql),
            async () => {
               for (const s of body(8)) await newer.query(s);
               // The older worker's write blocks on the row the newer one holds.
               const olderWrite = older
                  .query(
                     body(7)
                        .map((s) => `${s};`)
                        .join("\n"),
                  )
                  .then(
                     () => undefined,
                     (err: unknown) => err,
                  )
                  .finally(() => {
                     olderSettled = true;
                  });
               await new Promise((r) => setTimeout(r, 200));
               // Still waiting on the newer one's row lock, before its COMMIT.
               expect(olderSettled).toBe(false);
               return { olderWrite };
            },
            { commit: true },
         );
         expect(((await olderWrite) as Error | undefined)?.message).toContain(
            FENCE_STALE_MARKER,
         );
         expect(await recorded()).toEqual([8]);
         const rows = await newer.query(
            `SELECT count(*)::int AS n FROM "${schema}".orders WHERE x = 7`,
         );
         expect(rows.rows[0].n).toBe(0);
      },
      PG_TIMEOUT_MS,
   );

   it(
      "a crash between the epoch write and the commit leaves the epoch as it was",
      async () => {
         const c = await client();
         await withRolledBackTransaction(
            (sql) => c.query(sql),
            async () => {
               for (const s of body(20)) await c.query(s);
               // The session dies before its COMMIT.
               await c.end();
            },
         );
         clients.splice(clients.indexOf(c), 1);
         expect(await recorded()).toEqual([8]);
      },
      PG_TIMEOUT_MS,
   );
});

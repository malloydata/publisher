// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { localLockedDuckDBOptions } from "../duckdb/duckdb_lockdown";
import {
   buildFixtureDatabases,
   localWallTime,
   readFixtureSets,
   sqlLiteral,
   type FixtureSet,
} from "./fixtures";

/** Build through the run's own DuckDB lockdown. */
const buildLocked = (
   ...args: Parameters<typeof buildFixtureDatabases> extends [
      ...infer Head,
      unknown,
   ]
      ? Head
      : never
) => buildFixtureDatabases(...args, localLockedDuckDBOptions);

const temps: string[] = [];
function tempDir(): string {
   const dir = fs.mkdtempSync(
      path.join(os.tmpdir(), "publisher-fixtures-spec-"),
   );
   temps.push(dir);
   return dir;
}
afterAll(() => {
   for (const dir of temps) fs.rmSync(dir, { recursive: true, force: true });
});

/** A package directory holding `files` under tests/fixtures/<set>/. */
function packageWith(sets: Record<string, Record<string, string>>): string {
   const dir = tempDir();
   for (const [set, files] of Object.entries(sets)) {
      const setDir = path.join(dir, "tests", "fixtures", set);
      fs.mkdirSync(setDir, { recursive: true });
      for (const [name, text] of Object.entries(files)) {
         fs.writeFileSync(path.join(setDir, name), text);
      }
   }
   return dir;
}

/** Run `sql` on a fresh connection opened with `setupSQL`. */
async function query(
   setupSQL: string,
   sql: string,
): Promise<Record<string, unknown>[]> {
   const conn = new DuckDBConnection({ name: "x", setupSQL });
   try {
      const { rows } = await conn.runSQL(sql);
      return rows as Record<string, unknown>[];
   } finally {
      await conn.close();
   }
}

const ORDERS_CSV =
   "order_id,region,order_total\n1,EMEA,120.00\n2,AMER,80.50\n3,EMEA,45.00\n";

describe("readFixtureSets", () => {
   it("reads each set's tables and its fixture-set.json", () => {
      const dir = packageWith({
         small: {
            "shop.orders.csv": ORDERS_CSV,
            "shop.analytics.events.csv": "id\n1\n",
            "README.md": "not a table",
            "fixture-set.json": JSON.stringify({
               now: "2026-03-01T09:00:00Z",
               timezone: "Europe/Berlin",
               defaults: { "shop.orders": { status: "complete" } },
            }),
         },
      });
      const { sets, problems } = readFixtureSets(dir);
      expect(problems).toEqual([]);
      const set = sets.get("small")!;
      expect([...set.tables.keys()].sort()).toEqual([
         "shop.analytics.events",
         "shop.orders",
      ]);
      expect(set.tables.get("shop.analytics.events")).toMatchObject({
         connection: "shop",
         parts: ["analytics", "events"],
         format: "csv",
      });
      expect(set.now).toBe("2026-03-01T09:00:00.000Z");
      expect(set.timezone).toBe("Europe/Berlin");
      expect(set.defaults).toEqual({ "shop.orders": { status: "complete" } });
   });

   it("refuses a fixture for the duckdb sandbox, or one whose catalog is its connection's own attach name", () => {
      const dir = packageWith({
         small: {
            "duckdb.orders.csv": ORDERS_CSV,
            "shop.fixtures_shop.sales.items.csv": "id\n1\n",
            "shop.Fixtures_Shop.sales.more.csv": "id\n1\n",
            "shop.warehouse.sales.items.csv": "id\n1\n",
         },
      });
      const { sets, problems } = readFixtureSets(dir);
      expect(problems.map((p) => p.code)).toEqual([
         "test-fixture-name-invalid",
         "test-fixture-name-invalid",
         "test-fixture-name-invalid",
      ]);
      expect([...sets.get("small")!.tables.keys()]).toEqual([
         "shop.warehouse.sales.items",
      ]);
   });

   it("a package with no tests/fixtures has no sets and no problems", () => {
      expect(readFixtureSets(tempDir())).toEqual({
         sets: new Map(),
         problems: [],
      });
   });

   it("a file not named <connection>.<handle> is test-fixture-name-invalid", () => {
      const dir = packageWith({
         s: {
            "orders.csv": "a\n1\n",
            "shop..orders.csv": "a\n1\n",
            "a.b.c.d.e.csv": "a\n1\n",
         },
      });
      const { problems } = readFixtureSets(dir);
      expect(problems.map((p) => p.code)).toEqual([
         "test-fixture-name-invalid",
         "test-fixture-name-invalid",
         "test-fixture-name-invalid",
      ]);
      expect(problems.every((p) => p.set === "s")).toBe(true);
      expect(problems.map((p) => path.basename(p.file ?? "")).sort()).toEqual([
         "a.b.c.d.e.csv",
         "orders.csv",
         "shop..orders.csv",
      ]);
   });

   it("two files standing in for one table is test-fixture-name-invalid", () => {
      const dir = packageWith({
         s: { "shop.orders.csv": "a\n1\n", "shop.orders.json": "[]" },
      });
      const { problems } = readFixtureSets(dir);
      expect(problems).toHaveLength(1);
      expect(problems[0].code).toBe("test-fixture-name-invalid");
      expect(problems[0].message).toContain("two files");
   });

   it("fixture-set.json: a table's defaults are columns of single values", () => {
      const dir = packageWith({
         s: {
            "fixture-set.json": JSON.stringify({
               defaults: {
                  "shop.orders": null,
                  "shop.items": { tags: ["a", "b"] },
                  "shop.customers": { status: "active", vip: false, n: null },
               },
            }),
         },
      });
      const { sets, problems } = readFixtureSets(dir);
      expect(problems.map((p) => p.message)).toEqual([
         'defaults for "shop.orders" hold columns, each one value: { "status": "complete" }',
         'defaults for "shop.items" hold columns, each one value: { "status": "complete" }',
      ]);
      expect(sets.get("s")?.defaults).toEqual({
         "shop.customers": { status: "active", vip: false, n: null },
      });
   });

   it("fixture-set.json: an unknown zone, and a now with no zone", () => {
      const dir = packageWith({
         zone: {
            "fixture-set.json": JSON.stringify({
               now: "2026-03-01T09:00:00Z",
               timezone: "Not/AZone",
            }),
         },
         local: {
            "fixture-set.json": JSON.stringify({ now: "2026-03-01T09:00:00" }),
         },
      });
      const { sets, problems } = readFixtureSets(dir);
      expect(problems.map((p) => [p.set, p.code]).sort()).toEqual([
         ["local", "test-fixture-set-invalid"],
         ["zone", "test-fixture-set-invalid"],
      ]);
      expect(sets.get("zone")?.timezone).toBeUndefined();
      expect(sets.get("local")?.now).toBeUndefined();
   });

   it("fixture-set.json: an unread key, a bad now, a bad timezone, bad JSON", () => {
      const dir = packageWith({
         keys: {
            "fixture-set.json": JSON.stringify({
               default: {},
               now: "not a time",
               timezone: 3,
            }),
         },
         broken: { "fixture-set.json": "{ nope" },
         array: { "fixture-set.json": "[]" },
      });
      const { problems } = readFixtureSets(dir);
      const keys = problems.filter((p) => p.set === "keys");
      expect(keys.map((p) => p.code)).toEqual([
         "test-fixture-set-invalid",
         "test-fixture-set-invalid",
         "test-fixture-set-invalid",
      ]);
      expect(keys[0].message).toContain('"default" is not read');
      expect(problems.find((p) => p.set === "broken")?.message).toContain(
         "does not parse",
      );
      expect(problems.find((p) => p.set === "array")?.code).toBe(
         "test-fixture-set-invalid",
      );
   });

   it("defaults for a table not named <connection>.<handle> is test-fixture-default-invalid", () => {
      const dir = packageWith({
         s: {
            "fixture-set.json": JSON.stringify({
               defaults: { orders: { a: 1 } },
            }),
         },
      });
      const { problems } = readFixtureSets(dir);
      expect(problems.map((p) => p.code)).toEqual([
         "test-fixture-default-invalid",
      ]);
   });
});

describe("buildFixtureDatabases", () => {
   function setOf(files: Record<string, string>): FixtureSet {
      const dir = packageWith({ s: files });
      const { sets, problems } = readFixtureSets(dir);
      expect(problems).toEqual([]);
      return sets.get("s")!;
   }

   it("loads CSV rows, and a default fills a column the CSV lacks", async () => {
      const set = setOf({ "shop.orders.csv": ORDERS_CSV });
      set.defaults = { "shop.orders": { status: "complete" } };
      const { connections, problems } = await buildLocked(
         { set, inline: [] },
         ["shop"],
         tempDir(),
         {},
      );
      expect(problems).toEqual([]);
      expect(connections.map((c) => c.connection)).toEqual(["shop"]);
      const rows = await query(
         connections[0].setupSQL,
         "SELECT order_id, region, order_total, status FROM orders ORDER BY order_id",
      );
      expect(rows.map((r) => Number(r.order_id))).toEqual([1, 2, 3]);
      expect(rows.map((r) => r.region)).toEqual(["EMEA", "AMER", "EMEA"]);
      expect(rows.map((r) => Number(r.order_total))).toEqual([120, 80.5, 45]);
      expect(rows.map((r) => r.status)).toEqual([
         "complete",
         "complete",
         "complete",
      ]);
   });

   it("inline fixture_rows replace the table; unstated columns take the default or null", async () => {
      // `note` has no default, so a row that leaves it out holds null.
      const set = setOf({
         "shop.orders.csv":
            "order_id,region,order_total,note\n1,EMEA,120.00,first\n2,AMER,80.50,second\n",
      });
      set.defaults = { "shop.orders": { region: "APAC" } };
      const { connections, problems } = await buildLocked(
         {
            set,
            inline: [
               {
                  table: "shop.orders",
                  rows: [{ order_id: 99, order_total: -5 }],
               },
            ],
         },
         ["shop"],
         tempDir(),
         {},
      );
      expect(problems).toEqual([]);
      const rows = await query(connections[0].setupSQL, "SELECT * FROM orders");
      expect(rows).toHaveLength(1);
      expect(Number(rows[0].order_id)).toBe(99);
      expect(Number(rows[0].order_total)).toBe(-5);
      expect(rows[0].region).toBe("APAC");
      expect(rows[0].note).toBeNull();
   });

   it("refuses a fixture for a connection the environment does not declare", async () => {
      const set = setOf({ "shops.orders.csv": ORDERS_CSV });
      const { connections, problems } = await buildLocked(
         { set, inline: [] },
         ["shop"],
         tempDir(),
         {},
      );
      expect(connections.map((c) => c.connection)).toEqual(["shop"]);
      expect(problems.map((p) => p.code)).toEqual([
         "test-fixture-name-invalid",
      ]);
   });

   it("inline rows for a column the file lacks are a test-fixture-unknown-column problem", async () => {
      const set = setOf({ "shop.orders.csv": ORDERS_CSV });
      const { problems } = await buildLocked(
         { set, inline: [{ table: "shop.orders", rows: [{ nope: 1 }] }] },
         ["shop"],
         tempDir(),
         {},
      );
      expect(problems.map((p) => p.code)).toContain(
         "test-fixture-unknown-column",
      );
   });

   it("reads a set's files through the DuckDB lockdown: a fixture that reaches outside the set is unreadable", async () => {
      const set = setOf({ "shop.orders.csv": ORDERS_CSV });
      // A file outside the set, named in place of the set's own.
      const outside = path.join(tempDir(), "secret.csv");
      fs.writeFileSync(outside, "secret\nhunter2\n");
      set.tables.get("shop.orders")!.file = outside;
      const { problems } = await buildLocked(
         { set, inline: [] },
         ["shop"],
         tempDir(),
         {},
      );
      expect(problems.map((p) => p.code)).toEqual(["test-fixture-unreadable"]);
   });

   it("inline rows for a table with no file create it from the rows' values", async () => {
      const { connections, problems } = await buildLocked(
         {
            inline: [
               {
                  table: "shop.extra",
                  rows: [
                     { id: 1, label: "a", ok: true },
                     { id: 2, label: null, ok: false },
                  ],
               },
            ],
         },
         ["shop"],
         tempDir(),
         {},
      );
      expect(problems).toEqual([]);
      const rows = await query(
         connections[0].setupSQL,
         "SELECT id, label, ok FROM extra ORDER BY id",
      );
      expect(rows.map((r) => [Number(r.id), r.label, r.ok])).toEqual([
         [1, "a", true],
         [2, null, false],
      ]);
   });

   it("a two-part name lands in that schema", async () => {
      const set = setOf({
         "shop.analytics.events.csv": "id,kind\n1,click\n2,view\n",
      });
      const { connections } = await buildLocked(
         { set, inline: [] },
         ["shop"],
         tempDir(),
         {},
      );
      const rows = await query(
         connections[0].setupSQL,
         "SELECT count(*) AS n FROM analytics.events",
      );
      expect(Number(rows[0].n)).toBe(2);
   });

   it("a three-part name lands in an attached catalog", async () => {
      const set = setOf({ "shop.warehouse.sales.items.csv": "sku\na\nb\nc\n" });
      const { connections, problems } = await buildLocked(
         { set, inline: [] },
         ["shop"],
         tempDir(),
         {},
      );
      expect(problems).toEqual([]);
      expect(connections[0].files.map((f) => path.basename(f)).sort()).toEqual([
         "shop.duckdb",
         "shop.warehouse.duckdb",
      ]);
      const rows = await query(
         connections[0].setupSQL,
         "SELECT count(*) AS n FROM warehouse.sales.items",
      );
      expect(Number(rows[0].n)).toBe(3);
   });

   it("every named connection gets a database, and duckdb is left alone", async () => {
      const { connections } = await buildLocked(
         { inline: [] },
         ["shop", "other", "duckdb"],
         tempDir(),
         {},
      );
      expect(connections.map((c) => c.connection)).toEqual(["other", "shop"]);
   });

   it("attaches the databases read-only", async () => {
      const set = setOf({ "shop.orders.csv": ORDERS_CSV });
      const { connections } = await buildLocked(
         { set, inline: [] },
         ["shop"],
         tempDir(),
         {},
      );
      // The table is there to delete from, so the refusal is the attachment's.
      const rows = await query(
         connections[0].setupSQL,
         "SELECT count(*) AS n FROM orders",
      );
      expect(Number(rows[0].n)).toBeGreaterThan(0);
      await expect(
         query(connections[0].setupSQL, "DELETE FROM orders"),
      ).rejects.toThrow(/read-only/i);
   });

   it("an inline table not named <connection>.<handle> is a problem", async () => {
      const { problems } = await buildLocked(
         { inline: [{ table: "orders", rows: [{ a: 1 }] }] },
         ["shop"],
         tempDir(),
         {},
      );
      expect(problems.map((p) => p.code)).toEqual([
         "test-fixture-name-invalid",
      ]);
   });

   it("an inline table with an empty part is a problem, as a file name is", async () => {
      const { problems } = await buildLocked(
         { inline: [{ table: "shop..orders", rows: [{ a: 1 }] }] },
         ["shop"],
         tempDir(),
         {},
      );
      expect(problems.map((p) => p.code)).toEqual([
         "test-fixture-name-invalid",
      ]);
   });

   // The setup SQL pins Malloy's `now` (LOCALTIMESTAMP on DuckDB) by defining
   // the undocumented `current_localtimestamp()` macro DuckDB reads it
   // through. If a DuckDB upgrade stops honouring that override, these fail.
   describe("DuckDB upgrade guard: the current_localtimestamp() macro pins LOCALTIMESTAMP", () => {
      async function localTimestamp(clock: {
         now?: string;
         timezone?: string;
      }) {
         const { connections } = await buildLocked(
            { inline: [] },
            ["shop"],
            tempDir(),
            clock,
         );
         const [row] = await query(
            connections[0].setupSQL,
            "SELECT CAST(LOCALTIMESTAMP AS VARCHAR) AS t, current_setting('TimeZone') AS tz",
         );
         return row;
      }

      it("pins LOCALTIMESTAMP to now as UTC wall time with no timezone", async () => {
         const row = await localTimestamp({ now: "2026-03-01T09:00:00Z" });
         expect(row.t).toBe("2026-03-01 09:00:00");
      });

      it("keeps now's milliseconds, with and without a timezone", async () => {
         expect(
            (await localTimestamp({ now: "2026-03-01T09:00:00.500Z" })).t,
         ).toBe("2026-03-01 09:00:00.5");
         expect(
            (
               await localTimestamp({
                  now: "2026-03-01T09:00:00.500Z",
                  timezone: "Europe/Berlin",
               })
            ).t,
         ).toBe("2026-03-01 10:00:00.5");
      });

      it("pins LOCALTIMESTAMP to now's wall time in the timezone, and sets TimeZone", async () => {
         const row = await localTimestamp({
            now: "2026-03-01T09:00:00Z",
            timezone: "Europe/Berlin",
         });
         expect(row.t).toBe("2026-03-01 10:00:00");
         expect(row.tz).toBe("Europe/Berlin");
      });

      it("the pin holds in an expression Malloy writes for `now - 7 days`", async () => {
         const { connections } = await buildLocked(
            { inline: [] },
            ["shop"],
            tempDir(),
            { now: "2026-03-01T09:00:00Z", timezone: "America/Denver" },
         );
         const [row] = await query(
            connections[0].setupSQL,
            "SELECT CAST(LOCALTIMESTAMP - INTERVAL 7 DAY AS VARCHAR) AS t",
         );
         expect(row.t).toBe("2026-02-22 02:00:00");
      });

      it("without now, LOCALTIMESTAMP is the real clock", async () => {
         // In UTC, read between two readings of this process's clock, so a
         // frozen clock (any fixed instant) fails.
         const before = Date.now() - 1000;
         const row = await localTimestamp({ timezone: "UTC" });
         const after = Date.now() + 1000;
         const read = Date.parse(`${String(row.t).replace(" ", "T")}Z`);
         expect(read).toBeGreaterThanOrEqual(before);
         expect(read).toBeLessThanOrEqual(after);
      });
   });
});

describe("localWallTime", () => {
   const instant = new Date("2026-03-01T09:00:00Z");
   it("is UTC wall time with no zone", () => {
      expect(localWallTime(instant)).toBe("2026-03-01 09:00:00");
   });
   it("reads the wall time in a zone", () => {
      expect(localWallTime(instant, "Europe/Berlin")).toBe(
         "2026-03-01 10:00:00",
      );
      expect(localWallTime(instant, "America/Denver")).toBe(
         "2026-03-01 02:00:00",
      );
      expect(localWallTime(instant, "Asia/Kolkata")).toBe(
         "2026-03-01 14:30:00",
      );
      expect(localWallTime(instant, "UTC")).toBe("2026-03-01 09:00:00");
   });
   it("crosses midnight backwards and follows summer time", () => {
      expect(
         localWallTime(new Date("2026-03-01T03:00:00Z"), "America/Los_Angeles"),
      ).toBe("2026-02-28 19:00:00");
      expect(
         localWallTime(new Date("2026-07-01T12:00:00Z"), "Europe/Berlin"),
      ).toBe("2026-07-01 14:00:00");
   });
   it("midnight is 00, not 24", () => {
      expect(
         localWallTime(new Date("2026-03-01T23:00:00Z"), "Europe/Berlin"),
      ).toBe("2026-03-02 00:00:00");
   });
});

describe("sqlLiteral", () => {
   it("writes DuckDB literals", () => {
      expect(sqlLiteral(null)).toBe("NULL");
      expect(sqlLiteral(undefined)).toBe("NULL");
      expect(sqlLiteral(3)).toBe("3");
      expect(sqlLiteral(Number.NaN)).toBe("NULL");
      expect(sqlLiteral(true)).toBe("TRUE");
      expect(sqlLiteral("it's")).toBe("'it''s'");
      expect(sqlLiteral(new Date("2026-03-01T09:00:00Z"))).toBe(
         "TIMESTAMP '2026-03-01 09:00:00'",
      );
   });
});

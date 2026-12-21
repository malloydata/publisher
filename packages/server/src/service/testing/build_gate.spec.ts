// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { pathToFileURL } from "url";
import {
   gateSQL,
   gateTestOfForSpec,
   gateTestsFor,
   gateTestsOf,
   runBuildGate,
   type GateTest,
} from "./build_gate";
import { BuildCancelledError } from "../materialization/domain/build_cancelled";
import { readTestNote } from "./test_note";
import type { TestPlacement } from "../core/annotations/test_keys";

// Which tests the build gate runs, and the SQL it writes. The gate's place
// in a build is proven over real tables in
// materialization/run/build_test_gate.spec.ts (a database build) and
// materialization/run/extract_build.spec.ts (an extract).

function gated(
   note: string,
   placement: TestPlacement,
   subject: string,
   override?: { severity?: string; max_failures?: number },
): GateTest | undefined {
   const { tests, findings } = readTestNote(note, placement, subject);
   expect(findings).toEqual([]);
   return gateTestOfForSpec(tests[0], override);
}

describe("which tests the build gate runs", () => {
   it("runs a source's or a column's error-severity check that the table can answer", () => {
      expect(gated("#(test) unique", "dimension", "orders.order_id")).toEqual({
         name: "orders.order_id.unique",
         column: "order_id",
         check: { kind: "unique" },
         maxFailures: 0,
      });
      expect(gated("#(test) rows.min=1", "source", "orders")).toMatchObject({
         name: "orders.rows",
         check: { kind: "rows", min: 1 },
      });
      expect(
         gated('#(test) unique=["a", "b"] max_failures=2', "source", "orders"),
      ).toMatchObject({
         check: { kind: "unique", fields: ["a", "b"] },
         maxFailures: 2,
      });
   });

   it("leaves out what a warning, a skip, an xfail or a fixture-only test declares", () => {
      expect(
         gated('#(test) not_null severity="warn"', "dimension", "o.x"),
      ).toBeUndefined();
      expect(
         gated('#(test) not_null skip="later"', "dimension", "o.x"),
      ).toBeUndefined();
      expect(
         gated('#(test) not_null xfail="known"', "dimension", "o.x"),
      ).toBeUndefined();
      expect(
         gated('#(test) not_null on="fixtures"', "dimension", "o.x"),
      ).toBeUndefined();
   });

   it("leaves out what the new table alone cannot answer", () => {
      // Another source, a Malloy filter, a measure, a joined field.
      expect(
         gated('#(test) relationships="customers.id"', "dimension", "o.c"),
      ).toBeUndefined();
      expect(
         gated('#(test) use="bad_rows"', "source", "orders"),
      ).toBeUndefined();
      expect(
         gated('#(test) not_null where="x > 1"', "dimension", "o.x"),
      ).toBeUndefined();
      expect(
         gated("#(test) range.min=0", "measure", "o.revenue"),
      ).toBeUndefined();
      expect(
         gated("#(test) not_null", "dimension", "o.customer.name"),
      ).toBeUndefined();
   });

   it("leaves out a test that reads as the caller or with givens of its own", () => {
      expect(
         gated('#(test) rows.min=1 run_as="caller"', "source", "orders"),
      ).toBeUndefined();
      expect(
         gated('#(test) rows.min=1 givens.REGION="emea"', "source", "orders"),
      ).toBeUndefined();
      expect(gated("#(test) rows.min=1", "source", "orders")).toBeDefined();
   });

   it("follows a publisher.json override: lowered to warn, it holds no build", () => {
      expect(
         gated("#(test) unique", "dimension", "o.id", { severity: "warn" }),
      ).toBeUndefined();
      expect(
         gated("#(test) unique", "dimension", "o.id", { max_failures: 3 }),
      ).toMatchObject({ maxFailures: 3 });
   });
});

describe("the SQL the gate writes", () => {
   const test = (check: GateTest["check"], column = "region"): GateTest => ({
      name: "t",
      column,
      check,
      maxFailures: 0,
   });

   it("quotes names and values for the dialect", () => {
      expect(
         gateSQL(
            test({ kind: "accepted_values", values: ["a'b", "c\\d", 3] }),
            '"t"',
            "duckdb",
         ),
      ).toBe(
         `SELECT COUNT(*) AS n FROM "t" WHERE "region" IS NOT NULL AND "region" NOT IN ('a''b', 'c\\d', 3)`,
      );
      expect(
         gateSQL(
            test({ kind: "accepted_values", values: ["a'b", "c\\d"] }),
            "`t`",
            "standardsql",
         ),
      ).toBe(
         "SELECT COUNT(*) AS n FROM `t` WHERE `region` IS NOT NULL AND `region` NOT IN ('a\\'b', 'c\\\\d')",
      );
      // MySQL: a backslash as CHAR(92), read alike with or without
      // NO_BACKSLASH_ESCAPES.
      expect(
         gateSQL(
            test({ kind: "accepted_values", values: ["a'b", "c\\d"] }),
            "`t`",
            "mysql",
         ),
      ).toBe(
         "SELECT COUNT(*) AS n FROM `t` WHERE `region` IS NOT NULL AND `region` NOT IN ('a''b', CONCAT('c', CHAR(92 USING utf8mb4), 'd'))",
      );
   });

   it("counts a composite key's repeats, ignoring a key with a null part", () => {
      expect(
         gateSQL(
            {
               name: "t",
               check: { kind: "unique", fields: ["a", "b"] },
               maxFailures: 0,
            },
            '"t"',
            "postgres",
         ),
      ).toBe(
         `SELECT COUNT(*) AS n FROM (SELECT "a", "b" FROM "t" WHERE "a" IS NOT NULL AND "b" IS NOT NULL GROUP BY "a", "b" HAVING COUNT(*) > 1) AS dupes`,
      );
   });

   it("refuses a bound that is not a finite number", () => {
      expect(() =>
         gateSQL(test({ kind: "range", min: Number.NaN }), '"t"', "duckdb"),
      ).toThrow("is not a number");
   });
});

describe("runBuildGate", () => {
   it("judges recency against the clock, and leaves out a column the table lacks", async () => {
      const now = Date.parse("2026-03-01T12:00:00Z");
      const { verdicts, skipped } = await runBuildGate(
         [
            {
               name: "o.recency",
               check: {
                  kind: "recency",
                  field: "loaded_at",
                  maxAgeMs: 3_600_000,
                  maxAge: "1h",
               },
               maxFailures: 0,
            },
            {
               name: "o.gone.not_null",
               column: "gone",
               check: { kind: "not_null" },
               maxFailures: 0,
            },
         ],
         {
            table: '"t"',
            dialect: "duckdb",
            columns: ["loaded_at"],
            read: async () => ({ rows: [{ n: "2026-03-01 09:00:00" }] }),
         },
         now,
      );
      expect(skipped).toEqual(["o.gone.not_null"]);
      expect(verdicts).toEqual([
         {
            name: "o.recency",
            passed: false,
            failures: 1,
            maxFailures: 0,
            message: "the newest loaded_at is older than 1h",
         },
      ]);
   });
});

describe("runBuildGate on what a warehouse answers", () => {
   const recency: GateTest = {
      name: "o.recency",
      check: {
         kind: "recency",
         field: "loaded_at",
         maxAgeMs: 3_600_000,
         maxAge: "1h",
      },
      maxFailures: 0,
   };

   it("reads BigQuery's timestamp object by its value", async () => {
      const { verdicts } = await runBuildGate(
         [recency],
         {
            table: "`t`",
            dialect: "standardsql",
            columns: ["loaded_at"],
            read: async () => ({
               rows: [{ n: { value: "2026-03-01T11:30:00.000Z" } }],
            }),
         },
         Date.parse("2026-03-01T12:00:00Z"),
      );
      expect(verdicts[0]).toMatchObject({ passed: true });
   });

   it("on an empty table with no columns known, runs only rows and recency", async () => {
      const sql: string[] = [];
      const { verdicts, skipped } = await runBuildGate(
         [
            recency,
            { name: "o.rows", check: { kind: "rows", min: 1 }, maxFailures: 0 },
            {
               name: "o.x.not_null",
               column: "x",
               check: { kind: "not_null" },
               maxFailures: 0,
            },
         ],
         {
            table: '"t"',
            dialect: "duckdb",
            read: async (s) => {
               sql.push(s);
               return { rows: [] };
            },
         },
      );
      expect(sql).toEqual(['SELECT * FROM "t" LIMIT 1']);
      expect(skipped).toEqual(["o.x.not_null"]);
      expect(verdicts.map((v) => [v.name, v.passed])).toEqual([
         ["o.recency", false],
         ["o.rows", false],
      ]);
   });

   it("starts no further check once the build is cancelled", async () => {
      const controller = new AbortController();
      const sql: string[] = [];
      const run = runBuildGate(
         [
            { name: "o.rows", check: { kind: "rows", min: 1 }, maxFailures: 0 },
            {
               name: "o.rows2",
               check: { kind: "rows", max: 9 },
               maxFailures: 0,
            },
         ],
         {
            table: '"t"',
            dialect: "duckdb",
            columns: ["id"],
            signal: controller.signal,
            read: async (s) => {
               sql.push(s);
               controller.abort();
               return { rows: [{ n: 1 }] };
            },
         },
      );
      await expect(run).rejects.toBeInstanceOf(BuildCancelledError);
      expect(sql).toHaveLength(1);
   });

   it("holds a row count and recency to max_failures, as a data run does", async () => {
      const { verdicts } = await runBuildGate(
         [
            { ...recency, maxFailures: 1 },
            { name: "o.rows", check: { kind: "rows", min: 1 }, maxFailures: 1 },
         ],
         { table: '"t"', dialect: "duckdb", read: async () => ({ rows: [] }) },
      );
      expect(verdicts.map((v) => [v.name, v.passed, v.failures])).toEqual([
         ["o.recency", true, 1],
         ["o.rows", true, 1],
      ]);
   });
});

describe("which source's gate a build reads", () => {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gate-keys-"));
   const url = pathToFileURL(path.join(dir, "models/orders.malloy")).href;
   const declared = (note: string) =>
      readTestNote(note, "source", "orders", {
         url,
         range: {
            start: { line: 0, character: 0 },
            end: { line: 0, character: 0 },
         },
      }).tests;

   it("finds an extract's gate by its package-relative id, and no namesake's", () => {
      const gates = gateTestsOf([declared("#(test) rows.min=1")], dir);
      expect(gateTestsFor(gates, `orders@${url}`)?.map((t) => t.name)).toEqual([
         "orders.rows",
      ]);
      expect(
         gateTestsFor(gates, "orders@models/orders.malloy")?.map((t) => t.name),
      ).toEqual(["orders.rows"]);
      expect(gateTestsFor(gates, "orders@models/other.malloy")).toBeUndefined();
   });

   it("an override the runner refuses changes nothing in the gate", () => {
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({
            tests: {
               overrides: {
                  "orders.rows": { severity: "fatal", max_failures: -1 },
               },
            },
         }),
      );
      const gates = gateTestsOf([declared("#(test) rows.min=1")], dir);
      expect(gateTestsFor(gates, `orders@${url}`)).toMatchObject([
         { name: "orders.rows", maxFailures: 0 },
      ]);
   });
});

// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { duckdbFileReadIn, namesFile } from "./duckdb_describe";
import {
   genericDatabaseMessage,
   readsTable,
   refusedDuckdbOrigin,
   relayedForProxy,
   shapesReadBy,
} from "./proxy_route";

describe("the describe route's DuckDB refusal", () => {
   it("refuses every DuckDB-family origin, naming the file the SQL reads when it reads one", async () => {
      expect(
         await refusedDuckdbOrigin("lake", "SELECT id FROM main.t"),
      ).toContain("is never a DuckDB, DuckLake or MotherDuck connection");
      expect(
         await refusedDuckdbOrigin("lake", "SELECT * FROM read_csv('/x.csv')"),
      ).toContain("the table function read_csv reads a file");
   });
});

describe("duckdbFileReadIn: every form DuckDB reads as a file", () => {
   let dir: string;
   let duck: DuckDBConnection;

   beforeAll(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "extract-route-"));
      duck = new DuckDBConnection("duckdb", path.join(dir, "route.duckdb"));
      await duck.runSQL("CREATE TABLE t (id INTEGER)");
   });

   afterAll(async () => {
      await duck.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("finds a file in a dotted, quoted or compressed name, and in any part of one", async () => {
      for (const [sql, file] of [
         ["SELECT * FROM 'x.csv'", "x.csv"],
         ["SELECT * FROM x.csv", "x.csv"],
         ['SELECT * FROM "x"."csv"', "x.csv"],
         ["SELECT * FROM x.csv.gz", "x.csv.gz"],
         ['SELECT * FROM "data/x"."parquet"', "data/x.parquet"],
         ['SELECT * FROM "data/sub".t', "data/sub.t"],
         ["SELECT * FROM main.t JOIN 'y.json' ON true", "y.json"],
      ]) {
         expect(await duckdbFileReadIn(sql), sql).toBe(file);
      }
      expect(namesFile('"x"."csv"')).toBe(true);
      expect(namesFile("db.main.orders")).toBe(false);
   });

   it("refuses a name the catalog does not list, but not the query's own WITH names", async () => {
      const isCatalogEntry = async (parts: readonly string[]) => {
         const name = parts[parts.length - 1].replace(/'/g, "''");
         const r = await duck.runSQL(
            `SELECT count(*)::INTEGER AS n FROM duckdb_tables() WHERE table_name = '${name}'`,
         );
         return Number(r.rows[0]?.n) > 0;
      };
      expect(
         await duckdbFileReadIn("SELECT id FROM t", isCatalogEntry),
      ).toBeUndefined();
      expect(
         await duckdbFileReadIn(
            "WITH w AS (SELECT id FROM t) SELECT id FROM w",
            isCatalogEntry,
         ),
      ).toBeUndefined();
      expect(
         await duckdbFileReadIn("SELECT * FROM nowhere", isCatalogEntry),
      ).toBe("nowhere");
   });

   it("throws on SQL it cannot parse, never passing it", async () => {
      await expect(duckdbFileReadIn("SELECT FROM (")).rejects.toThrow();
   });
});

describe("the describe route's reads and relay", () => {
   it("keeps only the table references the SQL reads", () => {
      const sql = "SELECT base.a FROM public.orders as base";
      expect(readsTable(sql, "public.orders")).toBe(true);
      expect(readsTable(sql, "public.secret")).toBe(false);
      expect(readsTable("SELECT 1 FROM `p.d.t` AS b", "p.d.t")).toBe(true);
      expect(
         shapesReadBy(sql, [
            {
               name: "a",
               projection: {
                  kind: "table",
                  tablePath: "public.orders",
                  column: "a",
               },
            },
            {
               name: "b",
               aggregate: {
                  fn: "sum",
                  operand: {
                     kind: "table",
                     tablePath: "public.secret",
                     column: "x",
                  },
               },
            },
         ]),
      ).toEqual([
         {
            name: "a",
            projection: {
               kind: "table",
               tablePath: "public.orders",
               column: "a",
            },
         },
         { name: "b", aggregate: { fn: "sum" } },
      ]);
   });

   it("relays a database's error with its folded values and suggestions taken out", () => {
      expect(
         genericDatabaseMessage(
            "pg could not describe q: Conversion Error: Could not convert string 's3cr3t' to INT32\nLINE 1: SELECT ...",
         ),
      ).toBe(
         "pg could not describe q: Conversion Error: Could not convert string '…' to INT32",
      );
      expect(
         genericDatabaseMessage(
            'duck could not describe q: Binder Error: Referenced column "nme" not found. Did you mean "name"?',
         ),
      ).toBe(
         'duck could not describe q: Binder Error: Referenced column "nme" not found.',
      );
      const d = relayedForProxy({
         columns: [],
         notices: [],
         findings: [
            {
               code: "extract-origin-unreachable",
               severity: "error",
               location: {},
               message: "pg could not describe q: invalid input 'top secret'",
               why: "w",
               fix: [],
            },
         ],
      });
      expect(d.findings[0].message).toBe(
         "pg could not describe q: invalid input '…'",
      );
   });
});

// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { Connection } from "@malloydata/malloy";
import { namesFile } from "../duckdb/duckdb_file_names";
import { duckdbFileReadIn } from "./duckdb_describe";
import {
   ORIGIN_REFUSED_MESSAGE,
   ORIGIN_TIMEOUT_MESSAGE,
   duckdbOriginRefusal,
   shownPath,
   relayedForProxy,
   shapesReadBy,
} from "./proxy_route";

describe("the describe route's DuckDB refusal", () => {
   const duck = { dialectName: "duckdb" } as unknown as Connection;
   const refusedDuckdbOrigin = (name: string, type: string, sql: string) =>
      duckdbOriginRefusal(duck, name, type, sql);

   it("refuses nothing on a connection of another dialect", async () => {
      expect(
         await duckdbOriginRefusal(
            { dialectName: "postgres" } as unknown as Connection,
            "pg",
            "postgres",
            "SELECT * FROM read_csv('/x.csv')",
         ),
      ).toBeUndefined();
   });

   it("refuses every DuckDB-family origin, naming the file the SQL reads when it reads one", async () => {
      expect(
         await refusedDuckdbOrigin("lake", "ducklake", "SELECT id FROM main.t"),
      ).toBe(
         "'lake' is a DuckLake connection, which can read files when it describes a query: an extract's origin through a publisher proxy is never a DuckDB, DuckLake or MotherDuck connection",
      );
      expect(
         await refusedDuckdbOrigin("md", "motherduck", "SELECT 1"),
      ).toContain("'md' is a MotherDuck connection");
      expect(
         await refusedDuckdbOrigin(
            "lake",
            "duckdb",
            "SELECT * FROM read_csv('/x.csv')",
         ),
      ).toContain("the table function read_csv reads a file");
      const refused = await refusedDuckdbOrigin(
         "lake",
         "duckdb",
         "SELECT * FROM 'https://u:pw@example.com/x.csv?sig=s3cr3t'",
      );
      expect(refused).toContain(
         "https://<userinfo>@example.com/x.csv reads a file",
      );
      expect(refused).not.toMatch(/s3cr3t|pw/);
      expect(
         shownPath(
            "abfss://container:key@account.dfs.core.windows.net/x.parquet?sig=1",
         ),
      ).toBe("abfss://<userinfo>@account.dfs.core.windows.net/x.parquet");
      expect(shownPath("data/x.csv")).toBe("data/x.csv");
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
   const shapes = [
      {
         name: "a",
         projection: {
            kind: "table" as const,
            tablePath: "public.orders",
            column: "a",
         },
      },
      {
         name: "b",
         aggregate: {
            fn: "sum",
            operand: {
               kind: "table" as const,
               tablePath: "public.secret",
               column: "x",
            },
         },
      },
   ];

   it("compares a table as Postgres folds it, and refuses a path that is not identifiers", async () => {
      const ref = (tablePath: string) => [
         {
            name: "a",
            projection: { kind: "table" as const, tablePath, column: "a" },
         },
      ];
      const kept = async (sql: string, tablePath: string) =>
         (await shapesReadBy(sql, "postgres", ref(tablePath)))[0].projection !==
         undefined;
      // A non-ASCII literal first: the parse's offset is in bytes.
      const plain = "SELECT 'é' AS x, base.a FROM Public.Orders AS base";
      expect(await kept(plain, "public.orders")).toBe(true);
      expect(await kept(plain, "PUBLIC.ORDERS")).toBe(true);
      expect(await kept(plain, '"Public"."Orders"')).toBe(false);
      const quoted = 'SELECT base.a FROM "Public"."Orders" AS base';
      expect(await kept(quoted, '"Public"."Orders"')).toBe(true);
      expect(await kept(quoted, "Public.Orders")).toBe(false);
      expect(await kept(quoted, '"Public".Orders')).toBe(false);
      expect(await kept(plain, "public.orders; DROP TABLE x")).toBe(false);
      expect(await kept(plain, "public.orders AS o")).toBe(false);
   });

   it("keeps only the table references the parse of the SQL reads, never one its text merely names", async () => {
      // public.secret is in a string literal and a comment, never read.
      const sql =
         "SELECT base.a, 'public.secret' AS s FROM public.orders as base -- public.secret";
      expect(await shapesReadBy(sql, "postgres", shapes)).toEqual([
         shapes[0],
         { name: "b", aggregate: { fn: "sum" } },
      ]);
      expect(
         await shapesReadBy(
            'WITH secret AS (SELECT 1) SELECT * FROM public.orders JOIN "public"."secret" ON true',
            "postgres",
            shapes,
         ),
      ).toEqual(shapes);
      // A SQL the parse cannot read, or a dialect with no parse, reads none.
      expect(await shapesReadBy("SELECT FROM (", "postgres", shapes)).toEqual([
         { name: "a" },
         { name: "b", aggregate: { fn: "sum" } },
      ]);
      expect(await shapesReadBy(sql, "snowflake", shapes)).toEqual([
         { name: "a" },
         { name: "b", aggregate: { fn: "sum" } },
      ]);
      // BigQuery's describe checks each projection against its dry run.
      expect(
         await shapesReadBy("SELECT 1 FROM `p.d.t`", "standardsql", shapes),
      ).toEqual(shapes);
   });

   it("drops an operand whose table the SQL does not read", async () => {
      const sql = "SELECT base.a FROM public.orders as base";
      expect(
         await shapesReadBy(sql, "postgres", [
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

   it("relays a database's error as a fixed message for its class, never the driver's text", () => {
      const unreachable = (message: string) => ({
         code: "extract-origin-unreachable" as const,
         severity: "error" as const,
         location: {},
         message,
         why: "w",
         fix: [],
      });
      const d = relayedForProxy("pg", {
         columns: [],
         notices: [],
         findings: [
            unreachable(
               'pg could not describe q: Binder Error: column "nme" not found. Did you mean "name"? \'s3cr3t\'',
            ),
            unreachable(
               "pg could not describe q: the describe did not answer within the describe's 500 ms timeout",
            ),
            // A chained proxy's timeout, in the proxy's own fixed form.
            unreachable(
               "remote could not describe q: the remote did not answer within the describe's timeout",
            ),
         ],
      });
      expect(d.findings.map((f) => f.message)).toEqual([
         ORIGIN_REFUSED_MESSAGE,
         ORIGIN_TIMEOUT_MESSAGE,
         ORIGIN_TIMEOUT_MESSAGE,
      ]);
   });
});

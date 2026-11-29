// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { inlinedEndColumn } from "./ducklake_table_stats";
import { readTableStats, statsCountRows } from "./table_metadata_read";

/**
 * A DuckLake connection's table stats, read from its catalog's metadata
 * tables and never by counting the table. Stub connections answer the
 * catalog statements for the arithmetic and the failure shapes; a real
 * DuckLake (a DuckDB-file catalog in a temp directory) is checked against
 * `count(*)` through inlined rows, deletes of every kind, a flush and a
 * rewrite. Every statement the read sends is held to name no lake table.
 */

const NOW = () => new Date("2026-11-29T12:00:00.000Z");

type Rows = Record<string, unknown>[];

/** A DuckDB-dialect connection answering each statement by the first matching rule. */
function stubLake(rules: [RegExp, Rows | Error][]) {
   const sent: string[] = [];
   return {
      sent,
      connection: {
         dialectName: "duckdb",
         async runSQL(sql: string) {
            sent.push(sql);
            const rule = rules.find(([re]) => re.test(sql));
            if (!rule) return { rows: [], totalRows: 0 };
            if (rule[1] instanceof Error) throw rule[1];
            return { rows: rule[1], totalRows: rule[1].length };
         },
      } as never,
   };
}

/** The rules every stub shares: the table is a DuckLake table `lake.main.t`. */
const LOCATED: [RegExp, Rows][] = [
   [/duckdb_views\(\)/, [{ tables: 1, views: 0 }]],
   [
      /type = 'ducklake'/,
      [{ database_name: "lake", schema_name: "main", table_name: "t" }],
   ],
];

/** A files row of the catalog's summary statement. */
function files(over: Record<string, unknown> = {}): [RegExp, Rows] {
   return [
      /WITH tbl AS/,
      [
         {
            table_id: 7,
            uncounted_files: 0,
            file_rows: 1000,
            deleted: 0,
            unknown_deletes_bound: 0,
            bytes: 4096,
            last_modified: "2026-11-28T10:00:00.000Z",
            ...over,
         },
      ],
   ];
}

/** No statement counts a table of the lake: only DuckDB's and the catalog's own. */
function expectNoLakeScan(sent: string[]): void {
   for (const sql of sent) {
      expect(sql).not.toMatch(/FROM\s+"?lake"?\s*\./i);
      expect(sql).not.toMatch(/count\(\*\)\s+AS\s+n\s+FROM\s+"?lake/i);
   }
}

describe("DuckLake stats from the catalog (stubbed)", () => {
   it("answers the files' rows exactly when nothing is deleted or inlined", async () => {
      const { connection, sent } = stubLake([
         ...LOCATED,
         files(),
         [/ducklake_inlined_data_tables/, []],
         [/ducklake_inlined_delete_7/, [{ n: 0 }]],
      ]);
      const stats = await readTableStats({
         connection,
         connectionType: "ducklake",
         tablePath: "main.t",
         now: NOW,
      });
      expect(stats).toEqual({
         status: "answered",
         resource: "main.t",
         method: "catalog",
         asOf: "2026-11-29T12:00:00.000Z",
         rowCount: 1000,
         bytes: 4096,
         lastModified: "2026-11-28T10:00:00.000Z",
      });
      expectNoLakeScan(sent);
      // The metadata tables are read in the attached catalog's metadata catalog.
      expect(sent.some((s) => s.includes('"__ducklake_metadata_lake"'))).toBe(
         true,
      );
   });

   it("subtracts deletes and inlined deletes, and adds live inlined rows, exactly", async () => {
      const { connection, sent } = stubLake([
         ...LOCATED,
         files({ deleted: 200 }),
         [
            /ducklake_inlined_data_tables/,
            [{ table_name: "ducklake_inlined_data_7_1" }],
         ],
         [/ducklake_inlined_data_7_1/, [{ n: 5 }]],
         [/ducklake_inlined_delete_7/, [{ n: 3 }]],
      ]);
      const stats = await readTableStats({
         connection,
         connectionType: "ducklake",
         tablePath: "main.t",
         now: NOW,
      });
      expect(stats).toMatchObject({ status: "answered", rowCount: 802 });
      expect(stats).not.toHaveProperty("rowCountBand");
      expectNoLakeScan(sent);
   });

   it("reads the metadata tables in the configured metadata schema", async () => {
      const { connection, sent } = stubLake([
         ...LOCATED,
         files(),
         [/ducklake_inlined_data_tables/, []],
      ]);
      await readTableStats({
         connection,
         connectionType: "ducklake",
         tablePath: "main.t",
         ducklakeMetadataSchema: "meta",
      });
      expect(
         sent.some((s) => s.includes('"__ducklake_metadata_lake"."meta"')),
      ).toBe(true);
   });

   it("reads a catalog with no inlined-delete table as no inlined deletes", async () => {
      const { connection } = stubLake([
         ...LOCATED,
         files({ deleted: 10 }),
         [/ducklake_inlined_data_tables/, []],
         [
            /ducklake_inlined_delete_7/,
            new Error(
               "Catalog Error: Table with name ducklake_inlined_delete_7 does not exist!",
            ),
         ],
      ]);
      const stats = await readTableStats({
         connection,
         connectionType: "ducklake",
         tablePath: "main.t",
      });
      expect(stats).toMatchObject({ status: "answered", rowCount: 990 });
      expect(stats).not.toHaveProperty("rowCountBand");
   });

   it("answers an estimate with a band where the catalog leaves deletes unaccounted", async () => {
      // A delete file with no delete_count, of a data file of 300 rows.
      const unknownCount = stubLake([
         ...LOCATED,
         files({ deleted: 100, unknown_deletes_bound: 300 }),
         [/ducklake_inlined_data_tables/, []],
         [/ducklake_inlined_delete_7/, [{ n: 0 }]],
      ]);
      expect(
         await readTableStats({
            connection: unknownCount.connection,
            connectionType: "ducklake",
            tablePath: "main.t",
         }),
      ).toMatchObject({
         status: "answered",
         method: "catalog",
         rowCount: 900,
         rowCountBand: { low: 600, high: 900 },
      });
      // An inlined-delete table that exists and does not read.
      const unreadDeletes = stubLake([
         ...LOCATED,
         files({ deleted: 100 }),
         [/ducklake_inlined_data_tables/, []],
         [/ducklake_inlined_delete_7/, new Error("connection reset")],
      ]);
      expect(
         await readTableStats({
            connection: unreadDeletes.connection,
            connectionType: "ducklake",
            tablePath: "main.t",
         }),
      ).toMatchObject({
         rowCount: 900,
         rowCountBand: { low: 0, high: 900 },
      });
   });

   it("answers unsupported, and never counts, when the catalog cannot answer", async () => {
      const cases: [string, [RegExp, Rows | Error][]][] = [
         ["unread", [...LOCATED, [/WITH tbl AS/, new Error("catalog down")]]],
         ["unlisted", [...LOCATED, files({ table_id: null })]],
         ["uncounted", [...LOCATED, files({ uncounted_files: 1 })]],
         [
            "inlined unread",
            [
               ...LOCATED,
               files(),
               [/ducklake_inlined_data_tables/, new Error("catalog down")],
            ],
         ],
         // The table is not in a DuckLake catalog the session attached.
         [
            "not a lake table",
            [[/duckdb_views\(\)/, [{ tables: 1, views: 0 }]]],
         ],
      ];
      for (const [name, rules] of cases) {
         const { connection, sent } = stubLake(rules);
         const stats = await readTableStats({
            connection,
            connectionType: "ducklake",
            tablePath: "main.t",
            now: NOW,
         });
         expect(stats, name).toMatchObject({
            status: "unsupported",
            resource: "main.t",
            method: "catalog",
            asOf: "2026-11-29T12:00:00.000Z",
         });
         expect(typeof stats.reason, name).toBe("string");
         expect(
            sent.some((s) => /count\(\*\) AS n FROM "?main/i.test(s)),
            name,
         ).toBe(false);
         expectNoLakeScan(sent);
      }
   });

   it("names an inlined row's end snapshot as the catalog's format does", () => {
      expect(inlinedEndColumn("1.0")).toBe("end_snapshot");
      expect(inlinedEndColumn("0.3")).toBe("end_snapshot");
      expect(inlinedEndColumn("1.1")).toBe("_ducklake_end_snapshot");
      expect(inlinedEndColumn("2.0")).toBe("_ducklake_end_snapshot");
      expect(inlinedEndColumn(null)).toBe("end_snapshot");
   });

   it("answers a view unsupported without reading the catalog's files", async () => {
      const { connection, sent } = stubLake([
         [/duckdb_views\(\)/, [{ tables: 0, views: 1 }]],
      ]);
      expect(
         await readTableStats({
            connection,
            connectionType: "ducklake",
            tablePath: "main.v",
         }),
      ).toMatchObject({
         status: "unsupported",
         reason: "Stats are not read for a view",
      });
      expect(sent.some((s) => s.includes("WITH tbl AS"))).toBe(false);
   });

   it("is read whether or not the caller declines a count, since it never counts", async () => {
      const { connection } = stubLake([
         ...LOCATED,
         files(),
         [/ducklake_inlined_data_tables/, []],
      ]);
      expect(
         await readTableStats({
            connection,
            connectionType: "ducklake",
            tablePath: "main.t",
            countRows: false,
         }),
      ).toMatchObject({ status: "answered", rowCount: 1000 });
      expect(statsCountRows("duckdb", "ducklake")).toBe(false);
      expect(statsCountRows("duckdb", "duckdb")).toBe(true);
      expect(statsCountRows("duckdb", "motherduck")).toBe(true);
   });
});

describe("DuckLake stats from a real catalog", () => {
   const root = mkdtempSync(join(tmpdir(), "ducklake-stats-"));
   let duckdb: DuckDBConnection;
   const sent: string[] = [];
   /** The connection the read sees: every statement it sends is recorded. */
   let recording: DuckDBConnection;

   beforeAll(async () => {
      duckdb = new DuckDBConnection("lakestats", join(root, "primary.duckdb"));
      await duckdb.runSQL("INSTALL ducklake; LOAD ducklake;");
      await duckdb.runSQL(
         `ATTACH 'ducklake:${join(root, "cat.ducklake")}' AS lake (DATA_PATH '${join(root, "data")}/', DATA_INLINING_ROW_LIMIT 10)`,
      );
      recording = new Proxy(duckdb, {
         get(target, prop, receiver) {
            if (prop === "runSQL") {
               return (sql: string, options?: unknown) => {
                  sent.push(sql);
                  return target.runSQL(sql, options as never);
               };
            }
            return Reflect.get(target, prop, receiver);
         },
      });
   });
   afterAll(async () => {
      await duckdb.close();
      rmSync(root, { recursive: true, force: true });
   });

   /** The stats answer and the table's own count, side by side. */
   async function both(table: string) {
      sent.length = 0;
      const stats = await readTableStats({
         connection: recording,
         connectionType: "ducklake",
         tablePath: `lake.main.${table}`,
      });
      const scanned = [...sent];
      const counted = await duckdb.runSQL(
         `SELECT count(*) AS n FROM lake.main.${table}`,
      );
      return {
         stats,
         count: Number((counted.rows[0] as { n: unknown }).n),
         scanned,
      };
   }

   it("matches count(*) through inserts, deletes of every kind, a flush and a rewrite, without scanning the table", async () => {
      const steps = [
         "CREATE TABLE lake.main.t AS SELECT range AS i FROM range(1000)",
         // A delete file.
         "DELETE FROM lake.main.t WHERE i < 100",
         // An inlined delete of a file's row.
         "DELETE FROM lake.main.t WHERE i = 500",
         // Inlined rows, one then deleted while still inlined.
         "INSERT INTO lake.main.t VALUES (5000), (5001)",
         "DELETE FROM lake.main.t WHERE i = 5000",
         // A second delete file of the same data file replaces the first.
         "DELETE FROM lake.main.t WHERE i BETWEEN 100 AND 199",
         "CALL ducklake_flush_inlined_data('lake')",
         "UPDATE lake.main.t SET i = i + 1 WHERE i < 300",
         "CALL ducklake_rewrite_data_files('lake', 't', delete_threshold => 0)",
      ];
      for (const step of steps) {
         await duckdb.runSQL(step);
         const { stats, count, scanned } = await both("t");
         expect(stats, step).toMatchObject({
            status: "answered",
            method: "catalog",
            rowCount: count,
         });
         expect(stats, step).not.toHaveProperty("rowCountBand");
         expect(typeof stats.bytes, step).toBe("number");
         expect(typeof stats.lastModified, step).toBe("string");
         // Only DuckDB's own catalog and the lake's metadata catalog are read.
         for (const sql of scanned) {
            expect(sql, step).not.toMatch(/FROM\s+"?lake"?\s*\.\s*"?main/i);
         }
      }
   });

   it("answers a table held only inlined, and an empty one", async () => {
      await duckdb.runSQL(
         "CREATE TABLE lake.main.small AS SELECT range AS i FROM range(5)",
      );
      await duckdb.runSQL("DELETE FROM lake.main.small WHERE i < 2");
      const small = await both("small");
      expect(small.stats).toMatchObject({
         status: "answered",
         rowCount: 3,
         bytes: 0,
      });
      expect(small.count).toBe(3);
      await duckdb.runSQL("CREATE TABLE lake.main.empty (i INTEGER)");
      const empty = await both("empty");
      expect(empty.stats).toMatchObject({ status: "answered", rowCount: 0 });
      expect(typeof empty.stats.lastModified).toBe("string");
   });

   it("answers a view unsupported", async () => {
      await duckdb.runSQL("CREATE VIEW lake.main.v AS SELECT 1 AS i");
      const stats = await readTableStats({
         connection: duckdb,
         connectionType: "ducklake",
         tablePath: "lake.main.v",
      });
      expect(stats).toMatchObject({ status: "unsupported" });
   });

   it("answers unsupported when the configured metadata schema is not the catalog's", async () => {
      const stats = await readTableStats({
         connection: duckdb,
         connectionType: "ducklake",
         tablePath: "lake.main.t",
         ducklakeMetadataSchema: "nope",
      });
      expect(stats).toMatchObject({
         status: "unsupported",
         reason: "The DuckLake catalog's metadata did not read",
      });
   });
});

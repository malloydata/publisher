// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { withRolledBackTransaction } from "../../../test_helpers/rolled_back_transaction";
import { recordConnectionType } from "../../connections/connection_type";
import { postgresLiteral } from "./ducklake_metadata";
import { inlinedSnapshotColumns } from "./ducklake_table_stats";
import { readTableStats, statsCountRows } from "./table_metadata_read";

/**
 * A DuckLake connection's table stats, read from its catalog's metadata
 * tables and never by counting the table. Stub connections answer the
 * catalog statements for the arithmetic, the failure shapes and the shape of
 * each statement (the table's id a constant; a Postgres catalog's statements
 * run in Postgres whole); a real DuckLake (a DuckDB-file catalog in a temp
 * directory) is checked against `count(*)`, and its last modification
 * against the catalog's change log, through inlined rows, deletes of every
 * kind, a flush and a rewrite. Every statement the read sends is held to
 * name no lake table.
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

/** The table is a DuckLake table `lake.main.t`, id 7, in a catalog of `catalogType`; `inlinedDeletes`: what a Postgres catalog says of its inlined-delete table (an in-process one says nothing). */
function located(
   catalogType = "duckdb",
   inlinedDeletes?: boolean,
): [RegExp, Rows][] {
   return [
      [/duckdb_views\(\)/, [{ tables: 1, views: 0 }]],
      [
         /type = 'ducklake'/,
         [{ database_name: "lake", schema_name: "main", table_name: "t" }],
      ],
      [/ducklake_settings/, [{ catalog_type: catalogType }]],
      [
         /s\.schema_name = /,
         [
            {
               table_id: 7,
               created: 1,
               format: "1.0",
               ...(inlinedDeletes === undefined
                  ? {}
                  : { has_inlined_deletes: inlinedDeletes }),
            },
         ],
      ],
   ];
}

/** The files row. */
function files(over: Record<string, unknown> = {}): [RegExp, Rows] {
   return [
      /AS uncounted_files/,
      [
         {
            uncounted_files: 0,
            file_rows: 1000,
            data_bytes: 4096,
            deleted: 0,
            unknown_deletes_bound: 0,
            delete_bytes: 0,
            files_snapshot: 3,
            newest_file: 4,
            newest_file_begin: 3,
            ...over,
         },
      ],
   ];
}

const SNAPSHOT_TIME: [RegExp, Rows] = [
   /snapshot_time/,
   [{ snapshot_time: "2026-11-28T10:00:00.000Z" }],
];

/** The usual rest: no inlined data, no inlined deletes, and the snapshot's time. */
const REST: [RegExp, Rows][] = [
   [/ducklake_inlined_data_tables/, []],
   [/ducklake_inlined_delete_7/, [{ n: 0, s: null }]],
   SNAPSHOT_TIME,
];

/** No statement counts a table of the lake: only DuckDB's and the catalog's own. */
function expectNoLakeScan(sent: string[]): void {
   for (const sql of sent) {
      expect(sql).not.toMatch(/FROM\s+"?lake"?\s*\./i);
   }
}

describe("DuckLake stats from the catalog (stubbed)", () => {
   it("answers the files' rows exactly when nothing is deleted or inlined", async () => {
      const { connection, sent } = stubLake([
         ...located(),
         files({ delete_bytes: 100 }),
         ...REST,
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
         bytes: 4196,
         lastModified: "2026-11-28T10:00:00.000Z",
      });
      expectNoLakeScan(sent);
      // The metadata tables are read in the attached catalog's metadata catalog.
      expect(sent.some((s) => s.includes('"__ducklake_metadata_lake"'))).toBe(
         true,
      );
   });

   it("names the table by its id as a constant, and never reads the change log", async () => {
      const { connection, sent } = stubLake([
         ...located(),
         files(),
         [
            /ducklake_inlined_data_tables/,
            [{ table_name: "ducklake_inlined_data_7_1" }],
         ],
         [/ducklake_inlined_data_7_1/, [{ n: 1, s: 5 }]],
         [/ducklake_inlined_delete_7/, [{ n: 0, s: null }]],
         SNAPSHOT_TIME,
      ]);
      await readTableStats({
         connection,
         connectionType: "ducklake",
         tablePath: "main.t",
      });
      const byId = sent.filter((s) =>
         /ducklake_(data_file|delete_file|inlined)/.test(s),
      );
      expect(byId.length).toBeGreaterThan(0);
      for (const sql of byId) {
         expect(sql).toMatch(/table_id = 7|ducklake_inlined_data_7_1/);
         expect(sql).not.toMatch(/table_id = \(SELECT/);
      }
      expect(sent.some((s) => s.includes("ducklake_snapshot_changes"))).toBe(
         false,
      );
      // The last modification is the latest surviving snapshot of every
      // term read (creation 1, files 3, inlined rows 5), or the newest
      // file's writer, taken only when the snapshot just before it survives
      // and had not yet passed the file's id.
      const last = sent.find((s) => s.includes("snapshot_time"));
      expect(last).toContain("snapshot_id IN (1, 3, 5)");
      expect(last).toContain("w.next_file_id > 4");
      expect(last).toContain("p.snapshot_id = w.snapshot_id - 1");
      expect(last).toContain("p.next_file_id <= 4");
      expect(last).toContain("w.snapshot_id >= 3");
      expect(last).toContain("ORDER BY snapshot_id DESC LIMIT 1");
   });

   it("writes a Postgres literal that reads the same whatever standard_conforming_strings is", async () => {
      // a\'b: the backslash and the quote are each doubled, in an E string.
      expect(postgresLiteral("a\\'b")).toBe("E'a\\\\''b'");
      const { connection, sent } = stubLake([
         [/duckdb_views\(\)/, [{ tables: 1, views: 0 }]],
         [
            /type = 'ducklake'/,
            [{ database_name: "lake", schema_name: "s\\'x", table_name: "t" }],
         ],
         [/ducklake_settings/, [{ catalog_type: "postgres" }]],
         [/s\.schema_name = /, [{ table_id: 7, created: 1, format: "1.0" }]],
         files(),
         ...REST,
      ]);
      await readTableStats({
         connection,
         connectionType: "ducklake",
         tablePath: "main.t",
      });
      const tableRead = sent.find((s) => s.includes("s.schema_name = "));
      // Postgres receives E's\\''x'; postgres_query's own DuckDB literal
      // doubles each quote of it again.
      expect(tableRead).toContain(`s.schema_name = E''s\\\\''''x''`);
      expect(tableRead).toContain(`t.table_name = E''t''`);
   });

   it("runs each metadata statement in Postgres whole on a Postgres catalog", async () => {
      const { connection, sent } = stubLake([
         ...located("postgres"),
         files(),
         ...REST,
      ]);
      expect(
         await readTableStats({
            connection,
            connectionType: "ducklake",
            tablePath: "main.t",
            ducklakeMetadataSchema: "meta",
         }),
      ).toMatchObject({ status: "answered", rowCount: 1000 });
      const metadata = sent.filter((s) => s.includes("ducklake_data_file"));
      expect(metadata.length).toBeGreaterThan(0);
      for (const sql of sent.filter((s) => /"?ducklake_[a-z_]+"? /.test(s))) {
         if (/duckdb_tables|ducklake_settings/.test(sql)) continue;
         expect(sql).toMatch(
            /^SELECT \* FROM postgres_query\('__ducklake_metadata_lake', '/,
         );
         expect(sql).toContain('"meta"."ducklake_');
      }
   });

   it("subtracts deletes and inlined deletes, and adds live inlined rows, exactly", async () => {
      const { connection, sent } = stubLake([
         ...located(),
         files({ deleted: 200 }),
         [
            /ducklake_inlined_data_tables/,
            [{ table_name: "ducklake_inlined_data_7_1" }],
         ],
         [/ducklake_inlined_data_7_1/, [{ n: 5, s: 6 }]],
         [/ducklake_inlined_delete_7/, [{ n: 3, s: 7 }]],
         SNAPSHOT_TIME,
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
      const { connection, sent } = stubLake([...located(), files(), ...REST]);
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

   it("reads a catalog with no inlined-delete table as no inlined deletes, and only that", async () => {
      // A Postgres catalog says the table is absent, so no statement reads it: a failed one would abort a transaction.
      const absent = stubLake([
         ...located("postgres", false),
         files({ deleted: 10 }),
         [/ducklake_inlined_data_tables/, []],
         SNAPSHOT_TIME,
      ]);
      const none = await readTableStats({
         connection: absent.connection,
         connectionType: "ducklake",
         tablePath: "main.t",
      });
      expect(none).toMatchObject({ status: "answered", rowCount: 990 });
      expect(none).not.toHaveProperty("rowCountBand");
      expect(
         absent.sent.filter((s) => /ducklake_inlined_delete_7/.test(s)),
      ).toEqual([]);
      // An in-process catalog cannot be asked, so the table is read and its absence taken as none.
      const missingTable = stubLake([
         ...located(),
         files({ deleted: 10 }),
         [/ducklake_inlined_data_tables/, []],
         [
            /ducklake_inlined_delete_7/,
            new Error(
               "Catalog Error: Table with name ducklake_inlined_delete_7 does not exist!",
            ),
         ],
         SNAPSHOT_TIME,
      ]);
      const exact = await readTableStats({
         connection: missingTable.connection,
         connectionType: "ducklake",
         tablePath: "main.t",
      });
      expect(exact).toMatchObject({ status: "answered", rowCount: 990 });
      expect(exact).not.toHaveProperty("rowCountBand");
      // A missing column is not a missing table: the deletes are unaccounted.
      const missingColumn = stubLake([
         ...located(),
         files({ deleted: 10 }),
         [/ducklake_inlined_data_tables/, []],
         [
            /ducklake_inlined_delete_7/,
            new Error('column "file_id" does not exist'),
         ],
         SNAPSHOT_TIME,
      ]);
      expect(
         await readTableStats({
            connection: missingColumn.connection,
            connectionType: "ducklake",
            tablePath: "main.t",
         }),
      ).toMatchObject({
         rowCount: 990,
         rowCountBand: { low: 0, high: 990 },
      });
      // A table a Postgres catalog says exists, and that does not read, is unaccounted too.
      const unread = stubLake([
         ...located("postgres", true),
         files({ deleted: 10 }),
         [/ducklake_inlined_data_tables/, []],
         [/ducklake_inlined_delete_7/, new Error("permission denied")],
         SNAPSHOT_TIME,
      ]);
      expect(
         await readTableStats({
            connection: unread.connection,
            connectionType: "ducklake",
            tablePath: "main.t",
         }),
      ).toMatchObject({
         rowCount: 990,
         rowCountBand: { low: 0, high: 990 },
      });
   });

   it("asks a Postgres catalog whether the inlined-delete table exists, in the statement that reads the table's id", async () => {
      const { connection, sent } = stubLake([
         ...located("postgres"),
         files(),
         ...REST,
      ]);
      await readTableStats({
         connection,
         connectionType: "ducklake",
         tablePath: "main.t",
      });
      const tableId = sent.find((s) => /s\.schema_name = /.test(s));
      expect(tableId).toMatch(/pg_catalog\.pg_tables/);
      expect(tableId).toContain("has_inlined_deletes");
   });

   it("answers an estimate with a band where the catalog leaves deletes unaccounted", async () => {
      // A delete file with no delete_count, of a data file of 300 rows.
      const unknownCount = stubLake([
         ...located(),
         files({ deleted: 100, unknown_deletes_bound: 300 }),
         ...REST,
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
         ...located(),
         files({ deleted: 100 }),
         [/ducklake_inlined_data_tables/, []],
         [/ducklake_inlined_delete_7/, new Error("connection reset")],
         SNAPSHOT_TIME,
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

   it("still answers the rows when the last modification does not read", async () => {
      const { connection } = stubLake([
         ...located(),
         files(),
         [/ducklake_inlined_data_tables/, []],
         [/ducklake_inlined_delete_7/, [{ n: 0, s: null }]],
         [/snapshot_time/, new Error("catalog down")],
      ]);
      expect(
         await readTableStats({
            connection,
            connectionType: "ducklake",
            tablePath: "main.t",
         }),
      ).toMatchObject({
         status: "answered",
         rowCount: 1000,
         lastModified: null,
      });
   });

   it("answers unsupported, and never counts, when the catalog cannot answer", async () => {
      const base = located();
      const cases: [string, [RegExp, Rows | Error][]][] = [
         [
            "settings unread",
            [
               ...base.slice(0, 2),
               [/ducklake_settings/, new Error("catalog down")],
            ],
         ],
         [
            "table unread",
            [
               ...base.slice(0, 3),
               [/s\.schema_name = /, new Error("catalog down")],
            ],
         ],
         [
            "unlisted",
            [...base.slice(0, 3), [/s\.schema_name = /, [{ table_id: null }]]],
         ],
         ["files unread", [...base, [/AS uncounted_files/, new Error("down")]]],
         ["uncounted", [...base, files({ uncounted_files: 1 })]],
         [
            "inlined unread",
            [
               ...base,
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
      expect(sent.some((s) => s.includes("uncounted_files"))).toBe(false);
   });

   it("reads the catalog for a connection recorded as DuckLake when the caller names no type", async () => {
      const { connection, sent } = stubLake([...located(), files(), ...REST]);
      recordConnectionType(connection as object, "ducklake", {
         config: {
            type: "ducklake",
            ducklakeConnection: { catalog: { metadataSchema: "meta" } },
         },
      });
      expect(
         await readTableStats({ connection, tablePath: "main.t" }),
      ).toMatchObject({
         status: "answered",
         method: "catalog",
         rowCount: 1000,
      });
      expect(sent.some((s) => /count\(\*\) AS n FROM/.test(s))).toBe(false);
      // The recorded configuration's metadata schema is read.
      expect(
         sent.some((s) => s.includes('"__ducklake_metadata_lake"."meta"')),
      ).toBe(true);
   });

   it("names an inlined row's snapshot columns as the catalog's format does", () => {
      expect(inlinedSnapshotColumns("1.0").end).toBe("end_snapshot");
      expect(inlinedSnapshotColumns("0.3").begin).toBe("begin_snapshot");
      expect(inlinedSnapshotColumns("1.1")).toEqual({
         begin: "_ducklake_begin_snapshot",
         end: "_ducklake_end_snapshot",
      });
      expect(inlinedSnapshotColumns("2.0").end).toBe("_ducklake_end_snapshot");
      expect(inlinedSnapshotColumns(null).end).toBe("end_snapshot");
   });

   it("is read whether or not the caller declines a count, since it never counts", async () => {
      const { connection } = stubLake([...located(), files(), ...REST]);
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

   /**
    * The time of the latest snapshot the catalog's change log records for
    * `table`: any change naming its id, or its creation. Read here, as a
    * check; the stats read never reads the change log.
    */
   async function loggedLastChange(table: string): Promise<string> {
      const meta = '"__ducklake_metadata_lake"';
      const result = await duckdb.runSQL(
         `WITH t AS (SELECT table_id FROM ${meta}.ducklake_table WHERE table_name = '${table}' AND end_snapshot IS NULL) ` +
            `SELECT s.snapshot_time AS at FROM ${meta}.ducklake_snapshot s WHERE s.snapshot_id = (SELECT max(id) FROM (` +
            `SELECT snapshot_id AS id FROM ${meta}.ducklake_snapshot_changes ` +
            `WHERE regexp_matches(changes_made, '(^|,)[a-z_]+:' || CAST((SELECT table_id FROM t) AS VARCHAR) || '(,|$)') ` +
            `UNION ALL SELECT min(begin_snapshot) FROM ${meta}.ducklake_table WHERE table_id = (SELECT table_id FROM t)))`,
      );
      const at = (result.rows[0] as { at: unknown }).at;
      return new Date(at instanceof Date ? at : String(at)).toISOString();
   }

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
         logged: await loggedLastChange(table),
      };
   }

   it("matches count(*) and the change log through inserts, deletes of every kind, a flush and a rewrite, without scanning the table", async () => {
      const steps = [
         "CREATE TABLE lake.main.t AS SELECT range AS i FROM range(1000)",
         // A delete file.
         "DELETE FROM lake.main.t WHERE i < 100",
         // An inlined delete of a file's row.
         "DELETE FROM lake.main.t WHERE i = 500",
         // Inlined rows, one then deleted while still inlined.
         "INSERT INTO lake.main.t VALUES (5000), (5001)",
         "DELETE FROM lake.main.t WHERE i = 5000",
         // A second delete file of the same data file replaces the first,
         // keeping the first one's begin snapshot.
         "DELETE FROM lake.main.t WHERE i BETWEEN 100 AND 199",
         "DELETE FROM lake.main.t WHERE i BETWEEN 200 AND 209",
         "CALL ducklake_flush_inlined_data('lake')",
         "UPDATE lake.main.t SET i = i + 1 WHERE i < 300",
         "CALL ducklake_rewrite_data_files('lake', 't', delete_threshold => 0)",
         // Another table's change moves nothing of this one's.
         "CREATE TABLE lake.main.other AS SELECT range AS i FROM range(50)",
      ];
      for (const step of steps) {
         await duckdb.runSQL(step);
         const { stats, count, scanned, logged } = await both("t");
         expect(stats, step).toMatchObject({
            status: "answered",
            method: "catalog",
            rowCount: count,
            lastModified: logged,
         });
         expect(stats, step).not.toHaveProperty("rowCountBand");
         expect(typeof stats.bytes, step).toBe("number");
         for (const sql of scanned) {
            // Only DuckDB's own catalog and the lake's metadata catalog are read.
            expect(sql, step).not.toMatch(/FROM\s+"?lake"?\s*\.\s*"?main/i);
            expect(sql, step).not.toContain("ducklake_snapshot_changes");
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
         lastModified: small.logged,
      });
      expect(small.count).toBe(3);
      await duckdb.runSQL("CREATE TABLE lake.main.empty (i INTEGER)");
      const empty = await both("empty");
      expect(empty.stats).toMatchObject({
         status: "answered",
         rowCount: 0,
         lastModified: empty.logged,
      });
   });

   it("keeps the last modification when read inside a transaction, where the missing inlined-delete table is read and fails", async () => {
      await duckdb.runSQL(
         "CREATE TABLE lake.main.in_tx AS SELECT range AS i FROM range(1000)",
      );
      sent.length = 0;
      const stats = await withRolledBackTransaction(
         (sql) => duckdb.runSQL(sql),
         () =>
            readTableStats({
               connection: recording,
               connectionType: "ducklake",
               tablePath: "lake.main.in_tx",
            }),
      );
      expect(stats).toMatchObject({
         status: "answered",
         rowCount: 1000,
         lastModified: await loggedLastChange("in_tx"),
      });
      expect(sent.some((s) => /ducklake_inlined_delete_\d/.test(s))).toBe(true);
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

   it("never borrows another table's snapshot after snapshot expiry", async () => {
      await duckdb.runSQL(
         "CREATE TABLE lake.main.expiring AS SELECT range AS i FROM range(100)",
      );
      await duckdb.runSQL(
         "CREATE TABLE lake.main.later AS SELECT range AS i FROM range(100)",
      );
      await duckdb.runSQL("DELETE FROM lake.main.later WHERE i < 10");
      await duckdb.runSQL(
         "CALL ducklake_expire_snapshots('lake', older_than => now())",
      );
      const expiring = await readTableStats({
         connection: duckdb,
         connectionType: "ducklake",
         tablePath: "lake.main.expiring",
      });
      const later = await readTableStats({
         connection: duckdb,
         connectionType: "ducklake",
         tablePath: "lake.main.later",
      });
      expect(expiring).toMatchObject({ status: "answered", rowCount: 100 });
      expect(later).toMatchObject({ status: "answered", rowCount: 90 });
      expect(typeof later.lastModified).toBe("string");
      // The snapshot that wrote `expiring` is gone; the surviving later
      // commit is `later`'s, which must not be reported as `expiring`'s.
      expect(expiring.lastModified).not.toBe(later.lastModified);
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

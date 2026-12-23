// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The snapshots that changed each of a package's extract tables, as the
 * build confirms a generation and the binding binds one by them, on an
 * in-process DuckLake catalog.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { rowsOf, snapshotsChangingTables } from "./extract_catalog";

describe("the snapshots that changed each extract table", () => {
   let dir: string;
   let lake: DuckDBConnection;
   const run = (sql: string) => rowsOf(lake, sql);
   const latest = async () =>
      Number(
         (
            await run(
               "SELECT max(snapshot_id) AS s FROM ducklake_snapshots('lake')",
            )
         )[0].s,
      );

   beforeAll(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-changing-"));
      // Its own `:memory:` instance: db-duckdb shares one per working
      // directory across the process, where another spec attaches `lake`.
      lake = new DuckDBConnection({
         name: "lake_session",
         databasePath: ":memory:",
         workingDirectory: dir,
      });
      await lake.runSQL("INSTALL ducklake; LOAD ducklake;");
      await lake.runSQL(
         `ATTACH 'ducklake:${dir}/meta.ducklake' AS lake (DATA_PATH '${dir}/data/')`,
      );
   });

   afterAll(async () => {
      await lake.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   // Each as a managed database names it, or as DuckLake quotes it: a
   // keyword, a character no bare identifier holds, mixed case, and an
   // embedded quote.
   for (const [schema, table] of [
      ["extracts", "e__g1"],
      ["materialized", "e__g1"],
      ["my-extracts", "e__g1"],
      ["MixedCase", "e__g1"],
      ["plain", 'odd-"name"__g1'],
   ]) {
      it(`F-57: finds the commit of a generation with no rows: ${schema}.${table}`, async () => {
         const q = (part: string) => `"${part.replace(/"/g, '""')}"`;
         await lake.runSQL(`CREATE SCHEMA IF NOT EXISTS lake.${q(schema)}`);
         // No row inserted: the commit names the table only by its name,
         // quoted as DuckLake quotes it.
         await lake.runSQL(
            `CREATE TABLE lake.${q(schema)}.${q(table)} AS SELECT 1::BIGINT AS id WHERE false`,
         );
         const empty = await latest();
         const full = `f_${schema.replace(/\W/g, "")}__g1`;
         await lake.runSQL(
            `CREATE TABLE lake.${q(schema)}.${q(full)} AS SELECT 1::BIGINT AS id`,
         );
         const filled = await latest();
         const changing = await snapshotsChangingTables(
            run,
            "lake",
            undefined,
            schema,
            [table, full, "missing__g1"],
         );
         expect(changing.get(table)).toEqual([empty]);
         expect(changing.get(full)).toEqual([filled]);
         expect(changing.has("missing__g1")).toBe(false);
      });
   }

   it("are none only from SQL NULL, and an answer it cannot read throws", async () => {
      await lake.runSQL("CREATE SCHEMA lake.misread");
      await lake.runSQL("CREATE TABLE lake.misread.e__g1 AS SELECT 1 AS id");
      const read = async (answer?: (e: string) => Record<string, unknown>[]) =>
         (
            await snapshotsChangingTables(
               async (sql) => {
                  const rows = await run(sql);
                  if (!answer || !sql.includes("map_entries")) return rows;
                  return answer((rows[0].m as { e: string }[])[0].e);
               },
               "lake",
               undefined,
               "misread",
               ["e__g1"],
            )
         ).get("e__g1");
      const made = await latest();
      expect(await read()).toEqual([made]);
      expect(await read(() => [{ m: null }])).toEqual([]);
      expect(await read((e) => [{ m: [{ e, l: ["7", "3"] }] }])).toEqual([
         3, 7,
      ]);
      // More snapshots than one call takes as arguments.
      const many = Array.from({ length: 1_000_000 }, (_, i) => String(i));
      expect(await read((e) => [{ m: [{ e, l: many }] }])).toHaveLength(
         many.length,
      );
      for (const answer of [
         () => [],
         () => [{}],
         () => [{ m: "[]" }],
         () => [{ m: [null] }],
         () => [{ m: [{ e: "no table of these", l: ["7"] }] }],
         (e: string) => [{ m: [{ e }] }],
         (e: string) => [{ m: [{ e, l: null }] }],
         (e: string) => [{ m: [{ e, l: "7" }] }],
         (e: string) => [{ m: [{ e, l: ["7", null] }] }],
         (e: string) => [{ m: [{ e, l: ["seven"] }] }],
      ]) {
         await expect(read(answer)).rejects.toThrow("could not be read");
      }
   });
});

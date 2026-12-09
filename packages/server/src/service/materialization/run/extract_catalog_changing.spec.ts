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
      lake = new DuckDBConnection("lake_session", ":memory:");
      await lake.runSQL("INSTALL ducklake; LOAD ducklake;");
      await lake.runSQL(
         `ATTACH 'ducklake:${dir}/meta.ducklake' AS lake (DATA_PATH '${dir}/data/')`,
      );
   });

   afterAll(async () => {
      await lake.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   for (const schema of ["extracts", "my-extracts"]) {
      it(`F-57: finds the commit of a generation with no rows, in a schema named ${schema}`, async () => {
         await lake.runSQL(`CREATE SCHEMA lake."${schema}"`);
         // No row inserted: the commit names the table only by its name,
         // quoted as DuckLake quotes it.
         await lake.runSQL(
            `CREATE TABLE lake."${schema}".e__g1 AS SELECT 1::BIGINT AS id WHERE false`,
         );
         const empty = await latest();
         await lake.runSQL(
            `CREATE TABLE lake."${schema}".f__g1 AS SELECT 1::BIGINT AS id`,
         );
         const full = await latest();
         const changing = await snapshotsChangingTables(
            run,
            "lake",
            undefined,
            schema,
            ["e__g1", "f__g1", "missing__g1"],
         );
         expect(changing.get("e__g1")).toEqual([empty]);
         expect(changing.get("f__g1")).toEqual([full]);
         expect(changing.has("missing__g1")).toBe(false);
      });
   }
});

// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A managed database whose data was deleted on disk after its tables were
 * built: an extract and a `#(materialize)` table, both on a managed DuckLake
 * with a local data path, served through the real package path
 * (extract_runner.ts). Each query that reads a deleted data file is refused
 * cleanly, 409 `STORED_DATA_MISSING` naming the source and no path: never a
 * crash, never a 400 that blames the query, and never answered live.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL, for the managed catalog.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import {
   type ExtractEnvironment,
   openExtractEnvironment,
} from "../../../src/test_helpers/conformance/extract_runner";

setDefaultTimeout(300_000);

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

const ROWS = `duckdb.sql("SELECT 1 AS id, 'a' AS region UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'b'")`;

/** An extract, and the source that reads its copy. */
const EXTRACT = `#(extract) into="credible.orders_x"
query: orders_extract is ${ROWS} -> { select: id, region }

source: orders is credible.table('orders_x') extend { measure: n is count() }
`;

/** A stored table in the managed database's own catalog. */
const STORED = `#(materialize)
source: amounts is credible.table('amounts') -> { select: id, amount } extend {
  measure: total is amount.sum()
}
`;

describe.skipIf(!URL)("a managed database deleted on disk", () => {
   let x: ExtractEnvironment;

   beforeAll(async () => {
      x = await openExtractEnvironment({ postgresUrl: URL! });
      await x.lake(
         "CREATE TABLE credible.main.amounts AS SELECT * FROM (VALUES (1, 10), (2, 20)) AS t(id, amount)",
      );
      expect(await x.addPackage("ex", { "m.malloy": EXTRACT })).toBe(undefined);
      expect(await x.addPackage("st", { "m.malloy": STORED })).toBe(undefined);
      for (const pkg of ["ex", "st"]) {
         expect((await x.build(pkg)).status).toBe("MANIFEST_FILE_READY");
      }
   });

   afterAll(async () => {
      await x?.close();
   });

   const READS = [
      ["ex", "run: orders -> { group_by: region; aggregate: n }", "orders"],
      ["ex", "run: orders_extract", undefined],
      ["st", "run: amounts -> { aggregate: total }", "amounts"],
   ] as const;

   it("answers from its tables while they are there", async () => {
      expect(
         await x
            .run("ex", "m.malloy", READS[0][1])
            .then((o) => ("answer" in o ? o.answer.servedFrom : o.error)),
      ).toBe("extract");
      expect(
         await x
            .run("st", "m.malloy", READS[2][1])
            .then((o) => ("answer" in o ? o.answer.rows : o.error)),
      ).toEqual([{ total: 30 }]);
   });

   it("refuses each read of a deleted data file with 409 STORED_DATA_MISSING, naming no path", async () => {
      fs.rmSync(x.dataPath, { recursive: true, force: true });
      for (const [pkg, query] of READS) {
         const answer = await x.httpError(pkg, "m.malloy", query);
         expect([query, answer?.status, answer?.json.reason]).toEqual([
            query,
            409,
            "STORED_DATA_MISSING",
         ]);
         expect(answer?.json.message).toContain(
            "is missing from its database's storage, so it cannot answer until the table is rebuilt",
         );
         expect(answer?.json.message).not.toContain(x.dataPath);
         expect(answer?.json.message).not.toContain(".parquet");
      }
   });
});

// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The columns an extract's table is predicted to hold before its first
 * build, from Malloy's result types over a DuckDB origin: each column the
 * describe maps (duckdb_describe.ts) is predicted as the type the copy
 * stores, and a `nest:` result, which no extract stores, refuses the
 * extract, its stand-in typed as the nested records.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime, type FieldDef } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { installDuckDBTypeNames } from "../duckdb/duckdb_schema_names";
import { malloyTypePredictor } from "./extract_columns";
import type { ExtractDeclaration } from "./extract_scan";

// As connection.ts reads every DuckDB schema.
installDuckDBTypeNames();

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-columns-"));
const duckdb = new DuckDBConnection({
   name: "duckdb",
   databasePath: ":memory:",
   workingDirectory: tmp,
});

afterAll(async () => {
   await duckdb.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

const ROWS = `duckdb.sql("""SELECT 1 AS id,
  TIMESTAMP_NS '2024-01-01 00:00:00.123456' AS fine,
  [1, 2]::BIGINT[] AS nums,
  {'a': 1, 'b': 'x'} AS rec,
  [{'sku': 'x', 'price': 1.5}] AS items""")`;

/** `query`'s output fields, compiled over the DuckDB origin. */
async function fieldsOf(query: string): Promise<readonly FieldDef[]> {
   const runtime = new Runtime({
      urlReader: { readURL: async () => "" },
      connections: { lookupConnection: async () => duckdb },
   });
   const prepared = await runtime
      .loadModel(`query: q is ${query}`)
      .loadQueryByName("q")
      .getPreparedResult();
   return (prepared.resultExplore.structDef as { fields: readonly FieldDef[] })
      .fields;
}

async function predict(query: string, sql = "") {
   return malloyTypePredictor.predict(
      { sql, connectionName: "duckdb", fields: await fieldsOf(query) },
      { queryName: "t" } as ExtractDeclaration,
   );
}

describe("an extract's predicted columns", () => {
   it("maps an untyped NULL and a TIMESTAMPTZ_NS, nested included, to what the copy stores", async () => {
      expect(
         await predict(
            `duckdb.sql("""SELECT NULL AS n, [] AS l, {'x': NULL, 'y': 1} AS r, '2024-01-01'::TIMESTAMPTZ_NS AS t""") -> { select: n, l, r, t }`,
         ),
      ).toEqual({
         columns: [
            { name: "n", duckdbType: "BIGINT" },
            { name: "l", duckdbType: "BIGINT[]" },
            { name: "r", duckdbType: 'STRUCT("x" BIGINT, "y" BIGINT)' },
            { name: "t", duckdbType: "TIMESTAMPTZ" },
         ],
      });
   });

   it("maps a JSON file's field that is null in every row to JSON", async () => {
      fs.writeFileSync(
         path.join(tmp, "x.json"),
         '[{"n":null,"r":{"x":null,"y":1}}]',
      );
      const sql = "SELECT * FROM 'x.json'";
      expect(
         await predict(`duckdb.sql("""${sql}""") -> { select: n, r }`, sql),
      ).toEqual({
         columns: [
            { name: "n", duckdbType: "JSON" },
            { name: "r", duckdbType: 'STRUCT("x" JSON, "y" BIGINT)' },
         ],
      });
   });

   it("still refuses a native type no DuckLake column holds", async () => {
      expect(
         await predict(
            `duckdb.sql("""SELECT INTERVAL 1 DAY AS i, MAP {'a': 1} AS m""") -> { select: i, m }`,
         ),
      ).toHaveProperty("refused.code", "extract-type-unmapped");
   });

   it("maps a TIMESTAMP_NS to TIMESTAMP, and an array, a record and an array of records to the DuckDB type holding each", async () => {
      const prediction = await predict(
         `${ROWS} -> { select: id, fine, nums, rec, items }`,
      );
      expect(prediction).toEqual({
         columns: [
            { name: "id", duckdbType: "BIGINT" },
            { name: "fine", duckdbType: "TIMESTAMP" },
            { name: "nums", duckdbType: "BIGINT[]" },
            { name: "rec", duckdbType: 'STRUCT("a" BIGINT, "b" VARCHAR)' },
            {
               name: "items",
               duckdbType: 'STRUCT("sku" VARCHAR, "price" DOUBLE)[]',
            },
         ],
      });
      // Each is a type DuckDB declares, as readers compile against it.
      const select = (
         prediction as { columns: { name: string; duckdbType: string }[] }
      ).columns
         .map((c) => `CAST(NULL AS ${c.duckdbType}) AS "${c.name}"`)
         .join(", ");
      await duckdb.runSQL(`SELECT ${select}`);
   });

   it("refuses a nest: result, extract-type-unmapped, its stand-in keeping the nested record type", async () => {
      const prediction = await predict(
         `${ROWS} -> { group_by: id; nest: by_fine is { group_by: fine; aggregate: c is count() } }`,
      );
      const refusal = {
         code: "extract-type-unmapped",
         message:
            "t.by_fine is array on duckdb; no DuckDB type holds it exactly",
      };
      expect("refused" in prediction && prediction.refused).toEqual({
         ...refusal,
         findings: [refusal],
      });
      // A reader through the nested rows compiles against the stand-in, so
      // the refusal answers it, not a compile error.
      expect("standIn" in prediction && prediction.standIn).toEqual([
         { name: "id", duckdbType: "BIGINT" },
         {
            name: "by_fine",
            duckdbType: 'STRUCT("fine" TIMESTAMP, "c" BIGINT)[]',
         },
      ]);
   });

   it("wording (GEOGRAPHY as sql native): names a native column by the origin's own type, as the describe's refusal does, never as sql native", async () => {
      const prediction = await predict(
         `duckdb.sql("SELECT 1 AS id, '101'::BIT AS flags") -> { select: id, flags }`,
      );
      const refusal = {
         code: "extract-type-unmapped",
         message: "t.flags is BIT on duckdb; no DuckDB type holds it exactly",
      };
      expect("refused" in prediction && prediction.refused).toEqual({
         ...refusal,
         findings: [refusal],
      });
   });
});

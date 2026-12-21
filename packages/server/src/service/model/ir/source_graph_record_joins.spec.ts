// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   type ModelDef,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { fieldJoinUsage, sourceJoins } from "./source_graph";

const MODEL_URL = testFileURL("pkg", "m.malloy");

// File-backed: db-duckdb's in-memory database is shared across spec files.
const dbDir = fs.mkdtempSync(path.join(os.tmpdir(), "source-graph-records-"));
const duckdb = new DuckDBConnection("duckdb", path.join(dbDir, "db.duckdb"));

async function compile(text: string): Promise<ModelDef> {
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(new Map([[MODEL_URL, text]])),
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   return (await runtime.loadModel(new URL(MODEL_URL)).getModel())._modelDef;
}

beforeAll(async () => {
   await duckdb.runSQL(
      "CREATE TABLE orders AS SELECT 1 AS id, {'city': 'x'} AS delivery, [{'sku': 'a'}] AS items",
   );
});

afterAll(async () => {
   await duckdb.close();
   fs.rmSync(dbDir, { recursive: true, force: true });
});

const MODEL = `
#(materialize)
source: orders is duckdb.table('orders') extend {
   dimension: city is delivery.city
   dimension: sku is items.sku
}
`;

describe("source_graph's join test on record columns (characterization)", () => {
   // Record columns are counted as joins today; 0.29.0 aligns with the other
   // definitions (a record is not a join; a repeated record fans out as many).
   it("reports a record column and a repeated record column as joins", async () => {
      const def = (await compile(MODEL)).contents["orders"];
      const joins = sourceJoins(def).map((j) => [j.name, j.relationship]);
      expect(joins).toEqual([
         ["delivery", "one"],
         ["items", "many"],
      ]);
   });

   it("reads each record member's dimension as reading its record as a join", async () => {
      const def = (await compile(MODEL)).contents["orders"];
      const usage = fieldJoinUsage(def);
      expect([...usage.keys()]).not.toContain("delivery");
      expect([...usage.keys()]).not.toContain("items");
      expect(usage.get("city")).toEqual({
         joins: new Set(["delivery"]),
         nested: false,
      });
      expect(usage.get("sku")).toEqual({
         joins: new Set(["items"]),
         nested: false,
      });
   });
});

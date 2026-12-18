// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Real-compiler spec of the columns one compiled source reads: through its
// joins, the source it extends, a query over it, and a `.sql()` read.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { testFileURL } from "../../test_helpers/test_file_url";
import { ColumnReads } from "../governance/ir/column_reads";
import { modelDefOf } from "../governance/ir/compiled_model";
import { sourceColumnReads } from "./source_column_reads";

const ROOT = testFileURL("source-reads") + "/";
let dir: string;
let lake: DuckDBConnection;

const MODEL = `##! experimental.sql_functions
source: customers is lake.table('customers') extend {
  primary_key: id
}

source: orders is lake.table('orders') extend {
  primary_key: id
  join_one: customers with cid
  measure: total is amount.sum()
}

source: wide_orders is orders extend {
  dimension: doubled is amount * 2
}

source: by_customer is orders -> {
  group_by: customers.name
  aggregate: total
}

source: by_note is wide_orders -> {
  group_by: note
  aggregate: d is doubled.sum()
}

source: narrow is lake.table('orders') extend {
  accept: id, amount
}

source: raw is lake.sql("SELECT id, amount FROM orders")

source: opaque is lake.table('orders') -> {
  group_by: x is sql_number("amount * 2")
}
`;

async function compile(): Promise<unknown> {
   const connections = new FixedConnectionMap(
      new Map([["lake", lake]]),
      "lake",
   );
   const urlReader = new InMemoryURLReader(
      new Map([[`${ROOT}m.malloy`, MODEL]]),
   );
   const runtime = new Runtime({ urlReader, connections });
   const model = await runtime
      .loadModel(new URL(`${ROOT}m.malloy`), {
         importBaseURL: new URL(ROOT),
         // Each compile reads the tables as they are now.
         refreshSchemaCache: true,
      })
      .getModel();
   return modelDefOf(model);
}

/** `{ "<connection> <kind> <handle>": columns }` of `source`. */
function readsOf(modelDef: unknown, source: string) {
   return Object.fromEntries(
      sourceColumnReads(new ColumnReads(), modelDef, source).map((r) => [
         `${r.connectionName} ${r.kind} ${r.handle}`,
         r.columns,
      ]),
   );
}

beforeAll(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "source-column-reads-"));
   lake = new DuckDBConnection("lake", path.join(dir, "lake.duckdb"));
   await lake.runSQL(
      "CREATE TABLE orders AS SELECT 1 AS id, 10 AS amount, 1 AS cid, 'x' AS note, 5 AS unused",
   );
   await lake.runSQL(
      "CREATE TABLE customers AS SELECT 1 AS id, 'a' AS name, 3 AS spare",
   );
});

afterAll(async () => {
   await lake.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

describe("sourceColumnReads", () => {
   it("reads each column a source's fields reach, through its joins", async () => {
      const def = await compile();
      expect(readsOf(def, "orders")).toEqual({
         "lake table customers": ["id", "name", "spare"],
         "lake table orders": ["amount", "cid", "id", "note", "unused"],
      });
   });

   it("reads what a query over a join groups and aggregates, and the keys", async () => {
      const def = await compile();
      // The join's `with` and each source's primary key are read too.
      expect(readsOf(def, "by_customer")).toEqual({
         "lake table customers": ["id", "name"],
         "lake table orders": ["amount", "cid", "id"],
      });
   });

   it("reads an extension's fields through the source it extends", async () => {
      const def = await compile();
      expect(readsOf(def, "by_note")).toEqual({
         "lake table customers": ["id"],
         "lake table orders": ["amount", "cid", "id", "note"],
      });
   });

   it("reads only the columns an accept: keeps", async () => {
      const def = await compile();
      expect(readsOf(def, "narrow")).toEqual({
         "lake table orders": ["amount", "id"],
      });
   });

   it("folds a .sql() read's whole output", async () => {
      const def = await compile();
      const reads = sourceColumnReads(new ColumnReads(), def, "raw");
      expect(reads).toHaveLength(1);
      expect(reads[0].kind).toBe("sql");
      expect(reads[0].columns).toBe("all");
   });

   it("folds every column where a read cannot be attributed", async () => {
      const def = await compile();
      expect(readsOf(def, "opaque")).toEqual({ "lake table orders": "all" });
   });

   it("reads nothing of another source of the model", async () => {
      const def = await compile();
      expect(Object.keys(readsOf(def, "narrow"))).toEqual([
         "lake table orders",
      ]);
      expect(readsOf(def, "no_such_source")).toEqual({});
   });

   it("reads a column added to a table-shaped source's table", async () => {
      // A table-shaped stored source's build stores every field, so a column
      // added to its table is one of the "columns the source reads"
      // (docs/addressing-design.md §1.2) and moves its address; only a
      // query-shaped or accept: source leaves it beside its reads.
      const before = readsOf(await compile(), "orders");
      await lake.runSQL("ALTER TABLE orders ADD COLUMN added_later INTEGER");
      try {
         const after = readsOf(await compile(), "orders");
         expect(after["lake table orders"]).toEqual(
            [
               ...(before["lake table orders"] as string[]),
               "added_later",
            ].sort(),
         );
      } finally {
         await lake.runSQL("ALTER TABLE orders DROP COLUMN added_later");
      }
   });

   it("is unchanged by a column added beside a query-shaped or accept: source's reads", async () => {
      const before = await compile();
      const sources = ["by_customer", "by_note", "narrow"];
      const was = sources.map((s) => readsOf(before, s));
      await lake.runSQL("ALTER TABLE orders ADD COLUMN added_later INTEGER");
      await lake.runSQL("ALTER TABLE customers ADD COLUMN also_later VARCHAR");
      try {
         const after = await compile();
         expect(sources.map((s) => readsOf(after, s))).toEqual(was);
      } finally {
         await lake.runSQL("ALTER TABLE orders DROP COLUMN added_later");
         await lake.runSQL("ALTER TABLE customers DROP COLUMN also_later");
      }
   });
});

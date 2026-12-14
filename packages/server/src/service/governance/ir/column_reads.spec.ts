// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Real-compiler contract for the column reads an inferred contract is built
// from (docs/inputs.md, §2): which columns of which input a compiled model
// depends on, through views, named queries, expressions, joins, the
// published surface after accept:/except:, gates and opaque reads.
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
import { extractCheckedModel } from "../../model_load_checks";
import { ColumnReads, readKey, type ColumnReadOptions } from "./column_reads";
import { modelDefOf } from "./compiled_model";
import { testFileURL } from "../../../test_helpers/test_file_url";

const ROOT = testFileURL("reads") + "/";
let connections: FixedConnectionMap;
let lake: DuckDBConnection;
let dir: string;

beforeAll(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "column-reads-"));
   lake = new DuckDBConnection("lake", path.join(dir, "lake.duckdb"));
   await lake.runSQL(
      "CREATE TABLE orders AS SELECT 1 AS id, 10 AS amount, 1 AS cid, 'x' AS note, 5 AS unused, 7 AS org, {'a': 1, 'b': 2} AS rec",
   );
   await lake.runSQL(
      "CREATE TABLE customers AS SELECT 1 AS id, 'a' AS name, 3 AS spare",
   );
   connections = new FixedConnectionMap(new Map([["lake", lake]]), "lake");
});

afterAll(async () => {
   await lake.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

/** The column reads of `model`, as `{ "conn handle": columns }`. */
async function readsOf(
   model: string,
   surface: ColumnReadOptions["surface"],
   withGates = false,
   /** Filled with how many field resolutions the walk ran. */
   visits?: { resolutions: number },
): Promise<Record<string, string[] | "all">> {
   const urlReader = new InMemoryURLReader(
      new Map([[`${ROOT}m.malloy`, model]]),
   );
   const runtime = new Runtime({ urlReader, connections });
   const mm = runtime.loadModel(new URL(`${ROOT}m.malloy`), {
      importBaseURL: new URL(ROOT),
   });
   const compiled = await mm.getModel();
   const gateUsage = withGates
      ? (
           await extractCheckedModel(mm, compiled, undefined, {
              recordMetrics: false,
           })
        ).gateUsage
      : undefined;
   const reads = new ColumnReads();
   reads.addModel(modelDefOf(compiled), { surface, gateUsage });
   if (visits) visits.resolutions = reads.resolutions;
   return Object.fromEntries(
      [...reads.inputs.values()].map((r) => [
         `${r.connectionName} ${r.handle}`,
         r.columns === "all" ? "all" : [...r.columns].sort(),
      ]),
   );
}

describe("column reads", () => {
   it("covers a surfaced source's every column, after accept:", async () => {
      expect(
         await readsOf(
            `source: o is lake.table('orders') extend { accept: id, amount, rec }`,
            "all",
         ),
      ).toEqual({ "lake orders": ["amount", "id", "rec"] });
   });

   it("covers a hidden source only by what reads it: a view, through an expression", async () => {
      expect(
         await readsOf(
            `source: o is lake.table('orders') extend {
   dimension: doubled is amount * 2
   view: v is { group_by: doubled }
}`,
            new Set(),
         ),
      ).toEqual({ "lake orders": ["amount"] });
   });

   it("covers a named query, a source where:, a join's on and the joined columns it reads", async () => {
      expect(
         await readsOf(
            `source: c is lake.table('customers')
source: o is lake.table('orders') extend {
   where: note != 'q'
   join_one: cc is c on cid = cc.id
}
query: by_name is o -> { group_by: cc.name; aggregate: n is count() }`,
            new Set(),
         ),
      ).toEqual({
         "lake customers": ["id", "name"],
         "lake orders": ["cid", "note"],
      });
   });

   it("widens a relation a dimension chain past the depth limit reads", async () => {
      const dims = Array.from({ length: 70 }, (_, i) =>
         i === 0
            ? "dimension: d0 is amount"
            : `dimension: d${i} is d${i - 1} + 1`,
      ).join("\n   ");
      expect(
         await readsOf(
            `source: o is lake.table('orders') extend {
   ${dims}
   where: d69 > 0
}`,
            new Set(),
         ),
      ).toEqual({ "lake orders": "all" });
   });

   it("widens the joins a chain cut at the depth limit may still reach, so a remembered cut loses no joined column", async () => {
      // The chain's root reads a joined column. Cut at the depth limit, the
      // rest of the chain is unknown, so the joined relation is widened too;
      // the shallower uses of the chain's keys are then remembered as cut.
      const dims = Array.from({ length: 70 }, (_, i) =>
         i === 0
            ? "dimension: d0 is cc.spare"
            : `dimension: d${i} is d${i - 1} + 1`,
      ).join("\n   ");
      const reads = await readsOf(
         `source: c is lake.table('customers')
source: o is lake.table('orders') extend {
   join_one: cc is c on cid = cc.id
   ${dims}
   where: d69 > 0
   view: v is { group_by: d60 }
}`,
         new Set(),
      );
      expect(reads["lake customers"]).toEqual("all");
   });

   it("covers a join a later stage's extend: adds", async () => {
      expect(
         await readsOf(
            `source: c is lake.table('customers')
source: o is lake.table('orders')
query: q is o -> { group_by: cid } -> {
   extend: { join_one: cc is c on cid = cc.id }
   group_by: cc.name
}`,
            new Set(),
         ),
      ).toEqual({
         "lake customers": ["id", "name"],
         "lake orders": ["cid"],
      });
   });

   it("covers a composite source's fields on each member that defines them", async () => {
      const model = `##! experimental.composite_sources
source: a is lake.table('orders') extend {
   accept: amount, note
   dimension: twice is amount * 2
}
source: b is lake.table('customers') extend {
   accept: id, name
   dimension: twice is id * 2
}
source: comp is compose(a, b)`;
      // A composite's own field names itself; each member reads it as it
      // defines it.
      expect(await readsOf(model, new Set(["comp"]))).toEqual({
         "lake customers": ["id", "name"],
         "lake orders": ["amount", "note"],
      });
      expect(
         await readsOf(
            `${model}\nquery: q is comp -> { group_by: twice }`,
            new Set(),
         ),
      ).toEqual({
         "lake customers": [],
         "lake orders": ["amount"],
      });
   });

   it("surfaces a joined source's fields through the surfaced one", async () => {
      expect(
         await readsOf(
            `source: c is lake.table('customers')
source: o is lake.table('orders') extend {
   accept: id, cid
   join_one: cc is c on cid = cc.id
}`,
            new Set(["o"]),
         ),
      ).toEqual({
         "lake customers": ["id", "name", "spare"],
         "lake orders": ["cid", "id"],
      });
   });

   it("reads a gate's columns from its compiled where:", async () => {
      const model = `##! experimental.givens
given: ORG :: number
#(access_filter) org = $ORG
source: gated is lake.table('orders') extend { accept: id, org }
query: q is gated -> { group_by: id }`;
      // Not surfaced: only the query and the gate read it.
      const without = await readsOf(model, new Set());
      const withGate = await readsOf(model, new Set(), true);
      expect(withGate["lake orders"]).toEqual(["id", "org"]);
      expect(without["lake orders"]).toEqual(["id"]);
   });

   it("gives an .sql() source a whole-output contract", async () => {
      const reads = await readsOf(
         `source: s is lake.sql("""SELECT id, amount FROM orders""")`,
         "all",
      );
      expect(Object.values(reads)).toEqual(["all"]);
      expect(Object.keys(reads)[0]).toStartWith("lake sql:");
   });

   it("widens a relation a raw SQL expression reads", async () => {
      expect(
         await readsOf(
            `##! experimental.sql_functions
source: o is lake.table('orders') extend {
   dimension: n is sql_number("\${amount} + 1")
   view: v is { group_by: n }
}`,
            new Set(),
         ),
      ).toEqual({ "lake orders": "all" });
   });

   it("reads the joined columns a raw SQL expression names", async () => {
      expect(
         await readsOf(
            `##! experimental.sql_functions
source: c is lake.table('customers')
source: o is lake.table('orders') extend {
   join_one: cc is c on cid = cc.id
   where: sql_boolean("\${cc.spare} > 0")
}`,
            new Set(),
         ),
      ).toEqual({ "lake customers": ["id", "spare"], "lake orders": "all" });
   });

   it("resolves a dimension chain past the depth limit once", async () => {
      const dims = Array.from({ length: 100 }, (_, i) =>
         i === 0
            ? "dimension: d0 is amount"
            : i === 1
              ? "dimension: d1 is amount + 1"
              : `dimension: d${i} is d${i - 1} + d${i - 2}`,
      ).join("\n   ");
      const visits = { resolutions: 0 };
      expect(
         await readsOf(
            `source: o is lake.table('orders') extend {
   ${dims}
   where: d99 > 0
}`,
            new Set(),
            false,
            visits,
         ),
      ).toEqual({ "lake orders": "all" });
      // Remembered resolutions: linear in the chain (a cut at the depth
      // limit resolves again, but never once per branch reaching it, which
      // is exponential).
      expect(visits.resolutions).toBeGreaterThan(0);
      expect(visits.resolutions).toBeLessThanOrEqual(50 * 100);
   });

   it("keys a virtual() handle by its handle, with its declared fields", async () => {
      const urlReader = new InMemoryURLReader(
         new Map([
            [
               `${ROOT}m.malloy`,
               `##! experimental.virtual_source
type: OrdersT is { id :: number, amount :: number }
source: v is lake.virtual('shop.orders')::OrdersT`,
            ],
         ]),
      );
      const runtime = new Runtime({ urlReader, connections });
      const compiled = await runtime
         .loadModel(new URL(`${ROOT}m.malloy`))
         .getModel();
      const reads = new ColumnReads();
      reads.addModel(modelDefOf(compiled), { surface: "all" });
      const read = reads.inputs.get(readKey("lake", "virtual", "shop.orders"));
      expect(read?.kind).toBe("virtual");
      expect([...(read?.columns as Set<string>)].sort()).toEqual([
         "amount",
         "id",
      ]);
      expect(
         (read?.declaredFields as { name: string }[]).map((f) => f.name),
      ).toEqual(["id", "amount"]);
   });

   it("covers an anonymous run: query, and a table a count() alone reads", async () => {
      expect(
         await readsOf(
            `source: o is lake.table('orders')
run: o -> { group_by: note }
query: n is lake.table('customers') -> { aggregate: k is count() }`,
            new Set(),
         ),
      ).toEqual({ "lake customers": [], "lake orders": ["note"] });
   });

   it("widens every relation a %{} embedded query reads, a stage's extend: joins included", async () => {
      const reads = await readsOf(
         `source: c is lake.table('customers')
source: o is lake.table('orders')
source: s is lake.sql("""SELECT * FROM (%{
   o -> {
      extend: { join_one: cc is c on cid = cc.id }
      group_by: cc.name
   }
})""")`,
         new Set(),
      );
      expect(reads["lake customers"]).toBe("all");
      expect(reads["lake orders"]).toBe("all");
   });

   it("resolves a long chain of dimensions, each built on the two before it, once each", async () => {
      // Without remembering finished resolutions this walk is exponential in
      // the chain's length (each dimension resolves both before it again).
      const dims = ["dimension: d0 is amount", "dimension: d1 is amount + 1"];
      for (let i = 2; i < 40; i++) {
         dims.push(`dimension: d${i} is d${i - 1} + d${i - 2}`);
      }
      const visits = { resolutions: 0 };
      expect(
         await readsOf(
            `source: o is lake.table('orders') extend {
   accept: amount
   ${dims.join("\n   ")}
}`,
            new Set(["o"]),
            false,
            visits,
         ),
      ).toEqual({ "lake orders": ["amount"] });
      expect(visits.resolutions).toBeGreaterThan(0);
      expect(visits.resolutions).toBeLessThanOrEqual(4 * 40);
   });

   it("surfaces internal and private fields, which a caller or a build may read", async () => {
      expect(
         await readsOf(
            `##! experimental.access_modifiers
source: o is lake.table('orders') include { public: id; internal: amount; private: cid }`,
            "all",
         ),
      ).toEqual({
         "lake orders": ["amount", "cid", "id", "note", "org", "rec", "unused"],
      });
   });

   it("keeps a table() read and a virtual() read of one handle as two inputs, each with its own contract", async () => {
      const text = `##! experimental.virtual_source
type: T is { id :: number }
source: t is lake.table('orders')
source: v is lake.virtual('orders')::T`;
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(new Map([[`${ROOT}m.malloy`, text]])),
         connections,
      });
      const compiled = await runtime
         .loadModel(new URL(`${ROOT}m.malloy`))
         .getModel();
      const reads = new ColumnReads();
      reads.addModel(modelDefOf(compiled), { surface: "all" });
      const table = reads.inputs.get(readKey("lake", "table", "orders"));
      const virtual = reads.inputs.get(readKey("lake", "virtual", "orders"));
      // Keyed by handle alone, the second read joined the first: its
      // declared fields were lost and its contract was never checked.
      expect([...(table?.sources ?? [])]).toEqual(["t"]);
      expect([...(virtual?.sources ?? [])]).toEqual(["v"]);
      expect(
         (virtual?.declaredFields as { name: string }[]).map((f) => f.name),
      ).toEqual(["id"]);
   });

   it("keeps every field any declaration of a virtual() handle declares", async () => {
      const declare = (fields: string) => `##! experimental.virtual_source
type: T is { ${fields} }
source: v is lake.virtual('shop.orders')::T`;
      const reads = new ColumnReads();
      for (const text of [
         declare("id :: number"),
         declare("id :: number, amount :: number"),
      ]) {
         const runtime = new Runtime({
            urlReader: new InMemoryURLReader(
               new Map([[`${ROOT}m.malloy`, text]]),
            ),
            connections,
         });
         const compiled = await runtime
            .loadModel(new URL(`${ROOT}m.malloy`))
            .getModel();
         reads.addModel(modelDefOf(compiled), { surface: "all" });
      }
      const read = reads.inputs.get(readKey("lake", "virtual", "shop.orders"));
      expect(
         (read?.declaredFields as { name: string }[]).map((f) => f.name),
      ).toEqual(["id", "amount"]);
   });
});

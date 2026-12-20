// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The serve-time read walks over an array query. fieldPathsIn reads a path
// inside one as the model's other walks do, re-rooted under the array. The
// result walk reports a grouping or ordering by one as unresolved, so a
// stored copy is never admitted on what such a pipeline reads; the gate walk
// already did, and the cases below hold it there.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { type ModelDef, SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { forEachFieldPath } from "../../model/ir/array_query";
import { fieldPathsIn } from "./gate_paths";
import { gateReadsOfSource } from "./gate_reads";
import { resultReadsOfQuery } from "./result_reads";

const FLAGS = "##! experimental { array_queries givens access_modifiers }";

/** Each a dimension `top`, gated, on a row with an array of records. */
const ARRAY_QUERIES: Record<string, string> = {
   // An element field whose name a row column also has.
   colliding: "items -> { aggregate: m is ssn.max() }",
   // ... with another type on the row.
   colliding_type: "items -> { aggregate: m is num.max() }",
   element_only: "items -> { aggregate: m is sku.max() }",
   scalar_each: "stags -> { aggregate: m is each.max() }",
   nested:
      "items -> { select: sku, tw is tags -> { aggregate: c is each.max() } } -> { aggregate: m is tw.max() }",
   renamed: "arr -> { aggregate: m is ssn.max() }",
};

/** Expressions with no array query, which both walks read the same way. */
const PLAIN: Record<string, string> = {
   member: "items.ssn",
   functions:
      "concat(upper(org_id), lower(ssn), coalesce(ssn, org_id), trim(org_id))",
   pick: "pick org_id when ssn = 'x' else ssn",
};

const dbDir = fs.mkdtempSync(path.join(os.tmpdir(), "array-query-reads-"));
const duckdb = new DuckDBConnection("duckdb", path.join(dbDir, "db.duckdb"));
const runtime = new SingleConnectionRuntime({ connection: duckdb });
let model: ModelDef;

function modelText(): string {
   let text = `${FLAGS}\n#(secure)\ngiven: G :: string\n`;
   for (const [k, d] of Object.entries({ ...ARRAY_QUERIES, ...PLAIN })) {
      text +=
         `#(access_filter) top = $G\n` +
         `source: s_${k} is duckdb.table('people') extend {\n` +
         `   dimension: arr is items\n   dimension: top is ${d}\n}\n`;
   }
   return text + "source: plain is duckdb.table('people')\n";
}

beforeAll(async () => {
   await duckdb.runSQL(
      "CREATE TABLE people (id INTEGER, org_id VARCHAR, ssn VARCHAR, num INTEGER, " +
         "items STRUCT(sku VARCHAR, ssn VARCHAR, num VARCHAR, tags VARCHAR[])[], stags VARCHAR[])",
   );
   await duckdb.runSQL(
      "INSERT INTO people VALUES (1, 'o', '1', 1, [{'sku': 'a', 'ssn': 's', 'num': 'n', 'tags': ['x']}], ['p'])",
   );
   model = (await runtime.loadModel(modelText()).getModel())._modelDef;
});

afterAll(async () => {
   await duckdb.close();
   fs.rmSync(dbDir, { recursive: true, force: true });
});

function topOf(k: string): { e: unknown } {
   const src = model.contents[`s_${k}`] as unknown as {
      fields: { name?: string; as?: string; e?: unknown }[];
   };
   const top = src.fields.find((f) => (f.as ?? f.name) === "top");
   return { e: top?.e };
}

function rerooted(e: unknown): string[] {
   const out: string[] = [];
   forEachFieldPath(e, (p) => out.push(p.join(".")), {
      skipKeys: new Set(["at", "location", "overload"]),
   });
   return out;
}

describe("fieldPathsIn over an array query", () => {
   for (const k of [...Object.keys(ARRAY_QUERIES), ...Object.keys(PLAIN)]) {
      it(`reads what the re-rooting walk reads (${k})`, () => {
         const { e } = topOf(k);
         expect(fieldPathsIn(e).map((p) => p.join("."))).toEqual(rerooted(e));
      });
   }

   it("reads an element's field under its array, not as the row's column", () => {
      const paths = fieldPathsIn(topOf("colliding").e).map((p) => p.join("."));
      expect(paths).toContain("items.ssn");
      expect(paths).not.toContain("ssn");
   });
});

describe("the serve-time read walks over an array query", () => {
   for (const k of Object.keys(ARRAY_QUERIES)) {
      it(`reads a gate holding one as unresolved (${k})`, () => {
         const reads = gateReadsOfSource(model.contents[`s_${k}`], model);
         expect(reads?.unresolved).toBe(true);
      });
   }

   for (const query of [
      "run: plain -> { group_by: x is items -> { aggregate: m is ssn.max() } }",
      "run: plain -> { group_by: x is items -> { aggregate: m is sku.max() } }",
      "run: plain -> { select: id, x is items -> { aggregate: m is num.max() }; order_by: x }",
      "run: plain -> { group_by: id; aggregate: n is count(); where: (stags -> { aggregate: m is each.max() }) = 'p' }",
   ]) {
      it(`reads a result that reads one as unresolved (${query})`, async () => {
         const reads = await resultReadsOfQuery(
            runtime.loadModel(modelText()).loadQuery(query),
            new Set(),
            { fromStage: 0 },
         );
         expect(reads).toBeDefined();
         expect(reads?.grouped.unresolved).toBe(true);
         expect(reads?.ordered.unresolved).toBe(true);
      });
   }

   it("still reads a result with no array query as resolved", async () => {
      const reads = await resultReadsOfQuery(
         runtime
            .loadModel(modelText())
            .loadQuery("run: plain -> { group_by: ssn }"),
         new Set(),
         { fromStage: 0 },
      );
      expect(reads?.grouped?.unresolved).toBe(false);
   });
});

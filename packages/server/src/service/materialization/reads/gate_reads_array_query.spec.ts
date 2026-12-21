import { DuckDBConnection } from "@malloydata/db-duckdb";
import { type Connection, SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { gateReadsOfSource } from "./gate_reads";

// Pins how gate-read resolution handles field paths read inside an array
// query (`items -> { aggregate: ... }`): the gate-paths walker reports the
// bare member name (`sku`) where the query reads `items.sku`, and on every
// shape below the gate reads come back unresolved, so a consumer declines
// the stored copy or rollup and answers live.
//
// If this changes, the walker change (moving `fieldPathsIn` onto
// `forEachFieldPath`) must ship with tests that the routes it newly admits
// still respect `#(authorize)` and `#(access_filter)`.

const db = new DuckDBConnection("duckdb", ":memory:");
afterAll(async () => {
   await db.close();
});

const TABLE = `duckdb.sql("""SELECT 1 AS id, 'org1' AS org_id, 'r1' AS ssn, 7 AS price,
  [{'sku': 'org1', 'price': 10, 'ssn': 's1', 'tags': [{'t': 'x'}]}] AS items""")`;

const SHAPES: Record<string, string> = {
   member_aggregate: `dimension: top is items -> { aggregate: m is sku.max() }`,
   member_same_name_as_row_field: `dimension: top is items -> { aggregate: m is ssn.max() }`,
   member_price_vs_row_price: `dimension: top is items -> { aggregate: m is price.max() }`,
   nested_arrays: `dimension: top is items -> { aggregate: m is tags.t.max() }`,
   in_comparison: `dimension: top is pick 'y' when (items -> { aggregate: m is price.max() }) > 5 else 'n'`,
};

const MODEL = `##! experimental { array_queries givens access_modifiers }
given: S :: string
${Object.entries(SHAPES)
   .map(
      ([name, dim]) =>
         `#(access_filter) top = $S\nsource: ${name} is ${TABLE} extend { ${dim} }`,
   )
   .join("\n")}
`;

async function load() {
   const rt = new SingleConnectionRuntime({
      connection: db as unknown as Connection,
   });
   const mm = await rt.loadModel(MODEL).getModel();
   return (
      mm as unknown as { _modelDef: { contents: Record<string, unknown> } }
   )._modelDef;
}

describe("gateReadsOfSource: field paths inside an array query", () => {
   for (const name of Object.keys(SHAPES)) {
      it(`${name}: reads are unresolved and the stored copy is declined`, async () => {
         const md = await load();
         const reads = gateReadsOfSource(md.contents[name], md);
         // Unreadable entirely is also a decline, but pin the present shape.
         expect(reads).toBeDefined();
         expect(reads?.unresolved).toBe(true);
         expect(reads?.comparesNoString).toBe(false);
      });
   }
});

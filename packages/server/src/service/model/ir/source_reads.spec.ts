// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Real-compiler contract for the plan's `reads`: the IR shapes `sourceReads`
// walks (`table`, `query_source`, a stage's `activeJoins`, `sql_select`) are
// pinned against the compiler, so a Malloy change to any of them fails here
// rather than leave a host skipping a rebuild it needed.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { PersistSource } from "@malloydata/malloy";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { plannedSources } from "../../materialization/plan/addressing";
import { readPreparedQuery, resolveStructRefSource } from "./prepared_query";
import { queryTableReads, sourceReads } from "./source_reads";

const ROOT = "file:///reads/";
let connections: FixedConnectionMap;
let lake: DuckDBConnection;
let dir: string;

beforeAll(async () => {
   // A database of its own: DuckDB connections share an instance per path,
   // so another spec's `:memory:` tables would collide with these.
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "source-reads-"));
   lake = new DuckDBConnection("lake", path.join(dir, "lake.duckdb"));
   await lake.runSQL(
      "CREATE TABLE orders AS SELECT 1 AS id, 10 AS amount, 1 AS cid",
   );
   await lake.runSQL("CREATE TABLE customers AS SELECT 1 AS id, 'a' AS name");
   await lake.runSQL("CREATE TABLE regions AS SELECT 1 AS id, 'w' AS label");
   connections = new FixedConnectionMap(new Map([["lake", lake]]), "lake");
});

afterAll(async () => {
   await lake.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

const BASE = `##! experimental.persistence
source: customers is lake.table('customers')
source: regions is lake.table('regions')
source: orders is lake.table('orders') extend {
   join_one: c is customers on cid = c.id
   join_one: r is regions on cid = r.id
}
`;

/** The planned persist source named `name` in `model`. */
async function persisted(model: string, name: string): Promise<PersistSource> {
   const urlReader = new InMemoryURLReader(
      new Map([[`${ROOT}m.malloy`, model]]),
   );
   const runtime = new Runtime({ urlReader, connections });
   const compiled = await runtime
      .loadModel(new URL(`${ROOT}m.malloy`), { importBaseURL: new URL(ROOT) })
      .getModel();
   const found = plannedSources(await runtime.getBuildTargets(compiled)).find(
      (s) => s.name === name,
   );
   expect(found).toBeDefined();
   return found!;
}

const read = (table: string) => ({ connectionName: "lake", table });

describe("sourceReads against the real compiler", () => {
   it("lists the table a query over a table source reads", async () => {
      const s = await persisted(
         `${BASE}#@ persist name="daily"
source: daily is orders -> { group_by: id; aggregate: total is amount.sum() }`,
         "daily",
      );
      expect(sourceReads(s)).toEqual([read("orders")]);
   });

   it("lists the table a query reads straight from connection.table()", async () => {
      const s = await persisted(
         `##! experimental.persistence
#@ persist name="raw"
source: raw is lake.table('orders') -> { select: id, amount }`,
         "raw",
      );
      expect(sourceReads(s)).toEqual([read("orders")]);
   });

   it("lists a join the build uses, and not one it leaves out", async () => {
      const s = await persisted(
         `${BASE}#@ persist name="by_customer"
source: by_customer is orders -> {
   group_by: c.name
   aggregate: total is amount.sum()
}`,
         "by_customer",
      );
      // `r` is declared on orders and read by no field of the build.
      expect(sourceReads(s)).toEqual([read("customers"), read("orders")]);
   });

   it("lists a join a stage's where: reaches", async () => {
      const s = await persisted(
         `${BASE}#@ persist name="west"
source: west is orders -> { where: r.label = 'w'; select: id }`,
         "west",
      );
      expect(sourceReads(s)).toEqual([read("orders"), read("regions")]);
   });

   it("lists a join a stage declares in its own extend:", async () => {
      const s = await persisted(
         `${BASE}#@ persist name="named"
source: named is lake.table('orders') -> {
   extend: { join_one: k is customers on cid = k.id }
   group_by: k.name
}`,
         "named",
      );
      expect(sourceReads(s)).toEqual([read("customers"), read("orders")]);
   });

   it("lists what a persisted upstream reads, as the inlined sql does", async () => {
      const s = await persisted(
         `${BASE}#@ persist name="daily"
source: daily is orders -> { group_by: c.name; aggregate: total is amount.sum() }
#@ persist name="top"
source: top is daily -> { select: name; limit: 1 }`,
         "top",
      );
      expect(sourceReads(s)).toEqual([read("customers"), read("orders")]);
   });

   it("is unknown for an .sql() source: its text names tables Malloy does not parse", async () => {
      const s = await persisted(
         `##! experimental.persistence
#@ persist name="via_sql"
source: via_sql is lake.sql("""SELECT o.id FROM orders o JOIN customers c ON o.cid = c.id""")`,
         "via_sql",
      );
      expect(sourceReads(s)).toBeUndefined();
   });

   it("is unknown for a query over an .sql() source", async () => {
      const s = await persisted(
         `##! experimental.persistence
source: q is lake.sql("""SELECT * FROM orders""")
#@ persist name="over_sql"
source: over_sql is q -> { group_by: id }`,
         "over_sql",
      );
      expect(sourceReads(s)).toBeUndefined();
   });

   it("is unknown when a raw SQL expression may hold a subquery", async () => {
      const s = await persisted(
         `##! experimental.sql_functions
${BASE}#@ persist name="raw_expr"
source: raw_expr is orders -> {
   group_by: n is sql_number("(SELECT count(*) FROM regions)")
}`,
         "raw_expr",
      );
      expect(sourceReads(s)).toBeUndefined();
   });

   it("is not unknown for a built-in function's own SQL", async () => {
      const s = await persisted(
         `${BASE}#@ persist name="rounded"
source: rounded is orders -> { group_by: r2 is round(amount / 3, 1) }`,
         "rounded",
      );
      expect(sourceReads(s)).toEqual([read("orders")]);
   });

   it("reads a bound virtual() handle as its table, keyed by the handle", async () => {
      const model = `##! experimental { persistence virtual_source }
type: OrdersT is { id :: number, amount :: number, cid :: number }
source: v is lake.virtual('shop.orders')::OrdersT
#@ persist name="by_id"
source: by_id is v -> { group_by: id; aggregate: total is amount.sum() }`;
      const s = await persisted(model, "by_id");
      const handles = new Map([["lake", new Map([["shop.orders", "orders"]])]]);
      expect(sourceReads(s, handles)).toEqual([
         { connectionName: "lake", table: "orders", handle: "shop.orders" },
      ]);
      // Unbound, no table can be named for it: unknown, as before.
      expect(sourceReads(s)).toBeUndefined();
      expect(
         sourceReads(s, new Map([["lake", new Map([["other", "orders"]])]])),
      ).toBeUndefined();
   });

   it("reads a join to a bound handle beside a table", async () => {
      const model = `##! experimental { persistence virtual_source }
type: CustomersT is { id :: number, name :: string }
source: cv is lake.virtual('crm.customers')::CustomersT
source: o is lake.table('orders') extend {
   join_one: c is cv on cid = c.id
}
#@ persist name="named"
source: named is o -> { group_by: c.name }`;
      const s = await persisted(model, "named");
      const handles = new Map([
         ["lake", new Map([["crm.customers", "customers"]])],
      ]);
      expect(sourceReads(s, handles)).toEqual([
         {
            connectionName: "lake",
            table: "customers",
            handle: "crm.customers",
         },
         read("orders"),
      ]);
   });

   it("is unknown for a definition it cannot read", () => {
      expect(sourceReads({ _sourceDef: undefined })).toBeUndefined();
      expect(sourceReads({ _sourceDef: { type: "virtual" } })).toBeUndefined();
      expect(
         sourceReads({
            _sourceDef: {
               type: "query_source",
               query: { structRef: "orders", pipeline: [] },
            },
         }),
      ).toBeUndefined();
   });
});

// Differential: the tables `sourceReads`/`queryTableReads` report against the
// tables Malloy's own generated SQL names. `source_reads` re-derives which
// joins a stage activates, so a compiler change to join activation shows
// here. The shape is a `drill:` on a view grouped by a joined field, which
// activates the join (Malloy #3158).
describe("reads agree with the generated SQL", () => {
   const TABLES = ["orders", "customers", "regions"];
   const DRILL_BASE = `${BASE}source: shop is orders extend {
   view: by_customer is { group_by: c.name; aggregate: total is amount.sum() }
}
`;

   /** The fixture's known tables that `sql` names, sorted. */
   const tablesIn = (sql: string) =>
      TABLES.filter((t) => new RegExp(`\\b${t}\\b`).test(sql)).sort();
   const names = (reads: { table: string }[] | undefined) =>
      reads?.map((r) => r.table).sort();

   async function load(model: string) {
      const urlReader = new InMemoryURLReader(
         new Map([[`${ROOT}m.malloy`, model]]),
      );
      const runtime = new Runtime({ urlReader, connections });
      const materializer = runtime.loadModel(new URL(`${ROOT}m.malloy`), {
         importBaseURL: new URL(ROOT),
      });
      return { runtime, materializer, model: await materializer.getModel() };
   }

   it("for a persist source that drills into a view grouped by a joined field", async () => {
      const { runtime, model } = await load(
         `${DRILL_BASE}#@ persist name="drilled"
source: drilled is shop -> { drill: by_customer.name = 'a'; select: id }`,
      );
      const targets = await runtime.getBuildTargets(model);
      const target = targets.connections
         .flatMap((c) => c.targets)
         .find((t) => t.sources.some((s) => s.name === "drilled"));
      expect(target).toBeDefined();
      const source = plannedSources(targets).find((s) => s.name === "drilled");
      // The drill reaches `c`, so the build joins customers.
      expect(tablesIn(target!.sql)).toEqual(["customers", "orders"]);
      expect(names(sourceReads(source!))).toEqual(tablesIn(target!.sql));
   });

   it("for a query that drills into a view grouped by a joined field", async () => {
      const { materializer } = await load(DRILL_BASE);
      const query = materializer.loadQuery(
         "run: shop -> { drill: by_customer.name = 'a'; aggregate: n is count() }",
      );
      const sql = (await query.getPreparedResult()).sql;
      const prepared = await readPreparedQuery(query);
      const reads = queryTableReads(
         prepared.compositeResolvedSourceDef ??
            resolveStructRefSource(prepared.structRef, prepared.modelDef),
         prepared.pipeline,
      );
      expect(tablesIn(sql)).toEqual(["customers", "orders"]);
      expect(names(reads)).toEqual(tablesIn(sql));
   });

   it("for a query over a bound virtual() handle, as Malloy compiles it (no gate graft)", async () => {
      const { materializer } = await load(`##! experimental.virtual_source
type: OrdersT is { id :: number, amount :: number, cid :: number }
#(access_filter) cid = 1
source: gated is lake.virtual('shop.orders')::OrdersT
`);
      const virtualMap = new Map([
         ["lake", new Map([["shop.orders", "orders"]])],
      ]);
      const query = materializer.loadQuery(
         "run: gated -> { aggregate: n is count() }",
      );
      const sql = (await query.getPreparedResult({ virtualMap })).sql;
      const prepared = await readPreparedQuery(query);
      const reads = queryTableReads(
         prepared.compositeResolvedSourceDef ??
            resolveStructRefSource(prepared.structRef, prepared.modelDef),
         prepared.pipeline,
         virtualMap,
      );
      expect(tablesIn(sql)).toEqual(["orders"]);
      expect(names(reads)).toEqual(tablesIn(sql));
      expect(reads?.[0]?.handle).toBe("shop.orders");
   });

   // A differential corpus: for each query, the tables `queryTableReads`
   // reports are exactly the tables Malloy's generated SQL names. A join the
   // query never reaches must be absent from both.
   const CORPUS: [string, string][] = [
      ["a plain aggregate", "run: shop -> { aggregate: n is count() }"],
      ["a group_by through a join", "run: shop -> { group_by: c.name }"],
      [
         "a where: through a join",
         "run: shop -> { where: r.label = 'w'; aggregate: n is count() }",
      ],
      [
         "a measure through a join",
         "run: shop -> { aggregate: names is c.count() }",
      ],
      ["two joins", "run: shop -> { group_by: c.name, r.label }"],
      ["a named view", "run: shop -> by_customer"],
      [
         "a second stage",
         "run: shop -> { group_by: c.name; aggregate: t is amount.sum() } -> { select: name }",
      ],
      [
         "a nest through a join",
         "run: shop -> { group_by: r.label; nest: by_c is { group_by: c.name } }",
      ],
      [
         "a filter reaching a join in an extended source",
         "run: shop extend { where: c.name = 'a' } -> { aggregate: n is count() }",
      ],
   ];
   for (const [label, text] of CORPUS) {
      it(`for ${label}`, async () => {
         const { materializer } = await load(DRILL_BASE);
         const query = materializer.loadQuery(text);
         const sql = (await query.getPreparedResult()).sql;
         const prepared = await readPreparedQuery(query);
         const reads = queryTableReads(
            prepared.compositeResolvedSourceDef ??
               resolveStructRefSource(prepared.structRef, prepared.modelDef),
            prepared.pipeline,
         );
         expect(names(reads)).toEqual(tablesIn(sql));
      });
   }
});

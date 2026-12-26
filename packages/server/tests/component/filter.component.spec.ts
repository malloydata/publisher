// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// DEPRECATED FEATURE COVERAGE — delete together with `#(filter)`,
// `filterParams` and `bypassFilters` (see RELEASE_NOTES deprecations).
// Every test in this file is about that deprecated feature.

import { unrecordedAudit } from "../../src/service/governance/access_record";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Connection } from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import fs from "fs/promises";
import path from "path";
import { BadRequestError } from "../../src/errors";
import type { Model } from "../../src/service/package/model";
import { modelFromFile } from "../../src/test_helpers/model_from_file";
import {
   seededDuckdb,
   writeTempPackage,
} from "../../src/test_helpers/temp_package";

let TEST_PKG_DIR: string;
let removePkgDir: () => void;
let duckdbConnection: DuckDBConnection;

const SEED_SQL = `
CREATE OR REPLACE TABLE orders (
   order_id INTEGER,
   region VARCHAR,
   status VARCHAR,
   customer_id VARCHAR,
   amount DOUBLE
);
INSERT INTO orders VALUES
   (1, 'US', 'active', 'cust_a', 100.0),
   (2, 'US', 'active', 'cust_a', 200.0),
   (3, 'EU', 'active', 'cust_b', 150.0),
   (4, 'EU', 'cancelled', 'cust_b', 75.0),
   (5, 'APAC', 'active', 'cust_c', 300.0),
   (6, 'APAC', 'cancelled', 'cust_c', 50.0);
`;

const MODEL_WITH_REQUIRED = `
#(filter) dimension=region type=in
#(filter) dimension=status type=equal
#(filter) name=tenant dimension=customer_id type=equal implicit required
source: orders is duckdb.table('orders') extend {
   primary_key: order_id

   measure:
      order_count is count()
      total_amount is sum(amount)

   view: summary is {
      aggregate: order_count, total_amount
   }

   view: by_region is {
      group_by: region
      aggregate: order_count, total_amount
      order_by: region
   }
}
`;

const MODEL_OPTIONAL_ONLY = `
#(filter) dimension=region type=in
#(filter) dimension=status type=equal
source: orders is duckdb.table('orders') extend {
   primary_key: order_id

   measure:
      order_count is count()
      total_amount is sum(amount)

   view: summary is {
      aggregate: order_count, total_amount
   }

   view: by_region is {
      group_by: region
      aggregate: order_count, total_amount
      order_by: region
   }
}
`;

const NOTEBOOK_MALLOYNB = `>>>markdown
# Test Notebook

>>>malloy
import "orders_optional.malloy"

>>>malloy
run: orders -> summary
`;

// Base source with 3 filters: region (in), status (equal), customer_id (equal, required)
const MODEL_BASE_FOR_EXTEND = `
#(filter) name=region dimension=region type=in
#(filter) name=status dimension=status type=equal
#(filter) name=tenant dimension=customer_id type=equal required
source: base_orders is duckdb.table('orders') extend {
   primary_key: order_id

   measure:
      order_count is count()
      total_amount is sum(amount)

   view: summary is {
      aggregate: order_count, total_amount
   }
}
`;

// Extending source: overrides region (in → equal), overrides tenant
// (removes required), keeps status from base unchanged
const MODEL_CHILD_EXTEND = `
import "base_orders.malloy"

#(filter) name=region dimension=region type=equal
#(filter) name=tenant dimension=customer_id type=equal
source: child_orders is base_orders extend {}
`;

// Model with a given: declaration — view filters rows by the given value
const MODEL_WITH_GIVENS = `##! experimental.givens

given: target_region :: string is 'US'

source: orders is duckdb.table('orders') extend {
   primary_key: order_id

   measure:
      order_count is count()
      total_amount is sum(amount)

   view: by_given_region is {
      where: region = $target_region
      aggregate: order_count, total_amount
   }
}
`;

// Model with both a #(filter) annotation and a given: declaration to verify composition
const MODEL_WITH_GIVENS_AND_FILTER = `##! experimental.givens

given: target_region :: string is 'US'

#(filter) dimension=status type=equal
source: orders is duckdb.table('orders') extend {
   primary_key: order_id

   measure:
      order_count is count()
      total_amount is sum(amount)

   view: by_given_region is {
      where: region = $target_region
      aggregate: order_count, total_amount
   }
}
`;

const NOTEBOOK_GIVENS = `>>>markdown
# Givens Test

>>>malloy
import "orders_givens.malloy"

>>>malloy
run: orders -> by_given_region
`;
import { QueryPrivileges } from "../../src/service/query/model_query_request";

// One malformed note (`type=between` is no filter type) beside a well-formed
// required filter and a well-formed optional one.
const MODEL_ONE_MALFORMED = `
#(filter) dimension=region type=in
#(filter) name=tenant dimension=customer_id type=equal implicit required
#(filter) name=bad dimension=status type=between
source: orders is duckdb.table('orders') extend {
   primary_key: order_id
   measure: order_count is count()
   view: summary is { aggregate: order_count }
}
`;

// The required filter itself is the malformed note (`type=equl`).
const MODEL_MALFORMED_REQUIRED = `
#(filter) dimension=region type=in
#(filter) name=tenant dimension=customer_id type=equl required
source: orders is duckdb.table('orders') extend {
   primary_key: order_id
   measure: order_count is count()
   view: summary is { aggregate: order_count }
}
`;

beforeAll(async () => {
   duckdbConnection = await seededDuckdb(SEED_SQL);
   ({ dir: TEST_PKG_DIR, cleanup: removePkgDir } = writeTempPackage(
      {},
      { prefix: "filter-component-" },
   ));
});

afterAll(async () => {
   await duckdbConnection.close();
   removePkgDir();
});

function getConnections(): Map<string, Connection> {
   return new Map<string, Connection>([["duckdb", duckdbConnection]]);
}

async function writeFile(filename: string, content: string): Promise<void> {
   await fs.writeFile(path.join(TEST_PKG_DIR, filename), content, "utf-8");
}

type Row = Record<string, unknown>;

/**
 * Malloy's compactResult (queryResults.data.value) is the raw array of row objects.
 */
function asRows(compactResult: unknown): Row[] {
   return compactResult as Row[];
}

describe("filter integration", () => {
   beforeEach(async () => {
      await writeFile("orders.malloy", MODEL_WITH_REQUIRED);
      await writeFile("orders_optional.malloy", MODEL_OPTIONAL_ONLY);
      await writeFile("test_notebook.malloynb", NOTEBOOK_MALLOYNB);
   });

   afterEach(async () => {
      const files = await fs.readdir(TEST_PKG_DIR);
      for (const f of files) {
         if (f.endsWith(".malloy") || f.endsWith(".malloynb")) {
            await fs.unlink(path.join(TEST_PKG_DIR, f));
         }
      }
   });

   // -----------------------------------------------------------------------
   // Model loading & filter metadata
   // -----------------------------------------------------------------------
   describe("model loading", () => {
      it("parses filter annotations and exposes them via getSources()", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders.malloy",
            connections: getConnections(),
         });

         const sources = model.getSources();
         expect(sources).toBeDefined();
         expect(sources!.length).toBeGreaterThanOrEqual(1);

         const ordersSource = sources!.find((s) => s.name === "orders");
         expect(ordersSource).toBeDefined();
         expect(ordersSource!.filters).toBeDefined();
         expect(ordersSource!.filters!.length).toBe(3);

         const regionFilter = ordersSource!.filters!.find(
            (f) => f.dimension === "region",
         );
         expect(regionFilter).toBeDefined();
         expect(regionFilter!.type).toBe("in");
         expect(regionFilter!.required).toBe(false);
         expect(regionFilter!.implicit).toBe(false);

         const statusFilter = ordersSource!.filters!.find(
            (f) => f.dimension === "status",
         );
         expect(statusFilter).toBeDefined();
         expect(statusFilter!.type).toBe("equal");
         expect(statusFilter!.required).toBe(false);

         const tenantFilter = ordersSource!.filters!.find(
            (f) => f.dimension === "customer_id",
         );
         expect(tenantFilter).toBeDefined();
         expect(tenantFilter!.name).toBe("tenant");
         expect(tenantFilter!.type).toBe("equal");
         expect(tenantFilter!.implicit).toBe(true);
         expect(tenantFilter!.required).toBe(true);
      });

      it("loads a model with optional-only filters", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders_optional.malloy",
            connections: getConnections(),
         });

         const sources = model.getSources();
         const ordersSource = sources!.find((s) => s.name === "orders");
         expect(ordersSource!.filters!.length).toBe(2);
         expect(ordersSource!.filters!.every((f) => f.required === false)).toBe(
            true,
         );
      });
   });

   // -----------------------------------------------------------------------
   // Query execution with optional filters
   // -----------------------------------------------------------------------
   describe("query execution with optional filters", () => {
      it("runs unfiltered query (no filterParams provided)", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders_optional.malloy",
            connections: getConnections(),
         });

         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "orders",
            queryName: "summary",
         });

         const r = asRows(compactResult);
         expect(r.length).toBe(1);
         expect(Number(r[0].order_count)).toBe(6);
         expect(Number(r[0].total_amount)).toBe(875);
      });

      it("applies region=in filter with single value", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders_optional.malloy",
            connections: getConnections(),
         });

         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "orders",
            queryName: "summary",
            filterParams: { region: ["US"] },
         });

         const r = asRows(compactResult);
         expect(r.length).toBe(1);
         expect(Number(r[0].order_count)).toBe(2);
         expect(Number(r[0].total_amount)).toBe(300);
      });

      it("applies region=in filter with multiple values", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders_optional.malloy",
            connections: getConnections(),
         });

         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "orders",
            queryName: "summary",
            filterParams: { region: ["US", "EU"] },
         });

         const r = asRows(compactResult);
         expect(r.length).toBe(1);
         expect(Number(r[0].order_count)).toBe(4);
         expect(Number(r[0].total_amount)).toBe(525);
      });

      it("applies status=equal filter", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders_optional.malloy",
            connections: getConnections(),
         });

         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "orders",
            queryName: "summary",
            filterParams: { status: "active" },
         });

         const r = asRows(compactResult);
         expect(r.length).toBe(1);
         expect(Number(r[0].order_count)).toBe(4);
         expect(Number(r[0].total_amount)).toBe(750);
      });

      it("applies combined region + status filters", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders_optional.malloy",
            connections: getConnections(),
         });

         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "orders",
            queryName: "summary",
            filterParams: { region: ["EU"], status: "cancelled" },
         });

         const r = asRows(compactResult);
         expect(r.length).toBe(1);
         expect(Number(r[0].order_count)).toBe(1);
         expect(Number(r[0].total_amount)).toBe(75);
      });

      it("works with by_region view and filters", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders_optional.malloy",
            connections: getConnections(),
         });

         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "orders",
            queryName: "by_region",
            filterParams: { status: "cancelled" },
         });

         const r = asRows(compactResult);
         expect(r.length).toBe(2);
         const regions = r.map((row) => row.region);
         expect(regions).toContain("EU");
         expect(regions).toContain("APAC");
      });

      it("works with ad-hoc query string and filters", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders_optional.malloy",
            connections: getConnections(),
         });

         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            query: "run: orders -> { aggregate: order_count is count() }",
            filterParams: { region: ["APAC"] },
         });

         const r = asRows(compactResult);
         expect(r.length).toBe(1);
         expect(Number(r[0].order_count)).toBe(2);
      });
   });

   // -----------------------------------------------------------------------
   // Mixed givens + #(filter) composition on the query-results path
   //
   // PR 5/6 of the givens migration deprecates `#(filter)` but keeps both
   // injection paths working independently and in combination. These tests
   // assert that `model.runQuery` (the path behind POST /…/query)
   // composes a `given:` substitution with a `filterParams` WHERE-injection
   // — same model, same call, both effects apply.
   // -----------------------------------------------------------------------
   describe("givens + filterParams composition", () => {
      it("composes a given override with filterParams on runQuery", async () => {
         await writeFile(
            "orders_givens_filter.malloy",
            MODEL_WITH_GIVENS_AND_FILTER,
         );
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders_givens_filter.malloy",
            connections: getConnections(),
         });

         // given restricts to APAC; filterParam restricts to active.
         // APAC + active: only (5,'APAC','active',300) → order_count=1, total_amount=300.
         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "orders",
            queryName: "by_given_region",
            filterParams: { status: "active" },
            givens: { target_region: "APAC" },
         });

         const r = asRows(compactResult);
         expect(r.length).toBe(1);
         expect(Number(r[0].order_count)).toBe(1);
         expect(Number(r[0].total_amount)).toBe(300);
      });

      it("falls back to the given default when no override is supplied", async () => {
         await writeFile(
            "orders_givens_filter.malloy",
            MODEL_WITH_GIVENS_AND_FILTER,
         );
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders_givens_filter.malloy",
            connections: getConnections(),
         });

         // Default given target_region='US'; filterParam restricts to active.
         // US + active: (1,'US','active',100) and (2,'US','active',200) → order_count=2, total_amount=300.
         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "orders",
            queryName: "by_given_region",
            filterParams: { status: "active" },
         });

         const r = asRows(compactResult);
         expect(r.length).toBe(1);
         expect(Number(r[0].order_count)).toBe(2);
         expect(Number(r[0].total_amount)).toBe(300);
      });
   });

   // -----------------------------------------------------------------------
   // Required filter enforcement
   // -----------------------------------------------------------------------
   describe("required filter enforcement", () => {
      it("throws when required filter is missing", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders.malloy",
            connections: getConnections(),
         });

         await expect(
            model.runQuery(unrecordedAudit(), {
               sourceName: "orders",
               queryName: "summary",
               filterParams: {
                  region: ["US"],
               },
            }),
         ).rejects.toThrow(BadRequestError);
      });

      it("throws descriptive error for missing required filter", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders.malloy",
            connections: getConnections(),
         });

         try {
            await model.runQuery(unrecordedAudit(), {
               sourceName: "orders",
               queryName: "summary",
               filterParams: {},
            });
            throw new Error("Should have thrown");
         } catch (error) {
            expect(error).toBeInstanceOf(BadRequestError);
            expect((error as Error).message).toContain("tenant");
         }
      });

      it("succeeds when required filter is provided", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders.malloy",
            connections: getConnections(),
         });

         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "orders",
            queryName: "summary",
            filterParams: { tenant: "cust_a", region: ["US"] },
         });

         const r = asRows(compactResult);
         expect(r.length).toBe(1);
         expect(Number(r[0].order_count)).toBe(2);
         expect(Number(r[0].total_amount)).toBe(300);
      });

      it("applies required + optional filters together", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders.malloy",
            connections: getConnections(),
         });

         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "orders",
            queryName: "summary",
            filterParams: { tenant: "cust_b", status: "cancelled" },
         });

         const r = asRows(compactResult);
         expect(r.length).toBe(1);
         expect(Number(r[0].order_count)).toBe(1);
         expect(Number(r[0].total_amount)).toBe(75);
      });
   });

   // -----------------------------------------------------------------------
   // bypassFilters
   // -----------------------------------------------------------------------
   describe("a malformed #(filter) note", () => {
      beforeEach(async () => {
         await writeFile("one_malformed.malloy", MODEL_ONE_MALFORMED);
         await writeFile("malformed_required.malloy", MODEL_MALFORMED_REQUIRED);
      });

      async function load(file: string): Promise<Model> {
         return modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: file,
            connections: getConnections(),
         });
      }

      it("does not stop the well-formed required filter beside it from being enforced", async () => {
         const model = await load("one_malformed.malloy");
         await expect(
            model.runQuery(unrecordedAudit(), {
               sourceName: "orders",
               queryName: "summary",
               filterParams: { region: ["US"] },
            }),
         ).rejects.toThrow(/Required filter "tenant"/);
      });

      it("does not stop the well-formed filters beside it from applying", async () => {
         const model = await load("one_malformed.malloy");
         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "orders",
            queryName: "summary",
            filterParams: { tenant: "cust_a", region: ["US", "EU"] },
         });
         // cust_a has two orders, both in US; unfiltered there are six.
         expect(Number(asRows(compactResult)[0]!.order_count)).toBe(2);
      });

      it("refuses every query on a source whose required filter does not parse, rather than answer without it", async () => {
         const model = await load("malformed_required.malloy");
         await expect(
            model.runQuery(unrecordedAudit(), {
               sourceName: "orders",
               queryName: "summary",
               filterParams: { tenant: "cust_a", region: ["US"] },
            }),
         ).rejects.toThrow(
            /Required filter "tenant" cannot be applied: its #\(filter\) annotation is malformed/,
         );
      });
   });

   describe("bypassFilters", () => {
      it("skips required filter validation when bypassFilters=true", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders.malloy",
            connections: getConnections(),
         });

         const { compactResult } = await model.runQuery(
            unrecordedAudit(),
            { sourceName: "orders", queryName: "summary", filterParams: {} },
            QueryPrivileges.of({ bypassFilters: true }),
         );

         const r = asRows(compactResult);
         expect(r.length).toBe(1);
         expect(Number(r[0].order_count)).toBe(6);
         expect(Number(r[0].total_amount)).toBe(875);
      });

      it("ignores provided filters when bypassFilters=true", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "orders_optional.malloy",
            connections: getConnections(),
         });

         const { compactResult } = await model.runQuery(
            unrecordedAudit(),
            {
               sourceName: "orders",
               queryName: "summary",
               filterParams: { region: ["US"] },
            },
            QueryPrivileges.of({ bypassFilters: true }),
         );

         const r = asRows(compactResult);
         expect(Number(r[0].order_count)).toBe(6);
      });
   });

   // -----------------------------------------------------------------------
   // A notebook's queries, run on the notebook's own path
   // -----------------------------------------------------------------------
   describe("notebook cell execution", () => {
      it("executes notebook code cell without filters", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "test_notebook.malloynb",
            connections: getConnections(),
         });

         // Cell 2 is `run: orders -> summary`.
         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            query: "run: orders -> summary",
         });
         const notebookRows = asRows(compactResult);
         expect(notebookRows.length).toBe(1);
         expect(Number(notebookRows[0].order_count)).toBe(6);
         expect(Number(notebookRows[0].total_amount)).toBe(875);
      });

      it("applies givens to notebook cell execution", async () => {
         await writeFile("orders_givens.malloy", MODEL_WITH_GIVENS);
         await writeFile("givens_notebook.malloynb", NOTEBOOK_GIVENS);
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "givens_notebook.malloynb",
            connections: getConnections(),
         });

         // Cell 2: run: orders -> by_given_region with target_region overridden to 'EU'
         // EU rows: (3,'EU','active',150) and (4,'EU','cancelled',75) → order_count=2, total_amount=225
         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            query: "run: orders -> by_given_region",
            givens: { target_region: "EU" },
         });
         const notebookRows = asRows(compactResult);
         expect(notebookRows.length).toBe(1);
         expect(Number(notebookRows[0].order_count)).toBe(2);
         expect(Number(notebookRows[0].total_amount)).toBe(225);
      });
   });

   // -----------------------------------------------------------------------
   // Extended source filter inheritance
   // -----------------------------------------------------------------------
   describe("extended source filter inheritance", () => {
      beforeEach(async () => {
         await writeFile("base_orders.malloy", MODEL_BASE_FOR_EXTEND);
         await writeFile("child_orders.malloy", MODEL_CHILD_EXTEND);
      });

      it("inherits base-only filters on extended source", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "child_orders.malloy",
            connections: getConnections(),
         });

         const sources = model.getSources();
         const child = sources!.find((s) => s.name === "child_orders");
         expect(child).toBeDefined();
         expect(child!.filters).toBeDefined();

         // status is defined only on the base — it should carry through
         const statusFilter = child!.filters!.find((f) => f.name === "status");
         expect(statusFilter).toBeDefined();
         expect(statusFilter!.type).toBe("equal");
      });

      it("child overrides base filter type", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "child_orders.malloy",
            connections: getConnections(),
         });

         const sources = model.getSources();
         const child = sources!.find((s) => s.name === "child_orders");
         expect(child).toBeDefined();

         // region: base=in, child overrides to equal
         const regionFilter = child!.filters!.find((f) => f.name === "region");
         expect(regionFilter).toBeDefined();
         expect(regionFilter!.type).toBe("equal");
      });

      it("child can remove required flag by overriding", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "child_orders.malloy",
            connections: getConnections(),
         });

         const sources = model.getSources();
         const child = sources!.find((s) => s.name === "child_orders");
         expect(child).toBeDefined();

         // tenant: base=required, child overrides without required
         const tenantFilter = child!.filters!.find((f) => f.name === "tenant");
         expect(tenantFilter).toBeDefined();
         expect(tenantFilter!.required).toBeFalsy();
      });

      it("has exactly the expected merged filter set", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "child_orders.malloy",
            connections: getConnections(),
         });

         const sources = model.getSources();
         const child = sources!.find((s) => s.name === "child_orders");
         expect(child).toBeDefined();

         // 3 unique filter names: region, status (from base), tenant
         const filterNames = child!.filters!.map((f) => f.name).sort();
         expect(filterNames).toEqual(["region", "status", "tenant"]);
      });

      it("applies inherited filter to query on extended source", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "child_orders.malloy",
            connections: getConnections(),
         });

         // status=active is inherited from the base; should work on child
         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "child_orders",
            queryName: "summary",
            filterParams: { status: "active" },
         });
         const rows = asRows(compactResult);
         expect(rows.length).toBe(1);
         // 4 active rows: US(2), EU(1), APAC(1)
         expect(Number(rows[0].order_count)).toBe(4);
      });

      it("applies overridden filter to query on extended source", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "child_orders.malloy",
            connections: getConnections(),
         });

         // region is overridden to type=equal on the child
         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "child_orders",
            queryName: "summary",
            filterParams: { region: "US" },
         });
         const rows = asRows(compactResult);
         expect(rows.length).toBe(1);
         // 2 US rows
         expect(Number(rows[0].order_count)).toBe(2);
      });

      it("no longer requires base's required filter after child override", async () => {
         const model = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "child_orders.malloy",
            connections: getConnections(),
         });

         // On the base, tenant is required. On the child, it's not.
         // Running without tenant should NOT throw.
         const { compactResult } = await model.runQuery(unrecordedAudit(), {
            sourceName: "child_orders",
            queryName: "summary",
         });
         const rows = asRows(compactResult);
         expect(rows.length).toBe(1);
         expect(Number(rows[0].order_count)).toBe(6);
      });
   });
});

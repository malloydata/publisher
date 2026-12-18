// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { beforeAll, describe, expect, it } from "bun:test";
import { createCatalogTables } from "../../storage/duckdb/schema";
import {
   compilePerSourceFixture,
   openTempDb,
} from "../../test_helpers/per_source_fixture";
import type { Catalog } from "./catalog";
import { referencedPaths } from "./catalog";
import { catalogReportLine, saveCatalog } from "../index/catalog_store";
import { reachOf } from "./reach";

let catalog: Catalog;

beforeAll(async () => {
   ({ catalog } = await compilePerSourceFixture());
});

describe("catalog", () => {
   it("counts what the fixture declares", () => {
      expect(catalog.report).toEqual({
         sources: 8,
         nodes: { source: 8, dimension: 30, measure: 7, view: 2, join: 4 },
         edges: { contains: 43, joins: 4, extends: 1, depends: 9, uses: 4 },
         multiFileNodes: 10,
         indexedDimensions: 2,
         gatedSources: 0,
         unresolvedReferences: 3,
         joinPaths: 10,
         deepestJoinPath: 3,
         joinPathsCapped: 0,
         unservedCopiesAdded: 0,
         unservedCopiesCapped: 0,
         unservedWalkCapped: 0,
      });
   });

   it("keys a source by the file that defines it, so an imported source is one source", () => {
      const orders = catalog.sources.get("orders@shop.malloy")!;
      expect(orders.modelPaths).toEqual(["reports.malloy", "shop.malloy"]);
      expect(catalog.sources.has("orders@reports.malloy")).toBe(false);
      const sales = catalog.nodes.get("measure:orders@shop.malloy:sales")!;
      expect(sales.id).toBe("measure:orders:sales");
      expect(sales.modelPaths).toEqual(["reports.malloy", "shop.malloy"]);
      expect(sales.entities.map((e) => e.modelPath)).toEqual([
         "reports.malloy",
         "shop.malloy",
      ]);
   });

   it("records an extension whose sources are defined in a file the package does not publish", async () => {
      // The index.malloy convention: only index.malloy is published, and the
      // sources it exports are defined in a file that is not.
      const { catalog: curated } = await compilePerSourceFixture(
         {
            "lines.malloy": `
source: lines is duckdb.sql("select 1 as id, 'Shoes' as category") extend {
  #(index)
  dimension: cat is category
}
source: lines_ext is lines extend {}
source: lines_ext2 is lines_ext extend {}
`,
            "index.malloy": `
import "lines.malloy"
export { lines, lines_ext, lines_ext2 }
`,
         },
         {},
         undefined,
         ["index.malloy"],
      );
      expect(curated.sources.get("lines_ext@index.malloy")?.extendsKey).toBe(
         "lines@index.malloy",
      );
      expect(curated.sources.get("lines_ext2@index.malloy")?.extendsKey).toBe(
         "lines_ext@index.malloy",
      );
   });

   it("finds a renamed import by its alias, with only the exported source's fields", async () => {
      // index.malloy's `orders` is lines.malloy's `internal_orders`;
      // lines.malloy's own `orders` is not exported.
      const { catalog: curated } = await compilePerSourceFixture(
         {
            "lines.malloy": `
source: orders is duckdb.sql("select 2 as secret_id")
source: internal_orders is duckdb.sql("select 1 as id")
`,
            "index.malloy": `
import { orders is internal_orders } from "lines.malloy"
export { orders }
`,
         },
         {},
         undefined,
         ["index.malloy"],
      );
      const served = [...curated.sources.values()];
      expect(served.map((s) => s.name)).toEqual(["orders"]);
      const fields = [...curated.nodes.values()]
         .filter((n) => n.kind !== "source" && n.source === "orders")
         .map((n) => n.name);
      expect(fields).toContain("id");
      expect(fields).not.toContain("secret_id");
   });

   it("records an extension and keeps the field it hides out of it", () => {
      const pub = catalog.sources.get("orders_public@shop.malloy")!;
      expect(pub.extendsKey).toBe("orders@shop.malloy");
      expect(
         catalog.nodes.has(
            "dimension:orders_public@shop.malloy:customer_email",
         ),
      ).toBe(false);
      expect(
         catalog.nodes.has("dimension:orders@shop.malloy:customer_email"),
      ).toBe(true);
   });

   it("reads what a dependent measure is computed from", () => {
      expect(
         catalog.nodes.get("measure:orders@shop.malloy:net_sales")!.dependsOn,
      ).toEqual([
         "measure:orders@shop.malloy:sales",
         "dimension:orders@shop.malloy:is_fulfilled",
      ]);
      expect(
         catalog.nodes.get("dimension:orders@shop.malloy:is_fulfilled")!
            .dependsOn,
      ).toEqual(["dimension:orders@shop.malloy:status"]);
   });

   it("reads which fields a view outputs", () => {
      expect(
         catalog.nodes.get("view:orders@shop.malloy:fulfilled_sales")!.uses,
      ).toEqual([
         "dimension:orders@shop.malloy:is_fulfilled",
         "measure:orders@shop.malloy:net_sales",
      ]);
   });

   it("marks #(index) dimensions", () => {
      const indexed = [...catalog.nodes.values()]
         .filter((n) => n.indexed)
         .map((n) => n.key);
      expect(indexed).toEqual([
         "dimension:cities@travel.malloy:city",
         "dimension:flights@travel.malloy:arrives_at",
      ]);
   });

   it("collects field paths from an expression tree, skipping locations", () => {
      expect(
         referencedPaths({
            node: "filteredExpr",
            kids: {
               e: { node: "field", path: ["sales"], at: { url: "x" } },
               filterList: [
                  { e: { node: "field", path: ["customer", "region"] } },
               ],
            },
         }),
      ).toEqual([["sales"], ["customer", "region"]]);
   });
});

describe("reach", () => {
   it("follows a chain three joins deep and folds role-played paths", () => {
      const reach = [
         ...reachOf(catalog.joins, "legs@travel.malloy", 3).values(),
      ];
      expect(reach).toEqual([
         { source: "legs@travel.malloy", hops: 0, paths: [[]] },
         {
            source: "flights@travel.malloy",
            hops: 1,
            paths: [["flight"]],
            fanout: "one",
         },
         {
            source: "airports@travel.malloy",
            hops: 2,
            paths: [
               ["flight", "arrival"],
               ["flight", "origin"],
            ],
            fanout: "one",
         },
         {
            source: "regions@travel.malloy",
            hops: 3,
            paths: [
               ["flight", "arrival", "region"],
               ["flight", "origin", "region"],
            ],
            fanout: "one",
         },
      ]);
   });

   it("stops at the depth", () => {
      expect([
         ...reachOf(catalog.joins, "legs@travel.malloy", 2).keys(),
      ]).toEqual([
         "legs@travel.malloy",
         "flights@travel.malloy",
         "airports@travel.malloy",
      ]);
      expect([
         ...reachOf(catalog.joins, "legs@travel.malloy", 0).keys(),
      ]).toEqual(["legs@travel.malloy"]);
   });

   it("leaves islands alone, and does not follow an extension", () => {
      expect([
         ...reachOf(catalog.joins, "races@reports.malloy", 3).keys(),
      ]).toEqual(["races@reports.malloy"]);
      expect([
         ...reachOf(catalog.joins, "orders_public@shop.malloy", 3).keys(),
      ]).toEqual(["orders_public@shop.malloy"]);
   });
});

describe("catalog store", () => {
   it("writes one row per node and per distinct edge, and replaces them on the next save", async () => {
      const { db, close } = await openTempDb(createCatalogTables);
      try {
         const textOf = (k: string) => `text of ${k}`;
         await saveCatalog(db, "env", "fixture", catalog, textOf);
         await saveCatalog(db, "env", "fixture", catalog, textOf);
         const nodes = await db.all<{ n: number }>(
            "SELECT CAST(count(*) AS INTEGER) AS n FROM catalog_nodes",
         );
         const edges = await db.all<{ n: number }>(
            "SELECT CAST(count(*) AS INTEGER) AS n FROM catalog_edges",
         );
         expect(nodes[0].n).toBe(51);
         expect(edges[0].n).toBe(61);
         const row = await db.all<{
            model_paths: string;
            derived_text: string;
         }>(
            "SELECT model_paths, derived_text FROM catalog_nodes WHERE node_key = ?",
            ["measure:orders@shop.malloy:sales"],
         );
         expect(row).toEqual([
            {
               model_paths: '["reports.malloy","shop.malloy"]',
               derived_text: "text of measure:orders@shop.malloy:sales",
            },
         ]);
      } finally {
         await close();
      }
   });

   it("formats the report as one line", () => {
      expect(catalogReportLine(catalog.report)).toBe(
         "8 sources; nodes: 8 source, 30 dimension, 7 measure, 2 view, 4 join; edges: 43 contains, 4 joins, 1 extends, 9 depends, 4 uses; 10 nodes resolve in more than one file; 2 #(index) dimensions; 0 gated sources; 3 field references resolved to no node; 10 join paths, the longest 3 joins",
      );
   });

   it("names the join walk's guard when a path reached it", () => {
      expect(catalogReportLine({ ...catalog.report, joinPathsCapped: 2 })).toBe(
         "8 sources; nodes: 8 source, 30 dimension, 7 measure, 2 view, 4 join; edges: 43 contains, 4 joins, 1 extends, 9 depends, 4 uses; 10 nodes resolve in more than one file; 2 #(index) dimensions; 0 gated sources; 3 field references resolved to no node; 10 join paths, the longest 3 joins; 2 join paths stopped at the guard (8 joins, or 1000 paths from one source)",
      );
   });
});

describe("#(agent-hidden)", () => {
   it("has no effect: every definition of a statement it marks is served", async () => {
      const { catalog: own } = await compilePerSourceFixture(
         {
            "m.malloy": `#(agent-hidden)
source:
  alpha is duckdb.sql("select 1 as x")
  beta is duckdb.sql("select 2 as x")

source: gamma is duckdb.sql("select 3 as x")
`,
         },
         {},
      );
      const served = [...own.sources.values()].map((s) => s.name).sort();
      expect(served).toEqual(["alpha", "beta", "gamma"]);
   });
});

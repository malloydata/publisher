// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `target_source` and `target_model_path` on a card's joins, over packages the
 * real Malloy compiler compiled. The pair is a listed card's own
 * `resource_id`, or absent: a target the package hides is never named, and
 * neither is its file.
 */

import { describe, expect, it } from "bun:test";
import {
   compileModelFiles,
   storeServing,
} from "../../test_helpers/get_context_join_fixture";
import { projectEntity, toSourceResults } from "../search/response";
import { getPackageIndex, sourceContextKey } from "./package_entities";

interface ListedModel {
   path: string;
}

/** Every card of the package over `files`, listing only `served` when given. */
async function cardsOf(
   files: Record<string, string>,
   options: { served?: string[]; dropped?: string[] } = {},
) {
   const { pkg } = await compileModelFiles(files);
   const inner = pkg as { listModels: () => Promise<ListedModel[]> };
   const index = await getPackageIndex(
      new WeakMap(),
      storeServing({
         ...inner,
         listModels: async () =>
            (await inner.listModels()).filter(
               ({ path }) => options.served?.includes(path) ?? true,
            ),
      }),
      "env",
      "pkg",
   );
   const entities = [...index.byId.values()];
   const cards = toSourceResults(
      entities.map((e) => projectEntity(e, "env", "pkg")),
      index.sourceContext,
      "env",
      "pkg",
      new Map(),
      true,
      new Set([...index.droppedSources, ...(options.dropped ?? [])]),
   );
   return {
      entities,
      cards,
      joins: (source: string) =>
         cards
            .find((c) => c.source_info.resource_id.source === source)
            ?.source_info.joins.map((j) => [
               j.name,
               j.target_source,
               j.target_model_path,
            ]),
   };
}

const CUSTOMERS = `
source: customers is duckdb.sql("select 1 as id, 1 as region_id") extend {
  dimension: customer_id is id
}
`;
const ORDERS = `
import "customers.malloy"
source: orders is duckdb.sql("select 1 as id, 1 as customer_id") extend {
  join_one: buyer is customers on buyer.id = customer_id
}
`;
const NONE = ["buyer", undefined, undefined];

describe("a join whose target is listed", () => {
   it("names the target and the file it is listed under, by alias or not", async () => {
      const { joins, cards } = await cardsOf({
         "customers.malloy": CUSTOMERS,
         "orders.malloy": `${ORDERS}
source: refunds is duckdb.sql("select 1 as id, 1 as customer_id") extend {
  join_one: customers on customers.id = customer_id
}
`,
      });
      expect(joins("orders")).toEqual([
         ["buyer", "customers", "customers.malloy"],
      ]);
      expect(joins("refunds")).toEqual([
         ["customers", "customers", "customers.malloy"],
      ]);
      // The pair is the target card's own identity.
      expect(cards.map((c) => c.source_info.resource_id)).toContainEqual({
         environment: "env",
         package: "pkg",
         model_path: "customers.malloy",
         source: "customers",
      });
   });

   it("names it at every hop, and on a source that inherits the join", async () => {
      const { joins } = await cardsOf({
         "m.malloy": `
source: regions is duckdb.sql("select 1 as id")
source: customers is duckdb.sql("select 1 as id, 1 as region_id") extend {
  join_one: region is regions on region.id = region_id
}
source: orders is duckdb.sql("select 1 as id, 1 as customer_id") extend {
  join_one: buyer is customers on buyer.id = customer_id
}
source: big_orders is orders extend { dimension: big is id > 10 }
`,
      });
      expect(joins("orders")).toEqual([["buyer", "customers", "m.malloy"]]);
      expect(joins("big_orders")).toEqual([["buyer", "customers", "m.malloy"]]);
      expect(joins("customers")).toEqual([["region", "regions", "m.malloy"]]);
   });

   it("names the right one of two sources with one name", async () => {
      const { joins } = await cardsOf({
         "retail/customers.malloy": CUSTOMERS,
         "customers.malloy": CUSTOMERS,
         "retail/orders.malloy": ORDERS.replace(
            "customers.malloy",
            "retail/customers.malloy",
         ),
      });
      expect(joins("orders")).toEqual([
         ["buyer", "customers", "retail/customers.malloy"],
      ]);
   });
});

describe("a join whose target has no name", () => {
   it("names nothing for SQL, or for a source extended in the join", async () => {
      const { joins } = await cardsOf({
         "m.malloy": `
source: customers is duckdb.sql("select 1 as id")
source: orders is duckdb.sql("select 1 as id, 1 as customer_id") extend {
  join_one: raw is duckdb.sql("select 1 as id") on raw.id = customer_id
  join_one: more is customers extend { dimension: twice is id * 2 } on more.id = customer_id
}
`,
      });
      expect(joins("orders")).toEqual([
         ["raw", undefined, undefined],
         ["more", undefined, undefined],
      ]);
   });
});

describe("a join whose target is hidden", () => {
   it("names nothing when the target's file is not listed", async () => {
      const { joins, cards } = await cardsOf(
         { "customers.malloy": CUSTOMERS, "orders.malloy": ORDERS },
         { served: ["orders.malloy"] },
      );
      expect(joins("orders")).toEqual([NONE]);
      expect(JSON.stringify(cards)).not.toContain("customers");
   });

   it("does not take a listed file for a hidden one whose path ends the same", async () => {
      const { joins } = await cardsOf(
         {
            "customers.malloy": CUSTOMERS,
            "internal/customers.malloy": CUSTOMERS,
            "orders.malloy": ORDERS.replace(
               "customers.malloy",
               "internal/customers.malloy",
            ),
         },
         { served: ["customers.malloy", "orders.malloy"] },
      );
      expect(joins("orders")).toEqual([NONE]);
   });

   it("names nothing when the target's file is listed but does not export it", async () => {
      const { joins, cards } = await cardsOf({
         "m.malloy": `
source: customers is duckdb.sql("select 1 as id")
source: orders is duckdb.sql("select 1 as id, 1 as customer_id") extend {
  join_one: buyer is customers on buyer.id = customer_id
}
export { orders }
`,
      });
      expect(joins("orders")).toEqual([NONE]);
      expect(JSON.stringify(cards)).not.toContain("customers");
   });

   it("names the listed copy, in the file that exports it, never the hidden file", async () => {
      const files = {
         "customers.malloy": CUSTOMERS,
         "orders.malloy": ORDERS,
         "index.malloy": `
import { clients is customers } from "customers.malloy"
import { orders } from "orders.malloy"
export { clients, orders }
`,
      };
      const { joins, cards } = await cardsOf(files, {
         served: ["index.malloy"],
      });
      expect(joins("orders")).toEqual([["buyer", "clients", "index.malloy"]]);
      const sent = JSON.stringify(cards);
      expect(sent).not.toContain("customers");
      expect(sent).not.toContain("orders.malloy");
   });

   it("names nothing when the target denies every caller", async () => {
      const { joins, cards } = await cardsOf({
         "customers.malloy": `#(authorize) false${CUSTOMERS}`,
         "orders.malloy": ORDERS,
      });
      expect(joins("orders")).toEqual([NONE]);
      expect(JSON.stringify(cards)).not.toContain("customers");
   });

   it("names nothing when the target is hidden from this caller alone", async () => {
      const files = { "customers.malloy": CUSTOMERS, "orders.malloy": ORDERS };
      const { joins, cards } = await cardsOf(files, {
         dropped: [sourceContextKey("customers.malloy", "customers")],
      });
      expect(joins("orders")).toEqual([NONE]);
      expect(JSON.stringify(cards)).not.toContain("customers");
   });
});

it("adds nothing to the entities the stored index is made from", async () => {
   const { entities } = await cardsOf({
      "customers.malloy": CUSTOMERS,
      "orders.malloy": ORDERS,
   });
   const join = entities.find((e) => e.kind === "join");
   expect(join).toBeDefined();
   expect(Object.keys(join!).filter((k) => k.startsWith("target"))).toEqual([]);
});

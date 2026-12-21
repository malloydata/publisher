// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import { loadTempPackage } from "../../test_helpers/temp_package";
import type { Model } from "../package/model";
import type { Package } from "../package/package";
import * as inventoryModule from "./model_tests";
import { authoredNotes } from "../model/annotation_near_miss";

const MODEL = `##! experimental { givens }
#(secure)
given: REGION :: string

source: customers is duckdb.sql("SELECT 1 AS customer_id") extend {
  primary_key: customer_id
}

source: orders is duckdb.sql("SELECT 1 AS order_id, 1 AS customer_id, 5.0 AS total") extend {
  join_one: customers on customer_id = customers.customer_id
  #(test) not_null
  dimension: order_ref is order_id
  #(test) range.min=0
  dimension: amount is total
  measure: revenue is amount.sum()
  view: by_ref is { group_by: order_ref; aggregate: revenue }
}

query: top_orders is orders -> { group_by: order_ref; aggregate: revenue; order_by: revenue desc }
`;

function modelsOf(pkg: Package): Map<string, Model> {
   return (pkg as unknown as { models: Map<string, Model> }).models;
}

describe("the load worker's test inventory", () => {
   it("is read by the worker, so the gate and a run's discovery walk no model on this thread", async () => {
      const spy = spyOn(inventoryModule, "modelTestInventory");
      const loaded = await loadTempPackage({ "shop.malloy": MODEL });
      try {
         const model = modelsOf(loaded.pkg).get("shop.malloy")!;
         const fromWorker = model.testInventory();
         const gates = loaded.pkg.buildTestGates();
         expect(spy).not.toHaveBeenCalled();
         spy.mockRestore();

         // The same as this thread reads from the model's own IR.
         const fromMain = inventoryModule.modelTestInventory(
            model.getModelDef()!,
            authoredNotes(model.getModelDef()!),
         );
         expect(JSON.stringify(fromWorker)).toBe(JSON.stringify(fromMain));

         expect(fromWorker!.written.map((t) => t.name).sort()).toEqual([
            "orders.amount.range",
            "orders.order_ref.not_null",
         ]);
         expect(fromWorker!.joins.length).toBeGreaterThan(0);
         expect(fromWorker!.ordered).toEqual(["top_orders"]);
         expect(fromWorker!.secureGivens).toEqual(["REGION"]);
         expect(fromWorker!.querySources).toEqual([["top_orders", "orders"]]);
         expect(new Map(fromWorker!.affects).get("orders.amount")).toContain(
            "orders.revenue",
         );
         expect(
            [...gates.values()]
               .flat()
               .map((g) => g.name)
               .sort(),
         ).toEqual(["orders.amount.range", "orders.order_ref.not_null"]);
      } finally {
         spy.mockRestore();
         await loaded.cleanup();
      }
   }, 60_000);
});

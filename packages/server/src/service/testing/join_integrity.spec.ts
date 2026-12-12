// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime, type ModelDef } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { joinIntegrityTests } from "./join_integrity";

// Which join-integrity tests a model generates (T5). That one fails on a
// repeated key is shown end to end by check_tests.e2e.spec.ts.

let conn: DuckDBConnection;

beforeAll(async () => {
   conn = new DuckDBConnection("shop", ":memory:");
   await conn.runSQL(
      "create or replace table jt_customers as select 'c1' as customer_id, 'Ada' as name",
   );
   await conn.runSQL(
      "create or replace table jt_orders as select 1 as order_id, 'c1' as customer_id",
   );
});

afterAll(async () => {
   await conn.close();
});

async function compile(text: string): Promise<ModelDef> {
   const runtime = new Runtime({
      urlReader: { readURL: async () => "" },
      connections: { lookupConnection: async () => conn },
   } as never);
   const model = await runtime.loadModel(text).getModel();
   return (model as unknown as { _modelDef: ModelDef })._modelDef;
}

describe("joinIntegrityTests", () => {
   it("writes one test per join_one, on the source that declares it, tagged generated", async () => {
      const tests = joinIntegrityTests(
         await compile(`
source: customers is shop.table('jt_customers') extend { primary_key: customer_id }
source: orders is shop.table('jt_orders') extend {
  join_one: customer is customers on customer_id = customer.customer_id
  join_many: also is customers on customer_id = also.customer_id
}
source: governed is orders extend {}
`),
      );
      expect(tests.map((t) => t.name)).toEqual(["orders.customer.join_one"]);
      expect(tests[0]).toMatchObject({
         subject: "orders",
         placement: "source",
         on: "both",
         tags: ["generated"],
         check: {
            kind: "field",
            check: {
               kind: "join_fanout",
               join: "customer",
               field: "customer_id",
               target: "customers",
            },
         },
      });
      // Where the join is written, for the line a failure points at.
      expect(tests[0].at?.range.start.line).toBe(3);
   });

   it("checks an extension on its own when its filters narrow it to other rows", async () => {
      const tests = joinIntegrityTests(
         await compile(`
source: customers is shop.table('jt_customers') extend { primary_key: customer_id }
source: orders is shop.table('jt_orders') extend {
  join_one: customer is customers on customer_id = customer.customer_id
}
source: emea is orders extend { where: customer_id > 10 }
source: same is orders extend {}
`),
      );
      expect(tests.map((t) => t.name).sort()).toEqual([
         "emea.customer.join_one",
         "orders.customer.join_one",
      ]);
   });

   it("selects a joined source with no key through its first column", async () => {
      const [t] = joinIntegrityTests(
         await compile(`
source: orders is shop.table('jt_orders') extend {
  join_one: c is shop.table('jt_customers') on customer_id = c.customer_id
}
`),
      );
      expect(t.check).toMatchObject({
         check: { kind: "join_fanout", field: "customer_id" },
      });
   });
});

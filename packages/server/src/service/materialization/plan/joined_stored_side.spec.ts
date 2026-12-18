// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` build that reads a planned source through a join
 * (docs/inputs.md Appendix D, I10): its build copy re-roots the joined side
 * on its build source (`joinedStored`), so the build reads the joined side's
 * table rather than recomputing it from its origin, orders after it, and its
 * address moves when the joined side's build does. A join the build does not
 * read is no input of it.
 */

import { describe, expect, it } from "bun:test";
import { Manifest } from "@malloydata/malloy";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import {
   sourcesIn,
   targetsIn,
} from "../../../test_helpers/materialization_test_fixtures";
import { generatedPlans } from "../../../test_helpers/materialize_spec_models";
import {
   buildSQLOf,
   compilerBuildId,
   computeSourceEntityId,
} from "./addressing";

const packages = planPackages();

/** A model whose `orders` joins `regions`, declared with `spelling`. */
const model = (args: {
   spelling?: string;
   orders?: string;
   body?: string;
   extra?: string;
}) => `##! experimental.persistence
source: orders_raw is duckdb.sql("""
  select * from (values (1, 'east', 10.5), (2, 'west', 20.0)) as t(id, region, amount)
""")
source: regions_raw is duckdb.sql("""
  select * from (values ('east', 'East coast'), ('west', 'West coast')) as t(code, label)
""")

${args.spelling ?? "#(materialize)"}
source: regions is regions_raw extend {
  primary_key: code
  dimension: loud_label is upper(label)
  ${args.extra ?? ""}
}

${args.orders ?? '#(materialize) inline=["regions"]'}
source: orders is orders_raw extend {
  join_one: regions with region
  ${args.body ?? "dimension: region_label is regions.loud_label"}
}
`;

async function planned(files: string) {
   const { c } = await packages.plan({ "m.malloy": files });
   const plan = (name: string) =>
      generatedPlans(c).find((p) => p.sourceName === name)!;
   const address = (name: string) => {
      const p = plan(name);
      return computeSourceEntityId(
         sourcesIn(c)[p.sourceID],
         c.connectionDigests,
         targetsIn(c)?.[p.sourceID],
      );
   };
   /** `orders`' build SQL with `regions`' table in the build manifest. */
   const ordersSQL = () => {
      const regions = plan("regions");
      const source = sourcesIn(c)[regions.sourceID];
      const target = targetsIn(c)?.[regions.sourceID];
      const manifest = new Manifest();
      manifest.update(compilerBuildId(source, target), {
         tableName: "regions_tbl",
      });
      manifest.update(
         computeSourceEntityId(source, c.connectionDigests, target),
         { tableName: "regions_tbl" },
      );
      const orders = plan("orders");
      return buildSQLOf(
         sourcesIn(c)[orders.sourceID],
         manifest.buildManifest,
         targetsIn(c)?.[orders.sourceID],
      );
   };
   const dependsOn = (name: string) =>
      c.builds.flatMap((b) => b.dependsOn[plan(name).sourceID] ?? []);
   return { c, plan, address, ordersSQL, dependsOn };
}

describe("a build over a joined stored side", () => {
   for (const spelling of ["#(materialize)", "#(materialize)"]) {
      it(
         `reads the joined ${spelling} side's table, not its origin, and builds after it`,
         async () => {
            const p = await planned(model({ spelling }));
            expect(
               p.plan("orders").joinedStored?.map((j) => j.sourceName),
            ).toEqual(["regions"]);
            expect(p.dependsOn("orders")).toEqual([p.plan("regions").sourceID]);
            const sql = p.ordersSQL();
            expect(sql).toContain("regions_tbl");
            expect(sql).not.toContain("West coast");
         },
         { timeout: 30000 },
      );
   }

   it(
      "reads it for a where: through the join too",
      async () => {
         const p = await planned(
            model({
               orders: "#(materialize)",
               body: "where: regions.label = 'East coast'",
            }),
         );
         expect(
            p.plan("orders").joinedStored?.map((j) => j.sourceName),
         ).toEqual(["regions"]);
         expect(p.ordersSQL()).toContain("regions_tbl");
      },
      { timeout: 30000 },
   );

   it(
      "moves the reader's address when the joined side's build changes",
      async () => {
         // Over the origin, a dimension the reader never reads would leave
         // its SQL, and so its address, as it was.
         const where = {
            orders: "#(materialize)",
            body: "where: regions.label = 'East coast'",
         };
         const before = await planned(model(where));
         const after = await planned(
            model({ ...where, extra: "dimension: extra is 1" }),
         );
         expect(after.address("regions")).not.toBe(before.address("regions"));
         expect(after.address("orders")).not.toBe(before.address("orders"));
      },
      { timeout: 30000 },
   );

   it(
      "leaves a join the build does not read out: no copy, no order, no address move",
      async () => {
         const unread = { orders: "#(materialize)" };
         const before = await planned(model(unread));
         const after = await planned(
            model({ ...unread, extra: "dimension: extra is 1" }),
         );
         expect(before.plan("orders").joinedStored).toBeUndefined();
         expect(before.dependsOn("orders")).toEqual([]);
         expect(after.address("orders")).toBe(before.address("orders"));
      },
      { timeout: 30000 },
   );

   it(
      "reads a joined side through a query source's input, and not one its trailing extend adds",
      async () => {
         const p = await planned(`##! experimental.persistence
source: orders_raw is duckdb.sql("""
  select * from (values (1, 'east', 10.5), (2, 'west', 20.0)) as t(id, region, amount)
""")
source: regions_raw is duckdb.sql("""
  select * from (values ('east', 'East coast'), ('west', 'West coast')) as t(code, label)
""")

#(materialize)
source: regions is regions_raw extend { primary_key: code }

source: joined is orders_raw extend { join_one: regions with region }

#(materialize)
source: by_label is joined -> { group_by: regions.label; aggregate: n is count() }

#(materialize)
source: by_region is orders_raw -> { group_by: region } extend {
  join_one: regions with region
}
`);
         expect(
            p.plan("by_label").joinedStored?.map((j) => j.sourceName),
         ).toEqual(["regions"]);
         expect(p.dependsOn("by_label")).toEqual([p.plan("regions").sourceID]);
         expect(p.plan("by_region").joinedStored).toBeUndefined();
         expect(p.dependsOn("by_region")).toEqual([]);
      },
      { timeout: 30000 },
   );

   it(
      "reads a join a query source's own where: reads, from its trailing extend",
      async () => {
         const p = await planned(`##! experimental.persistence
source: orders_raw is duckdb.sql("""
  select * from (values (1, 'east', 10.5), (2, 'west', 20.0)) as t(id, region, amount)
""")
source: regions_raw is duckdb.sql("""
  select * from (values ('east', 'East coast'), ('west', 'West coast')) as t(code, label)
""")

#(materialize)
source: regions is regions_raw extend { primary_key: code }

#(materialize)
source: east_only is orders_raw -> { group_by: region } extend {
  join_one: regions with region
  where: regions.label = 'East coast'
}
`);
         expect(
            p.plan("east_only").joinedStored?.map((j) => j.sourceName),
         ).toEqual(["regions"]);
         expect(p.dependsOn("east_only")).toEqual([p.plan("regions").sourceID]);
      },
      { timeout: 30000 },
   );

   it(
      "keeps a parameterized side on its origin when any join of it passes arguments, and re-roots the others",
      async () => {
         const p = await planned(`##! experimental { persistence parameters }
source: orders_raw is duckdb.sql("""
  select * from (values (1, 'east', 10.5), (2, 'west', 20.0)) as t(id, region, amount)
""")
source: regions_raw is duckdb.sql("""
  select * from (values ('east', 'East coast'), ('west', 'West coast')) as t(code, label)
""")

#(materialize)
source: regions(p::string is 'east') is regions_raw extend {
  primary_key: code
  where: code = p
}

#(materialize)
source: labels is regions_raw extend { primary_key: code }

#(materialize)
source: orders is orders_raw extend {
  join_one: regions with region
  join_one: west is regions(p is 'west') with region
  join_one: labels with region
  where: regions.label = 'East coast' or west.label = 'West coast' or labels.label = 'x'
}
`);
         expect(
            p.plan("orders").joinedStored?.map((j) => j.sourceName),
         ).toEqual(["labels"]);
      },
      { timeout: 30000 },
   );
});

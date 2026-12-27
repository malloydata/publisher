// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A characterization of `BuildPlan.indexes` over whole packages, pinned by a
 * golden: which planned sources each `#(index)` dimension reads, by source
 * name (a content address moves with the temp directory), or `null`. Where
 * the reach is computed (the load worker, or the main thread's fallback)
 * must not change a single entry, so this golden is the contract that move
 * keeps.
 *
 * Three packages: a fleet-shaped one (four indexed string dimensions on each
 * fact source, through joins, nothing persisted), one that mixes every
 * stored kind the reach follows (`#(materialize)` rollups read through
 * extensions, a `#(materialize)` join, a `#(materialize)` join at depth 2, a
 * `#(rollup)`), and a `compose()` source in a package that persists nothing,
 * whose reach is `[]`: a package that stores nothing has no table a run
 * could change, so no source of it is walked (`planStoresNothing`).
 *
 * Regenerate after an intended change:
 *    UPDATE_GOLDEN=1 bun test src/service/connections/index_upstreams_golden.spec.ts
 */
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import fs from "fs";
import path from "path";
import type { components } from "../../api";
import { servedFromFolder } from "../../test_helpers/package_from_folder";
import {
   loadTempPackage,
   usePackageLoadPool,
   type LoadedTempPackage,
} from "../../test_helpers/temp_package";
import { recordConnectionsAsForTests } from "./connection_type";
import { RootReaches } from "../materialization/plan/index_upstreams";

type BuildPlan = components["schemas"]["BuildPlan"];

const GOLDEN = path.join(
   import.meta.dir,
   "../../testdata/index_upstreams.golden.json",
);

// The sandbox stands in for a warehouse, as in index_upstreams.spec.ts.
let restoreConnectionTypes: () => void;
beforeAll(() => {
   restoreConnectionTypes = recordConnectionsAsForTests({ duckdb: "postgres" });
});
afterAll(() => restoreConnectionTypes());

const CUSTOMERS = `duckdb.sql("select * from (values (1, 'Consumer', 'CA'), (2, 'Corporate', 'NY')) as t(customer_id, segment, state)")`;
const PRODUCTS = `duckdb.sql("select * from (values (1, 'Category 1', 'Brand 1', 2.5), (2, 'Category 2', 'Brand 2', 3.5)) as t(product_id, category, brand, cost)")`;
const STORES = `duckdb.sql("select * from (values (1, 'west', 'tier-1'), (2, 'east', 'tier-2')) as t(store_id, region, tier_id)")`;
const TIERS = `duckdb.sql("select * from (values ('tier-1', 'gold'), ('tier-2', 'silver')) as t(tier_id, tier_name)")`;
const FACT = (n: number) =>
   `duckdb.sql("select * from (values (${n}, 1, 1, 1, 'Complete', 2), (${n + 1}, 2, 2, 2, 'Shipped', 3)) as t(id, customer_id, product_id, store_id, status, quantity)")`;

const BASE = `source: customers is ${CUSTOMERS} extend { primary_key: customer_id }
source: products is ${PRODUCTS} extend { primary_key: product_id }
source: stores is ${STORES} extend { primary_key: store_id }
`;

/** A fact source joined to the three dimension sources, four indexed dimensions. */
const factSource = (
   name: string,
   n: number,
) => `source: ${name} is ${FACT(n)} extend {
  primary_key: id
  join_one:
    customers with customer_id
    products with product_id
    stores with store_id
  dimension:
    #(index)
    category is products.category
    #(index)
    brand is products.brand
    #(index)
    region is stores.region
    #(index)
    segment is customers.segment
    line is quantity * 2
  measure: units is quantity.sum()
}
`;

const PACKAGES: Record<string, Record<string, string>> = {
   fleet: {
      "base.malloy": BASE,
      "model_01.malloy": `import { customers, products, stores } from "base.malloy"
${factSource("sales_1_1", 10)}
${factSource("sales_1_2", 20)}`,
      "model_02.malloy": `import { customers, products, stores } from "base.malloy"
${factSource("sales_2_1", 30)}`,
   },
   mixed: {
      "base.malloy": BASE,
      "model_01.malloy": `import { customers, products, stores } from "base.malloy"
${factSource("sales_1_1", 10)}
${factSource("sales_1_2", 20)}`,
      "mat.malloy": `##! experimental.persistence
import { customers } from "base.malloy"
import { sales_1_1, sales_1_2 } from "model_01.malloy"

#(materialize) name="by_status_t"
source: by_status is sales_1_1 -> { group_by: status; aggregate: units }
source: by_status_report is by_status extend {
  dimension:
    #(index)
    status_ix is status
    #(index)
    status_iy is concat(status, '-y')
}

#(materialize) name="by_category_t"
source: by_category is sales_1_2 -> { group_by: category; aggregate: units }
source: by_category_report is by_category extend {
  dimension:
    #(index)
    category_ix is category
}

#(materialize) name="cust_m_t"
source: cust_m is customers

#(materialize) name="tiers_t"
source: tiers is ${TIERS} -> { select: * }
source: stores_tiered is ${STORES} extend {
  join_one: tiers on tier_id = tiers.tier_id
}

source: sales_joined is ${FACT(40)} extend {
  join_one: cm is cust_m with customer_id
  join_one: st is stores_tiered on store_id = st.store_id
  #(rollup) grain=["status"]
  measure: total is quantity.sum()
  dimension:
    #(index)
    cm_segment is cm.segment
    #(index)
    st_region is st.region
    #(index)
    status_label is concat('s-', status)
}
`,
   },
   "composite-no-persist": {
      "model.malloy": `##! experimental { composite_sources }
source: a is ${CUSTOMERS}
source: b is ${CUSTOMERS}
source: either is compose(a, b) extend {
  #(index)
  dimension: segment_label is concat('s-', segment)
}
`,
   },
};

type GoldenEntry = [string, string, string, string[] | null];

/** `plan.indexes`, each read named by its planned source's name. */
function normalized(plan: BuildPlan): GoldenEntry[] {
   const nameOf = new Map<string, string>();
   for (const [sourceID, source] of Object.entries(plan.sources ?? {})) {
      nameOf.set(source.sourceEntityId, sourceID.split("@")[0]);
   }
   return (plan.indexes ?? []).map((e) => [
      e.modelPath,
      e.sourceName,
      e.fieldName,
      e.readsSourceEntityIds === null
         ? null
         : e.readsSourceEntityIds
              .map((id) => nameOf.get(id) ?? `?${id}`)
              .sort(),
   ]);
}

let loaded: LoadedTempPackage | undefined;
afterEach(async () => {
   await loaded?.cleanup();
   loaded = undefined;
});

describe("BuildPlan.indexes golden", () => {
   usePackageLoadPool();

   it("matches the committed golden for every fixture package", async () => {
      const rendered: Record<string, GoldenEntry[]> = {};
      for (const [name, files] of Object.entries(PACKAGES)) {
         loaded = await loadTempPackage(files);
         rendered[name] = normalized(loaded.pkg.getBuildPlan());
         await loaded.cleanup();
         loaded = undefined;
      }
      if (process.env.UPDATE_GOLDEN === "1") {
         // Run prettier over it afterwards, as over any committed JSON.
         fs.writeFileSync(GOLDEN, JSON.stringify(rendered, null, 3) + "\n");
      }
      expect(rendered).toEqual(JSON.parse(fs.readFileSync(GOLDEN, "utf8")));
   });

   it("walks no source on the main thread, whether the load worker plans the package or its saves are read", async () => {
      const walks = spyOn(RootReaches.prototype, "of");
      try {
         loaded = await loadTempPackage(PACKAGES.mixed);
         const { pkg, reload } = await servedFromFolder({
            environmentName: "env",
            packageName: "mixed",
            packagePath: loaded.dir,
            connections: loaded.malloyConfig,
         });
         const planned = normalized(pkg.getBuildPlan());
         expect(planned.length).toBeGreaterThan(0);
         expect(normalized((await reload()).getBuildPlan())).toEqual(planned);
         expect(walks).not.toHaveBeenCalled();
      } finally {
         walks.mockRestore();
      }
   });
});

// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The materialization summary and its `/status` digest on a real package
 * load: the serve verdicts joined with the plan, and a build's failures
 * recorded on the facade.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import {
   loadTempPackage,
   usePackageLoadPool,
   type LoadedTempPackage,
} from "../test_helpers/temp_package";
import { recordConnectionsAsForTests } from "./connection_type";

let restoreConnectionTypes: () => void;
beforeAll(() => {
   restoreConnectionTypes = recordConnectionsAsForTests({ duckdb: "postgres" });
});
afterAll(() => restoreConnectionTypes());

const ROWS = `duckdb.sql("select * from (values (1, 'east', 10), (2, 'west', 20)) as t(id, region, amount)")`;

const ORDERS = `##! experimental.persistence
#@ persist name="orders_t"
source: orders is ${ROWS} -> { select: * }

#@ persist name="staging_t"
source: staging is ${ROWS} -> { group_by: region; aggregate: total is amount.sum() }

source: orders_public is orders extend {
   measure: total is amount.sum()
}
`;

let loaded: LoadedTempPackage | undefined;
afterEach(async () => {
   await loaded?.cleanup();
   loaded = undefined;
});

describe("a package's materialization summary", () => {
   usePackageLoadPool();

   it("joins each planned source with its serve verdict, and digests what is not served", async () => {
      loaded = await loadTempPackage({
         "orders.malloy": ORDERS,
         "index.malloy": `import "orders.malloy"\nexport { orders_public }\n`,
      });
      const mz = loaded.pkg.materialization();
      const summary = mz.materializationSummary();
      expect(summary?.mode).toBe("local");
      const byName = Object.fromEntries(
         (summary?.items ?? []).map((item) => [item.name, item]),
      );
      expect(byName.orders).toMatchObject({
         kind: "persist",
         tier: "database",
         destination: "duckdb",
         state: "awaiting_build",
         serves: "serves",
         queries: ["orders"],
      });
      expect(byName.staging).toMatchObject({
         state: "awaiting_build",
         serves: "live",
         reason: "unreachable",
      });
      expect(byName.staging.fixes?.length).toBeGreaterThan(0);
      expect(summary?.counts.awaiting_build).toBe(summary?.items.length);

      const digest = mz.materializationDigest();
      expect(digest?.counts).toEqual(summary?.counts);
      // Nothing is built, so nothing is answered from a table yet.
      expect(digest?.notServed.map((item) => item.name).sort()).toEqual(
         Object.keys(byName).sort(),
      );
      expect(
         digest?.notServed.find((item) => item.name === "staging"),
      ).toMatchObject({
         state: "awaiting_build",
         serves: "live",
         reason: "unreachable",
      });
   });

   it("reports a source whose last build failed, until a build of it lands", async () => {
      loaded = await loadTempPackage({ "orders.malloy": ORDERS });
      const mz = loaded.pkg.materialization();
      const address = Object.values(
         loaded.pkg.getBuildPlan()?.sources ?? {},
      ).find((source) => source.name === "orders")?.sourceEntityId;
      expect(address).toBeDefined();
      loaded.pkg.recordBuildOutcome([], {
         [address!]: { reason: "relation does not exist" },
      });
      const failed = mz
         .materializationSummary()
         ?.items.find((item) => item.name === "orders");
      expect(failed).toMatchObject({
         state: "failed",
         reason: "build_failed",
         message: "The last build of it failed: relation does not exist",
      });
      // Every item built at that address failed with it: the extension
      // that inherits the persist compiles to the same table.
      const failedNames = mz
         .materializationSummary()
         ?.items.filter((item) => item.state === "failed")
         .map((item) => item.name);
      expect(failedNames).toContain("orders");
      expect(failedNames).not.toContain("staging");

      loaded.pkg.recordBuildOutcome([address!], {});
      expect(mz.materializationSummary()?.counts.failed).toBe(0);
   });

   it("is absent for a package that materializes nothing", async () => {
      loaded = await loadTempPackage({
         "plain.malloy": `source: plain is ${ROWS}\n`,
      });
      expect(
         loaded.pkg.materialization().materializationSummary(),
      ).toBeUndefined();
      expect(
         loaded.pkg.materialization().materializationDigest(),
      ).toBeUndefined();
   });
});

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
import path from "path";
import { OUTSIDE_PACKAGE } from "../package_relative_text";
import { contractFor } from "../test_helpers/contract_fixture";
import { installSettings } from "../test_helpers/settings_env";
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

// Its own name=: an extension that only inherited orders' #@ persist would
// have no table of its own, and no item.
#@ name="orders_public_t"
source: orders_public is orders extend {
   measure: total is amount.sum()
}
`;

let loaded: LoadedTempPackage | undefined;
let restoreSettings: (() => void) | undefined;
afterEach(async () => {
   await loaded?.cleanup();
   loaded = undefined;
   restoreSettings?.();
   restoreSettings = undefined;
});

describe("a package's materialization summary", () => {
   usePackageLoadPool();

   it("joins each planned source with its serve verdict, and names only published items in the digest", async () => {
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
         // Package-relative: no place the server keeps files.
         sourceID: "orders@orders.malloy",
         tier: "database",
         destination: "duckdb",
         state: "awaiting_build",
         serves: "after_build",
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
      // Only orders_public is on the published surface; the sources behind
      // it are counted, never named, on an unauthenticated poll.
      expect(digest?.notServed.map((item) => item.name)).toEqual([
         "orders_public",
      ]);
      expect(digest?.notServed[0]).toMatchObject({
         sourceID: "orders_public@orders.malloy",
         state: "awaiting_build",
         serves: "after_build",
      });
      expect(digest?.hiddenNotServed).toBe(2);
   });

   it("keeps the digest for a poll, and recomputes it when a run's outcome lands", async () => {
      loaded = await loadTempPackage({ "orders.malloy": ORDERS });
      const mz = loaded.pkg.materialization();
      const first = mz.materializationDigest();
      expect(mz.materializationDigest()).toBe(first);
      const address = Object.values(
         loaded.pkg.getBuildPlan()?.sources ?? {},
      ).find((source) => source.name === "staging")?.sourceEntityId;
      loaded.pkg.noteRunOutcome([], { [address!]: { reason: "boom" } });
      const after = mz.materializationDigest();
      expect(after).not.toBe(first);
      expect(after?.counts.failed).toBe(1);
   });

   it("names no server path in a recorded failure", async () => {
      loaded = await loadTempPackage({ "orders.malloy": ORDERS });
      const mz = loaded.pkg.materialization();
      const address = Object.values(
         loaded.pkg.getBuildPlan()?.sources ?? {},
      ).find((source) => source.name === "staging")?.sourceEntityId;
      const packagePath = loaded.pkg.getPackagePath();
      loaded.pkg.noteRunOutcome([], {
         [address!]: {
            reason: `${path.join(packagePath, "orders.malloy")}: cannot read /srv/secret/creds.json`,
         },
      });
      const message = mz
         .materializationSummary()
         ?.items.find((item) => item.name === "staging")?.message;
      expect(message).toContain("orders.malloy");
      expect(message).not.toContain(packagePath);
      expect(message).not.toContain("/srv/secret");
      expect(message).toContain(OUTSIDE_PACKAGE);
   });

   for (const [mode, state] of [
      ["off", "not_buildable"],
      ["write-only", "awaiting_build"],
   ] as const) {
      it(`reads a storage source under PERSIST_STORAGE_MODE=${mode} as ${state}, answered live`, async () => {
         restoreSettings = installSettings({
            env: { PERSIST_STORAGE_MODE: mode },
         }).restore;
         loaded = await loadTempPackage({
            "orders.malloy": `##! experimental.persistence
#@ persist name="lake_t" storage="lake"
source: lakey is ${ROWS} -> { select: * }
`,
         });
         const item = loaded.pkg
            .materialization()
            .materializationSummary()
            ?.items.find((i) => i.name === "lakey");
         expect(item).toMatchObject({
            tier: "storage",
            state,
            serves: "live",
            reason: "storage_mode",
         });
      });
   }

   it("does not name a hidden source that shares an exported source's name in another file", async () => {
      loaded = await loadTempPackage({
         "a.malloy": `##! experimental.persistence
#@ persist name="dup_a"
source: dup is ${ROWS} -> { select: * }
`,
         "b.malloy": `##! experimental.persistence
#@ persist name="dup_b"
source: dup is ${ROWS} -> { select: id }
`,
         "index.malloy": `import "a.malloy"\nexport { dup }\n`,
      });
      const digest = loaded.pkg.materialization().materializationDigest();
      expect(digest?.counts.awaiting_build).toBe(2);
      expect(digest?.notServed.map((i) => [i.name, i.modelPath])).toEqual([
         ["dup", "a.malloy"],
      ]);
      expect(digest?.hiddenNotServed).toBe(1);
   });

   it("forgets a recorded failure once a host's manifest binds a table at its address", async () => {
      loaded = await loadTempPackage({ "orders.malloy": ORDERS });
      const mz = loaded.pkg.materialization();
      const address = Object.values(
         loaded.pkg.getBuildPlan()?.sources ?? {},
      ).find((source) => source.name === "staging")?.sourceEntityId;
      loaded.pkg.noteRunOutcome([], { [address!]: { reason: "boom" } });
      mz.bind({
         database: {
            [address!]: { tableName: "staging_t", contract: contractFor() },
         },
      });
      const staging = () =>
         mz.materializationSummary()?.items.find((i) => i.name === "staging");
      // Bound by this server's own run, the failure stands (an older table).
      expect(staging()?.state).toBe("failed");
      mz.markManifestBound("gs://bucket/manifest.json");
      expect(staging()).toMatchObject({ state: "built", serves: "serves" });
   });

   it("reports a source whose last build failed, until a build of it lands", async () => {
      loaded = await loadTempPackage({ "orders.malloy": ORDERS });
      const mz = loaded.pkg.materialization();
      const address = Object.values(
         loaded.pkg.getBuildPlan()?.sources ?? {},
      ).find((source) => source.name === "orders")?.sourceEntityId;
      expect(address).toBeDefined();
      loaded.pkg.noteRunOutcome([], {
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

      loaded.pkg.noteRunOutcome([address!], {});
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
